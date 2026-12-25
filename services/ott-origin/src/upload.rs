//! High-capacity asynchronous media upload, optional FFmpeg loudness/codec
//! normalization, SHA-256 verification, and MP4 GOP boundary indexing pipeline.

use crate::jit_minter::JitChunkMinter;
use crate::mp4::{self, Mp4IndexSummary};
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::process::Command;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadStatus {
    Queued,
    Processing,
    Ready,
    Failed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetRecord {
    pub asset_id: String,
    pub filename: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub file_url: String,
    pub index_path: String,
    pub normalized_loudness: bool,
    pub status: UploadStatus,
    pub index_summary: Option<Mp4IndexSummary>,
}

struct UploadJob {
    asset_id: String,
    filename: String,
    data: Bytes,
    normalize_with_ffmpeg: bool,
}

#[derive(Clone)]
pub struct UploadPipeline {
    storage_dir: PathBuf,
    tx: mpsc::Sender<UploadJob>,
    catalog: Arc<RwLock<HashMap<String, AssetRecord>>>,
}

impl UploadPipeline {
    pub fn start(storage_dir: PathBuf, queue_capacity: usize, minter: Arc<JitChunkMinter>) -> Result<Self> {
        std::fs::create_dir_all(&storage_dir).with_context(|| {
            format!("failed to create upload storage dir {}", storage_dir.display())
        })?;
        let (tx, mut rx) = mpsc::channel::<UploadJob>(queue_capacity.max(1));
        let catalog: Arc<RwLock<HashMap<String, AssetRecord>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let worker_catalog = Arc::clone(&catalog);
        let worker_dir = storage_dir.clone();

        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                if let Some(rec) = worker_catalog.write().await.get_mut(&job.asset_id) {
                    rec.status = UploadStatus::Processing;
                }
                match process_upload(&worker_dir, &job, &minter).await {
                    Ok(record) => {
                        worker_catalog
                            .write()
                            .await
                            .insert(job.asset_id.clone(), record);
                    }
                    Err(e) => {
                        if let Some(rec) = worker_catalog.write().await.get_mut(&job.asset_id) {
                            rec.status = UploadStatus::Failed(format!("{e:#}"));
                        }
                    }
                }
            }
        });

        Ok(Self {
            storage_dir,
            tx,
            catalog,
        })
    }

    pub async fn submit(
        &self,
        filename: String,
        data: Bytes,
        normalize_with_ffmpeg: bool,
    ) -> Result<AssetRecord> {
        if data.is_empty() {
            bail!("upload payload is empty");
        }
        let asset_id = Uuid::new_v4().to_string();
        let file_path = self.storage_dir.join(format!("{asset_id}.mp4"));
        let index_path = self.storage_dir.join(format!("{asset_id}.gop.json"));
        let rec = AssetRecord {
            asset_id: asset_id.clone(),
            filename: filename.clone(),
            sha256: String::new(),
            size_bytes: data.len() as u64,
            file_url: format!("file://{}", file_path.display()),
            index_path: index_path.display().to_string(),
            normalized_loudness: false,
            status: UploadStatus::Queued,
            index_summary: None,
        };
        self.catalog.write().await.insert(asset_id.clone(), rec.clone());
        self.tx
            .send(UploadJob {
                asset_id,
                filename,
                data,
                normalize_with_ffmpeg,
            })
            .await
            .map_err(|_| anyhow::anyhow!("upload worker channel closed"))?;
        Ok(rec)
    }

    pub async fn get(&self, asset_id: &str) -> Option<AssetRecord> {
        self.catalog.read().await.get(asset_id).cloned()
    }

    pub async fn list(&self) -> Vec<AssetRecord> {
        self.catalog.read().await.values().cloned().collect()
    }
}

async fn process_upload(
    storage_dir: &std::path::Path,
    job: &UploadJob,
    minter: &JitChunkMinter,
) -> Result<AssetRecord> {
    let raw_path = storage_dir.join(format!("{}.raw.bin", job.asset_id));
    let final_path = storage_dir.join(format!("{}.mp4", job.asset_id));
    let index_path = storage_dir.join(format!("{}.gop.json", job.asset_id));

    let final_bytes: Bytes = if job.normalize_with_ffmpeg {
        tokio::fs::write(&raw_path, &job.data).await?;
        let out = Command::new("ffmpeg")
            .args([
                "-y",
                "-loglevel",
                "error",
                "-i",
                raw_path.to_str().unwrap(),
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-g",
                "15",
                "-keyint_min",
                "15",
                "-sc_threshold",
                "0",
                "-c:a",
                "aac",
                "-af",
                "loudnorm=I=-16:TP=-1.5:LRA=11",
                "-movflags",
                "+faststart",
                final_path.to_str().unwrap(),
            ])
            .output()
            .await
            .context("failed to execute ffmpeg for upload normalization")?;
        let _ = tokio::fs::remove_file(&raw_path).await;
        if !out.status.success() {
            bail!(
                "ffmpeg normalization failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Bytes::from(tokio::fs::read(&final_path).await?)
    } else {
        tokio::fs::write(&final_path, &job.data).await?;
        job.data.clone()
    };

    let sha256_hex = {
        let mut h = Sha256::new();
        h.update(&final_bytes);
        hex::encode(h.finalize())
    };

    let parsed = mp4::parse_mp4_bytes(&final_bytes)
        .context("failed to parse uploaded MP4 moov / GOP index")?;
    let summary = parsed.summary();
    let json_bytes = serde_json::to_vec_pretty(&summary)?;
    tokio::fs::write(&index_path, json_bytes).await?;

    let file_url = format!("file://{}", final_path.display());
    minter
        .insert_cached_index(file_url.clone(), final_bytes.len() as u64, Arc::new(parsed))
        .await;

    Ok(AssetRecord {
        asset_id: job.asset_id.clone(),
        filename: job.filename.clone(),
        sha256: sha256_hex,
        size_bytes: final_bytes.len() as u64,
        file_url,
        index_path: index_path.display().to_string(),
        normalized_loudness: job.normalize_with_ffmpeg,
        status: UploadStatus::Ready,
        index_summary: Some(summary),
    })
}
