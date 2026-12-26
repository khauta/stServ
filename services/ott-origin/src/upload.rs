//! High-capacity asynchronous media upload, optional FFmpeg loudness/codec
//! normalization, SHA-256 verification, and MP4 GOP boundary indexing pipeline.
//!
//! Streaming guarantee: incoming HTTP bodies are streamed directly to a temp
//! file on disk chunk-by-chunk (never buffered in RAM). An RAII `TempFileGuard`
//! deletes partial temp files immediately on error, size-limit rejection, or
//! abrupt client disconnect (future drop). Uploaded MP4s are indexed via the
//! file-backed `JitChunkMinter` range reader so even multi-GiB files never load
//! fully into memory.

use crate::jit_minter::JitChunkMinter;
use crate::mp4::Mp4IndexSummary;
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

/// Default maximum upload size: 10 GiB (configurable via `SC_MAX_UPLOAD_BYTES`).
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 10u64 * 1024 * 1024 * 1024;
pub const MAX_UPLOAD_BYTES_ENV: &str = "SC_MAX_UPLOAD_BYTES";
const HASH_READ_BUF_BYTES: usize = 64 * 1024;

/// Parse `SC_MAX_UPLOAD_BYTES` from the environment, defaulting to 10 GiB.
pub fn max_upload_bytes_from_env() -> Result<u64> {
    match std::env::var(MAX_UPLOAD_BYTES_ENV) {
        Ok(raw) => {
            let trimmed = raw.trim();
            let parsed = trimmed.parse::<u64>().with_context(|| {
                format!("invalid {MAX_UPLOAD_BYTES_ENV}={trimmed:?} (expected positive integer bytes)")
            })?;
            if parsed == 0 {
                bail!("{MAX_UPLOAD_BYTES_ENV} must be greater than zero");
            }
            Ok(parsed)
        }
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_MAX_UPLOAD_BYTES),
        Err(e) => Err(anyhow::anyhow!("failed to read {MAX_UPLOAD_BYTES_ENV}: {e}")),
    }
}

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

/// Deletes its file on drop unless explicitly disarmed after commit/rename.
/// Guarantees cleanup of partial uploads on I/O errors, size-limit aborts,
/// or abrupt client disconnects (when Tokio drops the request handler future).
struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

struct UploadJob {
    asset_id: String,
    filename: String,
    temp_file: TempFileGuard,
    size_bytes: u64,
    streamed_sha256: String,
    normalize_with_ffmpeg: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum StreamUploadError {
    #[error("upload payload is empty")]
    Empty,
    #[error("upload exceeded maximum allowed size of {limit} bytes")]
    TooLarge { limit: u64 },
    #[error("upload stream error: {0}")]
    Stream(String),
    #[error("upload I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("upload queue unavailable: {0}")]
    Queue(String),
}

#[derive(Clone)]
pub struct UploadPipeline {
    storage_dir: PathBuf,
    max_upload_bytes: u64,
    tx: mpsc::Sender<UploadJob>,
    catalog: Arc<RwLock<HashMap<String, AssetRecord>>>,
}

impl UploadPipeline {
    pub fn start(
        storage_dir: PathBuf,
        queue_capacity: usize,
        minter: Arc<JitChunkMinter>,
    ) -> Result<Self> {
        Self::start_with_limit(
            storage_dir,
            queue_capacity,
            minter,
            max_upload_bytes_from_env()?,
        )
    }

    pub fn start_with_limit(
        storage_dir: PathBuf,
        queue_capacity: usize,
        minter: Arc<JitChunkMinter>,
        max_upload_bytes: u64,
    ) -> Result<Self> {
        if max_upload_bytes == 0 {
            bail!("max_upload_bytes must be greater than zero");
        }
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
                let asset_id = job.asset_id.clone();
                if let Some(rec) = worker_catalog.write().await.get_mut(&asset_id) {
                    rec.status = UploadStatus::Processing;
                }
                match process_upload(&worker_dir, job, &minter).await {
                    Ok(record) => {
                        worker_catalog.write().await.insert(asset_id, record);
                    }
                    Err(e) => {
                        if let Some(rec) = worker_catalog.write().await.get_mut(&asset_id) {
                            rec.status = UploadStatus::Failed(format!("{e:#}"));
                        }
                    }
                }
            }
        });

        Ok(Self {
            storage_dir,
            max_upload_bytes,
            tx,
            catalog,
        })
    }

    pub fn max_upload_bytes(&self) -> u64 {
        self.max_upload_bytes
    }

    /// Stream an incoming byte stream straight to a temp `.upload.part` file on
    /// disk while computing SHA-256 incrementally and enforcing `max_upload_bytes`.
    pub async fn submit_stream<S, E>(
        &self,
        filename: String,
        mut stream: S,
        normalize_with_ffmpeg: bool,
    ) -> Result<AssetRecord, StreamUploadError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        let asset_id = Uuid::new_v4().to_string();
        let temp_path = self.storage_dir.join(format!("{asset_id}.upload.part"));
        let final_path = self.storage_dir.join(format!("{asset_id}.mp4"));
        let index_path = self.storage_dir.join(format!("{asset_id}.gop.json"));

        // Guard is armed immediately before opening so any early error or client
        // disconnect removes the partial temp file automatically on drop.
        let temp_guard = TempFileGuard::new(temp_path.clone());
        let mut file = tokio::fs::File::create(temp_guard.path()).await?;

        let mut hasher = Sha256::new();
        let mut written = 0u64;

        while let Some(item) = stream.next().await {
            let chunk = item.map_err(|e| StreamUploadError::Stream(e.to_string()))?;
            if chunk.is_empty() {
                continue;
            }
            let next_total = written
                .checked_add(chunk.len() as u64)
                .ok_or(StreamUploadError::TooLarge {
                    limit: self.max_upload_bytes,
                })?;
            if next_total > self.max_upload_bytes {
                return Err(StreamUploadError::TooLarge {
                    limit: self.max_upload_bytes,
                });
            }
            file.write_all(&chunk).await?;
            hasher.update(&chunk);
            written = next_total;
        }

        if written == 0 {
            return Err(StreamUploadError::Empty);
        }

        file.flush().await?;
        file.sync_data().await?;
        drop(file);

        let streamed_sha256 = hex::encode(hasher.finalize());
        let rec = AssetRecord {
            asset_id: asset_id.clone(),
            filename: filename.clone(),
            sha256: streamed_sha256.clone(),
            size_bytes: written,
            file_url: format!("file://{}", final_path.display()),
            index_path: index_path.display().to_string(),
            normalized_loudness: false,
            status: UploadStatus::Queued,
            index_summary: None,
        };
        self.catalog.write().await.insert(asset_id.clone(), rec.clone());

        let job = UploadJob {
            asset_id: asset_id.clone(),
            filename,
            temp_file: temp_guard,
            size_bytes: written,
            streamed_sha256,
            normalize_with_ffmpeg,
        };
        // Dummy replacement guard avoided: move temp_guard into UploadJob directly.
        if let Err(e) = self.tx.send(job).await {
            self.catalog.write().await.remove(&asset_id);
            return Err(StreamUploadError::Queue(e.to_string()));
        }
        Ok(rec)
    }

    pub async fn submit(
        &self,
        filename: String,
        data: Bytes,
        normalize_with_ffmpeg: bool,
    ) -> Result<AssetRecord, StreamUploadError> {
        let single = futures_util::stream::once(async move {
            Ok::<Bytes, std::convert::Infallible>(data)
        });
        self.submit_stream(filename, Box::pin(single), normalize_with_ffmpeg)
            .await
    }

    pub async fn get(&self, asset_id: &str) -> Option<AssetRecord> {
        self.catalog.read().await.get(asset_id).cloned()
    }

    pub async fn list(&self) -> Vec<AssetRecord> {
        self.catalog.read().await.values().cloned().collect()
    }
}

async fn sha256_file_streaming(path: &Path) -> Result<(String, u64)> {
    let mut f = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; HASH_READ_BUF_BYTES];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), total))
}

/// Returns `(first_real_video_stream_index, first_audio_stream_index)`.
/// Ignores embedded cover art (`disposition.attached_pic == 1`) so MP3/FLAC/M4A
/// files with album artwork normalize cleanly as audio-only MP4s.
async fn probe_media_streams(path: &Path) -> Result<(Option<u64>, Option<u64>)> {
    let out = Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=index,codec_type:stream_disposition=attached_pic",
            "-of",
            "json",
        ])
        .arg(path)
        .output()
        .await
        .context("failed to execute ffprobe to inspect uploaded streams")?;
    if !out.status.success() {
        bail!(
            "ffprobe failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let json: serde_json::Value =
        serde_json::from_slice(&out.stdout).context("invalid ffprobe JSON output")?;
    let streams = json
        .get("streams")
        .and_then(|v| v.as_array())
        .context("ffprobe output missing streams array")?;

    let mut video_idx = None;
    let mut audio_idx = None;
    for s in streams {
        let Some(idx) = s.get("index").and_then(|v| v.as_u64()) else {
            continue;
        };
        let codec_type = s.get("codec_type").and_then(|v| v.as_str()).unwrap_or("");
        let attached_pic = s
            .pointer("/disposition/attached_pic")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if codec_type == "video" && attached_pic == 0 && video_idx.is_none() {
            video_idx = Some(idx);
        } else if codec_type == "audio" && audio_idx.is_none() {
            audio_idx = Some(idx);
        }
    }
    Ok((video_idx, audio_idx))
}

async fn process_upload(
    storage_dir: &Path,
    mut job: UploadJob,
    minter: &JitChunkMinter,
) -> Result<AssetRecord> {
    let final_path = storage_dir.join(format!("{}.mp4", job.asset_id));
    let index_path = storage_dir.join(format!("{}.gop.json", job.asset_id));

    let mut normalized_loudness = false;
    let (sha256_hex, size_bytes) = if job.normalize_with_ffmpeg {
        let (video_idx, audio_idx) = probe_media_streams(job.temp_file.path()).await?;
        if video_idx.is_none() && audio_idx.is_none() {
            bail!("uploaded media contains no video or audio streams");
        }
        let mut final_guard = TempFileGuard::new(final_path.clone());
        let mut cmd = Command::new("ffmpeg");
        cmd.args(["-y", "-loglevel", "error", "-i"])
            .arg(job.temp_file.path());

        if let Some(vi) = video_idx {
            cmd.args([
                "-map",
                &format!("0:{vi}"),
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-preset",
                "ultrafast",
                "-g",
                "15",
                "-keyint_min",
                "15",
                "-sc_threshold",
                "0",
            ]);
        } else {
            cmd.arg("-vn");
        }

        if let Some(ai) = audio_idx {
            cmd.args([
                "-map",
                &format!("0:{ai}"),
                "-c:a",
                "aac",
                "-af",
                "loudnorm=I=-16:TP=-1.5:LRA=11",
            ]);
            normalized_loudness = true;
        } else {
            cmd.arg("-an");
        }

        cmd.args(["-movflags", "+faststart"]).arg(final_guard.path());

        let out = cmd
            .output()
            .await
            .context("failed to execute ffmpeg for upload normalization")?;
        if !out.status.success() {
            bail!(
                "ffmpeg normalization failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        let hashed = sha256_file_streaming(final_guard.path()).await?;
        final_guard.disarm();
        // `job.temp_file` is cleaned up automatically when `job` drops.
        hashed
    } else {
        tokio::fs::rename(job.temp_file.path(), &final_path)
            .await
            .context("failed to commit uploaded temp file")?;
        job.temp_file.disarm();
        (job.streamed_sha256.clone(), job.size_bytes)
    };

    // Index via file-backed RangeReader (reads only box headers + moov, never the full file).
    let file_url = format!("file://{}", final_path.display());
    let (_total, parsed, _hit) = minter
        .index_remote_asset(&file_url)
        .await
        .context("failed to parse uploaded MP4 moov / GOP index")?;
    let summary = parsed.summary();
    let json_bytes = serde_json::to_vec_pretty(&summary)?;
    tokio::fs::write(&index_path, json_bytes).await?;

    Ok(AssetRecord {
        asset_id: job.asset_id,
        filename: job.filename,
        sha256: sha256_hex,
        size_bytes,
        file_url,
        index_path: index_path.display().to_string(),
        normalized_loudness,
        status: UploadStatus::Ready,
        index_summary: Some(summary),
    })
}
