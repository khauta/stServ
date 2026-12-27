//! High-capacity asynchronous media upload, optional FFmpeg loudness/codec
//! normalization, SHA-256 verification, and MP4 GOP boundary indexing pipeline.
//!
//! Streaming guarantee: incoming HTTP bodies are streamed directly to a temp
//! file on disk chunk-by-chunk (never buffered in RAM). An RAII `TempFileGuard`
//! deletes partial temp files immediately on error, size-limit rejection, or
//! abrupt client disconnect (future drop). Uploaded MP4s are indexed via the
//! file-backed `JitChunkMinter` range reader so even multi-GiB files never load
//! fully into memory.
//!
//! Finished assets are described by `{id}.asset.json` next to the media, so they
//! survive a restart.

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
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, RwLock, Semaphore};
use uuid::Uuid;

/// Default maximum upload size: 10 GiB (configurable via `SC_MAX_UPLOAD_BYTES`).
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 10u64 * 1024 * 1024 * 1024;
pub const MAX_UPLOAD_BYTES_ENV: &str = "SC_MAX_UPLOAD_BYTES";
const HASH_READ_BUF_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_UPLOADS: usize = 16;
/// A client that sends nothing for this long loses its upload slot.
const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSCODE_TIMEOUT: Duration = Duration::from_secs(2 * 3600);
/// Partial files older than this cannot belong to a running upload.
const STALE_PART_AGE: Duration = Duration::from_secs(24 * 3600);
const MAX_FAILED_RECORDS: usize = 256;

/// Uploads are untrusted, so ffmpeg may only use demuxers for self-contained files.
/// Playlist formats (`concat`, `hls`, `dash`...) would let an upload pull in other
/// users' assets or make network requests.
const FFMPEG_INPUT_GUARD: [&str; 6] = [
    "-protocol_whitelist",
    "file",
    "-format_whitelist",
    "mov,matroska,webm,avi,flv,asf,mpegts,mpeg,mp3,aac,ac3,eac3,flac,wav,w64,aiff,caf,ogg",
    // 8K UHD: a small file can otherwise declare frames that exhaust memory.
    "-max_pixels",
    "35389440",
];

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
    #[error("too many uploads in progress")]
    Busy,
    #[error("no data received for {} seconds", UPLOAD_IDLE_TIMEOUT.as_secs())]
    Idle,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DeleteOutcome {
    Deleted,
    NotFound,
    /// Still queued or processing.
    InUse,
}

type Catalog = Arc<RwLock<HashMap<String, Arc<AssetRecord>>>>;

#[derive(Clone)]
pub struct UploadPipeline {
    storage_dir: PathBuf,
    max_upload_bytes: u64,
    /// Transcodes can take hours, so they queue apart from plain indexing jobs.
    index_tx: mpsc::Sender<UploadJob>,
    transcode_tx: mpsc::Sender<UploadJob>,
    slots: Arc<Semaphore>,
    catalog: Catalog,
    minter: Arc<JitChunkMinter>,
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
        create_private_dir(&storage_dir).with_context(|| {
            format!("failed to create upload storage dir {}", storage_dir.display())
        })?;
        remove_stale_parts(&storage_dir);
        let catalog: Catalog = Arc::new(RwLock::new(load_catalog(&storage_dir)));
        let start_worker = || {
            let (tx, rx) = mpsc::channel(queue_capacity.max(1));
            tokio::spawn(run_jobs(
                rx,
                storage_dir.clone(),
                Arc::clone(&catalog),
                Arc::clone(&minter),
            ));
            tx
        };
        Ok(Self {
            index_tx: start_worker(),
            transcode_tx: start_worker(),
            slots: Arc::new(Semaphore::new(MAX_CONCURRENT_UPLOADS)),
            storage_dir,
            max_upload_bytes,
            catalog,
            minter,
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
    ) -> Result<Arc<AssetRecord>, StreamUploadError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        let _slot = self.slots.try_acquire().map_err(|_| StreamUploadError::Busy)?;
        let filename = clean_filename(&filename);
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

        while let Some(item) = tokio::time::timeout(UPLOAD_IDLE_TIMEOUT, stream.next())
            .await
            .map_err(|_| StreamUploadError::Idle)?
        {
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
        let rec = Arc::new(AssetRecord {
            asset_id: asset_id.clone(),
            filename: filename.clone(),
            sha256: streamed_sha256.clone(),
            size_bytes: written,
            file_url: format!("file://{}", final_path.display()),
            index_path: index_path.display().to_string(),
            normalized_loudness: false,
            status: UploadStatus::Queued,
            index_summary: None,
        });
        self.catalog.write().await.insert(asset_id.clone(), rec.clone());

        let job = UploadJob {
            asset_id: asset_id.clone(),
            filename,
            temp_file: temp_guard,
            size_bytes: written,
            streamed_sha256,
            normalize_with_ffmpeg,
        };
        let queue = if normalize_with_ffmpeg {
            &self.transcode_tx
        } else {
            &self.index_tx
        };
        if let Err(e) = queue.send(job).await {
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
    ) -> Result<Arc<AssetRecord>, StreamUploadError> {
        let single = futures_util::stream::once(async move {
            Ok::<Bytes, std::convert::Infallible>(data)
        });
        self.submit_stream(filename, Box::pin(single), normalize_with_ffmpeg)
            .await
    }

    pub async fn get(&self, asset_id: &str) -> Option<Arc<AssetRecord>> {
        self.catalog.read().await.get(asset_id).cloned()
    }

    pub async fn list(&self) -> Vec<Arc<AssetRecord>> {
        self.catalog.read().await.values().cloned().collect()
    }

    /// Remove a finished or failed asset and its files.
    pub async fn delete(&self, asset_id: &str) -> std::io::Result<DeleteOutcome> {
        let rec = {
            let mut catalog = self.catalog.write().await;
            match catalog.get(asset_id).map(|r| &r.status) {
                None => return Ok(DeleteOutcome::NotFound),
                Some(UploadStatus::Queued | UploadStatus::Processing) => {
                    return Ok(DeleteOutcome::InUse)
                }
                Some(_) => catalog.remove(asset_id),
            }
        };
        if let Some(rec) = rec {
            self.minter.forget(&rec.file_url).await;
        }
        // The id is a catalog key, so these paths cannot leave the storage directory.
        // The record goes first: without it a restart ignores whatever is left.
        for suffix in ["asset.json", "gop.json", "mp4"] {
            match tokio::fs::remove_file(self.storage_dir.join(format!("{asset_id}.{suffix}"))).await {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(DeleteOutcome::Deleted)
    }
}

async fn run_jobs(
    mut rx: mpsc::Receiver<UploadJob>,
    storage_dir: PathBuf,
    catalog: Catalog,
    minter: Arc<JitChunkMinter>,
) {
    let set_status = |id: String, status: UploadStatus| {
        let catalog = Arc::clone(&catalog);
        async move {
            if let Some(rec) = catalog.write().await.get_mut(&id) {
                Arc::make_mut(rec).status = status;
            }
        }
    };
    while let Some(job) = rx.recv().await {
        let asset_id = job.asset_id.clone();
        set_status(asset_id.clone(), UploadStatus::Processing).await;
        match process_upload(&storage_dir, job, &minter).await {
            Ok(record) => {
                catalog.write().await.insert(asset_id, Arc::new(record));
            }
            Err(e) => {
                let mut reason = format!("{e:#}");
                if let Some((cut, _)) = reason.char_indices().nth(500) {
                    reason.truncate(cut);
                }
                set_status(asset_id, UploadStatus::Failed(reason)).await;
                forget_excess_failures(&catalog).await;
            }
        }
    }
}

/// Failed records hold no files, but repeated bad uploads must not grow memory.
async fn forget_excess_failures(catalog: &Catalog) {
    let mut catalog = catalog.write().await;
    let failed: Vec<_> = catalog
        .iter()
        .filter(|(_, r)| matches!(r.status, UploadStatus::Failed(_)))
        .map(|(id, _)| id.clone())
        .collect();
    if failed.len() > MAX_FAILED_RECORDS {
        for id in &failed[..failed.len() / 2] {
            catalog.remove(id);
        }
    }
}

/// The name is only ever shown back to clients; keep it short and printable.
fn clean_filename(name: &str) -> String {
    let name: String = name.chars().filter(|c| !c.is_control()).take(255).collect();
    if name.is_empty() {
        "upload".into()
    } else {
        name
    }
}

/// The default location is under a world-writable `/tmp`, so keep other users out.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

fn files_with_suffix(dir: &Path, suffix: &'static str) -> impl Iterator<Item = PathBuf> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(move |p| p.to_string_lossy().ends_with(suffix))
}

fn remove_stale_parts(dir: &Path) {
    for path in files_with_suffix(dir, ".upload.part") {
        let age = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok());
        if age.is_some_and(|a| a > STALE_PART_AGE) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn load_catalog(dir: &Path) -> HashMap<String, Arc<AssetRecord>> {
    let mut out = HashMap::new();
    for path in files_with_suffix(dir, ".asset.json") {
        let loaded = std::fs::read(&path)
            .map_err(anyhow::Error::from)
            .and_then(|b| Ok(serde_json::from_slice::<AssetRecord>(&b)?));
        let mut rec = match loaded {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("ignoring unreadable asset record {}: {e:#}", path.display());
                continue;
            }
        };
        let Ok(id) = Uuid::parse_str(&rec.asset_id) else {
            continue;
        };
        // Paths are derived again, so the storage directory can be moved.
        let media = dir.join(format!("{id}.mp4"));
        if !media.is_file() {
            tracing::warn!("ignoring asset {id}: its media file is missing");
            continue;
        }
        rec.file_url = format!("file://{}", media.display());
        rec.index_path = dir.join(format!("{id}.gop.json")).display().to_string();
        out.insert(rec.asset_id.clone(), Arc::new(rec));
    }
    out
}

/// Write via a temporary file so a crash never leaves a half-written record.
async fn write_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut tmp = TempFileGuard::new(path.with_extension("json.tmp"));
    let mut f = tokio::fs::File::create(tmp.path()).await?;
    f.write_all(data).await?;
    f.sync_data().await?;
    tokio::fs::rename(tmp.path(), path).await?;
    tmp.disarm();
    Ok(())
}

/// Run an ffmpeg tool with a deadline; it is killed if this future is dropped.
async fn run_tool(cmd: &mut Command, limit: Duration) -> Result<Vec<u8>> {
    let run = cmd
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(limit, run)
        .await
        .map_err(|_| anyhow::anyhow!("timed out after {} seconds", limit.as_secs()))?
        .context("could not be started")?;
    if !out.status.success() {
        bail!("{}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(out.stdout)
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
    let mut cmd = Command::new("ffprobe");
    cmd.args(["-v", "error"])
        .args(FFMPEG_INPUT_GUARD)
        .args([
            "-show_entries",
            "stream=index,codec_type:stream_disposition=attached_pic",
            "-of",
            "json",
        ])
        .arg(path);
    let stdout = run_tool(&mut cmd, PROBE_TIMEOUT).await.context("ffprobe failed")?;
    let json: serde_json::Value =
        serde_json::from_slice(&stdout).context("invalid ffprobe JSON output")?;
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

    // Armed until indexing succeeds, so a rejected file does not stay on disk.
    let mut final_guard = TempFileGuard::new(final_path.clone());
    let mut normalized_loudness = false;
    let (sha256_hex, size_bytes) = if job.normalize_with_ffmpeg {
        let (video_idx, audio_idx) = probe_media_streams(job.temp_file.path()).await?;
        if video_idx.is_none() && audio_idx.is_none() {
            bail!("uploaded media contains no video or audio streams");
        }
        let mut cmd = Command::new("ffmpeg");
        cmd.args(["-y", "-loglevel", "error"])
            .args(FFMPEG_INPUT_GUARD)
            .arg("-i")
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

        run_tool(&mut cmd, TRANSCODE_TIMEOUT)
            .await
            .context("ffmpeg normalization failed")?;
        let hashed = sha256_file_streaming(final_guard.path()).await?;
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
    write_atomic(&index_path, &serde_json::to_vec_pretty(&summary)?).await?;

    let record = AssetRecord {
        asset_id: job.asset_id,
        filename: job.filename,
        sha256: sha256_hex,
        size_bytes,
        file_url,
        index_path: index_path.display().to_string(),
        normalized_loudness,
        status: UploadStatus::Ready,
        index_summary: Some(summary),
    };
    let record_path = storage_dir.join(format!("{}.asset.json", record.asset_id));
    write_atomic(&record_path, &serde_json::to_vec(&record)?).await?;
    final_guard.disarm();
    Ok(record)
}
