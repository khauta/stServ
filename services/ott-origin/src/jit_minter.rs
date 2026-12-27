//! Remote Origin Just-In-Time (JIT) Chunk Minter.
//!
//! Connects to remote HTTP/1.1 Range origins (S3-compatible object stores, CDNs,
//! NAS) or local `file://` origins, locates & parses the MP4 `moov` box using
//! minimal aligned Range requests (never downloading full assets!), caches the
//! GOP index, and mints synchronized A/V chunks straight into the `StreamCore`
//! GOP Ring Arena on demand.

use crate::mp4::{self, GopIndexEntry, Mp4MediaIndex, MAX_MOOV_BYTES};
use crate::source_policy::SourcePolicy;
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use http::{header, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use streamcore::{ChunkDesc, Engine, ScError, TrackMask};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::net::TcpStream;
use tokio::sync::{RwLock, Semaphore};

const HEADER_PREFETCH_BYTES: u64 = 16 * 1024;
const RANGE_COALESCE_GAP_BYTES: u64 = 64 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const IDLE_CONNECTION_TTL: Duration = Duration::from_secs(20);
const MAX_IDLE_PER_ORIGIN: usize = 4;
/// Largest single read, and the most one GOP may pull into memory in total.
const MAX_RANGE_BYTES: u64 = 128 * 1024 * 1024;
const MAX_TOP_LEVEL_BOXES: usize = 4096;
/// An index costs about 72 bytes per sample, and a tiny file can declare millions,
/// so the cache is bounded by samples as well as entries.
const MAX_CACHED_SAMPLES: usize = 4_000_000;
const MAX_CACHED_ASSETS: usize = 1024;
/// Remote files can be replaced under the same URL; local uploads never are.
const REMOTE_INDEX_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OriginFetchStats {
    pub range_requests: u64,
    pub bytes_fetched: u64,
    pub cache_hits: u64,
    pub minted_chunks: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MintResult {
    pub url: String,
    pub gop_id: u64,
    pub start_pts_us: i64,
    pub end_pts_us: i64,
    pub minted_audio_chunks: usize,
    pub minted_video_chunks: usize,
    /// Chunks skipped because the channel's cache had no room for them.
    #[serde(default)]
    pub dropped_chunks: usize,
    pub moov_cache_hit: bool,
    pub range_requests_delta: u64,
    pub bytes_fetched_delta: u64,
    pub asset_total_bytes: u64,
}

struct CachedAsset {
    total_size: u64,
    index: Arc<Mp4MediaIndex>,
    loaded_at: Instant,
    last_used: AtomicU64,
}

impl CachedAsset {
    fn samples(&self) -> usize {
        [&self.index.video, &self.index.audio]
            .into_iter()
            .flatten()
            .map(|t| t.samples.len())
            .sum()
    }
}

type HttpSender = hyper::client::conn::http1::SendRequest<Empty<Bytes>>;

/// Byte-range reader for HTTP/1.1 Range origins and local files.
struct RangeReader {
    policy: SourcePolicy,
    /// Idle keep-alive connections by authority, so a mint does not pay for a new
    /// TCP handshake on every range.
    idle: Mutex<HashMap<String, Vec<(Instant, HttpSender)>>>,
    range_requests: AtomicU64,
    bytes_fetched: AtomicU64,
}

impl RangeReader {
    fn new(policy: SourcePolicy) -> Self {
        Self {
            policy,
            idle: Mutex::default(),
            range_requests: AtomicU64::new(0),
            bytes_fetched: AtomicU64::new(0),
        }
    }

    async fn total_size(&self, url: &str) -> Result<u64> {
        if let Some(path) = url.strip_prefix("file://") {
            let path = self.policy.resolve_file(path).await?;
            let meta = tokio::fs::metadata(&path).await.context("failed to stat local asset")?;
            if !meta.is_file() {
                bail!("local asset is not a regular file");
            }
            return Ok(meta.len());
        }
        let (head, _) = self.http(url, Method::HEAD, None).await?;
        if !head.status.is_success() {
            bail!("origin HEAD {url} returned HTTP {}", head.status);
        }
        head.headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| anyhow::anyhow!("origin HEAD {url} missing Content-Length"))
    }

    /// Fetch closed byte interval `[start, end_inclusive]`.
    async fn fetch_range(&self, url: &str, start: u64, end_inclusive: u64) -> Result<Bytes> {
        if end_inclusive < start {
            bail!("invalid byte range {start}-{end_inclusive}");
        }
        let expected_len = (end_inclusive - start).saturating_add(1);
        if expected_len > MAX_RANGE_BYTES {
            bail!("byte range of {expected_len} bytes exceeds the {MAX_RANGE_BYTES} byte limit");
        }

        let data = if let Some(path) = url.strip_prefix("file://") {
            let path = self.policy.resolve_file(path).await?;
            let mut f = tokio::fs::File::open(path).await?;
            f.seek(std::io::SeekFrom::Start(start)).await?;
            let mut buf = vec![0u8; expected_len as usize];
            f.read_exact(&mut buf).await?;
            Bytes::from(buf)
        } else {
            let range = format!("bytes={start}-{end_inclusive}");
            let (head, data) = self.http(url, Method::GET, Some((&range, expected_len))).await?;
            if head.status != StatusCode::PARTIAL_CONTENT {
                bail!(
                    "origin GET {url} ({range}) returned HTTP {} (expected 206 Partial Content)",
                    head.status
                );
            }
            if data.len() as u64 != expected_len {
                bail!("origin returned {} bytes for {range} (expected {expected_len})", data.len());
            }
            data
        };
        self.range_requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_fetched.fetch_add(expected_len, Ordering::Relaxed);
        Ok(data)
    }

    async fn http(
        &self,
        url: &str,
        method: Method,
        range: Option<(&str, u64)>,
    ) -> Result<(http::response::Parts, Bytes)> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.http_inner(url, method, range))
            .await
            .map_err(|_| anyhow::anyhow!("origin did not answer within {REQUEST_TIMEOUT:?}"))?
    }

    async fn http_inner(
        &self,
        url: &str,
        method: Method,
        range: Option<(&str, u64)>,
    ) -> Result<(http::response::Parts, Bytes)> {
        let uri: Uri = url.parse().with_context(|| format!("invalid origin URL {url}"))?;
        if uri.scheme_str() != Some("http") {
            bail!("unsupported origin URL scheme in {url} (supported: http://, file://)");
        }
        let host = uri.host().context("origin URL has no host")?;
        let port = uri.port_u16().unwrap_or(80);
        let key = format!("{host}:{port}");
        loop {
            let reused = self.take_idle(&key);
            let from_pool = reused.is_some();
            let mut sender = match reused {
                Some(s) => s,
                None => self.connect(host, port).await?,
            };
            let mut req = Request::builder()
                .method(method.clone())
                .uri(uri.path_and_query().map_or("/", |p| p.as_str()))
                .header(header::HOST, &key);
            if let Some((r, _)) = range {
                req = req.header(header::RANGE, r);
            }
            let resp = match sender.send_request(req.body(Empty::<Bytes>::new())?).await {
                Ok(r) => r,
                // The origin may close an idle connection at any time; use a fresh one.
                Err(_) if from_pool => continue,
                Err(e) => return Err(e.into()),
            };
            let (head, body) = resp.into_parts();
            // Error pages and ignored Range headers are not worth downloading.
            let limit = match range {
                Some((_, len)) if head.status == StatusCode::PARTIAL_CONTENT => len as usize,
                _ if method == Method::HEAD => 0,
                _ => return Ok((head, Bytes::new())),
            };
            let data = Limited::new(body, limit)
                .collect()
                .await
                .map_err(|e| anyhow::anyhow!("origin response body failed: {e}"))?
                .to_bytes();
            if sender.ready().await.is_ok() {
                self.put_idle(key, sender);
            }
            return Ok((head, data));
        }
    }

    async fn connect(&self, host: &str, port: u16) -> Result<HttpSender> {
        let addrs = self.policy.resolve_host(host, port).await?;
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addrs[..]))
            .await
            .map_err(|_| anyhow::anyhow!("timed out connecting to origin {host}:{port}"))?
            .with_context(|| format!("failed to connect to origin {host}:{port}"))?;
        let _ = stream.set_nodelay(true);
        let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(sender)
    }

    fn take_idle(&self, key: &str) -> Option<HttpSender> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        let list = idle.get_mut(key)?;
        while let Some((since, sender)) = list.pop() {
            if since.elapsed() < IDLE_CONNECTION_TTL && sender.is_ready() {
                return Some(sender);
            }
        }
        idle.remove(key);
        None
    }

    fn put_idle(&self, key: String, sender: HttpSender) {
        if sender.is_closed() {
            return;
        }
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        idle.retain(|_, list| {
            list.retain(|(since, s)| since.elapsed() < IDLE_CONNECTION_TTL && !s.is_closed());
            !list.is_empty()
        });
        let list = idle.entry(key).or_default();
        if list.len() < MAX_IDLE_PER_ORIGIN {
            list.push((Instant::now(), sender));
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Span {
    start: u64,
    end_excl: u64,
}

fn coalesce_spans(mut spans: Vec<Span>, gap_threshold: u64) -> Vec<Span> {
    if spans.is_empty() {
        return spans;
    }
    spans.sort_by_key(|s| s.start);
    let mut merged = Vec::with_capacity(spans.len());
    let mut cur = spans[0];
    for s in spans.into_iter().skip(1) {
        if s.start <= cur.end_excl.saturating_add(gap_threshold) {
            cur.end_excl = cur.end_excl.max(s.end_excl);
        } else {
            merged.push(cur);
            cur = s;
        }
    }
    merged.push(cur);
    merged
}

/// On-demand JIT Chunk Minter backed by a metadata cache and aligned Range reader.
pub struct JitChunkMinter {
    reader: RangeReader,
    cache: RwLock<HashMap<String, CachedAsset>>,
    clock: AtomicU64,
    /// Bound concurrent index builds, which can each need hundreds of MiB. Local and
    /// remote are separate so slow origins cannot delay playback of uploads.
    local_indexers: Semaphore,
    remote_indexers: Semaphore,
    cache_hits: AtomicU64,
    minted_chunks: AtomicU64,
}

impl Default for JitChunkMinter {
    fn default() -> Self {
        Self::new()
    }
}

impl JitChunkMinter {
    /// Unrestricted: only for URLs the caller itself trusts.
    pub fn new() -> Self {
        Self::with_policy(SourcePolicy::Unrestricted)
    }

    /// Check every URL against `policy`. Required when URLs come from clients.
    pub fn with_policy(policy: SourcePolicy) -> Self {
        Self {
            reader: RangeReader::new(policy),
            cache: RwLock::new(HashMap::new()),
            clock: AtomicU64::new(0),
            local_indexers: Semaphore::new(2),
            remote_indexers: Semaphore::new(8),
            cache_hits: AtomicU64::new(0),
            minted_chunks: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> OriginFetchStats {
        OriginFetchStats {
            range_requests: self.reader.range_requests.load(Ordering::Relaxed),
            bytes_fetched: self.reader.bytes_fetched.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            minted_chunks: self.minted_chunks.load(Ordering::Relaxed),
        }
    }

    /// Reject a URL this minter would refuse to open, before it is scheduled.
    pub async fn check_url(&self, url: &str) -> Result<()> {
        if let Some(path) = url.strip_prefix("file://") {
            return self.reader.policy.resolve_file(path).await.map(drop);
        }
        let uri: Uri = url.parse().with_context(|| format!("invalid origin URL {url}"))?;
        if uri.scheme_str() != Some("http") || uri.host().is_none() {
            bail!("unsupported origin URL {url} (supported: http://, file://)");
        }
        Ok(())
    }

    /// Pre-populate cached index (e.g., from UploadPipeline after indexing).
    pub async fn insert_cached_index(&self, url: String, total_size: u64, index: Arc<Mp4MediaIndex>) {
        let entry = CachedAsset {
            total_size,
            index,
            loaded_at: Instant::now(),
            last_used: AtomicU64::new(self.clock.fetch_add(1, Ordering::Relaxed)),
        };
        let mut cache = self.cache.write().await;
        cache.remove(&url);
        let mut samples = entry.samples() + cache.values().map(CachedAsset::samples).sum::<usize>();
        while !cache.is_empty() && (samples > MAX_CACHED_SAMPLES || cache.len() >= MAX_CACHED_ASSETS) {
            let oldest = cache
                .iter()
                .min_by_key(|(_, a)| a.last_used.load(Ordering::Relaxed))
                .map(|(k, _)| k.clone());
            if let Some(gone) = oldest.and_then(|k| cache.remove(&k)) {
                samples -= gone.samples();
            }
        }
        cache.insert(url, entry);
    }

    pub async fn forget(&self, url: &str) {
        self.cache.write().await.remove(url);
    }

    async fn cached(&self, url: &str) -> Option<(u64, Arc<Mp4MediaIndex>, bool)> {
        let cache = self.cache.read().await;
        let hit = cache.get(url)?;
        if !url.starts_with("file://") && hit.loaded_at.elapsed() > REMOTE_INDEX_TTL {
            return None;
        }
        hit.last_used
            .store(self.clock.fetch_add(1, Ordering::Relaxed), Ordering::Relaxed);
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        Some((hit.total_size, Arc::clone(&hit.index), true))
    }

    /// Probe remote asset and parse `moov` using minimal aligned HTTP Range reads.
    pub async fn index_remote_asset(&self, url: &str) -> Result<(u64, Arc<Mp4MediaIndex>, bool)> {
        if let Some(hit) = self.cached(url).await {
            return Ok(hit);
        }
        let slots = if url.starts_with("file://") {
            &self.local_indexers
        } else {
            &self.remote_indexers
        };
        let _slot = slots.acquire().await?;
        // Someone else may have indexed it while this call was queued.
        if let Some(hit) = self.cached(url).await {
            return Ok(hit);
        }
        let (total_size, moov) = self.fetch_moov(url).await?;
        // Expanding sample tables is CPU work that would stall other connections.
        let index = tokio::task::spawn_blocking(move || mp4::parse_moov_body(&moov)).await??;
        let index = Arc::new(index);
        self.insert_cached_index(url.to_string(), total_size, Arc::clone(&index))
            .await;
        Ok((total_size, index, false))
    }

    async fn fetch_moov(&self, url: &str) -> Result<(u64, Bytes)> {
        let total_size = self.reader.total_size(url).await?;
        if total_size < 16 {
            bail!("remote asset {url} too small ({total_size} bytes)");
        }

        let mut offset = 0u64;
        let mut prefetch_base = 0u64;
        let mut prefetch = Bytes::new();

        for _ in 0..MAX_TOP_LEVEL_BOXES {
            if offset >= total_size {
                break;
            }
            let rem = total_size - offset;
            if rem < 8 {
                bail!("truncated top-level box at offset {offset} in {url}");
            }

            // Ensure at least 16 bytes (or remaining file) are inside `prefetch`.
            let need = rem.min(16);
            let in_window = offset >= prefetch_base
                && (offset - prefetch_base) + need <= prefetch.len() as u64;
            if !in_window {
                let end = offset.saturating_add(HEADER_PREFETCH_BYTES - 1).min(total_size - 1);
                prefetch = self.reader.fetch_range(url, offset, end).await?;
                prefetch_base = offset;
            }

            let rel = (offset - prefetch_base) as usize;
            let hdr = mp4::parse_box_header(&prefetch[rel..], rem)?;

            if &hdr.box_type == b"moov" {
                let body_start = offset + hdr.header_len;
                let body_len = hdr.total_size - hdr.header_len;
                if body_len == 0 {
                    bail!("empty moov box in {url}");
                }
                if body_len > MAX_MOOV_BYTES {
                    bail!("remote moov box exceeds cap: {body_len}");
                }
                let body_end = body_start + body_len - 1;
                let in_prefetch = body_start >= prefetch_base
                    && body_end < prefetch_base + prefetch.len() as u64;
                let moov = if in_prefetch {
                    let rs = (body_start - prefetch_base) as usize;
                    prefetch.slice(rs..rs + body_len as usize)
                } else {
                    self.reader.fetch_range(url, body_start, body_end).await?
                };
                return Ok((total_size, moov));
            }

            offset = offset
                .checked_add(hdr.total_size)
                .ok_or_else(|| anyhow::anyhow!("box offset overflow in {url}"))?;
        }

        bail!("no `moov` box found in remote asset {url}");
    }

    /// Mint one GOP (by `gop_id` or `target_pts_us`) on demand straight into `engine`.
    /// Only fetches the coalesced byte ranges needed for the requested tracks!
    pub async fn mint_gop_into_engine(
        &self,
        url: &str,
        gop_id: Option<u64>,
        target_pts_us: Option<i64>,
        tracks: TrackMask,
        pts_rebase_offset_us: i64,
        engine: &Engine,
    ) -> Result<MintResult> {
        let req_before = self.reader.range_requests.load(Ordering::Relaxed);
        let bytes_before = self.reader.bytes_fetched.load(Ordering::Relaxed);

        let (total_size, index, cache_hit) = self.index_remote_asset(url).await?;
        let gop: &GopIndexEntry = match (gop_id, target_pts_us) {
            (Some(id), _) => index
                .gops
                .get(id as usize)
                .ok_or_else(|| anyhow::anyhow!("gop_id {id} out of range ({} gops)", index.gops.len()))?,
            (None, Some(pts)) => index
                .find_gop_by_pts(pts)
                .ok_or_else(|| anyhow::anyhow!("no GOP found for pts_us={pts}"))?,
            (None, None) => index
                .gops
                .first()
                .ok_or_else(|| anyhow::anyhow!("asset contains zero GOPs"))?,
        };

        // Gather only the byte spans needed for the requested tracks.
        let mut raw_spans = Vec::new();
        let want_video = tracks.contains(TrackMask::VIDEO);
        let want_audio = tracks.contains(TrackMask::AUDIO);

        if want_video {
            if let Some(ref v) = index.video {
                for s in &v.samples[gop.video_start_sample..gop.video_end_sample] {
                    if s.size > 0 {
                        raw_spans.push(Span {
                            start: s.file_offset,
                            end_excl: s.file_offset.saturating_add(u64::from(s.size)),
                        });
                    }
                }
            }
        }
        if want_audio {
            if let Some(ref a) = index.audio {
                for s in &a.samples[gop.audio_start_sample..gop.audio_end_sample] {
                    if s.size > 0 {
                        raw_spans.push(Span {
                            start: s.file_offset,
                            end_excl: s.file_offset.saturating_add(u64::from(s.size)),
                        });
                    }
                }
            }
        }

        let merged = coalesce_spans(raw_spans, RANGE_COALESCE_GAP_BYTES);
        let total: u64 = merged.iter().map(|s| s.end_excl - s.start).sum();
        if total > MAX_RANGE_BYTES {
            bail!("GOP needs {total} bytes, more than the {MAX_RANGE_BYTES} byte limit");
        }
        let mut fetched_windows: Vec<(u64, Bytes)> = Vec::with_capacity(merged.len());
        for span in merged {
            if span.end_excl > total_size {
                bail!("sample range {:?} exceeds asset length {total_size}", span);
            }
            let data = self
                .reader
                .fetch_range(url, span.start, span.end_excl - 1)
                .await?;
            fetched_windows.push((span.start, data));
        }

        let slice_sample = |off: u64, size: u32| -> Result<&[u8]> {
            // Windows are sorted and disjoint: only the last one starting at or before
            // `off` can hold the sample.
            let at = fetched_windows.partition_point(|(start, _)| *start <= off);
            if let Some((start, buf)) = at.checked_sub(1).map(|i| &fetched_windows[i]) {
                let rel = (off - start) as usize;
                if let Some(data) = buf.get(rel..rel.saturating_add(size as usize)) {
                    return Ok(data);
                }
            }
            if size == 0 {
                return Ok(&[]);
            }
            bail!("missing fetched range for sample offset={off}, size={size}")
        };

        // Merge video & audio samples in ascending PTS order so the arena stays aligned.
        enum PendingSample<'a> {
            Video(&'a mp4::SampleEntry),
            Audio(&'a mp4::SampleEntry),
        }
        let mut ordered = Vec::new();
        if want_video {
            if let Some(ref v) = index.video {
                for s in &v.samples[gop.video_start_sample..gop.video_end_sample] {
                    ordered.push((s.dts_us, 0u8, PendingSample::Video(s)));
                }
            }
        }
        if want_audio {
            if let Some(ref a) = index.audio {
                for s in &a.samples[gop.audio_start_sample..gop.audio_end_sample] {
                    ordered.push((s.dts_us, 1u8, PendingSample::Audio(s)));
                }
            }
        }
        // Emit in decode order (DTS), keeping the IDR sync frame first so the
        // StreamCore GOP Ring Arena always opens each GOP cleanly on a keyframe
        // even when B-frames with ctts reordering are present.
        ordered.sort_by_key(|(dts, kind_order, sample)| {
            let sync_prio = match sample {
                PendingSample::Video(s) if s.is_sync => 0u8,
                PendingSample::Audio(_) => 1u8,
                PendingSample::Video(_) => 2u8,
            };
            (*dts, sync_prio, *kind_order)
        });

        // A full or pinned arena costs this one chunk; failing would repeat the whole
        // GOP on the next step and stall a linear channel.
        let mut dropped = 0usize;
        let mut publish = |desc, bytes: &[u8]| match engine.publish_chunk(desc, bytes) {
            Ok(_) => Ok(1),
            Err(ScError::ArenaPinned | ScError::ArenaFull) => {
                dropped += 1;
                Ok(0)
            }
            Err(e) => Err(e),
        };
        let mut minted_audio = 0usize;
        let mut minted_video = 0usize;
        for (_, _, item) in ordered {
            match item {
                PendingSample::Video(s) => {
                    let bytes = slice_sample(s.file_offset, s.size)?;
                    let pts = s.pts_us.saturating_add(pts_rebase_offset_us);
                    let mut desc = if s.is_sync {
                        ChunkDesc::video_i(pts, s.duration_us)
                    } else {
                        ChunkDesc::video_p(pts, s.duration_us)
                    };
                    desc.dts_us = s.dts_us.saturating_add(pts_rebase_offset_us);
                    minted_video += publish(desc, bytes)?;
                }
                PendingSample::Audio(s) => {
                    let bytes = slice_sample(s.file_offset, s.size)?;
                    let pts = s.pts_us.saturating_add(pts_rebase_offset_us);
                    let mut desc = ChunkDesc::audio(pts, s.duration_us);
                    desc.dts_us = s.dts_us.saturating_add(pts_rebase_offset_us);
                    minted_audio += publish(desc, bytes)?;
                }
            }
        }

        self.minted_chunks
            .fetch_add((minted_audio + minted_video) as u64, Ordering::Relaxed);

        Ok(MintResult {
            url: url.to_string(),
            gop_id: gop.gop_id,
            start_pts_us: gop.start_pts_us.saturating_add(pts_rebase_offset_us),
            end_pts_us: gop.end_pts_us.saturating_add(pts_rebase_offset_us),
            minted_audio_chunks: minted_audio,
            minted_video_chunks: minted_video,
            dropped_chunks: dropped,
            moov_cache_hit: cache_hit,
            range_requests_delta: self.reader.range_requests.load(Ordering::Relaxed) - req_before,
            bytes_fetched_delta: self.reader.bytes_fetched.load(Ordering::Relaxed) - bytes_before,
            asset_total_bytes: total_size,
        })
    }
}
