//! Remote Origin Just-In-Time (JIT) Chunk Minter.
//!
//! Connects to remote HTTP/1.1 Range origins (S3-compatible object stores, CDNs,
//! NAS) or local `file://` origins, locates & parses the MP4 `moov` box using
//! minimal aligned Range requests (never downloading full assets!), caches the
//! GOP index, and mints synchronized A/V chunks straight into the `StreamCore`
//! GOP Ring Arena on demand.

use crate::mp4::{self, GopIndexEntry, Mp4MediaIndex, MAX_MOOV_BYTES};
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use http::{header, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use streamcore::{ChunkDesc, Engine, TrackMask};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::net::TcpStream;
use tokio::sync::RwLock;

const HEADER_PREFETCH_BYTES: u64 = 16 * 1024;
const RANGE_COALESCE_GAP_BYTES: u64 = 64 * 1024;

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
    pub moov_cache_hit: bool,
    pub range_requests_delta: u64,
    pub bytes_fetched_delta: u64,
    pub asset_total_bytes: u64,
}

struct CachedAsset {
    total_size: u64,
    index: Arc<Mp4MediaIndex>,
}

/// Abstract byte-range reader for HTTP/1.1 Range origins and local files.
struct RangeReader {
    range_requests: AtomicU64,
    bytes_fetched: AtomicU64,
}

impl RangeReader {
    fn new() -> Self {
        Self {
            range_requests: AtomicU64::new(0),
            bytes_fetched: AtomicU64::new(0),
        }
    }

    async fn total_size(&self, url: &str) -> Result<u64> {
        if let Some(path) = url.strip_prefix("file://") {
            let meta = tokio::fs::metadata(path)
                .await
                .with_context(|| format!("failed to stat local asset {path}"))?;
            return Ok(meta.len());
        }
        let uri: Uri = url.parse().with_context(|| format!("invalid origin URL {url}"))?;
        if uri.scheme_str() != Some("http") {
            bail!("unsupported origin URL scheme in {url} (supported: http://, file://)");
        }
        let (host, port, path_and_query) = parse_http_parts(&uri)?;
        let stream = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect to origin {host}:{port}"))?;
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = Request::builder()
            .method(Method::HEAD)
            .uri(path_and_query)
            .header(header::HOST, format!("{host}:{port}"))
            .header(header::CONNECTION, "close")
            .body(Empty::<Bytes>::new())?;

        let resp = sender.send_request(req).await?;
        if !resp.status().is_success() {
            bail!("origin HEAD {url} returned HTTP {}", resp.status());
        }
        let len = resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| anyhow::anyhow!("origin HEAD {url} missing Content-Length"))?;
        Ok(len)
    }

    /// Fetch closed byte interval `[start, end_inclusive]`.
    async fn fetch_range(&self, url: &str, start: u64, end_inclusive: u64) -> Result<Bytes> {
        if end_inclusive < start {
            bail!("invalid byte range {start}-{end_inclusive}");
        }
        let expected_len = (end_inclusive - start) + 1;

        if let Some(path) = url.strip_prefix("file://") {
            let mut f = tokio::fs::File::open(path).await?;
            f.seek(std::io::SeekFrom::Start(start)).await?;
            let mut buf = vec![0u8; expected_len as usize];
            f.read_exact(&mut buf).await?;
            self.range_requests.fetch_add(1, Ordering::Relaxed);
            self.bytes_fetched.fetch_add(expected_len, Ordering::Relaxed);
            return Ok(Bytes::from(buf));
        }

        let uri: Uri = url.parse().with_context(|| format!("invalid origin URL {url}"))?;
        let (host, port, path_and_query) = parse_http_parts(&uri)?;
        let stream = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect to origin {host}:{port}"))?;
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let range_hdr = format!("bytes={start}-{end_inclusive}");
        let req = Request::builder()
            .method(Method::GET)
            .uri(path_and_query)
            .header(header::HOST, format!("{host}:{port}"))
            .header(header::RANGE, range_hdr.as_str())
            .header(header::CONNECTION, "close")
            .body(Empty::<Bytes>::new())?;

        let resp = sender.send_request(req).await?;
        if resp.status() != StatusCode::PARTIAL_CONTENT {
            bail!(
                "origin GET {url} ({range_hdr}) returned HTTP {} (expected 206 Partial Content)",
                resp.status()
            );
        }
        let data = resp.into_body().collect().await?.to_bytes();
        if data.len() as u64 != expected_len {
            bail!(
                "origin returned {} bytes for {range_hdr} (expected {expected_len})",
                data.len()
            );
        }
        self.range_requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_fetched.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(data)
    }
}

fn parse_http_parts(uri: &Uri) -> Result<(String, u16, String)> {
    let host = uri
        .host()
        .ok_or_else(|| anyhow::anyhow!("missing host in URI {uri}"))?
        .to_string();
    let port = uri.port_u16().unwrap_or(80);
    let pq = uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();
    Ok((host, port, pq))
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
    cache_hits: AtomicU64,
    minted_chunks: AtomicU64,
}

impl Default for JitChunkMinter {
    fn default() -> Self {
        Self::new()
    }
}

impl JitChunkMinter {
    pub fn new() -> Self {
        Self {
            reader: RangeReader::new(),
            cache: RwLock::new(HashMap::new()),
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

    /// Pre-populate cached index (e.g., from UploadPipeline after indexing).
    pub async fn insert_cached_index(&self, url: String, total_size: u64, index: Arc<Mp4MediaIndex>) {
        self.cache
            .write()
            .await
            .insert(url, CachedAsset { total_size, index });
    }

    /// Probe remote asset and parse `moov` using minimal aligned HTTP Range reads.
    pub async fn index_remote_asset(&self, url: &str) -> Result<(u64, Arc<Mp4MediaIndex>, bool)> {
        if let Some(hit) = self.cache.read().await.get(url) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((hit.total_size, Arc::clone(&hit.index), true));
        }

        let total_size = self.reader.total_size(url).await?;
        if total_size < 16 {
            bail!("remote asset {url} too small ({total_size} bytes)");
        }

        let mut offset = 0u64;
        let mut prefetch_base = 0u64;
        let mut prefetch = Bytes::new();

        while offset < total_size {
            let rem = total_size - offset;
            if rem < 8 {
                bail!("truncated top-level box at offset {offset} in {url}");
            }

            // Ensure at least 16 bytes (or remaining file) are inside `prefetch`.
            let need = rem.min(16);
            let in_window = offset >= prefetch_base
                && (offset - prefetch_base) + need <= prefetch.len() as u64;
            if !in_window {
                let end = (offset + HEADER_PREFETCH_BYTES - 1).min(total_size - 1);
                prefetch = self.reader.fetch_range(url, offset, end).await?;
                prefetch_base = offset;
            }

            let rel = (offset - prefetch_base) as usize;
            let hdr = mp4::parse_box_header(&prefetch[rel..], rem)?;

            if &hdr.box_type == b"moov" {
                let body_start = offset + hdr.header_len;
                let body_len = hdr.total_size - hdr.header_len;
                if body_len > MAX_MOOV_BYTES {
                    bail!("remote moov box exceeds cap: {body_len}");
                }
                let body_end = body_start + body_len - 1;
                let moov_bytes = if body_start >= prefetch_base
                    && body_end < prefetch_base + prefetch.len() as u64
                {
                    let rs = (body_start - prefetch_base) as usize;
                    let re = rs + body_len as usize;
                    prefetch.slice(rs..re)
                } else {
                    self.reader.fetch_range(url, body_start, body_end).await?
                };
                let index = Arc::new(mp4::parse_moov_body(&moov_bytes)?);
                self.cache.write().await.insert(
                    url.to_string(),
                    CachedAsset {
                        total_size,
                        index: Arc::clone(&index),
                    },
                );
                return Ok((total_size, index, false));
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
                            end_excl: s.file_offset + u64::from(s.size),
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
                            end_excl: s.file_offset + u64::from(s.size),
                        });
                    }
                }
            }
        }

        let merged = coalesce_spans(raw_spans, RANGE_COALESCE_GAP_BYTES);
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
            let end = off + u64::from(size);
            for (win_start, buf) in &fetched_windows {
                let win_end = win_start + buf.len() as u64;
                if off >= *win_start && end <= win_end {
                    let s = (off - win_start) as usize;
                    return Ok(&buf[s..s + size as usize]);
                }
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
                    engine.publish_chunk(desc, bytes)?;
                    minted_video += 1;
                }
                PendingSample::Audio(s) => {
                    let bytes = slice_sample(s.file_offset, s.size)?;
                    let pts = s.pts_us.saturating_add(pts_rebase_offset_us);
                    let mut desc = ChunkDesc::audio(pts, s.duration_us);
                    desc.dts_us = s.dts_us.saturating_add(pts_rebase_offset_us);
                    engine.publish_chunk(desc, bytes)?;
                    minted_audio += 1;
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
            moov_cache_hit: cache_hit,
            range_requests_delta: self.reader.range_requests.load(Ordering::Relaxed) - req_before,
            bytes_fetched_delta: self.reader.bytes_fetched.load(Ordering::Relaxed) - bytes_before,
            asset_total_bytes: total_size,
        })
    }
}
