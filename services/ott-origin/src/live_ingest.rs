//! Real-time live ingest accepting CRC-32C-framed `"MOQ1"` feeds and rebasing
//! timestamps monotonically across publisher reconnects.

use crate::cmaf::CmafTrackKind;
use crate::live_hls::LiveHls;
use anyhow::{bail, Result};
use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use streamcore::moq::{self, MoqMsgType, MOQ_HEADER_BYTES, MOQ_MAX_PAYLOAD_BYTES, MOQ_OVERHEAD_BYTES};
use streamcore::{ChunkDesc, ChunkFlags, Engine, FrameType, ScError, TrackMask};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LiveIngestStats {
    pub live_active: bool,
    pub chunks_ingested: u64,
    pub gops_ingested: u64,
    pub bytes_ingested: u64,
    pub bad_crc_frames: u64,
    pub reconnects: u64,
    /// Frames not fanned out because a slow subscriber pinned the arena.
    #[serde(default)]
    pub arena_drops: u64,
    pub last_pts_us: i64,
    pub last_end_pts_us: i64,
}

pub struct LiveIngestState {
    active: AtomicBool,
    chunks: AtomicU64,
    gops: AtomicU64,
    bytes: AtomicU64,
    bad_crc: AtomicU64,
    reconnects: AtomicU64,
    arena_drops: AtomicU64,
    last_out_pts_us: AtomicI64,
    last_out_end_us: AtomicI64,
    session_count: AtomicU64,
}

impl Default for LiveIngestState {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveIngestState {
    pub fn new() -> Self {
        Self {
            active: AtomicBool::new(false),
            chunks: AtomicU64::new(0),
            gops: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            bad_crc: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            arena_drops: AtomicU64::new(0),
            last_out_pts_us: AtomicI64::new(0),
            last_out_end_us: AtomicI64::new(0),
            session_count: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> LiveIngestStats {
        LiveIngestStats {
            live_active: self.active.load(Ordering::Acquire),
            chunks_ingested: self.chunks.load(Ordering::Relaxed),
            gops_ingested: self.gops.load(Ordering::Relaxed),
            bytes_ingested: self.bytes.load(Ordering::Relaxed),
            bad_crc_frames: self.bad_crc.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            arena_drops: self.arena_drops.load(Ordering::Relaxed),
            last_pts_us: self.last_out_pts_us.load(Ordering::Relaxed),
            last_end_pts_us: self.last_out_end_us.load(Ordering::Relaxed),
        }
    }

    /// Start the channel's single live publishing session, or `None` if one is active.
    pub fn begin<'a>(&'a self, engine: &'a Engine, hls: &'a LiveHls) -> Option<IngestSession<'a>> {
        if self.active.swap(true, Ordering::AcqRel) {
            return None;
        }
        let prev_sessions = self.session_count.fetch_add(1, Ordering::Relaxed);
        if prev_sessions > 0 {
            self.reconnects.fetch_add(1, Ordering::Relaxed);
        }
        Some(IngestSession {
            state: self,
            engine,
            hls,
            buf: BytesMut::new(),
            consumed: 0,
            first_session: prev_sessions == 0,
            base_after_prev: self.last_out_end_us.load(Ordering::Relaxed),
            pts_offset: None,
        })
    }
}

/// Incremental decoder for one publisher connection. Frames are published as soon
/// as they are complete, so a long-lived chunked request streams in real time.
pub struct IngestSession<'a> {
    state: &'a LiveIngestState,
    engine: &'a Engine,
    hls: &'a LiveHls,
    /// Undecoded tail; never more than one maximum-size frame plus one input block.
    buf: BytesMut,
    consumed: u64,
    first_session: bool,
    base_after_prev: i64,
    pts_offset: Option<i64>,
}

impl Drop for IngestSession<'_> {
    fn drop(&mut self) {
        self.hls.flush();
        self.state.active.store(false, Ordering::Release);
    }
}

impl IngestSession<'_> {
    pub fn feed(&mut self, data: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(data);
        while self.buf.len() >= MOQ_HEADER_BYTES {
            let payload_len = u32::from_be_bytes(self.buf[40..44].try_into().unwrap()) as usize;
            if payload_len > MOQ_MAX_PAYLOAD_BYTES {
                bail!("live MoQ payload exceeds safety cap: {payload_len}");
            }
            let frame_len = MOQ_OVERHEAD_BYTES + payload_len;
            if self.buf.len() < frame_len {
                break;
            }
            let frame = self.buf.split_to(frame_len);
            self.publish(&frame)?;
            self.consumed += frame_len as u64;
        }
        Ok(())
    }

    /// End of stream: fails if the publisher stopped in the middle of a frame.
    pub fn finish(self) -> Result<LiveIngestStats> {
        if !self.buf.is_empty() {
            bail!("truncated live MoQ frame at byte offset {}", self.consumed);
        }
        let state = self.state;
        drop(self); // Ends the session, so the returned stats show it inactive.
        Ok(state.stats())
    }

    fn publish(&mut self, frame: &[u8]) -> Result<()> {
        let st = self.state;
        let (hdr, payload, _) = match moq::decode_frame(frame) {
            Ok(v) => v,
            Err(e) => {
                st.bad_crc.fetch_add(1, Ordering::Relaxed);
                bail!("invalid live MoQ frame at {}: {e}", self.consumed);
            }
        };
        if hdr.msg_type != MoqMsgType::Object {
            return Ok(());
        }

        // Rebase incoming timestamps so reconnects stay strictly monotonic.
        let offset = *self.pts_offset.get_or_insert_with(|| {
            if self.first_session && hdr.pts_us >= self.base_after_prev {
                0
            } else {
                self.base_after_prev.saturating_sub(hdr.pts_us)
            }
        });
        let pts_us = hdr.pts_us.saturating_add(offset);
        let desc = ChunkDesc {
            pts_us,
            dts_us: pts_us,
            duration_us: hdr.duration_us,
            track_mask: TrackMask(u32::from(hdr.track_mask)),
            frame_type: FrameType::from_raw(u32::from(hdr.frame_type)),
            flags: ChunkFlags(hdr.flags),
        };
        match self.engine.publish_chunk(desc, payload) {
            Ok(_) => {}
            // Old GOPs are in use, or this one outgrew the cache. Fan-out misses this frame, but the
            // publisher and the HLS packager must not be cut off because of it.
            Err(ScError::ArenaPinned | ScError::ArenaFull) => {
                st.arena_drops.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => return Err(e.into()),
        }
        let kind = match desc.frame_type {
            FrameType::Audio => Some(CmafTrackKind::Audio),
            FrameType::VideoI | FrameType::VideoP | FrameType::VideoB => Some(CmafTrackKind::Video),
            FrameType::Metadata => None,
        };
        if let Some(kind) = kind {
            self.hls.push(kind, hdr.is_keyframe(), pts_us, hdr.duration_us, payload);
        }

        st.chunks.fetch_add(1, Ordering::Relaxed);
        st.bytes.fetch_add(payload.len() as u64, Ordering::Relaxed);
        if hdr.is_keyframe() {
            st.gops.fetch_add(1, Ordering::Relaxed);
        }
        st.last_out_pts_us.store(pts_us, Ordering::Relaxed);
        let end_pts = pts_us.saturating_add(i64::from(hdr.duration_us));
        st.last_out_end_us.fetch_max(end_pts, Ordering::Relaxed);
        Ok(())
    }
}
