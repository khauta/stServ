//! Real-time live ingest accepting CRC-32C-framed `"MOQ1"` feeds and rebasing
//! timestamps monotonically across publisher reconnects.

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use streamcore::moq::{self, MoqMsgType, MOQ_HEADER_BYTES, MOQ_MAX_PAYLOAD_BYTES, MOQ_OVERHEAD_BYTES};
use streamcore::{ChunkDesc, ChunkFlags, Engine, FrameType, TrackMask};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LiveIngestStats {
    pub live_active: bool,
    pub chunks_ingested: u64,
    pub gops_ingested: u64,
    pub bytes_ingested: u64,
    pub bad_crc_frames: u64,
    pub reconnects: u64,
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
            last_pts_us: self.last_out_pts_us.load(Ordering::Relaxed),
            last_end_pts_us: self.last_out_end_us.load(Ordering::Relaxed),
        }
    }

    pub fn ingest_moq_stream(&self, raw_stream: &[u8], engine: &Engine) -> Result<LiveIngestStats> {
        let prev_sessions = self.session_count.fetch_add(1, Ordering::Relaxed);
        if prev_sessions > 0 {
            self.reconnects.fetch_add(1, Ordering::Relaxed);
        }
        self.active.store(true, Ordering::Release);

        let mut pos = 0usize;
        let mut pts_rebase_offset: Option<i64> = None;
        let base_after_prev = self.last_out_end_us.load(Ordering::Relaxed);

        let result = (|| -> Result<()> {
            while pos < raw_stream.len() {
                if raw_stream.len() - pos < MOQ_HEADER_BYTES {
                    bail!("truncated live MoQ header at byte offset {pos}");
                }
                let payload_len = u32::from_be_bytes(
                    raw_stream[pos + 40..pos + 44].try_into().unwrap(),
                ) as usize;
                if payload_len > MOQ_MAX_PAYLOAD_BYTES {
                    bail!("live MoQ payload exceeds safety cap: {payload_len}");
                }
                if raw_stream.len() - pos < MOQ_OVERHEAD_BYTES + payload_len {
                    bail!("truncated live MoQ frame at byte offset {pos}");
                }
                let (hdr, payload, consumed) = match moq::decode_frame(&raw_stream[pos..]) {
                    Ok(v) => v,
                    Err(e) => {
                        self.bad_crc.fetch_add(1, Ordering::Relaxed);
                        return Err(anyhow::anyhow!("invalid live MoQ frame at {pos}: {e}"));
                    }
                };
                pos += consumed;

                if hdr.msg_type != MoqMsgType::Object {
                    continue;
                }

                // Rebase incoming timestamps so reconnects stay strictly monotonic.
                let offset = *pts_rebase_offset.get_or_insert_with(|| {
                    if prev_sessions == 0 && hdr.pts_us >= base_after_prev {
                        0
                    } else {
                        base_after_prev.saturating_sub(hdr.pts_us)
                    }
                });

                let rebased_pts = hdr.pts_us.saturating_add(offset);
                let desc = ChunkDesc {
                    pts_us: rebased_pts,
                    dts_us: rebased_pts,
                    duration_us: hdr.duration_us,
                    track_mask: TrackMask(u32::from(hdr.track_mask)),
                    frame_type: FrameType::from_raw(u32::from(hdr.frame_type)),
                    flags: ChunkFlags(hdr.flags),
                };

                engine.publish_chunk(desc, payload)?;

                self.chunks.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(payload.len() as u64, Ordering::Relaxed);
                if hdr.is_keyframe() {
                    self.gops.fetch_add(1, Ordering::Relaxed);
                }
                self.last_out_pts_us.store(rebased_pts, Ordering::Relaxed);
                let end_pts = rebased_pts.saturating_add(i64::from(hdr.duration_us));
                self.last_out_end_us.fetch_max(end_pts, Ordering::Relaxed);
            }
            Ok(())
        })();

        self.active.store(false, Ordering::Release);
        result?;
        Ok(self.stats())
    }
}
