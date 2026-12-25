use std::path::PathBuf;
use streamcore_sys as sys;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TrackMask(pub u32);

impl TrackMask {
    pub const NONE: Self = Self(sys::SC_TRACK_NONE);
    pub const AUDIO: Self = Self(sys::SC_TRACK_AUDIO);
    pub const VIDEO: Self = Self(sys::SC_TRACK_VIDEO);
    pub const ALL: Self = Self(sys::SC_TRACK_ALL);

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum FrameType {
    Audio = sys::SC_FRAME_AUDIO,
    VideoI = sys::SC_FRAME_VIDEO_I,
    VideoP = sys::SC_FRAME_VIDEO_P,
    VideoB = sys::SC_FRAME_VIDEO_B,
    Metadata = sys::SC_FRAME_METADATA,
}

impl FrameType {
    pub fn from_raw(v: u32) -> Self {
        match v {
            sys::SC_FRAME_AUDIO => Self::Audio,
            sys::SC_FRAME_VIDEO_I => Self::VideoI,
            sys::SC_FRAME_VIDEO_P => Self::VideoP,
            sys::SC_FRAME_VIDEO_B => Self::VideoB,
            _ => Self::Metadata,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ChunkFlags(pub u32);

impl ChunkFlags {
    pub const NONE: Self = Self(sys::SC_CHUNK_FLAG_NONE);
    pub const KEYFRAME: Self = Self(sys::SC_CHUNK_FLAG_KEYFRAME);
    pub const AUDIO: Self = Self(sys::SC_CHUNK_FLAG_AUDIO);
    pub const VIDEO: Self = Self(sys::SC_CHUNK_FLAG_VIDEO);
    pub const EOS: Self = Self(sys::SC_CHUNK_FLAG_EOS);
    pub const DISCONTINUITY: Self = Self(sys::SC_CHUNK_FLAG_DISCONTINUITY);
    pub const MMAP_BACKED: Self = Self(sys::SC_CHUNK_FLAG_MMAP_BACKED);
    pub const B_FRAME: Self = Self(sys::SC_CHUNK_FLAG_B_FRAME);
    pub const P_FRAME: Self = Self(sys::SC_CHUNK_FLAG_P_FRAME);

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsmState {
    Idle,
    Prebuffering,
    PlayForward,
    ScrubForward,
    ScrubBackward,
    CongestionGuard,
    Recovering,
}

impl FsmState {
    pub(crate) fn from_raw(v: sys::sc_fsm_state_t) -> Self {
        match v {
            sys::SC_FSM_PREBUFFERING => Self::Prebuffering,
            sys::SC_FSM_PLAY_FORWARD => Self::PlayForward,
            sys::SC_FSM_SCRUB_FORWARD => Self::ScrubForward,
            sys::SC_FSM_SCRUB_BACKWARD => Self::ScrubBackward,
            sys::SC_FSM_CONGESTION_GUARD => Self::CongestionGuard,
            sys::SC_FSM_RECOVERING => Self::Recovering,
            _ => Self::Idle,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ChunkDesc {
    pub pts_us: i64,
    pub dts_us: i64,
    pub duration_us: u32,
    pub track_mask: TrackMask,
    pub frame_type: FrameType,
    pub flags: ChunkFlags,
}

impl ChunkDesc {
    pub fn video_i(pts_us: i64, duration_us: u32) -> Self {
        Self {
            pts_us,
            dts_us: pts_us,
            duration_us,
            track_mask: TrackMask::VIDEO,
            frame_type: FrameType::VideoI,
            flags: ChunkFlags(ChunkFlags::VIDEO.0 | ChunkFlags::KEYFRAME.0),
        }
    }

    pub fn video_p(pts_us: i64, duration_us: u32) -> Self {
        Self {
            pts_us,
            dts_us: pts_us,
            duration_us,
            track_mask: TrackMask::VIDEO,
            frame_type: FrameType::VideoP,
            flags: ChunkFlags(ChunkFlags::VIDEO.0 | ChunkFlags::P_FRAME.0),
        }
    }

    pub fn video_b(pts_us: i64, duration_us: u32) -> Self {
        Self {
            pts_us,
            dts_us: pts_us,
            duration_us,
            track_mask: TrackMask::VIDEO,
            frame_type: FrameType::VideoB,
            flags: ChunkFlags(ChunkFlags::VIDEO.0 | ChunkFlags::B_FRAME.0),
        }
    }

    pub fn audio(pts_us: i64, duration_us: u32) -> Self {
        Self {
            pts_us,
            dts_us: pts_us,
            duration_us,
            track_mask: TrackMask::AUDIO,
            frame_type: FrameType::Audio,
            flags: ChunkFlags::AUDIO,
        }
    }

    pub(crate) fn to_raw(self) -> sys::sc_chunk_desc_t {
        sys::sc_chunk_desc_t {
            pts_us: self.pts_us,
            dts_us: self.dts_us,
            duration_us: self.duration_us,
            track_mask: self.track_mask.bits(),
            frame_type: self.frame_type as u32,
            flags: self.flags.bits(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GopInfo {
    pub gop_id: u64,
    pub start_pts_us: i64,
    pub end_pts_us: i64,
    pub byte_offset: u64,
    pub byte_length: u64,
    pub audio_sync_offset: u64,
    pub audio_sync_pts_us: i64,
    pub first_chunk_index: u64,
    pub chunk_count: u64,
    pub ref_count: u32,
    pub spilled: bool,
}

impl From<sys::sc_gop_info_t> for GopInfo {
    fn from(raw: sys::sc_gop_info_t) -> Self {
        Self {
            gop_id: raw.gop_id,
            start_pts_us: raw.start_pts_us,
            end_pts_us: raw.end_pts_us,
            byte_offset: raw.byte_offset,
            byte_length: raw.byte_length,
            audio_sync_offset: raw.audio_sync_offset,
            audio_sync_pts_us: raw.audio_sync_pts_us,
            first_chunk_index: raw.first_chunk_index,
            chunk_count: raw.chunk_count,
            ref_count: raw.ref_count,
            spilled: raw.spilled != 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub ring_cache_bytes: usize,
    pub audio_ring_frames: usize,
    pub mmap_spillover_bytes: usize,
    pub mmap_spillover_path: Option<PathBuf>,
    pub audio_sample_rate: u32,
    pub audio_channels: u32,
    pub max_clients: u32,
    pub client_queue_depth: u32,
    pub max_gops: u32,
    pub max_chunks: u32,
    pub target_latency_ms: u32,
    pub low_watermark_ms: u32,
    pub enable_multicast: bool,
    pub live_mode: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        let mut raw = sys::sc_config_t::default();
        unsafe { sys::sc_config_default(&mut raw) };
        Self {
            ring_cache_bytes: raw.ring_cache_bytes,
            audio_ring_frames: raw.audio_ring_frames,
            mmap_spillover_bytes: raw.mmap_spillover_bytes,
            mmap_spillover_path: None,
            audio_sample_rate: raw.audio_sample_rate,
            audio_channels: raw.audio_channels,
            max_clients: raw.max_clients,
            client_queue_depth: raw.client_queue_depth,
            max_gops: raw.max_gops,
            max_chunks: raw.max_chunks,
            target_latency_ms: raw.target_latency_ms,
            low_watermark_ms: raw.low_watermark_ms,
            enable_multicast: raw.enable_multicast != 0,
            live_mode: raw.live_mode != 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NetMetrics {
    pub packet_loss_rate: f32,
    pub jitter_ms: f32,
    pub buffer_level_ms: f32,
    pub now_us: i64,
    pub network_restored: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Telemetry {
    pub fsm_state: FsmState,
    pub prev_fsm_state: FsmState,
    pub current_rate: f32,
    pub resample_ratio: f64,
    pub audio_crossfade_ms: f32,
    pub fsm_transitions: u64,
    pub dropped_b_frames: u64,
    pub dropped_p_frames: u64,
    pub dropped_audio_frames: u64,
    pub plc_invocations: u64,
    pub reverse_gop_prefetches: u64,
    pub arena_bytes_used: u64,
    pub arena_bytes_capacity: u64,
    pub arena_spilled_bytes: u64,
    pub arena_spilled_gops: u64,
    pub arena_evicted_gops: u64,
    pub arena_pinned_rejections: u64,
    pub live_gops: u64,
    pub live_chunks: u64,
    pub audio_underruns: u64,
    pub audio_overruns: u64,
    pub audio_output_latency_us: i64,
    pub local_video_offset_us: i64,
}

impl From<sys::sc_telemetry_t> for Telemetry {
    fn from(raw: sys::sc_telemetry_t) -> Self {
        Self {
            fsm_state: FsmState::from_raw(raw.fsm_state),
            prev_fsm_state: FsmState::from_raw(raw.prev_fsm_state),
            current_rate: raw.current_rate,
            resample_ratio: raw.resample_ratio,
            audio_crossfade_ms: raw.audio_crossfade_ms,
            fsm_transitions: raw.fsm_transitions,
            dropped_b_frames: raw.dropped_b_frames,
            dropped_p_frames: raw.dropped_p_frames,
            dropped_audio_frames: raw.dropped_audio_frames,
            plc_invocations: raw.plc_invocations,
            reverse_gop_prefetches: raw.reverse_gop_prefetches,
            arena_bytes_used: raw.arena_bytes_used,
            arena_bytes_capacity: raw.arena_bytes_capacity,
            arena_spilled_bytes: raw.arena_spilled_bytes,
            arena_spilled_gops: raw.arena_spilled_gops,
            arena_evicted_gops: raw.arena_evicted_gops,
            arena_pinned_rejections: raw.arena_pinned_rejections,
            live_gops: raw.live_gops,
            live_chunks: raw.live_chunks,
            audio_underruns: raw.audio_underruns,
            audio_overruns: raw.audio_overruns,
            audio_output_latency_us: raw.audio_output_latency_us,
            local_video_offset_us: raw.local_video_offset_us,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientStats {
    pub client_id: u32,
    pub track_mask: TrackMask,
    pub queue_depth_audio: u32,
    pub queue_depth_video: u32,
    pub delivered_chunks: u64,
    pub delivered_bytes: u64,
    pub dropped_b_frames: u64,
    pub dropped_p_frames: u64,
    pub dropped_video_other: u64,
    pub dropped_audio_frames: u64,
    pub active: bool,
}

impl From<sys::sc_client_stats_t> for ClientStats {
    fn from(raw: sys::sc_client_stats_t) -> Self {
        Self {
            client_id: raw.client_id,
            track_mask: TrackMask(raw.track_mask),
            queue_depth_audio: raw.queue_depth_audio,
            queue_depth_video: raw.queue_depth_video,
            delivered_chunks: raw.delivered_chunks,
            delivered_bytes: raw.delivered_bytes,
            dropped_b_frames: raw.dropped_b_frames,
            dropped_p_frames: raw.dropped_p_frames,
            dropped_video_other: raw.dropped_video_other,
            dropped_audio_frames: raw.dropped_audio_frames,
            active: raw.active != 0,
        }
    }
}
