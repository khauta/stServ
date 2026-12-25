//! Safe, zero-copy Rust wrapper around the StreamCore C11 ABI.

pub mod error;
pub mod moq;
pub mod types;

pub use error::ScError;
pub use types::{
    ChunkDesc, ChunkFlags, ClientStats, EngineConfig, FrameType, FsmState, GopInfo, NetMetrics,
    Telemetry, TrackMask,
};

use std::ffi::CString;
use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_core::Stream;
use streamcore_sys as sys;
use tokio::sync::futures::OwnedNotified;
use tokio::sync::Notify;

struct EngineInner {
    raw: NonNull<sys::sc_engine_t>,
    notify: Arc<Notify>,
    audio_channels: usize,
    audio_writer_busy: AtomicBool,
    audio_reader_busy: AtomicBool,
}

/// Non-blocking claim on one end of the single-producer/single-consumer audio
/// ring. `Engine` is `Clone + Sync`, so exclusivity cannot be proven statically.
struct AudioEnd<'a>(&'a AtomicBool);

impl<'a> AudioEnd<'a> {
    fn claim(flag: &'a AtomicBool) -> Option<Self> {
        (!flag.swap(true, Ordering::Acquire)).then_some(Self(flag))
    }
}

impl Drop for AudioEnd<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

// Safety: All StreamCore C11 ABI functions synchronize internal mutable state
// (arena index mutex, per-client router mutexes, FSM mutex, and atomic latency
// offsets). The SPSC audio ring permits one producer and one consumer only, which
// `AudioEnd` enforces for every call made through this crate.
unsafe impl Send for EngineInner {}
unsafe impl Sync for EngineInner {}

impl Drop for EngineInner {
    fn drop(&mut self) {
        unsafe {
            sys::sc_engine_destroy(self.raw.as_ptr());
        }
    }
}

/// Thread-safe, `Arc`-backed handle to a StreamCore media engine instance.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

impl Engine {
    pub fn abi_version() -> u32 {
        unsafe { sys::sc_abi_version() }
    }

    pub fn new(cfg: &EngineConfig) -> Result<Self, ScError> {
        let path_cstr = match &cfg.mmap_spillover_path {
            Some(p) => {
                let s = p.to_str().ok_or(ScError::InvalidArg)?;
                Some(CString::new(s).map_err(|_| ScError::InvalidArg)?)
            }
            None => None,
        };

        let mut raw_cfg = sys::sc_config_t::default();
        unsafe { sys::sc_config_default(&mut raw_cfg) };
        raw_cfg.ring_cache_bytes = cfg.ring_cache_bytes;
        raw_cfg.audio_ring_frames = cfg.audio_ring_frames;
        raw_cfg.mmap_spillover_bytes = cfg.mmap_spillover_bytes;
        raw_cfg.mmap_spillover_path = path_cstr
            .as_ref()
            .map_or(ptr::null(), |c| c.as_ptr());
        raw_cfg.audio_sample_rate = cfg.audio_sample_rate;
        raw_cfg.audio_channels = cfg.audio_channels;
        raw_cfg.max_clients = cfg.max_clients;
        raw_cfg.client_queue_depth = cfg.client_queue_depth;
        raw_cfg.max_gops = cfg.max_gops;
        raw_cfg.max_chunks = cfg.max_chunks;
        raw_cfg.target_latency_ms = cfg.target_latency_ms;
        raw_cfg.low_watermark_ms = cfg.low_watermark_ms;
        raw_cfg.enable_multicast = u8::from(cfg.enable_multicast);
        raw_cfg.live_mode = u8::from(cfg.live_mode);
        raw_cfg.enable_mmap_spillover = u8::from(path_cstr.is_some() && cfg.mmap_spillover_bytes > 0);

        let ptr = unsafe { sys::sc_engine_create(&raw_cfg) };
        let raw = NonNull::new(ptr).ok_or(ScError::CreateFailed)?;
        Ok(Self {
            inner: Arc::new(EngineInner {
                raw,
                notify: Arc::new(Notify::new()),
                audio_channels: cfg.audio_channels as usize,
                audio_writer_busy: AtomicBool::new(false),
                audio_reader_busy: AtomicBool::new(false),
            }),
        })
    }

    /// Write a media chunk once into the GOP Ring Arena without fan-out.
    pub fn ingest_chunk(&self, desc: ChunkDesc, data: &[u8]) -> Result<ChunkGuard, ScError> {
        let raw_desc = desc.to_raw();
        let mut view = sys::sc_chunk_view_t::default();
        let rc = unsafe {
            sys::sc_engine_ingest_chunk(
                self.inner.raw.as_ptr(),
                &raw_desc,
                data.as_ptr(),
                data.len(),
                &mut view,
            )
        };
        ScError::from_code(rc)?;
        Ok(ChunkGuard::from_raw(view, Arc::clone(&self.inner)))
    }

    /// Ingest ONCE into the GOP Ring Arena and push lightweight `ChunkRef` handles
    /// to every matching subscriber (zero payload duplication), waking async streams.
    pub fn publish_chunk(&self, desc: ChunkDesc, data: &[u8]) -> Result<ChunkGuard, ScError> {
        let raw_desc = desc.to_raw();
        let mut view = sys::sc_chunk_view_t::default();
        let rc = unsafe {
            sys::sc_engine_publish_chunk(
                self.inner.raw.as_ptr(),
                &raw_desc,
                data.as_ptr(),
                data.len(),
                &mut view,
            )
        };
        ScError::from_code(rc)?;
        self.inner.notify.notify_waiters();
        Ok(ChunkGuard::from_raw(view, Arc::clone(&self.inner)))
    }

    pub fn subscribe(&self, tracks: TrackMask, start_offset_us: i64) -> Result<Subscription, ScError> {
        let mut client_id = 0u32;
        let rc = unsafe {
            sys::sc_engine_subscribe(
                self.inner.raw.as_ptr(),
                tracks.bits(),
                start_offset_us,
                &mut client_id,
            )
        };
        ScError::from_code(rc)?;
        Ok(Subscription {
            inner: Arc::clone(&self.inner),
            client_id,
            pending_notify: None,
        })
    }

    pub fn get_gop_by_id(&self, gop_id: u64) -> Result<GopInfo, ScError> {
        let mut raw = sys::sc_gop_info_t::default();
        let rc = unsafe { sys::sc_engine_get_gop_by_id(self.inner.raw.as_ptr(), gop_id, &mut raw) };
        ScError::from_code(rc)?;
        Ok(GopInfo::from(raw))
    }

    pub fn get_gop_by_pts(&self, pts_us: i64) -> Result<GopInfo, ScError> {
        let mut raw = sys::sc_gop_info_t::default();
        let rc = unsafe { sys::sc_engine_get_gop_by_pts(self.inner.raw.as_ptr(), pts_us, &mut raw) };
        ScError::from_code(rc)?;
        Ok(GopInfo::from(raw))
    }

    pub fn get_chunk(&self, chunk_index: u64) -> Result<ChunkGuard, ScError> {
        let mut view = sys::sc_chunk_view_t::default();
        let rc = unsafe { sys::sc_engine_get_chunk(self.inner.raw.as_ptr(), chunk_index, &mut view) };
        ScError::from_code(rc)?;
        Ok(ChunkGuard::from_raw(view, Arc::clone(&self.inner)))
    }

    pub fn get_gop_chunks(&self, gop_id: u64, tracks: TrackMask) -> Result<Vec<ChunkGuard>, ScError> {
        let mut needed = 0usize;
        let rc = unsafe {
            sys::sc_engine_get_gop_chunks(
                self.inner.raw.as_ptr(),
                gop_id,
                tracks.bits(),
                ptr::null_mut(),
                0,
                &mut needed,
            )
        };
        ScError::from_code(rc)?;
        if needed == 0 {
            return Ok(Vec::new());
        }
        let mut views = vec![sys::sc_chunk_view_t::default(); needed];
        let mut written = 0usize;
        let rc = unsafe {
            sys::sc_engine_get_gop_chunks(
                self.inner.raw.as_ptr(),
                gop_id,
                tracks.bits(),
                views.as_mut_ptr(),
                views.len(),
                &mut written,
            )
        };
        ScError::from_code(rc)?;
        let count = written.min(views.len());
        Ok(views
            .into_iter()
            .take(count)
            .filter(|v| !v.internal_ref.is_null())
            .map(|v| ChunkGuard::from_raw(v, Arc::clone(&self.inner)))
            .collect())
    }

    /// Lock-free RT-safe PCM write into the SPSC audio ring.
    ///
    /// Returns 0 without writing if `channels` differs from the engine's configured
    /// channel count, or if another thread is writing at this instant.
    pub fn write_audio_pcm(&self, interleaved_pcm: &[f32], channels: usize) -> usize {
        // The C ABI derives the slice length from the engine's own channel count,
        // so a smaller caller-supplied value would read past the end of the slice.
        if channels == 0 || channels != self.inner.audio_channels {
            return 0;
        }
        let Some(_end) = AudioEnd::claim(&self.inner.audio_writer_busy) else {
            return 0;
        };
        let frames = interleaved_pcm.len() / channels;
        unsafe {
            sys::sc_engine_audio_write_pcm(self.inner.raw.as_ptr(), interleaved_pcm.as_ptr(), frames)
        }
    }

    /// Lock-free RT-safe PCM read from the SPSC audio ring.
    ///
    /// Returns 0 without reading under the same conditions as [`Self::write_audio_pcm`].
    pub fn read_audio_pcm(&self, out_interleaved_pcm: &mut [f32], channels: usize) -> usize {
        if channels == 0 || channels != self.inner.audio_channels {
            return 0;
        }
        let Some(_end) = AudioEnd::claim(&self.inner.audio_reader_busy) else {
            return 0;
        };
        let frames = out_interleaved_pcm.len() / channels;
        unsafe {
            sys::sc_engine_audio_read_pcm(
                self.inner.raw.as_ptr(),
                out_interleaved_pcm.as_mut_ptr(),
                frames,
            )
        }
    }

    pub fn set_audio_output_latency_us(&self, d_out_us: i64) -> Result<(), ScError> {
        let rc = unsafe { sys::sc_engine_set_audio_output_latency_us(self.inner.raw.as_ptr(), d_out_us) };
        ScError::from_code(rc)
    }

    pub fn local_video_offset_us(&self) -> i64 {
        unsafe { sys::sc_engine_get_local_video_offset_us(self.inner.raw.as_ptr()) }
    }

    pub fn start(&self, now_us: i64) -> Result<(), ScError> {
        let rc = unsafe { sys::sc_engine_start(self.inner.raw.as_ptr(), now_us) };
        ScError::from_code(rc)
    }

    pub fn stop(&self, now_us: i64) -> Result<(), ScError> {
        let rc = unsafe { sys::sc_engine_stop(self.inner.raw.as_ptr(), now_us) };
        ScError::from_code(rc)
    }

    pub fn set_rate(&self, rate: f32) -> Result<(), ScError> {
        let rc = unsafe { sys::sc_engine_set_rate(self.inner.raw.as_ptr(), rate) };
        ScError::from_code(rc)
    }

    pub fn seek_pts(&self, target_pts_us: i64) -> Result<(), ScError> {
        let rc = unsafe { sys::sc_engine_seek_pts(self.inner.raw.as_ptr(), target_pts_us) };
        ScError::from_code(rc)
    }

    pub fn update_network_metrics(&self, metrics: NetMetrics) -> Result<(), ScError> {
        let raw = sys::sc_net_metrics_t {
            packet_loss_rate: metrics.packet_loss_rate,
            jitter_ms: metrics.jitter_ms,
            buffer_level_ms: metrics.buffer_level_ms,
            now_us: metrics.now_us,
            network_restored: u8::from(metrics.network_restored),
            reserved: [0u8; 7],
        };
        let rc = unsafe { sys::sc_engine_update_network_metrics(self.inner.raw.as_ptr(), &raw) };
        ScError::from_code(rc)
    }

    pub fn fsm_state(&self) -> FsmState {
        FsmState::from_raw(unsafe { sys::sc_engine_get_state(self.inner.raw.as_ptr()) })
    }

    pub fn telemetry(&self) -> Result<Telemetry, ScError> {
        let mut raw = sys::sc_telemetry_t::default();
        let rc = unsafe { sys::sc_engine_get_telemetry(self.inner.raw.as_ptr(), &mut raw) };
        ScError::from_code(rc)?;
        Ok(Telemetry::from(raw))
    }
}

/// Zero-copy, atomically ref-counted guard over an immutable chunk inside the
/// StreamCore GOP Ring Arena. Holds an `Arc<EngineInner>` so the arena cannot
/// be destroyed while any `ChunkGuard` exists.
pub struct ChunkGuard {
    view: sys::sc_chunk_view_t,
    engine: Arc<EngineInner>,
}

// Safety: Underlying chunk memory is strictly immutable while `internal_ref`
// holds an atomic refcount, and `engine` keeps the arena mapped until Drop.
unsafe impl Send for ChunkGuard {}
unsafe impl Sync for ChunkGuard {}

impl ChunkGuard {
    fn from_raw(view: sys::sc_chunk_view_t, engine: Arc<EngineInner>) -> Self {
        Self { view, engine }
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.view.data
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.view.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.view.len == 0
    }

    #[inline]
    pub fn pts_us(&self) -> i64 {
        self.view.pts_us
    }

    #[inline]
    pub fn dts_us(&self) -> i64 {
        self.view.dts_us
    }

    #[inline]
    pub fn gop_id(&self) -> u64 {
        self.view.gop_id
    }

    #[inline]
    pub fn chunk_index(&self) -> u64 {
        self.view.chunk_index
    }

    #[inline]
    pub fn duration_us(&self) -> u32 {
        self.view.duration_us
    }

    #[inline]
    pub fn flags(&self) -> ChunkFlags {
        ChunkFlags(self.view.flags)
    }

    #[inline]
    pub fn frame_type(&self) -> FrameType {
        let f = self.flags();
        if f.contains(ChunkFlags::AUDIO) {
            FrameType::Audio
        } else if f.contains(ChunkFlags::KEYFRAME) {
            FrameType::VideoI
        } else if f.contains(ChunkFlags::B_FRAME) {
            FrameType::VideoB
        } else if f.contains(ChunkFlags::P_FRAME) {
            FrameType::VideoP
        } else {
            FrameType::Metadata
        }
    }

    #[inline]
    pub fn track_mask(&self) -> TrackMask {
        let f = self.flags();
        let mut mask = 0u32;
        if f.contains(ChunkFlags::AUDIO) {
            mask |= TrackMask::AUDIO.bits();
        }
        if f.contains(ChunkFlags::VIDEO) {
            mask |= TrackMask::VIDEO.bits();
        }
        TrackMask(mask)
    }

    #[inline]
    pub fn is_keyframe(&self) -> bool {
        self.flags().contains(ChunkFlags::KEYFRAME)
    }

    #[inline]
    pub fn is_audio(&self) -> bool {
        self.flags().contains(ChunkFlags::AUDIO)
    }

    #[inline]
    pub fn is_video(&self) -> bool {
        self.flags().contains(ChunkFlags::VIDEO)
    }

    #[inline]
    pub fn is_mmap_backed(&self) -> bool {
        self.flags().contains(ChunkFlags::MMAP_BACKED)
    }

    pub fn to_moq_header(&self) -> moq::MoqObjectHeader {
        moq::MoqObjectHeader {
            msg_type: moq::MoqMsgType::Object,
            track_mask: self.track_mask().bits() as u8,
            frame_type: self.frame_type() as u8,
            flags: self.view.flags,
            gop_id: self.view.gop_id,
            chunk_index: self.view.chunk_index,
            pts_us: self.view.pts_us,
            duration_us: self.view.duration_us,
            payload_len: self.view.len as u32,
        }
    }
}

impl Deref for ChunkGuard {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        if self.view.data.is_null() || self.view.len == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(self.view.data, self.view.len) }
        }
    }
}

impl AsRef<[u8]> for ChunkGuard {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Clone for ChunkGuard {
    fn clone(&self) -> Self {
        let mut copy = sys::sc_chunk_view_t::default();
        let rc = unsafe { sys::sc_chunk_retain(&self.view, &mut copy) };
        assert_eq!(rc, sys::SC_OK, "sc_chunk_retain failed on live ChunkGuard");
        Self {
            view: copy,
            engine: Arc::clone(&self.engine),
        }
    }
}

impl Drop for ChunkGuard {
    fn drop(&mut self) {
        unsafe {
            sys::sc_chunk_release(&mut self.view);
        }
    }
}

impl fmt::Debug for ChunkGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkGuard")
            .field("gop_id", &self.view.gop_id)
            .field("chunk_index", &self.view.chunk_index)
            .field("pts_us", &self.view.pts_us)
            .field("len", &self.view.len)
            .field("ptr", &self.view.data)
            .field("flags", &self.view.flags)
            .finish()
    }
}

/// Async, zero-copy subscription handle implementing `futures_core::Stream`.
/// Audio chunks are always yielded before video chunks. Unsubscribes on Drop.
pub struct Subscription {
    inner: Arc<EngineInner>,
    client_id: u32,
    pending_notify: Option<Pin<Box<OwnedNotified>>>,
}

impl Subscription {
    pub fn client_id(&self) -> u32 {
        self.client_id
    }

    pub fn poll_chunk(&self) -> Result<Option<ChunkGuard>, ScError> {
        let mut view = sys::sc_chunk_view_t::default();
        let rc = unsafe {
            sys::sc_engine_client_poll_chunk(self.inner.raw.as_ptr(), self.client_id, &mut view)
        };
        if rc == sys::SC_ERR_WOULD_BLOCK {
            return Ok(None);
        }
        ScError::from_code(rc)?;
        Ok(Some(ChunkGuard::from_raw(view, Arc::clone(&self.inner))))
    }

    pub async fn next_chunk(&self) -> Option<ChunkGuard> {
        loop {
            // Register waiter BEFORE polling to avoid lost wakeups.
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.poll_chunk() {
                Ok(Some(chunk)) => return Some(chunk),
                Ok(None) => notified.await,
                Err(_) => return None,
            }
        }
    }

    pub fn set_tracks(&self, tracks: TrackMask) -> Result<(), ScError> {
        let rc = unsafe {
            sys::sc_engine_set_client_tracks(self.inner.raw.as_ptr(), self.client_id, tracks.bits())
        };
        ScError::from_code(rc)
    }

    pub fn stats(&self) -> Result<ClientStats, ScError> {
        let mut raw = sys::sc_client_stats_t::default();
        let rc = unsafe {
            sys::sc_engine_get_client_stats(self.inner.raw.as_ptr(), self.client_id, &mut raw)
        };
        ScError::from_code(rc)?;
        Ok(ClientStats::from(raw))
    }
}

impl Stream for Subscription {
    type Item = ChunkGuard;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Ok(Some(chunk)) = self.poll_chunk() {
                self.pending_notify = None;
                return Poll::Ready(Some(chunk));
            }
            if self.pending_notify.is_none() {
                self.pending_notify = Some(Box::pin(Arc::clone(&self.inner.notify).notified_owned()));
            }
            let fut = self.pending_notify.as_mut().unwrap().as_mut();
            match fut.poll(cx) {
                Poll::Ready(()) => {
                    self.pending_notify = None;
                    // Loop and re-poll immediately after wake.
                }
                Poll::Pending => {
                    // Double-check after registering waker to eliminate lost-wake race.
                    if let Ok(Some(chunk)) = self.poll_chunk() {
                        self.pending_notify = None;
                        return Poll::Ready(Some(chunk));
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        unsafe {
            let _ = sys::sc_engine_unsubscribe(self.inner.raw.as_ptr(), self.client_id);
        }
    }
}
