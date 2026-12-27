//! Multi-channel hub binding each OTT channel to its own zero-copy
//! `streamcore::Engine`, `LiveIngestState`, and `LinearPlayoutScheduler`.

use crate::jit_minter::JitChunkMinter;
use crate::live_hls::LiveHls;
use crate::live_ingest::LiveIngestState;
use crate::playout::{LinearPlayoutScheduler, PlayoutStatus};
use crate::source_policy::SourcePolicy;
use crate::upload::UploadPipeline;
use anyhow::Result;
use thiserror::Error;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError};
use streamcore::{Engine, EngineConfig, FsmState, ScError};
use tokio::sync::{Mutex, RwLock, Semaphore};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelInfo {
    pub channel_id: String,
    pub fsm_state: String,
    pub live_gops: u64,
    pub live_chunks: u64,
    pub dropped_audio_frames: u64,
    pub live_ingest_active: bool,
    pub playout_stitched_gops: u64,
}

pub struct Channel {
    pub id: String,
    pub engine: Engine,
    pub live_ingest: LiveIngestState,
    pub live_hls: LiveHls,
    pub playout: Mutex<LinearPlayoutScheduler>,
    last_playout: std::sync::Mutex<PlayoutStatus>,
}

impl Channel {
    /// Playout status without waiting for a GOP mint in progress, which can take
    /// seconds when an origin is slow. Reports the previous status in that case.
    pub fn playout_status(&self) -> PlayoutStatus {
        let mut last = self.last_playout.lock().unwrap_or_else(PoisonError::into_inner);
        if let Ok(playout) = self.playout.try_lock() {
            *last = playout.status();
        }
        last.clone()
    }
}

#[derive(Debug, Error)]
pub enum ChannelError {
    #[error("channel id must be 1-128 characters from A-Z a-z 0-9 . _ -")]
    InvalidId,
    #[error("channel limit of {0} reached")]
    LimitReached(usize),
    #[error("could not start channel: {0}")]
    Engine(#[from] ScError),
}

/// Each channel reserves its own media cache, so clients must not create them freely.
pub const DEFAULT_MAX_CHANNELS: usize = 64;

pub struct OriginConfig {
    pub storage_dir: PathBuf,
    /// Media cache per channel.
    pub cache_bytes: usize,
    pub max_clients: u32,
    pub max_upload_bytes: u64,
    pub max_channels: usize,
    /// Let `/mint` and EPG entries use `http://` origins on private networks.
    pub allow_private_origins: bool,
    /// When set, every management route needs `Authorization: Bearer <token>`.
    pub api_token: Option<String>,
}

pub(crate) const SEGMENT_BUDGET_KIB: usize = 512 * 1024;

#[derive(Clone)]
pub struct OriginState {
    pub cache_bytes: usize,
    pub max_clients: u32,
    pub minter: Arc<JitChunkMinter>,
    pub uploads: UploadPipeline,
    pub(crate) api_token: Option<Arc<str>>,
    /// KiB of media that segment requests may hold in memory at once.
    pub(crate) segment_budget: Arc<Semaphore>,
    max_channels: usize,
    channels: Arc<RwLock<HashMap<String, Arc<Channel>>>>,
}

impl OriginState {
    pub fn new(storage_dir: PathBuf, cache_bytes: usize, max_clients: u32) -> Result<Self> {
        let max_upload = crate::upload::max_upload_bytes_from_env()?;
        Self::new_with_upload_limit(storage_dir, cache_bytes, max_clients, max_upload)
    }

    pub fn new_with_upload_limit(
        storage_dir: PathBuf,
        cache_bytes: usize,
        max_clients: u32,
        max_upload_bytes: u64,
    ) -> Result<Self> {
        Self::with_config(OriginConfig {
            storage_dir,
            cache_bytes,
            max_clients,
            max_upload_bytes,
            max_channels: DEFAULT_MAX_CHANNELS,
            allow_private_origins: false,
            api_token: None,
        })
    }

    pub fn with_config(cfg: OriginConfig) -> Result<Self> {
        let minter = Arc::new(JitChunkMinter::with_policy(SourcePolicy::Restricted {
            file_root: cfg.storage_dir.clone(),
            allow_private: cfg.allow_private_origins,
        }));
        let uploads = UploadPipeline::start_with_limit(
            cfg.storage_dir,
            64,
            Arc::clone(&minter),
            cfg.max_upload_bytes,
        )?;
        Ok(Self {
            cache_bytes: cfg.cache_bytes,
            max_clients: cfg.max_clients,
            minter,
            uploads,
            api_token: cfg.api_token.map(Arc::from),
            segment_budget: Arc::new(Semaphore::new(SEGMENT_BUDGET_KIB)),
            max_channels: cfg.max_channels,
            channels: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub async fn get_or_create_channel(&self, channel_id: &str) -> Result<Arc<Channel>, ChannelError> {
        if let Some(ch) = self.channels.read().await.get(channel_id) {
            return Ok(Arc::clone(ch));
        }
        let valid = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
        if !(1..=128).contains(&channel_id.len()) || !channel_id.bytes().all(valid) {
            return Err(ChannelError::InvalidId);
        }
        let mut map = self.channels.write().await;
        if let Some(ch) = map.get(channel_id) {
            return Ok(Arc::clone(ch));
        }
        if map.len() >= self.max_channels {
            return Err(ChannelError::LimitReached(self.max_channels));
        }
        let mut cfg = EngineConfig::default();
        cfg.ring_cache_bytes = self.cache_bytes;
        cfg.max_clients = self.max_clients;
        cfg.client_queue_depth = 512;
        cfg.audio_ring_frames = 8192;
        cfg.live_mode = true;
        let engine = Engine::new(&cfg)?;
        engine.start(0)?;
        let ch = Arc::new(Channel {
            id: channel_id.to_string(),
            engine,
            live_ingest: LiveIngestState::new(),
            live_hls: LiveHls::default(),
            last_playout: std::sync::Mutex::new(LinearPlayoutScheduler::new().status()),
            playout: Mutex::new(LinearPlayoutScheduler::new()),
        });
        map.insert(channel_id.to_string(), Arc::clone(&ch));
        Ok(ch)
    }

    pub async fn get_channel(&self, channel_id: &str) -> Option<Arc<Channel>> {
        self.channels.read().await.get(channel_id).cloned()
    }

    /// Remove a channel. Its memory is freed once connected clients have left.
    pub async fn remove_channel(&self, channel_id: &str) -> bool {
        self.channels.write().await.remove(channel_id).is_some()
    }

    pub async fn list_channels(&self) -> Vec<ChannelInfo> {
        // Never hold the map lock while inspecting channels: every request needs it.
        let channels: Vec<_> = self.channels.read().await.values().cloned().collect();
        let mut out = Vec::with_capacity(channels.len());
        for ch in channels {
            let tel = ch.engine.telemetry().ok();
            let playout = ch.playout_status();
            let live = ch.live_ingest.stats();
            out.push(ChannelInfo {
                channel_id: ch.id.clone(),
                fsm_state: tel
                    .map(|t| format_fsm(t.fsm_state))
                    .unwrap_or("UNKNOWN")
                    .to_string(),
                live_gops: tel.map_or(0, |t| t.live_gops),
                live_chunks: tel.map_or(0, |t| t.live_chunks),
                dropped_audio_frames: tel.map_or(0, |t| t.dropped_audio_frames),
                live_ingest_active: live.live_active,
                playout_stitched_gops: playout.stitched_gops,
            });
        }
        out
    }
}

pub fn format_fsm(s: FsmState) -> &'static str {
    match s {
        FsmState::Idle => "IDLE",
        FsmState::Prebuffering => "PREBUFFERING",
        FsmState::PlayForward => "PLAY_FORWARD",
        FsmState::ScrubForward => "SCRUB_FORWARD",
        FsmState::ScrubBackward => "SCRUB_BACKWARD",
        FsmState::CongestionGuard => "CONGESTION_GUARD",
        FsmState::Recovering => "RECOVERING",
    }
}
