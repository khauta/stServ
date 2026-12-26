//! Multi-channel hub binding each OTT channel to its own zero-copy
//! `streamcore::Engine`, `LiveIngestState`, and `LinearPlayoutScheduler`.

use crate::jit_minter::JitChunkMinter;
use crate::live_hls::LiveHls;
use crate::live_ingest::LiveIngestState;
use crate::playout::LinearPlayoutScheduler;
use crate::upload::UploadPipeline;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use streamcore::{Engine, EngineConfig, FsmState};
use tokio::sync::{Mutex, RwLock};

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
}

#[derive(Clone)]
pub struct OriginState {
    pub cache_bytes: usize,
    pub max_clients: u32,
    pub minter: Arc<JitChunkMinter>,
    pub uploads: UploadPipeline,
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
        let minter = Arc::new(JitChunkMinter::new());
        let uploads =
            UploadPipeline::start_with_limit(storage_dir, 64, Arc::clone(&minter), max_upload_bytes)?;
        Ok(Self {
            cache_bytes,
            max_clients,
            minter,
            uploads,
            channels: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub async fn get_or_create_channel(&self, channel_id: &str) -> Result<Arc<Channel>> {
        if let Some(ch) = self.channels.read().await.get(channel_id) {
            return Ok(Arc::clone(ch));
        }
        let mut map = self.channels.write().await;
        if let Some(ch) = map.get(channel_id) {
            return Ok(Arc::clone(ch));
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
            playout: Mutex::new(LinearPlayoutScheduler::new()),
        });
        map.insert(channel_id.to_string(), Arc::clone(&ch));
        Ok(ch)
    }

    pub async fn get_channel(&self, channel_id: &str) -> Option<Arc<Channel>> {
        self.channels.read().await.get(channel_id).cloned()
    }

    pub async fn list_channels(&self) -> Vec<ChannelInfo> {
        let map = self.channels.read().await;
        let mut out = Vec::with_capacity(map.len());
        for (id, ch) in map.iter() {
            let tel = ch.engine.telemetry().ok();
            let playout = ch.playout.lock().await.status();
            let live = ch.live_ingest.stats();
            out.push(ChannelInfo {
                channel_id: id.clone(),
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
