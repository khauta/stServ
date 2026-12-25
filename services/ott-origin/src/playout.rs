//! Scheduled Linear Playout (EPG / Playlist Scheduler).
//!
//! Stitches stored VOD assets (served via `JitChunkMinter`) and live switch
//! cut-overs into a continuous virtual linear TV channel with strictly
//! monotonic PTS rebasing across every segment transition.

use crate::jit_minter::JitChunkMinter;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use streamcore::{Engine, TrackMask};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlayoutMode {
    VodSchedule,
    LiveOverride,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpgEntry {
    pub program_id: String,
    pub title: String,
    pub asset_url: String,
    pub start_gop: u64,
    #[serde(default)]
    pub end_gop: Option<u64>, // None = play through end of asset
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayoutStatus {
    pub mode: PlayoutMode,
    pub current_entry_index: usize,
    pub current_program_id: Option<String>,
    pub current_gop_id: u64,
    pub timeline_cursor_pts_us: i64,
    pub stitched_gops: u64,
    pub live_switches: u64,
    pub schedule: Vec<EpgEntry>,
}

pub struct LinearPlayoutScheduler {
    mode: PlayoutMode,
    schedule: Vec<EpgEntry>,
    entry_index: usize,
    next_gop_in_entry: u64,
    entry_initialized: bool,
    entry_base_pts_offset_us: i64,
    timeline_cursor_end_us: i64,
    stitched_gops: u64,
    live_switches: u64,
}

impl Default for LinearPlayoutScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl LinearPlayoutScheduler {
    pub fn new() -> Self {
        Self {
            mode: PlayoutMode::VodSchedule,
            schedule: Vec::new(),
            entry_index: 0,
            next_gop_in_entry: 0,
            entry_initialized: false,
            entry_base_pts_offset_us: 0,
            timeline_cursor_end_us: 0,
            stitched_gops: 0,
            live_switches: 0,
        }
    }

    pub fn set_schedule(&mut self, entries: Vec<EpgEntry>) {
        self.schedule = entries;
        self.entry_index = 0;
        self.next_gop_in_entry = self.schedule.first().map_or(0, |e| e.start_gop);
        self.entry_initialized = false;
    }

    pub fn switch_to_live(&mut self) {
        if self.mode != PlayoutMode::LiveOverride {
            self.mode = PlayoutMode::LiveOverride;
            self.live_switches += 1;
        }
    }

    pub fn switch_to_vod(&mut self, resume_pts_floor_us: Option<i64>) {
        self.mode = PlayoutMode::VodSchedule;
        if let Some(floor) = resume_pts_floor_us {
            self.timeline_cursor_end_us = self.timeline_cursor_end_us.max(floor);
        }
        // Force clean PTS rebase on the next VOD IDR boundary.
        self.entry_initialized = false;
    }

    pub fn status(&self) -> PlayoutStatus {
        PlayoutStatus {
            mode: self.mode.clone(),
            current_entry_index: self.entry_index,
            current_program_id: self.schedule.get(self.entry_index).map(|e| e.program_id.clone()),
            current_gop_id: self.next_gop_in_entry,
            timeline_cursor_pts_us: self.timeline_cursor_end_us,
            stitched_gops: self.stitched_gops,
            live_switches: self.live_switches,
            schedule: self.schedule.clone(),
        }
    }

    /// Deterministically advance linear playout by one GOP, stitching seamlessly
    /// from the current EPG entry into the next entry with continuous rebased PTS.
    /// Returns `Ok(None)` when in `LiveOverride` mode or when the playlist ends.
    pub async fn step_next_gop(
        &mut self,
        minter: &JitChunkMinter,
        engine: &Engine,
        tracks: TrackMask,
    ) -> Result<Option<(String, crate::jit_minter::MintResult)>> {
        if self.mode == PlayoutMode::LiveOverride {
            return Ok(None);
        }

        loop {
            let Some(entry) = self.schedule.get(self.entry_index).cloned() else {
                return Ok(None);
            };
            let (_total, index, _hit) = minter.index_remote_asset(&entry.asset_url).await?;
            let max_gop_excl = entry
                .end_gop
                .map_or(index.gops.len() as u64, |e| e.min(index.gops.len() as u64));

            if self.next_gop_in_entry >= max_gop_excl {
                self.entry_index += 1;
                self.entry_initialized = false;
                self.next_gop_in_entry = self
                    .schedule
                    .get(self.entry_index)
                    .map_or(0, |e| e.start_gop);
                continue;
            }

            let Some(gop) = index.gops.get(self.next_gop_in_entry as usize) else {
                bail!(
                    "EPG entry {} referenced missing GOP {}",
                    entry.program_id,
                    self.next_gop_in_entry
                );
            };

            if !self.entry_initialized {
                // Anchor the first GOP of this segment directly at `timeline_cursor_end_us`
                // so the virtual linear channel never jumps backward or leaves gaps.
                self.entry_base_pts_offset_us =
                    self.timeline_cursor_end_us.saturating_sub(gop.start_pts_us);
                self.entry_initialized = true;
            }

            let res = minter
                .mint_gop_into_engine(
                    &entry.asset_url,
                    Some(self.next_gop_in_entry),
                    None,
                    tracks,
                    self.entry_base_pts_offset_us,
                    engine,
                )
                .await?;

            self.timeline_cursor_end_us = self.timeline_cursor_end_us.max(res.end_pts_us);
            self.next_gop_in_entry += 1;
            self.stitched_gops += 1;
            return Ok(Some((entry.program_id, res)));
        }
    }
}
