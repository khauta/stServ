//! Low-Latency HLS (RFC 8216bis) packager for live channels.
//!
//! Frames are copied out of the ingest path into owned CMAF parts, so no arena
//! reference is held while an HTTP response is in flight and a slow player can
//! never pin the GOP ring. Memory per track is bounded by `MAX_TRACK_BYTES` plus
//! one segment.
//!
//! The live wire format carries neither codec configuration nor decode times, so:
//! - the publisher supplies a CMAF init segment before (or while) ingesting;
//! - decode times are rebuilt by accumulating frame durations from the first
//!   keyframe, and `trun` composition offsets carry any B-frame reordering.

use crate::cmaf::{self, CmafSample, CmafTrackInit, CmafTrackKind};
use crate::manifest::codec_string;
use bytes::Bytes;
use std::collections::VecDeque;
use std::fmt::Write;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::watch;

/// Advertised `PART-TARGET`: ten frames at 30 fps, or fifteen AAC frames at 48 kHz.
const PART_TARGET_MS: u64 = 334;
/// Advertised `EXT-X-TARGETDURATION`. Longer GOPs are split across segments.
const TARGET_DURATION_S: u64 = 4;
/// A segment ends at the first keyframe after this much media.
const MIN_SEGMENT_S: u64 = 2;
const LISTED_SEGMENTS: usize = 8;
/// Closed segments near the live edge that are also listed as parts.
const SEGMENTS_WITH_PARTS: usize = 2;
/// Kept longer than listed so clients with a slightly old playlist still succeed.
const STORED_SEGMENTS: usize = 12;
const MAX_SEGMENT_PAYLOAD: usize = 32 * 1024 * 1024;
const MAX_TRACK_BYTES: usize = 64 * 1024 * 1024;
/// A larger mismatch between timestamps and accumulated durations is a discontinuity.
const RESYNC_MS: u64 = 100;
const BLOCK_TIMEOUT: Duration = Duration::from_secs(3 * TARGET_DURATION_S);

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LiveHlsError {
    #[error("invalid init segment: {0}")]
    BadInit(String),
    #[error("codec configuration cannot change once media has been packaged")]
    InitConflict,
    #[error("channel has no CMAF init segment or no such track")]
    NotConfigured,
    #[error("no media yet")]
    NoMedia,
    #[error("no such segment or part")]
    NotFound,
    #[error("requested position is too far in the future")]
    TooFarAhead,
    #[error("timed out waiting for media")]
    Timeout,
}

struct Part {
    data: Bytes,
    ticks: u64,
    independent: bool,
}

#[derive(Default)]
struct Segment {
    msn: u64,
    parts: Vec<Part>,
    ticks: u64,
    bytes: usize,
    discontinuity: bool,
}

struct Pending {
    data: Bytes,
    ticks: u32,
    cto: i32,
    is_sync: bool,
}

struct Track {
    cfg: CmafTrackInit,
    codecs: String,
    init: Bytes,
    closed: VecDeque<Segment>,
    open: Segment,
    pending: Vec<Pending>,
    pending_ticks: u64,
    pending_bytes: usize,
    pending_dts: u64,
    next_dts: Option<u64>,
    fragment_seq: u32,
    evicted_discontinuities: u64,
    stored_bytes: usize,
    peak_bps: u64,
    /// Playlist text for one `Inner::version`. All players waiting on the same part
    /// wake together and ask for the same text.
    rendered: Option<(u64, Bytes)>,
}

impl Track {
    fn new(cfg: CmafTrackInit) -> Result<Self, LiveHlsError> {
        let bad = |e: &dyn std::fmt::Display| LiveHlsError::BadInit(e.to_string());
        Ok(Self {
            codecs: codec_string(&cfg.stsd_body).map_err(|e| bad(&e))?,
            init: cmaf::build_init_segment(std::slice::from_ref(&cfg))
                .map_err(|e| bad(&e))?
                .into(),
            cfg,
            closed: VecDeque::new(),
            open: Segment::default(),
            pending: Vec::new(),
            pending_ticks: 0,
            pending_bytes: 0,
            pending_dts: 0,
            next_dts: None,
            fragment_seq: 0,
            evicted_discontinuities: 0,
            stored_bytes: 0,
            peak_bps: 0,
            rendered: None,
        })
    }

    fn ts(&self) -> u64 {
        u64::from(self.cfg.timescale)
    }

    fn us_to_ticks(&self, us: u64) -> u64 {
        ((u128::from(us) * u128::from(self.ts()) + 500_000) / 1_000_000) as u64
    }

    fn secs(&self, ticks: u64) -> f64 {
        ticks as f64 / self.ts() as f64
    }

    /// Returns false if the frame cannot be represented and was dropped.
    fn push(&mut self, keyframe: bool, pts_us: i64, duration_us: u32, payload: &[u8]) -> bool {
        let audio = self.cfg.kind == CmafTrackKind::Audio;
        let ticks = self.us_to_ticks(u64::from(duration_us));
        let part_target = self.ts() * PART_TARGET_MS / 1000;
        // A frame longer than PART-TARGET could never form a conforming part.
        if payload.is_empty() || payload.len() > MAX_SEGMENT_PAYLOAD || ticks == 0 || ticks > part_target {
            return false;
        }
        let want = self.us_to_ticks(pts_us.max(0) as u64);
        let is_sync = audio || keyframe;

        let drifted = |next: u64| next.abs_diff(want) > self.ts() * RESYNC_MS / 1000;
        if is_sync && self.next_dts.is_some_and(drifted) {
            self.close_segment();
            self.open.discontinuity = true;
            self.next_dts = None;
        }

        let open_ticks = self.open.ticks + self.pending_ticks;
        let open_bytes = self.open.bytes + self.pending_bytes;
        if (is_sync && open_ticks >= self.ts() * MIN_SEGMENT_S)
            || open_ticks + ticks > self.ts() * TARGET_DURATION_S
            || open_bytes + payload.len() > MAX_SEGMENT_PAYLOAD
        {
            self.close_segment();
        } else if self.pending_ticks + ticks > part_target || (keyframe && !audio) {
            self.flush_part(); // Keyframes always start a part, so players can join there.
        }

        let dts = self.next_dts.unwrap_or(want);
        if self.pending.is_empty() {
            self.pending_dts = dts;
        }
        let cto = if audio { 0 } else { i128::from(want) - i128::from(dts) };
        self.pending.push(Pending {
            data: Bytes::copy_from_slice(payload),
            ticks: ticks as u32,
            cto: cto.clamp(i128::from(i32::MIN), i128::from(i32::MAX)) as i32,
            is_sync,
        });
        self.pending_ticks += ticks;
        self.pending_bytes += payload.len();
        self.next_dts = Some(dts.saturating_add(ticks));
        // Publish as soon as another frame like this one would no longer fit.
        if self.pending_ticks + ticks > part_target {
            self.flush_part();
        }
        true
    }

    fn flush_part(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending);
        let ticks = std::mem::take(&mut self.pending_ticks);
        self.pending_bytes = 0;
        let samples: Vec<_> = pending
            .iter()
            .map(|p| CmafSample {
                data: &p.data,
                duration_ticks: p.ticks,
                composition_time_offset: p.cto,
                is_sync: p.is_sync,
            })
            .collect();
        self.fragment_seq = self.fragment_seq.wrapping_add(1);
        match cmaf::build_media_segment(self.fragment_seq, self.cfg.track_id, self.pending_dts, &samples) {
            Ok(data) => {
                self.open.ticks += ticks;
                self.open.bytes += data.len();
                self.stored_bytes += data.len();
                self.open.parts.push(Part {
                    data: data.into(),
                    ticks,
                    independent: pending[0].is_sync,
                });
            }
            // Unreachable given the limits enforced in push(); never kill ingest for it.
            Err(e) => tracing::error!("dropping live part: {e}"),
        }
    }

    fn close_segment(&mut self) {
        self.flush_part();
        if self.open.parts.is_empty() {
            return;
        }
        let bps = self.open.bytes as u128 * 8 * u128::from(self.ts()) / u128::from(self.open.ticks.max(1));
        self.peak_bps = self.peak_bps.max(u64::try_from(bps).unwrap_or(u64::MAX));
        let next = Segment {
            msn: self.open.msn + 1,
            ..Segment::default()
        };
        self.closed.push_back(std::mem::replace(&mut self.open, next));
        while self.closed.len() > STORED_SEGMENTS
            || (self.stored_bytes > MAX_TRACK_BYTES && self.closed.len() > 1)
        {
            let Some(old) = self.closed.pop_front() else { break };
            self.stored_bytes -= old.bytes;
            self.evicted_discontinuities += u64::from(old.discontinuity);
        }
    }

    fn has_media(&self) -> bool {
        !self.closed.is_empty() || !self.open.parts.is_empty()
    }

    /// Position of the newest published part, for `EXT-X-RENDITION-REPORT`.
    fn last_part(&self) -> Option<(u64, usize)> {
        [Some(&self.open), self.closed.back()]
            .into_iter()
            .flatten()
            .find(|s| !s.parts.is_empty())
            .map(|s| (s.msn, s.parts.len() - 1))
    }

    fn segment(&self, msn: u64) -> Option<&Segment> {
        if msn == self.open.msn {
            return Some(&self.open);
        }
        self.closed.iter().find(|s| s.msn == msn)
    }

    fn playlist(&self, other: Option<(&str, &Track)>) -> String {
        let hidden = self.closed.len().saturating_sub(LISTED_SEGMENTS);
        let first_msn = self.closed.get(hidden).map_or(self.open.msn, |s| s.msn);
        let discontinuities = self.evicted_discontinuities
            + self.closed.iter().take(hidden).filter(|s| s.discontinuity).count() as u64;
        let part_target = PART_TARGET_MS as f64 / 1000.0;
        let mut m = format!(
            "#EXTM3U\n#EXT-X-VERSION:9\n#EXT-X-TARGETDURATION:{TARGET_DURATION_S}\n\
             #EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK={:.3}\n\
             #EXT-X-PART-INF:PART-TARGET={part_target:.3}\n\
             #EXT-X-MEDIA-SEQUENCE:{first_msn}\n#EXT-X-DISCONTINUITY-SEQUENCE:{discontinuities}\n\
             #EXT-X-MAP:URI=\"init.mp4\"\n",
            part_target * 3.0
        );
        let parts_from = self.closed.len().saturating_sub(SEGMENTS_WITH_PARTS);
        for (i, seg) in self.closed.iter().enumerate().skip(hidden) {
            if seg.discontinuity {
                m.push_str("#EXT-X-DISCONTINUITY\n");
            }
            if i >= parts_from {
                self.write_parts(&mut m, seg);
            }
            let _ = write!(m, "#EXTINF:{:.5},\nseg/{}.m4s\n", self.secs(seg.ticks), seg.msn);
        }
        if self.open.discontinuity {
            m.push_str("#EXT-X-DISCONTINUITY\n");
        }
        self.write_parts(&mut m, &self.open);
        let _ = writeln!(
            m,
            "#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"part/{}.{}.m4s\"",
            self.open.msn,
            self.open.parts.len()
        );
        if let Some((name, (msn, part))) = other.and_then(|(n, t)| Some((n, t.last_part()?))) {
            let _ = writeln!(
                m,
                "#EXT-X-RENDITION-REPORT:URI=\"../{name}/playlist.m3u8\",LAST-MSN={msn},LAST-PART={part}"
            );
        }
        m
    }

    fn write_parts(&self, m: &mut String, seg: &Segment) {
        for (i, p) in seg.parts.iter().enumerate() {
            let independent = if p.independent { ",INDEPENDENT=YES" } else { "" };
            let _ = writeln!(
                m,
                "#EXT-X-PART:DURATION={:.5},URI=\"part/{}.{i}.m4s\"{independent}",
                self.secs(p.ticks),
                seg.msn
            );
        }
    }
}

#[derive(Default)]
struct Inner {
    video: Option<Track>,
    audio: Option<Track>,
    seen_keyframe: bool,
    rejected_frames: u64,
    version: u64,
}

impl Inner {
    fn track(&self, kind: CmafTrackKind) -> Result<&Track, LiveHlsError> {
        match kind {
            CmafTrackKind::Video => self.video.as_ref(),
            CmafTrackKind::Audio => self.audio.as_ref(),
        }
        .ok_or(LiveHlsError::NotConfigured)
    }
}

pub struct LiveHls {
    inner: Mutex<Inner>,
    /// Bumped after every published change; wakes blocked playlist and part requests.
    version: watch::Sender<u64>,
}

impl Default for LiveHls {
    fn default() -> Self {
        Self {
            inner: Mutex::default(),
            version: watch::Sender::new(0),
        }
    }
}

impl LiveHls {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Install the publisher's codec configuration (at most one video + one audio track).
    /// Re-sending an equivalent init after a reconnect is a no-op.
    pub fn configure(&self, init_segment: &[u8]) -> Result<(), LiveHlsError> {
        let parsed = cmaf::parse_init_segment(init_segment)
            .map_err(|e| LiveHlsError::BadInit(e.to_string()))?;
        let mut new = Inner::default();
        for t in parsed.tracks {
            let slot = match t.kind {
                CmafTrackKind::Video => &mut new.video,
                CmafTrackKind::Audio => &mut new.audio,
            };
            if slot.is_some() {
                return Err(LiveHlsError::BadInit("more than one track of the same kind".into()));
            }
            *slot = Some(Track::new(CmafTrackInit {
                track_id: t.track_id,
                kind: t.kind,
                timescale: t.timescale,
                width: t.width,
                height: t.height,
                stsd_body: t.stsd_body,
            })?);
        }
        let mut cur = self.lock();
        let cfg = |t: &Option<Track>| t.as_ref().map(|t| t.cfg.clone());
        if cfg(&cur.video) == cfg(&new.video) && cfg(&cur.audio) == cfg(&new.audio) {
            return Ok(());
        }
        if cur.seen_keyframe || [&cur.video, &cur.audio].into_iter().flatten().any(|t| t.next_dts.is_some()) {
            return Err(LiveHlsError::InitConflict);
        }
        new.version = cur.version + 1;
        *cur = new;
        Ok(())
    }

    /// Package one frame. Does nothing until `configure` has succeeded.
    pub fn push(&self, kind: CmafTrackKind, keyframe: bool, pts_us: i64, duration_us: u32, payload: &[u8]) {
        let mut inner = self.lock();
        let inner = &mut *inner;
        match kind {
            CmafTrackKind::Video if inner.video.is_some() => inner.seen_keyframe |= keyframe,
            CmafTrackKind::Audio if inner.audio.is_some() => {}
            _ => return,
        }
        // Both tracks start at the first decodable picture.
        if inner.video.is_some() && !inner.seen_keyframe {
            return;
        }
        let track = match kind {
            CmafTrackKind::Video => inner.video.as_mut(),
            CmafTrackKind::Audio => inner.audio.as_mut(),
        };
        let Some(track) = track else { return };
        let before = track.last_part();
        if !track.push(keyframe, pts_us, duration_us, payload) {
            inner.rejected_frames += 1;
        } else if track.last_part() != before {
            inner.version += 1;
            self.version.send_replace(inner.version);
        }
    }

    /// Publish the frames still waiting for a full part; used when a publisher leaves.
    pub fn flush(&self) {
        let mut inner = self.lock();
        let inner = &mut *inner;
        for track in [&mut inner.video, &mut inner.audio].into_iter().flatten() {
            track.flush_part();
        }
        inner.version += 1;
        self.version.send_replace(inner.version);
    }

    /// Frames that could not be packaged: empty, oversized, or with a duration of
    /// zero or more than `PART-TARGET`.
    pub fn rejected_frames(&self) -> u64 {
        self.lock().rejected_frames
    }

    pub fn init_segment(&self, kind: CmafTrackKind) -> Result<Bytes, LiveHlsError> {
        Ok(self.lock().track(kind)?.init.clone())
    }

    pub fn segment(&self, kind: CmafTrackKind, msn: u64) -> Result<Vec<Bytes>, LiveHlsError> {
        let inner = self.lock();
        let track = inner.track(kind)?;
        let seg = track.closed.iter().find(|s| s.msn == msn).ok_or(LiveHlsError::NotFound)?;
        Ok(seg.parts.iter().map(|p| p.data.clone()).collect())
    }

    /// Return a part, waiting for it if it is the one advertised by the preload hint.
    pub async fn part(&self, kind: CmafTrackKind, msn: u64, part: usize) -> Result<Bytes, LiveHlsError> {
        self.wait_until(|inner| {
            let track = inner.track(kind)?;
            let seg = track.segment(msn).ok_or(LiveHlsError::NotFound)?;
            if let Some(p) = seg.parts.get(part) {
                return Ok(Some(p.data.clone()));
            }
            // A hinted part can fail to materialise when the segment closes first.
            if msn == track.open.msn && part == seg.parts.len() {
                Ok(None)
            } else {
                Err(LiveHlsError::NotFound)
            }
        })
        .await
    }

    /// Render a media playlist, blocking until it contains the requested
    /// `_HLS_msn` / `_HLS_part` position.
    pub async fn playlist(
        &self,
        kind: CmafTrackKind,
        at: Option<(u64, Option<usize>)>,
    ) -> Result<Bytes, LiveHlsError> {
        self.wait_until(|inner| {
            let track = inner.track(kind)?;
            if let Some((msn, part)) = at {
                let open = &track.open;
                if msn > open.msn.saturating_add(1) {
                    return Err(LiveHlsError::TooFarAhead);
                }
                let ready = msn < open.msn || (msn == open.msn && part.is_some_and(|p| p < open.parts.len()));
                if !ready {
                    return Ok(None);
                }
            } else if !track.has_media() {
                return Err(LiveHlsError::NoMedia);
            }
            let other = match kind {
                CmafTrackKind::Video => inner.audio.as_ref().map(|t| ("audio", t)),
                CmafTrackKind::Audio => inner.video.as_ref().map(|t| ("video", t)),
            };
            if let Some((version, text)) = &track.rendered {
                if *version == inner.version {
                    return Ok(Some(text.clone()));
                }
            }
            let text = Bytes::from(track.playlist(other));
            let version = inner.version;
            let slot = match kind {
                CmafTrackKind::Video => &mut inner.video,
                CmafTrackKind::Audio => &mut inner.audio,
            };
            if let Some(track) = slot {
                track.rendered = Some((version, text.clone()));
            }
            Ok(Some(text))
        })
        .await
    }

    pub fn multivariant_playlist(&self) -> Result<String, LiveHlsError> {
        let inner = self.lock();
        let tracks: Vec<_> = [&inner.video, &inner.audio].into_iter().flatten().collect();
        if tracks.is_empty() {
            return Err(LiveHlsError::NotConfigured);
        }
        if !tracks.iter().all(|t| t.has_media()) {
            return Err(LiveHlsError::NoMedia);
        }
        let bps: u64 = tracks
            .iter()
            .map(|t| {
                let open = t.open.bytes as u128 * 8 * u128::from(t.ts()) / u128::from(t.open.ticks.max(1));
                t.peak_bps.max(u64::try_from(open).unwrap_or(u64::MAX))
            })
            .fold(0u64, u64::saturating_add)
            .max(1);
        let codecs: Vec<_> = tracks.iter().map(|t| t.codecs.as_str()).collect();
        let mut m = String::from("#EXTM3U\n#EXT-X-VERSION:9\n");
        let mut attrs = format!("BANDWIDTH={bps},CODECS=\"{}\"", codecs.join(","));
        let uri = if let Some(v) = &inner.video {
            if v.cfg.width > 0 && v.cfg.height > 0 {
                let _ = write!(attrs, ",RESOLUTION={}x{}", v.cfg.width, v.cfg.height);
            }
            if inner.audio.is_some() {
                m.push_str(
                    "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Main\",DEFAULT=YES,\
                     AUTOSELECT=YES,URI=\"audio/playlist.m3u8\"\n",
                );
                attrs.push_str(",AUDIO=\"audio\"");
            }
            "video/playlist.m3u8"
        } else {
            "audio/playlist.m3u8"
        };
        let _ = write!(m, "#EXT-X-STREAM-INF:{attrs}\n{uri}\n");
        Ok(m)
    }

    async fn wait_until<T>(
        &self,
        mut check: impl FnMut(&mut Inner) -> Result<Option<T>, LiveHlsError>,
    ) -> Result<T, LiveHlsError> {
        // Subscribe before the first check so an update in between is not missed.
        let mut rx = self.version.subscribe();
        let wait = async {
            loop {
                if let Some(v) = check(&mut self.lock())? {
                    return Ok(v);
                }
                if rx.changed().await.is_err() {
                    return Err(LiveHlsError::Timeout);
                }
            }
        };
        tokio::time::timeout(BLOCK_TIMEOUT, wait)
            .await
            .unwrap_or(Err(LiveHlsError::Timeout))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use CmafTrackKind::{Audio, Video};

    const FRAME_US: i64 = 33_333;

    fn bx(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        [&(body.len() as u32 + 8).to_be_bytes()[..], kind, body].concat()
    }

    fn init(level: u8) -> Vec<u8> {
        let entry = bx(b"avc1", &[vec![0u8; 78], bx(b"avcC", &[1, 0x64, 0, level])].concat());
        cmaf::build_init_segment(&[CmafTrackInit {
            track_id: 1,
            kind: Video,
            timescale: 90_000,
            width: 640,
            height: 360,
            stsd_body: [&[0, 0, 0, 0, 0, 0, 0, 1][..], &entry].concat(),
        }])
        .unwrap()
    }

    fn live(gop: i64, frames: std::ops::Range<i64>) -> LiveHls {
        let hls = LiveHls::default();
        hls.configure(&init(31)).unwrap();
        push(&hls, gop, frames);
        hls
    }

    fn push(hls: &LiveHls, gop: i64, frames: std::ops::Range<i64>) {
        for i in frames {
            hls.push(Video, i % gop == 0, i * FRAME_US, FRAME_US as u32, &[i as u8; 100]);
        }
    }

    /// Checks RFC 8216bis duration rules and that parts tile each segment exactly.
    fn check(hls: &LiveHls) {
        let inner = hls.lock();
        let t = inner.video.as_ref().unwrap();
        for (i, s) in t.closed.iter().enumerate() {
            assert_eq!(s.ticks, s.parts.iter().map(|p| p.ticks).sum::<u64>());
            assert!(t.secs(s.ticks).round() as u64 <= TARGET_DURATION_S);
            assert!(i == 0 || s.msn == t.closed[i - 1].msn + 1);
            for p in &s.parts {
                assert!(p.ticks <= 90 * PART_TARGET_MS);
            }
            for w in s.parts.windows(2) {
                assert!(w[1].independent || w[0].ticks * 100 >= 85 * 90 * PART_TARGET_MS);
            }
        }
        let mut dts = None;
        for p in t.closed.iter().flat_map(|s| &s.parts) {
            let m = cmaf::parse_media_segment(&p.data).unwrap();
            assert!(dts.is_none_or(|d| d == m.base_media_decode_time));
            dts = Some(m.base_media_decode_time + p.ticks);
        }
    }

    #[test]
    fn segments_and_parts_obey_ll_hls_rules_for_short_and_long_gops() {
        for gop in [1, 7, 30, 60, 90, 300] {
            check(&live(gop, 0..900));
        }
    }

    #[test]
    fn window_is_bounded_and_sequence_numbers_never_restart() {
        let hls = live(30, 0..3000); // 100 s
        let inner = hls.lock();
        let t = inner.video.as_ref().unwrap();
        assert_eq!(t.closed.len(), STORED_SEGMENTS);
        let held: usize = t.closed.iter().map(|s| s.bytes).sum::<usize>() + t.open.bytes;
        assert_eq!(t.stored_bytes, held);
        let text = t.playlist(None);
        let first = t.closed[STORED_SEGMENTS - LISTED_SEGMENTS].msn;
        assert!(text.contains(&format!("#EXT-X-MEDIA-SEQUENCE:{first}\n")));
        assert_eq!(text.matches("#EXTINF").count(), LISTED_SEGMENTS);
    }

    #[test]
    fn b_frames_get_signed_composition_offsets() {
        let hls = LiveHls::default();
        hls.configure(&init(31)).unwrap();
        // Decode order I P B B with display order 0 3 1 2, repeated.
        for i in 0..40i64 {
            let display = i / 4 * 4 + [0, 3, 1, 2][(i % 4) as usize];
            hls.push(Video, i % 20 == 0, display * FRAME_US, FRAME_US as u32, b"x");
        }
        let inner = hls.lock();
        let t = inner.video.as_ref().unwrap();
        let first = cmaf::parse_media_segment(&t.closed.front().unwrap_or(&t.open).parts[0].data).unwrap();
        let cto: Vec<_> = first.samples.iter().take(4).map(|s| s.composition_time_offset / 3000).collect();
        assert_eq!(cto, [0, 2, -1, -1]);
    }

    #[test]
    fn timestamp_jump_is_signalled_as_discontinuity() {
        let hls = live(30, 0..30);
        for i in 0..90i64 {
            hls.push(Video, i % 30 == 0, 60_000_000 + i * FRAME_US, FRAME_US as u32, b"x");
        }
        let inner = hls.lock();
        let t = inner.video.as_ref().unwrap();
        assert_eq!(t.playlist(None).matches("#EXT-X-DISCONTINUITY\n").count(), 1);
        let after = cmaf::parse_media_segment(&t.closed[1].parts[0].data).unwrap();
        assert_eq!(after.base_media_decode_time, 60 * 90_000);
    }

    #[test]
    fn hostile_frames_are_dropped_and_counted() {
        let hls = live(30, 0..10);
        for (pts, dur, data) in [(0, 0, &b"x"[..]), (0, u32::MAX, b"x"), (0, 33_333, b"")] {
            hls.push(Video, true, pts, dur, data);
        }
        assert_eq!(hls.rejected_frames(), 3);
        for pts in [i64::MIN, i64::MAX, -1, 0] {
            hls.push(Video, true, pts, 33_333, b"x");
            hls.push(Video, false, i64::MAX, 33_333, b"x");
        }
        assert!(hls.lock().video.as_ref().unwrap().playlist(None).starts_with("#EXTM3U"));
    }

    #[test]
    fn codec_config_is_validated_and_frozen_once_media_exists() {
        let hls = LiveHls::default();
        assert!(matches!(hls.configure(b"junk"), Err(LiveHlsError::BadInit(_))));
        hls.push(Video, true, 0, 33_333, b"x"); // Unconfigured: ignored.
        assert_eq!(hls.multivariant_playlist(), Err(LiveHlsError::NotConfigured));
        hls.configure(&init(30)).unwrap();
        hls.configure(&init(31)).unwrap();
        push(&hls, 30, 0..5);
        hls.configure(&init(31)).unwrap();
        assert_eq!(hls.configure(&init(40)), Err(LiveHlsError::InitConflict));
    }

    #[tokio::test]
    async fn blocking_reload_and_preload_hint_wait_for_media() {
        let hls = Arc::new(live(60, 0..15)); // One 10-frame part published.
        assert_eq!(hls.playlist(Video, Some((2, None))).await, Err(LiveHlsError::TooFarAhead));
        assert_eq!(hls.part(Video, 0, 2).await, Err(LiveHlsError::NotFound));
        assert_eq!(hls.playlist(Audio, None).await, Err(LiveHlsError::NotConfigured));
        assert!(hls.playlist(Video, Some((0, Some(0)))).await.is_ok());

        let (a, b) = (Arc::clone(&hls), Arc::clone(&hls));
        let list = tokio::spawn(async move { a.playlist(Video, Some((0, Some(1)))).await });
        let part = tokio::spawn(async move { b.part(Video, 0, 1).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!list.is_finished() && !part.is_finished());
        push(&hls, 60, 15..20);
        let text = list.await.unwrap().unwrap();
        assert!(std::str::from_utf8(&text).unwrap().contains("part/0.1.m4s\""));
        assert!(!part.await.unwrap().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_requests_time_out_when_the_publisher_stalls() {
        let hls = live(60, 0..15);
        assert_eq!(hls.playlist(Video, Some((0, None))).await, Err(LiveHlsError::Timeout));
    }
}
