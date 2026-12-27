//! Bounds-checked ISO BMFF (MP4) box & `moov` parser and GOP boundary indexer.
//!
//! Supports both faststart (`moov` before `mdat`) and trailing `moov` layouts,
//! 32-bit/64-bit box sizes (`largesize`), `stco` & `co64` chunk offsets, `stts`,
//! v0/v1 `ctts`, `stss` sync keyframes, `stsc`, `stsz`, and `avc1`/`hvc1`/`mp4a`
//! codec tags. Rejects malformed/truncated/overflowing boxes without panicking.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAX_MOOV_BYTES: u64 = 64 * 1024 * 1024;
const MAX_BOXES: usize = 65_536;
pub const MAX_STSD_BYTES: usize = 256 * 1024;
#[cfg(not(fuzzing))]
pub const MAX_SAMPLES_PER_TRACK: usize = 2_000_000;
/// Tiny files can legitimately declare millions of samples; a lower cap keeps the
/// fuzzer at useful speed without skipping any code path.
#[cfg(fuzzing)]
pub const MAX_SAMPLES_PER_TRACK: usize = 5_000;

#[derive(Debug, Error)]
pub enum Mp4Error {
    #[error("truncated MP4 box or table: {0}")]
    Truncated(&'static str),
    #[error("invalid MP4 structure: {0}")]
    Invalid(&'static str),
    #[error("numeric overflow while parsing MP4 box: {0}")]
    Overflow(&'static str),
    #[error("MP4 file contains no `moov` box")]
    MissingMoov,
    #[error("MP4 `moov` box exceeds safety cap ({0} bytes)")]
    MoovTooLarge(u64),
    #[error("MP4 contains no supported video or audio tracks")]
    NoSupportedTracks,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mp4TrackKind {
    Video,
    Audio,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SampleEntry {
    pub sample_index: u32,
    pub file_offset: u64,
    pub size: u32,
    pub dts_us: i64,
    pub pts_us: i64,
    pub duration_us: u32,
    #[serde(default)]
    pub dts_ticks: u64,
    #[serde(default)]
    pub duration_ticks: u32,
    #[serde(default)]
    pub cto_ticks: i32,
    pub is_sync: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackIndex {
    pub track_id: u32,
    pub kind: Mp4TrackKind,
    pub codec: String,
    pub timescale: u32,
    pub duration_us: u64,
    #[serde(default)]
    pub width: u32,
    #[serde(default)]
    pub height: u32,
    /// Raw `stsd` box body (starting at version/flags) for lossless CMAF init generation.
    #[serde(default)]
    pub stsd_body: Vec<u8>,
    pub samples: Vec<SampleEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GopIndexEntry {
    pub gop_id: u64,
    pub start_pts_us: i64,
    pub end_pts_us: i64,
    pub video_start_sample: usize,
    pub video_end_sample: usize, // exclusive
    pub audio_start_sample: usize,
    pub audio_end_sample: usize, // exclusive
    pub min_byte_offset: u64,
    pub max_byte_end: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mp4MediaIndex {
    pub duration_us: u64,
    pub video: Option<TrackIndex>,
    pub audio: Option<TrackIndex>,
    pub gops: Vec<GopIndexEntry>,
}

impl Mp4MediaIndex {
    pub fn find_gop_by_pts(&self, pts_us: i64) -> Option<&GopIndexEntry> {
        if self.gops.is_empty() {
            return None;
        }
        let idx = self
            .gops
            .partition_point(|g| g.start_pts_us <= pts_us)
            .saturating_sub(1);
        self.gops.get(idx)
    }

    pub fn summary(&self) -> Mp4IndexSummary {
        Mp4IndexSummary {
            duration_us: self.duration_us,
            video_codec: self.video.as_ref().map(|v| v.codec.clone()),
            video_samples: self.video.as_ref().map_or(0, |v| v.samples.len()),
            audio_codec: self.audio.as_ref().map(|a| a.codec.clone()),
            audio_samples: self.audio.as_ref().map_or(0, |a| a.samples.len()),
            gop_count: self.gops.len(),
            gops: self.gops.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mp4IndexSummary {
    pub duration_us: u64,
    pub video_codec: Option<String>,
    pub video_samples: usize,
    pub audio_codec: Option<String>,
    pub audio_samples: usize,
    pub gop_count: usize,
    pub gops: Vec<GopIndexEntry>,
}

impl Mp4IndexSummary {
    /// The same totals with an empty `gops` table.
    pub fn without_gops(&self) -> Self {
        Self {
            gops: Vec::new(),
            duration_us: self.duration_us,
            video_codec: self.video_codec.clone(),
            video_samples: self.video_samples,
            audio_codec: self.audio_codec.clone(),
            audio_samples: self.audio_samples,
            gop_count: self.gop_count,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BoxHeader {
    pub box_type: [u8; 4],
    pub header_len: u64,
    pub total_size: u64,
}

/// Parse an ISO BMFF box header from at least 8 bytes (16 bytes for `size == 1`).
pub fn parse_box_header(buf: &[u8], remaining_in_container: u64) -> Result<BoxHeader, Mp4Error> {
    if buf.len() < 8 || remaining_in_container < 8 {
        return Err(Mp4Error::Truncated("box header"));
    }
    let size32 = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as u64;
    let box_type = [buf[4], buf[5], buf[6], buf[7]];

    let (header_len, total_size) = if size32 == 1 {
        if buf.len() < 16 || remaining_in_container < 16 {
            return Err(Mp4Error::Truncated("largesize box header"));
        }
        let size64 = u64::from_be_bytes(buf[8..16].try_into().unwrap());
        if size64 < 16 {
            return Err(Mp4Error::Invalid("largesize smaller than header"));
        }
        (16u64, size64)
    } else if size32 == 0 {
        (8u64, remaining_in_container)
    } else {
        if size32 < 8 {
            return Err(Mp4Error::Invalid("box size smaller than 8"));
        }
        (8u64, size32)
    };

    if total_size > remaining_in_container {
        return Err(Mp4Error::Truncated("box extends beyond parent container"));
    }

    Ok(BoxHeader {
        box_type,
        header_len,
        total_size,
    })
}

fn read_u32(data: &[u8], off: usize) -> Result<u32, Mp4Error> {
    let end = off.checked_add(4).ok_or(Mp4Error::Overflow("u32 offset"))?;
    let s = data.get(off..end).ok_or(Mp4Error::Truncated("u32"))?;
    Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_i32(data: &[u8], off: usize) -> Result<i32, Mp4Error> {
    Ok(read_u32(data, off)? as i32)
}

fn read_u64(data: &[u8], off: usize) -> Result<u64, Mp4Error> {
    let end = off.checked_add(8).ok_or(Mp4Error::Overflow("u64 offset"))?;
    let s = data.get(off..end).ok_or(Mp4Error::Truncated("u64"))?;
    Ok(u64::from_be_bytes(s.try_into().unwrap()))
}

fn iter_boxes(data: &[u8]) -> Result<Vec<([u8; 4], &[u8])>, Mp4Error> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        let rem = (data.len() - pos) as u64;
        let hdr = parse_box_header(&data[pos..], rem)?;
        let start = pos
            .checked_add(hdr.header_len as usize)
            .ok_or(Mp4Error::Overflow("box body start"))?;
        let end = pos
            .checked_add(hdr.total_size as usize)
            .ok_or(Mp4Error::Overflow("box body end"))?;
        if out.len() >= MAX_BOXES {
            return Err(Mp4Error::Invalid("too many boxes in container"));
        }
        out.push((hdr.box_type, &data[start..end]));
        pos = end;
    }
    Ok(out)
}

fn find_child<'a>(data: &'a [u8], target: &[u8; 4]) -> Result<Option<&'a [u8]>, Mp4Error> {
    // Stops at the match and allocates nothing: a 64 MiB `moov` can hold millions of
    // tiny boxes, and this runs a dozen times per track.
    let mut rest = data;
    while !rest.is_empty() {
        let hdr = parse_box_header(rest, rest.len() as u64)?;
        let (whole, tail) = rest.split_at(hdr.total_size as usize);
        if &hdr.box_type == target {
            return Ok(Some(&whole[hdr.header_len as usize..]));
        }
        rest = tail;
    }
    Ok(None)
}

fn scale_to_us(ticks: i128, timescale: u32) -> i64 {
    if timescale == 0 {
        return 0;
    }
    let scaled = (ticks * 1_000_000i128) / i128::from(timescale);
    scaled.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

fn parse_mvhd_duration_us(mvhd: &[u8]) -> Result<u64, Mp4Error> {
    if mvhd.len() < 4 {
        return Err(Mp4Error::Truncated("mvhd"));
    }
    let version = mvhd[0];
    let (timescale, duration) = if version == 1 {
        if mvhd.len() < 32 {
            return Err(Mp4Error::Truncated("mvhd v1"));
        }
        (read_u32(mvhd, 20)?, read_u64(mvhd, 24)?)
    } else {
        if mvhd.len() < 20 {
            return Err(Mp4Error::Truncated("mvhd v0"));
        }
        (read_u32(mvhd, 12)?, u64::from(read_u32(mvhd, 16)?))
    };
    if timescale == 0 {
        return Ok(0);
    }
    Ok(((u128::from(duration) * 1_000_000u128) / u128::from(timescale)).min(u64::MAX as u128) as u64)
}

fn parse_tkhd(tkhd: &[u8]) -> Result<(u32, u32, u32), Mp4Error> {
    if tkhd.len() < 4 {
        return Err(Mp4Error::Truncated("tkhd"));
    }
    if tkhd[0] == 1 {
        let id = read_u32(tkhd, 20)?;
        let (w, h) = if tkhd.len() >= 96 {
            (read_u32(tkhd, 88)? >> 16, read_u32(tkhd, 92)? >> 16)
        } else {
            (0, 0)
        };
        Ok((id, w, h))
    } else {
        let id = read_u32(tkhd, 12)?;
        let (w, h) = if tkhd.len() >= 84 {
            (read_u32(tkhd, 76)? >> 16, read_u32(tkhd, 80)? >> 16)
        } else {
            (0, 0)
        };
        Ok((id, w, h))
    }
}

fn parse_mdhd(mdhd: &[u8]) -> Result<(u32, u64), Mp4Error> {
    if mdhd.len() < 4 {
        return Err(Mp4Error::Truncated("mdhd"));
    }
    if mdhd[0] == 1 {
        if mdhd.len() < 32 {
            return Err(Mp4Error::Truncated("mdhd v1"));
        }
        Ok((read_u32(mdhd, 20)?, read_u64(mdhd, 24)?))
    } else {
        if mdhd.len() < 20 {
            return Err(Mp4Error::Truncated("mdhd v0"));
        }
        Ok((read_u32(mdhd, 12)?, u64::from(read_u32(mdhd, 16)?)))
    }
}

fn parse_hdlr_kind(hdlr: &[u8]) -> Result<Option<Mp4TrackKind>, Mp4Error> {
    if hdlr.len() < 12 {
        return Err(Mp4Error::Truncated("hdlr"));
    }
    match &hdlr[8..12] {
        b"vide" => Ok(Some(Mp4TrackKind::Video)),
        b"soun" => Ok(Some(Mp4TrackKind::Audio)),
        _ => Ok(None),
    }
}

fn parse_stsd_codec(stsd: &[u8]) -> Result<String, Mp4Error> {
    if stsd.len() < 16 {
        return Err(Mp4Error::Truncated("stsd"));
    }
    let count = read_u32(stsd, 4)?;
    if count == 0 {
        return Ok("unknown".to_string());
    }
    let tag = &stsd[12..16];
    Ok(String::from_utf8_lossy(tag).to_string())
}

fn parse_stts(stts: &[u8]) -> Result<Vec<(u32, u32)>, Mp4Error> {
    if stts.len() < 8 {
        return Err(Mp4Error::Truncated("stts"));
    }
    let count = read_u32(stts, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(8).ok_or(Mp4Error::Overflow("stts"))?)
        .ok_or(Mp4Error::Overflow("stts"))?;
    if stts.len() < needed {
        return Err(Mp4Error::Truncated("stts entries"));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    for i in 0..count {
        let base = 8 + i * 8;
        out.push((read_u32(stts, base)?, read_u32(stts, base + 4)?));
    }
    Ok(out)
}

fn parse_ctts(ctts: &[u8]) -> Result<Vec<(u32, i64)>, Mp4Error> {
    if ctts.len() < 8 {
        return Err(Mp4Error::Truncated("ctts"));
    }
    let version = ctts[0];
    let count = read_u32(ctts, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(8).ok_or(Mp4Error::Overflow("ctts"))?)
        .ok_or(Mp4Error::Overflow("ctts"))?;
    if ctts.len() < needed {
        return Err(Mp4Error::Truncated("ctts entries"));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    for i in 0..count {
        let base = 8 + i * 8;
        let sample_count = read_u32(ctts, base)?;
        let offset = if version == 1 {
            i64::from(read_i32(ctts, base + 4)?)
        } else {
            i64::from(read_u32(ctts, base + 4)?)
        };
        out.push((sample_count, offset));
    }
    Ok(out)
}

fn parse_stss(stss: &[u8]) -> Result<Vec<u32>, Mp4Error> {
    if stss.len() < 8 {
        return Err(Mp4Error::Truncated("stss"));
    }
    let count = read_u32(stss, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(4).ok_or(Mp4Error::Overflow("stss"))?)
        .ok_or(Mp4Error::Overflow("stss"))?;
    if stss.len() < needed {
        return Err(Mp4Error::Truncated("stss entries"));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    for i in 0..count {
        // 1-indexed in ISO BMFF -> convert to 0-indexed sample index.
        let one_based = read_u32(stss, 8 + i * 4)?;
        if one_based > 0 {
            out.push(one_based - 1);
        }
    }
    Ok(out)
}

fn parse_stsc(stsc: &[u8]) -> Result<Vec<(u32, u32)>, Mp4Error> {
    if stsc.len() < 8 {
        return Err(Mp4Error::Truncated("stsc"));
    }
    let count = read_u32(stsc, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(12).ok_or(Mp4Error::Overflow("stsc"))?)
        .ok_or(Mp4Error::Overflow("stsc"))?;
    if stsc.len() < needed {
        return Err(Mp4Error::Truncated("stsc entries"));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    for i in 0..count {
        let base = 8 + i * 12;
        let first_chunk = read_u32(stsc, base)?; // 1-based
        let samples_per_chunk = read_u32(stsc, base + 4)?;
        if first_chunk == 0 {
            return Err(Mp4Error::Invalid("stsc first_chunk is 0"));
        }
        out.push((first_chunk, samples_per_chunk));
    }
    Ok(out)
}

fn parse_stsz(stsz: &[u8]) -> Result<Vec<u32>, Mp4Error> {
    if stsz.len() < 12 {
        return Err(Mp4Error::Truncated("stsz"));
    }
    let default_size = read_u32(stsz, 4)?;
    let count = read_u32(stsz, 8)? as usize;
    if count > MAX_SAMPLES_PER_TRACK {
        return Err(Mp4Error::Invalid("stsz sample count exceeds cap"));
    }
    if default_size != 0 {
        return Ok(vec![default_size; count]);
    }
    let needed = 12usize
        .checked_add(count.checked_mul(4).ok_or(Mp4Error::Overflow("stsz"))?)
        .ok_or(Mp4Error::Overflow("stsz"))?;
    if stsz.len() < needed {
        return Err(Mp4Error::Truncated("stsz entries"));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(read_u32(stsz, 12 + i * 4)?);
    }
    Ok(out)
}

fn parse_stco(stco: &[u8]) -> Result<Vec<u64>, Mp4Error> {
    if stco.len() < 8 {
        return Err(Mp4Error::Truncated("stco"));
    }
    let count = read_u32(stco, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(4).ok_or(Mp4Error::Overflow("stco"))?)
        .ok_or(Mp4Error::Overflow("stco"))?;
    if stco.len() < needed {
        return Err(Mp4Error::Truncated("stco entries"));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(u64::from(read_u32(stco, 8 + i * 4)?));
    }
    Ok(out)
}

fn parse_co64(co64: &[u8]) -> Result<Vec<u64>, Mp4Error> {
    if co64.len() < 8 {
        return Err(Mp4Error::Truncated("co64"));
    }
    let count = read_u32(co64, 4)? as usize;
    let needed = 8usize
        .checked_add(count.checked_mul(8).ok_or(Mp4Error::Overflow("co64"))?)
        .ok_or(Mp4Error::Overflow("co64"))?;
    if co64.len() < needed {
        return Err(Mp4Error::Truncated("co64 entries"));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(read_u64(co64, 8 + i * 8)?);
    }
    Ok(out)
}

/// `media_time` of the first non-empty edit, in track timescale units.
fn first_edit_media_time(trak: &[u8]) -> Result<Option<i64>, Mp4Error> {
    let Some(edts) = find_child(trak, b"edts")? else {
        return Ok(None);
    };
    let Some(elst) = find_child(edts, b"elst")? else {
        return Ok(None);
    };
    let v1 = elst.first() == Some(&1);
    let entry_len = if v1 { 20 } else { 12 };
    for entry in elst.get(8..).unwrap_or(&[]).chunks_exact(entry_len) {
        let media_time = if v1 {
            read_u64(entry, 8)? as i64
        } else {
            i64::from(read_i32(entry, 4)?)
        };
        if media_time >= 0 {
            return Ok(Some(media_time));
        }
    }
    Ok(None)
}

/// Returns `None` without expanding sample tables when `wanted` rejects the kind.
fn parse_trak(
    trak: &[u8],
    wanted: impl Fn(Mp4TrackKind) -> bool,
) -> Result<Option<TrackIndex>, Mp4Error> {
    let (track_id, width, height) = match find_child(trak, b"tkhd")? {
        Some(tkhd) => parse_tkhd(tkhd)?,
        None => (0, 0, 0),
    };
    let Some(mdia) = find_child(trak, b"mdia")? else {
        return Ok(None);
    };
    let Some(hdlr) = find_child(mdia, b"hdlr")? else {
        return Ok(None);
    };
    let Some(kind) = parse_hdlr_kind(hdlr)? else {
        return Ok(None);
    };
    if !wanted(kind) {
        return Ok(None);
    }
    let Some(mdhd) = find_child(mdia, b"mdhd")? else {
        return Err(Mp4Error::Truncated("mdhd missing"));
    };
    let (timescale, dur_ticks) = parse_mdhd(mdhd)?;
    if timescale == 0 {
        return Err(Mp4Error::Invalid("mdhd timescale is zero"));
    }
    let duration_us =
        ((u128::from(dur_ticks) * 1_000_000u128) / u128::from(timescale)).min(u64::MAX as u128) as u64;

    let Some(minf) = find_child(mdia, b"minf")? else {
        return Err(Mp4Error::Truncated("minf missing"));
    };
    let Some(stbl) = find_child(minf, b"stbl")? else {
        return Err(Mp4Error::Truncated("stbl missing"));
    };

    let (codec, stsd_body) = match find_child(stbl, b"stsd")? {
        Some(stsd) => {
            if stsd.len() > MAX_STSD_BYTES {
                return Err(Mp4Error::Invalid("stsd exceeds safety cap"));
            }
            (parse_stsd_codec(stsd)?, stsd.to_vec())
        }
        None => ("unknown".to_string(), Vec::new()),
    };
    let stts = parse_stts(find_child(stbl, b"stts")?.ok_or(Mp4Error::Truncated("stts missing"))?)?;
    let ctts = match find_child(stbl, b"ctts")? {
        Some(b) => parse_ctts(b)?,
        None => Vec::new(),
    };
    let stss = match find_child(stbl, b"stss")? {
        Some(b) => Some(parse_stss(b)?),
        None => None,
    };
    let stsc = parse_stsc(find_child(stbl, b"stsc")?.ok_or(Mp4Error::Truncated("stsc missing"))?)?;
    let stsz = parse_stsz(find_child(stbl, b"stsz")?.ok_or(Mp4Error::Truncated("stsz missing"))?)?;
    let chunk_offsets = if let Some(co64) = find_child(stbl, b"co64")? {
        parse_co64(co64)?
    } else if let Some(stco) = find_child(stbl, b"stco")? {
        parse_stco(stco)?
    } else {
        return Err(Mp4Error::Truncated("stco/co64 missing"));
    };

    let sample_count = stsz.len();
    if sample_count == 0 {
        return Ok(Some(TrackIndex {
            track_id,
            kind,
            codec,
            timescale,
            duration_us,
            width,
            height,
            stsd_body,
            samples: Vec::new(),
        }));
    }

    // Expand file offsets via stsc + stco/co64 + stsz.
    let mut offsets = Vec::with_capacity(sample_count);
    let mut sample_cursor = 0usize;
    for (chunk_idx, &chunk_off) in chunk_offsets.iter().enumerate() {
        let one_based_chunk = (chunk_idx + 1) as u32;
        let run_idx = stsc
            .partition_point(|&(first, _)| first <= one_based_chunk)
            .saturating_sub(1);
        let samples_in_chunk = stsc
            .get(run_idx)
            .ok_or(Mp4Error::Invalid("stsc missing chunk run"))?
            .1;
        let mut off = chunk_off;
        for _ in 0..samples_in_chunk {
            if sample_cursor >= sample_count {
                break;
            }
            let sz = stsz[sample_cursor];
            offsets.push(off);
            off = off
                .checked_add(u64::from(sz))
                .ok_or(Mp4Error::Overflow("sample offset"))?;
            sample_cursor += 1;
        }
        if sample_cursor >= sample_count {
            break;
        }
    }
    if offsets.len() != sample_count {
        return Err(Mp4Error::Invalid("chunk table does not cover all samples"));
    }

    // Expand DTS & duration from stts.
    let mut dts_ticks = Vec::with_capacity(sample_count);
    let mut dur_list = Vec::with_capacity(sample_count);
    let mut cur_dts = 0i128;
    for (cnt, delta) in stts {
        for _ in 0..cnt {
            if dts_ticks.len() >= sample_count {
                break;
            }
            dts_ticks.push(cur_dts);
            dur_list.push(delta);
            cur_dts += i128::from(delta);
        }
    }
    if dts_ticks.len() != sample_count {
        return Err(Mp4Error::Invalid("stts does not cover all samples"));
    }

    // Expand composition offsets (PTS = DTS + CTO).
    let mut cto_ticks = Vec::with_capacity(sample_count);
    if ctts.is_empty() {
        cto_ticks.resize(sample_count, 0i64);
    } else {
        for (cnt, cto) in ctts {
            for _ in 0..cnt {
                if cto_ticks.len() >= sample_count {
                    break;
                }
                cto_ticks.push(cto);
            }
        }
        cto_ticks.resize(sample_count, 0i64);
    }

    // B-frame files delay every PTS by the reorder depth and undo it with an edit
    // list. CMAF output carries no edit list, so apply that shift here or video
    // would play late relative to audio. Longer edits trim content; leave those.
    if kind == Mp4TrackKind::Video {
        if let Some(shift) = first_edit_media_time(trak)? {
            if shift <= cto_ticks[0] {
                for cto in &mut cto_ticks {
                    *cto -= shift;
                }
            }
        }
    }

    // Sync keyframe flags (if stss is absent, every sample is a sync point).
    let mut sync_flags = vec![stss.is_none(); sample_count];
    if let Some(sync_list) = stss {
        for idx in sync_list {
            if let Some(flag) = sync_flags.get_mut(idx as usize) {
                *flag = true;
            }
        }
    }

    let mut samples = Vec::with_capacity(sample_count);
    for i in 0..sample_count {
        let dts = scale_to_us(dts_ticks[i], timescale);
        let pts = scale_to_us(dts_ticks[i] + i128::from(cto_ticks[i]), timescale);
        let dur_us = scale_to_us(i128::from(dur_list[i]), timescale).max(0) as u32;
        samples.push(SampleEntry {
            sample_index: i as u32,
            file_offset: offsets[i],
            size: stsz[i],
            dts_us: dts,
            pts_us: pts,
            duration_us: dur_us,
            dts_ticks: dts_ticks[i].clamp(0, u64::MAX as i128) as u64,
            duration_ticks: dur_list[i],
            cto_ticks: cto_ticks[i].clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32,
            is_sync: sync_flags[i],
        });
    }

    Ok(Some(TrackIndex {
        track_id,
        kind,
        codec,
        timescale,
        duration_us,
        width,
        height,
        stsd_body,
        samples,
    }))
}

fn build_gops(video: Option<&TrackIndex>, audio: Option<&TrackIndex>) -> Vec<GopIndexEntry> {
    let mut gops = Vec::new();
    let audio_samples = audio.map(|a| a.samples.as_slice()).unwrap_or(&[]);

    if let Some(v) = video {
        if v.samples.is_empty() {
            return gops;
        }
        let mut sync_positions: Vec<usize> = v
            .samples
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.is_sync.then_some(i))
            .collect();
        if sync_positions.is_empty() || sync_positions[0] != 0 {
            sync_positions.insert(0, 0);
        }

        let mut audio_cursor = 0usize;
        for (g_idx, &v_start) in sync_positions.iter().enumerate() {
            let v_end = sync_positions.get(g_idx + 1).copied().unwrap_or(v.samples.len());
            let mut start_pts = i64::MAX;
            let mut end_pts = i64::MIN;
            let mut min_off = u64::MAX;
            let mut max_end = 0u64;
            for s in &v.samples[v_start..v_end] {
                start_pts = start_pts.min(s.pts_us);
                end_pts = end_pts.max(s.pts_us.saturating_add(i64::from(s.duration_us)));
                min_off = min_off.min(s.file_offset);
                max_end = max_end.max(s.file_offset.saturating_add(u64::from(s.size)));
            }

            let next_gop_start_pts = if g_idx + 1 < sync_positions.len() {
                let next_v_start = sync_positions[g_idx + 1];
                let next_v_end = sync_positions.get(g_idx + 2).copied().unwrap_or(v.samples.len());
                v.samples[next_v_start..next_v_end]
                    .iter()
                    .map(|s| s.pts_us)
                    .min()
                    .unwrap_or(end_pts)
            } else {
                i64::MAX
            };

            let a_start = audio_cursor;
            while audio_cursor < audio_samples.len()
                && audio_samples[audio_cursor].pts_us < next_gop_start_pts
            {
                let s = &audio_samples[audio_cursor];
                min_off = min_off.min(s.file_offset);
                max_end = max_end.max(s.file_offset.saturating_add(u64::from(s.size)));
                audio_cursor += 1;
            }
            if min_off == u64::MAX {
                min_off = 0;
            }
            gops.push(GopIndexEntry {
                gop_id: g_idx as u64,
                start_pts_us: start_pts,
                end_pts_us: end_pts,
                video_start_sample: v_start,
                video_end_sample: v_end,
                audio_start_sample: a_start,
                audio_end_sample: audio_cursor,
                min_byte_offset: min_off,
                max_byte_end: max_end,
            });
        }
        return gops;
    }

    // Audio-only asset: group into ~1s logical GOPs.
    if !audio_samples.is_empty() {
        let mut a_start = 0usize;
        let mut gop_id = 0u64;
        while a_start < audio_samples.len() {
            let start_pts = audio_samples[a_start].pts_us;
            let limit_pts = start_pts.saturating_add(1_000_000);
            let mut a_end = a_start;
            let mut end_pts = start_pts;
            let mut min_off = u64::MAX;
            let mut max_end = 0u64;
            // Always consume at least one sample: timestamps saturated at i64::MAX
            // are never below `limit_pts` and would otherwise loop forever.
            while a_end < audio_samples.len()
                && (a_end == a_start || audio_samples[a_end].pts_us < limit_pts)
            {
                let s = &audio_samples[a_end];
                end_pts = end_pts.max(s.pts_us.saturating_add(i64::from(s.duration_us)));
                min_off = min_off.min(s.file_offset);
                max_end = max_end.max(s.file_offset.saturating_add(u64::from(s.size)));
                a_end += 1;
            }
            gops.push(GopIndexEntry {
                gop_id,
                start_pts_us: start_pts,
                end_pts_us: end_pts,
                video_start_sample: 0,
                video_end_sample: 0,
                audio_start_sample: a_start,
                audio_end_sample: a_end,
                min_byte_offset: if min_off == u64::MAX { 0 } else { min_off },
                max_byte_end: max_end,
            });
            gop_id += 1;
            a_start = a_end;
        }
    }

    gops
}

/// Parse an extracted `moov` box payload (excluding the outer `moov` header).
pub fn parse_moov_body(moov_body: &[u8]) -> Result<Mp4MediaIndex, Mp4Error> {
    let mut duration_us = 0u64;
    let mut video: Option<TrackIndex> = None;
    let mut audio: Option<TrackIndex> = None;

    for (bt, body) in iter_boxes(moov_body)? {
        if &bt == b"mvhd" {
            duration_us = parse_mvhd_duration_us(body)?;
        } else if &bt == b"trak" {
            // Only the first track of each kind is used. Skipping the rest up front
            // stops a small file from forcing one huge table expansion per `trak`.
            let wanted = |kind| match kind {
                Mp4TrackKind::Video => video.is_none(),
                Mp4TrackKind::Audio => audio.is_none(),
            };
            if let Some(track) = parse_trak(body, wanted)? {
                match track.kind {
                    Mp4TrackKind::Video if video.is_none() => {
                        if duration_us == 0 {
                            duration_us = track.duration_us;
                        }
                        video = Some(track);
                    }
                    Mp4TrackKind::Audio if audio.is_none() => {
                        if duration_us == 0 {
                            duration_us = track.duration_us;
                        }
                        audio = Some(track);
                    }
                    _ => {}
                }
            }
        }
    }

    if video.is_none() && audio.is_none() {
        return Err(Mp4Error::NoSupportedTracks);
    }

    let gops = build_gops(video.as_ref(), audio.as_ref());
    Ok(Mp4MediaIndex {
        duration_us,
        video,
        audio,
        gops,
    })
}

/// Parse a complete in-memory MP4 byte slice (locates `moov` at any position).
pub fn parse_mp4_bytes(file_bytes: &[u8]) -> Result<Mp4MediaIndex, Mp4Error> {
    for (bt, body) in iter_boxes(file_bytes)? {
        if &bt == b"moov" {
            if body.len() as u64 > MAX_MOOV_BYTES {
                return Err(Mp4Error::MoovTooLarge(body.len() as u64));
            }
            return parse_moov_body(body);
        }
    }
    Err(Mp4Error::MissingMoov)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bx(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        let mut out = (body.len() as u32 + 8).to_be_bytes().to_vec();
        out.extend_from_slice(kind);
        out.extend_from_slice(body);
        out
    }

    fn words(values: &[u32]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    fn audio_trak(samples: u32, delta: u32) -> Vec<u8> {
        let mut hdlr = vec![0u8; 8];
        hdlr.extend_from_slice(b"soun");
        let stbl = [
            bx(b"stts", &words(&[0, 1, samples, delta])),
            bx(b"stsc", &words(&[0, 1, 1, samples, 1])),
            bx(b"stsz", &words(&[0, 1, samples])),
            bx(b"stco", &words(&[0, 1, 0])),
        ]
        .concat();
        let mdia = [
            bx(b"hdlr", &hdlr),
            bx(b"mdhd", &words(&[0, 0, 0, 1, 1])),
            bx(b"minf", &bx(b"stbl", &stbl)),
        ]
        .concat();
        bx(b"trak", &bx(b"mdia", &mdia))
    }

    #[test]
    fn saturated_audio_timestamps_terminate() {
        // 180 bytes that previously allocated GOP entries until the process aborted.
        let file = bx(b"moov", &audio_trak(2200, u32::MAX));
        assert_eq!(file.len(), 180);
        let index = parse_mp4_bytes(&file).unwrap();
        assert!(index.gops.len() <= 2200);
        assert_eq!(index.gops.last().unwrap().audio_end_sample, 2200);
    }

    #[test]
    fn surplus_tracks_are_not_expanded() {
        let mut body = audio_trak(10, 1);
        // Surplus track whose tables are invalid: must be skipped, not parsed.
        let mut hdlr = vec![0u8; 8];
        hdlr.extend_from_slice(b"soun");
        body.extend(bx(b"trak", &bx(b"mdia", &bx(b"hdlr", &hdlr))));
        let index = parse_mp4_bytes(&bx(b"moov", &body)).unwrap();
        assert_eq!(index.audio.unwrap().samples.len(), 10);
    }
}
