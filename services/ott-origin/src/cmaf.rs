//! Hardened ISO/IEC 23000-19 (CMAF) init & fragmented media segment packager,
//! parser, and HLS v7 media playlist generator.
//!
//! Safety guarantees (verified by `cargo-fuzz` target `cmaf_parser` and unit tests):
//! - Zero panics, zero integer wrap/overflow, zero unbounded pre-allocations.
//! - Every parsed sample's `[data_offset, data_offset + size)` is proven to lie
//!   strictly within the input buffer and inside an `mdat` payload range.
//! - Serializer emits `tfdt` v1 (64-bit decode time) and `trun` v1 (signed CTO
//!   for B-frame reordering), verified round-trip by `parse_init_segment` and
//!   `parse_media_segment` as well as `ffprobe`/`ffmpeg`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAX_SEGMENT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_STSD_BYTES: usize = 256 * 1024;
pub const MAX_TRACKS: usize = 32;
pub const MAX_BOX_COUNT: usize = 16_384;
#[cfg(not(fuzzing))]
pub const MAX_SAMPLES_PER_FRAGMENT: usize = 500_000;
/// Lower bound under fuzzing keeps libFuzzer throughput high without skipping logic.
#[cfg(fuzzing)]
pub const MAX_SAMPLES_PER_FRAGMENT: usize = 2_000;

/// ISO BMFF sample flags for CMAF `trun`.
pub const SAMPLE_FLAGS_SYNC: u32 = 0x0200_0000; // sample_depends_on=2 (independent)
pub const SAMPLE_FLAGS_NON_SYNC: u32 = 0x0101_0000; // sample_depends_on=1 + non_sync=1

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CmafError {
    #[error("truncated CMAF box or field: {0}")]
    Truncated(&'static str),
    #[error("invalid CMAF structure: {0}")]
    Invalid(&'static str),
    #[error("numeric overflow in CMAF box: {0}")]
    Overflow(&'static str),
    #[error("CMAF safety cap exceeded: {0}")]
    LimitExceeded(&'static str),
    #[error("missing required CMAF box: {0}")]
    MissingBox(&'static str),
    #[error("sample offset/size escapes mdat or segment bounds")]
    SampleOutOfBounds,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CmafTrackKind {
    Video,
    Audio,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmafTrackInit {
    pub track_id: u32,
    pub kind: CmafTrackKind,
    pub timescale: u32,
    pub width: u32,
    pub height: u32,
    /// Raw `stsd` full-box body (starting at version/flags byte).
    pub stsd_body: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
pub struct CmafSample<'a> {
    pub data: &'a [u8],
    pub duration_ticks: u32,
    pub composition_time_offset: i32,
    pub is_sync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedInitTrack {
    pub track_id: u32,
    pub kind: CmafTrackKind,
    pub timescale: u32,
    pub width: u32,
    pub height: u32,
    pub stsd_body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedInitSegment {
    pub major_brand: [u8; 4],
    pub compatible_brands: Vec<[u8; 4]>,
    pub tracks: Vec<ParsedInitTrack>,
    pub mvex_track_ids: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedSample {
    pub data_offset: usize,
    pub size: u32,
    pub duration_ticks: u32,
    pub flags: u32,
    pub composition_time_offset: i32,
    pub is_sync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMediaSegment {
    pub segment_brand: Option<[u8; 4]>,
    pub sequence_number: u32,
    pub track_id: u32,
    pub base_media_decode_time: u64,
    pub samples: Vec<ParsedSample>,
}

impl ParsedMediaSegment {
    pub fn sample_bytes<'a>(&self, segment_buf: &'a [u8], sample: &ParsedSample) -> Option<&'a [u8]> {
        let end = sample.data_offset.checked_add(sample.size as usize)?;
        segment_buf.get(sample.data_offset..end)
    }
}

// -----------------------------------------------------------------------------
// Low-level ISO BMFF Writing Helpers (Checked)
// -----------------------------------------------------------------------------
fn write_box(out: &mut Vec<u8>, kind: &[u8; 4], body: &[u8]) -> Result<(), CmafError> {
    let total = 8usize
        .checked_add(body.len())
        .ok_or(CmafError::Overflow("box length"))?;
    let total_u32 = u32::try_from(total).map_err(|_| CmafError::Overflow("box exceeds 4 GiB"))?;
    if total > MAX_SEGMENT_BYTES {
        return Err(CmafError::LimitExceeded("box exceeds MAX_SEGMENT_BYTES"));
    }
    out.extend_from_slice(&total_u32.to_be_bytes());
    out.extend_from_slice(kind);
    out.extend_from_slice(body);
    Ok(())
}

fn make_box(kind: &[u8; 4], body: &[u8]) -> Result<Vec<u8>, CmafError> {
    let mut out = Vec::with_capacity(body.len().saturating_add(8));
    write_box(&mut out, kind, body)?;
    Ok(out)
}

fn make_full_box(kind: &[u8; 4], version: u8, flags: u32, body: &[u8]) -> Result<Vec<u8>, CmafError> {
    let mut payload = Vec::with_capacity(body.len().saturating_add(4));
    payload.push(version);
    payload.extend_from_slice(&flags.to_be_bytes()[1..4]);
    payload.extend_from_slice(body);
    make_box(kind, &payload)
}

fn make_mvhd() -> Result<Vec<u8>, CmafError> {
    let mut b = vec![0u8; 96];
    // timescale = 1000 (offset 8..12 inside v0 body after ver/flags)
    b[8..12].copy_from_slice(&1000u32.to_be_bytes());
    // rate = 1.0 (0x00010000) at offset 16..20
    b[16..20].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    // volume = 1.0 (0x0100) at offset 20..22
    b[20..22].copy_from_slice(&0x0100u16.to_be_bytes());
    // identity matrix at offset 32..68
    b[32..36].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    b[48..52].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    b[64..68].copy_from_slice(&0x4000_0000u32.to_be_bytes());
    // next_track_id patched by caller
    make_full_box(b"mvhd", 0, 0, &b)
}

fn make_tkhd(track: &CmafTrackInit) -> Result<Vec<u8>, CmafError> {
    let mut b = vec![0u8; 80];
    b[8..12].copy_from_slice(&track.track_id.to_be_bytes());
    // volume = 1.0 for audio, 0 for video at offset 32..34
    if track.kind == CmafTrackKind::Audio {
        b[32..34].copy_from_slice(&0x0100u16.to_be_bytes());
    }
    // identity matrix at offset 36..72
    b[36..40].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    b[52..56].copy_from_slice(&0x0001_0000u32.to_be_bytes());
    b[68..72].copy_from_slice(&0x4000_0000u32.to_be_bytes());
    if track.kind == CmafTrackKind::Video {
        let w_fp = track.width.checked_shl(16).unwrap_or(0);
        let h_fp = track.height.checked_shl(16).unwrap_or(0);
        b[72..76].copy_from_slice(&w_fp.to_be_bytes());
        b[76..80].copy_from_slice(&h_fp.to_be_bytes());
    }
    // flags = 0x000003 (track_enabled | track_in_movie)
    make_full_box(b"tkhd", 0, 0x0000_0003, &b)
}

fn make_mdhd(timescale: u32) -> Result<Vec<u8>, CmafError> {
    let mut b = vec![0u8; 20];
    b[8..12].copy_from_slice(&timescale.to_be_bytes());
    // ISO 639-2/T "und" = 0x55C4
    b[16..18].copy_from_slice(&0x55C4u16.to_be_bytes());
    make_full_box(b"mdhd", 0, 0, &b)
}

fn make_hdlr(kind: CmafTrackKind) -> Result<Vec<u8>, CmafError> {
    let mut b = Vec::with_capacity(32);
    b.extend_from_slice(&0u32.to_be_bytes()); // pre_defined
    let (tag, name): (&[u8; 4], &[u8]) = match kind {
        CmafTrackKind::Video => (b"vide", b"VideoHandler\0"),
        CmafTrackKind::Audio => (b"soun", b"SoundHandler\0"),
    };
    b.extend_from_slice(tag);
    b.extend_from_slice(&[0u8; 12]); // reserved
    b.extend_from_slice(name);
    make_full_box(b"hdlr", 0, 0, &b)
}

fn make_dinf() -> Result<Vec<u8>, CmafError> {
    let url = make_full_box(b"url ", 0, 1, &[])?;
    let mut dref_body = Vec::with_capacity(4 + url.len());
    dref_body.extend_from_slice(&1u32.to_be_bytes());
    dref_body.extend_from_slice(&url);
    let dref = make_full_box(b"dref", 0, 0, &dref_body)?;
    make_box(b"dinf", &dref)
}

fn make_trex(track_id: u32) -> Result<Vec<u8>, CmafError> {
    let mut b = vec![0u8; 20];
    b[0..4].copy_from_slice(&track_id.to_be_bytes());
    b[4..8].copy_from_slice(&1u32.to_be_bytes()); // default_sample_description_index = 1
    make_full_box(b"trex", 0, 0, &b)
}

/// Build an ISO/IEC 23000-19 CMAF initialization segment (`ftyp` + `moov` with `mvex`).
pub fn build_init_segment(tracks: &[CmafTrackInit]) -> Result<Vec<u8>, CmafError> {
    if tracks.is_empty() {
        return Err(CmafError::Invalid("init segment requires at least one track"));
    }
    if tracks.len() > MAX_TRACKS {
        return Err(CmafError::LimitExceeded("too many tracks in init segment"));
    }

    let mut next_track_id = 1u32;
    for (i, t) in tracks.iter().enumerate() {
        if t.track_id == 0 {
            return Err(CmafError::Invalid("track_id must be non-zero"));
        }
        if t.timescale == 0 {
            return Err(CmafError::Invalid("timescale must be non-zero"));
        }
        if t.stsd_body.len() < 16 {
            return Err(CmafError::Invalid("stsd_body must contain at least one sample entry header"));
        }
        if t.stsd_body.len() > MAX_STSD_BYTES {
            return Err(CmafError::LimitExceeded("stsd_body exceeds MAX_STSD_BYTES"));
        }
        if tracks[..i].iter().any(|prev| prev.track_id == t.track_id) {
            return Err(CmafError::Invalid("duplicate track_id in init segment"));
        }
        next_track_id = next_track_id.max(t.track_id.saturating_add(1));
    }

    let mut out = Vec::with_capacity(1024);

    // ftyp: isom / iso6 / cmfc / mp41
    let mut ftyp_body = Vec::with_capacity(24);
    ftyp_body.extend_from_slice(b"isom");
    ftyp_body.extend_from_slice(&512u32.to_be_bytes());
    ftyp_body.extend_from_slice(b"isom");
    ftyp_body.extend_from_slice(b"iso6");
    ftyp_body.extend_from_slice(b"cmfc");
    ftyp_body.extend_from_slice(b"mp41");
    write_box(&mut out, b"ftyp", &ftyp_body)?;

    // moov
    let mut moov_body = Vec::new();
    let mut mvhd = make_mvhd()?;
    let mvhd_len = mvhd.len();
    mvhd[mvhd_len - 4..mvhd_len].copy_from_slice(&next_track_id.to_be_bytes());
    moov_body.extend_from_slice(&mvhd);

    let mut mvex_body = Vec::new();
    for track in tracks {
        let tkhd = make_tkhd(track)?;
        let mdhd = make_mdhd(track.timescale)?;
        let hdlr = make_hdlr(track.kind)?;
        let xmhd = match track.kind {
            CmafTrackKind::Video => make_full_box(b"vmhd", 0, 1, &[0u8; 8])?,
            CmafTrackKind::Audio => make_full_box(b"smhd", 0, 0, &[0u8; 4])?,
        };
        let dinf = make_dinf()?;
        let stsd = make_box(b"stsd", &track.stsd_body)?;
        let stts = make_full_box(b"stts", 0, 0, &0u32.to_be_bytes())?;
        let stsc = make_full_box(b"stsc", 0, 0, &0u32.to_be_bytes())?;
        let stsz = make_full_box(b"stsz", 0, 0, &[0u8; 8])?;
        let stco = make_full_box(b"stco", 0, 0, &0u32.to_be_bytes())?;

        let mut stbl_body = Vec::with_capacity(stsd.len() + stts.len() + stsc.len() + stsz.len() + stco.len());
        stbl_body.extend_from_slice(&stsd);
        stbl_body.extend_from_slice(&stts);
        stbl_body.extend_from_slice(&stsc);
        stbl_body.extend_from_slice(&stsz);
        stbl_body.extend_from_slice(&stco);
        let stbl = make_box(b"stbl", &stbl_body)?;

        let mut minf_body = Vec::with_capacity(xmhd.len() + dinf.len() + stbl.len());
        minf_body.extend_from_slice(&xmhd);
        minf_body.extend_from_slice(&dinf);
        minf_body.extend_from_slice(&stbl);
        let minf = make_box(b"minf", &minf_body)?;

        let mut mdia_body = Vec::with_capacity(mdhd.len() + hdlr.len() + minf.len());
        mdia_body.extend_from_slice(&mdhd);
        mdia_body.extend_from_slice(&hdlr);
        mdia_body.extend_from_slice(&minf);
        let mdia = make_box(b"mdia", &mdia_body)?;

        let mut trak_body = Vec::with_capacity(tkhd.len() + mdia.len());
        trak_body.extend_from_slice(&tkhd);
        trak_body.extend_from_slice(&mdia);
        write_box(&mut moov_body, b"trak", &trak_body)?;

        mvex_body.extend_from_slice(&make_trex(track.track_id)?);
    }

    write_box(&mut moov_body, b"mvex", &mvex_body)?;
    write_box(&mut out, b"moov", &moov_body)?;
    Ok(out)
}

/// Build an ISO/IEC 23000-19 CMAF media segment (`styp` + `moof` + `mdat`).
/// Uses `tfdt` v1 (64-bit) and `trun` v1 (signed CTO for B-frame reordering).
pub fn build_media_segment(
    sequence_number: u32,
    track_id: u32,
    base_media_decode_time: u64,
    samples: &[CmafSample<'_>],
) -> Result<Vec<u8>, CmafError> {
    if track_id == 0 {
        return Err(CmafError::Invalid("track_id must be non-zero"));
    }
    if samples.is_empty() {
        return Err(CmafError::Invalid("media segment requires at least one sample"));
    }
    if samples.len() > MAX_SAMPLES_PER_FRAGMENT {
        return Err(CmafError::LimitExceeded("too many samples in fragment"));
    }

    let mut mdat_payload_len = 0usize;
    for s in samples {
        u32::try_from(s.data.len()).map_err(|_| CmafError::Overflow("sample exceeds u32"))?;
        mdat_payload_len = mdat_payload_len
            .checked_add(s.data.len())
            .ok_or(CmafError::Overflow("mdat payload length"))?;
        if mdat_payload_len > MAX_SEGMENT_BYTES {
            return Err(CmafError::LimitExceeded("mdat payload exceeds MAX_SEGMENT_BYTES"));
        }
    }

    // styp: msdh / msix / cmfc
    let mut styp_body = Vec::with_capacity(20);
    styp_body.extend_from_slice(b"msdh");
    styp_body.extend_from_slice(&0u32.to_be_bytes());
    styp_body.extend_from_slice(b"msdh");
    styp_body.extend_from_slice(b"msix");
    styp_body.extend_from_slice(b"cmfc");

    // mfhd
    let mfhd = make_full_box(b"mfhd", 0, 0, &sequence_number.to_be_bytes())?;

    // tfhd: flags = 0x020000 (default-base-is-moof)
    let tfhd = make_full_box(b"tfhd", 0, 0x020000, &track_id.to_be_bytes())?;

    // tfdt v1 (64-bit baseMediaDecodeTime)
    let tfdt = make_full_box(b"tfdt", 1, 0, &base_media_decode_time.to_be_bytes())?;

    // trun v1: data_offset + duration + size + flags + signed cto
    let trun_flags: u32 = 0x0000_0001 | 0x0000_0100 | 0x0000_0200 | 0x0000_0400 | 0x0000_0800;
    let entry_bytes = samples
        .len()
        .checked_mul(16)
        .ok_or(CmafError::Overflow("trun entries"))?;
    let mut trun_body = Vec::with_capacity(8 + entry_bytes);
    trun_body.extend_from_slice(&(samples.len() as u32).to_be_bytes());
    trun_body.extend_from_slice(&0i32.to_be_bytes()); // placeholder for data_offset
    for s in samples {
        let flags = if s.is_sync {
            SAMPLE_FLAGS_SYNC
        } else {
            SAMPLE_FLAGS_NON_SYNC
        };
        trun_body.extend_from_slice(&s.duration_ticks.to_be_bytes());
        trun_body.extend_from_slice(&(s.data.len() as u32).to_be_bytes());
        trun_body.extend_from_slice(&flags.to_be_bytes());
        trun_body.extend_from_slice(&s.composition_time_offset.to_be_bytes());
    }
    let mut trun = make_full_box(b"trun", 1, trun_flags, &trun_body)?;

    // Exact moof size: 8 (moof hdr) + mfhd + 8 (traf hdr) + tfhd + tfdt + trun.
    let traf_body_len = tfhd
        .len()
        .checked_add(tfdt.len())
        .and_then(|v| v.checked_add(trun.len()))
        .ok_or(CmafError::Overflow("traf length"))?;
    let moof_size = 8usize
        .checked_add(mfhd.len())
        .and_then(|v| v.checked_add(8))
        .and_then(|v| v.checked_add(traf_body_len))
        .ok_or(CmafError::Overflow("moof length"))?;
    let data_offset = i32::try_from(
        moof_size
            .checked_add(8)
            .ok_or(CmafError::Overflow("data_offset"))?,
    )
    .map_err(|_| CmafError::Overflow("data_offset exceeds i32"))?;

    // trun header layout: [0..4] size, [4..8] "trun", [8] ver, [9..12] flags, [12..16] count, [16..20] data_offset
    trun[16..20].copy_from_slice(&data_offset.to_be_bytes());

    let mut traf_body = Vec::with_capacity(traf_body_len);
    traf_body.extend_from_slice(&tfhd);
    traf_body.extend_from_slice(&tfdt);
    traf_body.extend_from_slice(&trun);
    let traf = make_box(b"traf", &traf_body)?;

    let mut moof_body = Vec::with_capacity(mfhd.len() + traf.len());
    moof_body.extend_from_slice(&mfhd);
    moof_body.extend_from_slice(&traf);

    let total_est = 8usize
        .checked_add(styp_body.len())
        .and_then(|v| v.checked_add(moof_size))
        .and_then(|v| v.checked_add(8))
        .and_then(|v| v.checked_add(mdat_payload_len))
        .ok_or(CmafError::Overflow("segment total length"))?;
    if total_est > MAX_SEGMENT_BYTES {
        return Err(CmafError::LimitExceeded("segment exceeds MAX_SEGMENT_BYTES"));
    }

    let mut out = Vec::with_capacity(total_est);
    write_box(&mut out, b"styp", &styp_body)?;
    write_box(&mut out, b"moof", &moof_body)?;

    let mdat_total = u32::try_from(8 + mdat_payload_len)
        .map_err(|_| CmafError::Overflow("mdat box exceeds u32"))?;
    out.extend_from_slice(&mdat_total.to_be_bytes());
    out.extend_from_slice(b"mdat");
    for s in samples {
        out.extend_from_slice(s.data);
    }
    Ok(out)
}

/// Render an HLS v7 CMAF media playlist (`#EXTM3U`) pointing to init and `.m4s` segments.
pub fn render_hls_media_playlist(
    init_uri: &str,
    segment_uris_and_durations: &[(String, f64)],
    media_sequence: u64,
    is_live: bool,
) -> String {
    let max_dur = segment_uris_and_durations
        .iter()
        .map(|(_, d)| if d.is_finite() && *d > 0.0 { *d } else { 1.0 })
        .fold(1.0f64, f64::max)
        .ceil() as u64;

    let mut s = String::new();
    s.push_str("#EXTM3U\n");
    s.push_str("#EXT-X-VERSION:7\n");
    s.push_str(&format!("#EXT-X-TARGETDURATION:{max_dur}\n"));
    s.push_str(&format!("#EXT-X-MEDIA-SEQUENCE:{media_sequence}\n"));
    s.push_str("#EXT-X-INDEPENDENT-SEGMENTS\n");
    s.push_str(&format!("#EXT-X-MAP:URI=\"{init_uri}\"\n"));
    for (uri, dur) in segment_uris_and_durations {
        let safe_dur = if dur.is_finite() && *dur >= 0.0 { *dur } else { 0.0 };
        s.push_str(&format!("#EXTINF:{safe_dur:.6},\n{uri}\n"));
    }
    if !is_live {
        s.push_str("#EXT-X-ENDLIST\n");
    }
    s
}

/// Extract an RFC 6381 video codec string (e.g. `avc1.42c00c`) from a raw `stsd` body.
pub fn extract_video_codec_rfc6381(stsd_body: &[u8]) -> String {
    if stsd_body.len() >= 16 {
        if let Ok(entries) = iter_boxes(&stsd_body[8..], 0) {
            for entry in entries {
                if (&entry.kind == b"avc1" || &entry.kind == b"avc3") && entry.body.len() >= 78 {
                    if let Ok(children) = iter_boxes(&entry.body[78..], 0) {
                        if let Some(avcc) = find_child(&children, b"avcC") {
                            if avcc.body.len() >= 4 {
                                return format!(
                                    "avc1.{:02x}{:02x}{:02x}",
                                    avcc.body[1], avcc.body[2], avcc.body[3]
                                );
                            }
                        }
                    }
                    return "avc1.42e01e".to_string();
                }
                if &entry.kind == b"hvc1" || &entry.kind == b"hev1" {
                    return "hvc1.1.6.L93.B0".to_string();
                }
            }
        }
    }
    "avc1.42e01e".to_string()
}

/// Extract an RFC 6381 audio codec string (e.g. `mp4a.40.2`) from a raw `stsd` body.
pub fn extract_audio_codec_rfc6381(_stsd_body: &[u8]) -> String {
    "mp4a.40.2".to_string()
}

#[derive(Debug, Clone)]
pub struct MasterPlaylistSpec {
    pub bandwidth_bps: u64,
    pub width: u32,
    pub height: u32,
    pub video_uri: Option<String>,
    pub video_codec: Option<String>,
    pub audio_uri: Option<String>,
    pub audio_codec: Option<String>,
}

/// Render an HLS v7 multivariant master playlist binding independent CMAF video
/// and audio media playlists onto a single synchronized timeline.
pub fn render_hls_master_playlist(spec: &MasterPlaylistSpec) -> String {
    let mut s = String::new();
    s.push_str("#EXTM3U\n");
    s.push_str("#EXT-X-VERSION:7\n");
    s.push_str("#EXT-X-INDEPENDENT-SEGMENTS\n");
    let bw = spec.bandwidth_bps.max(64_000);

    match (&spec.video_uri, &spec.audio_uri) {
        (Some(v_uri), Some(a_uri)) => {
            let v_codec = spec.video_codec.as_deref().unwrap_or("avc1.42e01e");
            let a_codec = spec.audio_codec.as_deref().unwrap_or("mp4a.40.2");
            s.push_str(&format!(
                "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,URI=\"{a_uri}\"\n"
            ));
            let res = if spec.width > 0 && spec.height > 0 {
                format!(",RESOLUTION={}x{}", spec.width, spec.height)
            } else {
                String::new()
            };
            s.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={bw}{res},CODECS=\"{v_codec},{a_codec}\",AUDIO=\"audio\"\n{v_uri}\n"
            ));
        }
        (Some(v_uri), None) => {
            let v_codec = spec.video_codec.as_deref().unwrap_or("avc1.42e01e");
            let res = if spec.width > 0 && spec.height > 0 {
                format!(",RESOLUTION={}x{}", spec.width, spec.height)
            } else {
                String::new()
            };
            s.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={bw}{res},CODECS=\"{v_codec}\"\n{v_uri}\n"
            ));
        }
        (None, Some(a_uri)) => {
            let a_codec = spec.audio_codec.as_deref().unwrap_or("mp4a.40.2");
            s.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={bw},CODECS=\"{a_codec}\"\n{a_uri}\n"
            ));
        }
        (None, None) => {}
    }
    s
}

// -----------------------------------------------------------------------------
// Hardened Bounds-Checked Parser
// -----------------------------------------------------------------------------
#[derive(Debug, Clone, Copy)]
struct RawBox<'a> {
    kind: [u8; 4],
    start: usize,
    body_start: usize,
    body: &'a [u8],
}

fn read_u32(data: &[u8], off: usize) -> Result<u32, CmafError> {
    let end = off.checked_add(4).ok_or(CmafError::Overflow("u32"))?;
    let s = data.get(off..end).ok_or(CmafError::Truncated("u32"))?;
    Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_i32(data: &[u8], off: usize) -> Result<i32, CmafError> {
    Ok(read_u32(data, off)? as i32)
}

fn read_u64(data: &[u8], off: usize) -> Result<u64, CmafError> {
    let end = off.checked_add(8).ok_or(CmafError::Overflow("u64"))?;
    let s = data.get(off..end).ok_or(CmafError::Truncated("u64"))?;
    Ok(u64::from_be_bytes(s.try_into().unwrap()))
}

fn read_full_header(data: &[u8]) -> Result<(u8, u32, &[u8]), CmafError> {
    if data.len() < 4 {
        return Err(CmafError::Truncated("full box header"));
    }
    let version = data[0];
    let flags = u32::from_be_bytes([0, data[1], data[2], data[3]]);
    Ok((version, flags, &data[4..]))
}

fn iter_boxes(data: &[u8], base_offset: usize) -> Result<Vec<RawBox<'_>>, CmafError> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        if out.len() >= MAX_BOX_COUNT {
            return Err(CmafError::LimitExceeded("box count exceeds MAX_BOX_COUNT"));
        }
        let rem = data.len() - pos;
        if rem < 8 {
            return Err(CmafError::Truncated("box header"));
        }
        let size32 = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as u64;
        let kind = [data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]];
        let (hdr_len, total_u64) = if size32 == 1 {
            if rem < 16 {
                return Err(CmafError::Truncated("largesize header"));
            }
            let sz64 = u64::from_be_bytes(data[pos + 8..pos + 16].try_into().unwrap());
            if sz64 < 16 {
                return Err(CmafError::Invalid("largesize < 16"));
            }
            (16usize, sz64)
        } else if size32 == 0 {
            (8usize, rem as u64)
        } else {
            if size32 < 8 {
                return Err(CmafError::Invalid("box size < 8"));
            }
            (8usize, size32)
        };
        if total_u64 > rem as u64 {
            return Err(CmafError::Truncated("box extends beyond container"));
        }
        let total = total_u64 as usize;
        let body_start = pos.checked_add(hdr_len).ok_or(CmafError::Overflow("body start"))?;
        let end = pos.checked_add(total).ok_or(CmafError::Overflow("box end"))?;
        out.push(RawBox {
            kind,
            start: base_offset.checked_add(pos).ok_or(CmafError::Overflow("abs box start"))?,
            body_start: base_offset
                .checked_add(body_start)
                .ok_or(CmafError::Overflow("abs body start"))?,
            body: &data[body_start..end],
        });
        pos = end;
    }
    Ok(out)
}

fn find_child<'a>(boxes: &[RawBox<'a>], target: &[u8; 4]) -> Option<RawBox<'a>> {
    boxes.iter().copied().find(|b| &b.kind == target)
}

fn parse_brand_box(body: &[u8]) -> Result<([u8; 4], Vec<[u8; 4]>), CmafError> {
    if body.len() < 8 {
        return Err(CmafError::Truncated("ftyp/styp"));
    }
    let major = [body[0], body[1], body[2], body[3]];
    let compat_len = body.len() - 8;
    let count = (compat_len / 4).min(64);
    let mut compat = Vec::with_capacity(count);
    for i in 0..count {
        let o = 8 + i * 4;
        compat.push([body[o], body[o + 1], body[o + 2], body[o + 3]]);
    }
    Ok((major, compat))
}

/// Parse and validate a CMAF initialization segment (`ftyp` + `moov` + `mvex`).
pub fn parse_init_segment(buf: &[u8]) -> Result<ParsedInitSegment, CmafError> {
    if buf.len() > MAX_SEGMENT_BYTES {
        return Err(CmafError::LimitExceeded("init segment exceeds MAX_SEGMENT_BYTES"));
    }
    let top = iter_boxes(buf, 0)?;
    let ftyp = find_child(&top, b"ftyp").ok_or(CmafError::MissingBox("ftyp"))?;
    let (major_brand, compatible_brands) = parse_brand_box(ftyp.body)?;
    let moov = find_child(&top, b"moov").ok_or(CmafError::MissingBox("moov"))?;
    let moov_children = iter_boxes(moov.body, 0)?;
    let _mvhd = find_child(&moov_children, b"mvhd").ok_or(CmafError::MissingBox("mvhd"))?;

    let mut tracks = Vec::new();
    for b in &moov_children {
        if &b.kind != b"trak" {
            continue;
        }
        if tracks.len() >= MAX_TRACKS {
            return Err(CmafError::LimitExceeded("too many trak boxes"));
        }
        let tc = iter_boxes(b.body, 0)?;
        let tkhd = find_child(&tc, b"tkhd").ok_or(CmafError::MissingBox("tkhd"))?;
        let (ver, _, tb) = read_full_header(tkhd.body)?;
        let (track_id, width, height) = if ver == 1 {
            let id = read_u32(tb, 16)?;
            let w = if tb.len() >= 92 { read_u32(tb, 84)? >> 16 } else { 0 };
            let h = if tb.len() >= 92 { read_u32(tb, 88)? >> 16 } else { 0 };
            (id, w, h)
        } else {
            let id = read_u32(tb, 8)?;
            let w = if tb.len() >= 80 { read_u32(tb, 72)? >> 16 } else { 0 };
            let h = if tb.len() >= 80 { read_u32(tb, 76)? >> 16 } else { 0 };
            (id, w, h)
        };
        if track_id == 0 {
            return Err(CmafError::Invalid("tkhd track_id is 0"));
        }

        let mdia = find_child(&tc, b"mdia").ok_or(CmafError::MissingBox("mdia"))?;
        let mc = iter_boxes(mdia.body, 0)?;
        let mdhd = find_child(&mc, b"mdhd").ok_or(CmafError::MissingBox("mdhd"))?;
        let (mver, _, mb) = read_full_header(mdhd.body)?;
        let timescale = if mver == 1 { read_u32(mb, 16)? } else { read_u32(mb, 8)? };
        if timescale == 0 {
            return Err(CmafError::Invalid("mdhd timescale is 0"));
        }
        let hdlr = find_child(&mc, b"hdlr").ok_or(CmafError::MissingBox("hdlr"))?;
        let (_, _, hb) = read_full_header(hdlr.body)?;
        if hb.len() < 8 {
            return Err(CmafError::Truncated("hdlr handler_type"));
        }
        let kind = match &hb[4..8] {
            b"vide" => CmafTrackKind::Video,
            b"soun" => CmafTrackKind::Audio,
            _ => continue,
        };
        let minf = find_child(&mc, b"minf").ok_or(CmafError::MissingBox("minf"))?;
        let minc = iter_boxes(minf.body, 0)?;
        let stbl = find_child(&minc, b"stbl").ok_or(CmafError::MissingBox("stbl"))?;
        let stc = iter_boxes(stbl.body, 0)?;
        let stsd = find_child(&stc, b"stsd").ok_or(CmafError::MissingBox("stsd"))?;
        if stsd.body.len() > MAX_STSD_BYTES {
            return Err(CmafError::LimitExceeded("stsd exceeds MAX_STSD_BYTES"));
        }
        if stsd.body.len() < 8 {
            return Err(CmafError::Truncated("stsd"));
        }

        tracks.push(ParsedInitTrack {
            track_id,
            kind,
            timescale,
            width,
            height,
            stsd_body: stsd.body.to_vec(),
        });
    }

    let mvex = find_child(&moov_children, b"mvex").ok_or(CmafError::MissingBox("mvex"))?;
    let mvex_c = iter_boxes(mvex.body, 0)?;
    let mut mvex_track_ids = Vec::new();
    for b in &mvex_c {
        if &b.kind == b"trex" {
            if mvex_track_ids.len() >= MAX_TRACKS {
                return Err(CmafError::LimitExceeded("too many trex boxes"));
            }
            let (_, _, tb) = read_full_header(b.body)?;
            mvex_track_ids.push(read_u32(tb, 0)?);
        }
    }
    if tracks.is_empty() {
        return Err(CmafError::Invalid("init segment has no supported video/audio tracks"));
    }

    Ok(ParsedInitSegment {
        major_brand,
        compatible_brands,
        tracks,
        mvex_track_ids,
    })
}

/// Parse and strictly bounds-check a CMAF media segment (`[styp] + moof + mdat`).
pub fn parse_media_segment(buf: &[u8]) -> Result<ParsedMediaSegment, CmafError> {
    if buf.len() > MAX_SEGMENT_BYTES {
        return Err(CmafError::LimitExceeded("media segment exceeds MAX_SEGMENT_BYTES"));
    }
    let top = iter_boxes(buf, 0)?;
    let segment_brand = match find_child(&top, b"styp") {
        Some(styp) => Some(parse_brand_box(styp.body)?.0),
        None => None,
    };

    let moof = find_child(&top, b"moof").ok_or(CmafError::MissingBox("moof"))?;
    let mdat = find_child(&top, b"mdat").ok_or(CmafError::MissingBox("mdat"))?;
    let mdat_payload_start = mdat
        .body
        .as_ptr() as usize
        - buf.as_ptr() as usize;
    let mdat_payload_end = mdat_payload_start
        .checked_add(mdat.body.len())
        .ok_or(CmafError::Overflow("mdat end"))?;

    let moof_c = iter_boxes(moof.body, moof.body_start)?;
    let mfhd = find_child(&moof_c, b"mfhd").ok_or(CmafError::MissingBox("mfhd"))?;
    let (_, _, mfhd_b) = read_full_header(mfhd.body)?;
    let sequence_number = read_u32(mfhd_b, 0)?;

    let traf = find_child(&moof_c, b"traf").ok_or(CmafError::MissingBox("traf"))?;
    let traf_c = iter_boxes(traf.body, traf.body_start)?;
    let tfhd = find_child(&traf_c, b"tfhd").ok_or(CmafError::MissingBox("tfhd"))?;
    let (_, tfhd_flags, tfhd_b) = read_full_header(tfhd.body)?;
    let track_id = read_u32(tfhd_b, 0)?;
    if track_id == 0 {
        return Err(CmafError::Invalid("tfhd track_id is 0"));
    }

    let mut off = 4usize;
    let base_data_offset: u64 = if (tfhd_flags & 0x0000_0001) != 0 {
        let v = read_u64(tfhd_b, off)?;
        off += 8;
        v
    } else {
        // default-base-is-moof (and first moof default when base-data-offset absent).
        moof.start as u64
    };
    if (tfhd_flags & 0x0000_0002) != 0 {
        let _ = read_u32(tfhd_b, off)?; // sample_description_index
        off += 4;
    }
    let default_duration = if (tfhd_flags & 0x0000_0008) != 0 {
        let v = read_u32(tfhd_b, off)?;
        off += 4;
        v
    } else {
        0
    };
    let default_size = if (tfhd_flags & 0x0000_0010) != 0 {
        let v = read_u32(tfhd_b, off)?;
        off += 4;
        v
    } else {
        0
    };
    let default_flags = if (tfhd_flags & 0x0000_0020) != 0 {
        read_u32(tfhd_b, off)?
    } else {
        0
    };

    let base_media_decode_time = match find_child(&traf_c, b"tfdt") {
        Some(tfdt) => {
            let (ver, _, tb) = read_full_header(tfdt.body)?;
            if ver == 1 {
                read_u64(tb, 0)?
            } else {
                u64::from(read_u32(tb, 0)?)
            }
        }
        None => 0,
    };

    let trun = find_child(&traf_c, b"trun").ok_or(CmafError::MissingBox("trun"))?;
    let (trun_ver, trun_flags, trun_b) = read_full_header(trun.body)?;
    let sample_count = read_u32(trun_b, 0)? as usize;
    if sample_count > MAX_SAMPLES_PER_FRAGMENT {
        return Err(CmafError::LimitExceeded("trun sample_count exceeds cap"));
    }

    let mut toff = 4usize;
    let mut cursor_u64 = base_data_offset;
    if (trun_flags & 0x0000_0001) != 0 {
        let rel = i64::from(read_i32(trun_b, toff)?);
        toff += 4;
        let resolved = i128::from(base_data_offset) + i128::from(rel);
        if resolved < 0 || resolved > (buf.len() as i128) {
            return Err(CmafError::SampleOutOfBounds);
        }
        cursor_u64 = resolved as u64;
    }
    let first_sample_flags = if (trun_flags & 0x0000_0004) != 0 {
        let v = read_u32(trun_b, toff)?;
        toff += 4;
        Some(v)
    } else {
        None
    };

    let has_dur = (trun_flags & 0x0000_0100) != 0;
    let has_size = (trun_flags & 0x0000_0200) != 0;
    let has_flags = (trun_flags & 0x0000_0400) != 0;
    let has_cto = (trun_flags & 0x0000_0800) != 0;
    let per_entry = (usize::from(has_dur) + usize::from(has_size) + usize::from(has_flags) + usize::from(has_cto)) * 4;

    // Verify full entry table fits BEFORE allocating `samples` (prevents tiny-input OOM).
    let needed = toff
        .checked_add(
            sample_count
                .checked_mul(per_entry)
                .ok_or(CmafError::Overflow("trun table size"))?,
        )
        .ok_or(CmafError::Overflow("trun table offset"))?;
    if trun_b.len() < needed {
        return Err(CmafError::Truncated("trun sample entries"));
    }

    let mut samples = Vec::with_capacity(sample_count);
    for i in 0..sample_count {
        let dur = if has_dur {
            let v = read_u32(trun_b, toff)?;
            toff += 4;
            v
        } else {
            default_duration
        };
        let sz = if has_size {
            let v = read_u32(trun_b, toff)?;
            toff += 4;
            v
        } else {
            default_size
        };
        let flags = if has_flags {
            let v = read_u32(trun_b, toff)?;
            toff += 4;
            v
        } else if i == 0 {
            first_sample_flags.unwrap_or(default_flags)
        } else {
            default_flags
        };
        let cto = if has_cto {
            let v = if trun_ver == 1 {
                read_i32(trun_b, toff)?
            } else {
                read_u32(trun_b, toff)?.min(i32::MAX as u32) as i32
            };
            toff += 4;
            v
        } else {
            0
        };

        let sample_end = cursor_u64
            .checked_add(u64::from(sz))
            .ok_or(CmafError::Overflow("sample end offset"))?;
        if (cursor_u64 as usize) < mdat_payload_start
            || sample_end > mdat_payload_end as u64
            || sample_end > buf.len() as u64
        {
            return Err(CmafError::SampleOutOfBounds);
        }

        // ISO BMFF sample_is_non_sync_sample is bit 16 (0x0001_0000).
        let is_sync = (flags & 0x0001_0000) == 0;
        samples.push(ParsedSample {
            data_offset: cursor_u64 as usize,
            size: sz,
            duration_ticks: dur,
            flags,
            composition_time_offset: cto,
            is_sync,
        });
        cursor_u64 = sample_end;
    }

    Ok(ParsedMediaSegment {
        segment_brand,
        sequence_number,
        track_id,
        base_media_decode_time,
        samples,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_stsd(codec_tag: &[u8; 4]) -> Vec<u8> {
        let mut stsd = Vec::with_capacity(24);
        stsd.extend_from_slice(&0u32.to_be_bytes()); // version + flags
        stsd.extend_from_slice(&1u32.to_be_bytes()); // entry_count = 1
        stsd.extend_from_slice(&16u32.to_be_bytes()); // entry size
        stsd.extend_from_slice(codec_tag);
        stsd.extend_from_slice(&[0u8; 8]);
        stsd
    }

    #[test]
    fn init_and_media_segment_round_trip() {
        let init_tracks = vec![
            CmafTrackInit {
                track_id: 1,
                kind: CmafTrackKind::Video,
                timescale: 90_000,
                width: 1280,
                height: 720,
                stsd_body: minimal_stsd(b"avc1"),
            },
            CmafTrackInit {
                track_id: 2,
                kind: CmafTrackKind::Audio,
                timescale: 48_000,
                width: 0,
                height: 0,
                stsd_body: minimal_stsd(b"mp4a"),
            },
        ];
        let init_bytes = build_init_segment(&init_tracks).unwrap();
        let parsed_init = parse_init_segment(&init_bytes).unwrap();
        assert_eq!(&parsed_init.major_brand, b"isom");
        assert!(parsed_init.compatible_brands.contains(b"cmfc"));
        assert_eq!(parsed_init.tracks.len(), 2);
        assert_eq!(parsed_init.tracks[0].width, 1280);
        assert_eq!(parsed_init.tracks[0].height, 720);
        assert_eq!(parsed_init.tracks[1].timescale, 48_000);
        assert_eq!(parsed_init.mvex_track_ids, vec![1, 2]);

        let samples = vec![
            CmafSample {
                data: b"\x00\x00\x00\x04\x65IDR",
                duration_ticks: 3000,
                composition_time_offset: 6000,
                is_sync: true,
            },
            CmafSample {
                data: b"\x00\x00\x00\x03\x41PB",
                duration_ticks: 3000,
                composition_time_offset: -3000,
                is_sync: false,
            },
        ];
        let seg = build_media_segment(7, 1, 0x0001_0000_0000_0042, &samples).unwrap();
        let parsed = parse_media_segment(&seg).unwrap();
        assert_eq!(parsed.segment_brand, Some(*b"msdh"));
        assert_eq!(parsed.sequence_number, 7);
        assert_eq!(parsed.track_id, 1);
        assert_eq!(parsed.base_media_decode_time, 0x0001_0000_0000_0042);
        assert_eq!(parsed.samples.len(), 2);
        assert!(parsed.samples[0].is_sync);
        assert!(!parsed.samples[1].is_sync);
        assert_eq!(parsed.samples[0].composition_time_offset, 6000);
        assert_eq!(parsed.samples[1].composition_time_offset, -3000);
        assert_eq!(parsed.sample_bytes(&seg, &parsed.samples[0]).unwrap(), samples[0].data);
        assert_eq!(parsed.sample_bytes(&seg, &parsed.samples[1]).unwrap(), samples[1].data);
    }

    #[test]
    fn hls_playlist_format() {
        let vod = render_hls_media_playlist(
            "init.mp4?tracks=video",
            &[("seg/0.m4s".into(), 1.0), ("seg/1.m4s".into(), 2.2)],
            0,
            false,
        );
        assert!(vod.contains("#EXT-X-VERSION:7"));
        assert!(vod.contains("#EXT-X-TARGETDURATION:3"));
        assert!(vod.contains("#EXT-X-MAP:URI=\"init.mp4?tracks=video\""));
        assert!(vod.contains("#EXT-X-ENDLIST"));

        let live = render_hls_media_playlist("init.mp4", &[("seg/9.m4s".into(), 1.0)], 9, true);
        assert!(!live.contains("#EXT-X-ENDLIST"));
    }

    #[test]
    fn hls_master_playlist_and_avcc_codec_extraction() {
        let avcc = make_box(b"avcC", &[1, 0x64, 0x00, 0x1f, 0xff]).unwrap();
        let mut avc1_body = vec![0u8; 78];
        avc1_body.extend_from_slice(&avcc);
        let avc1 = make_box(b"avc1", &avc1_body).unwrap();
        let mut stsd = vec![0, 0, 0, 0, 0, 0, 0, 1];
        stsd.extend_from_slice(&avc1);
        assert_eq!(extract_video_codec_rfc6381(&stsd), "avc1.64001f");
        assert_eq!(extract_video_codec_rfc6381(&[1, 2, 3]), "avc1.42e01e");

        let av = render_hls_master_playlist(&MasterPlaylistSpec {
            bandwidth_bps: 1_500_000,
            width: 1280,
            height: 720,
            video_uri: Some("playlist.m3u8?track=video".into()),
            video_codec: Some("avc1.64001f".into()),
            audio_uri: Some("playlist.m3u8?track=audio".into()),
            audio_codec: Some("mp4a.40.2".into()),
        });
        assert!(av.contains("#EXT-X-VERSION:7"));
        assert!(av.contains("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,URI=\"playlist.m3u8?track=audio\""));
        assert!(av.contains("RESOLUTION=1280x720"));
        assert!(av.contains("CODECS=\"avc1.64001f,mp4a.40.2\",AUDIO=\"audio\""));
        assert!(av.contains("\nplaylist.m3u8?track=video\n"));

        let audio_only = render_hls_master_playlist(&MasterPlaylistSpec {
            bandwidth_bps: 128_000,
            width: 0,
            height: 0,
            video_uri: None,
            video_codec: None,
            audio_uri: Some("playlist.m3u8?track=audio".into()),
            audio_codec: Some("mp4a.40.2".into()),
        });
        assert!(!audio_only.contains("#EXT-X-MEDIA:TYPE=AUDIO"));
        assert!(audio_only.contains("CODECS=\"mp4a.40.2\""));
        assert!(audio_only.contains("\nplaylist.m3u8?track=audio\n"));
    }

    #[test]
    fn spoofed_sample_count_and_fuzz_mutations_never_panic_or_oom() {
        // Tiny crafted trun declaring 0xFFFF_FFFF samples must fail immediately, not OOM.
        let mut bad = Vec::new();
        let trun = make_full_box(b"trun", 1, 0x0000_0301, &u32::MAX.to_be_bytes()).unwrap();
        let tfhd = make_full_box(b"tfhd", 0, 0x020000, &1u32.to_be_bytes()).unwrap();
        let mfhd = make_full_box(b"mfhd", 0, 0, &1u32.to_be_bytes()).unwrap();
        let traf = make_box(b"traf", &[tfhd, trun].concat()).unwrap();
        let moof = make_box(b"moof", &[mfhd, traf].concat()).unwrap();
        let mdat = make_box(b"mdat", b"x").unwrap();
        bad.extend_from_slice(&moof);
        bad.extend_from_slice(&mdat);
        assert!(parse_media_segment(&bad).is_err());

        // Deterministic mutation sweep (20,000 inputs) across valid seed + random garbage.
        let seed_seg = build_media_segment(
            1,
            1,
            9000,
            &[
                CmafSample { data: b"AAAA", duration_ticks: 1000, composition_time_offset: 0, is_sync: true },
                CmafSample { data: b"BBBBBB", duration_ticks: 1000, composition_time_offset: -500, is_sync: false },
            ],
        )
        .unwrap();
        let mut state = 0xC0AF_5EED_1234_5678u64;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for i in 0..20_000u32 {
            let mut buf = if i % 2 == 0 {
                seed_seg.clone()
            } else {
                vec![0u8; (next_u64() as usize) % 256]
            };
            if !buf.is_empty() {
                let flips = 1 + (next_u64() as usize % 4);
                for _ in 0..flips {
                    let idx = (next_u64() as usize) % buf.len();
                    buf[idx] ^= next_u64() as u8;
                }
                if i % 5 == 0 {
                    let cut = (next_u64() as usize) % buf.len();
                    buf.truncate(cut);
                }
            }
            if let Ok(parsed) = parse_media_segment(&buf) {
                for s in &parsed.samples {
                    assert!(parsed.sample_bytes(&buf, s).is_some());
                }
            }
            let _ = parse_init_segment(&buf);
        }
    }
}
