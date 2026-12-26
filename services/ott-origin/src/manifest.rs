//! Manifest generation shared by HLS and MPEG-DASH: per-track segment timelines,
//! RFC 6381 codec strings, and static `SegmentTimeline` MPDs.

use crate::mp4::{Mp4MediaIndex, Mp4TrackKind, TrackIndex};
use std::fmt::Write;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ManifestError {
    #[error("asset has no {0} track")]
    MissingTrack(&'static str),
    #[error("unsupported or malformed codec configuration: {0}")]
    Codec(&'static str),
    #[error("GOP {0} has no samples for this track, so segments cannot be numbered")]
    Gap(u64),
}

/// One media segment as addressed by `seg/{number}.m4s`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSpan {
    pub number: u64,
    pub start_ticks: u64,
    pub duration_ticks: u64,
    pub bytes: u64,
    pub starts_with_sync: bool,
}

/// Timeline of the segments that really exist for a track, taken from the same
/// decode times written to `tfdt`. GOPs past the end of a shorter track are dropped.
pub fn track_timeline(
    index: &Mp4MediaIndex,
    kind: Mp4TrackKind,
) -> Result<(&TrackIndex, Vec<SegmentSpan>), ManifestError> {
    let (track, name) = match kind {
        Mp4TrackKind::Video => (index.video.as_ref(), "video"),
        Mp4TrackKind::Audio => (index.audio.as_ref(), "audio"),
    };
    let track = track.ok_or(ManifestError::MissingTrack(name))?;
    let mut spans = Vec::with_capacity(index.gops.len());
    let mut first_empty = None;
    for gop in &index.gops {
        let range = match kind {
            Mp4TrackKind::Video => gop.video_start_sample..gop.video_end_sample,
            Mp4TrackKind::Audio => gop.audio_start_sample..gop.audio_end_sample,
        };
        let samples = track.samples.get(range).unwrap_or(&[]);
        let Some(first) = samples.first() else {
            first_empty = first_empty.or(Some(gop.gop_id));
            continue;
        };
        if let Some(gap) = first_empty {
            return Err(ManifestError::Gap(gap));
        }
        spans.push(SegmentSpan {
            number: gop.gop_id,
            start_ticks: first.dts_ticks,
            duration_ticks: samples.iter().map(|s| u64::from(s.duration_ticks)).sum(),
            bytes: samples.iter().map(|s| u64::from(s.size)).sum(),
            starts_with_sync: first.is_sync,
        });
    }
    if spans.is_empty() {
        return Err(ManifestError::MissingTrack(name));
    }
    Ok((track, spans))
}

// -----------------------------------------------------------------------------
// Codec strings
// -----------------------------------------------------------------------------

/// First sample entry of an `stsd` body: its fourcc and complete bytes.
fn sample_entry(stsd: &[u8]) -> Result<(&[u8; 4], &[u8]), ManifestError> {
    let rest = stsd.get(8..).ok_or(ManifestError::Codec("stsd"))?;
    let size = be32(rest, 0).ok_or(ManifestError::Codec("stsd"))? as usize;
    let entry = rest
        .get(..size)
        .filter(|e| e.len() >= 8)
        .ok_or(ManifestError::Codec("sample entry size"))?;
    let tag = entry[4..8].try_into().map_err(|_| ManifestError::Codec("stsd"))?;
    Ok((tag, entry))
}

fn be32(b: &[u8], at: usize) -> Option<u32> {
    let s = b.get(at..at.checked_add(4)?)?;
    Some(u32::from_be_bytes(s.try_into().ok()?))
}

fn child<'a>(mut boxes: &'a [u8], kind: &[u8; 4]) -> Option<&'a [u8]> {
    loop {
        let size = be32(boxes, 0)? as usize;
        if size < 8 {
            return None;
        }
        let whole = boxes.get(..size)?;
        if &whole[4..8] == kind {
            return Some(&whole[8..]);
        }
        boxes = &boxes[size..];
    }
}

/// RFC 6381 `codecs` value for the first sample entry of an `stsd` body.
pub fn codec_string(stsd: &[u8]) -> Result<String, ManifestError> {
    let (tag, entry) = sample_entry(stsd)?;
    let video_children = entry.get(86..).unwrap_or(&[]);
    match tag {
        b"avc1" | b"avc3" => {
            let c = child(video_children, b"avcC")
                .filter(|c| c.len() >= 4)
                .ok_or(ManifestError::Codec("avcC"))?;
            let name = if tag == b"avc1" { "avc1" } else { "avc3" };
            Ok(format!("{name}.{:02X}{:02X}{:02X}", c[1], c[2], c[3]))
        }
        b"hvc1" | b"hev1" => {
            let c = child(video_children, b"hvcC")
                .filter(|c| c.len() >= 13)
                .ok_or(ManifestError::Codec("hvcC"))?;
            let name = if tag == b"hvc1" { "hvc1" } else { "hev1" };
            let space = ["", "A", "B", "C"][usize::from(c[1] >> 6)];
            let tier = if c[1] & 0x20 != 0 { 'H' } else { 'L' };
            let compat = u32::from_be_bytes([c[2], c[3], c[4], c[5]]).reverse_bits();
            let mut out = format!("{name}.{space}{}.{compat:X}.{tier}{}", c[1] & 0x1F, c[12]);
            let constraints = &c[6..12];
            let used = constraints.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
            for b in &constraints[..used] {
                let _ = write!(out, ".{b:X}");
            }
            Ok(out)
        }
        b"av01" => {
            let c = child(video_children, b"av1C")
                .filter(|c| c.len() >= 3)
                .ok_or(ManifestError::Codec("av1C"))?;
            let profile = c[1] >> 5;
            let tier = if c[2] & 0x80 != 0 { 'H' } else { 'M' };
            let depth = match (c[2] & 0x40 != 0, profile == 2 && c[2] & 0x20 != 0) {
                (true, true) => 12,
                (true, false) => 10,
                _ => 8,
            };
            Ok(format!("av01.{profile}.{:02}{tier}.{depth:02}", c[1] & 0x1F))
        }
        b"mp4a" => {
            // QuickTime sound description v1/v2 inserts extra fields before children.
            let version = entry.get(16..18).ok_or(ManifestError::Codec("mp4a"))?;
            let children_at = match version {
                [0, 1] => 52,
                [0, 2] => 72,
                _ => 36,
            };
            let esds = entry
                .get(children_at..)
                .and_then(|c| child(c, b"esds"))
                .ok_or(ManifestError::Codec("esds"))?;
            aac_codec_string(esds).ok_or(ManifestError::Codec("esds"))
        }
        b"Opus" => Ok("opus".into()),
        b"fLaC" => Ok("flac".into()),
        b"ac-3" => Ok("ac-3".into()),
        b"ec-3" => Ok("ec-3".into()),
        _ => Err(ManifestError::Codec("unrecognised sample entry")),
    }
}

/// Splits one MPEG-4 descriptor into (tag, body, rest).
fn descriptor(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let tag = *b.first()?;
    let mut len = 0usize;
    for i in 1..=4 {
        let byte = *b.get(i)?;
        len = (len << 7) | usize::from(byte & 0x7F);
        if byte & 0x80 == 0 {
            let body = b.get(i + 1..)?;
            return Some((tag, body.get(..len)?, &body[len..]));
        }
    }
    None
}

fn aac_codec_string(esds: &[u8]) -> Option<String> {
    let (3, es, _) = descriptor(esds.get(4..)?)? else {
        return None;
    };
    let flags = *es.get(2)?;
    let mut at = 3 + if flags & 0x80 != 0 { 2 } else { 0 };
    if flags & 0x40 != 0 {
        at += 1 + usize::from(*es.get(at)?);
    }
    at += if flags & 0x20 != 0 { 2 } else { 0 };
    let (4, cfg, _) = descriptor(es.get(at..)?)? else {
        return None;
    };
    let object_type = *cfg.first()?;
    if object_type != 0x40 {
        return Some(format!("mp4a.{object_type:02x}"));
    }
    let (5, asc, _) = descriptor(cfg.get(13..)?)? else {
        return None;
    };
    let first = *asc.first()?;
    let aot = match first >> 3 {
        31 => 32 + (((first & 7) << 3) | (*asc.get(1)? >> 5)),
        n => n,
    };
    Some(format!("mp4a.40.{aot}"))
}

/// (channels, sample rate) from an audio sample entry.
fn audio_params(stsd: &[u8]) -> Option<(u16, u32)> {
    let (_, entry) = sample_entry(stsd).ok()?;
    let channels = u16::from_be_bytes(entry.get(24..26)?.try_into().ok()?);
    Some((channels, be32(entry, 32)? >> 16))
}

// -----------------------------------------------------------------------------
// MPEG-DASH
// -----------------------------------------------------------------------------

/// Highest per-segment bitrate, as `Representation@bandwidth` requires.
pub fn peak_bandwidth(spans: &[SegmentSpan], timescale: u32) -> u64 {
    spans
        .iter()
        .map(|s| {
            let bits = u128::from(s.bytes) * 8 * u128::from(timescale);
            u64::try_from(bits / u128::from(s.duration_ticks.max(1))).unwrap_or(u64::MAX)
        })
        .max()
        .unwrap_or(0)
        .max(1)
}

/// Static MPD over the existing `init.mp4` and `seg/{gop_id}.m4s` routes.
pub fn render_dash_mpd(index: &Mp4MediaIndex) -> Result<String, ManifestError> {
    let mut sets = String::new();
    let mut total_secs = 0.0f64;
    let mut max_secs = 0.0f64;
    let kinds = [
        (Mp4TrackKind::Video, index.video.is_some(), "video"),
        (Mp4TrackKind::Audio, index.audio.is_some(), "audio"),
    ];
    for (id, (kind, _, name)) in kinds.into_iter().filter(|k| k.1).enumerate() {
        let (track, spans) = track_timeline(index, kind)?;
        let codecs = codec_string(&track.stsd_body)?;
        let ts = f64::from(track.timescale);
        for s in &spans {
            max_secs = max_secs.max(s.duration_ticks as f64 / ts);
            total_secs = total_secs.max(s.start_ticks.saturating_add(s.duration_ticks) as f64 / ts);
        }
        let attrs = match kind {
            Mp4TrackKind::Video => format!(r#" width="{}" height="{}""#, track.width, track.height),
            Mp4TrackKind::Audio => match audio_params(&track.stsd_body) {
                Some((_, rate)) if rate > 0 => format!(r#" audioSamplingRate="{rate}""#),
                _ => String::new(),
            },
        };
        let sap = if spans.iter().all(|s| s.starts_with_sync) { r#" startWithSAP="1""# } else { "" };
        let _ = write!(
            sets,
            r#"    <AdaptationSet id="{id}" contentType="{name}" mimeType="{name}/mp4" segmentAlignment="true"{sap}>
      <Representation id="{name}" bandwidth="{}" codecs="{codecs}"{attrs}>
        <SegmentTemplate timescale="{}" startNumber="{}" initialization="init.mp4?tracks={name}" media="seg/$Number$.m4s?track={name}">
          <SegmentTimeline>
"#,
            peak_bandwidth(&spans, track.timescale),
            track.timescale,
            spans[0].number,
        );
        write_timeline(&mut sets, &spans);
        sets.push_str(
            "          </SegmentTimeline>\n        </SegmentTemplate>\n      </Representation>\n    </AdaptationSet>\n",
        );
    }
    if sets.is_empty() {
        return Err(ManifestError::MissingTrack("video or audio"));
    }
    Ok(format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" profiles="urn:mpeg:dash:profile:isoff-live:2011" mediaPresentationDuration="PT{total_secs:.3}S" maxSegmentDuration="PT{max_secs:.3}S" minBufferTime="PT{:.3}S">
  <Period id="0" start="PT0S">
{sets}  </Period>
</MPD>
"#,
        max_secs.max(1.0),
    ))
}

/// Writes `<S>` runs, collapsing equal contiguous durations with `@r`.
fn write_timeline(out: &mut String, spans: &[SegmentSpan]) {
    let mut i = 0;
    while i < spans.len() {
        let d = spans[i].duration_ticks.max(1);
        let mut run = 1;
        while spans
            .get(i + run)
            .is_some_and(|n| n.duration_ticks == d && n.start_ticks == spans[i + run - 1].start_ticks.saturating_add(d))
        {
            run += 1;
        }
        let repeat = if run > 1 { format!(r#" r="{}""#, run - 1) } else { String::new() };
        let _ = writeln!(out, r#"            <S t="{}" d="{d}"{repeat}/>"#, spans[i].start_ticks);
        i += run;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bx(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        [&(body.len() as u32 + 8).to_be_bytes()[..], kind, body].concat()
    }

    fn stsd(tag: &[u8; 4], fixed: usize, cfg: &[u8]) -> Vec<u8> {
        let entry = bx(tag, &[vec![0u8; fixed], cfg.to_vec()].concat());
        [&[0, 0, 0, 0, 0, 0, 0, 1][..], &entry].concat()
    }

    #[test]
    fn codec_strings_match_published_examples() {
        let avc = stsd(b"avc1", 78, &bx(b"avcC", &[1, 0x64, 0x00, 0x1F, 0xFF]));
        assert_eq!(codec_string(&avc).unwrap(), "avc1.64001F");

        // Main profile, level 3.1, progressive + frame-only: hvc1.1.6.L93.B0
        let hvc = [1, 0x01, 0x60, 0, 0, 0, 0xB0, 0, 0, 0, 0, 0, 93];
        assert_eq!(
            codec_string(&stsd(b"hvc1", 78, &bx(b"hvcC", &hvc))).unwrap(),
            "hvc1.1.6.L93.B0"
        );

        let av1 = stsd(b"av01", 78, &bx(b"av1C", &[0x81, 0x04, 0x4C, 0]));
        assert_eq!(codec_string(&av1).unwrap(), "av01.0.04M.10");

        // ES descriptor using the padded 4-byte lengths ffmpeg writes.
        let mut esds = vec![0u8; 4];
        esds.extend([3, 0x80, 0x80, 0x80, 28, 0, 1, 0]);
        esds.extend([4, 0x80, 0x80, 0x80, 20, 0x40]);
        esds.extend([0u8; 12]);
        esds.extend([5, 0x80, 0x80, 0x80, 2, 0x12, 0x10]);
        assert_eq!(
            codec_string(&stsd(b"mp4a", 28, &bx(b"esds", &esds))).unwrap(),
            "mp4a.40.2"
        );
    }

    #[test]
    fn malformed_codec_configuration_is_an_error_not_a_panic() {
        let good = stsd(b"avc1", 78, &bx(b"avcC", &[1, 0x64, 0x00, 0x1F]));
        for cut in 0..good.len() {
            assert!(codec_string(&good[..cut]).is_err());
        }
        assert!(codec_string(&stsd(b"evil", 78, b"\"><x/>")).is_err());
        assert!(aac_codec_string(&[0, 0, 0, 0, 3, 0x80, 0x80, 0x80, 0x80, 1]).is_none());
    }

    #[test]
    fn timeline_runs_are_collapsed_only_when_contiguous() {
        let span = |number, start_ticks, duration_ticks| SegmentSpan {
            number,
            start_ticks,
            duration_ticks,
            bytes: 1,
            starts_with_sync: true,
        };
        let mut out = String::new();
        write_timeline(&mut out, &[span(0, 0, 10), span(1, 10, 10), span(2, 25, 10), span(3, 35, 4)]);
        let lines: Vec<_> = out.lines().map(str::trim).collect();
        assert_eq!(
            lines,
            [r#"<S t="0" d="10" r="1"/>"#, r#"<S t="25" d="10"/>"#, r#"<S t="35" d="4"/>"#]
        );
    }
}
