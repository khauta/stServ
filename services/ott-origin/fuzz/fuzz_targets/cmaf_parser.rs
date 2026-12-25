#![no_main]
//! Coverage-guided fuzz target for the CMAF box/segment serializer and parser.
//! Exercises:
//!   1. Arbitrary bytes fed directly into `parse_init_segment` / `parse_media_segment`.
//!   2. Structured round-trip `build_media_segment` -> `parse_media_segment` checking
//!      exact sample bytes, sync flags, durations, signed CTO, sequence, and tfdt v1.
//!   3. Structured round-trip `build_init_segment` -> `parse_init_segment`.

use libfuzzer_sys::fuzz_target;

// Included directly so the harness does not need to build the C++ engine.
#[allow(dead_code)]
#[path = "../../src/cmaf.rs"]
mod cmaf;

fn take_u32(cursor: &mut &[u8]) -> Option<u32> {
    if cursor.len() < 4 {
        return None;
    }
    let v = u32::from_be_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]);
    *cursor = &cursor[4..];
    Some(v)
}

fn take_u64(cursor: &mut &[u8]) -> Option<u64> {
    if cursor.len() < 8 {
        return None;
    }
    let v = u64::from_be_bytes(cursor[..8].try_into().unwrap());
    *cursor = &cursor[8..];
    Some(v)
}

fn check_parsed_media(buf: &[u8], seg: &cmaf::ParsedMediaSegment) {
    assert_ne!(seg.track_id, 0);
    for s in &seg.samples {
        let end = s.data_offset.checked_add(s.size as usize).expect("offset overflow");
        assert!(end <= buf.len(), "sample escaped segment bounds");
        assert_eq!(seg.sample_bytes(buf, s).expect("valid slice").len(), s.size as usize);
    }
}

fn check_parsed_init(init: &cmaf::ParsedInitSegment) {
    assert!(!init.tracks.is_empty());
    for t in &init.tracks {
        assert_ne!(t.track_id, 0);
        assert_ne!(t.timescale, 0);
        assert!(t.stsd_body.len() >= 8 && t.stsd_body.len() <= cmaf::MAX_STSD_BYTES);
    }
}

fuzz_target!(|data: &[u8]| {
    // 1. Raw arbitrary-byte parser fuzzing.
    if let Ok(parsed) = cmaf::parse_media_segment(data) {
        check_parsed_media(data, &parsed);
    }
    if let Ok(init) = cmaf::parse_init_segment(data) {
        check_parsed_init(&init);
    }

    // 2. Serializer -> parser round-trip fuzzing for media segments.
    let mut cur = data;
    if let (Some(seq), Some(raw_tid), Some(bmdt), Some(count_byte)) = (
        take_u32(&mut cur),
        take_u32(&mut cur),
        take_u64(&mut cur),
        cur.first().copied(),
    ) {
        cur = &cur[1..];
        let track_id = (raw_tid % 64).saturating_add(1);
        let n_samples = (count_byte as usize) % 32;
        let mut samples = Vec::with_capacity(n_samples);
        for _ in 0..n_samples {
            let Some(dur) = take_u32(&mut cur) else { break };
            let Some(cto_raw) = take_u32(&mut cur) else { break };
            let Some(flags_len) = cur.first().copied() else { break };
            cur = &cur[1..];
            let is_sync = (flags_len & 0x80) != 0;
            let len = ((flags_len & 0x7F) as usize).min(cur.len());
            let (payload, rest) = cur.split_at(len);
            cur = rest;
            samples.push(cmaf::CmafSample {
                data: payload,
                duration_ticks: dur,
                composition_time_offset: cto_raw as i32,
                is_sync,
            });
        }
        if !samples.is_empty() {
            let seg_bytes = cmaf::build_media_segment(seq, track_id, bmdt, &samples)
                .expect("valid media segment must serialize");
            let parsed = cmaf::parse_media_segment(&seg_bytes)
                .expect("serialized media segment must parse back");
            check_parsed_media(&seg_bytes, &parsed);
            assert_eq!(parsed.sequence_number, seq);
            assert_eq!(parsed.track_id, track_id);
            assert_eq!(parsed.base_media_decode_time, bmdt);
            assert_eq!(parsed.samples.len(), samples.len());
            for (orig, got) in samples.iter().zip(parsed.samples.iter()) {
                assert_eq!(got.duration_ticks, orig.duration_ticks);
                assert_eq!(got.composition_time_offset, orig.composition_time_offset);
                assert_eq!(got.is_sync, orig.is_sync);
                assert_eq!(parsed.sample_bytes(&seg_bytes, got).unwrap(), orig.data);
            }
        }
    }

    // 3. Serializer -> parser round-trip fuzzing for init segments.
    if data.len() >= 24 {
        let tid = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) % 64 + 1;
        let ts = u32::from_be_bytes([data[4], data[5], data[6], data[7]]).max(1);
        let w = u32::from(u16::from_be_bytes([data[8], data[9]]));
        let h = u32::from(u16::from_be_bytes([data[10], data[11]]));
        let kind = if data[12] & 1 == 0 {
            cmaf::CmafTrackKind::Video
        } else {
            cmaf::CmafTrackKind::Audio
        };
        let mut stsd = Vec::with_capacity(16 + (data.len() - 13).min(128));
        stsd.extend_from_slice(&0u32.to_be_bytes());
        stsd.extend_from_slice(&1u32.to_be_bytes());
        let body_slice = &data[13..data.len().min(141)];
        let entry_len = (8 + body_slice.len().max(8)) as u32;
        stsd.extend_from_slice(&entry_len.to_be_bytes());
        stsd.extend_from_slice(if kind == cmaf::CmafTrackKind::Video { b"avc1" } else { b"mp4a" });
        stsd.extend_from_slice(body_slice);
        if stsd.len() < 24 {
            stsd.resize(24, 0);
        }
        let track = cmaf::CmafTrackInit {
            track_id: tid,
            kind,
            timescale: ts,
            width: w,
            height: h,
            stsd_body: stsd.clone(),
        };
        if let Ok(init_bytes) = cmaf::build_init_segment(&[track]) {
            let parsed = cmaf::parse_init_segment(&init_bytes)
                .expect("serialized init segment must parse back");
            check_parsed_init(&parsed);
            assert_eq!(parsed.tracks.len(), 1);
            assert_eq!(parsed.tracks[0].track_id, tid);
            assert_eq!(parsed.tracks[0].timescale, ts);
            assert_eq!(parsed.tracks[0].stsd_body, stsd);
        }
    }
});
