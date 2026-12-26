#![no_main]
//! Feeds arbitrary bytes to the MP4 parser and checks the index it returns.

use libfuzzer_sys::fuzz_target;

// Included directly so the harness does not need to build the C++ engine.
#[allow(dead_code)]
#[path = "../../src/mp4.rs"]
mod mp4;
#[allow(dead_code)]
#[path = "../../src/manifest.rs"]
mod manifest;

fn check(index: &mp4::Mp4MediaIndex) {
    let video = index.video.as_ref().map_or(0, |t| t.samples.len());
    let audio = index.audio.as_ref().map_or(0, |t| t.samples.len());
    let (mut v, mut a) = (0, 0);
    for gop in &index.gops {
        // GOPs partition the samples: no gap, no overlap, never empty.
        assert_eq!((gop.video_start_sample, gop.audio_start_sample), (v, a));
        assert!(gop.video_end_sample > v || gop.audio_end_sample > a);
        assert!(gop.video_end_sample <= video && gop.audio_end_sample <= audio);
        assert!(gop.min_byte_offset <= gop.max_byte_end);
        (v, a) = (gop.video_end_sample, gop.audio_end_sample);
    }
    // The JIT minter adds these without checking.
    for track in [&index.video, &index.audio].into_iter().flatten() {
        for s in &track.samples {
            assert!(s.file_offset.checked_add(u64::from(s.size)).is_some());
        }
    }
    if let Ok(mpd) = manifest::render_dash_mpd(index) {
        // Codec strings come from the file: they must never break out of the XML.
        assert_eq!(mpd.matches('<').count(), mpd.matches('>').count());
        assert_eq!(mpd.matches('"').count() % 2, 0);
    }
    let _ = index.find_gop_by_pts(i64::MIN);
    let _ = index.find_gop_by_pts(i64::MAX);
}

fuzz_target!(|data: &[u8]| {
    if let Ok(index) = mp4::parse_mp4_bytes(data) {
        check(&index);
    }
    let _ = manifest::codec_string(data);
    // Also enter below the outer header so mutations reach the sample tables.
    if let Ok(index) = mp4::parse_moov_body(data) {
        check(&index);
    }
});
