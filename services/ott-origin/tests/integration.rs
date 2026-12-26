use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use ott_origin::api::build_router;
use ott_origin::channel_hub::OriginState;
use ott_origin::jit_minter::JitChunkMinter;
use ott_origin::mp4;
use ott_origin::playout::{EpgEntry, LinearPlayoutScheduler, PlayoutMode};
use ott_origin::upload::UploadStatus;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use streamcore::moq::{self, MoqMsgType, MoqObjectHeader};
use streamcore::{ChunkFlags, Engine, EngineConfig, FrameType, TrackMask};
use tokio::net::TcpStream;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "streamcore_ott_test_{}_{}_{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn generate_real_mp4(out_path: &Path, faststart: bool, seconds: u32, freq_hz: u32) {
    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-y",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        &format!("testsrc=duration={seconds}:size=320x240:rate=15"),
        "-f",
        "lavfi",
        "-i",
        &format!("sine=frequency={freq_hz}:duration={seconds}:sample_rate=48000"),
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-bf",
        "2",
        "-g",
        "15",
        "-keyint_min",
        "15",
        "-sc_threshold",
        "0",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-b:a",
        "64k",
        "-ac",
        "2",
    ]);
    if faststart {
        cmd.args(["-movflags", "+faststart"]);
    }
    cmd.arg(out_path);
    let out = cmd.output().expect("failed to execute ffmpeg");
    assert!(
        out.status.success(),
        "ffmpeg failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn ffprobe_video_frame_count(path: &Path) -> usize {
    let out = Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-count_packets",
            "-show_entries",
            "stream=nb_read_packets",
            "-of",
            "csv=p=0",
        ])
        .arg(path)
        .output()
        .expect("ffprobe failed");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<usize>()
        .unwrap()
}

#[derive(Clone)]
struct RangeOriginState {
    data: Arc<Vec<u8>>,
    full_200_count: Arc<AtomicU64>,
    partial_206_count: Arc<AtomicU64>,
}

async fn serve_range_asset(
    State(st): State<RangeOriginState>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let total = st.data.len() as u64;
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, total.to_string())
            .body(Body::empty())
            .unwrap();
    }
    if let Some(range_val) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some(spec) = range_val.strip_prefix("bytes=") {
            let mut parts = spec.split('-');
            let start = parts.next().unwrap().parse::<u64>().unwrap();
            let end = parts
                .next()
                .and_then(|s| if s.is_empty() { None } else { s.parse::<u64>().ok() })
                .unwrap_or(total - 1)
                .min(total - 1);
            let slice = st.data[start as usize..=end as usize].to_vec();
            st.partial_206_count.fetch_add(1, Ordering::Relaxed);
            return Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{total}"))
                .header(header::CONTENT_LENGTH, slice.len().to_string())
                .body(Body::from(slice))
                .unwrap();
        }
    }
    st.full_200_count.fetch_add(1, Ordering::Relaxed);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_LENGTH, total.to_string())
        .body(Body::from((*st.data).clone()))
        .unwrap()
}

async fn http_call(
    addr: std::net::SocketAddr,
    method: Method,
    path_and_query: &str,
    content_type: Option<&str>,
    body: Bytes,
) -> (StatusCode, Bytes) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method(method)
        .uri(path_and_query)
        .header(header::HOST, addr.to_string())
        .header(header::CONNECTION, "close");
    if let Some(ct) = content_type {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    let req = builder.body(Full::new(body)).unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

#[test]
fn mp4_parses_real_ffmpeg_faststart_and_trailing_moov() {
    let tmp = TempDir::new("mp4");
    let fast = tmp.path().join("fast.mp4");
    let tail = tmp.path().join("tail.mp4");
    generate_real_mp4(&fast, true, 4, 440);
    generate_real_mp4(&tail, false, 4, 440);

    let expected_vframes = ffprobe_video_frame_count(&fast);
    assert!(expected_vframes >= 58);

    for path in [&fast, &tail] {
        let bytes = std::fs::read(path).unwrap();
        let idx = mp4::parse_mp4_bytes(&bytes).expect("parse real MP4");
        let v = idx.video.as_ref().expect("video track");
        let a = idx.audio.as_ref().expect("audio track");
        assert_eq!(v.codec, "avc1");
        assert_eq!(a.codec, "mp4a");
        assert_eq!(v.samples.len(), expected_vframes);
        assert!(a.samples.len() > 100);
        assert_eq!(idx.gops.len(), 4, "expected 4 1-second GOPs");
        assert!(idx.duration_us >= 3_800_000 && idx.duration_us <= 4_300_000);
    }

    // Corrupt/truncated fuzz guard must return Err, never panic.
    assert!(mp4::parse_mp4_bytes(&[]).is_err());
    assert!(mp4::parse_mp4_bytes(b"\x00\x00\x00\x04ftyp").is_err());
    assert!(mp4::parse_mp4_bytes(b"\xFF\xFF\xFF\xFFmoovxxxx").is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jit_chunk_minter_uses_real_http_206_ranges_and_caches_moov() {
    let tmp = TempDir::new("jit");
    let mp4_path = tmp.path().join("movie_tail_moov.mp4");
    // Trailing moov (non-faststart) forces remote box walking to EOF!
    generate_real_mp4(&mp4_path, false, 6, 440);
    let file_bytes = Arc::new(std::fs::read(&mp4_path).unwrap());
    let local_idx = mp4::parse_mp4_bytes(&file_bytes).unwrap();
    assert_eq!(local_idx.gops.len(), 6);

    let full_200 = Arc::new(AtomicU64::new(0));
    let partial_206 = Arc::new(AtomicU64::new(0));
    let app = Router::new()
        .route(
            "/movie.mp4",
            get(serve_range_asset).head(serve_range_asset),
        )
        .with_state(RangeOriginState {
            data: Arc::clone(&file_bytes),
            full_200_count: Arc::clone(&full_200),
            partial_206_count: Arc::clone(&partial_206),
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 4 * 1024 * 1024;
    let engine = Engine::new(&cfg).unwrap();
    let minter = JitChunkMinter::new();
    let url = format!("http://{addr}/movie.mp4");

    // Mint ONLY GOP #2 (A/V) directly into StreamCore GOP Arena.
    let res2 = minter
        .mint_gop_into_engine(&url, Some(2), None, TrackMask::ALL, 0, &engine)
        .await
        .unwrap();
    assert!(!res2.moov_cache_hit);
    assert!(res2.minted_video_chunks > 0 && res2.minted_audio_chunks > 0);
    assert_eq!(full_200.load(Ordering::Relaxed), 0, "must NEVER download full 200 OK");
    assert!(partial_206.load(Ordering::Relaxed) >= 2);
    assert!(
        res2.bytes_fetched_delta < res2.asset_total_bytes,
        "JIT range mint must fetch less than full movie ({} vs {})",
        res2.bytes_fetched_delta,
        res2.asset_total_bytes
    );

    // First video chunk in minted GOP #0 (arena index) MUST be an IDR keyframe!
    let vchunks = engine.get_gop_chunks(0, TrackMask::VIDEO).unwrap();
    assert_eq!(vchunks.len(), res2.minted_video_chunks);
    assert!(vchunks[0].is_keyframe());
    // Byte-exact comparison against original MP4 file offset for GOP #2 IDR!
    let orig_idr = &local_idx.video.as_ref().unwrap().samples[local_idx.gops[2].video_start_sample];
    assert_eq!(
        &*vchunks[0],
        &file_bytes[orig_idr.file_offset as usize..(orig_idr.file_offset + orig_idr.size as u64) as usize]
    );

    // Second mint of GOP #1 (Audio-only) must hit cached moov index!
    let res1 = minter
        .mint_gop_into_engine(&url, Some(1), None, TrackMask::AUDIO, 0, &engine)
        .await
        .unwrap();
    assert!(res1.moov_cache_hit);
    assert_eq!(res1.minted_video_chunks, 0);
    assert!(res1.minted_audio_chunks > 0);
    assert!(res1.range_requests_delta <= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn linear_epg_playout_live_ingest_upload_and_streaming() {
    let tmp = TempDir::new("ott");
    let asset_a = tmp.path().join("show_a.mp4");
    let asset_b = tmp.path().join("show_b.mp4");
    generate_real_mp4(&asset_a, true, 3, 440);
    generate_real_mp4(&asset_b, true, 3, 880);

    let state = OriginState::new(tmp.path().join("storage"), 8 * 1024 * 1024, 32).unwrap();
    let app = build_router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Health check.
    let (status, _) = http_call(addr, Method::GET, "/healthz", None, Bytes::new()).await;
    assert_eq!(status, StatusCode::OK);

    // 2. Async upload + GOP indexing pipeline (raw MP4 + ffmpeg loudnorm).
    let a_bytes = std::fs::read(&asset_a).unwrap();
    let expected_sha = {
        let mut h = Sha256::new();
        h.update(&a_bytes);
        hex::encode(h.finalize())
    };
    let (status, body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=show_a.mp4&normalize=false",
        Some("video/mp4"),
        Bytes::from(a_bytes),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let rec: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let upload_id = rec["asset_id"].as_str().unwrap().to_string();

    let mut ready_url = String::new();
    for _ in 0..50 {
        let (st, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{upload_id}"),
            None,
            Bytes::new(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let cur: serde_json::Value = serde_json::from_slice(&b).unwrap();
        if cur["status"] == "Ready" {
            assert_eq!(cur["sha256"].as_str().unwrap(), expected_sha);
            assert!(Path::new(cur["index_path"].as_str().unwrap()).exists());
            assert_eq!(cur["index_summary"]["gop_count"].as_u64().unwrap(), 3);
            ready_url = cur["file_url"].as_str().unwrap().to_string();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(!ready_url.is_empty(), "upload did not reach Ready state");

    // Verify ffmpeg loudnorm normalization path works end-to-end on real upload.
    let b_bytes = std::fs::read(&asset_b).unwrap();
    let (st_norm, norm_body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=show_b.mp4&normalize=true",
        Some("video/mp4"),
        Bytes::from(b_bytes),
    )
    .await;
    assert_eq!(st_norm, StatusCode::ACCEPTED);
    let norm_id = serde_json::from_slice::<serde_json::Value>(&norm_body).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();
    let mut norm_url = String::new();
    for _ in 0..100 {
        let (_, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{norm_id}"),
            None,
            Bytes::new(),
        )
        .await;
        let cur: serde_json::Value = serde_json::from_slice(&b).unwrap();
        if cur["status"] == "Ready" {
            assert!(cur["normalized_loudness"].as_bool().unwrap());
            norm_url = cur["file_url"].as_str().unwrap().to_string();
            break;
        }
        if let Some(err) = cur["status"].get("Failed") {
            panic!("normalized upload failed: {err}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(!norm_url.is_empty(), "normalized upload did not complete");

    // 3. Linear EPG playout stitching Show A -> Live Override -> Show B (continuous PTS!).
    let ch = state.get_or_create_channel("ch-1").await.unwrap();
    {
        let mut playout = ch.playout.lock().await;
        playout.set_schedule(vec![
            EpgEntry {
                program_id: "prog-a".to_string(),
                title: "Show A".to_string(),
                asset_url: ready_url,
                start_gop: 0,
                end_gop: Some(2),
            },
            EpgEntry {
                program_id: "prog-b".to_string(),
                title: "Show B".to_string(),
                asset_url: norm_url,
                start_gop: 0,
                end_gop: Some(2),
            },
        ]);
        let (p0, m0) = playout
            .step_next_gop(&state.minter, &ch.engine, TrackMask::ALL)
            .await
            .unwrap()
            .unwrap();
        let (p1, m1) = playout
            .step_next_gop(&state.minter, &ch.engine, TrackMask::ALL)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(p0, "prog-a");
        assert_eq!(p1, "prog-a");
        assert!(m1.start_pts_us >= m0.start_pts_us);

        // Live cut-over!
        playout.switch_to_live();
        assert_eq!(playout.status().mode, PlayoutMode::LiveOverride);
        assert!(playout
            .step_next_gop(&state.minter, &ch.engine, TrackMask::ALL)
            .await
            .unwrap()
            .is_none());
    }

    // Push framed MOQ1 live ingest frames via HTTP POST (including reconnect test).
    let mut live_wire = Vec::new();
    let live_idr = moq::encode_frame(
        &MoqObjectHeader {
            msg_type: MoqMsgType::Object,
            track_mask: TrackMask::VIDEO.bits() as u8,
            frame_type: FrameType::VideoI as u8,
            flags: ChunkFlags::VIDEO.bits() | ChunkFlags::KEYFRAME.bits(),
            gop_id: 99,
            chunk_index: 500,
            pts_us: 10_000_000,
            duration_us: 500_000,
            payload_len: 128,
        },
        &[0xCCu8; 128],
    )
    .unwrap();
    let live_aud = moq::encode_frame(
        &MoqObjectHeader {
            msg_type: MoqMsgType::Object,
            track_mask: TrackMask::AUDIO.bits() as u8,
            frame_type: FrameType::Audio as u8,
            flags: ChunkFlags::AUDIO.bits(),
            gop_id: 99,
            chunk_index: 501,
            pts_us: 10_010_000,
            duration_us: 500_000,
            payload_len: 64,
        },
        &[0xDDu8; 64],
    )
    .unwrap();
    live_wire.extend_from_slice(&live_idr);
    live_wire.extend_from_slice(&live_aud);

    let (st_ing, ing_body) = http_call(
        addr,
        Method::POST,
        "/v1/channels/ch-1/ingest",
        Some("application/octet-stream"),
        Bytes::from(live_wire),
    )
    .await;
    assert_eq!(st_ing, StatusCode::OK);
    let ing_json: serde_json::Value = serde_json::from_slice(&ing_body).unwrap();
    assert_eq!(ing_json["chunks_ingested"].as_u64().unwrap(), 2);

    // Corrupt CRC live push must be rejected cleanly with HTTP 400!
    let mut bad_wire = live_aud.clone();
    bad_wire[10] ^= 0xFF;
    let (st_bad, _) = http_call(
        addr,
        Method::POST,
        "/v1/channels/ch-1/ingest",
        Some("application/octet-stream"),
        Bytes::from(bad_wire),
    )
    .await;
    assert_eq!(st_bad, StatusCode::BAD_REQUEST);

    // Return to VOD Show B anchored strictly after live end PTS.
    let (st_sw, _) = http_call(
        addr,
        Method::POST,
        "/v1/channels/ch-1/switch-vod",
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_sw, StatusCode::OK);

    let (st_epg, epg_b) = http_call(
        addr,
        Method::POST,
        "/v1/channels/ch-1/epg/step",
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_epg, StatusCode::OK);
    let epg_json: serde_json::Value = serde_json::from_slice(&epg_b).unwrap();
    assert_eq!(epg_json["program_id"], "prog-b");
    assert!(
        epg_json["mint"]["start_pts_us"].as_i64().unwrap() >= 10_510_000,
        "Show B must resume strictly after live break end PTS"
    );

    // 4. Stream filtered Audio-only MOQ1 chunks from history over HTTP.
    let (st_stream, stream_bytes) = http_call(
        addr,
        Method::GET,
        "/v1/channels/ch-1/stream?tracks=audio&offset_ms=-30000&limit=3",
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_stream, StatusCode::OK);
    let mut off = 0usize;
    let mut decoded_audio = 0usize;
    while off < stream_bytes.len() {
        let (hdr, _pay, consumed) = moq::decode_frame(&stream_bytes[off..]).unwrap();
        assert!(hdr.is_audio(), "audio-only HTTP stream must never emit video");
        off += consumed;
        decoded_audio += 1;
    }
    assert_eq!(decoded_audio, 3);

    // Verify clean Rust status check with no unused warning.
    let _ = LinearPlayoutScheduler::new();
    let _ = UploadStatus::Ready;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cmaf_packager_emits_ffmpeg_decodable_video_and_audio_segments() {
    let tmp = TempDir::new("cmaf");
    let src_mp4 = tmp.path().join("src_bframes.mp4");
    generate_real_mp4(&src_mp4, true, 4, 440);
    let expected_vframes = ffprobe_video_frame_count(&src_mp4);

    let state = OriginState::new(tmp.path().join("storage"), 8 * 1024 * 1024, 16).unwrap();
    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let src_bytes = std::fs::read(&src_mp4).unwrap();
    let (st_up, up_body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=cmaf_src.mp4&normalize=false",
        Some("video/mp4"),
        Bytes::from(src_bytes),
    )
    .await;
    assert_eq!(st_up, StatusCode::ACCEPTED);
    let asset_id = serde_json::from_slice::<serde_json::Value>(&up_body).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut ready = false;
    for _ in 0..50 {
        let (_, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{asset_id}"),
            None,
            Bytes::new(),
        )
        .await;
        if serde_json::from_slice::<serde_json::Value>(&b).unwrap()["status"] == "Ready" {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ready);

    // Check HLS v7 playlist for video.
    let (st_pl, pl_bytes) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/playlist.m3u8?track=video"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_pl, StatusCode::OK);
    let playlist = String::from_utf8(pl_bytes.to_vec()).unwrap();
    assert!(playlist.contains("#EXT-X-VERSION:7"));
    assert!(playlist.contains("#EXT-X-MAP:URI=\"init.mp4?tracks=video\""));
    assert!(playlist.contains("seg/0.m4s?track=video"));
    assert!(playlist.contains("seg/3.m4s?track=video"));

    // Concatenate video CMAF init + 4 media segments and verify with real parser + ffmpeg!
    let (st_vi, v_init) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/init.mp4?tracks=video"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_vi, StatusCode::OK);
    let parsed_vi = ott_origin::cmaf::parse_init_segment(&v_init).unwrap();
    assert_eq!(parsed_vi.tracks.len(), 1);
    assert_eq!(parsed_vi.tracks[0].width, 320);
    assert_eq!(parsed_vi.tracks[0].height, 240);

    let mut v_fmp4 = v_init.to_vec();
    for g in 0..4u64 {
        let (st_s, seg) = http_call(
            addr,
            Method::GET,
            &format!("/v1/assets/{asset_id}/cmaf/seg/{g}.m4s?track=video"),
            None,
            Bytes::new(),
        )
        .await;
        assert_eq!(st_s, StatusCode::OK);
        let parsed_seg = ott_origin::cmaf::parse_media_segment(&seg).unwrap();
        assert_eq!(parsed_seg.sequence_number, (g + 1) as u32);
        assert!(parsed_seg.samples[0].is_sync);
        v_fmp4.extend_from_slice(&seg);
    }
    let v_fmp4_path = tmp.path().join("video_cmaf.mp4");
    std::fs::write(&v_fmp4_path, &v_fmp4).unwrap();

    // Decode EVERY frame with real ffmpeg (-v error fails on any bitstream/timing defect).
    assert_eq!(ffprobe_video_frame_count(&v_fmp4_path), expected_vframes);
    let v_dec = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(&v_fmp4_path)
        .args(["-f", "null", "-"])
        .output()
        .unwrap();
    assert!(
        v_dec.status.success() && v_dec.stderr.is_empty(),
        "ffmpeg video CMAF decode error: {}",
        String::from_utf8_lossy(&v_dec.stderr)
    );

    // Verify audio CMAF init + 4 media segments decode cleanly with ffmpeg too!
    let (st_ai, a_init) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/init.mp4?tracks=audio"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_ai, StatusCode::OK);
    let parsed_ai = ott_origin::cmaf::parse_init_segment(&a_init).unwrap();
    assert_eq!(parsed_ai.tracks.len(), 1);
    let mut a_fmp4 = a_init.to_vec();
    for g in 0..4u64 {
        let (st_s, seg) = http_call(
            addr,
            Method::GET,
            &format!("/v1/assets/{asset_id}/cmaf/seg/{g}.m4s?track=audio"),
            None,
            Bytes::new(),
        )
        .await;
        assert_eq!(st_s, StatusCode::OK);
        let parsed_seg = ott_origin::cmaf::parse_media_segment(&seg).unwrap();
        assert!(!parsed_seg.samples.is_empty());
        a_fmp4.extend_from_slice(&seg);
    }
    let a_fmp4_path = tmp.path().join("audio_cmaf.mp4");
    std::fs::write(&a_fmp4_path, &a_fmp4).unwrap();
    let a_dec = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(&a_fmp4_path)
        .args(["-f", "null", "-"])
        .output()
        .unwrap();
    assert!(
        a_dec.status.success() && a_dec.stderr.is_empty(),
        "ffmpeg audio CMAF decode error: {}",
        String::from_utf8_lossy(&a_dec.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_upload_exceeds_2mib_limit_and_enforces_cap() {
    use ott_origin::upload::{max_upload_bytes_from_env, DEFAULT_MAX_UPLOAD_BYTES};
    assert_eq!(DEFAULT_MAX_UPLOAD_BYTES, 10u64 * 1024 * 1024 * 1024);
    assert_eq!(max_upload_bytes_from_env().unwrap(), DEFAULT_MAX_UPLOAD_BYTES);

    // 1. Build a valid > 3 MiB MP4 (above Axum's default 2 MiB body limit) by
    //    appending a valid ISO BMFF `free` box to a real ffmpeg MP4.
    let tmp = TempDir::new("stream_big");
    let storage = tmp.path().join("storage");
    let mp4_path = tmp.path().join("big.mp4");
    generate_real_mp4(&mp4_path, true, 2, 440);
    let mut big_bytes = std::fs::read(&mp4_path).unwrap();
    let pad_total: u32 = 3 * 1024 * 1024;
    big_bytes.extend_from_slice(&pad_total.to_be_bytes());
    big_bytes.extend_from_slice(b"free");
    big_bytes.resize(big_bytes.len() + (pad_total as usize - 8), 0x42);
    assert!(big_bytes.len() > 3 * 1024 * 1024);

    let expected_sha = {
        let mut h = Sha256::new();
        h.update(&big_bytes);
        hex::encode(h.finalize())
    };

    let state = OriginState::new_with_upload_limit(
        storage.clone(),
        4 * 1024 * 1024,
        8,
        16 * 1024 * 1024,
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });

    let (st, body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=big_over_2mb.mp4&normalize=false",
        Some("video/mp4"),
        Bytes::from(big_bytes.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "upload >2 MiB must not be rejected by body limit");
    let id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut ready = false;
    for _ in 0..100 {
        let (_, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{id}"),
            None,
            Bytes::new(),
        )
        .await;
        let cur: serde_json::Value = serde_json::from_slice(&b).unwrap();
        if cur["status"] == "Ready" {
            assert_eq!(cur["sha256"].as_str().unwrap(), expected_sha);
            assert_eq!(cur["size_bytes"].as_u64().unwrap(), big_bytes.len() as u64);
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ready);
    let parts: Vec<_> = std::fs::read_dir(&storage)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().to_string_lossy().ends_with(".upload.part"))
        .collect();
    assert!(parts.is_empty(), "leftover temp files after commit: {parts:?}");

    // 2. Enforced custom limit (1024 B): 2048 B upload returns 413 & leaves 0 files.
    let cap_tmp = TempDir::new("stream_cap");
    let cap_storage = cap_tmp.path().join("storage");
    let cap_state = OriginState::new_with_upload_limit(
        cap_storage.clone(),
        1024 * 1024,
        4,
        1024,
    )
    .unwrap();
    let cap_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cap_addr = cap_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cap_listener, build_router(cap_state)).await;
    });

    let (st_cap, _) = http_call(
        cap_addr,
        Method::POST,
        "/v1/uploads?filename=too_big.mp4",
        Some("video/mp4"),
        Bytes::from(vec![0xAAu8; 2048]),
    )
    .await;
    assert_eq!(st_cap, StatusCode::PAYLOAD_TOO_LARGE);
    let leftovers: Vec<_> = std::fs::read_dir(&cap_storage).unwrap().collect();
    assert!(leftovers.is_empty(), "expected clean storage dir after 413, found {leftovers:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_upload_cleans_temp_file_on_client_disconnect() {
    use tokio::io::AsyncWriteExt;

    let tmp = TempDir::new("stream_drop");
    let storage = tmp.path().join("storage");
    let state = OriginState::new_with_upload_limit(
        storage.clone(),
        1024 * 1024,
        4,
        10 * 1024 * 1024,
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });

    // Send incomplete HTTP body claiming 200 KB, then wait for .upload.part to
    // materialize on disk (proving direct disk streaming), then disconnect abruptly.
    let mut sock = TcpStream::connect(addr).await.unwrap();
    let req_hdr = format!(
        "POST /v1/uploads?filename=aborted.mp4 HTTP/1.1\r\nHost: {addr}\r\nContent-Type: video/mp4\r\nContent-Length: 200000\r\n\r\n"
    );
    sock.write_all(req_hdr.as_bytes()).await.unwrap();
    sock.write_all(&vec![0x55u8; 4096]).await.unwrap();
    sock.flush().await.unwrap();

    let mut saw_part_file = false;
    for _ in 0..50 {
        let has_part = std::fs::read_dir(&storage)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.path().to_string_lossy().ends_with(".upload.part"));
        if has_part {
            saw_part_file = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(saw_part_file, "expected partial upload file to be streamed directly to disk");

    // Abrupt client disconnect.
    drop(sock);

    let mut cleaned = false;
    for _ in 0..100 {
        let count = std::fs::read_dir(&storage).unwrap().count();
        if count == 0 {
            cleaned = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(cleaned, "partial .upload.part file was not cleaned up on client disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moq_server_independent_gop_streams_audio_not_blocked_by_stalled_video() {
    use ott_origin::{moq_server, tls};
    use std::collections::{HashMap, HashSet};
    use streamcore::moq::{MoqClientHello, MOQ_HEADER_BYTES, MOQ_TRAILER_BYTES};

    let tmp = TempDir::new("moq_hol");
    let state = OriginState::new_with_upload_limit(
        tmp.path().join("storage"),
        8 * 1024 * 1024,
        16,
        10 * 1024 * 1024,
    )
    .unwrap();
    let ch = state.get_or_create_channel("live-moq").await.unwrap();

    let (leaf_cert, leaf_key, ca_cert) = tls::generate_ephemeral_ca_and_leaf().unwrap();
    let server_cfg = tls::build_server_config(leaf_cert, leaf_key).unwrap();
    // Small per-stream receive window (16 KiB) ensures an unread GOP #0 video
    // stream saturates QUIC flow control quickly.
    let client_cfg = tls::build_pinned_client_config_with_window(ca_cert, Some(16_384)).unwrap();

    let server_ep = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let server_addr = server_ep.local_addr().unwrap();
    let srv_state = state.clone();
    let srv_ep = server_ep.clone();
    tokio::spawn(async move {
        moq_server::serve_moq_endpoint(srv_ep, srv_state, "default".to_string()).await;
    });

    let mut client_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    client_ep.set_default_client_config(client_cfg);
    let conn = client_ep.connect(server_addr, "localhost").unwrap().await.unwrap();

    let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await.unwrap();
    ctrl_send
        .write_all(&moq_server::encode_channel_selector("live-moq").unwrap())
        .await
        .unwrap();
    let hello = moq::encode_client_hello(&MoqClientHello {
        client_id: 1,
        track_mask: TrackMask::ALL,
        start_offset_us: 0,
    })
    .unwrap();
    ctrl_send.write_all(&hello).await.unwrap();

    // Confirm server finished subscribing via live TelemetryRequest round-trip.
    ctrl_send
        .write_all(&moq::encode_telemetry_request().unwrap())
        .await
        .unwrap();
    let mut thdr = [0u8; MOQ_HEADER_BYTES];
    ctrl_recv.read_exact(&mut thdr).await.unwrap();
    let tlen = u32::from_be_bytes(thdr[40..44].try_into().unwrap()) as usize;
    let mut tfull = vec![0u8; MOQ_HEADER_BYTES + tlen + MOQ_TRAILER_BYTES];
    tfull[..MOQ_HEADER_BYTES].copy_from_slice(&thdr);
    ctrl_recv.read_exact(&mut tfull[MOQ_HEADER_BYTES..]).await.unwrap();
    let (decoded_hdr, _, _) = moq::decode_frame(&tfull).unwrap();
    assert_eq!(decoded_hdr.msg_type, MoqMsgType::Telemetry);

    // Spawn receiver that INTENTIONALLY STALLS the very first GOP #0 video stream
    // (holds its RecvStream unread!), while reading all audio GOPs (0..4) and
    // video GOPs (1..4) across independent unidirectional QUIC streams.
    let rx_conn = conn.clone();
    let rx_task = tokio::spawn(async move {
        let mut stalled_streams: Vec<quinn::RecvStream> = Vec::new();
        let mut audio_gops: HashMap<u64, quinn::StreamId> = HashMap::new();
        let mut video_gops: HashMap<u64, quinn::StreamId> = HashMap::new();
        let mut all_stream_ids: HashSet<quinn::StreamId> = HashSet::new();

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(bool, u64, quinn::StreamId)>();
        let acceptor = tokio::spawn(async move {
            let mut stalled_once = false;
            loop {
                let mut uni = match rx_conn.accept_uni().await {
                    Ok(u) => u,
                    Err(_) => break,
                };
                let sid = uni.id();
                // Peek first frame header only to decide whether this is GOP #0 video.
                let mut hdr = [0u8; MOQ_HEADER_BYTES];
                if uni.read_exact(&mut hdr).await.is_err() {
                    continue;
                }
                let gop_id = u64::from_be_bytes(hdr[12..20].try_into().unwrap());
                let track_mask = hdr[6];
                let is_audio = (track_mask & TrackMask::AUDIO.bits() as u8) != 0;

                if !is_audio && gop_id == 0 && !stalled_once {
                    // Hold GOP #0 video stream unread to saturate its QUIC flow-control window!
                    stalled_once = true;
                    let _ = tx.send((false, 0, sid));
                    stalled_streams.push(uni);
                    continue;
                }

                let tx_s = tx.clone();
                let first_hdr = hdr;
                tokio::spawn(async move {
                    let mut pending = Some(first_hdr);
                    loop {
                        let h = match pending.take() {
                            Some(x) => x,
                            None => match uni.read_exact(&mut [0u8; MOQ_HEADER_BYTES]).await {
                                _ => break,
                            },
                        };
                        let plen = u32::from_be_bytes(h[40..44].try_into().unwrap()) as usize;
                        let mut full = vec![0u8; MOQ_HEADER_BYTES + plen + MOQ_TRAILER_BYTES];
                        full[..MOQ_HEADER_BYTES].copy_from_slice(&h);
                        if uni.read_exact(&mut full[MOQ_HEADER_BYTES..]).await.is_err() {
                            break;
                        }
                        let (mh, _, _) = moq::decode_frame(&full).expect("valid MOQ1 CRC-32C");
                        let _ = tx_s.send((mh.is_audio(), mh.gop_id, sid));
                        break;
                    }
                });
            }
            drop(stalled_streams);
        });

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(8);
        while tokio::time::Instant::now() < deadline {
            if audio_gops.len() == 4 && video_gops.len() == 4 {
                break;
            }
            if let Ok(Some((is_audio, gop_id, sid))) =
                tokio::time::timeout_at(deadline, rx.recv()).await
            {
                all_stream_ids.insert(sid);
                if is_audio {
                    audio_gops.insert(gop_id, sid);
                } else {
                    video_gops.insert(gop_id, sid);
                }
            }
        }
        acceptor.abort();
        (audio_gops, video_gops, all_stream_ids)
    });

    // Publish 4 GOPs: GOP #0 has a large 64 KiB video frame (4x client's 16 KiB window!).
    for g in 0..4u64 {
        let base_pts = (g as i64) * 1_000_000;
        let v_size = if g == 0 { 65_536 } else { 4_096 };
        let v_payload = vec![(0x50 + g) as u8; v_size];
        let a_payload = vec![(0xA0 + g) as u8; 256];
        ch.engine
            .publish_chunk(streamcore::ChunkDesc::video_i(base_pts, 500_000), &v_payload)
            .unwrap();
        ch.engine
            .publish_chunk(streamcore::ChunkDesc::audio(base_pts, 500_000), &a_payload)
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let (audio_gops, video_gops, all_stream_ids) = rx_task.await.unwrap();
    conn.close(0u32.into(), b"done");
    server_ep.close(0u32.into(), b"done");
    client_ep.wait_idle().await;

    // All 4 audio GOPs MUST arrive despite stalled GOP #0 video stream!
    assert_eq!(audio_gops.len(), 4, "audio blocked by stalled video: {audio_gops:?}");
    // Video GOPs 0 (stalled header seen), 1, 2, 3 MUST all arrive on distinct StreamIds!
    assert_eq!(video_gops.len(), 4, "subsequent video GOPs blocked: {video_gops:?}");
    assert_eq!(
        all_stream_ids.len(),
        8,
        "expected 8 distinct unidirectional QUIC streams (4 audio + 4 video), got {}",
        all_stream_ids.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_mp3_with_cover_art_normalizes_and_serves_cmaf_audio() {
    let tmp = TempDir::new("mp3_cover_art");
    let cover_png = tmp.path().join("cover.png");
    let mp3_path = tmp.path().join("song_with_art.mp3");

    let mk_cover = Command::new("ffmpeg")
        .args([
            "-y",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=c=blue:s=300x300:d=1",
            "-frames:v:0",
            "1",
        ])
        .arg(&cover_png)
        .output()
        .unwrap();
    assert!(mk_cover.status.success());

    let mk_mp3 = Command::new("ffmpeg")
        .args([
            "-y",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=2:sample_rate=44100",
            "-i",
        ])
        .arg(&cover_png)
        .args([
            "-map",
            "0:a",
            "-map",
            "1:v",
            "-c:a",
            "libmp3lame",
            "-c:v",
            "mjpeg",
            "-id3v2_version",
            "3",
            "-disposition:v:0",
            "attached_pic",
        ])
        .arg(&mp3_path)
        .output()
        .unwrap();
    assert!(mk_mp3.status.success());

    let state = OriginState::new(tmp.path().join("storage"), 4 * 1024 * 1024, 8).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });

    let mp3_bytes = std::fs::read(&mp3_path).unwrap();
    let (st_up, up_body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=song_with_art.mp3&normalize=true",
        Some("audio/mpeg"),
        Bytes::from(mp3_bytes),
    )
    .await;
    assert_eq!(st_up, StatusCode::ACCEPTED);
    let asset_id = serde_json::from_slice::<serde_json::Value>(&up_body).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut ready_json = None;
    for _ in 0..100 {
        let (_, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{asset_id}"),
            None,
            Bytes::new(),
        )
        .await;
        let cur: serde_json::Value = serde_json::from_slice(&b).unwrap();
        if cur["status"] == "Ready" {
            ready_json = Some(cur);
            break;
        }
        assert!(
            !cur["status"].is_object(),
            "MP3 with cover art failed normalization: {cur}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let rec = ready_json.expect("MP3 normalization timed out");
    assert_eq!(rec["normalized_loudness"], true);
    assert!(rec["index_summary"]["video_codec"].is_null());
    assert_eq!(rec["index_summary"]["audio_codec"], "mp4a");
    let gop_count = rec["index_summary"]["gop_count"].as_u64().unwrap();
    assert!(gop_count >= 1);

    // Requesting a video playlist for an audio-only asset must return 404.
    let (st_vpl, _) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/playlist.m3u8?track=video"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_vpl, StatusCode::NOT_FOUND);

    // Audio CMAF playlist + init + segments must decode cleanly with ffmpeg.
    let (st_apl, apl_bytes) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/playlist.m3u8?track=audio"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_apl, StatusCode::OK);
    let playlist = String::from_utf8(apl_bytes.to_vec()).unwrap();
    assert!(playlist.contains("#EXT-X-MAP:URI=\"init.mp4?tracks=audio\""));

    let (st_ai, a_init) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/init.mp4?tracks=audio"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_ai, StatusCode::OK);
    let mut a_fmp4 = a_init.to_vec();
    for g in 0..gop_count {
        let (st_s, seg) = http_call(
            addr,
            Method::GET,
            &format!("/v1/assets/{asset_id}/cmaf/seg/{g}.m4s?track=audio"),
            None,
            Bytes::new(),
        )
        .await;
        assert_eq!(st_s, StatusCode::OK);
        a_fmp4.extend_from_slice(&seg);
    }
    let out_path = tmp.path().join("mp3_cmaf.mp4");
    std::fs::write(&out_path, &a_fmp4).unwrap();
    let dec = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(&out_path)
        .args(["-f", "null", "-"])
        .output()
        .unwrap();
    assert!(
        dec.status.success() && dec.stderr.is_empty(),
        "ffmpeg audio CMAF decode failed: {}",
        String::from_utf8_lossy(&dec.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmaf_master_playlist_syncs_independent_video_and_audio_tracks() {
    let tmp = TempDir::new("cmaf_master");
    let src_mp4 = tmp.path().join("av_src.mp4");
    generate_real_mp4(&src_mp4, true, 3, 440);

    let state = OriginState::new(tmp.path().join("storage"), 4 * 1024 * 1024, 8).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });

    let (st_up, up_body) = http_call(
        addr,
        Method::POST,
        "/v1/uploads?filename=av_src.mp4&normalize=false",
        Some("video/mp4"),
        Bytes::from(std::fs::read(&src_mp4).unwrap()),
    )
    .await;
    assert_eq!(st_up, StatusCode::ACCEPTED);
    let asset_id = serde_json::from_slice::<serde_json::Value>(&up_body).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut ready = false;
    for _ in 0..50 {
        let (_, b) = http_call(
            addr,
            Method::GET,
            &format!("/v1/uploads/{asset_id}"),
            None,
            Bytes::new(),
        )
        .await;
        if serde_json::from_slice::<serde_json::Value>(&b).unwrap()["status"] == "Ready" {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ready);

    // Master playlist MUST link BOTH independent video and audio CMAF playlists.
    let (st_m, m_bytes) = http_call(
        addr,
        Method::GET,
        &format!("/v1/assets/{asset_id}/cmaf/master.m3u8"),
        None,
        Bytes::new(),
    )
    .await;
    assert_eq!(st_m, StatusCode::OK);
    let master = String::from_utf8(m_bytes.to_vec()).unwrap();
    assert!(master.contains("#EXT-X-VERSION:7"), "{master}");
    assert!(
        master.contains("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,URI=\"playlist.m3u8?track=audio\""),
        "{master}"
    );
    assert!(master.contains("RESOLUTION=320x240"), "{master}");
    assert!(master.contains("CODECS=\"avc1."), "{master}");
    assert!(master.contains(",mp4a.40.2\",AUDIO=\"audio\""), "{master}");
    assert!(master.contains("\nplaylist.m3u8?track=video\n"), "{master}");

    // Fetch GOP 0 video & audio concurrently on independent tasks (verifies byte-range reads).
    let v_uri = format!("/v1/assets/{asset_id}/cmaf/seg/0.m4s?track=video");
    let a_uri = format!("/v1/assets/{asset_id}/cmaf/seg/0.m4s?track=audio");
    let (v_res, a_res) = tokio::join!(
        http_call(addr, Method::GET, &v_uri, None, Bytes::new()),
        http_call(addr, Method::GET, &a_uri, None, Bytes::new()),
    );
    assert_eq!(v_res.0, StatusCode::OK);
    assert_eq!(a_res.0, StatusCode::OK);
    assert!(ott_origin::cmaf::parse_media_segment(&v_res.1).is_ok());
    assert!(ott_origin::cmaf::parse_media_segment(&a_res.1).is_ok());
}

async fn start_origin(tmp: &TempDir) -> std::net::SocketAddr {
    let state = OriginState::new(tmp.path().join("storage"), 8 * 1024 * 1024, 16).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });
    addr
}

async fn get_ok(addr: std::net::SocketAddr, path: &str) -> Bytes {
    let (status, body) = http_call(addr, Method::GET, path, None, Bytes::new()).await;
    assert_eq!(status, StatusCode::OK, "{path}: {}", String::from_utf8_lossy(&body));
    body
}

async fn upload_ready(addr: std::net::SocketAddr, file: &Path) -> String {
    let body = Bytes::from(std::fs::read(file).unwrap());
    let (st, b) = http_call(addr, Method::POST, "/v1/uploads", None, body).await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let id = serde_json::from_slice::<serde_json::Value>(&b).unwrap()["asset_id"]
        .as_str()
        .unwrap()
        .to_string();
    for _ in 0..100 {
        let rec = get_ok(addr, &format!("/v1/uploads/{id}")).await;
        if serde_json::from_slice::<serde_json::Value>(&rec).unwrap()["status"] == "Ready" {
            return id;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("upload did not become ready");
}

/// Decode one stream with ffmpeg and return (pts in ms, frame MD5) per frame.
async fn decode_md5(input: String, pre: &'static [&'static str], map: &'static str) -> Vec<(i64, String)> {
    tokio::task::spawn_blocking(move || {
        let out = Command::new("ffmpeg")
            .args(["-v", "error"])
            .args(pre)
            .args(["-i", &input, "-map", map, "-fps_mode", "passthrough", "-enc_time_base", "1:1000"])
            .args(["-f", "framemd5", "-"])
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success() && err.is_empty(), "ffmpeg on {input}: {err}");
        String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .filter(|l| !l.starts_with('#'))
            .map(|l| {
                let f: Vec<_> = l.split(',').map(str::trim).collect();
                (f[2].parse().unwrap(), f[5].to_string())
            })
            .collect()
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dash_manifest_plays_frame_exact_in_ffmpeg() {
    let tmp = TempDir::new("dash");
    let src = tmp.path().join("src.mp4");
    generate_real_mp4(&src, true, 4, 440);
    let addr = start_origin(&tmp).await;
    let id = upload_ready(addr, &src).await;

    let mpd = String::from_utf8(get_ok(addr, &format!("/v1/assets/{id}/cmaf/manifest.mpd")).await.to_vec()).unwrap();
    assert!(mpd.contains(r#"mimeType="video/mp4""#) && mpd.contains(r#"codecs="avc1."#), "{mpd}");
    assert!(mpd.contains(r#"codecs="mp4a.40.2" audioSamplingRate="48000""#), "{mpd}");
    assert!(mpd.contains(r#"r="3"/>"#), "four equal video GOPs collapse into one run: {mpd}");

    // The source's B-frame reorder delay must be gone: presentation starts at exactly 0.
    let seg0 = get_ok(addr, &format!("/v1/assets/{id}/cmaf/seg/0.m4s?track=video")).await;
    let seg0 = ott_origin::cmaf::parse_media_segment(&seg0).unwrap();
    assert_eq!(seg0.base_media_decode_time, 0);
    assert_eq!(seg0.samples[0].composition_time_offset, 0);

    // Identical pictures, identically spaced. The constant offset is ffmpeg's: its
    // demuxer adds the reorder delay whenever `trun` offsets are negative, including
    // for files written by ffmpeg itself.
    let url = format!("http://{addr}/v1/assets/{id}/cmaf/manifest.mpd");
    let expected = decode_md5(src.display().to_string(), &[], "0:v").await;
    assert_eq!(expected.len(), 60);
    let mut played = decode_md5(url.clone(), &[], "0:v").await;
    let shift = played[0].0;
    assert!(shift <= 67, "at most one 15 fps frame of reorder delay, got {shift} ms");
    for (got, want) in played.iter_mut().zip(&expected) {
        got.0 -= shift;
        assert!((got.0 - want.0).abs() <= 1); // Millisecond rounding.
        got.0 = want.0;
    }
    assert_eq!(played, expected);
    assert!(!decode_md5(url, &[], "0:a").await.is_empty());

    // Every segment the audio playlist lists must exist, with its own real duration.
    let base = format!("/v1/assets/{id}/cmaf");
    let list = get_ok(addr, &format!("{base}/playlist.m3u8?track=audio")).await;
    let list = String::from_utf8(list.to_vec()).unwrap();
    let mut listed = 0.0f64;
    for line in list.lines() {
        if let Some(d) = line.strip_prefix("#EXTINF:") {
            listed += d.trim_end_matches(',').parse::<f64>().unwrap();
        } else if !line.starts_with('#') {
            get_ok(addr, &format!("{base}/{line}")).await;
        }
    }
    let index = mp4::parse_mp4_bytes(&std::fs::read(&src).unwrap()).unwrap();
    let audio = index.audio.unwrap();
    let ticks: u64 = audio.samples.iter().map(|s| u64::from(s.duration_ticks)).sum();
    assert!((listed - ticks as f64 / f64::from(audio.timescale)).abs() < 0.001);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn live_ll_hls_parts_arrive_while_publishing_and_decode_exactly() {
    let tmp = TempDir::new("llhls");
    let src = tmp.path().join("src.mp4");
    generate_real_mp4(&src, true, 6, 440);
    let file = std::fs::read(&src).unwrap();
    let index = mp4::parse_mp4_bytes(&file).unwrap();
    let addr = start_origin(&tmp).await;
    let id = upload_ready(addr, &src).await;

    // Publisher step 1: codec configuration.
    let init = get_ok(addr, &format!("/v1/assets/{id}/cmaf/init.mp4")).await;
    let (st, _) = http_call(addr, Method::PUT, "/v1/channels/tv/hls/init", None, init).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = http_call(addr, Method::GET, "/v1/channels/tv/hls/video/playlist.m3u8", None, Bytes::new()).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Publisher step 2: one long chunked POST, three times faster than real time.
    let mut frames = Vec::new();
    for (track, mask, video) in [(&index.video, TrackMask::VIDEO, true), (&index.audio, TrackMask::AUDIO, false)] {
        for s in &track.as_ref().unwrap().samples {
            let (frame_type, flags) = match (video, s.is_sync) {
                (true, true) => (FrameType::VideoI, ChunkFlags::VIDEO.bits() | ChunkFlags::KEYFRAME.bits()),
                (true, false) => (FrameType::VideoP, ChunkFlags::VIDEO.bits()),
                (false, _) => (FrameType::Audio, ChunkFlags::AUDIO.bits()),
            };
            let payload = &file[s.file_offset as usize..][..s.size as usize];
            let hdr = MoqObjectHeader {
                msg_type: MoqMsgType::Object,
                track_mask: mask.bits() as u8,
                frame_type: frame_type as u8,
                flags,
                gop_id: 0,
                chunk_index: 0,
                pts_us: s.dts_us + (i64::from(s.cto_ticks) * 1_000_000) / i64::from(track.as_ref().unwrap().timescale),
                duration_us: s.duration_us,
                payload_len: s.size,
            };
            frames.push((s.dts_us, moq::encode_frame(&hdr, payload).unwrap()));
        }
    }
    frames.sort_by_key(|f| f.0);
    let wire: Vec<u8> = frames.into_iter().flat_map(|f| f.1).collect();
    // Split without regard to frame boundaries, as a network would.
    let blocks: Vec<_> = wire.chunks(wire.len() / 100 + 1).map(Bytes::copy_from_slice).collect();
    let paced = futures_util::StreamExt::then(futures_util::stream::iter(blocks), |b| async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        Ok::<_, std::io::Error>(b)
    });
    let publisher = tokio::spawn(async move {
        let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
        let (mut tx, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
        tokio::spawn(conn);
        let req = Request::post("/v1/channels/tv/ingest")
            .header(header::HOST, "origin")
            .body(Body::from_stream(paced))
            .unwrap();
        tx.send_request(req).await.unwrap().status()
    });

    // Player: follow the live edge part by part; every request at the edge blocks.
    let mut got = [Vec::new(), Vec::new()];
    let mut parts_while_live = 0;
    for (track, samples, out) in [
        ("video", index.video.as_ref().unwrap().samples.len(), 0),
        ("audio", index.audio.as_ref().unwrap().samples.len(), 1),
    ] {
        let base = format!("/v1/channels/tv/hls/{track}");
        while http_call(addr, Method::GET, &format!("{base}/playlist.m3u8"), None, Bytes::new()).await.0 != StatusCode::OK {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        got[out].extend_from_slice(&get_ok(addr, &format!("{base}/init.mp4")).await);
        let (mut msn, mut part, mut seen) = (0u64, 0usize, 0usize);
        while seen < samples {
            let path = format!("{base}/part/{msn}.{part}.m4s");
            let (st, data) = http_call(addr, Method::GET, &path, None, Bytes::new()).await;
            if st == StatusCode::NOT_FOUND {
                // Segment closed: it must now be served whole, as the sum of its parts.
                assert!(part > 0, "{path}");
                let whole = get_ok(addr, &format!("{base}/seg/{msn}.m4s")).await;
                assert!(got[out].ends_with(&whole));
                (msn, part) = (msn + 1, 0);
                continue;
            }
            assert_eq!(st, StatusCode::OK);
            seen += ott_origin::cmaf::parse_media_segment(&data).unwrap().samples.len();
            got[out].extend_from_slice(&data);
            parts_while_live += usize::from(!publisher.is_finished());
            part += 1;
        }
        assert_eq!(seen, samples);
    }
    assert!(parts_while_live >= 10, "parts must be available before the publisher finishes");
    assert_eq!(publisher.await.unwrap(), StatusCode::OK);

    let expected = decode_md5(src.display().to_string(), &[], "0:v").await;
    let video = tmp.path().join("live_video.mp4");
    std::fs::write(&video, &got[0]).unwrap();
    assert_eq!(decode_md5(video.display().to_string(), &[], "0:v").await, expected);
    let audio = tmp.path().join("live_audio.mp4");
    std::fs::write(&audio, &got[1]).unwrap();
    assert!(!decode_md5(audio.display().to_string(), &[], "0:a").await.is_empty());

    // An independent HLS client resolves the multivariant playlist and both renditions.
    let master = format!("http://{addr}/v1/channels/tv/hls/master.m3u8");
    let text = String::from_utf8(get_ok(addr, "/v1/channels/tv/hls/master.m3u8").await.to_vec()).unwrap();
    assert!(text.contains(",mp4a.40.2\",RESOLUTION=320x240,AUDIO=\"audio\""), "{text}");
    const FROM_START: &[&str] = &["-live_start_index", "0", "-t", "3"];
    assert_eq!(decode_md5(master.clone(), FROM_START, "0:v").await, expected[..45]);
    assert!(!decode_md5(master, FROM_START, "0:a").await.is_empty());

    let (st, _) = http_call(
        addr, Method::GET, "/v1/channels/tv/hls/video/playlist.m3u8?_HLS_part=1", None, Bytes::new(),
    ).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}
