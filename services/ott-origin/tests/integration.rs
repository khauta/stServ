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
