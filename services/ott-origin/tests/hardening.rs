//! Each test replays an attack or failure that worked before it was fixed.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use ott_origin::api::build_router;
use ott_origin::channel_hub::{OriginConfig, OriginState};
use ott_origin::server::{serve, ServerLimits};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use streamcore::moq::{self, MoqMsgType, MoqObjectHeader};
use streamcore::{ChunkDesc, ChunkFlags, FrameType, TrackMask};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("sc_hardening_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config(dir: &Dir) -> OriginConfig {
    OriginConfig {
        storage_dir: dir.0.join("storage"),
        cache_bytes: 4 * 1024 * 1024,
        max_clients: 8,
        max_upload_bytes: 64 * 1024 * 1024,
        max_channels: 4,
        allow_private_origins: false,
        api_token: None,
    }
}

async fn start(cfg: OriginConfig) -> (SocketAddr, OriginState) {
    let state = OriginState::with_config(cfg).unwrap();
    (listen(build_router(state.clone())).await, state)
}

async fn listen(app: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(
        listener,
        app,
        ServerLimits::default(),
        std::future::pending(),
    ));
    addr
}

struct Reply {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Bytes,
}
impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

async fn call(
    addr: SocketAddr,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: impl Into<Body>,
) -> Reply {
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut tx, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(conn);
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr.to_string());
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = tx
        .send_request(req.body(body.into()).unwrap())
        .await
        .unwrap();
    let (head, body) = resp.into_parts();
    Reply {
        status: head.status,
        headers: head.headers,
        body: body.collect().await.unwrap().to_bytes(),
    }
}

async fn get(addr: SocketAddr, path: &str) -> Reply {
    call(addr, Method::GET, path, &[], Body::empty()).await
}

async fn send_json(addr: SocketAddr, method: Method, path: &str, body: Value) -> Reply {
    let headers = [("content-type", "application/json")];
    call(addr, method, path, &headers, body.to_string()).await
}

fn ffmpeg(args: &[&str], out: &Path) {
    let res = Command::new("ffmpeg")
        .args(["-y", "-loglevel", "error"])
        .args(args)
        .arg(out)
        .output()
        .unwrap();
    assert!(
        res.status.success(),
        "{}",
        String::from_utf8_lossy(&res.stderr)
    );
}

const VIDEO: &[&str] = &[
    "-f",
    "lavfi",
    "-i",
    "testsrc=duration=2:size=320x240:rate=15",
];
const AUDIO: &[&str] = &["-f", "lavfi", "-i", "sine=duration=2:sample_rate=48000"];

fn movie(dir: &Dir, name: &str, codecs: &[&str]) -> PathBuf {
    let path = dir.0.join(name);
    ffmpeg(&[VIDEO, AUDIO, codecs].concat(), &path);
    path
}

const H264_AAC: &[&str] = &[
    "-c:v",
    "libx264",
    "-preset",
    "ultrafast",
    "-g",
    "15",
    "-c:a",
    "aac",
];

/// Upload and wait for a final status.
async fn upload(addr: SocketAddr, data: Vec<u8>, query: &str) -> Value {
    let r = call(
        addr,
        Method::POST,
        &format!("/v1/uploads{query}"),
        &[],
        data,
    )
    .await;
    assert_eq!(r.status, StatusCode::ACCEPTED, "{}", r.text());
    let id = r.json()["asset_id"].as_str().unwrap().to_string();
    for _ in 0..400 {
        let rec = get(addr, &format!("/v1/uploads/{id}")).await.json();
        if rec["status"] != "Queued" && rec["status"] != "Processing" {
            return rec;
        }
        sleep(Duration::from_millis(25)).await;
    }
    panic!("upload never finished");
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_cannot_open_local_files_or_internal_services() {
    let dir = Dir::new();
    let secret = movie(&dir, "secret.mp4", H264_AAC);
    let (addr, _) = start(config(&dir)).await;
    let internal = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let internal_url = format!("http://{}/x.mp4", internal.local_addr().unwrap());

    let mut file_errors = Vec::new();
    for path in [
        secret.to_str().unwrap(),
        "/etc/passwd",
        "/etc/does-not-exist",
    ] {
        let r = send_json(
            addr,
            Method::POST,
            "/v1/channels/a/mint",
            json!({"url": format!("file://{path}")}),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_GATEWAY);
        file_errors.push(r.text());
    }
    file_errors.dedup();
    assert_eq!(
        file_errors.len(),
        1,
        "errors must not reveal which files exist"
    );

    for url in [
        internal_url.as_str(),
        "http://169.254.169.254/latest/meta-data",
        "http://[::ffff:127.0.0.1]/x",
    ] {
        let r = send_json(
            addr,
            Method::POST,
            "/v1/channels/a/mint",
            json!({"url": url}),
        )
        .await;
        assert!(r.text().contains("not a public address"), "{}", r.text());
    }
    assert!(
        timeout(Duration::from_millis(100), internal.accept())
            .await
            .is_err(),
        "no connection may be attempted"
    );
    let epg = json!([{"program_id": "p", "title": "t", "asset_url": "file:///etc/passwd", "start_gop": 0}]);
    let r = send_json(addr, Method::PUT, "/v1/channels/a/epg", epg).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hung_origin_does_not_freeze_the_server() {
    let dir = Dir::new();
    let (addr, _) = start(OriginConfig {
        allow_private_origins: true,
        ..config(&dir)
    })
    .await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap(); // Accepts, never answers.
    let url = format!("http://{}/a.mp4", silent.local_addr().unwrap());
    let epg = json!([{"program_id": "p", "title": "t", "asset_url": url, "start_gop": 0}]);
    assert_eq!(
        send_json(addr, Method::PUT, "/v1/channels/a/epg", epg)
            .await
            .status,
        StatusCode::OK
    );
    let step = tokio::spawn(async move {
        call(
            addr,
            Method::POST,
            "/v1/channels/a/epg/step",
            &[],
            Body::empty(),
        )
        .await
    });
    sleep(Duration::from_millis(200)).await;

    let t = Instant::now();
    let others = async {
        tokio::join!(
            get(addr, "/v1/channels"),
            get(addr, "/v1/channels/a/telemetry"),
            send_json(
                addr,
                Method::POST,
                "/v1/channels",
                json!({"channel_id": "b"})
            ),
            get(addr, "/v1/channels/b/hls/master.m3u8"),
        )
    };
    let (list, tel, create, _) = timeout(Duration::from_secs(3), others)
        .await
        .expect("server frozen");
    assert_eq!(
        (list.status, tel.status, create.status),
        (StatusCode::OK, StatusCode::OK, StatusCode::CREATED)
    );
    assert!(t.elapsed() < Duration::from_secs(1));
    assert!(!step.is_finished());
    // The step itself gives up instead of holding the channel forever.
    let step = timeout(Duration::from_secs(20), step)
        .await
        .expect("no deadline")
        .unwrap();
    assert_eq!(step.status, StatusCode::BAD_GATEWAY);
}

#[tokio::test(flavor = "multi_thread")]
async fn uploaded_playlists_cannot_pull_in_other_files() {
    let dir = Dir::new();
    let video = movie(&dir, "victim.mp4", H264_AAC);
    let (addr, _) = start(config(&dir)).await;
    std::fs::copy(&video, dir.0.join("storage/victim.mp4")).unwrap();
    let hls = "#EXTM3U\n#EXT-X-TARGETDURATION:9\n#EXTINF:9,\nvictim.mp4\n#EXT-X-ENDLIST\n";
    for evil in ["ffconcat version 1.0\nfile victim.mp4\n", hls] {
        let rec = upload(addr, evil.into(), "?normalize=true").await;
        assert!(rec["status"].get("Failed").is_some(), "{rec}");
    }
    // Real containers still work, and rejected uploads leave nothing on disk.
    let rec = upload(addr, std::fs::read(&video).unwrap(), "?normalize=true").await;
    assert_eq!(rec["status"], "Ready");
    let junk = upload(addr, vec![0x41; 5000], "").await;
    assert!(junk["status"].get("Failed").is_some());
    let mut left: Vec<_> = std::fs::read_dir(dir.0.join("storage"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n != "victim.mp4")
        .collect();
    left.sort();
    let id = rec["asset_id"].as_str().unwrap();
    assert_eq!(
        left,
        [
            format!("{id}.asset.json"),
            format!("{id}.gop.json"),
            format!("{id}.mp4")
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn assets_survive_a_restart_and_can_be_deleted() {
    let dir = Dir::new();
    let video = movie(&dir, "a.mp4", H264_AAC);
    let (addr, _) = start(config(&dir)).await;
    let rec = upload(addr, std::fs::read(video).unwrap(), "?filename=a%0Ab.mp4").await;
    assert_eq!(rec["filename"], "ab.mp4");
    let id = rec["asset_id"].as_str().unwrap().to_string();

    let (addr, _) = start(config(&dir)).await; // Same storage, new process state.
    assert_eq!(get(addr, &format!("/v1/uploads/{id}")).await.json(), rec);
    let seg = get(addr, &format!("/v1/assets/{id}/cmaf/seg/0.m4s")).await;
    assert_eq!(seg.status, StatusCode::OK);
    assert!(seg.headers["cache-control"]
        .to_str()
        .unwrap()
        .contains("immutable"));
    let list = get(addr, "/v1/assets").await.json();
    assert_eq!(list[0]["index_summary"]["gop_count"], 2);
    assert_eq!(list[0]["index_summary"]["gops"], json!([]));

    let path = format!("/v1/assets/{id}");
    assert_eq!(
        call(addr, Method::DELETE, &path, &[], Body::empty())
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(addr, Method::DELETE, &path, &[], Body::empty())
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get(addr, &format!("{path}/cmaf/seg/0.m4s")).await.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(std::fs::read_dir(dir.0.join("storage")).unwrap().count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn token_protects_management_but_not_playback() {
    let dir = Dir::new();
    let (addr, _) = start(OriginConfig {
        api_token: Some("s3cret".into()),
        ..config(&dir)
    })
    .await;
    for bad in [None, Some("Bearer wrong"), Some("s3cret"), Some("Bearer ")] {
        let headers: Vec<_> = bad.map(|v| ("authorization", v)).into_iter().collect();
        for (m, p) in [
            (Method::GET, "/v1/assets"),
            (Method::GET, "/v1/channels"),
            (Method::POST, "/v1/uploads"),
            (Method::DELETE, "/v1/channels/a"),
            (Method::POST, "/v1/channels/a/ingest"),
            (Method::POST, "/v1/channels/a/mint"),
        ] {
            assert_eq!(
                call(addr, m, p, &headers, Body::empty()).await.status,
                StatusCode::UNAUTHORIZED,
                "{p}"
            );
        }
    }
    let ok = call(
        addr,
        Method::GET,
        "/v1/channels",
        &[("authorization", "Bearer s3cret")],
        Body::empty(),
    )
    .await;
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(get(addr, "/healthz").await.status, StatusCode::OK);
    let playback = get(addr, "/v1/channels/a/hls/master.m3u8").await;
    assert_eq!(playback.status, StatusCode::NOT_FOUND);
    assert_eq!(playback.headers["access-control-allow-origin"], "*");
    assert!(!ok.headers.contains_key("access-control-allow-origin"));
}

#[tokio::test(flavor = "multi_thread")]
async fn web_pages_cannot_command_a_local_server_and_channels_are_bounded() {
    let dir = Dir::new();
    let (addr, _) = start(config(&dir)).await;
    let path = "/v1/channels/a/hls/init";
    let evil = [("origin", "https://evil.example")];
    assert_eq!(
        call(addr, Method::PUT, path, &evil, "x").await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(addr, Method::PUT, path, &[("origin", "null")], "x")
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    let own = format!("http://{addr}");
    assert_eq!(
        call(addr, Method::PUT, path, &[("origin", &own)], "x")
            .await
            .status,
        StatusCode::BAD_REQUEST
    );

    let create = |id: String| {
        send_json(
            addr,
            Method::POST,
            "/v1/channels",
            json!({ "channel_id": id }),
        )
    };
    for bad in ["", "a/b", "a\nb", "é"] {
        assert_eq!(create(bad.into()).await.status, StatusCode::BAD_REQUEST);
    }
    for i in 0..3 {
        assert_eq!(create(format!("c{i}")).await.status, StatusCode::CREATED);
    }
    assert_eq!(
        create("one-too-many".into()).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        call(addr, Method::DELETE, "/v1/channels/c0", &[], Body::empty())
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(create("fits-now".into()).await.status, StatusCode::CREATED);
}

fn frame(i: u64, len: usize) -> Vec<u8> {
    let key = i % 30 == 0;
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::Object,
        track_mask: TrackMask::VIDEO.bits() as u8,
        frame_type: if key {
            FrameType::VideoI
        } else {
            FrameType::VideoP
        } as u8,
        flags: ChunkFlags::VIDEO.bits() | if key { ChunkFlags::KEYFRAME.bits() } else { 0 },
        gop_id: 0,
        chunk_index: 0,
        pts_us: i as i64 * 33_333,
        duration_us: 33_333,
        payload_len: len as u32,
    };
    moq::encode_frame(&hdr, &vec![7; len]).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_stalled_viewer_does_not_starve_the_channel() {
    let dir = Dir::new();
    let (addr, state) = start(config(&dir)).await;
    state.get_or_create_channel("tv").await.unwrap();
    // Asks for the stream, then never reads it.
    let mut stalled = TcpStream::connect(addr).await.unwrap();
    stalled
        .write_all(b"GET /v1/channels/tv/stream HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    sleep(Duration::from_millis(200)).await;

    let wire: Vec<u8> = (0..400).flat_map(|i| frame(i, 50_000)).collect(); // 5x the cache.
    let r = call(addr, Method::POST, "/v1/channels/tv/ingest", &[], wire).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["arena_drops"], 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_and_slow_headers_have_deadlines() {
    let dir = Dir::new();
    let state = OriginState::with_config(config(&dir)).unwrap();
    state.get_or_create_channel("tv").await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let limits = ServerLimits {
        max_connections: 2,
        header_timeout: Duration::from_millis(300),
        drain_timeout: Duration::from_millis(300),
    };
    let server = tokio::spawn(serve(listener, build_router(state), limits, async {
        let _ = stopped.await;
    }));

    // Two clients dribbling headers fill every slot; the deadline frees them.
    let mut slow = Vec::new();
    for _ in 0..2 {
        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET / HTTP/1.1\r\nX-").await.unwrap();
        slow.push(c);
    }
    let r = timeout(Duration::from_secs(3), get(addr, "/healthz"))
        .await
        .expect("slots never freed");
    assert_eq!(r.status, StatusCode::OK);

    let mut viewer = TcpStream::connect(addr).await.unwrap();
    viewer
        .write_all(b"GET /v1/channels/tv/stream HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let mut first = [0u8; 1];
    viewer.read_exact(&mut first).await.unwrap();
    stop.send(()).unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .expect("shutdown hangs on a live viewer")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn master_playlist_advertises_real_codecs_and_peak_bandwidth() {
    let dir = Dir::new();
    let (addr, _) = start(config(&dir)).await;
    let hevc = &[
        "-c:v",
        "libx265",
        "-x265-params",
        "log-level=error:keyint=15",
        "-tag:v",
        "hvc1",
        "-c:a",
        "ac3",
    ][..];
    for (name, codecs, want) in [
        ("h264.mp4", H264_AAC, ["avc1.", "mp4a.40.2"]),
        ("hevc.mp4", hevc, ["hvc1.", "ac-3"]),
    ] {
        let path = movie(&dir, name, codecs);
        let id = upload(addr, std::fs::read(&path).unwrap(), "").await["asset_id"]
            .as_str()
            .unwrap()
            .to_string();
        let m = get(addr, &format!("/v1/assets/{id}/cmaf/master.m3u8"))
            .await
            .text();
        let attr = |k: &str| m.split(k).nth(1).map(|s| s.to_string()).unwrap();
        let advertised = attr("CODECS=\"");
        let advertised = advertised.split('"').next().unwrap();
        let parts: Vec<_> = advertised.split(',').collect();
        assert!(parts[0].starts_with(want[0]) && parts[1] == want[1], "{m}");
        let index = ott_origin::mp4::parse_mp4_bytes(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            parts[0],
            ott_origin::manifest::codec_string(&index.video.unwrap().stsd_body).unwrap()
        );

        let bandwidth: f64 = attr("BANDWIDTH=")
            .split(',')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut peak = 0.0;
        for track in ["video", "audio"] {
            let list = get(
                addr,
                &format!("/v1/assets/{id}/cmaf/playlist.m3u8?track={track}"),
            )
            .await
            .text();
            let secs: Vec<f64> = list
                .lines()
                .filter_map(|l| {
                    l.strip_prefix("#EXTINF:")?
                        .trim_end_matches(',')
                        .parse()
                        .ok()
                })
                .collect();
            let mut worst = 0.0f64;
            for (g, s) in secs.iter().enumerate() {
                let seg = get(
                    addr,
                    &format!("/v1/assets/{id}/cmaf/seg/{g}.m4s?track={track}"),
                )
                .await;
                worst = worst.max(seg.body.len() as f64 * 8.0 / s);
            }
            peak += worst;
        }
        assert!(
            bandwidth > peak * 0.8,
            "BANDWIDTH {bandwidth} understates real peak {peak}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn moq_viewers_leave_cleanly_and_cannot_create_or_control_channels() {
    use ott_origin::{moq_server, tls};
    let dir = Dir::new();
    let (_, state) = start(OriginConfig {
        max_clients: 1,
        ..config(&dir)
    })
    .await;
    let ch = state.get_or_create_channel("tv").await.unwrap();
    let (cert, key, ca) = tls::generate_ephemeral_ca_and_leaf().unwrap();
    let local = "127.0.0.1:0".parse().unwrap();
    let server =
        quinn::Endpoint::server(tls::build_server_config(cert, key).unwrap(), local).unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(moq_server::serve_moq_endpoint(
        server,
        state.clone(),
        "default".into(),
    ));
    let mut client = quinn::Endpoint::client(local).unwrap();
    client.set_default_client_config(
        tls::build_pinned_client_config_with_window(ca, Some(16_384)).unwrap(),
    );

    let join = |channel: &'static str| {
        let client = client.clone();
        async move {
            let conn = client.connect(addr, "localhost").unwrap().await.unwrap();
            let (mut tx, mut rx) = conn.open_bi().await.unwrap();
            let hello = moq::MoqClientHello {
                client_id: 1,
                track_mask: TrackMask::ALL,
                start_offset_us: 0,
            };
            let mut wire = moq_server::encode_channel_selector(channel).unwrap();
            wire.extend(moq::encode_client_hello(&hello).unwrap());
            wire.extend(moq::encode_control_rate(-4.0).unwrap());
            wire.extend(moq::encode_control_rate(f32::NAN).unwrap());
            wire.extend(moq::encode_telemetry_request().unwrap());
            tx.write_all(&wire).await.unwrap();
            let mut buf = [0u8; 1];
            let answered = timeout(Duration::from_secs(3), rx.read_exact(&mut buf)).await;
            (conn, tx, rx, matches!(answered, Ok(Ok(()))))
        }
    };
    assert!(!join("invented").await.3);
    assert!(
        state.get_channel("invented").await.is_none(),
        "viewers must not allocate channels"
    );

    // The engine only acts on rate changes once it is playing.
    ch.engine
        .update_network_metrics(streamcore::NetMetrics {
            packet_loss_rate: 0.0,
            jitter_ms: 0.0,
            buffer_level_ms: 1000.0,
            now_us: 0,
            network_restored: false,
        })
        .unwrap();
    let before = ch.engine.fsm_state();
    // One client slot and no new media: each departure must free it without waiting for a frame.
    for _ in 0..3 {
        let (conn, _tx, _rx, ok) = join("tv").await;
        assert!(ok, "slot of the previous viewer was never released");
        assert_eq!(
            ch.engine.fsm_state(),
            before,
            "a viewer changed shared playback state"
        );
        assert_eq!(ch.engine.telemetry().unwrap().current_rate, 1.0);
        conn.close(0u32.into(), b"bye");
        sleep(Duration::from_millis(100)).await;
    }

    // A viewer that reads nothing gets old GOPs reset, not queued without limit.
    let (conn, _tx, _rx, ok) = join("tv").await;
    assert!(ok);
    for g in 0..40i64 {
        ch.engine
            .publish_chunk(
                ChunkDesc::video_i(g * 1_000_000, 1_000_000),
                &vec![1; 100_000],
            )
            .unwrap();
        sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(200)).await;
    let (mut reset, mut held) = (0, 0);
    while let Ok(Ok(mut s)) = timeout(Duration::from_millis(200), conn.accept_uni()).await {
        // The newest GOP is still being produced, so its stream has no end yet.
        match timeout(Duration::from_millis(300), s.read_to_end(1 << 20)).await {
            Ok(Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(_)))) => reset += 1,
            _ => held += 1,
        }
    }
    assert!(
        held <= 8 && reset >= 30,
        "{held} streams still held, {reset} reset"
    );
}
