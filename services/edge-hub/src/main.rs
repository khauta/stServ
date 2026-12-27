mod tls;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use streamcore::moq::{
    self, MoqClientHello, MoqMsgType, MoqObjectHeader, MoqTelemetry, MOQ_HEADER_BYTES,
    MOQ_MAX_PAYLOAD_BYTES, MOQ_TRAILER_BYTES,
};
use streamcore::{ChunkDesc, Engine, EngineConfig, TrackMask};
use tokio::sync::Mutex;
use tokio_stream::StreamExt;
use tracing::{info, warn};

#[derive(Parser)]
#[command(name = "edge-hub", about = "StreamCore multiplexed A/V QUIC/MoQ edge hub")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the standalone QUIC/MoQ multiplexed A/V hub server.
    Serve {
        #[arg(long, default_value = "127.0.0.1:4433")]
        bind: SocketAddr,
        #[arg(long)]
        cert_der: Option<PathBuf>,
        #[arg(long)]
        key_der: Option<PathBuf>,
        #[arg(long, default_value_t = 128)]
        cache_mib: usize,
        #[arg(long, default_value_t = 32)]
        max_clients: u32,
        #[arg(long, default_value_t = 180)]
        audio_latency_ms: i64,
    },
    /// Run a self-contained loopback QUIC/MoQ benchmark (25+ concurrent clients).
    Bench {
        #[arg(long, default_value_t = 28)]
        clients: usize,
        #[arg(long, default_value_t = 6)]
        gops: u64,
        #[arg(long, default_value_t = 2)]
        rewind_clients: usize,
        #[arg(long, default_value_t = 180)]
        audio_latency_ms: i64,
    },
}

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const STALL_TIMEOUT: Duration = Duration::from_secs(5);

fn fill_deterministic_payload(len: usize, gop_id: u64, chunk_seq: u64, is_audio: bool) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let tag: u8 = if is_audio { 0xA5 } else { 0x5A };
    for (i, b) in out.iter_mut().enumerate() {
        *b = tag ^ ((gop_id as u8).wrapping_mul(31)) ^ ((chunk_seq as u8).wrapping_mul(17)) ^ (i as u8);
    }
    out
}

fn verify_deterministic_payload(
    payload: &[u8],
    gop_id: u64,
    is_audio: bool,
) -> bool {
    if payload.is_empty() {
        return false;
    }
    let expected_tag: u8 = if is_audio { 0xA5 } else { 0x5A };
    let seq_guess = (payload[0] ^ expected_tag ^ ((gop_id as u8).wrapping_mul(31)))
        .wrapping_mul(241); // 17 * 241 ≡ 1 (mod 256)
    let expected = fill_deterministic_payload(payload.len(), gop_id, u64::from(seq_guess), is_audio);
    payload == expected.as_slice()
}

async fn read_moq_frame(
    recv: &mut quinn::RecvStream,
) -> Result<Option<(MoqObjectHeader, Vec<u8>)>> {
    let mut hdr_buf = [0u8; MOQ_HEADER_BYTES];
    match recv.read_exact(&mut hdr_buf).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let payload_len = u32::from_be_bytes(hdr_buf[40..44].try_into().unwrap()) as usize;
    if payload_len > MOQ_MAX_PAYLOAD_BYTES {
        bail!("MoQ frame payload exceeds safety cap: {payload_len}");
    }
    let mut full = Vec::with_capacity(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES);
    full.extend_from_slice(&hdr_buf);
    full.resize(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES, 0);
    recv.read_exact(&mut full[MOQ_HEADER_BYTES..]).await?;
    let (hdr, payload, _) = moq::decode_frame(&full).context("invalid MoQ frame or CRC-32C")?;
    Ok(Some((hdr, payload.to_vec())))
}

async fn handle_client_connection(
    conn: quinn::Connection,
    engine: Engine,
    connected_counter: Arc<AtomicU64>,
    client_rtts_us: Arc<Mutex<HashMap<u32, u32>>>,
) -> Result<()> {
    // 1. Accept bidirectional control stream and decode ClientHello.
    let setup = async {
        let (send, mut recv) = conn
            .accept_bi()
            .await
            .context("failed to accept control stream")?;
        let hello = read_moq_frame(&mut recv)
            .await?
            .context("client closed control stream before ClientHello")?;
        anyhow::Ok((send, recv, hello))
    };
    let (mut ctrl_send, mut ctrl_recv, (hello_hdr, hello_payload)) =
        tokio::time::timeout(HELLO_TIMEOUT, setup)
            .await
            .context("client did not complete its hello in time")??;
    if hello_hdr.msg_type != MoqMsgType::ClientHello {
        bail!("expected ClientHello, got {:?}", hello_hdr.msg_type);
    }
    let hello = moq::decode_client_hello(&hello_payload)?;
    let mut sub = engine
        .subscribe(hello.track_mask, hello.start_offset_us)
        .context("router subscribe failed")?;
    let cid = sub.client_id();
    connected_counter.fetch_add(1, Ordering::Relaxed);

    // 2. Spawn control command handler (set_rate, seek_pts, telemetry request).
    let ctrl_engine = engine.clone();
    let ctrl_conn = conn.clone();
    let ctrl_rtts = Arc::clone(&client_rtts_us);
    let ctrl_task = tokio::spawn(async move {
        loop {
            match read_moq_frame(&mut ctrl_recv).await {
                Ok(Some((hdr, payload))) => match hdr.msg_type {
                    MoqMsgType::ControlRate => {
                        if let Ok(rate) = moq::decode_control_rate(&payload) {
                            let _ = ctrl_engine.set_rate(rate);
                        }
                    }
                    MoqMsgType::ControlSeek => {
                        if let Ok(target) = moq::decode_control_seek(&payload) {
                            let _ = ctrl_engine.seek_pts(target);
                        }
                    }
                    MoqMsgType::TelemetryRequest => {
                        let rtt_us = ctrl_conn.rtt().as_micros() as u32;
                        ctrl_rtts.lock().await.insert(cid, rtt_us);
                        if let Ok(tel) = ctrl_engine.telemetry() {
                            let pkt = MoqTelemetry {
                                fsm_state: tel.fsm_state as u8,
                                live_gops: tel.live_gops as u32,
                                dropped_b_frames: tel.dropped_b_frames,
                                dropped_p_frames: tel.dropped_p_frames,
                                dropped_audio_frames: tel.dropped_audio_frames,
                                client_rtt_us: rtt_us,
                                audio_out_latency_us: tel.audio_output_latency_us,
                            };
                            if let Ok(wire) = moq::encode_telemetry(&pkt) {
                                if ctrl_send.write_all(&wire).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    _ => {}
                },
                Ok(None) | Err(_) => break,
            }
        }
        let _ = ctrl_send.finish();
    });

    // 3. Zero-copy MoQ GOP-per-stream egress loop:
    //    Audio and Video ride independent unidirectional QUIC streams per GOP
    //    so video packet loss never stalls audio or subsequent GOPs.
    let mut active_audio: Option<(u64, quinn::SendStream)> = None;
    let mut active_video: Option<(u64, quinn::SendStream)> = None;

    loop {
        // Without this, a viewer leaving a quiet channel would keep its slot.
        let chunk = tokio::select! {
            _ = conn.closed() => break,
            chunk = sub.next() => match chunk {
                Some(c) => c,
                None => break,
            },
        };
        let hdr = chunk.to_moq_header();
        let frame_bytes = moq::encode_frame(&hdr, &chunk)?;
        let is_audio = chunk.is_audio();
        let gop_id = chunk.gop_id();
        // Drop the ChunkGuard immediately after encoding to release arena pins promptly.
        drop(chunk);

        let slot = if is_audio {
            &mut active_audio
        } else {
            &mut active_video
        };

        let need_new_stream = match slot {
            Some((open_gop, _)) => *open_gop != gop_id,
            None => true,
        };
        if need_new_stream {
            if let Some((_, mut old_stream)) = slot.take() {
                let _ = old_stream.finish();
            }
            let new_stream = match tokio::time::timeout(STALL_TIMEOUT, conn.open_uni()).await {
                Ok(Ok(s)) => s,
                _ => break,
            };
            *slot = Some((gop_id, new_stream));
        }

        if let Some((_, stream)) = slot.as_mut() {
            // A viewer that stops reading must not keep media pinned in the arena.
            let sent = tokio::time::timeout(STALL_TIMEOUT, stream.write_all(&frame_bytes)).await;
            if !matches!(sent, Ok(Ok(()))) {
                break;
            }
        }
    }

    if let Some((_, mut s)) = active_audio.take() {
        let _ = s.finish();
    }
    if let Some((_, mut s)) = active_video.take() {
        let _ = s.finish();
    }
    ctrl_task.abort();
    client_rtts_us.lock().await.remove(&cid);
    Ok(())
}

async fn run_serve(
    bind: SocketAddr,
    cert_der: Option<PathBuf>,
    key_der: Option<PathBuf>,
    cache_mib: usize,
    max_clients: u32,
    audio_latency_ms: i64,
) -> Result<()> {
    let (cert, key) = match (cert_der, key_der) {
        (Some(c), Some(k)) => tls::load_der_cert_and_key(&c, &k)?,
        (None, None) => {
            info!("generating ephemeral self-signed ECDSA P-256 certificate via openssl");
            tls::generate_ephemeral_self_signed()?
        }
        _ => bail!("specify both --cert-der and --key-der, or neither"),
    };

    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = cache_mib * 1024 * 1024;
    cfg.max_clients = max_clients;
    cfg.client_queue_depth = 256;
    cfg.audio_ring_frames = 8192;
    let engine = Engine::new(&cfg)?;
    engine.set_audio_output_latency_us(audio_latency_ms * 1000)?;
    engine.start(0)?;

    let server_cfg = tls::build_server_config(cert, key)?;
    let endpoint = quinn::Endpoint::server(server_cfg, bind)?;
    info!("StreamCore edge-hub listening on quic://{}", endpoint.local_addr()?);

    // Local RT-style audio consumer task draining the lock-free SPSC ring.
    let audio_stop = Arc::new(AtomicBool::new(false));
    let audio_stop_tx = Arc::clone(&audio_stop);
    let audio_engine = engine.clone();
    let audio_task = tokio::spawn(async move {
        let mut pcm = [0.0f32; 480 * 2];
        let mut interval = tokio::time::interval(Duration::from_millis(10));
        while !audio_stop_tx.load(Ordering::Relaxed) {
            interval.tick().await;
            let _ = audio_engine.read_audio_pcm(&mut pcm, 2);
        }
    });

    // Synthetic broadcast ingest source (10 fps video + 50 fps audio frames).
    let ingest_stop = Arc::new(AtomicBool::new(false));
    let ingest_stop_tx = Arc::clone(&ingest_stop);
    let ingest_engine = engine.clone();
    let ingest_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(20));
        let mut tick = 0u64;
        let pcm = [0.1f32; 480 * 2];
        while !ingest_stop_tx.load(Ordering::Relaxed) {
            interval.tick().await;
            let pts_us = (tick as i64) * 20_000;
            let gop_id = tick / 25;
            let audio_payload = fill_deterministic_payload(160, gop_id, tick, true);
            let _ = ingest_engine.publish_chunk(ChunkDesc::audio(pts_us, 20_000), &audio_payload);
            let _ = ingest_engine.write_audio_pcm(&pcm, 2);

            if tick % 5 == 0 {
                let video_payload = fill_deterministic_payload(
                    if tick % 25 == 0 { 4096 } else { 1024 },
                    gop_id,
                    tick,
                    false,
                );
                let desc = if tick % 25 == 0 {
                    ChunkDesc::video_i(pts_us, 100_000)
                } else if tick % 10 == 0 {
                    ChunkDesc::video_b(pts_us, 100_000)
                } else {
                    ChunkDesc::video_p(pts_us, 100_000)
                };
                let _ = ingest_engine.publish_chunk(desc, &video_payload);
            }
            tick += 1;
        }
    });

    let connected = Arc::new(AtomicU64::new(0));
    let rtts = Arc::new(Mutex::new(HashMap::new()));

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("shutting down edge-hub");
                break;
            }
            incoming = endpoint.accept() => {
                let Some(inc) = incoming else { break };
                let eng = engine.clone();
                let cnt = Arc::clone(&connected);
                let rt = Arc::clone(&rtts);
                tokio::spawn(async move {
                    match inc.await {
                        Ok(conn) => {
                            if let Err(e) = handle_client_connection(conn, eng, cnt, rt).await {
                                warn!("client ended: {e:#}");
                            }
                        }
                        Err(e) => warn!("incoming QUIC handshake failed: {e}"),
                    }
                });
            }
        }
    }

    ingest_stop.store(true, Ordering::Relaxed);
    audio_stop.store(true, Ordering::Relaxed);
    ingest_task.abort();
    audio_task.abort();
    endpoint.close(0u32.into(), b"shutdown");
    Ok(())
}

#[derive(Debug)]
struct ClientOutcome {
    client_id: u32,
    mask: TrackMask,
    is_rewind: bool,
    audio_chunks: u64,
    video_chunks: u64,
    corrupted: u64,
    distinct_gops: usize,
    telemetry_ok: bool,
}

async fn run_bench(
    clients: usize,
    gops: u64,
    rewind_clients: usize,
    audio_latency_ms: i64,
) -> Result<()> {
    if clients == 0 || rewind_clients > clients {
        bail!("invalid bench arguments: clients={clients}, rewind_clients={rewind_clients}");
    }

    let t0 = Instant::now();
    let (cert, key, ca_cert) = tls::generate_ephemeral_ca_and_leaf()?;
    let client_cfg = tls::build_pinned_client_config(ca_cert)?;
    let server_cfg = tls::build_server_config(cert, key)?;

    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 16 * 1024 * 1024;
    cfg.max_clients = (clients + 8) as u32;
    cfg.client_queue_depth = 512;
    cfg.audio_ring_frames = 8192;
    cfg.target_latency_ms = 80;
    cfg.low_watermark_ms = 20;
    let engine = Engine::new(&cfg)?;
    engine.set_audio_output_latency_us(audio_latency_ms * 1000)?;
    engine.start(0)?;
    engine.update_network_metrics(streamcore::NetMetrics {
        buffer_level_ms: 120.0,
        now_us: 50_000,
        ..Default::default()
    })?;

    // Pre-populate 3 historical GOPs so rewind clients prove real cache replay.
    const PRE_GOPS: u64 = 3;
    const AUDIO_PER_GOP: usize = 4;
    const VIDEO_PER_GOP: usize = 5; // 1 I + 2 P + 2 B
    let mut seq = 0u64;
    for g in 0..PRE_GOPS {
        let base_pts = (g as i64) * 1_000_000;
        let idr = fill_deterministic_payload(2048, g, seq, false);
        engine.ingest_chunk(ChunkDesc::video_i(base_pts, 200_000), &idr)?;
        seq += 1;
        for a in 0..AUDIO_PER_GOP {
            let ap = fill_deterministic_payload(160, g, seq, true);
            engine.ingest_chunk(ChunkDesc::audio(base_pts + (a as i64) * 200_000, 200_000), &ap)?;
            seq += 1;
        }
        for v in 1..VIDEO_PER_GOP {
            let vp = fill_deterministic_payload(512, g, seq, false);
            let d = if v % 2 == 0 {
                ChunkDesc::video_b(base_pts + (v as i64) * 200_000, 200_000)
            } else {
                ChunkDesc::video_p(base_pts + (v as i64) * 200_000, 200_000)
            };
            engine.ingest_chunk(d, &vp)?;
            seq += 1;
        }
    }

    let server_ep = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap())?;
    let server_addr = server_ep.local_addr()?;
    let connected = Arc::new(AtomicU64::new(0));
    let rtts = Arc::new(Mutex::new(HashMap::new()));

    let srv_engine = engine.clone();
    let srv_connected = Arc::clone(&connected);
    let srv_rtts = Arc::clone(&rtts);
    let srv_ep = server_ep.clone();
    let accept_task = tokio::spawn(async move {
        while let Some(inc) = srv_ep.accept().await {
            let eng = srv_engine.clone();
            let cnt = Arc::clone(&srv_connected);
            let rt = Arc::clone(&srv_rtts);
            tokio::spawn(async move {
                match inc.await {
                    Ok(conn) => {
                        if let Err(e) = handle_client_connection(conn, eng, cnt, rt).await {
                            warn!("bench server client handler failed: {e:#}");
                        }
                    }
                    Err(e) => warn!("bench server QUIC accept failed: {e:#}"),
                }
            });
        }
    });

    // Spawn `clients` real QUIC client connections with mixed track masks.
    let mut client_tasks = Vec::with_capacity(clients);
    for idx in 0..clients {
        let is_rewind = idx < rewind_clients;
        let mask = if is_rewind {
            TrackMask::ALL
        } else {
            match idx % 3 {
                0 => TrackMask::AUDIO,
                1 => TrackMask::VIDEO,
                _ => TrackMask::ALL,
            }
        };
        let start_offset_us = if is_rewind { -2_000_000i64 } else { 0i64 };
        let expected_gops = gops + if is_rewind { 2 } else { 0 };
        let expected_audio = if mask.contains(TrackMask::AUDIO) {
            (expected_gops as usize) * AUDIO_PER_GOP
        } else {
            0
        };
        let expected_video = if mask.contains(TrackMask::VIDEO) {
            (expected_gops as usize) * VIDEO_PER_GOP
        } else {
            0
        };
        let c_cfg = client_cfg.clone();

        client_tasks.push(tokio::spawn(async move {
            let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap())?;
            ep.set_default_client_config(c_cfg);
            let conn = ep.connect(server_addr, "localhost")?.await?;

            // Send ClientHello on bidirectional control stream.
            let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?;
            let hello = moq::encode_client_hello(&MoqClientHello {
                client_id: idx as u32,
                track_mask: mask,
                start_offset_us,
            })?;
            ctrl_send.write_all(&hello).await?;

            // Client 0 also exercises live TelemetryRequest over QUIC control stream.
            let mut telemetry_ok = idx != 0;
            if idx == 0 {
                let req = moq::encode_telemetry_request()?;
                ctrl_send.write_all(&req).await?;
                if let Ok(Some((thdr, tpay))) = read_moq_frame(&mut ctrl_recv).await {
                    if thdr.msg_type == MoqMsgType::Telemetry {
                        let tel = moq::decode_telemetry(&tpay)?;
                        telemetry_ok = tel.audio_out_latency_us == audio_latency_ms * 1000
                            && tel.dropped_audio_frames == 0;
                    }
                }
            }

            let target_total = expected_audio + expected_video;
            let mut audio_seen = 0u64;
            let mut video_seen = 0u64;
            let mut corrupted = 0u64;
            let mut gop_set = std::collections::HashSet::new();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(bool, u64, bool)>();

            let recv_conn = conn.clone();
            let reader_loop = tokio::spawn(async move {
                loop {
                    let mut uni = match recv_conn.accept_uni().await {
                        Ok(u) => u,
                        Err(_) => break,
                    };
                    let tx_s = tx.clone();
                    tokio::spawn(async move {
                        while let Ok(Some((hdr, payload))) = read_moq_frame(&mut uni).await {
                            let is_audio = hdr.is_audio();
                            let ok = verify_deterministic_payload(&payload, hdr.gop_id, is_audio);
                            let _ = tx_s.send((is_audio, hdr.gop_id, ok));
                        }
                    });
                }
            });

            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while (audio_seen + video_seen) < target_total as u64 {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some((is_audio, gop_id, ok))) => {
                        if !ok {
                            corrupted += 1;
                        }
                        if is_audio {
                            audio_seen += 1;
                        } else {
                            video_seen += 1;
                        }
                        gop_set.insert(gop_id);
                    }
                    _ => break,
                }
            }

            reader_loop.abort();
            let _ = ctrl_send.finish();
            conn.close(0u32.into(), b"done");
            ep.wait_idle().await;

            Ok::<ClientOutcome, anyhow::Error>(ClientOutcome {
                client_id: idx as u32,
                mask,
                is_rewind,
                audio_chunks: audio_seen,
                video_chunks: video_seen,
                corrupted,
                distinct_gops: gop_set.len(),
                telemetry_ok,
            })
        }));
    }

    // Wait until all real QUIC clients complete ClientHello + router subscribe.
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while connected.load(Ordering::Relaxed) < clients as u64 {
        if let Some(failed) = client_tasks.iter().position(|t| t.is_finished()) {
            let res = client_tasks.remove(failed).await?;
            match res {
                Ok(out) => bail!("client {} exited early before all connected: {out:?}", out.client_id),
                Err(e) => bail!("client failed during handshake: {e:#}"),
            }
        }
        if Instant::now() > wait_deadline {
            bail!(
                "timed out waiting for clients: {}/{}",
                connected.load(Ordering::Relaxed),
                clients
            );
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Local RT-style Bluetooth audio sink draining lock-free SPSC PCM ring.
    let pcm_in = [0.2f32; 480 * 2];
    let mut pcm_out = [0.0f32; 480 * 2];
    let mut local_pcm_frames = 0usize;

    // Publish `gops` live GOPs once into the arena -> zero-copy fan-out to all clients!
    for rel_g in 0..gops {
        let g = PRE_GOPS + rel_g;
        let base_pts = (g as i64) * 1_000_000;
        let idr = fill_deterministic_payload(2048, g, seq, false);
        engine.publish_chunk(ChunkDesc::video_i(base_pts, 200_000), &idr)?;
        seq += 1;

        for a in 0..AUDIO_PER_GOP {
            let ap = fill_deterministic_payload(160, g, seq, true);
            engine.publish_chunk(ChunkDesc::audio(base_pts + (a as i64) * 200_000, 200_000), &ap)?;
            seq += 1;
            let _ = engine.write_audio_pcm(&pcm_in, 2);
            local_pcm_frames += engine.read_audio_pcm(&mut pcm_out, 2);
        }
        for v in 1..VIDEO_PER_GOP {
            let vp = fill_deterministic_payload(512, g, seq, false);
            let d = if v % 2 == 0 {
                ChunkDesc::video_b(base_pts + (v as i64) * 200_000, 200_000)
            } else {
                ChunkDesc::video_p(base_pts + (v as i64) * 200_000, 200_000)
            };
            engine.publish_chunk(d, &vp)?;
            seq += 1;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Exercise live scrub control directly on the engine.
    engine.set_rate(-2.0)?;
    assert!(matches!(engine.fsm_state(), streamcore::FsmState::ScrubBackward));
    engine.set_rate(1.0)?;
    assert!(matches!(engine.fsm_state(), streamcore::FsmState::PlayForward));

    let mut total_audio_rx = 0u64;
    let mut total_video_rx = 0u64;
    let mut total_corrupted = 0u64;
    for t in client_tasks {
        let out = t.await??;
        let expected_gops = gops + if out.is_rewind { 2 } else { 0 };
        let exp_a = if out.mask.contains(TrackMask::AUDIO) {
            expected_gops * (AUDIO_PER_GOP as u64)
        } else {
            0
        };
        let exp_v = if out.mask.contains(TrackMask::VIDEO) {
            expected_gops * (VIDEO_PER_GOP as u64)
        } else {
            0
        };
        if out.audio_chunks != exp_a
            || out.video_chunks != exp_v
            || out.corrupted != 0
            || !out.telemetry_ok
        {
            bail!(
                "client {} mismatch: mask={:?} rewind={} got=(a:{}, v:{}) exp=(a:{}, v:{}) corrupt={} gops={} tel_ok={}",
                out.client_id,
                out.mask,
                out.is_rewind,
                out.audio_chunks,
                out.video_chunks,
                exp_a,
                exp_v,
                out.corrupted,
                out.distinct_gops,
                out.telemetry_ok
            );
        }
        total_audio_rx += out.audio_chunks;
        total_video_rx += out.video_chunks;
        total_corrupted += out.corrupted;
    }

    let tel = engine.telemetry()?;
    accept_task.abort();
    server_ep.close(0u32.into(), b"bench done");

    println!(
        "PASS: edge-hub QUIC/MoQ bench | clients={} (rewind={}) | gops={} | audio_rx={} | video_rx={} | corrupted={} | local_pcm_frames={} | audio_underruns={} | dropped_audio={} | d_out_us={} | elapsed_ms={}",
        clients,
        rewind_clients,
        gops,
        total_audio_rx,
        total_video_rx,
        total_corrupted,
        local_pcm_frames,
        tel.audio_underruns,
        tel.dropped_audio_frames,
        tel.local_video_offset_us,
        t0.elapsed().as_millis(),
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match Cli::parse().cmd {
        Cmd::Serve {
            bind,
            cert_der,
            key_der,
            cache_mib,
            max_clients,
            audio_latency_ms,
        } => {
            run_serve(
                bind,
                cert_der,
                key_der,
                cache_mib,
                max_clients,
                audio_latency_ms,
            )
            .await
        }
        Cmd::Bench {
            clients,
            gops,
            rewind_clients,
            audio_latency_ms,
        } => run_bench(clients, gops, rewind_clients, audio_latency_ms).await,
    }
}
