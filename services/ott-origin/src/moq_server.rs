//! Media over QUIC (MoQ) server for `ott-origin` using independent
//! unidirectional QUIC streams per `(gop_id, is_audio)` tuple.
//!
//! Head-of-line blocking immunity:
//! - Every audio GOP and every video GOP gets its own `quinn::SendStream`.
//! - Audio streams run at QUIC priority `10`; video streams run at priority `0`.
//! - Each GOP stream owns a writer task fed by a bounded queue that is never waited
//!   on, so a stream stalled by QUIC flow control delays nothing else.
//! - A viewer that falls behind loses whole GOPs: after a lost reference frame the
//!   rest of that GOP is skipped, and the oldest unfinished streams are reset.
//! - Zero EBR read guards are ever held across `.await` points: frames are
//!   copied/encoded from owned `ChunkGuard`s and dropped immediately.
//!
//! Note: Browser HTTP/3 WebTransport (`h3` Extended `CONNECT :protocol=webtransport`)
//! uses the same independent-GOP-stream model and can layer on top when `h3` is added.

use crate::channel_hub::OriginState;
use anyhow::{bail, Context, Result};
use streamcore::moq::{
    self, MoqMsgType, MoqObjectHeader, MoqTelemetry, MOQ_HEADER_BYTES, MOQ_TRAILER_BYTES,
};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use streamcore::{Engine, FrameType, Subscription};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_stream::StreamExt;
use tracing::warn;

pub const AUDIO_STREAM_PRIORITY: i32 = 10;
pub const VIDEO_STREAM_PRIORITY: i32 = 0;
pub const CHANNEL_HEADER_MAGIC: &[u8; 4] = b"CHID";
const AUDIO_QUEUE_CAP: usize = 64;
const VIDEO_QUEUE_CAP: usize = 32;
/// Unfinished GOP streams kept per track before the oldest is reset.
const MAX_OPEN_GOPS: usize = 8;
const MAX_CONNECTIONS: usize = 4096;
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// Application error code on streams abandoned because the viewer fell behind.
const STALE_GOP_ERROR: u32 = 1;
/// Control messages are tiny; media only ever flows from server to viewer.
const MAX_CONTROL_PAYLOAD: usize = 1024;

/// Optional `"CHID" + u16_be(len) + utf8(channel_id)` preamble sent before `ClientHello`.
pub fn encode_channel_selector(channel_id: &str) -> Result<Vec<u8>> {
    let len = u16::try_from(channel_id.len()).context("channel_id too long")?;
    let mut out = Vec::with_capacity(6 + channel_id.len());
    out.extend_from_slice(CHANNEL_HEADER_MAGIC);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(channel_id.as_bytes());
    Ok(out)
}

async fn read_moq_frame_from_buf_first(
    recv: &mut quinn::RecvStream,
    prefix4: Option<[u8; 4]>,
) -> Result<Option<(MoqObjectHeader, Vec<u8>)>> {
    let mut hdr_buf = [0u8; MOQ_HEADER_BYTES];
    match prefix4 {
        Some(p) => {
            hdr_buf[..4].copy_from_slice(&p);
            recv.read_exact(&mut hdr_buf[4..]).await?;
        }
        None => match recv.read_exact(&mut hdr_buf).await {
            Ok(()) => {}
            Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(None),
            Err(e) => return Err(e.into()),
        },
    }
    let payload_len = u32::from_be_bytes(hdr_buf[40..44].try_into().unwrap()) as usize;
    if payload_len > MAX_CONTROL_PAYLOAD {
        bail!("MoQ control payload exceeds safety cap: {payload_len}");
    }
    let mut full = Vec::with_capacity(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES);
    full.extend_from_slice(&hdr_buf);
    full.resize(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES, 0);
    recv.read_exact(&mut full[MOQ_HEADER_BYTES..]).await?;
    let (hdr, payload, _) = moq::decode_frame(&full).context("invalid MoQ frame or CRC-32C")?;
    Ok(Some((hdr, payload.to_vec())))
}

/// Sending side of one GOP's stream.
struct GopWriter {
    gop_id: u64,
    /// `None` once the GOP is complete, or lost a frame its later frames depend on.
    /// Frames already queued are still sent, then the stream ends.
    frames: Option<mpsc::Sender<Vec<u8>>>,
    /// Abandons the stream; closed when the writer task has ended.
    reset: oneshot::Sender<()>,
}

/// GOP streams of one kind for one viewer: the current one plus unfinished older ones.
struct Lane {
    conn: quinn::Connection,
    priority: i32,
    queue: usize,
    streams: VecDeque<GopWriter>,
}

impl Lane {
    fn new(conn: &quinn::Connection, priority: i32, queue: usize) -> Self {
        Self {
            conn: conn.clone(),
            priority,
            queue,
            streams: VecDeque::new(),
        }
    }

    fn send(&mut self, gop_id: u64, frame: Vec<u8>, droppable: bool) {
        if self.streams.back().is_none_or(|w| w.gop_id != gop_id) {
            self.open(gop_id);
        }
        let Some(w) = self.streams.back_mut() else { return };
        // Never wait: a stalled stream must not delay other GOPs or the other track.
        let lost = w.frames.as_ref().is_some_and(|f| f.try_send(frame).is_err());
        if lost && !droppable {
            w.frames = None;
        }
    }

    fn open(&mut self, gop_id: u64) {
        self.streams.retain(|w| !w.reset.is_closed());
        // A viewer that stops reading would otherwise collect stalled GOPs without
        // limit. Media this old is useless to a live viewer anyway.
        while self.streams.len() >= MAX_OPEN_GOPS {
            if let Some(old) = self.streams.pop_front() {
                let _ = old.reset.send(());
            }
        }
        if let Some(previous) = self.streams.back_mut() {
            previous.frames = None;
        }
        let (frames, rx) = mpsc::channel(self.queue);
        let (reset, reset_rx) = oneshot::channel();
        tokio::spawn(write_gop(self.conn.clone(), self.priority, rx, reset_rx));
        self.streams.push_back(GopWriter {
            gop_id,
            frames: Some(frames),
            reset,
        });
    }
}

async fn write_gop(
    conn: quinn::Connection,
    priority: i32,
    mut frames: mpsc::Receiver<Vec<u8>>,
    reset: oneshot::Receiver<()>,
) {
    // Resolves only for an explicit reset; a dropped sender means "finish normally".
    let abandoned = async {
        if reset.await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(abandoned);
    let mut stream = tokio::select! {
        () = &mut abandoned => return,
        s = conn.open_uni() => match s {
            Ok(s) => s,
            Err(_) => return,
        },
    };
    let _ = stream.set_priority(priority);
    let send_all = async {
        while let Some(frame) = frames.recv().await {
            if stream.write_all(&frame).await.is_err() {
                break;
            }
        }
    };
    let finished = tokio::select! {
        () = &mut abandoned => false,
        () = send_all => true,
    };
    if finished {
        let _ = stream.finish();
    } else {
        let _ = stream.reset(STALE_GOP_ERROR.into());
    }
}

pub async fn handle_moq_connection(
    conn: quinn::Connection,
    state: OriginState,
    default_channel: String,
) -> Result<()> {
    let setup = accept_viewer(&conn, &state, default_channel);
    let (ctrl_send, ctrl_recv, engine, sub) = tokio::time::timeout(HELLO_TIMEOUT, setup)
        .await
        .context("client did not complete its hello in time")??;
    tokio::select! {
        _ = conn.closed() => {}
        _ = serve_control(&conn, &engine, ctrl_send, ctrl_recv) => {}
        () = send_media(&conn, sub) => {}
    }
    Ok(())
}

async fn accept_viewer(
    conn: &quinn::Connection,
    state: &OriginState,
    default_channel: String,
) -> Result<(quinn::SendStream, quinn::RecvStream, Engine, Subscription)> {
    let (ctrl_send, mut ctrl_recv) = conn
        .accept_bi()
        .await
        .context("failed to accept MoQ control stream")?;

    // Read first 4 bytes to check for optional "CHID" channel selector preamble.
    let mut magic4 = [0u8; 4];
    match ctrl_recv.read_exact(&mut magic4).await {
        Ok(()) => {}
        Err(e) => return Err(e.into()),
    }

    let (channel_id, first_prefix) = if &magic4 == CHANNEL_HEADER_MAGIC {
        let mut len_buf = [0u8; 2];
        ctrl_recv.read_exact(&mut len_buf).await?;
        let name_len = u16::from_be_bytes(len_buf) as usize;
        if name_len == 0 || name_len > 128 {
            bail!("invalid CHID channel_id length: {name_len}");
        }
        let mut name_bytes = vec![0u8; name_len];
        ctrl_recv.read_exact(&mut name_bytes).await?;
        let name = String::from_utf8(name_bytes).context("invalid UTF-8 channel_id")?;
        (name, None)
    } else {
        (default_channel.clone(), Some(magic4))
    };

    let Some((hello_hdr, hello_payload)) =
        read_moq_frame_from_buf_first(&mut ctrl_recv, first_prefix).await?
    else {
        bail!("client closed control stream before ClientHello");
    };
    if hello_hdr.msg_type != MoqMsgType::ClientHello {
        bail!("expected ClientHello, got {:?}", hello_hdr.msg_type);
    }
    let hello = moq::decode_client_hello(&hello_payload)?;
    // Each channel reserves memory, so viewers may only join existing ones. The default
    // channel was chosen by the operator and may be watched before it goes live.
    let ch = if channel_id == default_channel {
        state.get_or_create_channel(&channel_id).await?
    } else {
        state.get_channel(&channel_id).await.context("no such channel")?
    };
    let sub = ch.engine.subscribe(hello.track_mask, hello.start_offset_us)?;
    Ok((ctrl_send, ctrl_recv, ch.engine.clone(), sub))
}

/// Answer telemetry requests. `ControlRate` and `ControlSeek` are ignored: the engine
/// is shared, so honouring them would let one viewer change it for the whole channel.
async fn serve_control(
    conn: &quinn::Connection,
    engine: &Engine,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) {
    while let Ok(Some((hdr, _))) = read_moq_frame_from_buf_first(&mut recv, None).await {
        if hdr.msg_type != MoqMsgType::TelemetryRequest {
            continue;
        }
        let Ok(tel) = engine.telemetry() else { continue };
        let pkt = MoqTelemetry {
            fsm_state: tel.fsm_state as u8,
            live_gops: tel.live_gops as u32,
            dropped_b_frames: tel.dropped_b_frames,
            dropped_p_frames: tel.dropped_p_frames,
            dropped_audio_frames: tel.dropped_audio_frames,
            client_rtt_us: conn.rtt().as_micros() as u32,
            audio_out_latency_us: tel.audio_output_latency_us,
        };
        let Ok(wire) = moq::encode_telemetry(&pkt) else { continue };
        if send.write_all(&wire).await.is_err() {
            break;
        }
    }
    // A viewer may close its control stream and keep watching.
    let _ = send.finish();
    std::future::pending::<()>().await;
}

/// One stream per GOP and track; audio has priority and never waits for video.
async fn send_media(conn: &quinn::Connection, mut sub: Subscription) {
    let mut audio = Lane::new(conn, AUDIO_STREAM_PRIORITY, AUDIO_QUEUE_CAP);
    let mut video = Lane::new(conn, VIDEO_STREAM_PRIORITY, VIDEO_QUEUE_CAP);
    while let Some(chunk) = sub.next().await {
        let Ok(frame) = moq::encode_frame(&chunk.to_moq_header(), &chunk) else { continue };
        let (is_audio, gop_id) = (chunk.is_audio(), chunk.gop_id());
        // Nothing else in the GOP refers to these, so losing one is not fatal.
        let droppable = is_audio || chunk.frame_type() == FrameType::VideoB;
        // Release the arena before any network I/O.
        drop(chunk);
        let lane = if is_audio { &mut audio } else { &mut video };
        lane.send(gop_id, frame, droppable);
    }
}

/// Accept loop serving MoQ-over-QUIC connections on an already-bound `quinn::Endpoint`.
pub async fn serve_moq_endpoint(
    endpoint: quinn::Endpoint,
    state: OriginState,
    default_channel: String,
) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    while let Some(incoming) = endpoint.accept().await {
        let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let st = state.clone();
        let def_ch = default_channel.clone();
        tokio::spawn(async move {
            let _slot = slot;
            match incoming.await {
                Ok(conn) => {
                    if let Err(e) = handle_moq_connection(conn, st, def_ch).await {
                        warn!("MoQ connection ended: {e:#}");
                    }
                }
                Err(e) => warn!("MoQ handshake failed: {e}"),
            }
        });
    }
}
