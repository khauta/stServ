//! Media over QUIC (MoQ) server for `ott-origin` using independent
//! unidirectional QUIC streams per `(gop_id, is_audio)` tuple.
//!
//! Head-of-line blocking immunity:
//! - Every audio GOP and every video GOP gets its own `quinn::SendStream`.
//! - Audio streams run at QUIC priority `10`; video streams run at priority `0`.
//! - Each active GOP stream owns a dedicated writer task fed by a bounded
//!   channel. Video dispatches via non-blocking `try_send`, so even if a single
//!   video GOP stream stalls against QUIC flow control, audio for that GOP AND
//!   all subsequent audio/video GOPs keep flowing without blocking.
//! - Zero EBR read guards are ever held across `.await` points: frames are
//!   copied/encoded from owned `ChunkGuard`s and dropped immediately.
//!
//! Note: Browser HTTP/3 WebTransport (`h3` Extended `CONNECT :protocol=webtransport`)
//! uses the same independent-GOP-stream model and can layer on top when `h3` is added.

use crate::channel_hub::OriginState;
use anyhow::{bail, Context, Result};
use streamcore::moq::{
    self, MoqMsgType, MoqObjectHeader, MoqTelemetry, MOQ_HEADER_BYTES, MOQ_MAX_PAYLOAD_BYTES,
    MOQ_TRAILER_BYTES,
};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tracing::warn;

pub const AUDIO_STREAM_PRIORITY: i32 = 10;
pub const VIDEO_STREAM_PRIORITY: i32 = 0;
pub const CHANNEL_HEADER_MAGIC: &[u8; 4] = b"CHID";
const AUDIO_QUEUE_CAP: usize = 64;
const VIDEO_QUEUE_CAP: usize = 32;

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
    if payload_len > MOQ_MAX_PAYLOAD_BYTES {
        bail!("MoQ payload exceeds safety cap: {payload_len}");
    }
    let mut full = Vec::with_capacity(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES);
    full.extend_from_slice(&hdr_buf);
    full.resize(MOQ_HEADER_BYTES + payload_len + MOQ_TRAILER_BYTES, 0);
    recv.read_exact(&mut full[MOQ_HEADER_BYTES..]).await?;
    let (hdr, payload, _) = moq::decode_frame(&full).context("invalid MoQ frame or CRC-32C")?;
    Ok(Some((hdr, payload.to_vec())))
}

/// Spawn a dedicated unidirectional QUIC stream writer for one `(gop_id, is_audio)`.
/// Dropping the returned `Sender` cleanly calls `stream.finish()`.
fn spawn_gop_stream_writer(
    conn: quinn::Connection,
    priority: i32,
    cap: usize,
) -> mpsc::Sender<Vec<u8>> {
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(cap);
    tokio::spawn(async move {
        let Ok(mut stream) = conn.open_uni().await else {
            return;
        };
        let _ = stream.set_priority(priority);
        while let Some(frame_bytes) = rx.recv().await {
            if stream.write_all(&frame_bytes).await.is_err() {
                break;
            }
        }
        let _ = stream.finish();
    });
    tx
}

pub async fn handle_moq_connection(
    conn: quinn::Connection,
    state: OriginState,
    default_channel: String,
) -> Result<()> {
    let (mut ctrl_send, mut ctrl_recv) = conn
        .accept_bi()
        .await
        .context("failed to accept MoQ control stream")?;

    // Read first 4 bytes to check for optional "CHID" channel selector preamble.
    let mut magic4 = [0u8; 4];
    match ctrl_recv.read_exact(&mut magic4).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(()),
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
        (default_channel, Some(magic4))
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
    let ch = state.get_or_create_channel(&channel_id).await?;
    let mut sub = ch.engine.subscribe(hello.track_mask, hello.start_offset_us)?;

    // Bidirectional control command loop.
    let ctrl_engine = ch.engine.clone();
    let ctrl_conn = conn.clone();
    let ctrl_task = tokio::spawn(async move {
        loop {
            match read_moq_frame_from_buf_first(&mut ctrl_recv, None).await {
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
                        if let Ok(tel) = ctrl_engine.telemetry() {
                            let pkt = MoqTelemetry {
                                fsm_state: tel.fsm_state as u8,
                                live_gops: tel.live_gops as u32,
                                dropped_b_frames: tel.dropped_b_frames,
                                dropped_p_frames: tel.dropped_p_frames,
                                dropped_audio_frames: tel.dropped_audio_frames,
                                client_rtt_us: ctrl_conn.rtt().as_micros() as u32,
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

    // Independent GOP-per-stream senders:
    // Audio runs high-priority; video uses non-blocking try_send so a jammed
    // video GOP never head-of-line blocks audio or subsequent GOPs.
    let mut active_audio: Option<(u64, mpsc::Sender<Vec<u8>>)> = None;
    let mut active_video: Option<(u64, mpsc::Sender<Vec<u8>>)> = None;

    while let Some(chunk) = sub.next().await {
        if conn.close_reason().is_some() {
            break;
        }
        let hdr = chunk.to_moq_header();
        let frame_bytes = moq::encode_frame(&hdr, &chunk)?;
        let is_audio = chunk.is_audio();
        let gop_id = chunk.gop_id();
        // Drop ChunkGuard immediately so arena pins are released before QUIC I/O.
        drop(chunk);

        if is_audio {
            if !matches!(&active_audio, Some((open_gop, _)) if *open_gop == gop_id) {
                let tx = spawn_gop_stream_writer(conn.clone(), AUDIO_STREAM_PRIORITY, AUDIO_QUEUE_CAP);
                active_audio = Some((gop_id, tx));
            }
            if let Some((_, tx)) = active_audio.as_ref() {
                if tx.try_send(frame_bytes).is_err() {
                    // Closed or saturated audio writer: replace only if closed.
                    if tx.is_closed() {
                        break;
                    }
                }
            }
        } else {
            if !matches!(&active_video, Some((open_gop, _)) if *open_gop == gop_id) {
                let tx = spawn_gop_stream_writer(conn.clone(), VIDEO_STREAM_PRIORITY, VIDEO_QUEUE_CAP);
                active_video = Some((gop_id, tx));
            }
            if let Some((_, tx)) = active_video.as_ref() {
                // Non-blocking: stalled video GOP sheds locally instead of stalling audio or next GOP.
                let _ = tx.try_send(frame_bytes);
            }
        }
    }

    drop(active_audio);
    drop(active_video);
    ctrl_task.abort();
    Ok(())
}

/// Accept loop serving MoQ-over-QUIC connections on an already-bound `quinn::Endpoint`.
pub async fn serve_moq_endpoint(
    endpoint: quinn::Endpoint,
    state: OriginState,
    default_channel: String,
) {
    while let Some(incoming) = endpoint.accept().await {
        let st = state.clone();
        let def_ch = default_channel.clone();
        tokio::spawn(async move {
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
