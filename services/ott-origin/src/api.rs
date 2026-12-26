//! Axum HTTP/1.1 REST + streaming MoQ origin router.

use crate::channel_hub::{format_fsm, OriginState};
use crate::cmaf::{self, CmafSample, CmafTrackInit, CmafTrackKind};
use crate::playout::EpgEntry;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use streamcore::moq;
use streamcore::TrackMask;

#[derive(Debug, Deserialize)]
pub struct CreateChannelReq {
    pub channel_id: String,
}

#[derive(Debug, Deserialize)]
pub struct MintReq {
    pub url: String,
    pub gop_id: Option<u64>,
    pub target_pts_us: Option<i64>,
    #[serde(default = "default_tracks")]
    pub tracks: String,
    #[serde(default)]
    pub pts_rebase_offset_us: i64,
}

fn default_tracks() -> String {
    "av".to_string()
}

fn parse_tracks(s: &str) -> TrackMask {
    match s {
        "audio" | "a" => TrackMask::AUDIO,
        "video" | "v" => TrackMask::VIDEO,
        _ => TrackMask::ALL,
    }
}

#[derive(Debug, Deserialize)]
pub struct UploadQuery {
    #[serde(default = "default_filename")]
    pub filename: String,
    #[serde(default)]
    pub normalize: bool,
}

fn default_filename() -> String {
    "upload.mp4".to_string()
}

#[derive(Debug, Deserialize)]
pub struct CmafQuery {
    #[serde(default = "default_tracks")]
    pub tracks: String,
}

#[derive(Debug, Deserialize)]
pub struct CmafTrackQuery {
    #[serde(default = "default_video_track")]
    pub track: String,
}

fn default_video_track() -> String {
    "video".to_string()
}

#[derive(Debug, Deserialize)]
pub struct StreamQuery {
    #[serde(default = "default_tracks")]
    pub tracks: String,
    #[serde(default)]
    pub offset_ms: i64,
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct ChannelTelemetryResp {
    pub channel_id: String,
    pub fsm_state: String,
    pub live_gops: u64,
    pub live_chunks: u64,
    pub dropped_b_frames: u64,
    pub dropped_p_frames: u64,
    pub dropped_audio_frames: u64,
    pub arena_bytes_used: u64,
    pub arena_bytes_capacity: u64,
    pub live_ingest: crate::live_ingest::LiveIngestStats,
    pub playout: crate::playout::PlayoutStatus,
    pub origin_fetch: crate::jit_minter::OriginFetchStats,
}

fn err_resp(status: StatusCode, msg: impl std::fmt::Display) -> Response {
    (status, Json(serde_json::json!({ "error": msg.to_string() }))).into_response()
}

pub fn build_router(state: OriginState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(serde_json::json!({ "status": "ok" })) }))
        .route("/v1/channels", get(list_channels).post(create_channel))
        .route("/v1/channels/{id}/telemetry", get(channel_telemetry))
        .route("/v1/channels/{id}/ingest", post(ingest_live))
        .route("/v1/channels/{id}/epg", put(put_epg).get(get_epg))
        .route("/v1/channels/{id}/epg/step", post(step_epg))
        .route("/v1/channels/{id}/switch-live", post(switch_live))
        .route("/v1/channels/{id}/switch-vod", post(switch_vod))
        .route("/v1/channels/{id}/mint", post(mint_jit))
        .route("/v1/channels/{id}/stream", get(stream_channel))
        .route("/v1/uploads", post(create_upload).layer(DefaultBodyLimit::disable()))
        .route("/v1/uploads/{id}", get(get_upload))
        .route("/v1/assets", get(list_assets))
        .route("/v1/assets/{id}/cmaf/init.mp4", get(cmaf_init))
        .route("/v1/assets/{id}/cmaf/seg/{gop_id}", get(cmaf_segment))
        .route("/v1/assets/{id}/cmaf/playlist.m3u8", get(cmaf_playlist))
        .with_state(state)
}

async fn list_channels(State(state): State<OriginState>) -> Response {
    Json(state.list_channels().await).into_response()
}

async fn create_channel(
    State(state): State<OriginState>,
    Json(req): Json<CreateChannelReq>,
) -> Response {
    match state.get_or_create_channel(&req.channel_id).await {
        Ok(ch) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "channel_id": ch.id })),
        )
            .into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

async fn channel_telemetry(
    State(state): State<OriginState>,
    Path(id): Path<String>,
) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let tel = match ch.engine.telemetry() {
        Ok(t) => t,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let resp = ChannelTelemetryResp {
        channel_id: id,
        fsm_state: format_fsm(tel.fsm_state).to_string(),
        live_gops: tel.live_gops,
        live_chunks: tel.live_chunks,
        dropped_b_frames: tel.dropped_b_frames,
        dropped_p_frames: tel.dropped_p_frames,
        dropped_audio_frames: tel.dropped_audio_frames,
        arena_bytes_used: tel.arena_bytes_used,
        arena_bytes_capacity: tel.arena_bytes_capacity,
        live_ingest: ch.live_ingest.stats(),
        playout: ch.playout.lock().await.status(),
        origin_fetch: state.minter.stats(),
    };
    Json(resp).into_response()
}

async fn ingest_live(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let ch = match state.get_or_create_channel(&id).await {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    match ch.live_ingest.ingest_moq_stream(&body, &ch.engine) {
        Ok(stats) => Json(stats).into_response(),
        Err(e) => err_resp(StatusCode::BAD_REQUEST, e),
    }
}

async fn put_epg(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Json(entries): Json<Vec<EpgEntry>>,
) -> Response {
    let ch = match state.get_or_create_channel(&id).await {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let mut playout = ch.playout.lock().await;
    playout.set_schedule(entries);
    Json(playout.status()).into_response()
}

async fn get_epg(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let status = ch.playout.lock().await.status();
    Json(status).into_response()
}

async fn step_epg(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let mut playout = ch.playout.lock().await;
    match playout.step_next_gop(&state.minter, &ch.engine, TrackMask::ALL).await {
        Ok(Some((program_id, mint))) => Json(serde_json::json!({
            "program_id": program_id,
            "mint": mint,
            "playout": playout.status()
        }))
        .into_response(),
        Ok(None) => (
            StatusCode::NO_CONTENT,
            Body::empty(),
        )
            .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, e),
    }
}

async fn switch_live(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let mut playout = ch.playout.lock().await;
    playout.switch_to_live();
    Json(playout.status()).into_response()
}

async fn switch_vod(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let live_end = ch.live_ingest.stats().last_end_pts_us;
    let mut playout = ch.playout.lock().await;
    playout.switch_to_vod(Some(live_end));
    Json(playout.status()).into_response()
}

async fn mint_jit(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Json(req): Json<MintReq>,
) -> Response {
    let ch = match state.get_or_create_channel(&id).await {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let tracks = parse_tracks(&req.tracks);
    match state
        .minter
        .mint_gop_into_engine(
            &req.url,
            req.gop_id,
            req.target_pts_us,
            tracks,
            req.pts_rebase_offset_us,
            &ch.engine,
        )
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, e),
    }
}

async fn stream_channel(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Query(q): Query<StreamQuery>,
) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    let tracks = parse_tracks(&q.tracks);
    let offset_us = q.offset_ms.saturating_mul(1000);
    let sub = match ch.engine.subscribe(tracks, offset_us) {
        Ok(s) => s,
        Err(e) => return err_resp(StatusCode::SERVICE_UNAVAILABLE, e),
    };
    let limit = q.limit.unwrap_or(usize::MAX);
    let body_stream = futures_util::StreamExt::map(
        futures_util::StreamExt::take(sub, limit),
        |chunk| {
            let hdr = chunk.to_moq_header();
            moq::encode_frame(&hdr, &chunk)
                .map(Bytes::from)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
        },
    );

    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/octet-stream")
        .body(Body::from_stream(body_stream))
        .unwrap()
}

async fn create_upload(
    State(state): State<OriginState>,
    Query(q): Query<UploadQuery>,
    body: Body,
) -> Response {
    let stream = body.into_data_stream();
    match state.uploads.submit_stream(q.filename, stream, q.normalize).await {
        Ok(rec) => (StatusCode::ACCEPTED, Json(rec)).into_response(),
        Err(crate::upload::StreamUploadError::TooLarge { .. }) => {
            err_resp(StatusCode::PAYLOAD_TOO_LARGE, "upload exceeded maximum allowed size")
        }
        Err(e @ crate::upload::StreamUploadError::Empty)
        | Err(e @ crate::upload::StreamUploadError::Stream(_)) => {
            err_resp(StatusCode::BAD_REQUEST, e)
        }
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

async fn get_upload(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    match state.uploads.get(&id).await {
        Some(rec) => Json(rec).into_response(),
        None => err_resp(StatusCode::NOT_FOUND, "upload not found"),
    }
}

async fn list_assets(State(state): State<OriginState>) -> Response {
    Json(state.uploads.list().await).into_response()
}

async fn resolve_ready_asset(
    state: &OriginState,
    asset_id: &str,
) -> Result<(String, std::sync::Arc<crate::mp4::Mp4MediaIndex>), Response> {
    let Some(rec) = state.uploads.get(asset_id).await else {
        return Err(err_resp(StatusCode::NOT_FOUND, "asset not found"));
    };
    if rec.status != crate::upload::UploadStatus::Ready {
        return Err(err_resp(StatusCode::CONFLICT, "asset is not ready"));
    }
    match state.minter.index_remote_asset(&rec.file_url).await {
        Ok((_, idx, _)) => Ok((rec.file_url, idx)),
        Err(e) => Err(err_resp(StatusCode::BAD_GATEWAY, e)),
    }
}

async fn cmaf_init(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Query(q): Query<CmafQuery>,
) -> Response {
    let (_url, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let mask = parse_tracks(&q.tracks);
    let mut tracks = Vec::new();
    if mask.contains(TrackMask::VIDEO) {
        if let Some(ref v) = index.video {
            tracks.push(CmafTrackInit {
                track_id: v.track_id.max(1),
                kind: CmafTrackKind::Video,
                timescale: v.timescale,
                width: v.width,
                height: v.height,
                stsd_body: v.stsd_body.clone(),
            });
        }
    }
    if mask.contains(TrackMask::AUDIO) {
        if let Some(ref a) = index.audio {
            tracks.push(CmafTrackInit {
                track_id: a.track_id.max(1),
                kind: CmafTrackKind::Audio,
                timescale: a.timescale,
                width: 0,
                height: 0,
                stsd_body: a.stsd_body.clone(),
            });
        }
    }
    match cmaf::build_init_segment(&tracks) {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "video/mp4")
            .body(Body::from(bytes))
            .unwrap(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

async fn cmaf_segment(
    State(state): State<OriginState>,
    Path((id, gop_param)): Path<(String, String)>,
    Query(q): Query<CmafTrackQuery>,
) -> Response {
    let gop_str = gop_param.strip_suffix(".m4s").unwrap_or(&gop_param);
    let Ok(gop_id) = gop_str.parse::<u64>() else {
        return err_resp(StatusCode::BAD_REQUEST, "invalid gop_id");
    };
    let (file_url, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(gop) = index.gops.get(gop_id as usize) else {
        return err_resp(StatusCode::NOT_FOUND, "gop_id out of range");
    };
    let Some(local_path) = file_url.strip_prefix("file://") else {
        return err_resp(StatusCode::BAD_GATEWAY, "unsupported asset backing URL");
    };
    let file_bytes = match tokio::fs::read(local_path).await {
        Ok(b) => b,
        Err(e) => return err_resp(StatusCode::BAD_GATEWAY, e),
    };

    let (track, start_idx, end_idx, content_type) = match q.track.as_str() {
        "audio" | "a" => {
            let Some(ref a) = index.audio else {
                return err_resp(StatusCode::NOT_FOUND, "asset has no audio track");
            };
            (a, gop.audio_start_sample, gop.audio_end_sample, "audio/mp4")
        }
        _ => {
            let Some(ref v) = index.video else {
                return err_resp(StatusCode::NOT_FOUND, "asset has no video track");
            };
            (v, gop.video_start_sample, gop.video_end_sample, "video/iso.segment")
        }
    };

    let slice = &track.samples[start_idx..end_idx];
    let Some(first) = slice.first() else {
        return err_resp(StatusCode::NOT_FOUND, "GOP contains no samples for requested track");
    };

    let mut samples = Vec::with_capacity(slice.len());
    for s in slice {
        let Some(end) = s.file_offset.checked_add(u64::from(s.size)) else {
            return err_resp(StatusCode::BAD_GATEWAY, "sample offset overflow");
        };
        let Some(data) = file_bytes.get(s.file_offset as usize..end as usize) else {
            return err_resp(StatusCode::BAD_GATEWAY, "sample range escapes asset file");
        };
        samples.push(CmafSample {
            data,
            duration_ticks: s.duration_ticks,
            composition_time_offset: s.cto_ticks,
            is_sync: s.is_sync,
        });
    }

    let seq = (gop_id.saturating_add(1)).min(u64::from(u32::MAX)) as u32;
    match cmaf::build_media_segment(seq, track.track_id.max(1), first.dts_ticks, &samples) {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, content_type)
            .body(Body::from(bytes))
            .unwrap(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

async fn cmaf_playlist(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Query(q): Query<CmafTrackQuery>,
) -> Response {
    let (_url, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let track_q = if q.track == "audio" || q.track == "a" { "audio" } else { "video" };
    let init_uri = format!("init.mp4?tracks={track_q}");
    let segs: Vec<(String, f64)> = index
        .gops
        .iter()
        .map(|g| {
            let dur = ((g.end_pts_us.saturating_sub(g.start_pts_us)).max(0) as f64) / 1_000_000.0;
            (format!("seg/{}.m4s?track={track_q}", g.gop_id), dur)
        })
        .collect();
    let m3u8 = cmaf::render_hls_media_playlist(&init_uri, &segs, 0, false);
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(Body::from(m3u8))
        .unwrap()
}
