//! Axum HTTP/1.1 REST + streaming MoQ origin router.

use crate::channel_hub::{format_fsm, OriginState};
use crate::cmaf::{self, CmafSample, CmafTrackInit, CmafTrackKind};
use crate::live_hls::LiveHlsError;
use crate::manifest;
use crate::mp4::Mp4TrackKind;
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
pub struct HlsReloadQuery {
    #[serde(rename = "_HLS_msn")]
    pub msn: Option<u64>,
    #[serde(rename = "_HLS_part")]
    pub part: Option<usize>,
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
    pub hls_rejected_frames: u64,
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
        .route("/v1/channels/{id}/hls/init", put(put_live_init))
        .route("/v1/channels/{id}/hls/master.m3u8", get(live_master))
        .route("/v1/channels/{id}/hls/{track}/playlist.m3u8", get(live_playlist))
        .route("/v1/channels/{id}/hls/{track}/init.mp4", get(live_init))
        .route("/v1/channels/{id}/hls/{track}/seg/{name}", get(live_segment))
        .route("/v1/channels/{id}/hls/{track}/part/{name}", get(live_part))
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
        .route("/v1/assets/{id}/cmaf/master.m3u8", get(cmaf_master))
        .route("/v1/assets/{id}/cmaf/playlist.m3u8", get(cmaf_playlist))
        .route("/v1/assets/{id}/cmaf/manifest.mpd", get(cmaf_dash_manifest))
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
        hls_rejected_frames: ch.live_hls.rejected_frames(),
        playout: ch.playout.lock().await.status(),
        origin_fetch: state.minter.stats(),
    };
    Json(resp).into_response()
}

async fn ingest_live(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    body: Body,
) -> Response {
    let ch = match state.get_or_create_channel(&id).await {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let Some(mut session) = ch.live_ingest.begin(&ch.engine, &ch.live_hls) else {
        return err_resp(StatusCode::CONFLICT, "channel already has an active publisher");
    };
    let mut data = body.into_data_stream();
    loop {
        // A silent publisher would otherwise hold the channel against its own reconnect.
        let next = tokio::time::timeout(PUBLISHER_IDLE_TIMEOUT, futures_util::StreamExt::next(&mut data));
        match next.await {
            Err(_) => return err_resp(StatusCode::REQUEST_TIMEOUT, "publisher idle"),
            Ok(None) => break,
            Ok(Some(Err(e))) => return err_resp(StatusCode::BAD_REQUEST, e),
            Ok(Some(Ok(block))) => {
                if let Err(e) = session.feed(&block) {
                    return err_resp(StatusCode::BAD_REQUEST, e);
                }
            }
        }
    }
    match session.finish() {
        Ok(stats) => Json(stats).into_response(),
        Err(e) => err_resp(StatusCode::BAD_REQUEST, e),
    }
}

fn live_err(e: LiveHlsError) -> Response {
    let status = match e {
        LiveHlsError::BadInit(_) | LiveHlsError::TooFarAhead => StatusCode::BAD_REQUEST,
        LiveHlsError::InitConflict => StatusCode::CONFLICT,
        LiveHlsError::NotConfigured | LiveHlsError::NoMedia | LiveHlsError::NotFound => StatusCode::NOT_FOUND,
        LiveHlsError::Timeout => StatusCode::SERVICE_UNAVAILABLE,
    };
    err_resp(status, e)
}

fn media_resp(content_type: &'static str, cache: &'static str, body: impl Into<Body>) -> Response {
    let headers = [
        (axum::http::header::CONTENT_TYPE, content_type),
        (axum::http::header::CACHE_CONTROL, cache),
    ];
    (headers, body.into()).into_response()
}

const PUBLISHER_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const M3U8: &str = "application/vnd.apple.mpegurl";
const NO_CACHE: &str = "no-cache";
const LIVE_MEDIA_CACHE: &str = "public, max-age=60";

/// Resolve `{id}` and `{track}` of a live HLS route.
async fn live_track(
    state: &OriginState,
    id: &str,
    track: &str,
) -> Result<(std::sync::Arc<crate::channel_hub::Channel>, CmafTrackKind, &'static str), Response> {
    let (kind, mime) = match track {
        "video" => (CmafTrackKind::Video, "video/mp4"),
        "audio" => (CmafTrackKind::Audio, "audio/mp4"),
        _ => return Err(err_resp(StatusCode::NOT_FOUND, "unknown track")),
    };
    match state.get_channel(id).await {
        Some(ch) => Ok((ch, kind, mime)),
        None => Err(err_resp(StatusCode::NOT_FOUND, "channel not found")),
    }
}

/// Publishers upload their CMAF init segment here to enable HLS for the channel.
async fn put_live_init(State(state): State<OriginState>, Path(id): Path<String>, body: Bytes) -> Response {
    let ch = match state.get_or_create_channel(&id).await {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    match ch.live_hls.configure(&body) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => live_err(e),
    }
}

async fn live_master(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let Some(ch) = state.get_channel(&id).await else {
        return err_resp(StatusCode::NOT_FOUND, "channel not found");
    };
    match ch.live_hls.multivariant_playlist() {
        Ok(m) => media_resp(M3U8, NO_CACHE, m),
        Err(e) => live_err(e),
    }
}

async fn live_playlist(
    State(state): State<OriginState>,
    Path((id, track)): Path<(String, String)>,
    Query(q): Query<HlsReloadQuery>,
) -> Response {
    let at = match (q.msn, q.part) {
        (None, Some(_)) => return err_resp(StatusCode::BAD_REQUEST, "_HLS_part requires _HLS_msn"),
        (msn, part) => msn.map(|m| (m, part)),
    };
    let (ch, kind, _) = match live_track(&state, &id, &track).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match ch.live_hls.playlist(kind, at).await {
        Ok(m) => media_resp(M3U8, NO_CACHE, m),
        Err(e) => live_err(e),
    }
}

async fn live_init(State(state): State<OriginState>, Path((id, track)): Path<(String, String)>) -> Response {
    let (ch, kind, mime) = match live_track(&state, &id, &track).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match ch.live_hls.init_segment(kind) {
        Ok(b) => media_resp(mime, NO_CACHE, b),
        Err(e) => live_err(e),
    }
}

async fn live_segment(
    State(state): State<OriginState>,
    Path((id, track, name)): Path<(String, String, String)>,
) -> Response {
    let Some(msn) = name.strip_suffix(".m4s").and_then(|n| n.parse().ok()) else {
        return err_resp(StatusCode::NOT_FOUND, "expected {msn}.m4s");
    };
    let (ch, kind, mime) = match live_track(&state, &id, &track).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match ch.live_hls.segment(kind, msn) {
        Ok(parts) => media_resp(mime, LIVE_MEDIA_CACHE, parts.concat()),
        Err(e) => live_err(e),
    }
}

async fn live_part(
    State(state): State<OriginState>,
    Path((id, track, name)): Path<(String, String, String)>,
) -> Response {
    let parsed = name
        .strip_suffix(".m4s")
        .and_then(|n| n.split_once('.'))
        .and_then(|(m, p)| Some((m.parse().ok()?, p.parse().ok()?)));
    let Some((msn, part)) = parsed else {
        return err_resp(StatusCode::NOT_FOUND, "expected {msn}.{part}.m4s");
    };
    let (ch, kind, mime) = match live_track(&state, &id, &track).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match ch.live_hls.part(kind, msn, part).await {
        Ok(b) => media_resp(mime, LIVE_MEDIA_CACHE, b),
        Err(e) => live_err(e),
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
) -> Result<(String, u64, std::sync::Arc<crate::mp4::Mp4MediaIndex>), Response> {
    let Some(rec) = state.uploads.get(asset_id).await else {
        return Err(err_resp(StatusCode::NOT_FOUND, "asset not found"));
    };
    if rec.status != crate::upload::UploadStatus::Ready {
        return Err(err_resp(StatusCode::CONFLICT, "asset is not ready"));
    }
    match state.minter.index_remote_asset(&rec.file_url).await {
        Ok((total_size, idx, _)) => Ok((rec.file_url, total_size, idx)),
        Err(e) => Err(err_resp(StatusCode::BAD_GATEWAY, e)),
    }
}

async fn cmaf_init(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Query(q): Query<CmafQuery>,
) -> Response {
    let (_url, _total, index) = match resolve_ready_asset(&state, &id).await {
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

struct GopSampleMeta {
    file_offset: u64,
    size: u32,
    duration_ticks: u32,
    cto_ticks: i32,
    is_sync: bool,
}

fn read_exact_at_file(file: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file.try_clone()?;
        f.seek(SeekFrom::Start(offset))?;
        f.read_exact(buf)
    }
}

fn build_cmaf_segment_from_ranges(
    local_path: &str,
    total_size: u64,
    seq: u32,
    track_id: u32,
    base_dts: u64,
    metas: &[GopSampleMeta],
) -> Result<Vec<u8>, (StatusCode, String)> {
    const COALESCE_GAP: u64 = 64 * 1024;
    let mut raw_spans: Vec<(u64, u64)> = Vec::with_capacity(metas.len());
    let mut total_payload = 0usize;
    for m in metas {
        let end = m
            .file_offset
            .checked_add(u64::from(m.size))
            .ok_or((StatusCode::BAD_GATEWAY, "sample offset overflow".to_string()))?;
        if end > total_size {
            return Err((
                StatusCode::BAD_GATEWAY,
                "sample range escapes asset file".to_string(),
            ));
        }
        total_payload = total_payload
            .checked_add(m.size as usize)
            .ok_or((StatusCode::BAD_GATEWAY, "segment size overflow".to_string()))?;
        if total_payload > cmaf::MAX_SEGMENT_BYTES {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                "GOP segment exceeds safety limit".to_string(),
            ));
        }
        if m.size > 0 {
            raw_spans.push((m.file_offset, end));
        }
    }

    raw_spans.sort_by_key(|s| s.0);
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(raw_spans.len());
    for (s, e) in raw_spans {
        if let Some(last) = merged.last_mut() {
            if s <= last.1.saturating_add(COALESCE_GAP) {
                last.1 = last.1.max(e);
                continue;
            }
        }
        merged.push((s, e));
    }

    let file = std::fs::File::open(local_path)
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    let mut windows: Vec<(u64, Vec<u8>)> = Vec::with_capacity(merged.len());
    let mut fetched_total = 0usize;
    for (s, e) in merged {
        let len = (e - s) as usize;
        fetched_total = fetched_total
            .checked_add(len)
            .ok_or((StatusCode::BAD_GATEWAY, "coalesced read overflow".to_string()))?;
        if fetched_total > cmaf::MAX_SEGMENT_BYTES.saturating_mul(2) {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                "coalesced GOP read exceeds safety limit".to_string(),
            ));
        }
        let mut buf = vec![0u8; len];
        read_exact_at_file(&file, s, &mut buf)
            .map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
        windows.push((s, buf));
    }

    let mut samples = Vec::with_capacity(metas.len());
    for m in metas {
        let data: &[u8] = if m.size == 0 {
            &[]
        } else {
            let end = m.file_offset + u64::from(m.size);
            let win = windows
                .iter()
                .find(|(ws, wb)| m.file_offset >= *ws && end <= ws + wb.len() as u64)
                .ok_or((
                    StatusCode::BAD_GATEWAY,
                    "missing fetched window for sample".to_string(),
                ))?;
            let rel = (m.file_offset - win.0) as usize;
            &win.1[rel..rel + m.size as usize]
        };
        samples.push(CmafSample {
            data,
            duration_ticks: m.duration_ticks,
            composition_time_offset: m.cto_ticks,
            is_sync: m.is_sync,
        });
    }

    cmaf::build_media_segment(seq, track_id, base_dts, &samples)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

async fn cmaf_dash_manifest(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let (_url, _total, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match manifest::render_dash_mpd(&index) {
        Ok(mpd) => media_resp("application/dash+xml", NO_CACHE, mpd),
        Err(e) => err_resp(StatusCode::UNPROCESSABLE_ENTITY, e),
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
    let (file_url, total_size, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(gop) = index.gops.get(gop_id as usize) else {
        return err_resp(StatusCode::NOT_FOUND, "gop_id out of range");
    };
    let Some(local_path) = file_url.strip_prefix("file://").map(str::to_string) else {
        return err_resp(StatusCode::BAD_GATEWAY, "unsupported asset backing URL");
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
    let base_dts = first.dts_ticks;
    let track_id = track.track_id.max(1);
    let metas: Vec<GopSampleMeta> = slice
        .iter()
        .map(|s| GopSampleMeta {
            file_offset: s.file_offset,
            size: s.size,
            duration_ticks: s.duration_ticks,
            cto_ticks: s.cto_ticks,
            is_sync: s.is_sync,
        })
        .collect();

    let seq = (gop_id.saturating_add(1)).min(u64::from(u32::MAX)) as u32;
    // Execute each track GOP byte-range read & mux on an independent worker thread
    // so video GOPs never stall audio GOP reads or consume full-file RAM.
    let res = tokio::task::spawn_blocking(move || {
        build_cmaf_segment_from_ranges(&local_path, total_size, seq, track_id, base_dts, &metas)
    })
    .await;

    match res {
        Ok(Ok(bytes)) => Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, content_type)
            .body(Body::from(bytes))
            .unwrap(),
        Ok(Err((code, msg))) => err_resp(code, msg),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

async fn cmaf_master(State(state): State<OriginState>, Path(id): Path<String>) -> Response {
    let (_url, total_size, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let dur_s = (index.duration_us as f64 / 1_000_000.0).max(0.5);
    let bandwidth_bps = ((total_size as f64 * 8.0) / dur_s).round() as u64;
    let (video_uri, video_codec, width, height) = match index.video {
        Some(ref v) => (
            Some("playlist.m3u8?track=video".to_string()),
            Some(cmaf::extract_video_codec_rfc6381(&v.stsd_body)),
            v.width,
            v.height,
        ),
        None => (None, None, 0, 0),
    };
    let (audio_uri, audio_codec) = match index.audio {
        Some(ref a) => (
            Some("playlist.m3u8?track=audio".to_string()),
            Some(cmaf::extract_audio_codec_rfc6381(&a.stsd_body)),
        ),
        None => (None, None),
    };
    if video_uri.is_none() && audio_uri.is_none() {
        return err_resp(StatusCode::NOT_FOUND, "asset has no playable tracks");
    }
    let m3u8 = cmaf::render_hls_master_playlist(&cmaf::MasterPlaylistSpec {
        bandwidth_bps,
        width,
        height,
        video_uri,
        video_codec,
        audio_uri,
        audio_codec,
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(Body::from(m3u8))
        .unwrap()
}

async fn cmaf_playlist(
    State(state): State<OriginState>,
    Path(id): Path<String>,
    Query(q): Query<CmafTrackQuery>,
) -> Response {
    let (_url, _total, index) = match resolve_ready_asset(&state, &id).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let (track_q, kind) = match q.track.as_str() {
        "audio" | "a" => ("audio", Mp4TrackKind::Audio),
        _ => ("video", Mp4TrackKind::Video),
    };
    let (track, spans) = match manifest::track_timeline(&index, kind) {
        Ok(v) => v,
        Err(e @ manifest::ManifestError::MissingTrack(_)) => return err_resp(StatusCode::NOT_FOUND, e),
        Err(e) => return err_resp(StatusCode::UNPROCESSABLE_ENTITY, e),
    };
    let init_uri = format!("init.mp4?tracks={track_q}");
    let segs: Vec<(String, f64)> = spans
        .iter()
        .map(|s| {
            let secs = s.duration_ticks as f64 / f64::from(track.timescale);
            (format!("seg/{}.m4s?track={track_q}", s.number), secs)
        })
        .collect();
    let m3u8 = cmaf::render_hls_media_playlist(&init_uri, &segs, 0, false);
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(Body::from(m3u8))
        .unwrap()
}
