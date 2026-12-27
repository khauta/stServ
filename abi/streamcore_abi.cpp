#include "abi/streamcore.h"
#include "core/engine.hpp"
#if defined(SC_HAVE_TRANSPORT)
#  include "transport/router/fanout_router.hpp"
#endif

#include <cstring>
#include <new>

#if defined(__cpp_exceptions)
#  define SC_ABI_TRY try {
#  define SC_ABI_CATCH(fallback) } catch (...) { return (fallback); }
#  define SC_ABI_CATCH_VOID } catch (...) {}
#else
#  define SC_ABI_TRY {
#  define SC_ABI_CATCH(fallback) }
#  define SC_ABI_CATCH_VOID }
#endif

struct sc_engine {
    streamcore::StreamEngine impl;
#if defined(SC_HAVE_TRANSPORT)
    streamcore::transport::FanoutRouter router;
#endif
};

namespace {

using streamcore::ChunkDesc;
using streamcore::ChunkRef;
using streamcore::EngineConfig;
using streamcore::EngineTelemetry;
using streamcore::ErrorCode;
using streamcore::FrameType;
using streamcore::FsmState;
using streamcore::GopEntry;
using streamcore::NetMetrics;

sc_fsm_state_t to_c_fsm_state(FsmState state) noexcept {
    switch (state) {
        case FsmState::Idle:
            return SC_FSM_IDLE;
        case FsmState::Prebuffering:
            return SC_FSM_PREBUFFERING;
        case FsmState::PlayForward:
            return SC_FSM_PLAY_FORWARD;
        case FsmState::ScrubForward:
            return SC_FSM_SCRUB_FORWARD;
        case FsmState::ScrubBackward:
            return SC_FSM_SCRUB_BACKWARD;
        case FsmState::CongestionGuard:
            return SC_FSM_CONGESTION_GUARD;
        case FsmState::Recovering:
            return SC_FSM_RECOVERING;
    }
    return SC_FSM_IDLE;
}

FrameType to_cpp_frame_type(uint32_t ft) noexcept {
    switch (ft) {
        case SC_FRAME_AUDIO:
            return FrameType::Audio;
        case SC_FRAME_VIDEO_I:
            return FrameType::VideoI;
        case SC_FRAME_VIDEO_P:
            return FrameType::VideoP;
        case SC_FRAME_VIDEO_B:
            return FrameType::VideoB;
        default:
            return FrameType::Metadata;
    }
}

void fill_chunk_view(ChunkRef&& ref, sc_chunk_view_t* out_view) noexcept {
    if (out_view == nullptr) {
        return;
    }
    if (!ref.valid()) {
        std::memset(out_view, 0, sizeof(*out_view));
        return;
    }
    out_view->data = ref.data();
    out_view->len = ref.size();
    out_view->pts_us = ref.pts_us();
    out_view->dts_us = ref.dts_us();
    out_view->gop_id = ref.gop_id();
    out_view->chunk_index = ref.chunk_index();
    out_view->duration_us = ref.duration_us();
    out_view->flags = ref.flags();
    out_view->internal_ref = ref.detach();
}

void fill_gop_info(const GopEntry& entry, sc_gop_info_t* out_info) noexcept {
    std::memset(out_info, 0, sizeof(*out_info));
    out_info->gop_id = entry.gop_id;
    out_info->start_pts_us = entry.start_pts_us;
    out_info->end_pts_us = entry.end_pts_us;
    out_info->byte_offset = entry.byte_offset;
    out_info->byte_length = entry.byte_length;
    out_info->audio_sync_offset = entry.audio_sync_offset;
    out_info->audio_sync_pts_us = entry.audio_sync_pts_us;
    out_info->first_chunk_index = entry.first_chunk_index;
    out_info->chunk_count = entry.chunk_count;
    out_info->ref_count = entry.ref_count;
    out_info->spilled = entry.spilled;
}

} // namespace

extern "C" {

uint32_t sc_abi_version(void) {
    return SC_ABI_VERSION_PACKED;
}

void sc_config_default(sc_config_t* cfg) {
    if (cfg == nullptr) {
        return;
    }
    std::memset(cfg, 0, sizeof(*cfg));
    cfg->ring_cache_bytes = 128u * 1024u * 1024u;
    cfg->audio_ring_frames = 8192u;
    cfg->mmap_spillover_bytes = 0;
    cfg->mmap_spillover_path = nullptr;
    cfg->audio_sample_rate = 48000u;
    cfg->audio_channels = 2u;
    cfg->max_clients = 32u;
    cfg->client_queue_depth = 128u;
    cfg->max_gops = 0;
    cfg->max_chunks = 0;
    cfg->target_latency_ms = 150u;
    cfg->low_watermark_ms = 40u;
    cfg->enable_multicast = 0;
    cfg->live_mode = 1;
    cfg->enable_mmap_spillover = 0;
}

sc_engine_t* sc_engine_create(const sc_config_t* cfg) {
    if (cfg == nullptr) {
        return nullptr;
    }
    SC_ABI_TRY
        auto* eng = new (std::nothrow) sc_engine();
        if (eng == nullptr) {
            return nullptr;
        }
        EngineConfig ecfg;
        ecfg.ring_cache_bytes = cfg->ring_cache_bytes;
        ecfg.audio_ring_frames = cfg->audio_ring_frames;
        ecfg.mmap_spillover_bytes = cfg->mmap_spillover_bytes;
        ecfg.mmap_spillover_path = cfg->mmap_spillover_path;
        ecfg.audio_sample_rate = cfg->audio_sample_rate;
        ecfg.audio_channels = cfg->audio_channels;
        ecfg.max_clients = cfg->max_clients;
        ecfg.max_gops = cfg->max_gops;
        ecfg.max_chunks = cfg->max_chunks;
        ecfg.target_latency_ms = cfg->target_latency_ms;
        ecfg.low_watermark_ms = cfg->low_watermark_ms;
        ecfg.enable_multicast = (cfg->enable_multicast != 0);
        ecfg.live_mode = (cfg->live_mode != 0);
        ecfg.enable_mmap_spillover = (cfg->enable_mmap_spillover != 0);

        if (eng->impl.init(ecfg) != ErrorCode::Ok) {
            delete eng;
            return nullptr;
        }
#if defined(SC_HAVE_TRANSPORT)
        const uint32_t max_cli = cfg->max_clients == 0u ? 32u : cfg->max_clients;
        const uint32_t q_depth = cfg->client_queue_depth == 0u ? 128u : cfg->client_queue_depth;
        if (eng->router.init(max_cli, q_depth, q_depth) != ErrorCode::Ok) {
            delete eng;
            return nullptr;
        }
#endif
        return eng;
    SC_ABI_CATCH(nullptr)
}

void sc_engine_destroy(sc_engine_t* eng) {
    if (eng == nullptr) {
        return;
    }
    SC_ABI_TRY
        delete eng;
    SC_ABI_CATCH_VOID
}

int sc_chunk_retain(const sc_chunk_view_t* src, sc_chunk_view_t* out_copy) {
    if (src == nullptr || out_copy == nullptr || src->internal_ref == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        auto* cb = static_cast<streamcore::ChunkControlBlock*>(src->internal_ref);
        ChunkRef retained = ChunkRef::retain_from_live(cb);
        fill_chunk_view(static_cast<ChunkRef&&>(retained), out_copy);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

void sc_chunk_release(sc_chunk_view_t* view) {
    if (view == nullptr) {
        return;
    }
    SC_ABI_TRY
        if (view->internal_ref != nullptr) {
            auto* cb = static_cast<streamcore::ChunkControlBlock*>(view->internal_ref);
            ChunkRef::release_raw(cb);
        }
        view->data = nullptr;
        view->len = 0;
        view->internal_ref = nullptr;
    SC_ABI_CATCH_VOID
}

int sc_engine_ingest_chunk(sc_engine_t* eng,
                           const sc_chunk_desc_t* desc,
                           const uint8_t* data,
                           size_t len,
                           sc_chunk_view_t* out_view) {
    if (eng == nullptr || desc == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        ChunkDesc cdesc;
        cdesc.pts_us = desc->pts_us;
        cdesc.dts_us = desc->dts_us;
        cdesc.duration_us = desc->duration_us;
        cdesc.track_mask = desc->track_mask;
        cdesc.frame_type = to_cpp_frame_type(desc->frame_type);
        cdesc.flags = desc->flags;

        ChunkRef ref;
        ErrorCode rc = eng->impl.ingest_chunk(cdesc, data, len, out_view != nullptr ? &ref : nullptr);
        if (rc != ErrorCode::Ok) {
            if (out_view != nullptr) {
                std::memset(out_view, 0, sizeof(*out_view));
            }
            return static_cast<int>(rc);
        }
        if (out_view != nullptr) {
            fill_chunk_view(static_cast<ChunkRef&&>(ref), out_view);
        }
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_get_gop_by_id(const sc_engine_t* eng,
                            uint64_t gop_id,
                            sc_gop_info_t* out_info) {
    if (eng == nullptr || out_info == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        GopEntry entry;
        ErrorCode rc = eng->impl.get_gop_by_id(gop_id, &entry, nullptr);
        if (rc != ErrorCode::Ok) {
            return static_cast<int>(rc);
        }
        fill_gop_info(entry, out_info);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_get_gop_by_pts(const sc_engine_t* eng,
                             int64_t pts_us,
                             sc_gop_info_t* out_info) {
    if (eng == nullptr || out_info == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        GopEntry entry;
        ErrorCode rc = eng->impl.get_gop_by_pts(pts_us, &entry, nullptr);
        if (rc != ErrorCode::Ok) {
            return static_cast<int>(rc);
        }
        fill_gop_info(entry, out_info);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_get_chunk(const sc_engine_t* eng,
                        uint64_t chunk_index,
                        sc_chunk_view_t* out_view) {
    if (eng == nullptr || out_view == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        ChunkRef ref;
        ErrorCode rc = eng->impl.get_chunk(chunk_index, &ref);
        if (rc != ErrorCode::Ok) {
            std::memset(out_view, 0, sizeof(*out_view));
            return static_cast<int>(rc);
        }
        fill_chunk_view(static_cast<ChunkRef&&>(ref), out_view);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_get_gop_chunks(const sc_engine_t* eng,
                             uint64_t gop_id,
                             uint32_t track_mask,
                             sc_chunk_view_t* out_views,
                             size_t max_views,
                             size_t* out_count) {
    if (eng == nullptr || out_count == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    *out_count = 0;
    SC_ABI_TRY
        if (out_views == nullptr || max_views == 0) {
            ErrorCode rc = eng->impl.get_gop_chunks(gop_id, track_mask, nullptr, 0, out_count);
            return static_cast<int>(rc);
        }

        // Process in bounded stack batches to avoid heap allocation across the ABI.
        static constexpr size_t kBatchSize = 64u;
        ChunkRef batch[kBatchSize];
        size_t total = 0;
        if (max_views <= kBatchSize) {
            ErrorCode rc = eng->impl.get_gop_chunks(gop_id, track_mask, batch, max_views, &total);
            if (rc != ErrorCode::Ok) {
                return static_cast<int>(rc);
            }
            const size_t fill_n = total < max_views ? total : max_views;
            for (size_t i = 0; i < fill_n; ++i) {
                fill_chunk_view(static_cast<ChunkRef&&>(batch[i]), &out_views[i]);
            }
            *out_count = total;
            return SC_OK;
        }

        // Fallback for large callers (> 64 chunks in one GOP): iterate via GOP info.
        GopEntry entry;
        ErrorCode rc = eng->impl.get_gop_by_id(gop_id, &entry, nullptr);
        if (rc != ErrorCode::Ok) {
            return static_cast<int>(rc);
        }
        size_t written = 0;
        for (uint64_t i = 0; i < entry.chunk_count; ++i) {
            ChunkRef ref;
            if (eng->impl.get_chunk(entry.first_chunk_index + i, &ref) != ErrorCode::Ok) {
                continue;
            }
            if ((ref.track_mask() & track_mask) == 0u) {
                continue;
            }
            if (written < max_views) {
                fill_chunk_view(static_cast<ChunkRef&&>(ref), &out_views[written]);
                ++written;
            }
            ++total;
        }
        *out_count = total;
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

size_t sc_engine_audio_write_pcm(sc_engine_t* eng,
                                 const float* interleaved_pcm,
                                 size_t frame_count) {
    if (eng == nullptr) {
        return 0;
    }
    return eng->impl.write_audio_pcm(interleaved_pcm, frame_count);
}

size_t sc_engine_audio_read_pcm(sc_engine_t* eng,
                                float* out_interleaved_pcm,
                                size_t frame_count) {
    if (eng == nullptr) {
        return 0;
    }
    return eng->impl.read_audio_pcm(out_interleaved_pcm, frame_count);
}

int sc_engine_set_audio_output_latency_us(sc_engine_t* eng, int64_t d_out_us) {
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    return static_cast<int>(eng->impl.set_audio_output_latency_us(d_out_us));
}

int64_t sc_engine_get_local_video_offset_us(const sc_engine_t* eng) {
    if (eng == nullptr) {
        return 0;
    }
    return eng->impl.get_local_video_offset_us();
}

int sc_engine_start(sc_engine_t* eng, int64_t now_us) {
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        (void)eng->impl.start(now_us);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_stop(sc_engine_t* eng, int64_t now_us) {
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        (void)eng->impl.stop(now_us);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_set_rate(sc_engine_t* eng, float rate) {
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        (void)eng->impl.set_rate(rate);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_seek_pts(sc_engine_t* eng, int64_t target_pts_us) {
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        (void)eng->impl.seek_pts(target_pts_us);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_update_network_metrics(sc_engine_t* eng, const sc_net_metrics_t* metrics) {
    if (eng == nullptr || metrics == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        NetMetrics m;
        m.packet_loss_rate = metrics->packet_loss_rate;
        m.jitter_ms = metrics->jitter_ms;
        m.buffer_level_ms = metrics->buffer_level_ms;
        m.now_us = metrics->now_us;
        m.network_restored = (metrics->network_restored != 0);
        (void)eng->impl.update_network_metrics(m);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

sc_fsm_state_t sc_engine_get_state(const sc_engine_t* eng) {
    if (eng == nullptr) {
        return SC_FSM_IDLE;
    }
    SC_ABI_TRY
        return to_c_fsm_state(eng->impl.fsm_state());
    SC_ABI_CATCH(SC_FSM_IDLE)
}

int sc_engine_get_telemetry(const sc_engine_t* eng, sc_telemetry_t* out_telemetry) {
    if (eng == nullptr || out_telemetry == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        EngineTelemetry t = eng->impl.telemetry();
        std::memset(out_telemetry, 0, sizeof(*out_telemetry));
        out_telemetry->fsm_state = to_c_fsm_state(t.fsm.state);
        out_telemetry->prev_fsm_state = to_c_fsm_state(t.fsm.prev_state);
        out_telemetry->current_rate = t.fsm.requested_rate;
        out_telemetry->resample_ratio = t.fsm.resample_ratio;
        out_telemetry->audio_crossfade_ms = t.fsm.audio_crossfade_ms;
        out_telemetry->fsm_transitions = t.fsm.transitions;
        out_telemetry->dropped_b_frames = t.fsm.dropped_b_frames;
        out_telemetry->dropped_p_frames = t.fsm.dropped_p_frames;
        out_telemetry->dropped_audio_frames = t.fsm.dropped_audio_frames;
        out_telemetry->plc_invocations = t.fsm.plc_activations;
        out_telemetry->reverse_gop_prefetches = t.fsm.reverse_gop_prefetches;
        out_telemetry->arena_bytes_used = t.arena.ram_bytes_used;
        out_telemetry->arena_bytes_capacity = t.arena.ram_bytes_capacity;
        out_telemetry->arena_spilled_bytes = t.arena.spilled_bytes_used;
        out_telemetry->arena_spilled_gops = t.arena.spilled_gops;
        out_telemetry->arena_evicted_gops = t.arena.evicted_gops;
        out_telemetry->arena_pinned_rejections = t.arena.pinned_rejections;
        out_telemetry->live_gops = t.arena.live_gops;
        out_telemetry->live_chunks = t.arena.live_chunks;
        out_telemetry->audio_underruns = t.audio_underruns;
        out_telemetry->audio_overruns = t.audio_overruns;
        out_telemetry->audio_output_latency_us = t.audio_output_latency_us;
        out_telemetry->local_video_offset_us = t.local_video_offset_us;
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
}

int sc_engine_subscribe(sc_engine_t* eng,
                        uint32_t track_mask,
                        int64_t start_offset_us,
                        uint32_t* out_client_id) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr || out_client_id == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        ErrorCode rc = eng->router.subscribe(track_mask, start_offset_us, &eng->impl.arena(), out_client_id);
        return static_cast<int>(rc);
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)track_mask;
    (void)start_offset_us;
    (void)out_client_id;
    return SC_ERR_INVALID_STATE;
#endif
}

int sc_engine_unsubscribe(sc_engine_t* eng, uint32_t client_id) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        return static_cast<int>(eng->router.unsubscribe(client_id));
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)client_id;
    return SC_ERR_INVALID_STATE;
#endif
}

int sc_engine_set_client_tracks(sc_engine_t* eng,
                                uint32_t client_id,
                                uint32_t track_mask) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        return static_cast<int>(eng->router.set_client_tracks(client_id, track_mask));
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)client_id;
    (void)track_mask;
    return SC_ERR_INVALID_STATE;
#endif
}

int sc_engine_publish_chunk(sc_engine_t* eng,
                            const sc_chunk_desc_t* desc,
                            const uint8_t* data,
                            size_t len,
                            sc_chunk_view_t* out_view) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr || desc == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        ChunkDesc cdesc;
        cdesc.pts_us = desc->pts_us;
        cdesc.dts_us = desc->dts_us;
        cdesc.duration_us = desc->duration_us;
        cdesc.track_mask = desc->track_mask;
        cdesc.frame_type = to_cpp_frame_type(desc->frame_type);
        cdesc.flags = desc->flags;

        ChunkRef ref;
        ErrorCode rc = eng->impl.ingest_chunk(cdesc, data, len, &ref);
        // The oldest GOP may be pinned only by refs queued for clients that stopped
        // reading. Take those back rather than fail ingest for every other client.
        if (rc == ErrorCode::ArenaPinned) {
            const uint64_t latest = eng->impl.arena().latest_gop_id();
            for (uint64_t gid = eng->impl.arena().oldest_gop_id();
                 rc == ErrorCode::ArenaPinned && gid <= latest; ++gid) {
                if (eng->router.release_gops_through(gid) != 0u) {
                    rc = eng->impl.ingest_chunk(cdesc, data, len, &ref);
                }
            }
        }
        if (rc != ErrorCode::Ok) {
            if (out_view != nullptr) {
                std::memset(out_view, 0, sizeof(*out_view));
            }
            return static_cast<int>(rc);
        }
        (void)eng->router.publish(ref);
        if (out_view != nullptr) {
            fill_chunk_view(static_cast<ChunkRef&&>(ref), out_view);
        }
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)desc;
    (void)data;
    (void)len;
    (void)out_view;
    return SC_ERR_INVALID_STATE;
#endif
}

int sc_engine_client_poll_chunk(sc_engine_t* eng,
                                uint32_t client_id,
                                sc_chunk_view_t* out_view) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr || out_view == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        ChunkRef ref;
        ErrorCode rc = eng->router.try_pop_next(client_id, &ref);
        if (rc != ErrorCode::Ok) {
            std::memset(out_view, 0, sizeof(*out_view));
            return static_cast<int>(rc);
        }
        fill_chunk_view(static_cast<ChunkRef&&>(ref), out_view);
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)client_id;
    (void)out_view;
    return SC_ERR_INVALID_STATE;
#endif
}

int sc_engine_get_client_stats(const sc_engine_t* eng,
                               uint32_t client_id,
                               sc_client_stats_t* out_stats) {
#if defined(SC_HAVE_TRANSPORT)
    if (eng == nullptr || out_stats == nullptr) {
        return SC_ERR_INVALID_ARG;
    }
    SC_ABI_TRY
        streamcore::transport::RouterClientStats rs;
        ErrorCode rc = eng->router.get_client_stats(client_id, &rs);
        if (rc != ErrorCode::Ok) {
            return static_cast<int>(rc);
        }
        std::memset(out_stats, 0, sizeof(*out_stats));
        out_stats->client_id = rs.client_id;
        out_stats->track_mask = rs.track_mask;
        out_stats->queue_depth_audio = rs.queue_depth_audio;
        out_stats->queue_depth_video = rs.queue_depth_video;
        out_stats->delivered_chunks = rs.delivered_chunks;
        out_stats->delivered_bytes = rs.delivered_bytes;
        out_stats->dropped_b_frames = rs.dropped_b_frames;
        out_stats->dropped_p_frames = rs.dropped_p_frames;
        out_stats->dropped_video_other = rs.dropped_video_other;
        out_stats->dropped_audio_frames = rs.dropped_audio_frames;
        out_stats->active = rs.active;
        return SC_OK;
    SC_ABI_CATCH(SC_ERR_INTERNAL)
#else
    (void)eng;
    (void)client_id;
    (void)out_stats;
    return SC_ERR_INVALID_STATE;
#endif
}

} // extern "C"
