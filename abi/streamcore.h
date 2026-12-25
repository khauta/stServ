#ifndef STREAMCORE_ABI_H
#define STREAMCORE_ABI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SC_BUILDING_DLL)
#    define SC_API __declspec(dllexport)
#  elif defined(SC_USE_DLL)
#    define SC_API __declspec(dllimport)
#  else
#    define SC_API
#  endif
#elif defined(__GNUC__) || defined(__clang__)
#  define SC_API __attribute__((visibility("default")))
#else
#  define SC_API
#endif

#define SC_ABI_VERSION_MAJOR 0u
#define SC_ABI_VERSION_MINOR 2u
#define SC_ABI_VERSION_PATCH 0u
#define SC_ABI_VERSION_PACKED \
    ((SC_ABI_VERSION_MAJOR << 16) | (SC_ABI_VERSION_MINOR << 8) | SC_ABI_VERSION_PATCH)

/* Opaque handles: zero C++ types or exceptions ever cross this boundary. */
typedef struct sc_engine sc_engine_t;
typedef struct sc_session sc_session_t;

/* Error codes (0 = success, negative = failure). */
typedef enum sc_error {
    SC_OK = 0,
    SC_ERR_INVALID_ARG = -1,
    SC_ERR_NO_MEMORY = -2,
    SC_ERR_ARENA_FULL = -3,
    SC_ERR_ARENA_PINNED = -4,
    SC_ERR_NOT_FOUND = -5,
    SC_ERR_WOULD_BLOCK = -6,
    SC_ERR_INVALID_STATE = -7,
    SC_ERR_IO = -8,
    SC_ERR_MMAP = -9,
    SC_ERR_INTERNAL = -10
} sc_error_t;

/* Per-client and per-chunk track subscription bitmask. */
typedef enum sc_track_mask {
    SC_TRACK_NONE = 0,
    SC_TRACK_AUDIO = 1u << 0,
    SC_TRACK_VIDEO = 1u << 1,
    SC_TRACK_ALL = SC_TRACK_AUDIO | SC_TRACK_VIDEO
} sc_track_mask_t;

/* Frame classification used for GOP indexing and congestion shedding. */
typedef enum sc_frame_type {
    SC_FRAME_AUDIO = 0,
    SC_FRAME_VIDEO_I = 1,
    SC_FRAME_VIDEO_P = 2,
    SC_FRAME_VIDEO_B = 3,
    SC_FRAME_METADATA = 4
} sc_frame_type_t;

/* Bitflags on media chunks. */
typedef enum sc_chunk_flags {
    SC_CHUNK_FLAG_NONE = 0,
    SC_CHUNK_FLAG_KEYFRAME = 1u << 0,
    SC_CHUNK_FLAG_AUDIO = 1u << 1,
    SC_CHUNK_FLAG_VIDEO = 1u << 2,
    SC_CHUNK_FLAG_EOS = 1u << 3,
    SC_CHUNK_FLAG_DISCONTINUITY = 1u << 4,
    SC_CHUNK_FLAG_MMAP_BACKED = 1u << 5,
    SC_CHUNK_FLAG_B_FRAME = 1u << 6,
    SC_CHUNK_FLAG_P_FRAME = 1u << 7
} sc_chunk_flags_t;

/* Strict 7-State Deterministic Stream FSM. */
typedef enum sc_fsm_state {
    SC_FSM_IDLE = 0,
    SC_FSM_PREBUFFERING = 1,
    SC_FSM_PLAY_FORWARD = 2,
    SC_FSM_SCRUB_FORWARD = 3,
    SC_FSM_SCRUB_BACKWARD = 4,
    SC_FSM_CONGESTION_GUARD = 5,
    SC_FSM_RECOVERING = 6
} sc_fsm_state_t;

/* Zero-copy immutable chunk view handed to Rust ChunkGuard / Python memoryview. */
typedef struct sc_chunk_view {
    const uint8_t* data;
    size_t len;
    int64_t pts_us;
    int64_t dts_us;
    uint64_t gop_id;
    uint64_t chunk_index;
    uint32_t duration_us;
    uint32_t flags;
    void* internal_ref; /* Opaque intrusive refcount handle. */
} sc_chunk_view_t;

/* Metadata descriptor when ingesting a media chunk into the arena. */
typedef struct sc_chunk_desc {
    int64_t pts_us;
    int64_t dts_us;
    uint32_t duration_us;
    uint32_t track_mask;
    uint32_t frame_type; /* sc_frame_type_t */
    uint32_t flags;      /* sc_chunk_flags_t */
} sc_chunk_desc_t;

/* Snapshot of a GOP index entry inside the circular ring arena. */
typedef struct sc_gop_info {
    uint64_t gop_id;
    int64_t start_pts_us;
    int64_t end_pts_us;
    uint64_t byte_offset;
    uint64_t byte_length;
    uint64_t audio_sync_offset;
    int64_t audio_sync_pts_us;
    uint64_t first_chunk_index;
    uint64_t chunk_count;
    uint32_t ref_count;
    uint8_t spilled;
    uint8_t reserved[3];
} sc_gop_info_t;

/* Engine creation configuration (POD). */
typedef struct sc_config {
    size_t ring_cache_bytes;      /* RAM budget for GOP ring arena (e.g., 128 MiB). */
    size_t audio_ring_frames;     /* Lock-free SPSC audio ring depth in PCM frames. */
    size_t mmap_spillover_bytes;  /* Optional mmap spillover capacity (0 = disabled). */
    const char* mmap_spillover_path; /* File path for mmap spillover when enabled. */
    uint32_t audio_sample_rate;   /* e.g., 48000 Hz. */
    uint32_t audio_channels;      /* e.g., 2 channels. */
    uint32_t max_clients;         /* e.g., 32 for edge hub. */
    uint32_t client_queue_depth;  /* Per-client audio/video queue depth (0 = default 128). */
    uint32_t max_gops;            /* GOP index pool capacity (0 = auto-size). */
    uint32_t max_chunks;          /* Chunk metadata pool capacity (0 = auto-size). */
    uint32_t target_latency_ms;   /* Prebuffer watermark (e.g., 150 ms LAN / 500 ms WAN). */
    uint32_t low_watermark_ms;    /* Trigger for CONGESTION_GUARD (e.g., 40 ms). */
    uint8_t enable_multicast;     /* 0 or 1. */
    uint8_t live_mode;            /* 1 = live edge IDR catch-up, 0 = VOD/catchup rate. */
    uint8_t enable_mmap_spillover;/* 0 or 1. */
    uint8_t reserved;
} sc_config_t;

/* Network health observation fed into the FSM. */
typedef struct sc_net_metrics {
    float packet_loss_rate;   /* [0.0, 1.0]. */
    float jitter_ms;          /* Smoothed RFC 3550-style interarrival jitter (ms). */
    float buffer_level_ms;    /* Current buffered playout depth (ms). */
    int64_t now_us;           /* Monotonic timestamp (us). */
    uint8_t network_restored; /* Non-zero when transport signals link recovery. */
    uint8_t reserved[7];
} sc_net_metrics_t;

/* Read-only telemetry snapshot (POD). */
typedef struct sc_telemetry {
    sc_fsm_state_t fsm_state;
    sc_fsm_state_t prev_fsm_state;
    float current_rate;
    double resample_ratio;
    float audio_crossfade_ms;
    uint64_t fsm_transitions;
    uint64_t dropped_b_frames;
    uint64_t dropped_p_frames;
    uint64_t dropped_audio_frames;
    uint64_t plc_invocations;
    uint64_t reverse_gop_prefetches;
    uint64_t arena_bytes_used;
    uint64_t arena_bytes_capacity;
    uint64_t arena_spilled_bytes;
    uint64_t arena_spilled_gops;
    uint64_t arena_evicted_gops;
    uint64_t arena_pinned_rejections;
    uint64_t live_gops;
    uint64_t live_chunks;
    uint64_t audio_underruns;
    uint64_t audio_overruns;
    int64_t audio_output_latency_us; /* Measured hardware/BT latency (D_out). */
    int64_t local_video_offset_us;   /* Video render delay offset for lip-sync. */
} sc_telemetry_t;

/* Per-client zero-copy fan-out router telemetry snapshot (POD). */
typedef struct sc_client_stats {
    uint32_t client_id;
    uint32_t track_mask;
    uint32_t queue_depth_audio;
    uint32_t queue_depth_video;
    uint64_t delivered_chunks;
    uint64_t delivered_bytes;
    uint64_t dropped_b_frames;
    uint64_t dropped_p_frames;
    uint64_t dropped_video_other;
    uint64_t dropped_audio_frames;
    uint8_t active;
    uint8_t reserved[7];
} sc_client_stats_t;

/* --------------------------------------------------------------------------
 * Version & Config Defaults
 * -------------------------------------------------------------------------- */
SC_API uint32_t sc_abi_version(void);
SC_API void sc_config_default(sc_config_t* cfg);

/* --------------------------------------------------------------------------
 * Lifecycle
 * -------------------------------------------------------------------------- */
SC_API sc_engine_t* sc_engine_create(const sc_config_t* cfg);
SC_API void sc_engine_destroy(sc_engine_t* eng);

/* --------------------------------------------------------------------------
 * Zero-Copy Chunk Reference Counting
 * -------------------------------------------------------------------------- */
SC_API int sc_chunk_retain(const sc_chunk_view_t* src, sc_chunk_view_t* out_copy);
SC_API void sc_chunk_release(sc_chunk_view_t* view);

/* --------------------------------------------------------------------------
 * GOP-Indexed Ring Arena Ingest & Lookup
 * -------------------------------------------------------------------------- */
SC_API int sc_engine_ingest_chunk(sc_engine_t* eng,
                                  const sc_chunk_desc_t* desc,
                                  const uint8_t* data,
                                  size_t len,
                                  sc_chunk_view_t* out_view);

SC_API int sc_engine_get_gop_by_id(const sc_engine_t* eng,
                                   uint64_t gop_id,
                                   sc_gop_info_t* out_info);

SC_API int sc_engine_get_gop_by_pts(const sc_engine_t* eng,
                                    int64_t pts_us,
                                    sc_gop_info_t* out_info);

SC_API int sc_engine_get_chunk(const sc_engine_t* eng,
                               uint64_t chunk_index,
                               sc_chunk_view_t* out_view);

SC_API int sc_engine_get_gop_chunks(const sc_engine_t* eng,
                                    uint64_t gop_id,
                                    uint32_t track_mask,
                                    sc_chunk_view_t* out_views,
                                    size_t max_views,
                                    size_t* out_count);

/* --------------------------------------------------------------------------
 * Real-Time Lock-Free SPSC Audio Path & Lip-Sync Compensation
 * (No malloc, no mutex, no file/socket I/O on either call.)
 * -------------------------------------------------------------------------- */
SC_API size_t sc_engine_audio_write_pcm(sc_engine_t* eng,
                                        const float* interleaved_pcm,
                                        size_t frame_count);

SC_API size_t sc_engine_audio_read_pcm(sc_engine_t* eng,
                                       float* out_interleaved_pcm,
                                       size_t frame_count);

SC_API int sc_engine_set_audio_output_latency_us(sc_engine_t* eng, int64_t d_out_us);
SC_API int64_t sc_engine_get_local_video_offset_us(const sc_engine_t* eng);

/* --------------------------------------------------------------------------
 * Playback, Bidirectional Scrubbing & Deterministic FSM Control
 * -------------------------------------------------------------------------- */
SC_API int sc_engine_start(sc_engine_t* eng, int64_t now_us);
SC_API int sc_engine_stop(sc_engine_t* eng, int64_t now_us);
SC_API int sc_engine_set_rate(sc_engine_t* eng, float rate);
SC_API int sc_engine_seek_pts(sc_engine_t* eng, int64_t target_pts_us);
SC_API int sc_engine_update_network_metrics(sc_engine_t* eng, const sc_net_metrics_t* metrics);
SC_API sc_fsm_state_t sc_engine_get_state(const sc_engine_t* eng);
SC_API int sc_engine_get_telemetry(const sc_engine_t* eng, sc_telemetry_t* out_telemetry);

/* --------------------------------------------------------------------------
 * Zero-Copy Multi-Client Fan-Out Router (Audio-First Priority & Track Masks)
 * -------------------------------------------------------------------------- */
SC_API int sc_engine_subscribe(sc_engine_t* eng,
                               uint32_t track_mask,
                               int64_t start_offset_us,
                               uint32_t* out_client_id);

SC_API int sc_engine_unsubscribe(sc_engine_t* eng, uint32_t client_id);

SC_API int sc_engine_set_client_tracks(sc_engine_t* eng,
                                       uint32_t client_id,
                                       uint32_t track_mask);

/* Ingest ONCE into the GOP ring arena and push lightweight ChunkRefs to every
 * matching subscriber with zero payload duplication. */
SC_API int sc_engine_publish_chunk(sc_engine_t* eng,
                                   const sc_chunk_desc_t* desc,
                                   const uint8_t* data,
                                   size_t len,
                                   sc_chunk_view_t* out_view);

/* Dequeue next highest-priority zero-copy ChunkView (Audio before Video).
 * Returns SC_ERR_WOULD_BLOCK when both queues are empty. */
SC_API int sc_engine_client_poll_chunk(sc_engine_t* eng,
                                       uint32_t client_id,
                                       sc_chunk_view_t* out_view);

SC_API int sc_engine_get_client_stats(const sc_engine_t* eng,
                                      uint32_t client_id,
                                      sc_client_stats_t* out_stats);

#ifdef __cplusplus
}
#endif

#endif /* STREAMCORE_ABI_H */
