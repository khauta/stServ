#ifndef STREAMCORE_CORE_FSM_STREAM_FSM_HPP
#define STREAMCORE_CORE_FSM_STREAM_FSM_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore {

/**
 * Strict 7-State Deterministic Stream Engine FSM.
 */
enum class FsmState : uint8_t {
    Idle = 0,
    Prebuffering = 1,
    PlayForward = 2,
    ScrubForward = 3,
    ScrubBackward = 4,
    CongestionGuard = 5,
    Recovering = 6
};

[[nodiscard]] const char* fsm_state_name(FsmState state) noexcept;

struct FsmConfig {
    float target_latency_ms = 150.0f;
    float low_watermark_ms = 40.0f;
    float recover_watermark_ms = 100.0f;
    float high_jitter_ms = 120.0f;
    float loss_enter_threshold = 0.03f;   // 3% packet loss enters CONGESTION_GUARD
    float loss_severe_threshold = 0.10f;  // 10% packet loss sheds P-frames too
    float loss_exit_threshold = 0.015f;   // <1.5% allows exit to RECOVERING
    int64_t recovery_hold_us = 100000;    // 100 ms hysteresis before exiting congestion
    float min_rate = -4.0f;
    float max_rate = 4.0f;
    float scrub_crossfade_ms = 5.0f;
    float reverse_crossfade_ms = 4.0f;
    float recover_catchup_rate = 1.05f;
    bool live_mode = true;
};

struct NetMetrics {
    float packet_loss_rate = 0.0f; // [0.0, 1.0]
    float jitter_ms = 0.0f;
    float buffer_level_ms = 0.0f;
    int64_t now_us = 0;
    bool network_restored = false;
};

struct FrameMeta {
    uint64_t chunk_index = 0;
    uint64_t gop_id = 0;
    int64_t pts_us = 0;
    FrameType frame_type = FrameType::Metadata;
    uint32_t track_mask = kTrackNone;
    bool is_keyframe = false;
};

struct FsmAction {
    FsmState state = FsmState::Idle;
    double resample_ratio = 1.0;        // Adaptive drift ratio (clamped ±0.05% in PLAY/CONGESTION)
    float effective_rate = 0.0f;
    float audio_crossfade_ms = 0.0f;    // 2–5 ms Hann crossfade when scrubbing/recovering
    bool emit_keyframes_only = false;   // SCRUB_FORWARD > 2.0x or severe congestion
    bool shed_b_frames = false;         // CONGESTION_GUARD level 1+
    bool shed_p_frames = false;         // CONGESTION_GUARD level 2
    bool protect_audio = true;          // Always true: audio is never shed first
    bool engage_plc = false;            // Activate audio PLC during loss/starvation
    bool awaiting_idr = false;          // RECOVERING in live mode until clean IDR arrives
    bool request_reverse_decode = false;
    bool request_prefetch_prev_gop = false;
    uint64_t prefetch_gop_id = 0;
    bool mute_audio_scrub = false;
};

/**
 * Bounded Reverse Decode Window for smooth SCRUB_BACKWARD GOP traversal.
 * Zero heap allocation: holds decoded frame descriptors for GOP[N] while
 * signaling asynchronous prefetch of GOP[N-1].
 */
struct ReverseDecodeWindow {
    static constexpr size_t kMaxFramesPerGop = 256u;

    uint64_t current_gop_id = 0;
    uint64_t prefetch_gop_id = 0;
    uint64_t prefetched_ready_gop_id = 0;
    size_t frame_count = 0;
    size_t emit_cursor = 0; // Counts down from frame_count to 0
    FrameMeta frames[kMaxFramesPerGop]{};
    bool has_current = false;
    bool prefetch_in_flight = false;
    bool has_prefetched_ready = false;
    bool reached_start_boundary = false;

    void reset() noexcept {
        current_gop_id = 0;
        prefetch_gop_id = 0;
        prefetched_ready_gop_id = 0;
        frame_count = 0;
        emit_cursor = 0;
        has_current = false;
        prefetch_in_flight = false;
        has_prefetched_ready = false;
        reached_start_boundary = false;
    }

    /* Load GOP[N] frames (stored forward order) to emit in reverse order (k-1 .. 0). */
    bool load_gop(uint64_t gop_id, const FrameMeta* fwd_frames, size_t count) noexcept;

    /* Record completion of GOP[N-1] prefetch. */
    void mark_prefetch_ready(uint64_t gop_id) noexcept;

    /* Emit next frame in reverse order; returns false when GOP[N] is exhausted. */
    bool pop_reverse(FrameMeta& out_frame) noexcept;

    [[nodiscard]] bool exhausted() const noexcept { return !has_current || emit_cursor == 0; }
};

struct FsmTelemetry {
    FsmState state = FsmState::Idle;
    FsmState prev_state = FsmState::Idle;
    float requested_rate = 1.0f;
    double resample_ratio = 1.0;
    float audio_crossfade_ms = 0.0f;
    uint64_t transitions = 0;
    uint64_t dropped_b_frames = 0;
    uint64_t dropped_p_frames = 0;
    uint64_t dropped_audio_frames = 0;
    uint64_t dropped_recovery_frames = 0;
    uint64_t plc_activations = 0;
    uint64_t reverse_gop_loads = 0;
    uint64_t reverse_gop_prefetches = 0;
    uint64_t idr_recoveries = 0;
    int64_t last_seek_pts_us = 0;
    int64_t state_entered_us = 0;
};

/**
 * Deterministic 7-state FSM governing playback, bidirectional GOP scrubbing,
 * congestion shedding (B -> P -> protect Audio), PLC activation, and IDR recovery.
 * Zero heap allocations, zero mutexes, -fno-exceptions/-fno-rtti compatible.
 */
class StreamFsm {
public:
    StreamFsm() noexcept = default;

    void configure(const FsmConfig& cfg) noexcept;
    void reset() noexcept;

    /* Explicit control events. */
    FsmAction on_start(int64_t now_us) noexcept;
    FsmAction on_stop(int64_t now_us) noexcept;
    FsmAction on_set_rate(float rate, int64_t now_us) noexcept;
    FsmAction on_seek_pts(int64_t target_pts_us, int64_t now_us) noexcept;

    /* Periodic network/buffer observation tick. */
    FsmAction on_network_metrics(const NetMetrics& metrics) noexcept;

    /* Notify FSM that an audio packet was missing (triggers PLC tracking). */
    void on_audio_packet_missing() noexcept;

    /* Evaluate whether an incoming/queued frame should be forwarded or shed. */
    [[nodiscard]] bool should_emit_frame(const FrameMeta& frame) noexcept;

    /* Reverse Decode Window orchestration for SCRUB_BACKWARD. */
    bool begin_reverse_gop(uint64_t gop_id,
                           uint64_t oldest_gop_id,
                           const FrameMeta* fwd_frames,
                           size_t count) noexcept;
    bool pop_reverse_frame(FrameMeta& out_frame,
                           bool& out_need_prefetch,
                           uint64_t& out_prefetch_gop_id) noexcept;
    void mark_reverse_prefetch_ready(uint64_t gop_id) noexcept;

    [[nodiscard]] FsmState state() const noexcept { return state_; }
    [[nodiscard]] FsmState prev_state() const noexcept { return prev_state_; }
    [[nodiscard]] float requested_rate() const noexcept { return requested_rate_; }
    [[nodiscard]] const FsmAction& last_action() const noexcept { return last_action_; }
    [[nodiscard]] const FsmConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] const FsmTelemetry& telemetry() const noexcept { return telemetry_; }
    [[nodiscard]] const ReverseDecodeWindow& reverse_window() const noexcept { return reverse_window_; }

private:
    void transition_to(FsmState next, int64_t now_us) noexcept;
    [[nodiscard]] FsmState target_active_state_for_rate() const noexcept;
    [[nodiscard]] FsmAction build_action() noexcept;
    [[nodiscard]] bool is_congested(const NetMetrics& m) const noexcept;
    [[nodiscard]] bool can_leave_congestion(const NetMetrics& m) const noexcept;

    FsmConfig cfg_{};
    FsmState state_ = FsmState::Idle;
    FsmState prev_state_ = FsmState::Idle;
    float requested_rate_ = 1.0f;
    NetMetrics last_metrics_{};
    FsmAction last_action_{};
    ReverseDecodeWindow reverse_window_{};
    FsmTelemetry telemetry_{};

    bool healthy_hold_active_ = false;
    int64_t healthy_since_us_ = 0;
    bool awaiting_idr_ = false;
    bool severe_congestion_ = false;
    uint64_t oldest_known_gop_id_ = 0;
};

} // namespace streamcore

#endif // STREAMCORE_CORE_FSM_STREAM_FSM_HPP
