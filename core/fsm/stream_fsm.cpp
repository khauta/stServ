#include "core/fsm/stream_fsm.hpp"
#include "core/dsp/audio_dsp.hpp"

#include <cmath>

namespace streamcore {

namespace {

constexpr float kRateEpsilon = 1e-3f;

/* NaN compares false with everything, so it must be mapped into range explicitly. */
[[nodiscard]] float clamp_f(float v, float lo, float hi) noexcept {
    if (std::isnan(v)) {
        return lo <= 0.0f && hi >= 0.0f ? 0.0f : lo;
    }
    return v < lo ? lo : (v > hi ? hi : v);
}

} // namespace

const char* fsm_state_name(FsmState state) noexcept {
    switch (state) {
        case FsmState::Idle:
            return "IDLE";
        case FsmState::Prebuffering:
            return "PREBUFFERING";
        case FsmState::PlayForward:
            return "PLAY_FORWARD";
        case FsmState::ScrubForward:
            return "SCRUB_FORWARD";
        case FsmState::ScrubBackward:
            return "SCRUB_BACKWARD";
        case FsmState::CongestionGuard:
            return "CONGESTION_GUARD";
        case FsmState::Recovering:
            return "RECOVERING";
    }
    return "UNKNOWN";
}

// -----------------------------------------------------------------------------
// ReverseDecodeWindow
// -----------------------------------------------------------------------------
bool ReverseDecodeWindow::load_gop(uint64_t gop_id,
                                   const FrameMeta* fwd_frames,
                                   size_t count) noexcept {
    if (count > kMaxFramesPerGop || (count > 0 && fwd_frames == nullptr)) {
        return false;
    }
    current_gop_id = gop_id;
    frame_count = count;
    emit_cursor = count;
    for (size_t i = 0; i < count; ++i) {
        frames[i] = fwd_frames[i];
    }
    has_current = true;
    if (has_prefetched_ready && prefetched_ready_gop_id == gop_id) {
        has_prefetched_ready = false;
    }
    return true;
}

void ReverseDecodeWindow::mark_prefetch_ready(uint64_t gop_id) noexcept {
    if (prefetch_in_flight && prefetch_gop_id == gop_id) {
        prefetch_in_flight = false;
        has_prefetched_ready = true;
        prefetched_ready_gop_id = gop_id;
    }
}

bool ReverseDecodeWindow::pop_reverse(FrameMeta& out_frame) noexcept {
    if (!has_current || emit_cursor == 0) {
        return false;
    }
    --emit_cursor;
    out_frame = frames[emit_cursor];
    return true;
}

// -----------------------------------------------------------------------------
// StreamFsm
// -----------------------------------------------------------------------------
void StreamFsm::configure(const FsmConfig& cfg) noexcept {
    cfg_ = cfg;
    if (cfg_.target_latency_ms < 1.0f) {
        cfg_.target_latency_ms = 1.0f;
    }
    if (cfg_.low_watermark_ms > cfg_.target_latency_ms) {
        cfg_.low_watermark_ms = cfg_.target_latency_ms * 0.5f;
    }
    if (cfg_.recover_watermark_ms < cfg_.low_watermark_ms) {
        cfg_.recover_watermark_ms = cfg_.low_watermark_ms;
    }
    if (cfg_.recover_catchup_rate < 1.0f) {
        cfg_.recover_catchup_rate = 1.05f;
    }
    if (cfg_.scrub_crossfade_ms < kMinCrossfadeMs || cfg_.scrub_crossfade_ms > kMaxCrossfadeMs) {
        cfg_.scrub_crossfade_ms = kMaxCrossfadeMs;
    }
    if (cfg_.reverse_crossfade_ms < kMinCrossfadeMs || cfg_.reverse_crossfade_ms > kMaxCrossfadeMs) {
        cfg_.reverse_crossfade_ms = 4.0f;
    }
}

void StreamFsm::reset() noexcept {
    state_ = FsmState::Idle;
    prev_state_ = FsmState::Idle;
    requested_rate_ = 1.0f;
    last_metrics_ = NetMetrics{};
    last_action_ = FsmAction{};
    reverse_window_.reset();
    telemetry_ = FsmTelemetry{};
    healthy_hold_active_ = false;
    healthy_since_us_ = 0;
    awaiting_idr_ = false;
    severe_congestion_ = false;
    oldest_known_gop_id_ = 0;
}

void StreamFsm::transition_to(FsmState next, int64_t now_us) noexcept {
    if (next == state_) {
        return;
    }
    prev_state_ = state_;
    state_ = next;
    ++telemetry_.transitions;
    telemetry_.prev_state = prev_state_;
    telemetry_.state = state_;
    telemetry_.state_entered_us = now_us;

    if (next == FsmState::Recovering) {
        awaiting_idr_ = cfg_.live_mode;
    } else if (next == FsmState::PlayForward || next == FsmState::Idle) {
        awaiting_idr_ = false;
        severe_congestion_ = false;
    }

    if (next != FsmState::ScrubBackward) {
        reverse_window_.reset();
    }
}

FsmState StreamFsm::target_active_state_for_rate() const noexcept {
    if (requested_rate_ < -kRateEpsilon) {
        return FsmState::ScrubBackward;
    }
    if (requested_rate_ > 1.0f + kRateEpsilon) {
        return FsmState::ScrubForward;
    }
    return FsmState::PlayForward;
}

bool StreamFsm::is_congested(const NetMetrics& m) const noexcept {
    return (m.packet_loss_rate > cfg_.loss_enter_threshold) ||
           (m.buffer_level_ms < cfg_.low_watermark_ms) ||
           (m.jitter_ms > cfg_.high_jitter_ms);
}

bool StreamFsm::can_leave_congestion(const NetMetrics& m) const noexcept {
    if (m.network_restored && m.packet_loss_rate <= cfg_.loss_exit_threshold) {
        return true;
    }
    return (m.packet_loss_rate <= cfg_.loss_exit_threshold) &&
           (m.buffer_level_ms >= cfg_.recover_watermark_ms) &&
           (m.jitter_ms <= cfg_.high_jitter_ms);
}

FsmAction StreamFsm::build_action() noexcept {
    FsmAction act;
    act.state = state_;
    act.protect_audio = true; // Non-negotiable invariant: never shed audio first.

    switch (state_) {
        case FsmState::Idle:
            act.effective_rate = 0.0f;
            act.resample_ratio = 1.0;
            act.audio_crossfade_ms = 0.0f;
            break;

        case FsmState::Prebuffering:
            act.effective_rate = 0.0f;
            act.resample_ratio = 1.0;
            act.audio_crossfade_ms = 0.0f;
            break;

        case FsmState::PlayForward:
            act.effective_rate = 1.0f;
            act.resample_ratio = DriftResampler::compute_drift_ratio(
                last_metrics_.buffer_level_ms, cfg_.target_latency_ms);
            act.audio_crossfade_ms = 0.0f;
            break;

        case FsmState::ScrubForward:
            act.effective_rate = requested_rate_;
            act.resample_ratio = 1.0;
            act.emit_keyframes_only = (requested_rate_ > 2.0f + kRateEpsilon);
            act.audio_crossfade_ms = cfg_.scrub_crossfade_ms; // 5 ms Hann crossfade
            act.mute_audio_scrub = (requested_rate_ > 2.0f + kRateEpsilon);
            break;

        case FsmState::ScrubBackward:
            act.effective_rate = requested_rate_;
            act.resample_ratio = 1.0;
            act.audio_crossfade_ms = cfg_.reverse_crossfade_ms; // 2–5 ms Hann crossfade
            act.request_reverse_decode = true;
            act.mute_audio_scrub = (std::fabs(requested_rate_) > 2.0f + kRateEpsilon);
            if (reverse_window_.has_current &&
                reverse_window_.current_gop_id > oldest_known_gop_id_ &&
                !reverse_window_.prefetch_in_flight &&
                !(reverse_window_.has_prefetched_ready &&
                  reverse_window_.prefetched_ready_gop_id == reverse_window_.current_gop_id - 1u)) {
                act.request_prefetch_prev_gop = true;
                act.prefetch_gop_id = reverse_window_.current_gop_id - 1u;
            }
            break;

        case FsmState::CongestionGuard:
            act.effective_rate = 1.0f;
            act.shed_b_frames = true;
            act.shed_p_frames = severe_congestion_;
            act.emit_keyframes_only = severe_congestion_;
            act.engage_plc = true;
            act.audio_crossfade_ms = 3.0f;
            act.resample_ratio = DriftResampler::compute_drift_ratio(
                last_metrics_.buffer_level_ms, cfg_.target_latency_ms);
            break;

        case FsmState::Recovering:
            act.awaiting_idr = awaiting_idr_;
            act.shed_b_frames = awaiting_idr_;
            act.shed_p_frames = awaiting_idr_;
            act.engage_plc = (last_metrics_.packet_loss_rate > 0.0f);
            act.audio_crossfade_ms = 3.0f;
            if (!cfg_.live_mode && last_metrics_.buffer_level_ms < cfg_.target_latency_ms) {
                act.effective_rate = cfg_.recover_catchup_rate; // 1.05x pitch-preserved catch-up
                act.resample_ratio = static_cast<double>(cfg_.recover_catchup_rate);
            } else {
                act.effective_rate = 1.0f;
                act.resample_ratio = DriftResampler::compute_drift_ratio(
                    last_metrics_.buffer_level_ms, cfg_.target_latency_ms);
            }
            break;
    }

    telemetry_.state = state_;
    telemetry_.prev_state = prev_state_;
    telemetry_.requested_rate = requested_rate_;
    telemetry_.resample_ratio = act.resample_ratio;
    telemetry_.audio_crossfade_ms = act.audio_crossfade_ms;
    last_action_ = act;
    return act;
}

FsmAction StreamFsm::on_start(int64_t now_us) noexcept {
    healthy_hold_active_ = false;
    severe_congestion_ = false;
    awaiting_idr_ = false;
    if (requested_rate_ <= 0.0f) {
        requested_rate_ = 1.0f;
    }
    transition_to(FsmState::Prebuffering, now_us);
    return build_action();
}

FsmAction StreamFsm::on_stop(int64_t now_us) noexcept {
    healthy_hold_active_ = false;
    severe_congestion_ = false;
    awaiting_idr_ = false;
    transition_to(FsmState::Idle, now_us);
    return build_action();
}

FsmAction StreamFsm::on_set_rate(float rate, int64_t now_us) noexcept {
    requested_rate_ = clamp_f(rate, cfg_.min_rate, cfg_.max_rate);
    if (std::fabs(requested_rate_) < kRateEpsilon) {
        requested_rate_ = 0.0f;
        return build_action();
    }

    switch (state_) {
        case FsmState::Idle:
            // Rate remembered; awaits on_start().
            break;
        case FsmState::Prebuffering:
            // Will enter target state once prebuffer watermark is met.
            break;
        case FsmState::PlayForward:
        case FsmState::ScrubForward:
        case FsmState::ScrubBackward:
        case FsmState::Recovering:
            transition_to(target_active_state_for_rate(), now_us);
            break;
        case FsmState::CongestionGuard:
            // Allow backward scrubbing through already-cached GOPs even while network is degraded.
            if (requested_rate_ < -kRateEpsilon) {
                transition_to(FsmState::ScrubBackward, now_us);
            }
            break;
    }
    return build_action();
}

FsmAction StreamFsm::on_seek_pts(int64_t target_pts_us, int64_t now_us) noexcept {
    telemetry_.last_seek_pts_us = target_pts_us;
    healthy_hold_active_ = false;
    severe_congestion_ = false;
    awaiting_idr_ = false;
    reverse_window_.reset();
    if (state_ != FsmState::Idle) {
        transition_to(FsmState::Prebuffering, now_us);
    }
    return build_action();
}

FsmAction StreamFsm::on_network_metrics(const NetMetrics& metrics) noexcept {
    last_metrics_ = metrics;

    switch (state_) {
        case FsmState::Idle:
            break;

        case FsmState::Prebuffering:
            if (metrics.buffer_level_ms >= cfg_.target_latency_ms) {
                transition_to(target_active_state_for_rate(), metrics.now_us);
            }
            break;

        case FsmState::PlayForward:
            if (is_congested(metrics)) {
                healthy_hold_active_ = false;
                severe_congestion_ = (metrics.packet_loss_rate >= cfg_.loss_severe_threshold) ||
                                     (metrics.buffer_level_ms < (cfg_.low_watermark_ms * 0.5f));
                transition_to(FsmState::CongestionGuard, metrics.now_us);
                ++telemetry_.plc_activations;
            }
            break;

        case FsmState::ScrubForward:
            if (is_congested(metrics)) {
                healthy_hold_active_ = false;
                severe_congestion_ = (metrics.packet_loss_rate >= cfg_.loss_severe_threshold);
                transition_to(FsmState::CongestionGuard, metrics.now_us);
                ++telemetry_.plc_activations;
            }
            break;

        case FsmState::ScrubBackward:
            // Backward scrubbing reads local cached GOPs; remain in ScrubBackward.
            break;

        case FsmState::CongestionGuard:
            severe_congestion_ = (metrics.packet_loss_rate >= cfg_.loss_severe_threshold) ||
                                 (metrics.buffer_level_ms < (cfg_.low_watermark_ms * 0.5f));
            if (can_leave_congestion(metrics)) {
                if (metrics.network_restored) {
                    healthy_hold_active_ = false;
                    transition_to(FsmState::Recovering, metrics.now_us);
                } else if (!healthy_hold_active_) {
                    healthy_hold_active_ = true;
                    healthy_since_us_ = metrics.now_us;
                } else if ((metrics.now_us - healthy_since_us_) >= cfg_.recovery_hold_us) {
                    healthy_hold_active_ = false;
                    transition_to(FsmState::Recovering, metrics.now_us);
                }
            } else {
                healthy_hold_active_ = false;
            }
            break;

        case FsmState::Recovering:
            if (is_congested(metrics)) {
                healthy_hold_active_ = false;
                severe_congestion_ = (metrics.packet_loss_rate >= cfg_.loss_severe_threshold) ||
                                     (metrics.buffer_level_ms < (cfg_.low_watermark_ms * 0.5f));
                transition_to(FsmState::CongestionGuard, metrics.now_us);
                ++telemetry_.plc_activations;
            } else if (!awaiting_idr_ && metrics.buffer_level_ms >= cfg_.recover_watermark_ms) {
                transition_to(target_active_state_for_rate(), metrics.now_us);
            }
            break;
    }

    return build_action();
}

void StreamFsm::on_audio_packet_missing() noexcept {
    if (state_ != FsmState::Idle) {
        ++telemetry_.plc_activations;
    }
}

bool StreamFsm::should_emit_frame(const FrameMeta& frame) noexcept {
    const bool is_audio = (frame.frame_type == FrameType::Audio) ||
                          ((frame.track_mask & kTrackAudio) != 0u);
    const bool is_idr = frame.is_keyframe || (frame.frame_type == FrameType::VideoI);

    // Non-negotiable invariant: audio is NEVER shed by congestion control.
    if (is_audio) {
        return state_ != FsmState::Idle;
    }

    switch (state_) {
        case FsmState::Idle:
            return false;

        case FsmState::Prebuffering:
            // Buffer frames without emitting until watermark is met.
            return false;

        case FsmState::PlayForward:
            return true;

        case FsmState::ScrubForward:
            if (requested_rate_ > 2.0f + kRateEpsilon) {
                return is_idr;
            }
            return true;

        case FsmState::ScrubBackward:
            // Reverse frames are emitted via ReverseDecodeWindow.
            return true;

        case FsmState::CongestionGuard:
            if (frame.frame_type == FrameType::VideoB) {
                ++telemetry_.dropped_b_frames;
                return false;
            }
            if (severe_congestion_ && frame.frame_type == FrameType::VideoP) {
                ++telemetry_.dropped_p_frames;
                return false;
            }
            return true;

        case FsmState::Recovering:
            if (awaiting_idr_) {
                if (is_idr) {
                    awaiting_idr_ = false;
                    ++telemetry_.idr_recoveries;
                    if (last_metrics_.buffer_level_ms >= cfg_.recover_watermark_ms) {
                        transition_to(target_active_state_for_rate(), last_metrics_.now_us);
                        (void)build_action();
                    }
                    return true;
                }
                ++telemetry_.dropped_recovery_frames;
                return false;
            }
            return true;
    }

    return false;
}

bool StreamFsm::begin_reverse_gop(uint64_t gop_id,
                                  uint64_t oldest_gop_id,
                                  const FrameMeta* fwd_frames,
                                  size_t count) noexcept {
    oldest_known_gop_id_ = oldest_gop_id;
    if (!reverse_window_.load_gop(gop_id, fwd_frames, count)) {
        return false;
    }
    ++telemetry_.reverse_gop_loads;
    reverse_window_.reached_start_boundary = (gop_id <= oldest_gop_id);
    if (gop_id > oldest_gop_id) {
        reverse_window_.prefetch_in_flight = true;
        reverse_window_.prefetch_gop_id = gop_id - 1u;
        ++telemetry_.reverse_gop_prefetches;
    } else {
        reverse_window_.prefetch_in_flight = false;
    }
    return true;
}

bool StreamFsm::pop_reverse_frame(FrameMeta& out_frame,
                                  bool& out_need_prefetch,
                                  uint64_t& out_prefetch_gop_id) noexcept {
    out_need_prefetch = false;
    out_prefetch_gop_id = 0;

    if (state_ != FsmState::ScrubBackward) {
        return false;
    }
    if (!reverse_window_.pop_reverse(out_frame)) {
        return false;
    }
    if (reverse_window_.prefetch_in_flight) {
        out_need_prefetch = true;
        out_prefetch_gop_id = reverse_window_.prefetch_gop_id;
    }
    return true;
}

void StreamFsm::mark_reverse_prefetch_ready(uint64_t gop_id) noexcept {
    reverse_window_.mark_prefetch_ready(gop_id);
}

} // namespace streamcore
