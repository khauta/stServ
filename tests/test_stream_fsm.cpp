#include "core/fsm/stream_fsm.hpp"

#include <cassert>
#include <cmath>
#include <cstdio>
#include <initializer_list>

int main() {
    using namespace streamcore;

    FsmConfig cfg;
    cfg.target_latency_ms = 150.0f;
    cfg.low_watermark_ms = 40.0f;
    cfg.recover_watermark_ms = 100.0f;
    cfg.loss_enter_threshold = 0.03f;
    cfg.loss_severe_threshold = 0.10f;
    cfg.loss_exit_threshold = 0.015f;
    cfg.recovery_hold_us = 100000;
    cfg.live_mode = true;

    StreamFsm fsm;
    fsm.configure(cfg);
    assert(fsm.state() == FsmState::Idle);

    // 1. IDLE -> PREBUFFERING -> PLAY_FORWARD.
    auto a = fsm.on_start(0);
    assert(a.state == FsmState::Prebuffering);

    NetMetrics m;
    m.buffer_level_ms = 80.0f;
    m.now_us = 20000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::Prebuffering);

    m.buffer_level_ms = 155.0f;
    m.now_us = 100000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::PlayForward);
    assert(a.resample_ratio >= 0.9995 && a.resample_ratio <= 1.0005);

    // 2. PLAY_FORWARD -> SCRUB_FORWARD (>2x enables keyframe-only + 5 ms crossfade).
    a = fsm.on_set_rate(3.0f, 120000);
    assert(a.state == FsmState::ScrubForward);
    assert(a.emit_keyframes_only);
    assert(std::fabs(a.audio_crossfade_ms - 5.0f) < 1e-4f);

    FrameMeta idr{0, 1, 0, FrameType::VideoI, kTrackVideo, true};
    FrameMeta pfr{1, 1, 33333, FrameType::VideoP, kTrackVideo, false};
    FrameMeta bfr{2, 1, 16666, FrameType::VideoB, kTrackVideo, false};
    FrameMeta aud{3, 1, 0, FrameType::Audio, kTrackAudio, false};
    assert(fsm.should_emit_frame(idr));
    assert(!fsm.should_emit_frame(pfr));
    assert(!fsm.should_emit_frame(bfr));
    assert(fsm.should_emit_frame(aud)); // Audio never dropped!

    // 3. SCRUB_FORWARD -> SCRUB_BACKWARD with Reverse Decode Window & GOP[N-1] prefetch.
    a = fsm.on_set_rate(-2.0f, 150000);
    assert(a.state == FsmState::ScrubBackward);
    assert(a.request_reverse_decode);
    assert(a.audio_crossfade_ms >= 2.0f && a.audio_crossfade_ms <= 5.0f);

    for (uint64_t gop = 4; gop >= 1; --gop) {
        FrameMeta fwd[4];
        for (size_t i = 0; i < 4; ++i) {
            fwd[i] = FrameMeta{gop * 10u + i, gop, static_cast<int64_t>(gop * 1000000u + i * 33333u),
                               (i == 0 ? FrameType::VideoI : FrameType::VideoP), kTrackVideo, (i == 0)};
        }
        assert(fsm.begin_reverse_gop(gop, 1u, fwd, 4u));
        for (int expected_i = 3; expected_i >= 0; --expected_i) {
            FrameMeta out{};
            bool need_prefetch = false;
            uint64_t prefetch_id = 0;
            assert(fsm.pop_reverse_frame(out, need_prefetch, prefetch_id));
            assert(out.chunk_index == gop * 10u + static_cast<uint64_t>(expected_i));
            if (gop > 1u) {
                assert(need_prefetch && prefetch_id == gop - 1u);
            } else {
                assert(!need_prefetch);
            }
        }
        if (gop > 1u) {
            fsm.mark_reverse_prefetch_ready(gop - 1u);
        } else {
            assert(fsm.reverse_window().reached_start_boundary);
        }
    }
    assert(fsm.telemetry().reverse_gop_prefetches == 3u);

    // 4. SCRUB_BACKWARD -> PLAY_FORWARD -> CONGESTION_GUARD (shed B, then P, protect Audio).
    a = fsm.on_set_rate(1.0f, 300000);
    assert(a.state == FsmState::PlayForward);

    // Moderate loss (5%): shed B-frames, keep P-frames, keep Audio.
    m.packet_loss_rate = 0.05f;
    m.jitter_ms = 50.0f;
    m.buffer_level_ms = 90.0f;
    m.now_us = 350000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::CongestionGuard);
    assert(a.shed_b_frames && !a.shed_p_frames && a.protect_audio && a.engage_plc);
    assert(!fsm.should_emit_frame(bfr));
    assert(fsm.should_emit_frame(pfr));
    assert(fsm.should_emit_frame(idr));
    assert(fsm.should_emit_frame(aud));

    // Severe loss (15%, 200 ms jitter): shed B & P frames, keep IDR & Audio.
    m.packet_loss_rate = 0.15f;
    m.jitter_ms = 200.0f;
    m.buffer_level_ms = 25.0f;
    m.now_us = 400000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::CongestionGuard);
    assert(a.shed_b_frames && a.shed_p_frames && a.protect_audio);
    assert(!fsm.should_emit_frame(bfr));
    assert(!fsm.should_emit_frame(pfr));
    assert(fsm.should_emit_frame(idr));
    assert(fsm.should_emit_frame(aud));
    assert(fsm.telemetry().dropped_b_frames == 2u);
    assert(fsm.telemetry().dropped_p_frames == 1u);
    assert(fsm.telemetry().dropped_audio_frames == 0u);

    // 5. Hysteresis prevents premature exit before recovery_hold_us.
    m.packet_loss_rate = 0.0f;
    m.jitter_ms = 10.0f;
    m.buffer_level_ms = 120.0f;
    m.now_us = 500000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::CongestionGuard); // Hold just started

    m.now_us = 550000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::CongestionGuard); // 50 ms < 100 ms

    m.now_us = 610000;
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::Recovering); // 110 ms >= 100 ms
    assert(a.awaiting_idr);

    // Live RECOVERING drops P/B until clean IDR arrives.
    assert(!fsm.should_emit_frame(pfr));
    assert(fsm.should_emit_frame(aud));
    assert(fsm.should_emit_frame(idr)); // Acquires IDR & returns to PLAY_FORWARD!
    assert(fsm.state() == FsmState::PlayForward);
    assert(fsm.telemetry().idr_recoveries == 1u);

    // 6. Non-live VOD mode RECOVERING uses 1.05x catch-up rate.
    cfg.live_mode = false;
    fsm.configure(cfg);
    fsm.reset();
    (void)fsm.on_start(0);
    m = NetMetrics{0.0f, 5.0f, 160.0f, 100000, false};
    (void)fsm.on_network_metrics(m);
    m = NetMetrics{0.10f, 80.0f, 30.0f, 200000, false};
    assert(fsm.on_network_metrics(m).state == FsmState::CongestionGuard);
    m = NetMetrics{0.0f, 5.0f, 110.0f, 300000, true};
    a = fsm.on_network_metrics(m);
    assert(a.state == FsmState::Recovering);
    assert(!a.awaiting_idr);
    assert(std::fabs(a.effective_rate - 1.05f) < 1e-4f);

    // 6b. Rates arrive from the network: NaN and infinity must not reach the resampler.
    for (const float bad : { std::nanf(""), INFINITY, -INFINITY }) {
        a = fsm.on_set_rate(bad, 300000);
        assert(std::isfinite(a.effective_rate) && std::isfinite(a.resample_ratio));
        assert(std::isfinite(fsm.telemetry().requested_rate));
    }
    (void)fsm.on_set_rate(1.0f, 300000);

    // 7. Seek transitions active state to PREBUFFERING.
    assert(fsm.on_seek_pts(5000000, 350000).state == FsmState::Prebuffering);
    assert(fsm.telemetry().last_seek_pts_us == 5000000);
    assert(fsm.on_stop(400000).state == FsmState::Idle);

    std::printf("PASS: test_stream_fsm\n");
    return 0;
}
