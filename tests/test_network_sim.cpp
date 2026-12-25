#include "core/engine.hpp"

#include <atomic>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <random>
#include <thread>
#include <vector>

namespace {

thread_local bool g_rt_audio_guard = false;
thread_local uint64_t g_rt_audio_allocs = 0;

void* tracked_alloc(std::size_t size, std::size_t align) noexcept {
    if (g_rt_audio_guard) {
        ++g_rt_audio_allocs;
    }
    if (align > alignof(std::max_align_t)) {
        void* p = nullptr;
        const std::size_t rounded = (size + align - 1u) & ~(align - 1u);
        if (::posix_memalign(&p, align, rounded == 0 ? align : rounded) != 0) {
            return nullptr;
        }
        return p;
    }
    return std::malloc(size == 0 ? 1u : size);
}

uint32_t fnv1a(const uint8_t* data, size_t len) noexcept {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; ++i) {
        h ^= data[i];
        h *= 16777619u;
    }
    return h;
}

} // namespace

#if defined(__GNUC__) || defined(__clang__)
#  define SC_TEST_NOINLINE __attribute__((noinline))
#else
#  define SC_TEST_NOINLINE
#endif

SC_TEST_NOINLINE void* operator new(std::size_t size) {
    void* p = tracked_alloc(size, alignof(std::max_align_t));
#if defined(__cpp_exceptions)
    if (!p) throw std::bad_alloc();
#endif
    return p;
}
SC_TEST_NOINLINE void* operator new[](std::size_t size) { return ::operator new(size); }
SC_TEST_NOINLINE void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}
SC_TEST_NOINLINE void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}
SC_TEST_NOINLINE void* operator new(std::size_t size, std::align_val_t al) {
    void* p = tracked_alloc(size, static_cast<std::size_t>(al));
#if defined(__cpp_exceptions)
    if (!p) throw std::bad_alloc();
#endif
    return p;
}
SC_TEST_NOINLINE void* operator new(std::size_t size, std::align_val_t al, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, static_cast<std::size_t>(al));
}
SC_TEST_NOINLINE void operator delete(void* p) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete[](void* p) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::size_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::align_val_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept { std::free(p); }

int main() {
    using namespace streamcore;

    constexpr uint64_t kSeed = 0x575245414D434F52ull;
    std::mt19937_64 rng(kSeed);

    EngineConfig cfg;
    cfg.ring_cache_bytes = 4u * 1024u * 1024u;
    cfg.audio_ring_frames = 4096u;
    cfg.audio_sample_rate = 48000u;
    cfg.audio_channels = 2u;
    cfg.max_clients = 32u;
    cfg.target_latency_ms = 150u;
    cfg.low_watermark_ms = 40u;
    cfg.live_mode = true;

    StreamEngine engine;
    assert(engine.init(cfg) == ErrorCode::Ok);

    // Bluetooth output pipeline latency (D_out = 180 ms).
    assert(engine.set_audio_output_latency_us(180000) == ErrorCode::Ok);
    assert(engine.get_local_video_offset_us() == 180000);

    // Pre-populate 12 realistic GOPs (1 IDR + 5 P + 6 B + 6 Audio chunks each).
    constexpr uint64_t kNumGops = 12u;
    constexpr size_t kVideoBytes = 1024u;
    constexpr size_t kAudioBytes = 256u;
    std::vector<uint32_t> expected_crc;
    expected_crc.reserve(kNumGops * 18u);

    std::vector<uint8_t> buf(kVideoBytes);
    for (uint64_t g = 0; g < kNumGops; ++g) {
        const int64_t base_pts = static_cast<int64_t>(g * 500000u);
        for (int f = 0; f < 18; ++f) {
            ChunkDesc d;
            d.pts_us = base_pts + static_cast<int64_t>(f * 27000);
            d.dts_us = d.pts_us;
            d.duration_us = 27000u;
            size_t len = kVideoBytes;
            if (f == 0) {
                d.frame_type = FrameType::VideoI;
                d.track_mask = kTrackVideo;
            } else if ((f % 3) == 0) {
                d.frame_type = FrameType::Audio;
                d.track_mask = kTrackAudio;
                len = kAudioBytes;
            } else if ((f % 2) == 0) {
                d.frame_type = FrameType::VideoB;
                d.track_mask = kTrackVideo;
            } else {
                d.frame_type = FrameType::VideoP;
                d.track_mask = kTrackVideo;
            }
            for (size_t i = 0; i < len; ++i) {
                buf[i] = static_cast<uint8_t>((rng() ^ (g << 8) ^ static_cast<uint64_t>(f)) & 0xFFu);
            }
            expected_crc.push_back(fnv1a(buf.data(), len));
            assert(engine.ingest_chunk(d, buf.data(), len, nullptr) == ErrorCode::Ok);
        }
    }

    // -------------------------------------------------------------------------
    // Phase A: 25+ concurrent zero-copy subscribers with mixed track masks
    //          (Audio-only, Video-only, Full A/V) checking zero pointer copies.
    // -------------------------------------------------------------------------
    struct Subscriber {
        uint32_t track_mask;
        size_t chunks_seen = 0;
    };
    std::vector<Subscriber> subs;
    subs.reserve(28u);
    for (int i = 0; i < 28; ++i) {
        const uint32_t mask = (i % 3 == 0) ? kTrackAudio : ((i % 3 == 1) ? kTrackVideo : kTrackAll);
        subs.push_back(Subscriber{mask, 0});
    }

    for (uint64_t g = 0; g < kNumGops; ++g) {
        ChunkRef all_refs[32];
        size_t all_count = 0;
        assert(engine.get_gop_chunks(g, kTrackAll, all_refs, 32u, &all_count) == ErrorCode::Ok);
        assert(all_count == 18u);

        // Verify zero-copy identity & payload integrity across all 28 subscribers.
        for (auto& sub : subs) {
            ChunkRef sub_refs[32];
            size_t sub_count = 0;
            assert(engine.get_gop_chunks(g, sub.track_mask, sub_refs, 32u, &sub_count) == ErrorCode::Ok);
            if (sub.track_mask == kTrackAudio) {
                assert(sub_count == 5u);  // f in {3, 6, 9, 12, 15}
            } else if (sub.track_mask == kTrackVideo) {
                assert(sub_count == 13u); // f == 0 (I) + 12 non-audio video frames
            } else {
                assert(sub_count == 18u);
            }
            for (size_t i = 0; i < sub_count; ++i) {
                const uint64_t cidx = sub_refs[i].chunk_index();
                assert(sub_refs[i].data() == all_refs[cidx % 18u].data());
                assert(fnv1a(sub_refs[i].data(), sub_refs[i].size()) == expected_crc[cidx]);
                ++sub.chunks_seen;
            }
        }
    }
    for (const auto& sub : subs) {
        assert(sub.chunks_seen > 0u);
    }

    // -------------------------------------------------------------------------
    // Phase B: Isolated RT audio thread (strict zero-malloc check!) running
    //          concurrently with 15% packet loss, 200 ms jitter & rapid scrubbing.
    // -------------------------------------------------------------------------
    std::atomic<bool> sim_done{false};
    std::atomic<uint64_t> rt_allocs_observed{0};
    std::atomic<uint64_t> rt_concealed_frames{0};
    std::atomic<uint64_t> rt_good_frames{0};

    std::thread audio_rt_thread([&]() {
        PacketLossConcealer plc;
        DriftResampler resampler;
        plc.init(48000u, 2u);
        resampler.reset(2u);

        float rx_buf[240u * 2u]{};
        float out_buf[240u * 2u]{};

        g_rt_audio_allocs = 0;
        g_rt_audio_guard = true;
        while (!sim_done.load(std::memory_order_acquire)) {
            const size_t got = engine.read_audio_pcm(rx_buf, 240u);
            if (got == 240u) {
                plc.blend_recovery(rx_buf, 240u);
                plc.push_good_frames(rx_buf, 240u);
                size_t consumed = 0;
                (void)resampler.process(rx_buf, 240u, out_buf, 240u, &consumed);
                rt_good_frames.fetch_add(240u, std::memory_order_relaxed);
            } else {
                plc.conceal(out_buf, 240u);
                rt_concealed_frames.fetch_add(240u, std::memory_order_relaxed);
                std::this_thread::yield();
            }
        }
        g_rt_audio_guard = false;
        rt_allocs_observed.store(g_rt_audio_allocs, std::memory_order_relaxed);
    });

    // Deterministic network impairment simulator:
    //   - 15% packet loss (Bernoulli p = 0.15)
    //   - up to 200 ms jitter (uniform [0, 200] ms)
    //   - rapid forward/backward scrubbing sequence
    std::bernoulli_distribution loss_dist(0.15);
    std::uniform_real_distribution<float> jitter_dist(0.0f, 200.0f);

    StreamFsm fsm;
    FsmConfig fcfg;
    fcfg.target_latency_ms = 150.0f;
    fcfg.low_watermark_ms = 40.0f;
    fcfg.recover_watermark_ms = 100.0f;
    fcfg.loss_enter_threshold = 0.03f;
    fcfg.loss_severe_threshold = 0.10f;
    fcfg.loss_exit_threshold = 0.015f;
    fcfg.recovery_hold_us = 60000;
    fcfg.live_mode = true;
    fsm.configure(fcfg);

    (void)engine.start(0);
    (void)fsm.on_start(0);

    // Prebuffer to enter PLAY_FORWARD.
    NetMetrics m{0.0f, 5.0f, 160.0f, 100000, false};
    (void)engine.update_network_metrics(m);
    (void)fsm.on_network_metrics(m);
    assert(engine.fsm_state() == FsmState::PlayForward);

    float pcm_chunk[240u * 2u]{};
    constexpr int kSimTicks = 400;
    int64_t now_us = 100000;
    uint64_t audio_sent = 0;
    uint64_t audio_dropped_by_net = 0;
    uint64_t audio_emitted_by_fsm = 0;
    uint64_t video_b_seen = 0;
    uint64_t video_p_seen = 0;
    uint64_t video_i_seen = 0;
    double rolling_loss = 0.0;
    bool saw_congestion = false;
    bool saw_recovering = false;
    bool saw_scrub_fwd = false;
    bool saw_scrub_bwd = false;

    for (int tick = 0; tick < kSimTicks; ++tick) {
        now_us += 20000; // 20 ms per tick
        const bool in_outage_phase = (tick >= 80 && tick < 220);
        const bool lost = in_outage_phase && loss_dist(rng);
        const float jitter = in_outage_phase ? jitter_dist(rng) : 8.0f;
        rolling_loss = rolling_loss * 0.85 + (lost ? 0.15 : 0.0);

        float buffer_ms = in_outage_phase
                              ? (rolling_loss > 0.08 ? 25.0f : 65.0f)
                              : 165.0f;
        m = NetMetrics{static_cast<float>(rolling_loss), jitter, buffer_ms, now_us,
                       (!in_outage_phase && tick == 220)};
        FsmAction eact = engine.update_network_metrics(m);
        FsmAction fact = fsm.on_network_metrics(m);
        assert(eact.protect_audio && fact.protect_audio);
        if (fact.state == FsmState::CongestionGuard) {
            saw_congestion = true;
            assert(fact.resample_ratio >= 0.9995 && fact.resample_ratio <= 1.0005);
        }
        if (fact.state == FsmState::Recovering) {
            saw_recovering = true;
        }

        // Push audio packets when not dropped by simulated network.
        if (!lost) {
            for (size_t i = 0; i < 240u; ++i) {
                const float s = static_cast<float>(
                    0.5 * std::sin(2.0 * 3.141592653589793 * 440.0 * static_cast<double>(audio_sent + i) / 48000.0));
                pcm_chunk[i * 2u] = s;
                pcm_chunk[i * 2u + 1u] = s;
            }
            (void)engine.write_audio_pcm(pcm_chunk, 240u);
            audio_sent += 240u;
        } else {
            ++audio_dropped_by_net;
            fsm.on_audio_packet_missing();
        }

        // Evaluate frame shedding rules against a synthetic GOP pattern.
        FrameMeta aframe{static_cast<uint64_t>(tick * 4), static_cast<uint64_t>(tick / 12), now_us,
                         FrameType::Audio, kTrackAudio, false};
        if (fsm.should_emit_frame(aframe)) {
            ++audio_emitted_by_fsm;
        }

        FrameMeta vframe;
        if ((tick % 12) == 0) {
            vframe = FrameMeta{static_cast<uint64_t>(tick * 4 + 1), static_cast<uint64_t>(tick / 12),
                               now_us, FrameType::VideoI, kTrackVideo, true};
            ++video_i_seen;
        } else if ((tick % 2) == 0) {
            vframe = FrameMeta{static_cast<uint64_t>(tick * 4 + 1), static_cast<uint64_t>(tick / 12),
                               now_us, FrameType::VideoB, kTrackVideo, false};
            ++video_b_seen;
        } else {
            vframe = FrameMeta{static_cast<uint64_t>(tick * 4 + 1), static_cast<uint64_t>(tick / 12),
                               now_us, FrameType::VideoP, kTrackVideo, false};
            ++video_p_seen;
        }
        (void)fsm.should_emit_frame(vframe);

        // Rapid forward / backward scrubbing schedule after recovery.
        if (tick == 260) {
            assert(engine.set_rate(3.0f, now_us).state == FsmState::ScrubForward);
            assert(fsm.on_set_rate(3.0f, now_us).emit_keyframes_only);
            saw_scrub_fwd = true;
        } else if (tick == 290) {
            assert(engine.set_rate(-2.0f, now_us).state == FsmState::ScrubBackward);
            assert(fsm.on_set_rate(-2.0f, now_us).request_reverse_decode);
            saw_scrub_bwd = true;

            // Pull reverse frames from real arena GOPs 6 -> 5 -> 4.
            for (uint64_t g = 6; g >= 4; --g) {
                ChunkRef vrefs[16];
                size_t vc = 0;
                assert(engine.get_gop_chunks(g, kTrackVideo, vrefs, 16u, &vc) == ErrorCode::Ok);
                FrameMeta fwd[16];
                for (size_t i = 0; i < vc; ++i) {
                    fwd[i] = FrameMeta{vrefs[i].chunk_index(), g, vrefs[i].pts_us(),
                                       vrefs[i].frame_type(), kTrackVideo, vrefs[i].is_keyframe()};
                }
                assert(fsm.begin_reverse_gop(g, 0u, fwd, vc));
                int64_t prev_pts = INT64_MAX;
                for (size_t i = 0; i < vc; ++i) {
                    FrameMeta rev{};
                    bool need_pref = false;
                    uint64_t pref_id = 0;
                    assert(fsm.pop_reverse_frame(rev, need_pref, pref_id));
                    assert(rev.pts_us <= prev_pts); // Strictly monotonic reverse PTS!
                    prev_pts = rev.pts_us;
                    assert(need_pref && pref_id == g - 1u);
                }
                fsm.mark_reverse_prefetch_ready(g - 1u);
            }
        } else if (tick == 320) {
            assert(engine.set_rate(-4.0f, now_us).state == FsmState::ScrubBackward);
            assert(fsm.on_set_rate(-4.0f, now_us).mute_audio_scrub);
        } else if (tick == 340) {
            assert(engine.seek_pts(2000000, now_us).state == FsmState::Prebuffering);
            assert(fsm.on_seek_pts(2000000, now_us).state == FsmState::Prebuffering);
            GopEntry target;
            assert(engine.get_gop_by_pts(2000000, &target) == ErrorCode::Ok);
            assert(target.gop_id == 4u);
        } else if (tick == 345) {
            // During ticks 341..344 the buffer refilled (165 ms >= 150 ms), so the FSM
            // exited seek PREBUFFERING into ScrubBackward (-4x); setting +1x enters PLAY_FORWARD.
            assert(engine.set_rate(1.0f, now_us).state == FsmState::PlayForward);
            assert(fsm.on_set_rate(1.0f, now_us).state == FsmState::PlayForward);
        }
    }

    sim_done.store(true, std::memory_order_release);
    audio_rt_thread.join();

    // Non-negotiable invariant verification!
    assert(rt_allocs_observed.load() == 0u);
    assert(saw_congestion);
    assert(saw_recovering);
    assert(saw_scrub_fwd);
    assert(saw_scrub_bwd);
    assert(audio_dropped_by_net > 0u);
    assert(video_b_seen > 0u && video_p_seen > 0u && video_i_seen > 0u);
    assert(fsm.telemetry().dropped_audio_frames == 0u);
    assert(fsm.telemetry().dropped_b_frames > 0u);
    assert(fsm.telemetry().plc_activations > 0u);
    assert(audio_emitted_by_fsm >= static_cast<uint64_t>(kSimTicks - 6)); // Only paused in brief seek PREBUFFERING
    assert(engine.get_local_video_offset_us() == 180000);

    std::printf(
        "PASS: test_network_sim (net_audio_drops=%llu, dropped_b=%llu, dropped_p=%llu, "
        "dropped_audio=%llu, plc=%llu, rt_allocs=%llu, rev_prefetches=%llu, subs=%zu)\n",
        static_cast<unsigned long long>(audio_dropped_by_net),
        static_cast<unsigned long long>(fsm.telemetry().dropped_b_frames),
        static_cast<unsigned long long>(fsm.telemetry().dropped_p_frames),
        static_cast<unsigned long long>(fsm.telemetry().dropped_audio_frames),
        static_cast<unsigned long long>(fsm.telemetry().plc_activations),
        static_cast<unsigned long long>(rt_allocs_observed.load()),
        static_cast<unsigned long long>(fsm.telemetry().reverse_gop_prefetches),
        subs.size());
    return 0;
}
