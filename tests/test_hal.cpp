#include "hal/include/hal_factory.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <memory>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

int main() {
    using namespace streamcore;
    using namespace streamcore::hal;

    // 1. Platform detection & honest hardware probes.
    const char* plat = detected_platform_name();
    assert(plat != nullptr && plat[0] != '\0');

    char first_v4l2[64]{};
    const size_t v4l2_count = probe_v4l2_m2m_devices(first_v4l2, sizeof(first_v4l2));
    std::unique_ptr<IVideoCodecHAL> vcodec(create_platform_video_codec());
    if (vcodec) {
        VideoCodecCaps caps = vcodec->capabilities();
        assert(caps.backend_name != nullptr);
        if (v4l2_count == 0u) {
            VideoCodecConfig vcfg;
            assert(vcodec->init(vcfg) == ErrorCode::NotFound);
        }
    }

    std::unique_ptr<IAudioDeviceHAL> adev(create_platform_audio_device());
    if (adev) {
        assert(adev->backend_name() != nullptr);
        assert(adev->set_focus_state(AudioFocusState::Gain) == ErrorCode::Ok);
    }

    // 2. NEON / scalar DSP gain helper across unaligned tail remainder.
    float pcm[11]{};
    for (int i = 0; i < 11; ++i) pcm[i] = static_cast<float>(i - 5);
    dsp_apply_gain_pcm(pcm, 11u, 0.5f);
    for (int i = 0; i < 11; ++i) {
        assert(std::fabs(pcm[i] - static_cast<float>(i - 5) * 0.5f) < 1e-6f);
    }

    // 3. Real Linux epoll + eventfd non-blocking reactor tests.
    std::unique_ptr<INetReactorHAL> reactor(create_platform_net_reactor());
    assert(reactor != nullptr);
    assert(reactor->init(32u) == ErrorCode::Ok);

    int sv[2]{ -1, -1 };
    assert(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sv) == 0);
    assert(reactor->register_fd(sv[0], kReactorRead, 0xCAFEBABEu) == ErrorCode::Ok);

    // Send 4 bytes on peer -> reactor must wake immediately with exact user_tag.
    const char msg[4] = { 'M', 'O', 'Q', '1' };
    assert(::write(sv[1], msg, sizeof(msg)) == 4);

    ReactorEvent events[8]{};
    size_t count = 0;
    assert(reactor->poll_events(events, 8u, 1000, &count) == ErrorCode::Ok);
    assert(count == 1u);
    assert(events[0].fd == sv[0]);
    assert((events[0].events & kReactorRead) != 0u);
    assert(events[0].user_tag == 0xCAFEBABEu);

    char rx[4]{};
    assert(::read(sv[0], rx, sizeof(rx)) == 4);
    assert(rx[0] == 'M' && rx[3] == '1');

    // Cross-thread wake() must interrupt a long poll_events(5000 ms) promptly!
    auto t0 = std::chrono::steady_clock::now();
    std::thread waker([&]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        assert(reactor->wake() == ErrorCode::Ok);
    });
    assert(reactor->poll_events(events, 8u, 5000, &count) == ErrorCode::Ok);
    waker.join();
    auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    assert(count >= 1u);
    assert(elapsed_ms < 2000);

    // Remove fd cleanly and verify no stale events fire.
    assert(reactor->remove_fd(sv[0]) == ErrorCode::Ok);
    assert(::write(sv[1], msg, sizeof(msg)) == 4);
    assert(reactor->poll_events(events, 8u, 20, &count) == ErrorCode::Ok);
    assert(count == 0u);

    ::close(sv[0]);
    ::close(sv[1]);

    std::printf("PASS: test_hal (platform=%s, reactor=%s, v4l2_m2m_devices=%zu, wake_ms=%lld)\n",
                plat,
                reactor->backend_name(),
                v4l2_count,
                static_cast<long long>(elapsed_ms));
    return 0;
}
