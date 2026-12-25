#include "hal/include/hal_factory.hpp"

#if defined(__ARM_NEON)
#  include <arm_neon.h>
#endif

#if defined(__linux__)
#  include "hal/linux/linux_epoll_reactor.hpp"
#  if defined(SC_HAVE_V4L2)
#    include "hal/linux/linux_v4l2_codec.hpp"
#  endif
#endif

#include <new>

namespace streamcore::hal {

#if defined(__linux__) && !defined(__ANDROID__)
IAudioDeviceHAL* create_linux_audio_device() noexcept;
#endif

const char* detected_platform_name() noexcept {
#if defined(__ANDROID__)
    return "android";
#elif defined(__APPLE__)
    return "apple";
#elif defined(_WIN32)
    return "windows";
#elif defined(__linux__)
    return "linux";
#else
    return "embedded-generic";
#endif
}

INetReactorHAL* create_platform_net_reactor() noexcept {
#if defined(__linux__)
    return new (std::nothrow) LinuxEpollReactor();
#else
    return nullptr;
#endif
}

IVideoCodecHAL* create_platform_video_codec() noexcept {
#if defined(__linux__) && defined(SC_HAVE_V4L2)
    return new (std::nothrow) LinuxV4l2Codec();
#else
    return nullptr;
#endif
}

IAudioDeviceHAL* create_platform_audio_device() noexcept {
#if defined(__linux__) && !defined(__ANDROID__)
    return create_linux_audio_device();
#else
    return nullptr;
#endif
}

void dsp_apply_gain_pcm(float* interleaved_pcm, size_t sample_count, float gain) noexcept {
    if (interleaved_pcm == nullptr || sample_count == 0u) {
        return;
    }
    size_t i = 0;
#if defined(__ARM_NEON)
    const float32x4_t gvec = vdupq_n_f32(gain);
    for (; i + 4u <= sample_count; i += 4u) {
        const float32x4_t x = vld1q_f32(interleaved_pcm + i);
        vst1q_f32(interleaved_pcm + i, vmulq_f32(x, gvec));
    }
#endif
    for (; i < sample_count; ++i) {
        interleaved_pcm[i] *= gain;
    }
}

size_t probe_v4l2_m2m_devices(char* out_first_path, size_t path_cap) noexcept {
#if defined(__linux__) && defined(SC_HAVE_V4L2)
    return LinuxV4l2Codec::enumerate_m2m_devices(out_first_path, path_cap, nullptr);
#else
    if (out_first_path != nullptr && path_cap > 0u) {
        out_first_path[0] = '\0';
    }
    return 0u;
#endif
}

} // namespace streamcore::hal
