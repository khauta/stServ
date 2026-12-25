#ifndef STREAMCORE_HAL_HAL_FACTORY_HPP
#define STREAMCORE_HAL_HAL_FACTORY_HPP

#include "hal/include/audio_device_hal.hpp"
#include "hal/include/net_reactor_hal.hpp"
#include "hal/include/video_codec_hal.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::hal {

[[nodiscard]] const char* detected_platform_name() noexcept;

/* Caller owns returned pointers and destroys them with `delete` (or destroy_hal_*). */
[[nodiscard]] INetReactorHAL* create_platform_net_reactor() noexcept;
[[nodiscard]] IVideoCodecHAL* create_platform_video_codec() noexcept;
[[nodiscard]] IAudioDeviceHAL* create_platform_audio_device() noexcept;

/* Embedded DSP / NEON-accelerated (or portable scalar fallback) PCM gain helper. */
void dsp_apply_gain_pcm(float* interleaved_pcm, size_t sample_count, float gain) noexcept;

/* Linux V4L2 M2M hardware capability probe (honestly returns count = 0 if none present). */
size_t probe_v4l2_m2m_devices(char* out_first_path, size_t path_cap) noexcept;

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_HAL_FACTORY_HPP
