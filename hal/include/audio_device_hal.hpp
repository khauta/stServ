#ifndef STREAMCORE_HAL_AUDIO_DEVICE_HAL_HPP
#define STREAMCORE_HAL_AUDIO_DEVICE_HAL_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::hal {

enum class AudioDirection : uint8_t {
    Render = 0,
    Capture = 1
};

enum class AudioUsage : uint8_t {
    Media = 0,          // Android Automotive USAGE_MEDIA / general playback
    VoiceComm = 1,
    Navigation = 2
};

enum class AudioFocusState : uint8_t {
    Gain = 0,
    LossTransient = 1,
    LossDuck = 2,
    Loss = 3
};

struct AudioDeviceConfig {
    AudioDirection direction = AudioDirection::Render;
    AudioUsage usage = AudioUsage::Media;
    uint32_t sample_rate = 48000;
    uint32_t channels = 2;
    uint32_t frames_per_burst = 240; // 5 ms @ 48 kHz
    bool low_latency = true;
    bool shared_mode = true; // Required for Bluetooth A2DP / LE Audio
    bool bypass_mixer = false; // Direct ALSA (dmix bypassed) on Embedded Linux
};

/* Strictly RT-safe audio callback: NEVER allocate, lock, or touch sockets/disk. */
using AudioIoCallback = size_t (*)(float* interleaved_pcm,
                                   size_t frame_count,
                                   void* user_ctx) noexcept;

/**
 * Cross-platform audio capture/render abstraction.
 * Implementations: Google Oboe (Android), CoreAudio (Apple), WASAPI (Windows),
 * PipeWire/ALSA (Linux), direct ALSA (Embedded Linux).
 */
class IAudioDeviceHAL {
public:
    virtual ~IAudioDeviceHAL() = default;

    [[nodiscard]] virtual const char* backend_name() const noexcept = 0;
    virtual ErrorCode open(const AudioDeviceConfig& cfg,
                           AudioIoCallback callback,
                           void* user_ctx) noexcept = 0;
    virtual ErrorCode start() noexcept = 0;
    virtual ErrorCode stop() noexcept = 0;
    virtual void close() noexcept = 0;

    /* Measure actual hardware/Bluetooth pipeline delay (D_out) in microseconds
     * for automatic local video lip-sync compensation. */
    virtual ErrorCode get_output_latency_us(int64_t* out_latency_us) const noexcept = 0;
    virtual ErrorCode get_timestamp_us(int64_t* out_frame_pos,
                                       int64_t* out_time_us) const noexcept = 0;
    virtual ErrorCode set_focus_state(AudioFocusState focus) noexcept = 0;
};

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_AUDIO_DEVICE_HAL_HPP
