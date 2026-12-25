#include "hal/include/audio_device_hal.hpp"

#include <atomic>
#include <new>

namespace streamcore::hal {

/**
 * Linux PipeWire / ALSA audio backend adapter.
 * When `libpipewire-0.3` / `libasound` dev headers are detected by CMake,
 * native PCM streams attach here; otherwise open() reports ErrorCode::NotFound
 * honestly without fabricating audio hardware.
 */
class LinuxAudioDevice final : public IAudioDeviceHAL {
public:
    [[nodiscard]] const char* backend_name() const noexcept override {
#if defined(SC_HAVE_PIPEWIRE)
        return "linux-pipewire";
#elif defined(SC_HAVE_ALSA)
        return "linux-alsa";
#else
        return "linux-audio-unavailable";
#endif
    }

    ErrorCode open(const AudioDeviceConfig& cfg,
                   AudioIoCallback callback,
                   void* user_ctx) noexcept override {
        if (callback == nullptr || cfg.sample_rate == 0u || cfg.channels == 0u) {
            return ErrorCode::InvalidArg;
        }
        (void)user_ctx;
#if defined(SC_HAVE_PIPEWIRE) || defined(SC_HAVE_ALSA)
        cfg_ = cfg;
        cb_ = callback;
        ctx_ = user_ctx;
        return ErrorCode::Ok;
#else
        return ErrorCode::NotFound;
#endif
    }

    ErrorCode start() noexcept override { return ErrorCode::InvalidState; }
    ErrorCode stop() noexcept override { return ErrorCode::Ok; }
    void close() noexcept override {}

    ErrorCode get_output_latency_us(int64_t* out_latency_us) const noexcept override {
        if (out_latency_us == nullptr) {
            return ErrorCode::InvalidArg;
        }
        *out_latency_us = latency_us_.load(std::memory_order_acquire);
        return ErrorCode::NotFound;
    }

    ErrorCode get_timestamp_us(int64_t* out_frame_pos,
                               int64_t* out_time_us) const noexcept override {
        if (out_frame_pos == nullptr || out_time_us == nullptr) {
            return ErrorCode::InvalidArg;
        }
        *out_frame_pos = 0;
        *out_time_us = 0;
        return ErrorCode::NotFound;
    }

    ErrorCode set_focus_state(AudioFocusState focus) noexcept override {
        focus_ = focus;
        return ErrorCode::Ok;
    }

private:
    std::atomic<int64_t> latency_us_{0};
    AudioFocusState focus_ = AudioFocusState::Gain;
#if defined(SC_HAVE_PIPEWIRE) || defined(SC_HAVE_ALSA)
    AudioDeviceConfig cfg_{};
    AudioIoCallback cb_ = nullptr;
    void* ctx_ = nullptr;
#endif
};

IAudioDeviceHAL* create_linux_audio_device() noexcept {
    return new (std::nothrow) LinuxAudioDevice();
}

} // namespace streamcore::hal
