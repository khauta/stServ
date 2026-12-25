// Android HAL Backend: AMediaCodec + Google Oboe (AAudio/OpenSL ES) + epoll.
// Compiled when targeting Android NDK (`__ANDROID__`).
#if defined(__ANDROID__)

#include "hal/include/audio_device_hal.hpp"
#include "hal/include/video_codec_hal.hpp"

#include <media/NdkMediaCodec.h>
#include <media/NdkMediaFormat.h>
#include <oboe/Oboe.h>

namespace streamcore::hal {

class AndroidOboeAudioDevice final : public IAudioDeviceHAL, public oboe::AudioStreamDataCallback {
public:
    ~AndroidOboeAudioDevice() noexcept override { close(); }

    [[nodiscard]] const char* backend_name() const noexcept override { return "android-oboe"; }

    ErrorCode open(const AudioDeviceConfig& cfg,
                   AudioIoCallback callback,
                   void* user_ctx) noexcept override {
        if (callback == nullptr || cfg.sample_rate == 0u || cfg.channels == 0u) {
            return ErrorCode::InvalidArg;
        }
        close();
        cb_ = callback;
        user_ctx_ = user_ctx;
        oboe::AudioStreamBuilder builder;
        builder.setDirection(cfg.direction == AudioDirection::Render ? oboe::Direction::Output
                                                                     : oboe::Direction::Input)
               ->setPerformanceMode(cfg.low_latency ? oboe::PerformanceMode::LowLatency
                                                    : oboe::PerformanceMode::None)
               ->setSharingMode(cfg.shared_mode ? oboe::SharingMode::Shared
                                                : oboe::SharingMode::Exclusive)
               ->setFormat(oboe::AudioFormat::Float)
               ->setSampleRate(static_cast<int32_t>(cfg.sample_rate))
               ->setChannelCount(static_cast<int32_t>(cfg.channels))
               ->setUsage(cfg.usage == AudioUsage::Media ? oboe::Usage::Media
                          : (cfg.usage == AudioUsage::Navigation ? oboe::Usage::AssistanceNavigationGuidance
                                                                 : oboe::Usage::VoiceCommunication))
               ->setDataCallback(this);
        oboe::Result r = builder.openStream(stream_);
        return r == oboe::Result::OK ? ErrorCode::Ok : ErrorCode::IoError;
    }

    ErrorCode start() noexcept override {
        return (stream_ && stream_->requestStart() == oboe::Result::OK) ? ErrorCode::Ok : ErrorCode::IoError;
    }

    ErrorCode stop() noexcept override {
        return (stream_ && stream_->requestStop() == oboe::Result::OK) ? ErrorCode::Ok : ErrorCode::IoError;
    }

    void close() noexcept override {
        if (stream_) {
            (void)stream_->close();
            stream_.reset();
        }
    }

    ErrorCode get_output_latency_us(int64_t* out_latency_us) const noexcept override {
        if (!out_latency_us || !stream_) return ErrorCode::InvalidState;
        auto res = stream_->calculateLatencyMillis();
        if (!res) return ErrorCode::NotFound;
        *out_latency_us = static_cast<int64_t>(res.value() * 1000.0);
        return ErrorCode::Ok;
    }

    ErrorCode get_timestamp_us(int64_t* out_frame_pos, int64_t* out_time_us) const noexcept override {
        if (!out_frame_pos || !out_time_us || !stream_) return ErrorCode::InvalidState;
        int64_t frame_pos = 0;
        int64_t time_ns = 0;
        if (stream_->getTimestamp(CLOCK_MONOTONIC, &frame_pos, &time_ns) != oboe::Result::OK) {
            return ErrorCode::NotFound;
        }
        *out_frame_pos = frame_pos;
        *out_time_us = time_ns / 1000;
        return ErrorCode::Ok;
    }

    ErrorCode set_focus_state(AudioFocusState focus) noexcept override {
        focus_ = focus;
        return ErrorCode::Ok;
    }

    // Strictly RT-safe audio callback: invokes lock-free SPSC ring consumer only.
    oboe::DataCallbackResult onAudioReady(oboe::AudioStream*,
                                          void* audio_data,
                                          int32_t num_frames) override {
        if (cb_ == nullptr || num_frames <= 0) {
            return oboe::DataCallbackResult::Stop;
        }
        (void)cb_(static_cast<float*>(audio_data), static_cast<size_t>(num_frames), user_ctx_);
        return oboe::DataCallbackResult::Continue;
    }

private:
    std::shared_ptr<oboe::AudioStream> stream_;
    AudioIoCallback cb_ = nullptr;
    void* user_ctx_ = nullptr;
    AudioFocusState focus_ = AudioFocusState::Gain;
};

} // namespace streamcore::hal

#endif // defined(__ANDROID__)
