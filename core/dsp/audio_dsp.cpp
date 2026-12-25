#include "core/dsp/audio_dsp.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>

namespace streamcore {

namespace {

constexpr double kPi = 3.14159265358979323846;

[[nodiscard]] float clamp_f(float v, float lo, float hi) noexcept {
    return v < lo ? lo : (v > hi ? hi : v);
}

[[nodiscard]] double clamp_d(double v, double lo, double hi) noexcept {
    return v < lo ? lo : (v > hi ? hi : v);
}

[[nodiscard]] float cubic_hermite(float y0, float y1, float y2, float y3, float t) noexcept {
    const float c0 = y1;
    const float c1 = 0.5f * (y2 - y0);
    const float c2 = y0 - 2.5f * y1 + 2.0f * y2 - 0.5f * y3;
    const float c3 = 0.5f * (y3 - y0) + 1.5f * (y1 - y2);
    return ((c3 * t + c2) * t + c1) * t + c0;
}

} // namespace

// -----------------------------------------------------------------------------
// MicroCrossfader
// -----------------------------------------------------------------------------
void MicroCrossfader::init(uint32_t sample_rate, float window_ms) noexcept {
    window_ms_ = clamp_f(window_ms, kMinCrossfadeMs, kMaxCrossfadeMs);
    const uint32_t sr = sample_rate == 0 ? 48000u : sample_rate;
    const double raw_frames = (static_cast<double>(sr) * static_cast<double>(window_ms_)) / 1000.0;
    size_t n = static_cast<size_t>(std::llround(raw_frames));
    if (n < 2u) {
        n = 2u;
    }
    if (n > kMaxWindowFrames) {
        n = kMaxWindowFrames;
    }
    window_frames_ = n;
    for (size_t i = 0; i < n; ++i) {
        const double x = static_cast<double>(i) / static_cast<double>(n - 1u);
        window_[i] = static_cast<float>(0.5 * (1.0 - std::cos(kPi * x)));
    }
}

void MicroCrossfader::crossfade(float* out_interleaved,
                                const float* fade_out_interleaved,
                                const float* fade_in_interleaved,
                                size_t frame_count,
                                uint32_t channels) const noexcept {
    if (out_interleaved == nullptr || fade_out_interleaved == nullptr ||
        fade_in_interleaved == nullptr || frame_count == 0 || channels == 0) {
        return;
    }
    const size_t n = frame_count < window_frames_ ? frame_count : window_frames_;
    if (n == 0) {
        std::memcpy(out_interleaved, fade_in_interleaved, frame_count * channels * sizeof(float));
        return;
    }
    for (size_t i = 0; i < n; ++i) {
        const float w_in = (n == window_frames_)
                               ? window_[i]
                               : static_cast<float>(
                                     0.5 * (1.0 - std::cos(kPi * static_cast<double>(i) /
                                                           static_cast<double>(n > 1 ? n - 1 : 1))));
        const float w_out = 1.0f - w_in;
        const size_t base = i * channels;
        for (uint32_t ch = 0; ch < channels; ++ch) {
            out_interleaved[base + ch] =
                fade_out_interleaved[base + ch] * w_out + fade_in_interleaved[base + ch] * w_in;
        }
    }
    if (frame_count > n) {
        std::memcpy(out_interleaved + n * channels,
                    fade_in_interleaved + n * channels,
                    (frame_count - n) * channels * sizeof(float));
    }
}

void MicroCrossfader::apply_fade_out_tail(float* interleaved,
                                          size_t total_frames,
                                          uint32_t channels) const noexcept {
    if (interleaved == nullptr || total_frames == 0 || channels == 0 || window_frames_ == 0) {
        return;
    }
    const size_t n = total_frames < window_frames_ ? total_frames : window_frames_;
    const size_t start = total_frames - n;
    for (size_t i = 0; i < n; ++i) {
        const float w_fade = (n == window_frames_)
                                 ? (1.0f - window_[i])
                                 : static_cast<float>(
                                       0.5 * (1.0 + std::cos(kPi * static_cast<double>(i) /
                                                             static_cast<double>(n > 1 ? n - 1 : 1))));
        const size_t base = (start + i) * channels;
        for (uint32_t ch = 0; ch < channels; ++ch) {
            interleaved[base + ch] *= w_fade;
        }
    }
}

void MicroCrossfader::apply_fade_in_head(float* interleaved,
                                         size_t total_frames,
                                         uint32_t channels) const noexcept {
    if (interleaved == nullptr || total_frames == 0 || channels == 0 || window_frames_ == 0) {
        return;
    }
    const size_t n = total_frames < window_frames_ ? total_frames : window_frames_;
    for (size_t i = 0; i < n; ++i) {
        const float w_fade = (n == window_frames_)
                                 ? window_[i]
                                 : static_cast<float>(
                                       0.5 * (1.0 - std::cos(kPi * static_cast<double>(i) /
                                                             static_cast<double>(n > 1 ? n - 1 : 1))));
        const size_t base = i * channels;
        for (uint32_t ch = 0; ch < channels; ++ch) {
            interleaved[base + ch] *= w_fade;
        }
    }
}

void MicroCrossfader::reverse_chunk_frames(const float* in_interleaved,
                                           float* out_interleaved,
                                           size_t frame_count,
                                           uint32_t channels) const noexcept {
    if (in_interleaved == nullptr || out_interleaved == nullptr || frame_count == 0 || channels == 0) {
        return;
    }
    for (size_t i = 0; i < frame_count; ++i) {
        const size_t src = (frame_count - 1u - i) * channels;
        const size_t dst = i * channels;
        for (uint32_t ch = 0; ch < channels; ++ch) {
            out_interleaved[dst + ch] = in_interleaved[src + ch];
        }
    }
    apply_fade_in_head(out_interleaved, frame_count, channels);
    apply_fade_out_tail(out_interleaved, frame_count, channels);
}

// -----------------------------------------------------------------------------
// DriftResampler
// -----------------------------------------------------------------------------
void DriftResampler::reset(uint32_t channels) noexcept {
    channels_ = (channels == 0 || channels > kMaxAudioChannels) ? 2u : channels;
    ratio_ = 1.0;
    phase_ = 0.0;
    primed_ = false;
    std::memset(prev_, 0, sizeof(prev_));
}

void DriftResampler::set_ratio(double ratio, bool allow_catchup) noexcept {
    if (allow_catchup) {
        ratio_ = clamp_d(ratio, 0.95, 1.05);
    } else {
        ratio_ = clamp_d(ratio, kMinNormalResampleRatio, kMaxNormalResampleRatio);
    }
}

double DriftResampler::compute_drift_ratio(float current_buffer_ms,
                                           float target_buffer_ms) noexcept {
    if (target_buffer_ms <= 0.0f) {
        return 1.0;
    }
    // Positive error (buffer fuller than target) -> consume slightly faster (> 1.0)
    // Negative error (buffer emptier than target) -> consume slightly slower (< 1.0)
    const double normalized_err =
        static_cast<double>(current_buffer_ms - target_buffer_ms) / static_cast<double>(target_buffer_ms);
    const double delta = clamp_d(normalized_err * kMaxDriftCorrection, -kMaxDriftCorrection, kMaxDriftCorrection);
    return 1.0 + delta;
}

size_t DriftResampler::process(const float* input,
                               size_t input_frames,
                               float* output,
                               size_t max_output_frames,
                               size_t* consumed_in) noexcept {
    if (consumed_in != nullptr) {
        *consumed_in = 0;
    }
    if (input == nullptr || output == nullptr || input_frames == 0 || max_output_frames == 0) {
        return 0;
    }

    auto sample_at = [&](int64_t idx, uint32_t ch) noexcept -> float {
        if (idx < 0) {
            const int64_t hist_idx = 4 + idx; // idx in [-4, -1] -> [0, 3]
            if (hist_idx >= 0 && hist_idx < 4) {
                return prev_[hist_idx][ch];
            }
            return prev_[0][ch];
        }
        const size_t uidx = static_cast<size_t>(idx);
        if (uidx < input_frames) {
            return input[uidx * channels_ + ch];
        }
        return input[(input_frames - 1u) * channels_ + ch];
    };

    if (!primed_) {
        for (uint32_t ch = 0; ch < channels_; ++ch) {
            const float first = input[ch];
            prev_[0][ch] = first;
            prev_[1][ch] = first;
            prev_[2][ch] = first;
            prev_[3][ch] = first;
        }
        primed_ = true;
    }

    size_t produced = 0;
    while (produced < max_output_frames) {
        const int64_t base = static_cast<int64_t>(std::floor(phase_));
        if (base + 2 >= static_cast<int64_t>(input_frames)) {
            break;
        }
        const float frac = static_cast<float>(phase_ - static_cast<double>(base));
        const size_t out_off = produced * channels_;
        for (uint32_t ch = 0; ch < channels_; ++ch) {
            const float y0 = sample_at(base - 1, ch);
            const float y1 = sample_at(base, ch);
            const float y2 = sample_at(base + 1, ch);
            const float y3 = sample_at(base + 2, ch);
            output[out_off + ch] = cubic_hermite(y0, y1, y2, y3, frac);
        }
        ++produced;
        phase_ += ratio_;
    }

    const size_t consumed = std::min(input_frames, static_cast<size_t>(std::floor(phase_)));
    if (consumed > 0) {
        // Shift last 4 consumed samples into prev_ for seamless boundary continuity.
        for (size_t k = 0; k < 4; ++k) {
            const int64_t src_idx = static_cast<int64_t>(consumed) - 4 + static_cast<int64_t>(k);
            for (uint32_t ch = 0; ch < channels_; ++ch) {
                prev_[k][ch] = sample_at(src_idx, ch);
            }
        }
        phase_ -= static_cast<double>(consumed);
    }
    if (consumed_in != nullptr) {
        *consumed_in = consumed;
    }
    return produced;
}

// -----------------------------------------------------------------------------
// PacketLossConcealer
// -----------------------------------------------------------------------------
void PacketLossConcealer::init(uint32_t sample_rate, uint32_t channels) noexcept {
    sample_rate_ = sample_rate == 0 ? 48000u : sample_rate;
    channels_ = (channels == 0 || channels > kMaxAudioChannels) ? 2u : channels;
    crossfader_.init(sample_rate_, 3.0f);
    reset();
}

void PacketLossConcealer::reset() noexcept {
    std::memset(history_, 0, sizeof(history_));
    std::memset(last_concealed_, 0, sizeof(last_concealed_));
    write_pos_ = 0;
    valid_frames_ = 0;
    active_pitch_ = 0;
    synth_cursor_ = 0;
    last_concealed_count_ = 0;
    consecutive_losses_ = 0;
    total_concealed_frames_ = 0;
    gain_ = 1.0f;
}

void PacketLossConcealer::push_good_frames(const float* interleaved_pcm, size_t frame_count) noexcept {
    if (interleaved_pcm == nullptr || frame_count == 0) {
        return;
    }
    for (size_t i = 0; i < frame_count; ++i) {
        const size_t dst = write_pos_ * channels_;
        const size_t src = i * channels_;
        for (uint32_t ch = 0; ch < channels_; ++ch) {
            history_[dst + ch] = interleaved_pcm[src + ch];
        }
        write_pos_ = (write_pos_ + 1u) % kHistoryFrames;
        if (valid_frames_ < kHistoryFrames) {
            ++valid_frames_;
        }
    }
    consecutive_losses_ = 0;
    active_pitch_ = 0;
    synth_cursor_ = 0;
    gain_ = 1.0f;
}

float PacketLossConcealer::history_sample(size_t frames_ago, uint32_t ch) const noexcept {
    if (frames_ago == 0 || frames_ago > valid_frames_) {
        return 0.0f;
    }
    const size_t idx = (write_pos_ + kHistoryFrames - frames_ago) % kHistoryFrames;
    return history_[idx * channels_ + ch];
}

size_t PacketLossConcealer::estimate_pitch_period() const noexcept {
    // Search typical speech/music fundamental lags between 2.5 ms and 12.5 ms.
    const size_t min_lag = std::max<size_t>(32u, static_cast<size_t>(sample_rate_ / 400u));
    const size_t max_lag = std::min<size_t>(valid_frames_ / 2u, static_cast<size_t>(sample_rate_ / 80u));
    if (max_lag <= min_lag + 4u) {
        return std::min<size_t>(valid_frames_, 128u);
    }

    const size_t corr_win = std::min<size_t>(max_lag, 256u);
    double best_score = -1.0;
    size_t best_lag = min_lag;

    for (size_t lag = min_lag; lag <= max_lag; ++lag) {
        double num = 0.0;
        double e0 = 1e-12;
        double e1 = 1e-12;
        for (size_t i = 1; i <= corr_win; ++i) {
            const float a = history_sample(i, 0);
            const float b = history_sample(i + lag, 0);
            num += static_cast<double>(a) * static_cast<double>(b);
            e0 += static_cast<double>(a) * static_cast<double>(a);
            e1 += static_cast<double>(b) * static_cast<double>(b);
        }
        const double score = num / std::sqrt(e0 * e1);
        if (score > best_score) {
            best_score = score;
            best_lag = lag;
        }
    }
    return best_lag;
}

void PacketLossConcealer::conceal(float* out_interleaved_pcm, size_t frame_count) noexcept {
    if (out_interleaved_pcm == nullptr || frame_count == 0) {
        return;
    }
    if (valid_frames_ < 16u) {
        std::memset(out_interleaved_pcm, 0, frame_count * channels_ * sizeof(float));
        total_concealed_frames_ += frame_count;
        ++consecutive_losses_;
        return;
    }

    if (consecutive_losses_ == 0 || active_pitch_ == 0) {
        active_pitch_ = estimate_pitch_period();
        if (active_pitch_ == 0) {
            active_pitch_ = std::min<size_t>(valid_frames_, 128u);
        }
        synth_cursor_ = 0;
        gain_ = 1.0f;
    }

    // Gentle exponential decay prevents infinite buzz on prolonged outages.
    const float per_frame_decay = 0.9985f;
    for (size_t i = 0; i < frame_count; ++i) {
        const size_t lag = active_pitch_ - (synth_cursor_ % active_pitch_);
        const size_t dst = i * channels_;
        for (uint32_t ch = 0; ch < channels_; ++ch) {
            float sample = history_sample(lag, ch) * gain_;
            if (consecutive_losses_ == 0 && i < crossfader_.window_frames()) {
                // Blend start of concealment smoothly from tail of good history.
                const float w =
                    static_cast<float>(0.5 * (1.0 - std::cos(kPi * static_cast<double>(i) /
                                                             static_cast<double>(crossfader_.window_frames()))));
                const float tail = history_sample(1u, ch);
                sample = tail * (1.0f - w) + sample * w;
            }
            out_interleaved_pcm[dst + ch] = sample;
        }
        ++synth_cursor_;
        gain_ *= per_frame_decay;
        if (gain_ < 0.02f) {
            gain_ = 0.0f;
        }
    }

    // Cache continuation state; blend_recovery() synthesizes from synth_cursor_
    // so the fade-out starts seamlessly after the last concealed sample.
    last_concealed_count_ = std::min(frame_count, crossfader_.window_frames());

    ++consecutive_losses_;
    total_concealed_frames_ += frame_count;
}

void PacketLossConcealer::blend_recovery(float* good_interleaved_pcm, size_t frame_count) noexcept {
    if (good_interleaved_pcm == nullptr || frame_count == 0) {
        return;
    }
    if (consecutive_losses_ > 0 && last_concealed_count_ > 0 && valid_frames_ >= 16u && active_pitch_ > 0) {
        const size_t blend_n = std::min(frame_count, last_concealed_count_);
        float cont_gain = gain_;
        size_t cursor = synth_cursor_;
        for (size_t i = 0; i < blend_n; ++i) {
            const size_t lag = active_pitch_ - (cursor % active_pitch_);
            const size_t dst = i * channels_;
            for (uint32_t ch = 0; ch < channels_; ++ch) {
                last_concealed_[dst + ch] = history_sample(lag, ch) * cont_gain;
            }
            ++cursor;
            cont_gain *= 0.9985f;
        }
        crossfader_.crossfade(good_interleaved_pcm,
                              last_concealed_,
                              good_interleaved_pcm,
                              blend_n,
                              channels_);
    }
    last_concealed_count_ = 0;
}

} // namespace streamcore
