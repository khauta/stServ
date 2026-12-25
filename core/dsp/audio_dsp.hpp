#ifndef STREAMCORE_CORE_DSP_AUDIO_DSP_HPP
#define STREAMCORE_CORE_DSP_AUDIO_DSP_HPP

#include <cstddef>
#include <cstdint>

namespace streamcore {

inline constexpr double kMaxDriftCorrection = 0.0005; // ±0.05% clock drift compensation
inline constexpr double kMinNormalResampleRatio = 1.0 - kMaxDriftCorrection;
inline constexpr double kMaxNormalResampleRatio = 1.0 + kMaxDriftCorrection;
inline constexpr float kMinCrossfadeMs = 2.0f;
inline constexpr float kMaxCrossfadeMs = 5.0f;
inline constexpr uint32_t kMaxAudioChannels = 8u;

/**
 * Raised-cosine Hann window micro-crossfader (2–5 ms) for click-free chunk
 * transitions during scrubbing, backward playback, and PLC recovery.
 * Real-time safe: zero heap allocations, zero locks.
 */
class MicroCrossfader {
public:
    static constexpr size_t kMaxWindowFrames = 512u; // Covers 5 ms up to 96 kHz

    MicroCrossfader() noexcept = default;

    void init(uint32_t sample_rate, float window_ms) noexcept;

    [[nodiscard]] size_t window_frames() const noexcept { return window_frames_; }
    [[nodiscard]] float window_ms() const noexcept { return window_ms_; }

    /* Out[i] = fade_out[i] * (1 - w[i]) + fade_in[i] * w[i] across min(frames, window_frames_). */
    void crossfade(float* out_interleaved,
                   const float* fade_out_interleaved,
                   const float* fade_in_interleaved,
                   size_t frame_count,
                   uint32_t channels) const noexcept;

    /* Apply Hann fade-out in-place across the trailing `fade_frames` of a buffer. */
    void apply_fade_out_tail(float* interleaved,
                             size_t total_frames,
                             uint32_t channels) const noexcept;

    /* Apply Hann fade-in in-place across the leading `fade_frames` of a buffer. */
    void apply_fade_in_head(float* interleaved,
                            size_t total_frames,
                            uint32_t channels) const noexcept;

    /* Reverse frame order (preserving channel order per frame) + boundary Hann fades. */
    void reverse_chunk_frames(const float* in_interleaved,
                              float* out_interleaved,
                              size_t frame_count,
                              uint32_t channels) const noexcept;

private:
    float window_[kMaxWindowFrames]{};
    size_t window_frames_ = 0;
    float window_ms_ = 4.0f;
};

/**
 * Adaptive fractional cubic-Hermite resampler for smooth clock drift absorption
 * (±0.05% during PLAY_FORWARD / CONGESTION_GUARD) and optional bounded catch-up
 * ratio (e.g., 1.05x during RECOVERING).
 * Real-time safe: inline history state, zero heap allocations, zero locks.
 */
class DriftResampler {
public:
    DriftResampler() noexcept = default;

    void reset(uint32_t channels) noexcept;

    /* Sets ratio clamped to [0.9995, 1.0005] unless allow_catchup is true ([0.95, 1.05]). */
    void set_ratio(double ratio, bool allow_catchup = false) noexcept;
    [[nodiscard]] double ratio() const noexcept { return ratio_; }

    /* Compute adaptive drift correction ratio in [0.9995, 1.0005] from buffer fill error. */
    [[nodiscard]] static double compute_drift_ratio(float current_buffer_ms,
                                                    float target_buffer_ms) noexcept;

    /* Process interleaved PCM frames. Returns output frames produced and updates `consumed_in`. */
    size_t process(const float* input,
                   size_t input_frames,
                   float* output,
                   size_t max_output_frames,
                   size_t* consumed_in) noexcept;

private:
    uint32_t channels_ = 2;
    double ratio_ = 1.0; // input frames consumed per output frame
    double phase_ = 0.0;
    float prev_[4][kMaxAudioChannels]{};
    bool primed_ = false;
};

/**
 * Real-time Packet Loss Concealment (PLC) engine using autocorrelation pitch
 * estimation, periodic waveform repetition, exponential decay, and Hann
 * boundary crossfades so dropped audio packets produce no clicks or scratches.
 * Real-time safe: fixed inline history ring, zero heap allocations, zero locks.
 */
class PacketLossConcealer {
public:
    static constexpr size_t kHistoryFrames = 1024u; // ~21.3 ms @ 48 kHz

    PacketLossConcealer() noexcept = default;

    void init(uint32_t sample_rate, uint32_t channels) noexcept;
    void reset() noexcept;

    /* Record freshly decoded good PCM frames into the rolling history buffer. */
    void push_good_frames(const float* interleaved_pcm, size_t frame_count) noexcept;

    /* Synthesize replacement frames during a packet drop (zero alloc, zero lock). */
    void conceal(float* out_interleaved_pcm, size_t frame_count) noexcept;

    /* Smoothly blend the first good frame after loss using a Hann micro-crossfade. */
    void blend_recovery(float* good_interleaved_pcm, size_t frame_count) noexcept;

    [[nodiscard]] bool is_concealing() const noexcept { return consecutive_losses_ > 0; }
    [[nodiscard]] uint32_t consecutive_losses() const noexcept { return consecutive_losses_; }
    [[nodiscard]] uint64_t total_concealed_frames() const noexcept { return total_concealed_frames_; }

private:
    [[nodiscard]] size_t estimate_pitch_period() const noexcept;
    [[nodiscard]] float history_sample(size_t frames_ago, uint32_t ch) const noexcept;

    float history_[kHistoryFrames * kMaxAudioChannels]{};
    float last_concealed_[MicroCrossfader::kMaxWindowFrames * kMaxAudioChannels]{};
    MicroCrossfader crossfader_{};
    uint32_t sample_rate_ = 48000u;
    uint32_t channels_ = 2u;
    size_t write_pos_ = 0;
    size_t valid_frames_ = 0;
    size_t active_pitch_ = 0;
    size_t synth_cursor_ = 0;
    size_t last_concealed_count_ = 0;
    uint32_t consecutive_losses_ = 0;
    uint64_t total_concealed_frames_ = 0;
    float gain_ = 1.0f;
};

} // namespace streamcore

#endif // STREAMCORE_CORE_DSP_AUDIO_DSP_HPP
