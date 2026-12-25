#include "core/dsp/audio_dsp.hpp"

#include <cassert>
#include <cmath>
#include <cstdio>
#include <vector>

int main() {
    using streamcore::DriftResampler;
    using streamcore::MicroCrossfader;
    using streamcore::PacketLossConcealer;

    constexpr double kPi = 3.14159265358979323846;
    constexpr uint32_t kSr = 48000u;

    // 1. DriftResampler clamping (±0.05%) and continuous sine output across blocks.
    assert(std::fabs(DriftResampler::compute_drift_ratio(1000.0f, 150.0f) - 1.0005) < 1e-9);
    assert(std::fabs(DriftResampler::compute_drift_ratio(0.0f, 150.0f) - 0.9995) < 1e-9);
    assert(std::fabs(DriftResampler::compute_drift_ratio(150.0f, 150.0f) - 1.0) < 1e-9);

    DriftResampler resampler;
    resampler.reset(2u);
    resampler.set_ratio(1.20, false); // Must clamp to +0.05%
    assert(std::fabs(resampler.ratio() - 1.0005) < 1e-9);
    resampler.set_ratio(0.80, false); // Must clamp to -0.05%
    assert(std::fabs(resampler.ratio() - 0.9995) < 1e-9);
    resampler.set_ratio(1.05, true);  // Recovery catch-up allows 1.05x
    assert(std::fabs(resampler.ratio() - 1.05) < 1e-9);

    // Verify smooth waveform across block boundaries at 1.0005x drift.
    resampler.reset(1u);
    resampler.set_ratio(1.0005, false);
    std::vector<float> sine_in(2048u);
    for (size_t i = 0; i < sine_in.size(); ++i) {
        sine_in[i] = static_cast<float>(std::sin(2.0 * kPi * 440.0 * static_cast<double>(i) / kSr));
    }
    std::vector<float> out_all;
    out_all.reserve(2048u);
    size_t pos = 0;
    while (pos + 256u <= sine_in.size()) {
        float tmp[256]{};
        size_t consumed = 0;
        const size_t prod = resampler.process(sine_in.data() + pos, 256u, tmp, 250u, &consumed);
        for (size_t i = 0; i < prod; ++i) {
            out_all.push_back(tmp[i]);
        }
        if (consumed == 0) {
            break;
        }
        pos += consumed;
    }
    assert(out_all.size() > 1000u);
    float max_step = 0.0f;
    for (size_t i = 1; i < out_all.size(); ++i) {
        const float step = std::fabs(out_all[i] - out_all[i - 1u]);
        if (step > max_step) {
            max_step = step;
        }
    }
    // Ideal 440 Hz @ 48 kHz max sample delta is ~0.058; verify no discontinuities.
    assert(max_step < 0.09f);

    // 2. MicroCrossfader (2-5 ms Hann window) eliminates step clicks and preserves L/R on reverse.
    MicroCrossfader xfade;
    xfade.init(kSr, 4.0f);
    assert(xfade.window_frames() == 192u); // 4 ms @ 48 kHz

    std::vector<float> a(256u * 2u, 1.0f);
    std::vector<float> b(256u * 2u, -1.0f);
    std::vector<float> mixed(256u * 2u, 0.0f);
    xfade.crossfade(mixed.data(), a.data(), b.data(), 256u, 2u);
    assert(std::fabs(mixed[0] - 1.0f) < 1e-4f);
    assert(std::fabs(mixed[191u * 2u] + 1.0f) < 1e-4f);
    assert(std::fabs(mixed[255u * 2u] + 1.0f) < 1e-4f);
    for (size_t i = 1; i < 256u; ++i) {
        assert(std::fabs(mixed[i * 2u] - mixed[(i - 1u) * 2u]) < 0.05f);
    }

    // Reverse stereo chunk preserves channel pairing and fades both edges to 0.
    std::vector<float> stereo_in(256u * 2u);
    std::vector<float> stereo_rev(256u * 2u);
    for (size_t i = 0; i < 256u; ++i) {
        stereo_in[i * 2u] = 0.8f;
        stereo_in[i * 2u + 1u] = -0.4f;
    }
    xfade.reverse_chunk_frames(stereo_in.data(), stereo_rev.data(), 256u, 2u);
    assert(std::fabs(stereo_rev[0]) < 1e-4f);
    assert(std::fabs(stereo_rev[255u * 2u]) < 1e-4f);
    assert(stereo_rev[128u * 2u] > 0.4f);       // Left stayed Left
    assert(stereo_rev[128u * 2u + 1u] < -0.2f); // Right stayed Right

    // 3. PacketLossConcealer smoothly conceals a dropped 220 Hz packet without silence pop.
    PacketLossConcealer plc;
    plc.init(kSr, 1u);
    std::vector<float> good(960u);
    for (size_t i = 0; i < good.size(); ++i) {
        good[i] = static_cast<float>(0.6 * std::sin(2.0 * kPi * 220.0 * static_cast<double>(i) / kSr));
    }
    plc.push_good_frames(good.data(), good.size());

    std::vector<float> concealed(240u, 0.0f);
    plc.conceal(concealed.data(), concealed.size());
    assert(plc.is_concealing());
    assert(plc.total_concealed_frames() == 240u);

    double rms = 0.0;
    for (float s : concealed) {
        rms += static_cast<double>(s) * static_cast<double>(s);
    }
    rms = std::sqrt(rms / static_cast<double>(concealed.size()));
    assert(rms > 0.15); // Non-silent pitch-repeated concealment

    std::vector<float> next_good(240u);
    for (size_t i = 0; i < next_good.size(); ++i) {
        next_good[i] =
            static_cast<float>(0.6 * std::sin(2.0 * kPi * 220.0 * static_cast<double>(960u + 240u + i) / kSr));
    }
    plc.blend_recovery(next_good.data(), next_good.size());
    // Boundary step between concealed tail and blended recovery must be smooth.
    assert(std::fabs(next_good[0] - concealed.back()) < 0.2f);

    std::printf("PASS: test_audio_dsp\n");
    return 0;
}
