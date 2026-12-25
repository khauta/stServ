/* Drives the C11 ABI with arbitrary configuration, timestamps and call order. */
#include "abi/streamcore.h"
#include "fuzz/fuzz_input.hpp"

#include <array>
#include <cstring>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    FuzzInput in(data, size);
    sc_config_t cfg;
    sc_config_default(&cfg);
    cfg.ring_cache_bytes = 4096u + in.u8() * 64u;
    cfg.audio_ring_frames = in.u8();
    cfg.audio_channels = in.u8() % 10u;
    cfg.max_clients = in.u8() % 5u;
    cfg.client_queue_depth = in.u8() % 9u;
    cfg.max_gops = in.u8() % 9u;
    cfg.max_chunks = in.u8() % 33u;
    cfg.target_latency_ms = in.u8();
    cfg.low_watermark_ms = in.u8();
    sc_engine_t* eng = sc_engine_create(&cfg);
    if (eng == nullptr) {
        return 0;
    }

    std::array<sc_chunk_view_t, 6> views{};
    std::array<sc_chunk_view_t, 80> batch{};
    std::array<float, 16u * 8u> pcm{};
    uint32_t sink = 0;
    const auto touch = [&sink](const sc_chunk_view_t& v) {
        for (size_t i = 0; i < v.len; ++i) {
            sink += v.data[i];
        }
    };

    while (!in.empty()) {
        const uint8_t op = in.u8();
        sc_chunk_view_t& slot = views[in.u8() % views.size()];
        switch (op % 12u) {
            case 0:
            case 1:
            case 2: {
                sc_chunk_desc_t d;
                std::memset(&d, 0, sizeof(d));
                d.pts_us = static_cast<int64_t>(in.u64());
                d.dts_us = static_cast<int64_t>(in.u64());
                d.duration_us = in.u32();
                d.track_mask = in.u8();
                d.frame_type = in.u8() % 6u;
                d.flags = in.u8();
                const auto payload = in.bytes(in.u8());
                sc_chunk_release(&slot);
                (void)((op & 0x80u) != 0u
                           ? sc_engine_ingest_chunk(eng, &d, payload.data(), payload.size(), &slot)
                           : sc_engine_publish_chunk(eng, &d, payload.data(), payload.size(), &slot));
                break;
            }
            case 3:
                touch(slot);
                sc_chunk_release(&slot);
                break;
            case 4: {
                sc_chunk_view_t copy;
                std::memset(&copy, 0, sizeof(copy));
                if (sc_chunk_retain(&slot, &copy) == SC_OK) {
                    touch(copy);
                    sc_chunk_release(&copy);
                }
                break;
            }
            case 5: {
                uint32_t id = 0;
                (void)sc_engine_subscribe(eng, in.u8(), static_cast<int64_t>(in.u64()), &id);
                break;
            }
            case 6:
                (void)sc_engine_unsubscribe(eng, in.u8() % 6u);
                break;
            case 7:
                sc_chunk_release(&slot);
                (void)sc_engine_client_poll_chunk(eng, in.u8() % 6u, &slot);
                break;
            case 8: {
                size_t n = 0;
                const size_t want = in.u8() % (batch.size() + 1u);
                if (sc_engine_get_gop_chunks(eng, in.u8(), in.u8(), batch.data(), want, &n) == SC_OK) {
                    for (size_t i = 0; i < n && i < want; ++i) {
                        touch(batch[i]);
                        sc_chunk_release(&batch[i]);
                    }
                }
                break;
            }
            case 9: {
                sc_gop_info_t info;
                (void)sc_engine_get_gop_by_pts(eng, static_cast<int64_t>(in.u64()), &info);
                (void)sc_engine_seek_pts(eng, static_cast<int64_t>(in.u64()));
                break;
            }
            case 10: {
                sc_net_metrics_t m;
                std::memset(&m, 0, sizeof(m));
                const uint32_t raw[3] = {in.u32(), in.u32(), in.u32()};
                std::memcpy(&m.packet_loss_rate, &raw[0], sizeof(float));
                std::memcpy(&m.jitter_ms, &raw[1], sizeof(float));
                std::memcpy(&m.buffer_level_ms, &raw[2], sizeof(float));
                m.now_us = static_cast<int64_t>(in.u64());
                m.network_restored = in.u8();
                (void)sc_engine_update_network_metrics(eng, &m);
                float rate = 0.0f;
                const uint32_t rate_bits = in.u32();
                std::memcpy(&rate, &rate_bits, sizeof(rate));
                (void)sc_engine_set_rate(eng, rate);
                break;
            }
            default:
                (void)sc_engine_audio_write_pcm(eng, pcm.data(), in.u8() % 17u);
                (void)sc_engine_audio_read_pcm(eng, pcm.data(), in.u8() % 17u);
                break;
        }
    }
    for (sc_chunk_view_t& v : views) {
        touch(v);
        sc_chunk_release(&v);
    }
    sc_telemetry_t t;
    (void)sc_engine_get_telemetry(eng, &t);
    sc_engine_destroy(eng);
    return static_cast<int>(sink & 0u);
}
