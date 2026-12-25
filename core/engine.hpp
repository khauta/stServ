#ifndef STREAMCORE_CORE_ENGINE_HPP
#define STREAMCORE_CORE_ENGINE_HPP

#include "core/cache/gop_ring_arena.hpp"
#include "core/dsp/audio_dsp.hpp"
#include "core/fsm/stream_fsm.hpp"
#include "core/memory/spsc_ring_buffer.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace streamcore {

struct EngineConfig {
    size_t ring_cache_bytes = 128u * 1024u * 1024u;
    size_t audio_ring_frames = 8192u;
    size_t mmap_spillover_bytes = 0;
    const char* mmap_spillover_path = nullptr;
    uint32_t audio_sample_rate = 48000u;
    uint32_t audio_channels = 2u;
    uint32_t max_clients = 32u;
    uint32_t max_gops = 0;
    uint32_t max_chunks = 0;
    uint32_t target_latency_ms = 150u;
    uint32_t low_watermark_ms = 40u;
    bool enable_multicast = false;
    bool live_mode = true;
    bool enable_mmap_spillover = false;
};

struct EngineTelemetry {
    FsmTelemetry fsm{};
    GopArenaStats arena{};
    uint64_t audio_underruns = 0;
    uint64_t audio_overruns = 0;
    int64_t audio_output_latency_us = 0; // Hardware/BT measured latency (D_out)
    int64_t local_video_offset_us = 0;   // Local video delay offset for lip-sync
};

/**
 * Core media engine unifying:
 *  - Pre-allocated GOP-Indexed Circular Ring Arena (zero-copy ChunkRef + mmap spillover)
 *  - Strictly isolated Lock-Free SPSC Audio Ring Buffer (zero alloc, zero mutex)
 *  - Adaptive drift resampler, Hann micro-crossfader, and PLC DSP
 *  - Deterministic 7-state Stream FSM
 *  - Lock-free hardware/Bluetooth lip-sync offset tracking (D_out)
 */
class StreamEngine {
public:
    StreamEngine() noexcept = default;
    ~StreamEngine() noexcept = default;

    StreamEngine(const StreamEngine&) = delete;
    StreamEngine& operator=(const StreamEngine&) = delete;
    StreamEngine(StreamEngine&&) = delete;
    StreamEngine& operator=(StreamEngine&&) = delete;

    ErrorCode init(const EngineConfig& cfg) noexcept;

    /* GOP Ring Arena ingest & zero-copy queries. */
    ErrorCode ingest_chunk(const ChunkDesc& desc,
                           const uint8_t* data,
                           size_t len,
                           ChunkRef* out_ref = nullptr) noexcept;

    ErrorCode get_gop_by_id(uint64_t gop_id, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;
    ErrorCode get_gop_by_pts(int64_t pts_us, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;
    ErrorCode get_chunk(uint64_t chunk_index, ChunkRef* out_ref) const noexcept;
    ErrorCode get_gop_chunks(uint64_t gop_id,
                             uint32_t track_mask,
                             ChunkRef* out_refs,
                             size_t max_refs,
                             size_t* out_count) const noexcept;

    /* Strictly RT-safe Lock-Free SPSC audio path (never locks fsm_mutex_ or allocates). */
    size_t write_audio_pcm(const float* interleaved_pcm, size_t frame_count) noexcept;
    size_t read_audio_pcm(float* out_interleaved_pcm, size_t frame_count) noexcept;

    /* Bluetooth / hardware audio latency compensation (D_out). */
    ErrorCode set_audio_output_latency_us(int64_t d_out_us) noexcept;
    [[nodiscard]] int64_t get_local_video_offset_us() const noexcept;

    /* FSM lifecycle & scrubbing controls. */
    FsmAction start(int64_t now_us) noexcept;
    FsmAction stop(int64_t now_us) noexcept;
    FsmAction set_rate(float rate, int64_t now_us = 0) noexcept;
    FsmAction seek_pts(int64_t target_pts_us, int64_t now_us = 0) noexcept;
    FsmAction update_network_metrics(const NetMetrics& metrics) noexcept;
    [[nodiscard]] FsmState fsm_state() const noexcept;

    /* Telemetry snapshot. */
    [[nodiscard]] EngineTelemetry telemetry() const noexcept;

    [[nodiscard]] const EngineConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] GopRingArena& arena() noexcept { return arena_; }
    [[nodiscard]] const GopRingArena& arena() const noexcept { return arena_; }

private:
    EngineConfig cfg_{};
    GopRingArena arena_{};
    SpscAudioRing audio_ring_{};
    MicroCrossfader crossfader_{};
    DriftResampler resampler_{};
    PacketLossConcealer plc_{};

    alignas(kCacheLineSize) std::atomic<int64_t> audio_output_latency_us_{0};
    std::atomic<int64_t> local_video_offset_us_{0};

    mutable std::mutex fsm_mutex_;
    StreamFsm fsm_{};
    int64_t last_clock_us_ = 0;
};

} // namespace streamcore

#endif // STREAMCORE_CORE_ENGINE_HPP
