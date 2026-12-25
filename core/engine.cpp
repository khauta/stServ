#include "core/engine.hpp"

namespace streamcore {

ErrorCode StreamEngine::init(const EngineConfig& cfg) noexcept {
    if (cfg.ring_cache_bytes < 4096u || cfg.audio_ring_frames == 0 ||
        cfg.audio_channels == 0 || cfg.audio_channels > kMaxAudioChannels ||
        cfg.audio_sample_rate == 0) {
        return ErrorCode::InvalidArg;
    }

    cfg_ = cfg;

    GopArenaConfig arena_cfg;
    arena_cfg.ram_budget_bytes = cfg.ring_cache_bytes;
    arena_cfg.mmap_spillover_bytes = cfg.mmap_spillover_bytes;
    arena_cfg.mmap_spillover_path = cfg.mmap_spillover_path;
    arena_cfg.max_gops = cfg.max_gops;
    arena_cfg.max_chunks = cfg.max_chunks;
    arena_cfg.enable_mmap_spillover = cfg.enable_mmap_spillover;

    ErrorCode rc = arena_.init(arena_cfg);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    if (!audio_ring_.init(cfg.audio_ring_frames, cfg.audio_channels)) {
        arena_.destroy();
        return ErrorCode::NoMemory;
    }

    crossfader_.init(cfg.audio_sample_rate, 4.0f);
    resampler_.reset(cfg.audio_channels);
    plc_.init(cfg.audio_sample_rate, cfg.audio_channels);

    audio_output_latency_us_.store(0, std::memory_order_relaxed);
    local_video_offset_us_.store(0, std::memory_order_relaxed);

    {
        std::lock_guard<std::mutex> lock(fsm_mutex_);
        FsmConfig fsm_cfg;
        fsm_cfg.target_latency_ms = static_cast<float>(cfg.target_latency_ms);
        fsm_cfg.low_watermark_ms = static_cast<float>(cfg.low_watermark_ms);
        const float span_ms = (cfg.target_latency_ms > cfg.low_watermark_ms)
                                  ? static_cast<float>(cfg.target_latency_ms - cfg.low_watermark_ms)
                                  : 0.0f;
        fsm_cfg.recover_watermark_ms = fsm_cfg.low_watermark_ms + (span_ms * 0.6f);
        fsm_cfg.live_mode = cfg.live_mode;
        fsm_.reset();
        fsm_.configure(fsm_cfg);
        last_clock_us_ = 0;
    }

    return ErrorCode::Ok;
}

ErrorCode StreamEngine::ingest_chunk(const ChunkDesc& desc,
                                     const uint8_t* data,
                                     size_t len,
                                     ChunkRef* out_ref) noexcept {
    return arena_.append_chunk(desc, data, len, out_ref);
}

ErrorCode StreamEngine::get_gop_by_id(uint64_t gop_id,
                                      GopEntry* out_entry,
                                      GopPin* out_pin) const noexcept {
    return arena_.find_gop_by_id(gop_id, out_entry, out_pin);
}

ErrorCode StreamEngine::get_gop_by_pts(int64_t pts_us,
                                       GopEntry* out_entry,
                                       GopPin* out_pin) const noexcept {
    return arena_.find_gop_by_pts(pts_us, out_entry, out_pin);
}

ErrorCode StreamEngine::get_chunk(uint64_t chunk_index, ChunkRef* out_ref) const noexcept {
    return arena_.get_chunk_by_index(chunk_index, out_ref);
}

ErrorCode StreamEngine::get_gop_chunks(uint64_t gop_id,
                                       uint32_t track_mask,
                                       ChunkRef* out_refs,
                                       size_t max_refs,
                                       size_t* out_count) const noexcept {
    return arena_.get_gop_chunks(gop_id, track_mask, out_refs, max_refs, out_count);
}

size_t StreamEngine::write_audio_pcm(const float* interleaved_pcm, size_t frame_count) noexcept {
    // Strictly RT-safe: touches only the lock-free SPSC audio ring.
    return audio_ring_.write_frames(interleaved_pcm, frame_count);
}

size_t StreamEngine::read_audio_pcm(float* out_interleaved_pcm, size_t frame_count) noexcept {
    // Strictly RT-safe: zero allocations, zero locks, zero I/O.
    return audio_ring_.read_frames(out_interleaved_pcm, frame_count);
}

ErrorCode StreamEngine::set_audio_output_latency_us(int64_t d_out_us) noexcept {
    if (d_out_us < 0) {
        return ErrorCode::InvalidArg;
    }
    audio_output_latency_us_.store(d_out_us, std::memory_order_release);
    // Delay local video rendering by D_out to stay lip-synced to Bluetooth/hardware
    // audio while remote network subscribers stay locked to the master PTS clock.
    local_video_offset_us_.store(d_out_us, std::memory_order_release);
    return ErrorCode::Ok;
}

int64_t StreamEngine::get_local_video_offset_us() const noexcept {
    return local_video_offset_us_.load(std::memory_order_acquire);
}

FsmAction StreamEngine::start(int64_t now_us) noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    last_clock_us_ = now_us;
    return fsm_.on_start(now_us);
}

FsmAction StreamEngine::stop(int64_t now_us) noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    last_clock_us_ = now_us;
    return fsm_.on_stop(now_us);
}

FsmAction StreamEngine::set_rate(float rate, int64_t now_us) noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    const int64_t ts = now_us > 0 ? now_us : last_clock_us_;
    last_clock_us_ = ts;
    FsmAction act = fsm_.on_set_rate(rate, ts);
    resampler_.set_ratio(act.resample_ratio, act.state == FsmState::Recovering);
    return act;
}

FsmAction StreamEngine::seek_pts(int64_t target_pts_us, int64_t now_us) noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    const int64_t ts = now_us > 0 ? now_us : last_clock_us_;
    last_clock_us_ = ts;
    return fsm_.on_seek_pts(target_pts_us, ts);
}

FsmAction StreamEngine::update_network_metrics(const NetMetrics& metrics) noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    last_clock_us_ = metrics.now_us;
    FsmAction act = fsm_.on_network_metrics(metrics);
    resampler_.set_ratio(act.resample_ratio, act.state == FsmState::Recovering);
    return act;
}

FsmState StreamEngine::fsm_state() const noexcept {
    std::lock_guard<std::mutex> lock(fsm_mutex_);
    return fsm_.state();
}

EngineTelemetry StreamEngine::telemetry() const noexcept {
    EngineTelemetry out;
    {
        std::lock_guard<std::mutex> lock(fsm_mutex_);
        out.fsm = fsm_.telemetry();
    }
    out.arena = arena_.stats();
    out.audio_underruns = audio_ring_.underruns();
    out.audio_overruns = audio_ring_.overruns();
    out.audio_output_latency_us = audio_output_latency_us_.load(std::memory_order_acquire);
    out.local_video_offset_us = local_video_offset_us_.load(std::memory_order_acquire);
    return out;
}

} // namespace streamcore
