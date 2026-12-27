#include "transport/router/fanout_router.hpp"

#include <new>

namespace streamcore::transport {

ErrorCode FanoutRouter::init(uint32_t max_clients,
                             uint32_t audio_queue_cap,
                             uint32_t video_queue_cap) noexcept {
    if (max_clients == 0u || audio_queue_cap == 0u || video_queue_cap == 0u) {
        return ErrorCode::InvalidArg;
    }
    destroy();

    const size_t total_audio = static_cast<size_t>(max_clients) * static_cast<size_t>(audio_queue_cap);
    const size_t total_video = static_cast<size_t>(max_clients) * static_cast<size_t>(video_queue_cap);
    if (total_audio / max_clients != audio_queue_cap || total_video / max_clients != video_queue_cap) {
        return ErrorCode::InvalidArg;
    }

    auto* clients = new (std::nothrow) ClientSlot[max_clients];
    auto* audio_buf = new (std::nothrow) ChunkRef[total_audio];
    auto* video_buf = new (std::nothrow) ChunkRef[total_video];

    if (clients == nullptr || audio_buf == nullptr || video_buf == nullptr) {
        delete[] clients;
        delete[] audio_buf;
        delete[] video_buf;
        return ErrorCode::NoMemory;
    }

    for (uint32_t i = 0; i < max_clients; ++i) {
        clients[i].audio_q.slots = audio_buf + static_cast<size_t>(i) * audio_queue_cap;
        clients[i].audio_q.cap = audio_queue_cap;
        clients[i].video_q.slots = video_buf + static_cast<size_t>(i) * video_queue_cap;
        clients[i].video_q.cap = video_queue_cap;
    }

    clients_ = clients;
    audio_storage_ = audio_buf;
    video_storage_ = video_buf;
    max_clients_ = max_clients;
    audio_cap_ = audio_queue_cap;
    video_cap_ = video_queue_cap;
    total_published_chunks_.store(0, std::memory_order_relaxed);
    total_fanout_pushes_.store(0, std::memory_order_relaxed);
    total_dropped_video_.store(0, std::memory_order_relaxed);
    total_dropped_audio_.store(0, std::memory_order_relaxed);
    return ErrorCode::Ok;
}

void FanoutRouter::destroy() noexcept {
    if (clients_ != nullptr) {
        for (uint32_t i = 0; i < max_clients_; ++i) {
            std::lock_guard<std::mutex> lock(clients_[i].mu);
            clients_[i].audio_q.clear();
            clients_[i].video_q.clear();
            clients_[i].active = false;
        }
        delete[] clients_;
        clients_ = nullptr;
    }
    delete[] audio_storage_;
    audio_storage_ = nullptr;
    delete[] video_storage_;
    video_storage_ = nullptr;
    max_clients_ = 0;
    audio_cap_ = 0;
    video_cap_ = 0;
}

void FanoutRouter::count_video_drop(ClientSlot& slot, FrameType type) noexcept {
    if (type == FrameType::VideoB) {
        ++slot.dropped_b_frames;
    } else if (type == FrameType::VideoP) {
        ++slot.dropped_p_frames;
    } else {
        ++slot.dropped_video_other;
    }
    total_dropped_video_.fetch_add(1, std::memory_order_relaxed);
}

void FanoutRouter::drop_oldest_video_locked(ClientSlot& slot) noexcept {
    const ChunkRef evicted = slot.video_q.pop_front();
    count_video_drop(slot, evicted.frame_type());
}

/* Drop from the front up to, not including, the next keyframe. */
void FanoutRouter::drop_oldest_video_gop_locked(ClientSlot& slot) noexcept {
    do {
        drop_oldest_video_locked(slot);
    } while (!slot.video_q.empty() && slot.video_q.front().frame_type() != FrameType::VideoI);
}

size_t FanoutRouter::release_gops_through(uint64_t gop_id) noexcept {
    size_t released = 0;
    for (uint32_t i = 0; i < max_clients_; ++i) {
        std::lock_guard<std::mutex> lock(clients_[i].mu);
        ClientSlot& slot = clients_[i];
        // Queues are in publish order, so the refs to release are at the front.
        while (!slot.audio_q.empty() && slot.audio_q.front().gop_id() <= gop_id) {
            (void)slot.audio_q.pop_front();
            ++slot.dropped_audio_frames;
            total_dropped_audio_.fetch_add(1, std::memory_order_relaxed);
            ++released;
        }
        while (!slot.video_q.empty() && slot.video_q.front().gop_id() <= gop_id) {
            drop_oldest_video_locked(slot);
            ++released;
        }
    }
    return released;
}

void FanoutRouter::push_to_client_locked(ClientSlot& slot, const ChunkRef& ref) noexcept {
    const uint32_t chunk_mask = ref.track_mask();
    if ((chunk_mask & slot.track_mask) == 0u) {
        return; // Client not subscribed to this track; zero copy & zero overhead.
    }

    const bool is_audio = (ref.frame_type() == FrameType::Audio) ||
                          ((chunk_mask & kTrackAudio) != 0u);

    if (is_audio) {
        if (slot.audio_q.full()) {
            // Last-resort audio ring wrap when audio-only consumer is completely dead.
            (void)slot.audio_q.pop_front();
            ++slot.dropped_audio_frames;
            total_dropped_audio_.fetch_add(1, std::memory_order_relaxed);
        }
        slot.audio_q.push_back(ref);
        total_fanout_pushes_.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    const FrameType type = ref.frame_type();
    if (type == FrameType::VideoI) {
        slot.await_keyframe = false;
    } else if (slot.await_keyframe) {
        count_video_drop(slot, type);
        return;
    }

    // Video lane: shed B-frames, then whole GOPs, so what remains always decodes.
    if (slot.video_q.full()) {
        if (type == FrameType::VideoB) {
            count_video_drop(slot, type);
            return;
        }
        if (slot.video_q.evict_first_of_type(FrameType::VideoB)) {
            count_video_drop(slot, FrameType::VideoB);
        } else if (type == FrameType::VideoI || slot.video_q.has_later_keyframe()) {
            drop_oldest_video_gop_locked(slot);
        } else {
            // Only this GOP is queued: keep its decodable start, skip the rest.
            count_video_drop(slot, type);
            slot.await_keyframe = true;
            return;
        }
    }

    slot.video_q.push_back(ref);
    total_fanout_pushes_.fetch_add(1, std::memory_order_relaxed);
}

void FanoutRouter::seed_history_locked(ClientSlot& slot,
                                       const GopRingArena& arena,
                                       int64_t start_offset_us) noexcept {
    if (!arena.has_gops() || start_offset_us >= 0) {
        return;
    }

    GopEntry latest;
    if (arena.find_gop_by_id(arena.latest_gop_id(), &latest) != ErrorCode::Ok) {
        return;
    }

    const int64_t target_pts = saturating_add(latest.end_pts_us, start_offset_us);
    GopEntry cur;
    if (arena.find_gop_by_pts(target_pts, &cur) != ErrorCode::Ok) {
        if (arena.find_gop_by_id(arena.oldest_gop_id(), &cur) != ErrorCode::Ok) {
            return;
        }
    }

    // Walk forward from target GOP up to latest, stopping gracefully once client
    // queues reach capacity so we don't pin excess history.
    uint64_t gid = cur.gop_id;
    const uint64_t end_gid = latest.gop_id;
    while (gid <= end_gid) {
        GopEntry g;
        if (arena.find_gop_by_id(gid, &g) != ErrorCode::Ok) {
            break;
        }
        bool pushed_any = false;
        for (uint64_t i = 0; i < g.chunk_count; ++i) {
            ChunkRef ref;
            if (arena.get_chunk_by_index(g.first_chunk_index + i, &ref) != ErrorCode::Ok) {
                continue;
            }
            if ((ref.track_mask() & slot.track_mask) == 0u) {
                continue;
            }
            const bool is_audio = (ref.frame_type() == FrameType::Audio) ||
                                  ((ref.track_mask() & kTrackAudio) != 0u);
            if (is_audio && slot.audio_q.full()) {
                return;
            }
            if (!is_audio && slot.video_q.full()) {
                return;
            }
            push_to_client_locked(slot, ref);
            slot.seeded = true;
            slot.last_seeded_chunk = ref.chunk_index();
            pushed_any = true;
        }
        if (!pushed_any && gid == end_gid) {
            break;
        }
        ++gid;
    }
}

ErrorCode FanoutRouter::subscribe(uint32_t track_mask,
                                  int64_t start_offset_us,
                                  const GopRingArena* arena,
                                  uint32_t* out_client_id) noexcept {
    if (clients_ == nullptr || out_client_id == nullptr) {
        return ErrorCode::InvalidArg;
    }
    if ((track_mask & kTrackAll) == 0u) {
        return ErrorCode::InvalidArg;
    }

    for (uint32_t i = 0; i < max_clients_; ++i) {
        std::lock_guard<std::mutex> lock(clients_[i].mu);
        if (clients_[i].active) {
            continue;
        }
        clients_[i].active = true;
        clients_[i].track_mask = track_mask & kTrackAll;
        clients_[i].audio_q.clear();
        clients_[i].video_q.clear();
        clients_[i].await_keyframe = false;
        clients_[i].seeded = false;
        clients_[i].delivered_chunks = 0;
        clients_[i].delivered_bytes = 0;
        clients_[i].dropped_b_frames = 0;
        clients_[i].dropped_p_frames = 0;
        clients_[i].dropped_video_other = 0;
        clients_[i].dropped_audio_frames = 0;

        if (arena != nullptr && start_offset_us < 0) {
            seed_history_locked(clients_[i], *arena, start_offset_us);
        }

        *out_client_id = i;
        return ErrorCode::Ok;
    }
    return ErrorCode::ArenaFull;
}

ErrorCode FanoutRouter::unsubscribe(uint32_t client_id) noexcept {
    if (clients_ == nullptr || client_id >= max_clients_) {
        return ErrorCode::InvalidArg;
    }
    std::lock_guard<std::mutex> lock(clients_[client_id].mu);
    if (!clients_[client_id].active) {
        return ErrorCode::NotFound;
    }
    clients_[client_id].audio_q.clear();
    clients_[client_id].video_q.clear();
    clients_[client_id].active = false;
    clients_[client_id].track_mask = kTrackNone;
    return ErrorCode::Ok;
}

ErrorCode FanoutRouter::set_client_tracks(uint32_t client_id, uint32_t track_mask) noexcept {
    if (clients_ == nullptr || client_id >= max_clients_ || (track_mask & kTrackAll) == 0u) {
        return ErrorCode::InvalidArg;
    }
    std::lock_guard<std::mutex> lock(clients_[client_id].mu);
    if (!clients_[client_id].active) {
        return ErrorCode::NotFound;
    }
    clients_[client_id].track_mask = track_mask & kTrackAll;
    if ((clients_[client_id].track_mask & kTrackVideo) == 0u) {
        clients_[client_id].video_q.clear();
    }
    if ((clients_[client_id].track_mask & kTrackAudio) == 0u) {
        clients_[client_id].audio_q.clear();
    }
    return ErrorCode::Ok;
}

size_t FanoutRouter::publish(const ChunkRef& ref) noexcept {
    if (clients_ == nullptr || !ref.valid()) {
        return 0;
    }
    total_published_chunks_.fetch_add(1, std::memory_order_relaxed);

    size_t delivered = 0;
    for (uint32_t i = 0; i < max_clients_; ++i) {
        std::lock_guard<std::mutex> lock(clients_[i].mu);
        if (!clients_[i].active) {
            continue;
        }
        if ((ref.track_mask() & clients_[i].track_mask) == 0u) {
            continue;
        }
        // A chunk appended while this client was being seeded is already queued.
        if (clients_[i].seeded) {
            if (ref.chunk_index() <= clients_[i].last_seeded_chunk) {
                continue;
            }
            clients_[i].seeded = false;
        }
        push_to_client_locked(clients_[i], ref);
        ++delivered;
    }
    return delivered;
}

ErrorCode FanoutRouter::try_pop_next(uint32_t client_id, ChunkRef* out_ref) noexcept {
    if (clients_ == nullptr || client_id >= max_clients_ || out_ref == nullptr) {
        return ErrorCode::InvalidArg;
    }
    out_ref->reset();

    std::lock_guard<std::mutex> lock(clients_[client_id].mu);
    ClientSlot& slot = clients_[client_id];
    if (!slot.active) {
        return ErrorCode::NotFound;
    }

    // Strict Audio-first priority egress: audio never waits behind video.
    if (!slot.audio_q.empty()) {
        *out_ref = slot.audio_q.pop_front();
        ++slot.delivered_chunks;
        slot.delivered_bytes += static_cast<uint64_t>(out_ref->size());
        return ErrorCode::Ok;
    }
    if (!slot.video_q.empty()) {
        *out_ref = slot.video_q.pop_front();
        ++slot.delivered_chunks;
        slot.delivered_bytes += static_cast<uint64_t>(out_ref->size());
        return ErrorCode::Ok;
    }
    return ErrorCode::WouldBlock;
}

ErrorCode FanoutRouter::get_client_stats(uint32_t client_id,
                                         RouterClientStats* out_stats) const noexcept {
    if (clients_ == nullptr || client_id >= max_clients_ || out_stats == nullptr) {
        return ErrorCode::InvalidArg;
    }
    std::lock_guard<std::mutex> lock(clients_[client_id].mu);
    const ClientSlot& slot = clients_[client_id];
    RouterClientStats s;
    s.client_id = client_id;
    s.track_mask = slot.track_mask;
    s.queue_depth_audio = slot.audio_q.count;
    s.queue_depth_video = slot.video_q.count;
    s.delivered_chunks = slot.delivered_chunks;
    s.delivered_bytes = slot.delivered_bytes;
    s.dropped_b_frames = slot.dropped_b_frames;
    s.dropped_p_frames = slot.dropped_p_frames;
    s.dropped_video_other = slot.dropped_video_other;
    s.dropped_audio_frames = slot.dropped_audio_frames;
    s.active = slot.active ? 1u : 0u;
    *out_stats = s;
    return ErrorCode::Ok;
}

RouterStats FanoutRouter::stats() const noexcept {
    RouterStats out;
    out.max_clients = max_clients_;
    out.total_published_chunks = total_published_chunks_.load(std::memory_order_relaxed);
    out.total_fanout_pushes = total_fanout_pushes_.load(std::memory_order_relaxed);
    out.total_dropped_video = total_dropped_video_.load(std::memory_order_relaxed);
    out.total_dropped_audio = total_dropped_audio_.load(std::memory_order_relaxed);
    if (clients_ != nullptr) {
        uint32_t active = 0;
        for (uint32_t i = 0; i < max_clients_; ++i) {
            std::lock_guard<std::mutex> lock(clients_[i].mu);
            if (clients_[i].active) {
                ++active;
            }
        }
        out.active_clients = active;
    }
    return out;
}

} // namespace streamcore::transport
