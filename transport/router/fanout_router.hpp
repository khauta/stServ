#ifndef STREAMCORE_TRANSPORT_ROUTER_FANOUT_ROUTER_HPP
#define STREAMCORE_TRANSPORT_ROUTER_FANOUT_ROUTER_HPP

#include "core/cache/gop_ring_arena.hpp"
#include "core/memory/chunk_ref.hpp"
#include "core/mux/track_types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace streamcore::transport {

struct RouterClientStats {
    uint32_t client_id = 0;
    uint32_t track_mask = kTrackNone;
    uint32_t queue_depth_audio = 0;
    uint32_t queue_depth_video = 0;
    uint64_t delivered_chunks = 0;
    uint64_t delivered_bytes = 0;
    uint64_t dropped_b_frames = 0;
    uint64_t dropped_p_frames = 0;
    uint64_t dropped_video_other = 0;
    uint64_t dropped_audio_frames = 0;
    uint8_t active = 0;
};

struct RouterStats {
    uint32_t active_clients = 0;
    uint32_t max_clients = 0;
    uint64_t total_published_chunks = 0;
    uint64_t total_fanout_pushes = 0;
    uint64_t total_dropped_video = 0;
    uint64_t total_dropped_audio = 0;
};

/**
 * Zero-Copy Multi-Client Fan-Out Router with Per-Client Track Masks and
 * Audio-First Priority Shedding.
 *
 * - Media payloads are NEVER copied on fan-out: each matching subscriber
 *   receives an 8-byte ChunkRef handle referencing the GOP Ring Arena slab.
 * - Per-client mutexes isolate every subscriber: a stalled slow client never
 *   blocks the producer, healthy clients, or the RT audio thread.
 * - Dual-lane egress always drains Audio before Video.
 * - When a slow client's Video queue fills, it sheds B-frames first, then whole
 *   GOPs. A P-frame is never dropped alone: everything after it would decode to
 *   garbage, so delivery resumes at a keyframe instead.
 * - `release_gops_through()` lets the producer reclaim arena space held only by
 *   queued refs, so a stalled client cannot stop ingest for everyone else.
 * - Zero heap allocations after init(); -fno-exceptions/-fno-rtti compatible.
 */
class FanoutRouter {
public:
    FanoutRouter() noexcept = default;
    ~FanoutRouter() noexcept { destroy(); }

    FanoutRouter(const FanoutRouter&) = delete;
    FanoutRouter& operator=(const FanoutRouter&) = delete;
    FanoutRouter(FanoutRouter&&) = delete;
    FanoutRouter& operator=(FanoutRouter&&) = delete;

    ErrorCode init(uint32_t max_clients,
                   uint32_t audio_queue_cap,
                   uint32_t video_queue_cap) noexcept;
    void destroy() noexcept;

    [[nodiscard]] bool is_initialized() const noexcept { return clients_ != nullptr; }

    /* Register a subscriber. If `arena != nullptr && start_offset_us < 0`,
     * pre-seeds the client's queues with cached GOP history starting near
     * `latest_pts + start_offset_us` (zero copy). */
    ErrorCode subscribe(uint32_t track_mask,
                        int64_t start_offset_us,
                        const GopRingArena* arena,
                        uint32_t* out_client_id) noexcept;

    ErrorCode unsubscribe(uint32_t client_id) noexcept;
    ErrorCode set_client_tracks(uint32_t client_id, uint32_t track_mask) noexcept;

    /* Fan out one immutable ChunkRef to all matching subscribers (zero copy).
     * Returns number of clients that accepted the handle (or shed-replaced). */
    size_t publish(const ChunkRef& ref) noexcept;

    /* Drop every queued ref to GOPs with id <= `gop_id`, across all clients. Used
     * when those refs are all that keeps the arena from evicting. Returns the
     * number of refs dropped. */
    size_t release_gops_through(uint64_t gop_id) noexcept;

    /* Pop the next highest-priority ChunkRef for `client_id` (Audio before Video).
     * Returns ErrorCode::WouldBlock when both lanes are empty. */
    ErrorCode try_pop_next(uint32_t client_id, ChunkRef* out_ref) noexcept;

    ErrorCode get_client_stats(uint32_t client_id, RouterClientStats* out_stats) const noexcept;
    [[nodiscard]] RouterStats stats() const noexcept;

private:
    struct RefQueue {
        ChunkRef* slots = nullptr;
        uint32_t cap = 0;
        uint32_t head = 0;
        uint32_t count = 0;

        [[nodiscard]] bool full() const noexcept { return count == cap; }
        [[nodiscard]] bool empty() const noexcept { return count == 0; }
        [[nodiscard]] uint32_t slot_index(uint32_t logical_pos) const noexcept {
            return (head + logical_pos) % cap;
        }

        [[nodiscard]] const ChunkRef& front() const noexcept { return slots[head]; }

        void push_back(const ChunkRef& ref) noexcept {
            slots[slot_index(count)] = ref;
            ++count;
        }

        ChunkRef pop_front() noexcept {
            ChunkRef out = static_cast<ChunkRef&&>(slots[head]);
            slots[head].reset();
            head = (head + 1u) % cap;
            --count;
            return out;
        }

        /* Remove first matching frame type from oldest end, shifting compactly. */
        bool evict_first_of_type(FrameType ft) noexcept {
            for (uint32_t i = 0; i < count; ++i) {
                const uint32_t idx = slot_index(i);
                if (slots[idx].frame_type() == ft) {
                    // Release immediately to free GOP arena pins!
                    for (uint32_t j = i; j + 1u < count; ++j) {
                        slots[slot_index(j)] = static_cast<ChunkRef&&>(slots[slot_index(j + 1u)]);
                    }
                    slots[slot_index(count - 1u)].reset();
                    --count;
                    return true;
                }
            }
            return false;
        }

        /* True if a second GOP is queued behind the oldest one. */
        [[nodiscard]] bool has_later_keyframe() const noexcept {
            for (uint32_t i = 1; i < count; ++i) {
                if (slots[slot_index(i)].frame_type() == FrameType::VideoI) {
                    return true;
                }
            }
            return false;
        }

        void clear() noexcept {
            for (uint32_t i = 0; i < count; ++i) {
                slots[slot_index(i)].reset();
            }
            head = 0;
            count = 0;
        }
    };

    struct ClientSlot {
        mutable std::mutex mu;
        bool active = false;
        uint32_t track_mask = kTrackNone;
        RefQueue audio_q{};
        RefQueue video_q{};
        bool await_keyframe = false; // Video dropped mid-GOP; skip to the next I-frame.
        bool seeded = false;
        uint64_t last_seeded_chunk = 0; // Already queued from history; skip on publish.
        uint64_t delivered_chunks = 0;
        uint64_t delivered_bytes = 0;
        uint64_t dropped_b_frames = 0;
        uint64_t dropped_p_frames = 0;
        uint64_t dropped_video_other = 0;
        uint64_t dropped_audio_frames = 0;
    };

    void count_video_drop(ClientSlot& slot, FrameType type) noexcept;
    void drop_oldest_video_locked(ClientSlot& slot) noexcept;
    void drop_oldest_video_gop_locked(ClientSlot& slot) noexcept;
    void push_to_client_locked(ClientSlot& slot, const ChunkRef& ref) noexcept;
    void seed_history_locked(ClientSlot& slot,
                             const GopRingArena& arena,
                             int64_t start_offset_us) noexcept;

    ClientSlot* clients_ = nullptr;
    ChunkRef* audio_storage_ = nullptr;
    ChunkRef* video_storage_ = nullptr;
    uint32_t max_clients_ = 0;
    uint32_t audio_cap_ = 0;
    uint32_t video_cap_ = 0;

    std::atomic<uint64_t> total_published_chunks_{0};
    std::atomic<uint64_t> total_fanout_pushes_{0};
    std::atomic<uint64_t> total_dropped_video_{0};
    std::atomic<uint64_t> total_dropped_audio_{0};
};

} // namespace streamcore::transport

#endif // STREAMCORE_TRANSPORT_ROUTER_FANOUT_ROUTER_HPP
