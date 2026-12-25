#ifndef STREAMCORE_CORE_CACHE_GOP_RING_ARENA_HPP
#define STREAMCORE_CORE_CACHE_GOP_RING_ARENA_HPP

#include "core/memory/chunk_ref.hpp"
#include "core/memory/epoch_domain.hpp"
#include "core/memory/page_region.hpp"
#include "core/mux/track_types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <span>

namespace streamcore {

struct GopEntry {
    uint64_t gop_id = 0;
    int64_t start_pts_us = 0;
    int64_t end_pts_us = 0;
    uint64_t byte_offset = 0;
    uint64_t byte_length = 0;
    uint64_t audio_sync_offset = 0;
    int64_t audio_sync_pts_us = 0;
    uint64_t first_chunk_index = 0;
    uint64_t chunk_count = 0;
    uint32_t ref_count = 0;
    uint8_t spilled = 0;
    uint8_t has_audio_sync = 0;
    uint8_t valid = 0;
};

struct GopArenaConfig {
    size_t ram_budget_bytes = 128u * 1024u * 1024u;
    size_t mmap_spillover_bytes = 0;
    const char* mmap_spillover_path = nullptr;
    uint32_t max_gops = 0;   // 0 = auto-size from budget
    uint32_t max_chunks = 0; // 0 = auto-size from budget
    uint32_t max_epoch_readers = 256u; // 64 bytes each; scanned once per eviction
    bool enable_mmap_spillover = false;
};

struct GopArenaStats {
    uint64_t ram_bytes_used = 0;
    uint64_t ram_bytes_capacity = 0;
    uint64_t spilled_bytes_used = 0;
    uint64_t spilled_bytes_capacity = 0;
    uint64_t spilled_gops = 0;
    uint64_t evicted_gops = 0;
    uint64_t pinned_rejections = 0; // Includes epoch_stalls
    uint64_t epoch_stalls = 0;      // Evictions refused because a Guard outlived the wait
    uint64_t live_gops = 0;
    uint64_t live_chunks = 0;
};

/**
 * Borrowed, refcount-free view of an arena chunk. Valid ONLY while the epoch
 * Guard used to obtain it is alive; call GopRingArena::retain() to keep it longer.
 */
class ChunkView {
public:
    ChunkView() noexcept = default;

    [[nodiscard]] explicit operator bool() const noexcept { return block_ != nullptr; }
    [[nodiscard]] std::span<const std::byte> payload() const noexcept {
        return block_ != nullptr ? std::as_bytes(std::span(block_->data, block_->size))
                                 : std::span<const std::byte>{};
    }
    /* Precondition for the accessors below: the view is non-empty. */
    [[nodiscard]] uint64_t gop_id() const noexcept { return block_->gop_id; }
    [[nodiscard]] uint64_t chunk_index() const noexcept { return block_->chunk_index; }
    [[nodiscard]] int64_t pts_us() const noexcept { return block_->pts_us; }
    [[nodiscard]] int64_t dts_us() const noexcept { return block_->dts_us; }
    [[nodiscard]] uint32_t duration_us() const noexcept { return block_->duration_us; }
    [[nodiscard]] uint32_t track_mask() const noexcept { return block_->track_mask; }
    [[nodiscard]] FrameType frame_type() const noexcept { return block_->frame_type; }
    [[nodiscard]] uint32_t flags() const noexcept { return block_->flags; }

private:
    friend class GopRingArena;
    explicit ChunkView(ChunkControlBlock* block) noexcept : block_(block) {}
    ChunkControlBlock* block_ = nullptr;
};

/**
 * GOP-Indexed Circular Ring Arena with optional POSIX mmap spillover.
 *
 * - Every IDR keyframe opens a new GOP index entry storing:
 *   { gop_id, start_pts_us, end_pts_us, byte_offset, audio_sync_offset, ref_count }.
 * - Chunk payloads are allocated contiguously via a bip-buffer ring so zero-copy
 *   slices never split across the wrap boundary.
 * - Pre-allocated fixed pools of GopSlots and ChunkControlBlocks eliminate heap
 *   allocations during steady-state ingest, fan-out, and eviction.
 * - Once a ChunkRef is issued, copying/reading/releasing it is 100% lock-free.
 *   Eviction strictly skips/rejects overwriting any GOP with active_refs > 0,
 *   guaranteeing zero use-after-free across 25+ concurrent readers.
 * - Registered epoch readers can instead look up and read chunks with no mutex
 *   and no shared atomic writes (see view_chunk). Eviction unlinks a GOP and
 *   waits, for a bounded time, until no Guard can still observe it. If one still
 *   can, ingest returns ArenaPinned and the next attempt resumes the same wait.
 */
class GopRingArena {
public:
    GopRingArena() noexcept = default;
    ~GopRingArena() noexcept { destroy(); }

    GopRingArena(const GopRingArena&) = delete;
    GopRingArena& operator=(const GopRingArena&) = delete;
    GopRingArena(GopRingArena&&) = delete;
    GopRingArena& operator=(GopRingArena&&) = delete;

    ErrorCode init(const GopArenaConfig& cfg) noexcept;
    void destroy() noexcept;

    [[nodiscard]] bool is_initialized() const noexcept { return ram_data_ != nullptr; }

    /* Write a media chunk once into the arena; optionally return a retained ChunkRef. */
    ErrorCode append_chunk(const ChunkDesc& desc,
                           const uint8_t* payload,
                           size_t len,
                           ChunkRef* out_ref = nullptr) noexcept;

    /* GOP lookups (optionally returning an RAII GopPin preventing eviction). */
    ErrorCode find_gop_by_id(uint64_t gop_id, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;
    ErrorCode find_gop_by_pts(int64_t pts_us, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;
    ErrorCode get_previous_gop(uint64_t gop_id, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;
    ErrorCode get_next_gop(uint64_t gop_id, GopEntry* out_entry, GopPin* out_pin = nullptr) const noexcept;

    /* Zero-copy chunk retrieval filtered by per-client track mask (e.g., Audio-only). */
    ErrorCode get_chunk_by_index(uint64_t chunk_index, ChunkRef* out_ref) const noexcept;
    ErrorCode get_gop_chunks(uint64_t gop_id,
                             uint32_t track_mask,
                             ChunkRef* out_refs,
                             size_t max_refs,
                             size_t* out_count) const noexcept;

    /*
     * Lock-free read path. Every Reader must be reset before destroy()/init().
     *   Ok          view filled in
     *   WouldBlock  not written yet (at or beyond the live edge of the GOP)
     *   NotFound    evicted, or unlinked because eviction/spilling is under way
     *   InvalidArg  the guard does not belong to this arena
     */
    ErrorCode register_reader(EpochDomain::Reader& out_reader) const noexcept {
        return epoch_.register_reader(out_reader);
    }
    ErrorCode view_chunk(const EpochDomain::Guard& guard,
                         uint64_t gop_id,
                         uint64_t ordinal_in_gop,
                         ChunkView* out_view) const noexcept;
    /* Promote a view into an owning ChunkRef that may outlive the guard. */
    [[nodiscard]] ChunkRef retain(const EpochDomain::Guard& guard, const ChunkView& view) const noexcept;
    /* Ids currently resident: [oldest, next). A hint; may be stale on return. */
    [[nodiscard]] uint64_t oldest_gop_hint() const noexcept {
        return published_oldest_gop_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t next_gop_hint() const noexcept {
        return published_next_gop_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool has_gops() const noexcept;
    [[nodiscard]] uint64_t oldest_gop_id() const noexcept;
    [[nodiscard]] uint64_t latest_gop_id() const noexcept;
    [[nodiscard]] GopArenaStats stats() const noexcept;

private:
    struct GopSlot {
        alignas(kCacheLineSize) std::atomic<uint32_t> active_refs{0};
        // Read by lock-free readers. live_key is gop_id + 1 while reachable, else 0;
        // first_chunk_index is immutable for as long as live_key is non-zero.
        alignas(kCacheLineSize) std::atomic<uint64_t> live_key{0};
        std::atomic<uint64_t> published_chunks{0};
        uint64_t quiesce_target = 0; // Writer only: epoch awaited while unlinked, else 0.
        uint64_t gop_id = 0;
        int64_t start_pts_us = 0;
        int64_t end_pts_us = 0;
        uint64_t byte_offset = 0;
        uint64_t byte_length = 0;
        uint64_t audio_sync_offset = 0;
        int64_t audio_sync_pts_us = 0;
        uint64_t first_chunk_index = 0;
        uint64_t chunk_count = 0;
        uint8_t spilled = 0;
        uint8_t has_audio_sync = 0;
        uint8_t valid = 0;
    };

    /* Contiguous bip-buffer ring state (no wrapping inside a single chunk). */
    struct BipRing {
        size_t capacity = 0;
        size_t head = 0;
        size_t tail = 0;
        size_t wrap_limit = 0;
        size_t live_bytes = 0;
        bool wrapped = false;

        void reset(size_t cap) noexcept {
            capacity = cap;
            head = 0;
            tail = 0;
            wrap_limit = 0;
            live_bytes = 0;
            wrapped = false;
        }

        /* Compute next allocation offset if it fits without evicting anything. */
        [[nodiscard]] bool try_peek_fit(size_t aligned_len,
                                        size_t live_chunk_count,
                                        size_t oldest_offset,
                                        size_t& out_offset,
                                        bool& out_will_wrap) const noexcept {
            if (aligned_len == 0 || aligned_len > capacity) {
                return false;
            }
            if (live_chunk_count == 0) {
                out_offset = 0;
                out_will_wrap = false;
                return true;
            }
            if (!wrapped) {
                if (head + aligned_len <= capacity) {
                    out_offset = head;
                    out_will_wrap = false;
                    return true;
                }
                if (aligned_len <= oldest_offset) {
                    out_offset = 0;
                    out_will_wrap = true;
                    return true;
                }
                return false;
            }
            // wrapped == true: live regions are [tail, wrap_limit) and [0, head)
            if (head + aligned_len <= tail) {
                out_offset = head;
                out_will_wrap = false;
                return true;
            }
            return false;
        }

        void commit(size_t offset, size_t aligned_len, bool did_wrap) noexcept {
            if (did_wrap) {
                wrap_limit = head;
                wrapped = true;
                head = aligned_len;
            } else {
                head = offset + aligned_len;
            }
            live_bytes += aligned_len;
        }

        void note_oldest_removed(size_t removed_bytes,
                                 size_t remaining_live_chunks,
                                 size_t new_oldest_offset) noexcept {
            if (live_bytes >= removed_bytes) {
                live_bytes -= removed_bytes;
            } else {
                live_bytes = 0;
            }
            if (remaining_live_chunks == 0) {
                head = 0;
                tail = 0;
                wrap_limit = 0;
                live_bytes = 0;
                wrapped = false;
                return;
            }
            if (wrapped && new_oldest_offset < tail) {
                // Oldest pointer crossed the wrap boundary back to offset 0.
                wrapped = false;
                wrap_limit = 0;
            }
            tail = new_oldest_offset;
        }
    };

    [[nodiscard]] GopSlot* gop_slot(uint64_t gop_id) noexcept {
        return &gop_slots_[gop_id % max_gops_];
    }
    [[nodiscard]] const GopSlot* gop_slot(uint64_t gop_id) const noexcept {
        return &gop_slots_[gop_id % max_gops_];
    }
    [[nodiscard]] ChunkControlBlock* chunk_slot(uint64_t chunk_index) noexcept {
        return &chunk_slots_[chunk_index % max_chunks_];
    }
    [[nodiscard]] const ChunkControlBlock* chunk_slot(uint64_t chunk_index) const noexcept {
        return &chunk_slots_[chunk_index % max_chunks_];
    }

    static GopEntry snapshot_gop(const GopSlot& slot) noexcept;

    [[nodiscard]] bool quiesce_gop(GopSlot& gop) noexcept;
    static void relink_gop(GopSlot& gop) noexcept {
        gop.quiesce_target = 0;
        gop.live_key.store(gop.gop_id + 1u, std::memory_order_seq_cst);
    }
    ErrorCode ensure_metadata_capacity(bool need_new_gop) noexcept;
    ErrorCode reserve_ram(size_t aligned_len, size_t& out_offset, bool& out_will_wrap) noexcept;
    ErrorCode evict_or_spill_oldest_ram_gop() noexcept;
    ErrorCode spill_gop_to_mmap(GopSlot& gop) noexcept;
    ErrorCode evict_oldest_global_gop() noexcept;
    ErrorCode evict_oldest_spilled_gop() noexcept;

    bool init_mmap_spillover(const GopArenaConfig& cfg) noexcept;
    void destroy_mmap_spillover() noexcept;

    mutable std::mutex index_mutex_;
    mutable EpochDomain epoch_{};

    PageRegion ram_region_{};
    uint8_t* ram_data_ = nullptr;
    BipRing ram_ring_{};

    uint8_t* mmap_data_ = nullptr;
    size_t mmap_capacity_ = 0;
    int mmap_fd_ = -1;
    bool mmap_enabled_ = false;
    BipRing mmap_ring_{};

    GopSlot* gop_slots_ = nullptr;
    ChunkControlBlock* chunk_slots_ = nullptr;
    uint32_t max_gops_ = 0;
    uint32_t max_chunks_ = 0;

    // Monotonic global range of live GOPs and chunks (RAM + spilled combined).
    uint64_t oldest_gop_id_ = 0;
    uint64_t next_gop_id_ = 0;
    uint64_t oldest_chunk_index_ = 0;
    uint64_t next_chunk_index_ = 0;

    // Subset boundaries: [oldest_spilled_gop_id_, oldest_ram_gop_id_) in mmap,
    //                    [oldest_ram_gop_id_, next_gop_id_) in RAM.
    uint64_t oldest_ram_gop_id_ = 0;
    uint64_t oldest_ram_chunk_index_ = 0;
    uint64_t live_ram_chunks_ = 0;
    uint64_t live_spilled_chunks_ = 0;
    uint64_t live_spilled_gops_ = 0;

    uint64_t evicted_gops_ = 0;
    uint64_t pinned_rejections_ = 0;
    uint64_t epoch_stalls_ = 0;

    alignas(kCacheLineSize) std::atomic<uint64_t> published_oldest_gop_{0};
    std::atomic<uint64_t> published_next_gop_{0};
};

} // namespace streamcore

#endif // STREAMCORE_CORE_CACHE_GOP_RING_ARENA_HPP
