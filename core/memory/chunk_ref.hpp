#ifndef STREAMCORE_CORE_MEMORY_CHUNK_REF_HPP
#define STREAMCORE_CORE_MEMORY_CHUNK_REF_HPP

#include "core/memory/spsc_ring_buffer.hpp"
#include "core/mux/track_types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace streamcore {

struct ChunkControlBlock;

using ChunkDeleterFn = void (*)(ChunkControlBlock* block, void* ctx) noexcept;

/**
 * Intrusive atomically reference-counted control block describing an immutable
 * media payload stored inside a pre-allocated slab or GOP ring arena.
 *
 * Ownership invariant:
 *   - For GopRingArena-backed chunks, `owner_pin` points to the owning GOP slot's
 *     atomic `active_refs`. Whenever a ChunkRef is retained, `owner_pin` is
 *     incremented before `ref_count`; whenever released, `ref_count` is
 *     decremented before `owner_pin`. Thus `*owner_pin >= sum(block.ref_count)`
 *     holds at every instant, making lock-free copy/release completely race-free
 *     with respect to GOP lookup and eviction.
 *   - For SlabAllocator-backed chunks, `owner_pin` is nullptr and `deleter`
 *     retires the slot into epoch limbo when `ref_count` transitions 1 -> 0.
 *
 * `ref_count` lives on its own cache line so retain/release traffic does not
 * invalidate the read-only metadata used by epoch-guarded readers.
 */
struct ChunkControlBlock {
    std::atomic<uint32_t>* owner_pin = nullptr;
    ChunkDeleterFn deleter = nullptr;
    void* deleter_ctx = nullptr;

    const uint8_t* data = nullptr;
    size_t size = 0;
    size_t aligned_size = 0;
    uint64_t arena_offset = 0;
    uint64_t chunk_index = 0;
    uint64_t gop_id = 0;
    int64_t pts_us = 0;
    int64_t dts_us = 0;
    uint32_t duration_us = 0;
    uint32_t track_mask = kTrackNone;
    FrameType frame_type = FrameType::Metadata;
    uint32_t flags = kChunkFlagNone;
    uint32_t pool_slot_index = 0;
    uint8_t in_mmap = 0;
    uint8_t valid = 0;

    alignas(kCacheLineSize) std::atomic<uint32_t> ref_count{0};
};

/**
 * Lightweight 8-byte zero-copy handle to an immutable media chunk.
 * Copying pushes a single atomic increment; moving touches zero atomics.
 */
class ChunkRef {
public:
    ChunkRef() noexcept = default;

    ~ChunkRef() noexcept { reset(); }

    ChunkRef(const ChunkRef& other) noexcept : block_(other.block_) {
        if (block_ != nullptr) {
            retain_existing(block_);
        }
    }

    ChunkRef& operator=(const ChunkRef& other) noexcept {
        if (this != &other) {
            ChunkControlBlock* old = block_;
            block_ = other.block_;
            if (block_ != nullptr) {
                retain_existing(block_);
            }
            if (old != nullptr) {
                release_raw(old);
            }
        }
        return *this;
    }

    ChunkRef(ChunkRef&& other) noexcept : block_(other.block_) { other.block_ = nullptr; }

    ChunkRef& operator=(ChunkRef&& other) noexcept {
        if (this != &other) {
            if (block_ != nullptr) {
                release_raw(block_);
            }
            block_ = other.block_;
            other.block_ = nullptr;
        }
        return *this;
    }

    /* Adopt a block whose reference count has already been incremented by the producer. */
    [[nodiscard]] static ChunkRef adopt_retained(ChunkControlBlock* block) noexcept {
        ChunkRef ref;
        ref.block_ = block;
        return ref;
    }

    /* Retain a second handle from an already-live raw control block (e.g., C ABI retain). */
    [[nodiscard]] static ChunkRef retain_from_live(ChunkControlBlock* block) noexcept {
        if (block == nullptr) {
            return {};
        }
        retain_existing(block);
        return adopt_retained(block);
    }

    /* Retain a slab-backed block observed under an epoch Guard, unless its last
     * reference is already gone. The Guard keeps the block from being recycled. */
    [[nodiscard]] static ChunkRef try_retain_guarded(ChunkControlBlock* block) noexcept {
        if (block == nullptr) {
            return {};
        }
        uint32_t refs = block->ref_count.load(std::memory_order_relaxed);
        while (refs != 0u) {
            if (block->ref_count.compare_exchange_weak(refs, refs + 1u, std::memory_order_acquire,
                                                       std::memory_order_relaxed)) {
                return adopt_retained(block);
            }
        }
        return {};
    }

    /* Transfer ownership out to a C11 ABI view without extra atomic operations. */
    [[nodiscard]] ChunkControlBlock* detach() noexcept {
        ChunkControlBlock* out = block_;
        block_ = nullptr;
        return out;
    }

    /* Release a raw handle detached across the C11 ABI. */
    static void release_raw(ChunkControlBlock* block) noexcept {
        if (block == nullptr) {
            return;
        }
        // Snapshot pointers BEFORE decrementing any counter; once owner_pin or
        // ref_count reaches 0, the block may be immediately recycled.
        std::atomic<uint32_t>* owner_pin = block->owner_pin;
        ChunkDeleterFn deleter = block->deleter;
        void* ctx = block->deleter_ctx;

        const uint32_t prev = block->ref_count.fetch_sub(1, std::memory_order_acq_rel);
        if (owner_pin != nullptr) {
            owner_pin->fetch_sub(1, std::memory_order_acq_rel);
        } else if (prev == 1 && deleter != nullptr) {
            deleter(block, ctx);
        }
    }

    void reset() noexcept {
        if (block_ != nullptr) {
            ChunkControlBlock* old = block_;
            block_ = nullptr;
            release_raw(old);
        }
    }

    [[nodiscard]] explicit operator bool() const noexcept { return block_ != nullptr; }
    [[nodiscard]] bool valid() const noexcept { return block_ != nullptr; }
    [[nodiscard]] const ChunkControlBlock* get() const noexcept { return block_; }

    [[nodiscard]] const uint8_t* data() const noexcept {
        return block_ != nullptr ? block_->data : nullptr;
    }
    [[nodiscard]] size_t size() const noexcept { return block_ != nullptr ? block_->size : 0; }
    [[nodiscard]] uint64_t chunk_index() const noexcept {
        return block_ != nullptr ? block_->chunk_index : 0;
    }
    [[nodiscard]] uint64_t gop_id() const noexcept {
        return block_ != nullptr ? block_->gop_id : 0;
    }
    [[nodiscard]] int64_t pts_us() const noexcept { return block_ != nullptr ? block_->pts_us : 0; }
    [[nodiscard]] int64_t dts_us() const noexcept { return block_ != nullptr ? block_->dts_us : 0; }
    [[nodiscard]] uint32_t duration_us() const noexcept {
        return block_ != nullptr ? block_->duration_us : 0;
    }
    [[nodiscard]] uint32_t track_mask() const noexcept {
        return block_ != nullptr ? block_->track_mask : kTrackNone;
    }
    [[nodiscard]] FrameType frame_type() const noexcept {
        return block_ != nullptr ? block_->frame_type : FrameType::Metadata;
    }
    [[nodiscard]] uint32_t flags() const noexcept {
        return block_ != nullptr ? block_->flags : kChunkFlagNone;
    }
    [[nodiscard]] bool is_keyframe() const noexcept {
        return block_ != nullptr && (block_->flags & kChunkFlagKeyframe) != 0u;
    }
    [[nodiscard]] bool is_mmap_backed() const noexcept {
        return block_ != nullptr && block_->in_mmap != 0;
    }
    [[nodiscard]] uint32_t ref_count() const noexcept {
        return block_ != nullptr ? block_->ref_count.load(std::memory_order_acquire) : 0u;
    }

private:
    static void retain_existing(ChunkControlBlock* block) noexcept {
        if (block->owner_pin != nullptr) {
            block->owner_pin->fetch_add(1, std::memory_order_relaxed);
        }
        block->ref_count.fetch_add(1, std::memory_order_relaxed);
    }

    ChunkControlBlock* block_ = nullptr;
};

static_assert(sizeof(ChunkRef) == sizeof(void*),
              "ChunkRef must remain a single-pointer lightweight handle.");

/**
 * RAII pin keeping a GOP entry resident against circular eviction while a
 * reader (e.g., SCRUB_BACKWARD Reverse Decode Window) inspects it.
 */
class GopPin {
public:
    GopPin() noexcept = default;
    ~GopPin() noexcept { reset(); }

    GopPin(const GopPin& other) noexcept : pin_(other.pin_) {
        if (pin_ != nullptr) {
            pin_->fetch_add(1, std::memory_order_relaxed);
        }
    }

    GopPin& operator=(const GopPin& other) noexcept {
        if (this != &other) {
            reset();
            pin_ = other.pin_;
            if (pin_ != nullptr) {
                pin_->fetch_add(1, std::memory_order_relaxed);
            }
        }
        return *this;
    }

    GopPin(GopPin&& other) noexcept : pin_(other.pin_) { other.pin_ = nullptr; }

    GopPin& operator=(GopPin&& other) noexcept {
        if (this != &other) {
            reset();
            pin_ = other.pin_;
            other.pin_ = nullptr;
        }
        return *this;
    }

    [[nodiscard]] static GopPin adopt_retained(std::atomic<uint32_t>* pin) noexcept {
        GopPin p;
        p.pin_ = pin;
        return p;
    }

    void reset() noexcept {
        if (pin_ != nullptr) {
            std::atomic<uint32_t>* old = pin_;
            pin_ = nullptr;
            old->fetch_sub(1, std::memory_order_acq_rel);
        }
    }

    [[nodiscard]] explicit operator bool() const noexcept { return pin_ != nullptr; }

private:
    std::atomic<uint32_t>* pin_ = nullptr;
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_CHUNK_REF_HPP
