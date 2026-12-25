#ifndef STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP
#define STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP

#include "core/memory/chunk_ref.hpp"
#include "core/memory/epoch_domain.hpp"
#include "core/memory/page_region.hpp"
#include "core/memory/spsc_ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>

namespace streamcore {

[[nodiscard]] inline constexpr size_t align_up(size_t value, size_t alignment) noexcept {
    return (value + alignment - 1) & ~(alignment - 1);
}

/**
 * Lock-free fixed-capacity slab allocator with Epoch-Based Reclamation.
 *
 * Payloads and control blocks are allocated once in init(). A slab moves
 *     free -> writable Handle -> published ChunkRef -> limbo -> free
 * and leaves limbo only after every epoch Guard that could still observe it has
 * ended, so guarded readers may dereference a slab without touching its refcount.
 *
 * Limbo is drained in batches, by acquire(), only when the free list is empty.
 * acquire() can therefore return an invalid Handle although every ChunkRef has
 * been dropped, if a reader is still inside a Guard or another thread is
 * mid-reclaim. That is back-pressure, never a lost slab: retry later.
 */
class SlabAllocator {
public:
    struct Handle {
        uint8_t* writable_data = nullptr;
        size_t block_capacity = 0;
        ChunkControlBlock* block = nullptr;

        [[nodiscard]] bool valid() const noexcept {
            return writable_data != nullptr && block != nullptr;
        }
    };

    SlabAllocator() noexcept = default;
    ~SlabAllocator() noexcept { destroy(); }

    SlabAllocator(const SlabAllocator&) = delete;
    SlabAllocator& operator=(const SlabAllocator&) = delete;
    SlabAllocator(SlabAllocator&&) = delete;
    SlabAllocator& operator=(SlabAllocator&&) = delete;

    ErrorCode init(size_t block_size, size_t block_count, uint32_t max_epoch_readers = 64u) noexcept {
        if (block_size == 0 || block_count == 0 || block_count >= kNil ||
            block_size > SIZE_MAX / 2u) {
            return ErrorCode::InvalidArg;
        }
        const size_t aligned_bs = align_up(block_size, kCacheLineSize);
        if (block_count > (SIZE_MAX / 2u) / aligned_bs) {
            return ErrorCode::InvalidArg;
        }
        destroy();

        const ErrorCode rc = epoch_.init(max_epoch_readers);
        if (rc != ErrorCode::Ok) {
            return rc;
        }
        blocks_ = new (std::nothrow) ChunkControlBlock[block_count];
        next_ = new (std::nothrow) std::atomic<uint32_t>[block_count];
        if (blocks_ == nullptr || next_ == nullptr || !region_.allocate(aligned_bs * block_count)) {
            destroy();
            return ErrorCode::NoMemory;
        }
        block_size_ = aligned_bs;
        block_count_ = block_count;

        for (size_t i = 0; i < block_count; ++i) {
            blocks_[i].pool_slot_index = static_cast<uint32_t>(i);
            blocks_[i].deleter = &SlabAllocator::on_chunk_release;
            blocks_[i].deleter_ctx = this;
            blocks_[i].data = slab(i);
            next_[i].store(i + 1u < block_count ? static_cast<uint32_t>(i + 1u) : kNil,
                           std::memory_order_relaxed);
        }
        pool_poison(region_.data(), region_.size());
        free_head_.store(pack(0u, 0u), std::memory_order_release);
        return ErrorCode::Ok;
    }

    /* Precondition: no live Handle, ChunkRef, Guard, or registered Reader. */
    void destroy() noexcept {
        assert(in_use_.load(std::memory_order_acquire) == 0u);
        epoch_.destroy();
        region_.release();
        delete[] blocks_;
        blocks_ = nullptr;
        delete[] next_;
        next_ = nullptr;
        block_size_ = 0;
        block_count_ = 0;
        pending_head_ = kNil;
        pending_target_ = 0;
        free_head_.store(pack(kNil, 0u), std::memory_order_relaxed);
        limbo_head_.store(kNil, std::memory_order_relaxed);
        in_use_.store(0, std::memory_order_relaxed);
    }

    /* Lock-free acquire of a writable pre-allocated slab slot. */
    [[nodiscard]] Handle acquire() noexcept {
        if (blocks_ == nullptr) {
            return {};
        }
        uint32_t idx = pop_free();
        if (idx == kNil) {
            reclaim();
            idx = pop_free();
            if (idx == kNil) {
                return {};
            }
        }
        in_use_.fetch_add(1, std::memory_order_relaxed);
        pool_unpoison(slab(idx), block_size_);
        ChunkControlBlock* cb = &blocks_[idx];
        cb->ref_count.store(1, std::memory_order_relaxed);
        cb->size = 0;
        cb->aligned_size = block_size_;
        cb->valid = 1;
        return Handle{slab(idx), block_size_, cb};
    }

    /* Publish a filled slab slot as an immutable zero-copy ChunkRef. */
    [[nodiscard]] ChunkRef commit(Handle& handle, const ChunkDesc& desc, size_t len) noexcept {
        if (!handle.valid() || len > handle.block_capacity) {
            cancel(handle);
            return {};
        }
        ChunkControlBlock* cb = handle.block;
        cb->size = len;
        cb->pts_us = desc.pts_us;
        cb->dts_us = desc.dts_us;
        cb->duration_us = desc.duration_us;
        cb->track_mask = desc.normalized_track_mask();
        cb->frame_type = desc.frame_type;
        cb->flags = desc.normalized_flags();
        handle = {};
        return ChunkRef::adopt_retained(cb);
    }

    /* Return an uncommitted slab. A Handle must end in commit() or cancel(). */
    void cancel(Handle& handle) noexcept {
        if (handle.valid()) {
            ChunkRef::release_raw(handle.block);
        }
        handle = {};
    }

    /* Move slabs whose grace period has ended back to the free list. */
    void reclaim() noexcept {
        if (reclaiming_.exchange(true, std::memory_order_acquire)) {
            return; // Another thread is already draining limbo.
        }
        recycle_pending_if_safe();
        if (pending_head_ == kNil) {
            // Everything taken here was unlinked before the epoch is advanced.
            pending_head_ = limbo_head_.exchange(kNil, std::memory_order_acquire);
            if (pending_head_ != kNil) {
                pending_target_ = epoch_.advance();
                recycle_pending_if_safe();
            }
        }
        reclaiming_.store(false, std::memory_order_release);
    }

    [[nodiscard]] EpochDomain& epoch() noexcept { return epoch_; }
    [[nodiscard]] size_t block_size() const noexcept { return block_size_; }
    [[nodiscard]] size_t block_count() const noexcept { return block_count_; }
    /* Slabs owned by a Handle or ChunkRef (excludes slabs waiting in limbo). */
    [[nodiscard]] size_t in_use_count() const noexcept {
        return in_use_.load(std::memory_order_acquire);
    }

private:
    static constexpr uint32_t kNil = UINT32_MAX;

    /* The 32-bit tag defeats ABA unless exactly 2^32 head updates occur while
     * one thread is suspended between its load and its CAS. */
    [[nodiscard]] static constexpr uint64_t pack(uint32_t index, uint32_t tag) noexcept {
        return (static_cast<uint64_t>(tag) << 32u) | index;
    }
    [[nodiscard]] static constexpr uint32_t index_of(uint64_t h) noexcept {
        return static_cast<uint32_t>(h & 0xFFFFFFFFu);
    }
    [[nodiscard]] static constexpr uint32_t tag_of(uint64_t h) noexcept {
        return static_cast<uint32_t>(h >> 32u);
    }

    [[nodiscard]] uint8_t* slab(size_t idx) const noexcept {
        return region_.data() + idx * block_size_;
    }

    [[nodiscard]] uint32_t pop_free() noexcept {
        uint64_t head = free_head_.load(std::memory_order_acquire);
        while (index_of(head) != kNil) {
            const uint32_t idx = index_of(head);
            const uint32_t next = next_[idx].load(std::memory_order_relaxed);
            if (free_head_.compare_exchange_weak(head, pack(next, tag_of(head) + 1u),
                                                 std::memory_order_acquire,
                                                 std::memory_order_acquire)) {
                return idx;
            }
        }
        return kNil;
    }

    void recycle_pending_if_safe() noexcept {
        if (pending_head_ == kNil || !epoch_.grace_elapsed(pending_target_)) {
            return;
        }
        uint32_t tail = pending_head_;
        for (;;) {
            pool_poison(slab(tail), block_size_);
            const uint32_t next = next_[tail].load(std::memory_order_relaxed);
            if (next == kNil) {
                break;
            }
            tail = next;
        }
        uint64_t head = free_head_.load(std::memory_order_relaxed);
        do {
            next_[tail].store(index_of(head), std::memory_order_relaxed);
        } while (!free_head_.compare_exchange_weak(head, pack(pending_head_, tag_of(head) + 1u),
                                                   std::memory_order_release,
                                                   std::memory_order_relaxed));
        pending_head_ = kNil;
    }

    /* Last reference dropped. Guarded readers may still be reading the block, so
     * only the side-table link is written here, never the block or its payload. */
    static void on_chunk_release(ChunkControlBlock* block, void* ctx) noexcept {
        auto* self = static_cast<SlabAllocator*>(ctx);
        const uint32_t idx = block->pool_slot_index;
        uint32_t head = self->limbo_head_.load(std::memory_order_relaxed);
        do {
            self->next_[idx].store(head, std::memory_order_relaxed);
        } while (!self->limbo_head_.compare_exchange_weak(head, idx, std::memory_order_release,
                                                          std::memory_order_relaxed));
        self->in_use_.fetch_sub(1, std::memory_order_release);
    }

    EpochDomain epoch_{};
    PageRegion region_{};
    ChunkControlBlock* blocks_ = nullptr;
    std::atomic<uint32_t>* next_ = nullptr;
    size_t block_size_ = 0;
    size_t block_count_ = 0;

    alignas(kCacheLineSize) std::atomic<uint64_t> free_head_{pack(kNil, 0u)};
    alignas(kCacheLineSize) std::atomic<uint32_t> limbo_head_{kNil};
    alignas(kCacheLineSize) std::atomic<size_t> in_use_{0};
    alignas(kCacheLineSize) std::atomic<bool> reclaiming_{false};
    uint32_t pending_head_ = kNil;  // Guarded by reclaiming_.
    uint64_t pending_target_ = 0;   // Guarded by reclaiming_.
};

/**
 * Atomically replaceable owner of one slab-backed chunk (e.g. "latest frame").
 * peek() costs no refcount update; the result is valid only within the Guard,
 * which must belong to the epoch domain of the slab's SlabAllocator.
 */
class EpochChunkCell {
public:
    EpochChunkCell() noexcept = default;
    ~EpochChunkCell() noexcept { store({}); }
    EpochChunkCell(const EpochChunkCell&) = delete;
    EpochChunkCell& operator=(const EpochChunkCell&) = delete;
    EpochChunkCell(EpochChunkCell&&) = delete;
    EpochChunkCell& operator=(EpochChunkCell&&) = delete;

    void store(ChunkRef next) noexcept {
        ChunkRef::release_raw(cell_.exchange(next.detach(), std::memory_order_seq_cst));
    }

    [[nodiscard]] const ChunkControlBlock* peek(const EpochDomain::Guard&) const noexcept {
        return cell_.load(std::memory_order_seq_cst);
    }

    /* Extend a chunk's life beyond the Guard; empty if its last owner just left. */
    [[nodiscard]] ChunkRef acquire(const EpochDomain::Guard&) const noexcept {
        return ChunkRef::try_retain_guarded(cell_.load(std::memory_order_seq_cst));
    }

private:
    std::atomic<ChunkControlBlock*> cell_{nullptr};
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP
