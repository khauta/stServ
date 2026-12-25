#ifndef STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP
#define STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP

#include "core/memory/chunk_ref.hpp"
#include "core/memory/spsc_ring_buffer.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>

namespace streamcore {

[[nodiscard]] inline constexpr size_t align_up(size_t value, size_t alignment) noexcept {
    return (value + alignment - 1) & ~(alignment - 1);
}

/**
 * Lock-free bounded MPMC slab allocator built on a Vyukov sequence-numbered
 * free-index queue. Pre-allocates both aligned payload blocks and intrusive
 * ChunkControlBlocks once during init(); acquire, commit, fan-out, and release
 * perform zero heap allocations and acquire zero mutexes.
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

    ErrorCode init(size_t block_size, size_t block_count) noexcept {
        if (block_size == 0 || block_count == 0) {
            return ErrorCode::InvalidArg;
        }
        destroy();

        const size_t aligned_bs = align_up(block_size, kCacheLineSize);
        if (aligned_bs != 0 && block_count > (SIZE_MAX / aligned_bs)) {
            return ErrorCode::InvalidArg;
        }
        const size_t total_bytes = aligned_bs * block_count;
        const size_t q_cap = next_power_of_two(block_count);

        uint8_t* slab = static_cast<uint8_t*>(
            ::operator new(total_bytes, std::align_val_t(kCacheLineSize), std::nothrow));
        ChunkControlBlock* blocks = new (std::nothrow) ChunkControlBlock[block_count];
        QueueSlot* queue = static_cast<QueueSlot*>(
            ::operator new(q_cap * sizeof(QueueSlot), std::align_val_t(kCacheLineSize), std::nothrow));

        if (slab == nullptr || blocks == nullptr || queue == nullptr) {
            ::operator delete(slab, std::align_val_t(kCacheLineSize));
            delete[] blocks;
            ::operator delete(queue, std::align_val_t(kCacheLineSize));
            return ErrorCode::NoMemory;
        }

        std::memset(slab, 0, total_bytes);
        for (size_t i = 0; i < q_cap; ++i) {
            queue[i].sequence.store(i, std::memory_order_relaxed);
            queue[i].value = 0;
        }

        slab_ = slab;
        blocks_ = blocks;
        queue_ = queue;
        block_size_ = aligned_bs;
        block_count_ = block_count;
        queue_mask_ = q_cap - 1;
        enqueue_pos_.store(0, std::memory_order_relaxed);
        dequeue_pos_.store(0, std::memory_order_relaxed);
        in_use_.store(0, std::memory_order_relaxed);

        for (size_t i = 0; i < block_count; ++i) {
            blocks_[i].pool_slot_index = static_cast<uint32_t>(i);
            blocks_[i].deleter = &SlabAllocator::on_chunk_release;
            blocks_[i].deleter_ctx = this;
            blocks_[i].data = slab_ + i * aligned_bs;
            enqueue_index(static_cast<uint32_t>(i));
        }

        return ErrorCode::Ok;
    }

    void destroy() noexcept {
        if (slab_ != nullptr) {
            ::operator delete(slab_, std::align_val_t(kCacheLineSize));
            slab_ = nullptr;
        }
        delete[] blocks_;
        blocks_ = nullptr;
        if (queue_ != nullptr) {
            ::operator delete(queue_, std::align_val_t(kCacheLineSize));
            queue_ = nullptr;
        }
        block_size_ = 0;
        block_count_ = 0;
        queue_mask_ = 0;
        enqueue_pos_.store(0, std::memory_order_relaxed);
        dequeue_pos_.store(0, std::memory_order_relaxed);
        in_use_.store(0, std::memory_order_relaxed);
    }

    /* Lock-free acquire of a writable pre-allocated slab slot. */
    [[nodiscard]] Handle acquire() noexcept {
        uint32_t idx = 0;
        if (queue_ == nullptr || !dequeue_index(idx)) {
            return {};
        }
        in_use_.fetch_add(1, std::memory_order_relaxed);
        ChunkControlBlock* cb = &blocks_[idx];
        cb->ref_count.store(1, std::memory_order_relaxed);
        cb->owner_pin = nullptr;
        cb->deleter = &SlabAllocator::on_chunk_release;
        cb->deleter_ctx = this;
        cb->size = 0;
        cb->aligned_size = block_size_;
        cb->valid = 1;
        cb->in_mmap = 0;
        Handle h;
        h.writable_data = slab_ + static_cast<size_t>(idx) * block_size_;
        h.block_capacity = block_size_;
        h.block = cb;
        return h;
    }

    /* Publish a filled slab slot as an immutable zero-copy ChunkRef. */
    [[nodiscard]] ChunkRef commit(Handle& handle, const ChunkDesc& desc, size_t len) noexcept {
        if (!handle.valid() || len > handle.block_capacity) {
            if (handle.valid()) {
                ChunkRef::release_raw(handle.block);
                handle = {};
            }
            return {};
        }
        ChunkControlBlock* cb = handle.block;
        cb->data = handle.writable_data;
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

    [[nodiscard]] size_t block_size() const noexcept { return block_size_; }
    [[nodiscard]] size_t block_count() const noexcept { return block_count_; }
    [[nodiscard]] size_t in_use_count() const noexcept {
        return in_use_.load(std::memory_order_acquire);
    }

private:
    struct QueueSlot {
        std::atomic<size_t> sequence{0};
        uint32_t value = 0;
    };

    static void on_chunk_release(ChunkControlBlock* block, void* ctx) noexcept {
        auto* self = static_cast<SlabAllocator*>(ctx);
        block->valid = 0;
        const uint32_t idx = block->pool_slot_index;
        self->in_use_.fetch_sub(1, std::memory_order_release);
        self->enqueue_index(idx);
    }

    void enqueue_index(uint32_t value) noexcept {
        QueueSlot* slot = nullptr;
        size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            slot = &queue_[pos & queue_mask_];
            const size_t seq = slot->sequence.load(std::memory_order_acquire);
            const intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        slot->value = value;
        slot->sequence.store(pos + 1, std::memory_order_release);
    }

    bool dequeue_index(uint32_t& out) noexcept {
        QueueSlot* slot = nullptr;
        size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            slot = &queue_[pos & queue_mask_];
            const size_t seq = slot->sequence.load(std::memory_order_acquire);
            const intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);
            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }
        out = slot->value;
        slot->sequence.store(pos + queue_mask_ + 1, std::memory_order_release);
        return true;
    }

    uint8_t* slab_ = nullptr;
    ChunkControlBlock* blocks_ = nullptr;
    QueueSlot* queue_ = nullptr;
    size_t block_size_ = 0;
    size_t block_count_ = 0;
    size_t queue_mask_ = 0;

    alignas(kCacheLineSize) std::atomic<size_t> enqueue_pos_{0};
    alignas(kCacheLineSize) std::atomic<size_t> dequeue_pos_{0};
    alignas(kCacheLineSize) std::atomic<size_t> in_use_{0};
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_SLAB_ALLOCATOR_HPP
