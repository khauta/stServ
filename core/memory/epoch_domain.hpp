#ifndef STREAMCORE_CORE_MEMORY_EPOCH_DOMAIN_HPP
#define STREAMCORE_CORE_MEMORY_EPOCH_DOMAIN_HPP

#include "core/memory/spsc_ring_buffer.hpp"
#include "core/mux/track_types.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <thread>

#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64)
#  include <immintrin.h>
#endif

namespace streamcore {

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64)
    _mm_pause();
#elif defined(__aarch64__) && !defined(_MSC_VER)
    __asm__ __volatile__("yield");
#endif
}

/**
 * Epoch-Based Reclamation domain with a fixed, pre-allocated reader table.
 *
 * Readers announce themselves by writing only to their own cache line, so any
 * number of concurrent readers share no written cache line. Reclaimers unlink
 * an object, advance the global epoch, and may reuse the object once every
 * reader that was inside a Guard at that moment has left it.
 *
 * Safety argument (store-buffer / Dekker pattern, all operations seq_cst):
 *     reader:    slot.epoch.store(E)      then  load(link)
 *     reclaimer: link.store(unlinked)     then  load(slot.epoch)
 * In the single total order either the reclaimer observes the reader's epoch
 * and waits, or the reader observes the unlink and never touches the object.
 * Therefore BOTH the unlinking store and the reader's link load MUST be seq_cst.
 * (Plain operations rather than fences are used so ThreadSanitizer can model it.)
 *
 * A Guard must be short: one stalled reader delays reclamation for the entire
 * domain, and a reader preempted inside a Guard stalls it for a scheduler
 * timeslice (milliseconds). Hold a refcounted ChunkRef, not a Guard, across I/O or blocking calls.
 */
class EpochDomain {
    struct alignas(kCacheLineSize) Slot {
        std::atomic<uint64_t> epoch{0}; // 0 = quiescent
        std::atomic<bool> claimed{false};
    };

public:
    class Guard;

    /** RAII registration owning one reader slot. Use from one thread at a time. */
    class Reader {
    public:
        Reader() noexcept = default;
        ~Reader() noexcept { reset(); }
        Reader(const Reader&) = delete;
        Reader& operator=(const Reader&) = delete;
        Reader(Reader&&) = delete;
        Reader& operator=(Reader&&) = delete;

        /* Must not be called while a Guard on this reader is alive. */
        void reset() noexcept {
            assert(depth_ == 0u);
            if (slot_ != nullptr) {
                slot_->epoch.store(0, std::memory_order_release);
                slot_->claimed.store(false, std::memory_order_release);
                domain_->registered_.fetch_sub(1, std::memory_order_release);
                slot_ = nullptr;
                domain_ = nullptr;
            }
        }

        [[nodiscard]] bool registered() const noexcept { return slot_ != nullptr; }

    private:
        friend class EpochDomain;
        friend class Guard;
        EpochDomain* domain_ = nullptr;
        Slot* slot_ = nullptr;
        uint32_t depth_ = 0;
    };

    /** RAII read-side critical section. Nestable; wait-free. */
    class Guard {
    public:
        explicit Guard(Reader& reader) noexcept : reader_(reader) {
            if (reader_.slot_ != nullptr && reader_.depth_++ == 0u) {
                const uint64_t e = reader_.domain_->global_.load(std::memory_order_seq_cst);
                reader_.slot_->epoch.store(e, std::memory_order_seq_cst);
            }
        }
        ~Guard() noexcept {
            if (reader_.slot_ != nullptr && --reader_.depth_ == 0u) {
                reader_.slot_->epoch.store(0, std::memory_order_release);
            }
        }
        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;
        Guard(Guard&&) = delete;
        Guard& operator=(Guard&&) = delete;

        /* True only if this guard actually protects objects of `domain`. */
        [[nodiscard]] bool protects(const EpochDomain& domain) const noexcept {
            return reader_.slot_ != nullptr && reader_.domain_ == &domain;
        }

    private:
        Reader& reader_;
    };

    EpochDomain() noexcept = default;
    ~EpochDomain() noexcept { destroy(); }
    EpochDomain(const EpochDomain&) = delete;
    EpochDomain& operator=(const EpochDomain&) = delete;
    EpochDomain(EpochDomain&&) = delete;
    EpochDomain& operator=(EpochDomain&&) = delete;

    ErrorCode init(uint32_t max_readers) noexcept {
        if (max_readers == 0u) {
            return ErrorCode::InvalidArg;
        }
        destroy();
        slots_ = new (std::nothrow) Slot[max_readers];
        if (slots_ == nullptr) {
            return ErrorCode::NoMemory;
        }
        max_readers_ = max_readers;
        return ErrorCode::Ok;
    }

    /* Precondition: every Reader has been reset or destroyed. */
    void destroy() noexcept {
        assert(registered_.load(std::memory_order_acquire) == 0u);
        delete[] slots_;
        slots_ = nullptr;
        max_readers_ = 0;
        high_water_.store(0, std::memory_order_relaxed);
        global_.store(1, std::memory_order_relaxed);
    }

    [[nodiscard]] ErrorCode register_reader(Reader& out) noexcept {
        if (slots_ == nullptr) {
            return ErrorCode::InvalidState;
        }
        out.reset();
        for (uint32_t i = 0; i < max_readers_; ++i) {
            bool expected = false;
            if (slots_[i].claimed.load(std::memory_order_relaxed) ||
                !slots_[i].claimed.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
                continue;
            }
            // Raise the scan bound before this slot can ever become active.
            uint32_t hw = high_water_.load(std::memory_order_seq_cst);
            while (hw < i + 1u &&
                   !high_water_.compare_exchange_weak(hw, i + 1u, std::memory_order_seq_cst)) {
            }
            registered_.fetch_add(1, std::memory_order_relaxed);
            out.domain_ = this;
            out.slot_ = &slots_[i];
            return ErrorCode::Ok;
        }
        return ErrorCode::ArenaFull;
    }

    /* Open a new epoch after unlinking; pass the result to grace_elapsed(). */
    [[nodiscard]] uint64_t advance() noexcept {
        return global_.fetch_add(1, std::memory_order_seq_cst) + 1u;
    }

    /* True once no reader remains in a Guard entered before epoch `target`. */
    [[nodiscard]] bool grace_elapsed(uint64_t target) const noexcept {
        const uint32_t n = high_water_.load(std::memory_order_seq_cst);
        for (uint32_t i = 0; i < n; ++i) {
            if (blocks(slots_[i], target)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Wait a bounded time for grace_elapsed(target). Returns false when a reader is
     * still inside an older Guard; nothing may then be reclaimed. Retry with the
     * SAME target: only guards already open can delay it, so progress is certain,
     * whereas a fresh advance() on every retry could be starved by busy readers.
     */
    [[nodiscard]] bool wait_for_grace(uint64_t target,
                                      uint32_t max_spins = 256u,
                                      uint32_t max_yields = 32u) const noexcept {
        const uint32_t n = high_water_.load(std::memory_order_seq_cst);
        for (uint32_t i = 0; i < n; ++i) {
            while (blocks(slots_[i], target)) {
                if (max_spins > 0u) {
                    --max_spins;
                    cpu_relax();
                } else if (max_yields > 0u) {
                    --max_yields;
                    std::this_thread::yield();
                } else {
                    return false;
                }
            }
        }
        return true;
    }

    [[nodiscard]] uint32_t max_readers() const noexcept { return max_readers_; }
    [[nodiscard]] uint32_t registered_readers() const noexcept {
        return registered_.load(std::memory_order_acquire);
    }

private:
    [[nodiscard]] static bool blocks(const Slot& slot, uint64_t target) noexcept {
        const uint64_t e = slot.epoch.load(std::memory_order_seq_cst);
        return e != 0u && e < target;
    }

    Slot* slots_ = nullptr;
    uint32_t max_readers_ = 0;
    std::atomic<uint32_t> high_water_{0};
    std::atomic<uint32_t> registered_{0};
    alignas(kCacheLineSize) std::atomic<uint64_t> global_{1};
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_EPOCH_DOMAIN_HPP
