#ifndef STREAMCORE_CORE_MEMORY_SPSC_RING_BUFFER_HPP
#define STREAMCORE_CORE_MEMORY_SPSC_RING_BUFFER_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>

namespace streamcore {

inline constexpr size_t kCacheLineSize = 64;

[[nodiscard]] inline constexpr bool is_power_of_two(size_t value) noexcept {
    return value >= 2 && (value & (value - 1)) == 0;
}

[[nodiscard]] inline constexpr size_t next_power_of_two(size_t value) noexcept {
    if (value <= 2) {
        return 2;
    }
    size_t v = value - 1;
    v |= v >> 1;
    v |= v >> 2;
    v |= v >> 4;
    v |= v >> 8;
    v |= v >> 16;
#if SIZE_MAX > 0xFFFFFFFFu
    v |= v >> 32;
#endif
    return v + 1;
}

/**
 * Wait-free, lock-free Single-Producer Single-Consumer ring buffer with fixed
 * compile-time capacity and cache-line-isolated producer/consumer indices.
 *
 * Real-time guarantee: zero heap allocations, zero locks, zero exceptions.
 */
template <typename T, size_t Capacity>
class SpscRingBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "SpscRingBuffer requires trivially copyable elements for RT safety.");
    static_assert(is_power_of_two(Capacity), "SpscRingBuffer Capacity must be a power of two.");

public:
    SpscRingBuffer() noexcept = default;
    ~SpscRingBuffer() noexcept = default;

    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
    SpscRingBuffer(SpscRingBuffer&&) = delete;
    SpscRingBuffer& operator=(SpscRingBuffer&&) = delete;

    [[nodiscard]] static constexpr size_t capacity() noexcept { return Capacity; }

    bool try_push(const T& item) noexcept {
        const size_t head = head_.load(std::memory_order_relaxed);
        if ((head - cached_tail_) == Capacity) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if ((head - cached_tail_) == Capacity) {
                return false;
            }
        }
        slots_[head & kMask] = item;
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    size_t push_batch(const T* items, size_t count) noexcept {
        if (items == nullptr || count == 0) {
            return 0;
        }
        const size_t head = head_.load(std::memory_order_relaxed);
        size_t avail = Capacity - (head - cached_tail_);
        if (avail < count) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            avail = Capacity - (head - cached_tail_);
        }
        const size_t to_write = count < avail ? count : avail;
        if (to_write == 0) {
            return 0;
        }
        const size_t first_idx = head & kMask;
        const size_t first_chunk = (Capacity - first_idx) < to_write ? (Capacity - first_idx) : to_write;
        std::memcpy(&slots_[first_idx], items, first_chunk * sizeof(T));
        if (to_write > first_chunk) {
            std::memcpy(&slots_[0], items + first_chunk, (to_write - first_chunk) * sizeof(T));
        }
        head_.store(head + to_write, std::memory_order_release);
        return to_write;
    }

    bool try_pop(T& out) noexcept {
        const size_t tail = tail_.load(std::memory_order_relaxed);
        if (cached_head_ == tail) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (cached_head_ == tail) {
                return false;
            }
        }
        out = slots_[tail & kMask];
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    size_t pop_batch(T* out, size_t max_count) noexcept {
        if (out == nullptr || max_count == 0) {
            return 0;
        }
        const size_t tail = tail_.load(std::memory_order_relaxed);
        size_t avail = cached_head_ - tail;
        if (avail < max_count) {
            cached_head_ = head_.load(std::memory_order_acquire);
            avail = cached_head_ - tail;
        }
        const size_t to_read = max_count < avail ? max_count : avail;
        if (to_read == 0) {
            return 0;
        }
        const size_t first_idx = tail & kMask;
        const size_t first_chunk = (Capacity - first_idx) < to_read ? (Capacity - first_idx) : to_read;
        std::memcpy(out, &slots_[first_idx], first_chunk * sizeof(T));
        if (to_read > first_chunk) {
            std::memcpy(out + first_chunk, &slots_[0], (to_read - first_chunk) * sizeof(T));
        }
        tail_.store(tail + to_read, std::memory_order_release);
        return to_read;
    }

    [[nodiscard]] bool peek(T& out) noexcept {
        const size_t tail = tail_.load(std::memory_order_relaxed);
        if (cached_head_ == tail) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (cached_head_ == tail) {
                return false;
            }
        }
        out = slots_[tail & kMask];
        return true;
    }

    [[nodiscard]] size_t size_approx() const noexcept {
        const size_t h = head_.load(std::memory_order_acquire);
        const size_t t = tail_.load(std::memory_order_acquire);
        return h - t;
    }

    [[nodiscard]] bool empty_approx() const noexcept { return size_approx() == 0; }
    [[nodiscard]] bool full_approx() const noexcept { return size_approx() == Capacity; }

    /* Non-concurrent reset (call only when both producer and consumer are stopped). */
    void reset_unsafe() noexcept {
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
        cached_head_ = 0;
        cached_tail_ = 0;
    }

private:
    static constexpr size_t kMask = Capacity - 1;

    alignas(kCacheLineSize) std::atomic<size_t> head_{0};
    size_t cached_tail_{0};

    alignas(kCacheLineSize) std::atomic<size_t> tail_{0};
    size_t cached_head_{0};

    alignas(kCacheLineSize) T slots_[Capacity]{};
};

/**
 * Lock-free SPSC ring buffer for interleaved float PCM audio frames.
 * Memory is allocated once during init() (never inside write_frames/read_frames).
 * Strictly isolated across audio producer and RT audio callback consumer threads.
 */
class SpscAudioRing {
public:
    SpscAudioRing() noexcept = default;
    ~SpscAudioRing() noexcept { release_storage(); }

    SpscAudioRing(const SpscAudioRing&) = delete;
    SpscAudioRing& operator=(const SpscAudioRing&) = delete;
    SpscAudioRing(SpscAudioRing&&) = delete;
    SpscAudioRing& operator=(SpscAudioRing&&) = delete;

    bool init(size_t requested_frames, uint32_t channels) noexcept {
        if (channels == 0 || channels > 16 || requested_frames == 0) {
            return false;
        }
        release_storage();

        const size_t cap = next_power_of_two(requested_frames);
        const size_t total_samples = cap * static_cast<size_t>(channels);
        if (cap != 0 && total_samples / cap != static_cast<size_t>(channels)) {
            return false;
        }

        float* buf = static_cast<float*>(
            ::operator new(total_samples * sizeof(float), std::align_val_t(kCacheLineSize), std::nothrow));
        if (buf == nullptr) {
            return false;
        }
        std::memset(buf, 0, total_samples * sizeof(float));

        buffer_ = buf;
        frame_capacity_ = cap;
        mask_ = cap - 1;
        channels_ = channels;
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
        cached_tail_ = 0;
        cached_head_ = 0;
        underruns_.store(0, std::memory_order_relaxed);
        overruns_.store(0, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] bool is_initialized() const noexcept { return buffer_ != nullptr; }
    [[nodiscard]] size_t frame_capacity() const noexcept { return frame_capacity_; }
    [[nodiscard]] uint32_t channels() const noexcept { return channels_; }

    /* Producer side: RT-safe, zero allocations, zero locks. */
    size_t write_frames(const float* interleaved_pcm, size_t frame_count) noexcept {
        if (buffer_ == nullptr || interleaved_pcm == nullptr || frame_count == 0) {
            return 0;
        }
        const size_t head = head_.load(std::memory_order_relaxed);
        size_t avail = frame_capacity_ - (head - cached_tail_);
        if (avail < frame_count) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            avail = frame_capacity_ - (head - cached_tail_);
        }
        const size_t to_write = frame_count < avail ? frame_count : avail;
        if (to_write < frame_count) {
            overruns_.fetch_add(1, std::memory_order_relaxed);
        }
        if (to_write == 0) {
            return 0;
        }
        const size_t ch = static_cast<size_t>(channels_);
        const size_t first_idx = head & mask_;
        const size_t tail_room = frame_capacity_ - first_idx;
        const size_t first_frames = tail_room < to_write ? tail_room : to_write;
        std::memcpy(buffer_ + first_idx * ch, interleaved_pcm, first_frames * ch * sizeof(float));
        if (to_write > first_frames) {
            std::memcpy(buffer_,
                        interleaved_pcm + first_frames * ch,
                        (to_write - first_frames) * ch * sizeof(float));
        }
        head_.store(head + to_write, std::memory_order_release);
        return to_write;
    }

    /* Consumer side (RT audio callback): zero allocations, zero locks. */
    size_t read_frames(float* out_interleaved_pcm, size_t frame_count) noexcept {
        if (buffer_ == nullptr || out_interleaved_pcm == nullptr || frame_count == 0) {
            return 0;
        }
        const size_t tail = tail_.load(std::memory_order_relaxed);
        size_t avail = cached_head_ - tail;
        if (avail < frame_count) {
            cached_head_ = head_.load(std::memory_order_acquire);
            avail = cached_head_ - tail;
        }
        const size_t to_read = frame_count < avail ? frame_count : avail;
        if (to_read < frame_count) {
            underruns_.fetch_add(1, std::memory_order_relaxed);
        }
        if (to_read == 0) {
            return 0;
        }
        const size_t ch = static_cast<size_t>(channels_);
        const size_t first_idx = tail & mask_;
        const size_t tail_room = frame_capacity_ - first_idx;
        const size_t first_frames = tail_room < to_read ? tail_room : to_read;
        std::memcpy(out_interleaved_pcm, buffer_ + first_idx * ch, first_frames * ch * sizeof(float));
        if (to_read > first_frames) {
            std::memcpy(out_interleaved_pcm + first_frames * ch,
                        buffer_,
                        (to_read - first_frames) * ch * sizeof(float));
        }
        tail_.store(tail + to_read, std::memory_order_release);
        return to_read;
    }

    [[nodiscard]] size_t readable_frames_approx() const noexcept {
        return head_.load(std::memory_order_acquire) - tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] uint64_t underruns() const noexcept {
        return underruns_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] uint64_t overruns() const noexcept {
        return overruns_.load(std::memory_order_relaxed);
    }

    void reset_unsafe() noexcept {
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
        cached_head_ = 0;
        cached_tail_ = 0;
        underruns_.store(0, std::memory_order_relaxed);
        overruns_.store(0, std::memory_order_relaxed);
    }

private:
    void release_storage() noexcept {
        if (buffer_ != nullptr) {
            ::operator delete(buffer_, std::align_val_t(kCacheLineSize));
            buffer_ = nullptr;
        }
        frame_capacity_ = 0;
        mask_ = 0;
        channels_ = 0;
    }

    alignas(kCacheLineSize) std::atomic<size_t> head_{0};
    size_t cached_tail_{0};

    alignas(kCacheLineSize) std::atomic<size_t> tail_{0};
    size_t cached_head_{0};

    alignas(kCacheLineSize) std::atomic<uint64_t> underruns_{0};
    std::atomic<uint64_t> overruns_{0};

    float* buffer_{nullptr};
    size_t frame_capacity_{0};
    size_t mask_{0};
    uint32_t channels_{0};
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_SPSC_RING_BUFFER_HPP
