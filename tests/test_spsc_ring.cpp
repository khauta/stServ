#include "core/memory/spsc_ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>

namespace {

thread_local bool g_track_rt_allocs = false;
thread_local uint64_t g_rt_alloc_count = 0;

void* tracked_alloc(std::size_t size, std::size_t align) noexcept {
    if (g_track_rt_allocs) {
        ++g_rt_alloc_count;
    }
    if (align > alignof(std::max_align_t)) {
        void* p = nullptr;
        const std::size_t rounded = (size + align - 1u) & ~(align - 1u);
        if (::posix_memalign(&p, align, rounded == 0 ? align : rounded) != 0) {
            return nullptr;
        }
        return p;
    }
    return std::malloc(size == 0 ? 1u : size);
}

} // namespace

#if defined(__GNUC__) || defined(__clang__)
#  define SC_TEST_NOINLINE __attribute__((noinline))
#else
#  define SC_TEST_NOINLINE
#endif

SC_TEST_NOINLINE void* operator new(std::size_t size) {
    void* p = tracked_alloc(size, alignof(std::max_align_t));
#if defined(__cpp_exceptions)
    if (!p) throw std::bad_alloc();
#endif
    return p;
}
SC_TEST_NOINLINE void* operator new[](std::size_t size) { return ::operator new(size); }
SC_TEST_NOINLINE void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}
SC_TEST_NOINLINE void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}
SC_TEST_NOINLINE void* operator new(std::size_t size, std::align_val_t al) {
    void* p = tracked_alloc(size, static_cast<std::size_t>(al));
#if defined(__cpp_exceptions)
    if (!p) throw std::bad_alloc();
#endif
    return p;
}
SC_TEST_NOINLINE void* operator new(std::size_t size, std::align_val_t al, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, static_cast<std::size_t>(al));
}
SC_TEST_NOINLINE void operator delete(void* p) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete[](void* p) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::size_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::align_val_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }
SC_TEST_NOINLINE void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept { std::free(p); }

int main() {
    using streamcore::SpscAudioRing;
    using streamcore::SpscRingBuffer;

    // 1. Single-threaded wrap-around, full/empty, peek, and batch ops.
    SpscRingBuffer<uint32_t, 8> ring;
    assert(ring.empty_approx());
    for (uint32_t i = 0; i < 8; ++i) {
        assert(ring.try_push(i + 10u));
    }
    assert(ring.full_approx());
    assert(!ring.try_push(999u));

    uint32_t val = 0;
    assert(ring.peek(val) && val == 10u);
    assert(ring.try_pop(val) && val == 10u);
    assert(ring.try_push(18u));

    uint32_t batch_out[8]{};
    assert(ring.pop_batch(batch_out, 8) == 8u);
    for (uint32_t i = 0; i < 8; ++i) {
        assert(batch_out[i] == i + 11u);
    }
    assert(!ring.try_pop(val));

    // 2. Concurrent SPSC stress (500,000 items, zero allocations on both threads).
    constexpr uint64_t kTotalItems = 500000u;
    SpscRingBuffer<uint64_t, 1024> mt_ring;
    std::atomic<uint64_t> prod_allocs{0};
    std::atomic<uint64_t> cons_allocs{0};

    std::thread producer([&]() {
        g_rt_alloc_count = 0;
        g_track_rt_allocs = true;
        for (uint64_t i = 1; i <= kTotalItems; ++i) {
            while (!mt_ring.try_push(i)) {
                std::this_thread::yield();
            }
        }
        g_track_rt_allocs = false;
        prod_allocs.store(g_rt_alloc_count, std::memory_order_relaxed);
    });

    std::thread consumer([&]() {
        g_rt_alloc_count = 0;
        g_track_rt_allocs = true;
        uint64_t expected = 1;
        while (expected <= kTotalItems) {
            uint64_t got = 0;
            if (mt_ring.try_pop(got)) {
                assert(got == expected);
                ++expected;
            } else {
                std::this_thread::yield();
            }
        }
        g_track_rt_allocs = false;
        cons_allocs.store(g_rt_alloc_count, std::memory_order_relaxed);
    });

    producer.join();
    consumer.join();
    assert(prod_allocs.load() == 0u);
    assert(cons_allocs.load() == 0u);

    // 3. Interleaved stereo SpscAudioRing stress with wrap-around & RT zero-alloc check.
    SpscAudioRing audio_ring;
    assert(audio_ring.init(256u, 2u));

    constexpr size_t kTotalFrames = 100000u;
    std::atomic<uint64_t> audio_prod_allocs{0};
    std::atomic<uint64_t> audio_cons_allocs{0};

    std::thread audio_prod([&]() {
        float block[73u * 2u]{};
        size_t sent = 0;
        g_rt_alloc_count = 0;
        g_track_rt_allocs = true;
        while (sent < kTotalFrames) {
            const size_t n = (kTotalFrames - sent) < 73u ? (kTotalFrames - sent) : 73u;
            for (size_t i = 0; i < n; ++i) {
                const float f = static_cast<float>(sent + i);
                block[i * 2u] = f;
                block[i * 2u + 1u] = -f;
            }
            size_t offset = 0;
            while (offset < n) {
                const size_t w = audio_ring.write_frames(block + offset * 2u, n - offset);
                offset += w;
                if (w == 0) {
                    std::this_thread::yield();
                }
            }
            sent += n;
        }
        g_track_rt_allocs = false;
        audio_prod_allocs.store(g_rt_alloc_count, std::memory_order_relaxed);
    });

    std::thread audio_cons([&]() {
        float block[64u * 2u]{};
        size_t recvd = 0;
        g_rt_alloc_count = 0;
        g_track_rt_allocs = true;
        while (recvd < kTotalFrames) {
            const size_t r = audio_ring.read_frames(block, 64u);
            for (size_t i = 0; i < r; ++i) {
                const float expected = static_cast<float>(recvd + i);
                assert(std::fabs(block[i * 2u] - expected) < 0.001f);
                assert(std::fabs(block[i * 2u + 1u] + expected) < 0.001f);
            }
            recvd += r;
            if (r == 0) {
                std::this_thread::yield();
            }
        }
        g_track_rt_allocs = false;
        audio_cons_allocs.store(g_rt_alloc_count, std::memory_order_relaxed);
    });

    audio_prod.join();
    audio_cons.join();
    assert(audio_prod_allocs.load() == 0u);
    assert(audio_cons_allocs.load() == 0u);

    std::printf("PASS: test_spsc_ring\n");
    return 0;
}
