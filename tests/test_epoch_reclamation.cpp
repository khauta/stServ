#include "core/cache/gop_ring_arena.hpp"
#include "core/memory/epoch_domain.hpp"
#include "core/memory/slab_allocator.hpp"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using namespace streamcore;

uint8_t pattern(uint64_t seed, size_t i) {
    return static_cast<uint8_t>((seed * 131u + i * 17u) & 0xFFu);
}

bool matches(std::span<const std::byte> data, uint64_t seed) {
    for (size_t i = 0; i < data.size(); ++i) {
        if (std::to_integer<uint8_t>(data[i]) != pattern(seed, i)) {
            return false;
        }
    }
    return true;
}

ErrorCode append(GopRingArena& arena, FrameType type, uint64_t seed, size_t len) {
    std::vector<uint8_t> buf(len);
    for (size_t i = 0; i < len; ++i) {
        buf[i] = pattern(seed, i);
    }
    ChunkDesc d;
    d.frame_type = type;
    d.pts_us = static_cast<int64_t>(seed) * 1000;
    return arena.append_chunk(d, buf.data(), len);
}

void test_reader_slots() {
    EpochDomain dom;
    assert(dom.init(2u) == ErrorCode::Ok);
    EpochDomain::Reader a;
    EpochDomain::Reader c;
    assert(dom.register_reader(a) == ErrorCode::Ok);
    {
        EpochDomain::Reader b;
        assert(dom.register_reader(b) == ErrorCode::Ok);
        assert(dom.register_reader(c) == ErrorCode::ArenaFull);
    }
    assert(dom.register_reader(c) == ErrorCode::Ok);

    {
        EpochDomain::Guard outer(a);
        {
            EpochDomain::Guard inner(a);
        }
        assert(!dom.wait_for_grace(dom.advance(), 4u, 1u)); // Ending a nested guard must not end the outer one.
    }
    assert(dom.wait_for_grace(dom.advance(), 4u, 1u));

    const uint64_t target = dom.advance();
    EpochDomain::Guard later(a);
    assert(dom.grace_elapsed(target)); // Entered after the advance: does not delay it.
}

/* Regression: the former free queue silently dropped a slab whenever a release
 * lapped a preempted acquire. Every slab must be recoverable after a full drain. */
void test_no_slab_is_ever_lost() {
    constexpr size_t kSlabs = 4u;
    for (int round = 0; round < 40; ++round) {
        SlabAllocator slab;
        assert(slab.init(64u, kSlabs) == ErrorCode::Ok);
        std::vector<std::thread> threads;
        for (int t = 0; t < 8; ++t) {
            threads.emplace_back([&]() {
                for (int i = 0; i < 2000; ++i) {
                    SlabAllocator::Handle h = slab.acquire();
                    if (h.valid()) {
                        ChunkRef ref = slab.commit(h, ChunkDesc{}, 1u);
                        assert(ref.valid());
                    }
                }
            });
        }
        for (auto& th : threads) {
            th.join();
        }
        std::vector<SlabAllocator::Handle> all;
        for (size_t i = 0; i < kSlabs; ++i) {
            all.push_back(slab.acquire());
            assert(all.back().valid());
        }
        assert(!slab.acquire().valid());
        for (auto& h : all) {
            slab.cancel(h);
        }
        assert(slab.in_use_count() == 0u);
    }
}

void test_guard_defers_slab_reuse() {
    SlabAllocator slab;
    assert(slab.init(64u, 1u) == ErrorCode::Ok);
    EpochDomain::Reader reader;
    assert(slab.epoch().register_reader(reader) == ErrorCode::Ok);
    EpochChunkCell cell;

    SlabAllocator::Handle h = slab.acquire();
    std::memset(h.writable_data, 0x5A, 64u);
    cell.store(slab.commit(h, ChunkDesc{}, 64u));
    {
        EpochDomain::Guard guard(reader);
        const ChunkControlBlock* seen = cell.peek(guard);
        cell.store({}); // Last reference dropped while a reader still looks at it.
        assert(slab.in_use_count() == 0u);
        assert(!slab.acquire().valid());
        for (size_t i = 0; i < seen->size; ++i) {
            assert(seen->data[i] == 0x5A);
        }
        assert(!cell.acquire(guard).valid());
    }
    h = slab.acquire();
    assert(h.valid());
    slab.cancel(h);
}

void test_concurrent_cell_readers() {
    SlabAllocator slab;
    assert(slab.init(256u, 8u) == ErrorCode::Ok);
    EpochChunkCell cell;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 6; ++r) {
        readers.emplace_back([&, r]() {
            EpochDomain::Reader reader;
            assert(slab.epoch().register_reader(reader) == ErrorCode::Ok);
            uint64_t n = 0;
            while (!done.load(std::memory_order_acquire) || n == 0u) {
                ChunkRef kept;
                {
                    EpochDomain::Guard guard(reader);
                    if (const ChunkControlBlock* cb = cell.peek(guard)) {
                        assert(matches(std::as_bytes(std::span(cb->data, cb->size)),
                                       static_cast<uint64_t>(cb->pts_us)));
                        ++n;
                    }
                    if (r == 0) {
                        kept = cell.acquire(guard);
                    }
                }
                if (kept) { // Must stay intact after the guard has ended.
                    assert(matches(std::as_bytes(std::span(kept.data(), kept.size())),
                                   static_cast<uint64_t>(kept.pts_us())));
                }
                std::this_thread::yield(); // Give up the CPU outside the guard, as I/O would.
            }
            reads.fetch_add(n);
        });
    }
    for (uint64_t seq = 1; seq <= 5000u;) {
        SlabAllocator::Handle h = slab.acquire();
        if (!h.valid()) {
            std::this_thread::yield();
            continue;
        }
        for (size_t i = 0; i < 256u; ++i) {
            h.writable_data[i] = pattern(seq, i);
        }
        ChunkDesc d;
        d.pts_us = static_cast<int64_t>(seq);
        cell.store(slab.commit(h, d, 256u));
        ++seq;
    }
    done.store(true, std::memory_order_release);
    for (auto& th : readers) {
        th.join();
    }
    cell.store({});
    assert(reads.load() > 0u);
    assert(slab.in_use_count() == 0u);
}

void test_arena_guard_blocks_eviction() {
    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 4096u;
    GopRingArena arena;
    assert(arena.init(cfg) == ErrorCode::Ok);
    GopRingArena other;
    assert(other.init(cfg) == ErrorCode::Ok);

    EpochDomain::Reader reader;
    assert(arena.register_reader(reader) == ErrorCode::Ok);
    for (uint64_t g = 0; g < 4; ++g) {
        assert(append(arena, FrameType::VideoI, g, 1024u) == ErrorCode::Ok);
    }

    ChunkView view;
    {
        EpochDomain::Guard guard(reader);
        assert(other.view_chunk(guard, 0u, 0u, &view) == ErrorCode::InvalidArg);
        assert(arena.view_chunk(guard, 0u, 1u, &view) == ErrorCode::WouldBlock);
        assert(arena.view_chunk(guard, 4u, 0u, &view) == ErrorCode::WouldBlock);
        assert(arena.view_chunk(guard, UINT64_MAX, 0u, &view) == ErrorCode::WouldBlock);
        assert(arena.view_chunk(guard, 0u, 0u, &view) == ErrorCode::Ok);
        assert(append(arena, FrameType::VideoI, 4u, 1024u) == ErrorCode::ArenaPinned);
        assert(arena.stats().epoch_stalls == 1u);
        assert(matches(view.payload(), 0u));
        // Closed to new lock-free readers, yet intact and still in the locked index.
        ChunkView late;
        assert(arena.view_chunk(guard, 0u, 0u, &late) == ErrorCode::NotFound);
        ChunkRef locked;
        assert(arena.get_chunk_by_index(0u, &locked) == ErrorCode::Ok);
    }

    ChunkRef kept;
    assert(arena.get_chunk_by_index(0u, &kept) == ErrorCode::Ok);
    assert(append(arena, FrameType::VideoI, 4u, 1024u) == ErrorCode::ArenaPinned);
    assert(matches(std::as_bytes(std::span(kept.data(), kept.size())), 0u));
    kept.reset();

    // A reader that keeps re-entering cannot starve the pending eviction.
    EpochDomain::Guard fresh(reader);
    assert(append(arena, FrameType::VideoI, 4u, 1024u) == ErrorCode::Ok);
    {
        // Promotion alone, with the guard long gone, must also hold off eviction.
        EpochDomain::Reader other_reader;
        assert(arena.register_reader(other_reader) == ErrorCode::Ok);
        ChunkRef promoted;
        {
            EpochDomain::Guard guard(other_reader);
            assert(arena.view_chunk(guard, 1u, 0u, &view) == ErrorCode::Ok);
            promoted = arena.retain(guard, view);
        }
        assert(append(arena, FrameType::VideoI, 5u, 1024u) == ErrorCode::ArenaPinned);
        assert(matches(std::as_bytes(std::span(promoted.data(), promoted.size())), 1u));
    }
    {
        EpochDomain::Guard guard(reader);
        assert(arena.view_chunk(guard, 0u, 0u, &view) == ErrorCode::NotFound);
        assert(arena.view_chunk(guard, 4u, 0u, &view) == ErrorCode::Ok);
        assert(matches(view.payload(), 4u));
    }
}

void test_arena_concurrent_lock_free_readers(bool spill) {
    const std::string path =
        "/tmp/streamcore_epoch_test_" + std::to_string(static_cast<long>(::getpid())) + ".bin";
    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 16u * 1024u;
    cfg.max_gops = 16u;
    cfg.max_chunks = 64u;
    if (spill) {
        cfg.enable_mmap_spillover = true;
        cfg.mmap_spillover_bytes = 16u * 1024u;
        cfg.mmap_spillover_path = path.c_str();
    }
    GopRingArena arena;
    assert(arena.init(cfg) == ErrorCode::Ok);

    std::atomic<bool> done{false};
    std::atomic<uint64_t> verified{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 6; ++r) {
        readers.emplace_back([&, r]() {
            EpochDomain::Reader reader;
            assert(arena.register_reader(reader) == ErrorCode::Ok);
            uint64_t n = 0;
            uint64_t gop = 0;
            while (!done.load(std::memory_order_acquire) || n == 0u) {
                // Mix the live edge with the GOP most likely to be mid-eviction.
                gop = (r % 2 == 0) ? arena.oldest_gop_hint()
                                   : (arena.next_gop_hint() == 0u ? 0u : arena.next_gop_hint() - 1u);
                ChunkRef kept;
                uint64_t kept_seed = 0;
                {
                    EpochDomain::Guard guard(reader);
                    for (uint64_t c = 0; c < 3u; ++c) {
                        ChunkView v;
                        if (arena.view_chunk(guard, gop, c, &v) != ErrorCode::Ok) {
                            break;
                        }
                        assert(v.gop_id() == gop);
                        assert(v.pts_us() == static_cast<int64_t>(v.chunk_index()) * 1000);
                        assert(matches(v.payload(), v.chunk_index()));
                        if (r == 0 && c == 0u) {
                            kept = arena.retain(guard, v);
                            kept_seed = v.chunk_index();
                        }
                        ++n;
                    }
                }
                if (kept) {
                    assert(matches(std::as_bytes(std::span(kept.data(), kept.size())), kept_seed));
                }
                std::this_thread::yield();
            }
            verified.fetch_add(n);
        });
    }
    for (uint64_t i = 0; i < 6000u; ++i) {
        const FrameType type = i % 3u == 0u ? FrameType::VideoI : FrameType::VideoP;
        while (append(arena, type, i, 700u) == ErrorCode::ArenaPinned) {
            std::this_thread::yield();
        }
    }
    done.store(true, std::memory_order_release);
    for (auto& th : readers) {
        th.join();
    }
    assert(verified.load() > 0u);
    const GopArenaStats st = arena.stats();
    assert(st.evicted_gops > 0u);
    if (spill) {
        assert(st.spilled_gops > 0u);
        ::unlink(path.c_str());
    }
    // Zero leaked bytes: with all readers gone a full-capacity chunk must fit.
    assert(append(arena, FrameType::VideoI, 1u, 16u * 1024u) == ErrorCode::Ok);
}

void test_hostile_sizes_and_timestamps() {
    GopRingArena arena;
    GopArenaConfig cfg;
    cfg.ram_budget_bytes = SIZE_MAX;
    assert(arena.init(cfg) == ErrorCode::InvalidArg);
    cfg.ram_budget_bytes = 4096u;
    assert(arena.init(cfg) == ErrorCode::Ok);

    const uint8_t byte = 0;
    ChunkDesc d;
    d.frame_type = FrameType::VideoI;
    d.pts_us = INT64_MAX;
    d.duration_us = UINT32_MAX;
    assert(arena.append_chunk(d, &byte, 1u) == ErrorCode::Ok);
    GopEntry e;
    assert(arena.find_gop_by_id(0u, &e) == ErrorCode::Ok);
    assert(e.end_pts_us == INT64_MAX);
    static_assert(saturating_add(INT64_MIN, -1) == INT64_MIN);
    static_assert(saturating_add(-5, 7) == 2);

    SlabAllocator slab;
    assert(slab.init(SIZE_MAX, 1u) == ErrorCode::InvalidArg);
    assert(slab.init(1u << 20, SIZE_MAX / 2u) == ErrorCode::InvalidArg);
}

} // namespace

int main() {
    test_reader_slots();
    test_no_slab_is_ever_lost();
    test_guard_defers_slab_reuse();
    test_concurrent_cell_readers();
    test_arena_guard_blocks_eviction();
    test_arena_concurrent_lock_free_readers(false);
    test_arena_concurrent_lock_free_readers(true);
    test_hostile_sizes_and_timestamps();
    std::printf("PASS: test_epoch_reclamation\n");
    return 0;
}
