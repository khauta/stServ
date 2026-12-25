#include "core/cache/gop_ring_arena.hpp"
#include "core/memory/slab_allocator.hpp"

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using namespace streamcore;

void fill_pattern(std::vector<uint8_t>& buf, uint64_t seed) {
    for (size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<uint8_t>((seed * 131u + i * 17u) & 0xFFu);
    }
}

bool check_pattern(const uint8_t* data, size_t len, uint64_t seed) {
    for (size_t i = 0; i < len; ++i) {
        const uint8_t expected = static_cast<uint8_t>((seed * 131u + i * 17u) & 0xFFu);
        if (data[i] != expected) {
            return false;
        }
    }
    return true;
}

void test_slab_allocator_mpmc() {
    SlabAllocator slab;
    assert(slab.init(512u, 64u) == ErrorCode::Ok);

    std::atomic<uint64_t> ops{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < 2000; ++i) {
                SlabAllocator::Handle h = slab.acquire();
                if (!h.valid()) {
                    std::this_thread::yield();
                    continue;
                }
                const uint8_t tag = static_cast<uint8_t>((t * 31 + i) & 0xFF);
                std::memset(h.writable_data, tag, 128u);
                ChunkDesc d;
                d.frame_type = FrameType::VideoP;
                d.pts_us = static_cast<int64_t>(i);
                ChunkRef ref = slab.commit(h, d, 128u);
                assert(ref.valid());
                ChunkRef copy = ref;
                assert(copy.data() == ref.data());
                assert(copy.ref_count() == 2u);
                for (size_t b = 0; b < 128u; ++b) {
                    assert(copy.data()[b] == tag);
                }
                ops.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    assert(ops.load() > 0u);
    assert(slab.in_use_count() == 0u);
}

void test_gop_arena_pin_and_eviction() {
    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 8192u;
    cfg.max_gops = 16u;
    cfg.max_chunks = 64u;

    GopRingArena arena;
    assert(arena.init(cfg) == ErrorCode::Ok);

    std::vector<uint8_t> payload(1024u);
    ChunkRef pinned_ref;

    // GOP 0: IDR + P + Audio
    fill_pattern(payload, 100u);
    ChunkDesc d;
    d.pts_us = 0;
    d.duration_us = 33333u;
    d.frame_type = FrameType::VideoI;
    assert(arena.append_chunk(d, payload.data(), payload.size(), &pinned_ref) == ErrorCode::Ok);
    assert(pinned_ref.gop_id() == 0u);

    // 32-way zero-copy fan-out shares the exact same pointer.
    std::vector<ChunkRef> fanout;
    fanout.reserve(32u);
    for (int c = 0; c < 32; ++c) {
        fanout.push_back(pinned_ref);
        assert(fanout.back().data() == pinned_ref.data());
    }
    assert(pinned_ref.ref_count() == 33u);

    fill_pattern(payload, 101u);
    d.pts_us = 10000;
    d.frame_type = FrameType::Audio;
    assert(arena.append_chunk(d, payload.data(), payload.size(), nullptr) == ErrorCode::Ok);

    GopEntry g0;
    assert(arena.find_gop_by_id(0u, &g0) == ErrorCode::Ok);
    assert(g0.has_audio_sync == 1u);
    assert(g0.audio_sync_pts_us == 10000);
    assert(g0.chunk_count == 2u);
    assert(g0.ref_count == 33u);

    // Fill arena until eviction hits pinned GOP 0 -> must reject with ArenaPinned!
    bool hit_pin = false;
    for (uint64_t g = 1; g < 16; ++g) {
        fill_pattern(payload, 200u + g);
        d.pts_us = static_cast<int64_t>(g * 1000000u);
        d.frame_type = FrameType::VideoI;
        ErrorCode rc = arena.append_chunk(d, payload.data(), payload.size(), nullptr);
        if (rc == ErrorCode::ArenaPinned) {
            hit_pin = true;
            break;
        }
        assert(rc == ErrorCode::Ok);
    }
    assert(hit_pin);
    // Pinned chunk contents MUST remain completely intact.
    assert(check_pattern(pinned_ref.data(), pinned_ref.size(), 100u));

    // Release all fan-out references; eviction must now proceed cleanly.
    fanout.clear();
    pinned_ref.reset();

    for (uint64_t g = 20; g < 40; ++g) {
        fill_pattern(payload, 300u + g);
        d.pts_us = static_cast<int64_t>(g * 1000000u);
        d.frame_type = FrameType::VideoI;
        assert(arena.append_chunk(d, payload.data(), payload.size(), nullptr) == ErrorCode::Ok);
    }
    assert(arena.stats().evicted_gops > 0u);
    assert(arena.oldest_gop_id() > 0u);
}

void test_mmap_spillover() {
    std::string spill_path =
        "/tmp/streamcore_spill_test_" + std::to_string(static_cast<long>(::getpid())) + ".bin";

    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 8192u;
    cfg.mmap_spillover_bytes = 64u * 1024u;
    cfg.mmap_spillover_path = spill_path.c_str();
    cfg.enable_mmap_spillover = true;
    cfg.max_gops = 64u;
    cfg.max_chunks = 256u;

    GopRingArena arena;
    assert(arena.init(cfg) == ErrorCode::Ok);

    std::vector<uint8_t> payload(2048u);
    // Write 12 GOPs (24 KiB > 8 KiB RAM budget, < 64 KiB mmap spillover).
    for (uint64_t g = 0; g < 12; ++g) {
        fill_pattern(payload, 5000u + g);
        ChunkDesc d;
        d.pts_us = static_cast<int64_t>(g * 500000u);
        d.duration_us = 33333u;
        d.frame_type = FrameType::VideoI;
        assert(arena.append_chunk(d, payload.data(), payload.size(), nullptr) == ErrorCode::Ok);
    }

    GopArenaStats st = arena.stats();
    assert(st.spilled_gops > 0u);
    assert(st.spilled_bytes_used > 0u);
    assert(st.evicted_gops == 0u); // Everything fits in RAM + mmap!

    // Verify all 12 GOPs (both spilled mmap and RAM) are intact and searchable.
    bool saw_mmap = false;
    bool saw_ram = false;
    for (uint64_t g = 0; g < 12; ++g) {
        GopEntry info;
        assert(arena.find_gop_by_id(g, &info) == ErrorCode::Ok);
        ChunkRef ref;
        assert(arena.get_chunk_by_index(info.first_chunk_index, &ref) == ErrorCode::Ok);
        assert(check_pattern(ref.data(), ref.size(), 5000u + g));
        if (ref.is_mmap_backed()) {
            saw_mmap = true;
        } else {
            saw_ram = true;
        }
    }
    assert(saw_mmap && saw_ram);

    // PTS binary search & prev/next links across RAM <-> mmap boundary.
    GopEntry found;
    assert(arena.find_gop_by_pts(1600000, &found) == ErrorCode::Ok);
    assert(found.gop_id == 3u);
    GopEntry prev;
    assert(arena.get_previous_gop(3u, &prev) == ErrorCode::Ok && prev.gop_id == 2u);
    GopEntry next;
    assert(arena.get_next_gop(3u, &next) == ErrorCode::Ok && next.gop_id == 4u);

    arena.destroy();
    ::unlink(spill_path.c_str());
}

void test_concurrent_25_readers() {
    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 256u * 1024u;
    cfg.max_gops = 128u;
    cfg.max_chunks = 512u;

    GopRingArena arena;
    assert(arena.init(cfg) == ErrorCode::Ok);

    std::atomic<bool> done{false};
    std::atomic<uint64_t> total_verified{0};

    std::thread producer([&]() {
        std::vector<uint8_t> buf(1024u);
        for (uint64_t g = 0; g < 600; ++g) {
            fill_pattern(buf, g + 1u);
            ChunkDesc d;
            d.pts_us = static_cast<int64_t>(g * 100000u);
            d.duration_us = 33333u;
            d.frame_type = FrameType::VideoI;
            while (arena.append_chunk(d, buf.data(), buf.size(), nullptr) == ErrorCode::ArenaPinned) {
                std::this_thread::yield();
            }
            if ((g % 10u) == 0u) {
                std::this_thread::yield();
            }
        }
        done.store(true, std::memory_order_release);
    });

    std::vector<std::thread> readers;
    for (int r = 0; r < 25; ++r) {
        readers.emplace_back([&]() {
            uint64_t local_ok = 0;
            while (!done.load(std::memory_order_acquire)) {
                if (!arena.has_gops()) {
                    std::this_thread::yield();
                    continue;
                }
                const uint64_t gid = arena.latest_gop_id();
                GopEntry entry;
                if (arena.find_gop_by_id(gid, &entry) != ErrorCode::Ok) {
                    continue;
                }
                ChunkRef ref;
                if (arena.get_chunk_by_index(entry.first_chunk_index, &ref) != ErrorCode::Ok) {
                    continue;
                }
                ChunkRef copy = ref;
                assert(copy.data() == ref.data());
                assert(check_pattern(copy.data(), copy.size(), entry.gop_id + 1u));
                ++local_ok;
            }
            total_verified.fetch_add(local_ok, std::memory_order_relaxed);
        });
    }

    producer.join();
    for (auto& th : readers) {
        th.join();
    }
    assert(total_verified.load() > 0u);
}

} // namespace

int main() {
    test_slab_allocator_mpmc();
    test_gop_arena_pin_and_eviction();
    test_mmap_spillover();
    test_concurrent_25_readers();
    std::printf("PASS: test_gop_arena\n");
    return 0;
}
