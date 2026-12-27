#include "core/cache/gop_ring_arena.hpp"
#include "transport/router/fanout_router.hpp"

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

namespace {

using namespace streamcore;
using namespace streamcore::transport;

void fill_payload(std::vector<uint8_t>& buf, uint64_t seed) {
    for (size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<uint8_t>((seed * 37u + i * 13u) & 0xFFu);
    }
}

bool verify_payload(const uint8_t* data, size_t len, uint64_t seed) {
    for (size_t i = 0; i < len; ++i) {
        if (data[i] != static_cast<uint8_t>((seed * 37u + i * 13u) & 0xFFu)) {
            return false;
        }
    }
    return true;
}

void test_audio_priority_and_track_filtering() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 256u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);

    FanoutRouter router;
    assert(router.init(32u, 16u, 16u) == ErrorCode::Ok);

    uint32_t c_audio = 0, c_video = 0, c_av = 0;
    assert(router.subscribe(kTrackAudio, 0, nullptr, &c_audio) == ErrorCode::Ok);
    assert(router.subscribe(kTrackVideo, 0, nullptr, &c_video) == ErrorCode::Ok);
    assert(router.subscribe(kTrackAll, 0, nullptr, &c_av) == ErrorCode::Ok);

    std::vector<uint8_t> buf(256u);
    ChunkRef v_ref, a_ref;
    ChunkDesc d;

    // Publish Video FIRST, Audio SECOND: AV client must dequeue AUDIO FIRST!
    fill_payload(buf, 1u);
    d = ChunkDesc{ 0, 0, 33333u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
    assert(arena.append_chunk(d, buf.data(), buf.size(), &v_ref) == ErrorCode::Ok);
    assert(router.publish(v_ref) == 2u); // Video + AV only

    fill_payload(buf, 2u);
    d = ChunkDesc{ 10000, 10000, 20000u, kTrackAudio, FrameType::Audio, kChunkFlagAudio };
    assert(arena.append_chunk(d, buf.data(), buf.size(), &a_ref) == ErrorCode::Ok);
    assert(router.publish(a_ref) == 2u); // Audio + AV only

    ChunkRef rx;
    assert(router.try_pop_next(c_av, &rx) == ErrorCode::Ok);
    assert(rx.frame_type() == FrameType::Audio && rx.data() == a_ref.data());
    assert(router.try_pop_next(c_av, &rx) == ErrorCode::Ok);
    assert(rx.frame_type() == FrameType::VideoI && rx.data() == v_ref.data());
    assert(router.try_pop_next(c_av, &rx) == ErrorCode::WouldBlock);

    assert(router.try_pop_next(c_audio, &rx) == ErrorCode::Ok);
    assert(rx.data() == a_ref.data());
    assert(router.try_pop_next(c_audio, &rx) == ErrorCode::WouldBlock);

    assert(router.try_pop_next(c_video, &rx) == ErrorCode::Ok);
    assert(rx.data() == v_ref.data());
    assert(router.try_pop_next(c_video, &rx) == ErrorCode::WouldBlock);
}

void test_stalled_client_isolation_and_shedding() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 512u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);

    // Tiny video queue (depth=6) forces shedding quickly on the stalled client.
    FanoutRouter router;
    assert(router.init(25u, 64u, 6u) == ErrorCode::Ok);

    std::vector<uint32_t> fast(24u);
    for (size_t i = 0; i < 24u; ++i) {
        assert(router.subscribe(kTrackAll, 0, nullptr, &fast[i]) == ErrorCode::Ok);
    }
    uint32_t stalled = 0;
    assert(router.subscribe(kTrackAll, 0, nullptr, &stalled) == ErrorCode::Ok);

    std::vector<uint8_t> buf(256u);
    for (uint64_t f = 0; f < 40; ++f) {
        ChunkDesc d;
        if ((f % 8u) == 0u) {
            d = ChunkDesc{ static_cast<int64_t>(f * 33333u), 0, 33333u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
        } else if ((f % 4u) == 1u) {
            d = ChunkDesc{ static_cast<int64_t>(f * 33333u), 0, 20000u, kTrackAudio, FrameType::Audio, kChunkFlagAudio };
        } else if ((f % 2u) == 0u) {
            d = ChunkDesc{ static_cast<int64_t>(f * 33333u), 0, 33333u, kTrackVideo, FrameType::VideoB, kChunkFlagBFrame };
        } else {
            d = ChunkDesc{ static_cast<int64_t>(f * 33333u), 0, 33333u, kTrackVideo, FrameType::VideoP, kChunkFlagPFrame };
        }
        fill_payload(buf, f + 1u);
        ChunkRef ref;
        assert(arena.append_chunk(d, buf.data(), buf.size(), &ref) == ErrorCode::Ok);
        (void)router.publish(ref);

        // Drain all 24 healthy clients every frame; leave `stalled` completely untouched.
        for (uint32_t cid : fast) {
            ChunkRef rx;
            while (router.try_pop_next(cid, &rx) == ErrorCode::Ok) {
                assert(verify_payload(rx.data(), rx.size(), rx.chunk_index() + 1u));
            }
        }
    }

    for (uint32_t cid : fast) {
        RouterClientStats cs;
        assert(router.get_client_stats(cid, &cs) == ErrorCode::Ok);
        assert(cs.delivered_chunks == 40u);
        assert(cs.dropped_b_frames == 0u && cs.dropped_p_frames == 0u && cs.dropped_audio_frames == 0u);
    }

    RouterClientStats slow;
    assert(router.get_client_stats(stalled, &slow) == ErrorCode::Ok);
    assert(slow.dropped_b_frames > 0u);
    assert(slow.dropped_p_frames > 0u);
    assert(slow.dropped_audio_frames == 0u); // Audio preserved!

    // Unsubscribing the stalled client must immediately release all GOP pins.
    assert(router.unsubscribe(stalled) == ErrorCode::Ok);
    for (uint64_t g = arena.oldest_gop_id(); g <= arena.latest_gop_id(); ++g) {
        GopEntry info;
        assert(arena.find_gop_by_id(g, &info) == ErrorCode::Ok);
        assert(info.ref_count == 0u);
    }
}

/* What a slow client receives must decode: every P/B follows its keyframe with no
 * missing P in between. */
void test_shedding_never_breaks_a_gop() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 512u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);
    FanoutRouter router;
    assert(router.init(1u, 8u, 6u) == ErrorCode::Ok);
    uint32_t cid = 0;
    assert(router.subscribe(kTrackVideo, 0, nullptr, &cid) == ErrorCode::Ok);

    const uint8_t payload[64]{};
    uint64_t expected_next = 0;
    bool gop_ok = false;
    size_t received = 0;
    for (uint64_t f = 0; f < 600u; ++f) {
        const bool key = (f % 10u) == 0u;
        ChunkDesc d{ static_cast<int64_t>(f * 1000u), 0, 1000u, kTrackVideo,
                     key ? FrameType::VideoI : FrameType::VideoP,
                     key ? kChunkFlagKeyframe : kChunkFlagPFrame };
        ChunkRef ref;
        assert(arena.append_chunk(d, payload, sizeof(payload), &ref) == ErrorCode::Ok);
        (void)router.publish(ref);
        ref.reset();
        // Reads at an uneven pace that averages slower than the producer.
        for (uint64_t n = 0; n < ((f / 7u) % 3u); ++n) {
            ChunkRef rx;
            if (router.try_pop_next(cid, &rx) != ErrorCode::Ok) {
                break;
            }
            ++received;
            if (rx.frame_type() == FrameType::VideoI) {
                gop_ok = true;
            } else {
                assert(gop_ok && rx.chunk_index() == expected_next);
            }
            expected_next = rx.chunk_index() + 1u;
        }
    }
    RouterClientStats cs;
    assert(router.get_client_stats(cid, &cs) == ErrorCode::Ok);
    assert(cs.dropped_p_frames > 0u && received > 100u);
}

void test_release_gops_unpins_arena() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 64u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);
    FanoutRouter router;
    assert(router.init(2u, 256u, 256u) == ErrorCode::Ok);
    uint32_t stalled = 0;
    assert(router.subscribe(kTrackAll, 0, nullptr, &stalled) == ErrorCode::Ok);

    std::vector<uint8_t> buf(4096u);
    ErrorCode rc = ErrorCode::Ok;
    ChunkDesc d{ 0, 0, 1000u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
    for (int i = 0; i < 100 && rc == ErrorCode::Ok; ++i) {
        ChunkRef ref;
        rc = arena.append_chunk(d, buf.data(), buf.size(), &ref);
        (void)router.publish(ref);
    }
    assert(rc == ErrorCode::ArenaPinned);
    assert(router.release_gops_through(arena.oldest_gop_id()) == 1u);
    assert(arena.append_chunk(d, buf.data(), buf.size(), nullptr) == ErrorCode::Ok);
}

/* A chunk already queued from history must not be delivered twice. */
void test_seeded_chunk_is_not_duplicated() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 64u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);
    FanoutRouter router;
    assert(router.init(2u, 16u, 16u) == ErrorCode::Ok);
    const uint8_t payload[64]{};
    ChunkDesc d{ 0, 0, 1000000u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
    ChunkRef ref;
    assert(arena.append_chunk(d, payload, sizeof(payload), &ref) == ErrorCode::Ok);
    uint32_t cid = 0; // Subscribes between append and publish.
    assert(router.subscribe(kTrackAll, -1000000, &arena, &cid) == ErrorCode::Ok);
    (void)router.publish(ref);
    ChunkRef rx;
    assert(router.try_pop_next(cid, &rx) == ErrorCode::Ok);
    assert(router.try_pop_next(cid, &rx) == ErrorCode::WouldBlock);
    d.pts_us = 1000000;
    assert(arena.append_chunk(d, payload, sizeof(payload), &ref) == ErrorCode::Ok);
    (void)router.publish(ref);
    assert(router.try_pop_next(cid, &rx) == ErrorCode::Ok);
}

void test_history_rewind_and_mt_28_clients() {
    GopArenaConfig acfg;
    acfg.ram_budget_bytes = 2u * 1024u * 1024u;
    GopRingArena arena;
    assert(arena.init(acfg) == ErrorCode::Ok);

    std::vector<uint8_t> buf(256u);
    for (uint64_t g = 0; g < 6u; ++g) {
        fill_payload(buf, 100u + g);
        ChunkDesc d{ static_cast<int64_t>(g * 1000000u), 0, 1000000u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
        assert(arena.append_chunk(d, buf.data(), buf.size(), nullptr) == ErrorCode::Ok);
    }

    FanoutRouter router;
    assert(router.init(32u, 128u, 128u) == ErrorCode::Ok);

    // Subscribe -2s from live edge (latest end = 6s -> target 4s -> GOP 4).
    uint32_t rewind_cid = 0;
    assert(router.subscribe(kTrackVideo, -2000000ll, &arena, &rewind_cid) == ErrorCode::Ok);
    ChunkRef rx;
    assert(router.try_pop_next(rewind_cid, &rx) == ErrorCode::Ok);
    assert(rx.gop_id() == 4u);
    assert(router.try_pop_next(rewind_cid, &rx) == ErrorCode::Ok);
    assert(rx.gop_id() == 5u);
    assert(router.try_pop_next(rewind_cid, &rx) == ErrorCode::WouldBlock);
    assert(router.unsubscribe(rewind_cid) == ErrorCode::Ok);

    // Concurrent producer + 28 subscriber threads under TSan/ASan.
    std::vector<uint32_t> cids(28u);
    for (size_t i = 0; i < cids.size(); ++i) {
        const uint32_t mask = (i % 3 == 0) ? kTrackAudio : ((i % 3 == 1) ? kTrackVideo : kTrackAll);
        assert(router.subscribe(mask, 0, nullptr, &cids[i]) == ErrorCode::Ok);
    }

    std::atomic<bool> done{false};
    std::atomic<uint64_t> total_rx{0};
    std::vector<std::thread> consumers;
    for (uint32_t cid : cids) {
        consumers.emplace_back([&, cid]() {
            uint64_t local = 0;
            ChunkRef ref;
            while (!done.load(std::memory_order_acquire) ||
                   router.try_pop_next(cid, &ref) == ErrorCode::Ok) {
                if (ref.valid()) {
                    assert(verify_payload(ref.data(), ref.size(), ref.chunk_index() + 1u));
                    ++local;
                    ref.reset();
                } else if (router.try_pop_next(cid, &ref) == ErrorCode::Ok) {
                    assert(verify_payload(ref.data(), ref.size(), ref.chunk_index() + 1u));
                    ++local;
                    ref.reset();
                } else {
                    std::this_thread::yield();
                }
            }
            total_rx.fetch_add(local, std::memory_order_relaxed);
        });
    }

    for (uint64_t f = 0; f < 400; ++f) {
        ChunkDesc d;
        if ((f % 10u) == 0u) {
            d = ChunkDesc{ static_cast<int64_t>(f * 20000u), 0, 20000u, kTrackVideo, FrameType::VideoI, kChunkFlagKeyframe };
        } else if ((f % 3u) == 0u) {
            d = ChunkDesc{ static_cast<int64_t>(f * 20000u), 0, 20000u, kTrackAudio, FrameType::Audio, kChunkFlagAudio };
        } else {
            d = ChunkDesc{ static_cast<int64_t>(f * 20000u), 0, 20000u, kTrackVideo, FrameType::VideoB, kChunkFlagBFrame };
        }
        fill_payload(buf, 6u + f + 1u); // matches chunk_index + 1 (6 prior GOP chunks exist)
        ChunkRef ref;
        while (arena.append_chunk(d, buf.data(), buf.size(), &ref) == ErrorCode::ArenaPinned) {
            std::this_thread::yield();
        }
        (void)router.publish(ref);
    }

    done.store(true, std::memory_order_release);
    for (auto& th : consumers) {
        th.join();
    }
    assert(total_rx.load() > 0u);
    for (uint32_t cid : cids) {
        assert(router.unsubscribe(cid) == ErrorCode::Ok);
    }
}

} // namespace

int main() {
    test_audio_priority_and_track_filtering();
    test_stalled_client_isolation_and_shedding();
    test_shedding_never_breaks_a_gop();
    test_release_gops_unpins_arena();
    test_seeded_chunk_is_not_duplicated();
    test_history_rewind_and_mt_28_clients();
    std::printf("PASS: test_fanout_router\n");
    return 0;
}
