/*
 * Stateful fuzzer for GopRingArena: random interleavings of ingest, eviction,
 * mmap spillover, refcounted reads, GOP pins, and epoch-guarded views.
 *
 * Every payload is a function of its chunk index, so recycled or misplaced
 * memory is caught as a content mismatch even without a sanitizer.
 */
#include "core/cache/gop_ring_arena.hpp"
#include "fuzz/fuzz_input.hpp"

#include <array>
#include <cstring>
#include <optional>
#include <string>
#include <unistd.h>
#include <vector>

using namespace streamcore;

namespace {

uint8_t pattern(uint64_t index, size_t i) noexcept {
    return static_cast<uint8_t>((index * 131u + i * 17u + 1u) & 0xFFu);
}

void check_payload(const uint8_t* data, size_t len, uint64_t index) {
    for (size_t i = 0; i < len; ++i) {
        FUZZ_CHECK(data[i] == pattern(index, i));
    }
}

void check_ref(const ChunkRef& ref) {
    if (ref) {
        check_payload(ref.data(), ref.size(), ref.chunk_index());
    }
}

/* Remembers what was observed: an illegally evicted chunk reads back as empty,
 * so checking only the view's current contents would pass vacuously. */
struct HeldView {
    ChunkView view;
    std::span<const std::byte> payload;
    uint64_t index = 0;

    HeldView() = default;
    explicit HeldView(const ChunkView& v) : view(v), payload(v.payload()), index(v.chunk_index()) {}

    void check() const {
        if (view) {
            FUZZ_CHECK(view.chunk_index() == index);
            FUZZ_CHECK(view.payload().data() == payload.data());
            FUZZ_CHECK(view.payload().size() == payload.size());
            check_payload(reinterpret_cast<const uint8_t*>(payload.data()), payload.size(), index);
        }
    }
};

const char* spill_path() {
    static const std::string path = [] {
        const char* dir = ::access("/dev/shm", W_OK) == 0 ? "/dev/shm" : "/tmp";
        return std::string(dir) + "/sc_fuzz_" + std::to_string(static_cast<long>(::getpid()));
    }();
    return path.c_str();
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    FuzzInput in(data, size);

    GopArenaConfig cfg;
    cfg.ram_budget_bytes = 4096u + static_cast<size_t>(in.u8()) * 64u;
    cfg.max_gops = 1u + in.u8() % 16u;
    cfg.max_chunks = 1u + in.u8() % 48u;
    cfg.max_epoch_readers = 1u;
    if ((in.u8() & 1u) != 0u) {
        cfg.enable_mmap_spillover = true;
        cfg.mmap_spillover_bytes = 4096u * (1u + in.u8() % 4u);
        cfg.mmap_spillover_path = spill_path();
    }

    GopRingArena arena;
    const ErrorCode init_rc = arena.init(cfg);
    if (cfg.enable_mmap_spillover) {
        ::unlink(spill_path()); // The mapping keeps the file alive.
    }
    FUZZ_CHECK(init_rc == ErrorCode::Ok);

    std::array<ChunkRef, 8> refs;
    std::array<GopPin, 2> pins;
    std::array<HeldView, 4> views;
    EpochDomain::Reader reader;
    FUZZ_CHECK(arena.register_reader(reader) == ErrorCode::Ok);
    std::optional<EpochDomain::Guard> guard;
    std::vector<uint8_t> buf;
    uint64_t next_index = 0;

    const auto pick_gop = [&]() {
        const uint8_t sel = in.u8();
        return sel >= 250u ? in.u64() : arena.oldest_gop_hint() + sel % 18u;
    };

    while (!in.empty()) {
        const uint8_t op = in.u8();
        const size_t slot = in.u8();
        switch (op % 11u) {
            case 0:
            case 1:
            case 2: {
                size_t len = static_cast<size_t>(in.u8()) * 8u;
                if ((op & 0x80u) != 0u) {
                    len = in.u32() % (cfg.ram_budget_bytes + 128u);
                }
                buf.resize(len);
                for (size_t i = 0; i < len; ++i) {
                    buf[i] = pattern(next_index, i);
                }
                ChunkDesc d;
                d.frame_type = static_cast<FrameType>(in.u8() % 5u);
                d.track_mask = in.u8();
                d.flags = in.u8();
                d.pts_us = (op & 0x40u) != 0u ? static_cast<int64_t>(in.u64())
                                              : static_cast<int64_t>(next_index) * 1000;
                d.duration_us = in.u32();
                ChunkRef out;
                const ErrorCode rc = arena.append_chunk(d, buf.data(), len, &out);
                if (rc == ErrorCode::Ok) {
                    FUZZ_CHECK(out.chunk_index() == next_index);
                    ++next_index;
                    check_ref(out);
                    if ((slot & 1u) != 0u) {
                        refs[slot % refs.size()] = out;
                    }
                } else {
                    FUZZ_CHECK(!out.valid());
                    FUZZ_CHECK(rc == ErrorCode::ArenaPinned || rc == ErrorCode::ArenaFull);
                }
                break;
            }
            case 3:
                check_ref(refs[slot % refs.size()]);
                refs[slot % refs.size()].reset();
                break;
            case 4: {
                const uint64_t idx = next_index - in.u8();
                ChunkRef out;
                if (arena.get_chunk_by_index(idx, &out) == ErrorCode::Ok) {
                    FUZZ_CHECK(out.chunk_index() == idx);
                    check_ref(out);
                    refs[slot % refs.size()] = std::move(out);
                }
                break;
            }
            case 5: {
                GopEntry e;
                (void)arena.find_gop_by_id(pick_gop(), &e, &pins[slot % pins.size()]);
                break;
            }
            case 6:
                pins[slot % pins.size()].reset();
                break;
            case 7: {
                GopEntry e;
                (void)arena.find_gop_by_pts(static_cast<int64_t>(in.u64()), &e);
                std::array<ChunkRef, 5> out;
                size_t n = 0;
                (void)arena.get_gop_chunks(pick_gop(), in.u8(), out.data(), out.size(), &n);
                for (const ChunkRef& r : out) {
                    check_ref(r);
                }
                break;
            }
            case 8:
                if (guard.has_value()) {
                    for (HeldView& v : views) {
                        v.check(); // Must have survived every eviction since.
                        v = HeldView{};
                    }
                    guard.reset();
                } else {
                    guard.emplace(reader);
                }
                break;
            case 9:
                if (guard.has_value()) {
                    ChunkView v;
                    const uint64_t gop = pick_gop();
                    if (arena.view_chunk(*guard, gop, in.u8() % 8u, &v) == ErrorCode::Ok) {
                        FUZZ_CHECK(v.gop_id() == gop);
                        views[slot % views.size()] = HeldView(v);
                        views[slot % views.size()].check();
                    }
                }
                break;
            default:
                if (guard.has_value()) {
                    refs[slot % refs.size()] = arena.retain(*guard, views[slot % views.size()].view);
                }
                break;
        }
        const GopArenaStats st = arena.stats();
        FUZZ_CHECK(st.live_gops <= cfg.max_gops && st.live_chunks <= cfg.max_chunks);
        FUZZ_CHECK(st.ram_bytes_used <= st.ram_bytes_capacity);
        FUZZ_CHECK(st.spilled_bytes_used <= st.spilled_bytes_capacity);
    }

    for (const ChunkRef& r : refs) {
        check_ref(r);
    }
    for (const HeldView& v : views) {
        v.check();
    }
    guard.reset();
    for (ChunkRef& r : refs) {
        r.reset();
    }
    for (GopPin& p : pins) {
        p.reset();
    }

    // Zero leaked slabs: once drained, one chunk may claim the entire arena.
    buf.assign(cfg.ram_budget_bytes, 0u);
    ChunkDesc d;
    d.frame_type = FrameType::VideoI;
    FUZZ_CHECK(arena.append_chunk(d, buf.data(), buf.size()) == ErrorCode::Ok);
    return 0;
}
