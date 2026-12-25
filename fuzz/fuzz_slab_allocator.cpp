/* Stateful fuzzer for SlabAllocator + EpochChunkCell lifecycle and reclamation. */
#include "core/memory/slab_allocator.hpp"
#include "fuzz/fuzz_input.hpp"

#include <array>
#include <cstring>
#include <optional>
#include <vector>

using namespace streamcore;

namespace {

void check(const uint8_t* data, size_t size, int64_t tag) {
    for (size_t i = 0; i < size; ++i) {
        FUZZ_CHECK(data[i] == static_cast<uint8_t>(tag));
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    FuzzInput in(data, size);
    const size_t count = 1u + in.u8() % 6u;
    SlabAllocator slab;
    FUZZ_CHECK(slab.init(1u + in.u8(), count, 1u) == ErrorCode::Ok);
    {
        EpochDomain::Reader reader;
        FUZZ_CHECK(slab.epoch().register_reader(reader) == ErrorCode::Ok);
        std::array<ChunkRef, 4> refs;
        EpochChunkCell cell;
        std::optional<EpochDomain::Guard> guard;
        const ChunkControlBlock* seen = nullptr;
        int64_t tag = 0;

        while (!in.empty()) {
            const uint8_t op = in.u8();
            ChunkRef& ref = refs[(op >> 4u) % refs.size()];
            switch (op % 7u) {
                case 0:
                case 1: {
                    SlabAllocator::Handle h = slab.acquire();
                    if (!h.valid()) {
                        break;
                    }
                    std::memset(h.writable_data, static_cast<int>(++tag & 0xFF), h.block_capacity);
                    ChunkDesc d;
                    d.pts_us = tag;
                    const size_t len = in.u8() * 2u; // Sometimes larger than the slab.
                    const bool fits = len <= h.block_capacity;
                    ChunkRef c = slab.commit(h, d, len);
                    FUZZ_CHECK(c.valid() == fits);
                    if ((op & 0x80u) != 0u) {
                        cell.store(std::move(c));
                    } else {
                        ref = std::move(c);
                    }
                    break;
                }
                case 2:
                    check(ref.data(), ref.size(), ref.pts_us());
                    ref.reset();
                    break;
                case 3:
                    cell.store(ref);
                    break;
                case 4:
                    if (guard.has_value()) {
                        if (seen != nullptr) {
                            check(seen->data, seen->size, seen->pts_us);
                            seen = nullptr;
                        }
                        guard.reset();
                    } else {
                        guard.emplace(reader);
                    }
                    break;
                case 5:
                    if (guard.has_value()) {
                        seen = cell.peek(*guard);
                    }
                    break;
                default:
                    if (guard.has_value()) {
                        ref = cell.acquire(*guard);
                    }
                    break;
            }
        }
        if (seen != nullptr) {
            check(seen->data, seen->size, seen->pts_us);
        }
    }
    FUZZ_CHECK(slab.in_use_count() == 0u);
    std::vector<SlabAllocator::Handle> all(count);
    for (auto& h : all) {
        h = slab.acquire();
        FUZZ_CHECK(h.valid()); // Zero leaked slabs after full drain.
    }
    for (auto& h : all) {
        slab.cancel(h);
    }
    return 0;
}
