#include "transport/multicast/rs_fec.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <utility>
#include <vector>

int main() {
    using namespace streamcore;
    using namespace streamcore::transport;

    std::mt19937 rng(0xFECA5EEDu);

    // 1. Exhaustive MDS verification for RS(4, 2): ALL C(6, 2) = 15 two-erasure patterns!
    {
        ReedSolomonCodec rs;
        assert(rs.init(4u, 2u) == ErrorCode::Ok);
        constexpr size_t kShardLen = 313u;
        std::vector<std::vector<uint8_t>> orig(4u, std::vector<uint8_t>(kShardLen));
        std::vector<std::vector<uint8_t>> parity(2u, std::vector<uint8_t>(kShardLen));
        for (size_t d = 0; d < 4u; ++d) {
            for (size_t b = 0; b < kShardLen; ++b) {
                orig[d][b] = static_cast<uint8_t>(rng() & 0xFFu);
            }
        }
        const uint8_t* data_ptrs[4]{ orig[0].data(), orig[1].data(), orig[2].data(), orig[3].data() };
        uint8_t* par_ptrs[2]{ parity[0].data(), parity[1].data() };
        assert(rs.encode(data_ptrs, par_ptrs, kShardLen) == ErrorCode::Ok);

        for (size_t e1 = 0; e1 < 6u; ++e1) {
            for (size_t e2 = e1 + 1u; e2 < 6u; ++e2) {
                std::vector<std::vector<uint8_t>> rx(6u, std::vector<uint8_t>(kShardLen, 0u));
                bool present[6]{ true, true, true, true, true, true };
                for (size_t i = 0; i < 4u; ++i) rx[i] = orig[i];
                for (size_t i = 0; i < 2u; ++i) rx[4u + i] = parity[i];
                present[e1] = false;
                present[e2] = false;
                std::memset(rx[e1].data(), 0xEE, kShardLen);
                std::memset(rx[e2].data(), 0xEE, kShardLen);

                uint8_t* ptrs[6]{};
                for (size_t i = 0; i < 6u; ++i) ptrs[i] = rx[i].data();
                assert(rs.decode(ptrs, present, kShardLen) == ErrorCode::Ok);
                for (size_t d = 0; d < 4u; ++d) {
                    assert(rx[d] == orig[d]);
                }
            }
        }

        // Losing 3 > m=2 shards must fail cleanly with WouldBlock.
        bool too_few[6]{ false, false, false, true, true, true };
        std::vector<std::vector<uint8_t>> rx(6u, std::vector<uint8_t>(kShardLen, 0u));
        uint8_t* ptrs[6]{};
        for (size_t i = 0; i < 6u; ++i) ptrs[i] = rx[i].data();
        assert(rs.decode(ptrs, too_few, kShardLen) == ErrorCode::WouldBlock);
    }

    // 2. Packetizer/Depacketizer end-to-end with RS(8, 4), arbitrary non-aligned length
    //    (1337 bytes), 4 consecutive burst losses, out-of-order arrival, duplicates,
    //    and a CRC-corrupted shard!
    {
        ReedSolomonCodec rs;
        assert(rs.init(8u, 4u) == ErrorCode::Ok);
        auto tx = std::make_unique<MulticastFecGroup>();
        auto rx = std::make_unique<MulticastFecGroup>();

        constexpr size_t kChunkLen = 1337u; // Non-multiple of k=8
        std::vector<uint8_t> chunk(kChunkLen);
        for (size_t i = 0; i < kChunkLen; ++i) {
            chunk[i] = static_cast<uint8_t>((i * 29u + 7u) & 0xFFu);
        }

        constexpr size_t kStride = kFecOverheadBytes + MulticastFecGroup::kMaxShardBytes;
        std::vector<uint8_t> packets(12u * kStride);
        size_t pkt_count = 0;
        size_t pkt_len = 0;
        assert(tx->packetize_chunk(rs, 99u, 7u, 55u, 1234567890123ll,
                                   static_cast<uint8_t>(kTrackVideo),
                                   static_cast<uint16_t>(kChunkFlagKeyframe),
                                   chunk.data(), chunk.size(),
                                   packets.data(), kStride, 12u,
                                   &pkt_count, &pkt_len) == ErrorCode::Ok);
        assert(pkt_count == 12u);

        // Verify exact 64-bit PTS & original_len preserved in header.
        FecPacketHeader hdr;
        const uint8_t* shard_ptr = nullptr;
        assert(fec_decode_packet(packets.data(), pkt_len, &hdr, &shard_ptr) == ErrorCode::Ok);
        assert(hdr.pts_us == 1234567890123ll && hdr.original_len == kChunkLen);

        // Corrupt packet 0 and ensure CRC rejects it cleanly.
        packets[kFecHeaderBytes] ^= 0x40u;
        std::vector<uint8_t> out(2048u);
        size_t out_len = 0;
        bool complete = false;
        assert(rx->ingest_packet(packets.data(), pkt_len, out.data(), out.size(), &out_len, &complete) ==
               ErrorCode::IoError);
        assert(!complete);
        packets[kFecHeaderBytes] ^= 0x40u;

        // Drop 4 consecutive data shards (indices 1, 2, 3, 4) -> burst loss!
        // Shuffle remaining 8 shards (0, 5, 6, 7, 8, 9, 10, 11) + duplicate index 5.
        std::vector<size_t> order{ 11u, 5u, 9u, 5u, 7u, 0u, 10u, 6u, 8u };
        for (size_t idx : order) {
            assert(rx->ingest_packet(packets.data() + idx * kStride, pkt_len,
                                     out.data(), out.size(), &out_len, &complete) == ErrorCode::Ok);
        }
        assert(complete);
        assert(out_len == kChunkLen);
        assert(std::memcmp(out.data(), chunk.data(), kChunkLen) == 0);
    }

    // 2b. A straggler from the previous group must not discard the current one.
    {
        ReedSolomonCodec rs;
        assert(rs.init(4u, 2u) == ErrorCode::Ok);
        auto fec = std::make_unique<MulticastFecGroup>();
        auto rx = std::make_unique<MulticastFecGroup>();
        const std::vector<uint8_t> chunk(400u, 0x5Au);
        std::vector<uint8_t> g1(6u * 256u), g2(6u * 256u), out(512u);
        size_t n = 0, len = 0, out_len = 0;
        bool complete = false;
        for (auto* g : { &g1, &g2 }) {
            assert(fec->packetize_chunk(rs, g == &g1 ? 1u : 2u, 0u, 0u, 0, 2u, 0u, chunk.data(), chunk.size(),
                                        g->data(), 256u, 6u, &n, &len) == ErrorCode::Ok);
        }
        const std::pair<uint8_t*, size_t> arrival[] = {
            { g1.data(), 0u }, { g2.data(), 0u }, { g2.data(), 1u }, { g2.data(), 2u },
            { g1.data(), 5u }, { g2.data(), 4u } };
        for (const auto& [buf, idx] : arrival) {
            assert(!complete);
            assert(rx->ingest_packet(buf + idx * 256u, len, out.data(), out.size(), &out_len, &complete) ==
                   ErrorCode::Ok);
        }
        assert(complete && out_len == chunk.size());
        assert(std::memcmp(out.data(), chunk.data(), chunk.size()) == 0);
    }

    // 3. Large RS(16, 4) random 4-erasure stress (50 trials).
    {
        ReedSolomonCodec rs;
        assert(rs.init(16u, 4u) == ErrorCode::Ok);
        constexpr size_t kShardLen = 512u;
        std::vector<std::vector<uint8_t>> orig(16u, std::vector<uint8_t>(kShardLen));
        std::vector<std::vector<uint8_t>> parity(4u, std::vector<uint8_t>(kShardLen));
        for (size_t d = 0; d < 16u; ++d) {
            for (size_t b = 0; b < kShardLen; ++b) orig[d][b] = static_cast<uint8_t>(rng() & 0xFFu);
        }
        const uint8_t* dp[16]{};
        uint8_t* pp[4]{};
        for (size_t i = 0; i < 16u; ++i) dp[i] = orig[i].data();
        for (size_t i = 0; i < 4u; ++i) pp[i] = parity[i].data();
        assert(rs.encode(dp, pp, kShardLen) == ErrorCode::Ok);

        std::vector<size_t> indices(20u);
        for (size_t i = 0; i < 20u; ++i) indices[i] = i;
        for (int trial = 0; trial < 50; ++trial) {
            std::shuffle(indices.begin(), indices.end(), rng);
            std::vector<std::vector<uint8_t>> rx(20u, std::vector<uint8_t>(kShardLen, 0u));
            bool present[20]{};
            for (size_t i = 0; i < 20u; ++i) present[i] = true;
            for (size_t i = 0; i < 16u; ++i) rx[i] = orig[i];
            for (size_t i = 0; i < 4u; ++i) rx[16u + i] = parity[i];
            for (size_t e = 0; e < 4u; ++e) {
                present[indices[e]] = false;
                std::memset(rx[indices[e]].data(), 0xAA, kShardLen);
            }
            uint8_t* ptrs[20]{};
            for (size_t i = 0; i < 20u; ++i) ptrs[i] = rx[i].data();
            assert(rs.decode(ptrs, present, kShardLen) == ErrorCode::Ok);
            for (size_t d = 0; d < 16u; ++d) {
                assert(rx[d] == orig[d]);
            }
        }
    }

    std::printf("PASS: test_transport_fec\n");
    return 0;
}
