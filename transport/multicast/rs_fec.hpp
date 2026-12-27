#ifndef STREAMCORE_TRANSPORT_MULTICAST_RS_FEC_HPP
#define STREAMCORE_TRANSPORT_MULTICAST_RS_FEC_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::transport {

/**
 * Systematic GF(2^8) Reed-Solomon Erasure Codec (primitive poly 0x11D).
 *
 * MDS property: given k data shards and m parity shards (k + m <= kMaxTotalShards),
 * ANY combination of up to m missing shards (data, parity, or mixed) can be
 * reconstructed bit-for-bit identically.
 *
 * Zero heap allocations, zero mutexes, -fno-exceptions/-fno-rtti compatible.
 */
class ReedSolomonCodec {
public:
    static constexpr size_t kMaxDataShards = 64u;
    static constexpr size_t kMaxParityShards = 32u;
    static constexpr size_t kMaxTotalShards = kMaxDataShards + kMaxParityShards;

    ReedSolomonCodec() noexcept = default;

    ErrorCode init(size_t data_shards, size_t parity_shards) noexcept;

    [[nodiscard]] bool is_initialized() const noexcept { return initialized_; }
    [[nodiscard]] size_t data_shards() const noexcept { return k_; }
    [[nodiscard]] size_t parity_shards() const noexcept { return m_; }
    [[nodiscard]] size_t total_shards() const noexcept { return k_ + m_; }

    /* Compute `m_` parity shards from `k_` equal-length data shards. */
    ErrorCode encode(const uint8_t* const* data_ptrs,
                     uint8_t* const* parity_ptrs,
                     size_t shard_len) const noexcept;

    /* Reconstruct missing data shards in-place using any `k_` present shards.
     * `shards[i]` holds shard `i` (length `shard_len`) when `present[i]` is true;
     * missing data shards (i < k_ && !present[i]) must point to writable buffers
     * of size `shard_len` that will be overwritten with reconstructed bytes. */
    ErrorCode decode(uint8_t* const* shards,
                     const bool* present,
                     size_t shard_len) const noexcept;

private:
    size_t k_ = 0;
    size_t m_ = 0;
    uint8_t encode_matrix_[kMaxTotalShards * kMaxDataShards]{};
    bool initialized_ = false;
};

/* Compact multicast FEC packet header (44 bytes + shard + 4-byte CRC-32C). */
inline constexpr uint32_t kFecMagic = 0x53434631u; // "SCF1"
inline constexpr size_t kFecHeaderBytes = 44u;
inline constexpr size_t kFecTrailerBytes = 4u;
inline constexpr size_t kFecOverheadBytes = kFecHeaderBytes + kFecTrailerBytes;

struct FecPacketHeader {
    uint32_t group_id = 0;
    uint64_t gop_id = 0;
    uint64_t chunk_index = 0;
    int64_t pts_us = 0;
    uint8_t data_shards_k = 0;
    uint8_t parity_shards_m = 0;
    uint8_t shard_index = 0;
    uint8_t track_mask = 0;
    uint16_t flags = 0;
    uint16_t shard_len = 0;
    uint32_t original_len = 0;
};

ErrorCode fec_encode_packet(const FecPacketHeader& hdr,
                            const uint8_t* shard_data,
                            uint8_t* out_buf,
                            size_t out_cap,
                            size_t* out_written) noexcept;

ErrorCode fec_decode_packet(const uint8_t* buf,
                            size_t buf_len,
                            FecPacketHeader* out_hdr,
                            const uint8_t** out_shard_data) noexcept;

/**
 * High-level chunk-to-multicast-FEC packetizer (no heap allocs after init).
 */
class MulticastFecGroup {
public:
    static constexpr uint32_t kReorderWindowGroups = 64u;
    static constexpr size_t kMaxShardBytes = 1200u; // Safe beneath Ethernet/Wi-Fi 1500B MTU

    ErrorCode packetize_chunk(const ReedSolomonCodec& rs,
                              uint32_t group_id,
                              uint64_t gop_id,
                              uint64_t chunk_index,
                              int64_t pts_us,
                              uint8_t track_mask,
                              uint16_t flags,
                              const uint8_t* chunk_data,
                              size_t chunk_len,
                              uint8_t* out_packets,
                              size_t packet_stride,
                              size_t max_packets,
                              size_t* out_packet_count,
                              size_t* out_packet_len) noexcept;

    ErrorCode reset_receive(const FecPacketHeader& first_hdr) noexcept;

    /* Returns Ok with `out_complete = true` when original chunk is reconstructed. */
    ErrorCode ingest_packet(const uint8_t* packet,
                            size_t packet_len,
                            uint8_t* out_chunk,
                            size_t out_cap,
                            size_t* out_chunk_len,
                            bool* out_complete) noexcept;

    [[nodiscard]] bool active() const noexcept { return active_; }
    [[nodiscard]] uint32_t group_id() const noexcept { return active_hdr_.group_id; }

private:
    FecPacketHeader active_hdr_{};
    uint8_t shard_buf_[ReedSolomonCodec::kMaxTotalShards * kMaxShardBytes]{};
    bool present_[ReedSolomonCodec::kMaxTotalShards]{};
    size_t received_count_ = 0;
    bool active_ = false;
    bool completed_ = false;
};

} // namespace streamcore::transport

#endif // STREAMCORE_TRANSPORT_MULTICAST_RS_FEC_HPP
