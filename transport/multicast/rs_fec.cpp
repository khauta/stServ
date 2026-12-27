#include "transport/multicast/rs_fec.hpp"
#include "transport/moq/moq_frame.hpp"

#include <cstring>

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#  include <tmmintrin.h>
#  define SC_GF_SSSE3 1
#endif

namespace streamcore::transport {

namespace {

struct GfTables {
    uint8_t exp[512];
    uint8_t log[256];

    constexpr GfTables() noexcept : exp{}, log{} {
        uint16_t x = 1u;
        for (size_t i = 0; i < 255u; ++i) {
            exp[i] = static_cast<uint8_t>(x);
            log[x] = static_cast<uint8_t>(i);
            x = static_cast<uint16_t>(x << 1u);
            if ((x & 0x100u) != 0u) {
                x ^= 0x11Du;
            }
        }
        for (size_t i = 255u; i < 512u; ++i) {
            exp[i] = exp[i - 255u];
        }
        log[0] = 0u;
    }
};

constexpr GfTables kGf{};

[[nodiscard]] inline uint8_t gf_mul(uint8_t a, uint8_t b) noexcept {
    if (a == 0u || b == 0u) {
        return 0u;
    }
    return kGf.exp[static_cast<size_t>(kGf.log[a]) + static_cast<size_t>(kGf.log[b])];
}

[[nodiscard]] inline uint8_t gf_inv(uint8_t a) noexcept {
    return kGf.exp[255u - static_cast<size_t>(kGf.log[a])];
}

[[nodiscard]] inline uint8_t gf_pow(uint8_t base, size_t exp) noexcept {
    if (exp == 0u) {
        return 1u;
    }
    if (base == 0u) {
        return 0u;
    }
    const size_t idx = (static_cast<size_t>(kGf.log[base]) * exp) % 255u;
    return kGf.exp[idx];
}

#if defined(SC_GF_SSSE3)
/* 16 products per step: PSHUFB performs the two nibble lookups. Returns bytes done. */
__attribute__((target("ssse3"))) size_t gf_mul_add_ssse3(uint8_t* dst,
                                                          const uint8_t* src,
                                                          const uint8_t* lo,
                                                          const uint8_t* hi,
                                                          size_t len) noexcept {
    const __m128i tlo = _mm_loadu_si128(reinterpret_cast<const __m128i*>(lo));
    const __m128i thi = _mm_loadu_si128(reinterpret_cast<const __m128i*>(hi));
    const __m128i mask = _mm_set1_epi8(0x0F);
    size_t b = 0;
    for (; b + 16u <= len; b += 16u) {
        const __m128i s = _mm_loadu_si128(reinterpret_cast<const __m128i*>(src + b));
        const __m128i d = _mm_loadu_si128(reinterpret_cast<const __m128i*>(dst + b));
        const __m128i l = _mm_shuffle_epi8(tlo, _mm_and_si128(s, mask));
        const __m128i h = _mm_shuffle_epi8(thi, _mm_and_si128(_mm_srli_epi64(s, 4), mask));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(dst + b), _mm_xor_si128(d, _mm_xor_si128(l, h)));
    }
    return b;
}
#endif

/* dst ^= coeff * src. Multiplication distributes over XOR, so two 16-entry nibble
 * tables replace the branchy log/exp lookup per byte. */
void gf_mul_add(uint8_t* dst, const uint8_t* src, uint8_t coeff, size_t len) noexcept {
    uint8_t lo[16];
    uint8_t hi[16];
    for (size_t i = 0; i < 16u; ++i) {
        lo[i] = gf_mul(coeff, static_cast<uint8_t>(i));
        hi[i] = gf_mul(coeff, static_cast<uint8_t>(i << 4));
    }
    size_t b = 0;
#if defined(SC_GF_SSSE3)
    static const bool has_ssse3 = __builtin_cpu_supports("ssse3") != 0;
    if (has_ssse3) {
        b = gf_mul_add_ssse3(dst, src, lo, hi, len);
    }
#endif
    for (; b < len; ++b) {
        dst[b] = static_cast<uint8_t>(dst[b] ^ lo[src[b] & 0x0Fu] ^ hi[src[b] >> 4]);
    }
}

/* Invert square n×n matrix over GF(2^8) using Gauss-Jordan elimination. */
bool gf_invert_matrix(uint8_t* mat, uint8_t* out_inv, size_t n) noexcept {
    for (size_t r = 0; r < n; ++r) {
        for (size_t c = 0; c < n; ++c) {
            out_inv[r * n + c] = (r == c) ? 1u : 0u;
        }
    }

    for (size_t col = 0; col < n; ++col) {
        size_t pivot = col;
        while (pivot < n && mat[pivot * n + col] == 0u) {
            ++pivot;
        }
        if (pivot == n) {
            return false; // Singular
        }
        if (pivot != col) {
            for (size_t c = 0; c < n; ++c) {
                uint8_t tmp = mat[col * n + c];
                mat[col * n + c] = mat[pivot * n + c];
                mat[pivot * n + c] = tmp;

                tmp = out_inv[col * n + c];
                out_inv[col * n + c] = out_inv[pivot * n + c];
                out_inv[pivot * n + c] = tmp;
            }
        }
        const uint8_t inv_diag = gf_inv(mat[col * n + col]);
        for (size_t c = 0; c < n; ++c) {
            mat[col * n + c] = gf_mul(mat[col * n + c], inv_diag);
            out_inv[col * n + c] = gf_mul(out_inv[col * n + c], inv_diag);
        }
        for (size_t r = 0; r < n; ++r) {
            if (r == col) {
                continue;
            }
            const uint8_t factor = mat[r * n + col];
            if (factor == 0u) {
                continue;
            }
            for (size_t c = 0; c < n; ++c) {
                mat[r * n + c] ^= gf_mul(factor, mat[col * n + c]);
                out_inv[r * n + c] ^= gf_mul(factor, out_inv[col * n + c]);
            }
        }
    }
    return true;
}

inline void write_be16(uint8_t* p, uint16_t v) noexcept {
    p[0] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    p[1] = static_cast<uint8_t>(v & 0xFFu);
}

inline void write_be32(uint8_t* p, uint32_t v) noexcept {
    p[0] = static_cast<uint8_t>((v >> 24) & 0xFFu);
    p[1] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    p[2] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    p[3] = static_cast<uint8_t>(v & 0xFFu);
}

inline void write_be64(uint8_t* p, uint64_t v) noexcept {
    write_be32(p, static_cast<uint32_t>((v >> 32) & 0xFFFFFFFFu));
    write_be32(p + 4, static_cast<uint32_t>(v & 0xFFFFFFFFu));
}

inline uint16_t read_be16(const uint8_t* p) noexcept {
    return static_cast<uint16_t>((static_cast<uint16_t>(p[0]) << 8) | static_cast<uint16_t>(p[1]));
}

inline uint32_t read_be32(const uint8_t* p) noexcept {
    return (static_cast<uint32_t>(p[0]) << 24) |
           (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) |
           static_cast<uint32_t>(p[3]);
}

inline uint64_t read_be64(const uint8_t* p) noexcept {
    return (static_cast<uint64_t>(read_be32(p)) << 32) |
           static_cast<uint64_t>(read_be32(p + 4));
}

} // namespace

// -----------------------------------------------------------------------------
// ReedSolomonCodec
// -----------------------------------------------------------------------------
ErrorCode ReedSolomonCodec::init(size_t data_shards, size_t parity_shards) noexcept {
    if (data_shards == 0u || parity_shards == 0u ||
        data_shards > kMaxDataShards || parity_shards > kMaxParityShards ||
        (data_shards + parity_shards) > kMaxTotalShards) {
        return ErrorCode::InvalidArg;
    }

    const size_t n = data_shards + parity_shards;
    uint8_t vandermonde[kMaxTotalShards * kMaxDataShards]{};
    uint8_t top[kMaxDataShards * kMaxDataShards]{};
    uint8_t top_inv[kMaxDataShards * kMaxDataShards]{};

    for (size_t r = 0; r < n; ++r) {
        for (size_t c = 0; c < data_shards; ++c) {
            vandermonde[r * data_shards + c] = gf_pow(static_cast<uint8_t>(r), c);
        }
    }
    for (size_t r = 0; r < data_shards; ++r) {
        for (size_t c = 0; c < data_shards; ++c) {
            top[r * data_shards + c] = vandermonde[r * data_shards + c];
        }
    }
    if (!gf_invert_matrix(top, top_inv, data_shards)) {
        return ErrorCode::InternalError;
    }

    // Systematic matrix E = V * V_top^{-1}: top k rows form identity I_k.
    for (size_t r = 0; r < n; ++r) {
        for (size_t c = 0; c < data_shards; ++c) {
            uint8_t acc = 0u;
            for (size_t t = 0; t < data_shards; ++t) {
                acc ^= gf_mul(vandermonde[r * data_shards + t], top_inv[t * data_shards + c]);
            }
            encode_matrix_[r * data_shards + c] = acc;
        }
    }

    k_ = data_shards;
    m_ = parity_shards;
    initialized_ = true;
    return ErrorCode::Ok;
}

ErrorCode ReedSolomonCodec::encode(const uint8_t* const* data_ptrs,
                                   uint8_t* const* parity_ptrs,
                                   size_t shard_len) const noexcept {
    if (!initialized_ || data_ptrs == nullptr || parity_ptrs == nullptr) {
        return ErrorCode::InvalidArg;
    }
    for (size_t d = 0; d < k_; ++d) {
        if (data_ptrs[d] == nullptr) {
            return ErrorCode::InvalidArg;
        }
    }
    for (size_t p = 0; p < m_; ++p) {
        if (parity_ptrs[p] == nullptr) {
            return ErrorCode::InvalidArg;
        }
    }

    for (size_t p = 0; p < m_; ++p) {
        uint8_t* dst = parity_ptrs[p];
        std::memset(dst, 0, shard_len);
        const uint8_t* row = &encode_matrix_[(k_ + p) * k_];
        for (size_t d = 0; d < k_; ++d) {
            const uint8_t coeff = row[d];
            if (coeff == 0u) {
                continue;
            }
            gf_mul_add(dst, data_ptrs[d], coeff, shard_len);
        }
    }
    return ErrorCode::Ok;
}

ErrorCode ReedSolomonCodec::decode(uint8_t* const* shards,
                                   const bool* present,
                                   size_t shard_len) const noexcept {
    if (!initialized_ || shards == nullptr || present == nullptr) {
        return ErrorCode::InvalidArg;
    }

    const size_t n = k_ + m_;
    bool all_data_present = true;
    for (size_t d = 0; d < k_; ++d) {
        if (!present[d]) {
            all_data_present = false;
            break;
        }
    }
    if (all_data_present) {
        return ErrorCode::Ok;
    }

    size_t chosen_idx[kMaxDataShards]{};
    const uint8_t* chosen_ptrs[kMaxDataShards]{};
    size_t found = 0u;
    for (size_t i = 0; i < n && found < k_; ++i) {
        if (present[i]) {
            if (shards[i] == nullptr) {
                return ErrorCode::InvalidArg;
            }
            chosen_idx[found] = i;
            chosen_ptrs[found] = shards[i];
            ++found;
        }
    }
    if (found < k_) {
        return ErrorCode::WouldBlock; // Insufficient shards (< k)
    }

    uint8_t sub_mat[kMaxDataShards * kMaxDataShards]{};
    uint8_t sub_inv[kMaxDataShards * kMaxDataShards]{};
    for (size_t r = 0; r < k_; ++r) {
        const uint8_t* src_row = &encode_matrix_[chosen_idx[r] * k_];
        std::memcpy(&sub_mat[r * k_], src_row, k_);
    }
    if (!gf_invert_matrix(sub_mat, sub_inv, k_)) {
        return ErrorCode::InternalError;
    }

    for (size_t d = 0; d < k_; ++d) {
        if (present[d]) {
            continue;
        }
        if (shards[d] == nullptr) {
            return ErrorCode::InvalidArg;
        }
        uint8_t* dst = shards[d];
        std::memset(dst, 0, shard_len);
        const uint8_t* inv_row = &sub_inv[d * k_];
        for (size_t c = 0; c < k_; ++c) {
            const uint8_t coeff = inv_row[c];
            if (coeff == 0u) {
                continue;
            }
            gf_mul_add(dst, chosen_ptrs[c], coeff, shard_len);
        }
    }
    return ErrorCode::Ok;
}

// -----------------------------------------------------------------------------
// Multicast FEC Packet Framing (36B header + shard + 4B CRC-32C)
// -----------------------------------------------------------------------------
ErrorCode fec_encode_packet(const FecPacketHeader& hdr,
                            const uint8_t* shard_data,
                            uint8_t* out_buf,
                            size_t out_cap,
                            size_t* out_written) noexcept {
    if (shard_data == nullptr || out_buf == nullptr || out_written == nullptr || hdr.shard_len == 0u) {
        return ErrorCode::InvalidArg;
    }
    *out_written = 0;
    const size_t total_len = kFecOverheadBytes + static_cast<size_t>(hdr.shard_len);
    if (out_cap < total_len) {
        return ErrorCode::NoMemory;
    }

    write_be32(out_buf + 0, kFecMagic);
    write_be32(out_buf + 4, hdr.group_id);
    write_be64(out_buf + 8, hdr.gop_id);
    write_be64(out_buf + 16, hdr.chunk_index);
    write_be64(out_buf + 24, static_cast<uint64_t>(hdr.pts_us));
    write_be32(out_buf + 32, hdr.original_len);
    out_buf[36] = hdr.data_shards_k;
    out_buf[37] = hdr.parity_shards_m;
    out_buf[38] = hdr.shard_index;
    out_buf[39] = hdr.track_mask;
    write_be16(out_buf + 40, hdr.flags);
    write_be16(out_buf + 42, hdr.shard_len);

    std::memcpy(out_buf + kFecHeaderBytes, shard_data, hdr.shard_len);
    const size_t crc_span = kFecHeaderBytes + static_cast<size_t>(hdr.shard_len);
    write_be32(out_buf + crc_span, crc32c(out_buf, crc_span));
    *out_written = total_len;
    return ErrorCode::Ok;
}

ErrorCode fec_decode_packet(const uint8_t* buf,
                            size_t buf_len,
                            FecPacketHeader* out_hdr,
                            const uint8_t** out_shard_data) noexcept {
    if (buf == nullptr || out_hdr == nullptr || out_shard_data == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_shard_data = nullptr;
    if (buf_len < kFecOverheadBytes) {
        return ErrorCode::WouldBlock;
    }
    if (read_be32(buf + 0) != kFecMagic) {
        return ErrorCode::InvalidArg;
    }
    const uint16_t shard_len = read_be16(buf + 42);
    if (shard_len == 0u || static_cast<size_t>(shard_len) > MulticastFecGroup::kMaxShardBytes) {
        return ErrorCode::InvalidArg;
    }
    const size_t total_len = kFecOverheadBytes + static_cast<size_t>(shard_len);
    if (buf_len != total_len) {
        return ErrorCode::InvalidArg;
    }
    const size_t crc_span = kFecHeaderBytes + static_cast<size_t>(shard_len);
    if (crc32c(buf, crc_span) != read_be32(buf + crc_span)) {
        return ErrorCode::IoError;
    }

    FecPacketHeader hdr;
    hdr.group_id = read_be32(buf + 4);
    hdr.gop_id = read_be64(buf + 8);
    hdr.chunk_index = read_be64(buf + 16);
    hdr.pts_us = static_cast<int64_t>(read_be64(buf + 24));
    hdr.original_len = read_be32(buf + 32);
    hdr.data_shards_k = buf[36];
    hdr.parity_shards_m = buf[37];
    hdr.shard_index = buf[38];
    hdr.track_mask = buf[39];
    hdr.flags = read_be16(buf + 40);
    hdr.shard_len = shard_len;
    if (hdr.data_shards_k == 0u || hdr.parity_shards_m == 0u ||
        hdr.data_shards_k > ReedSolomonCodec::kMaxDataShards ||
        hdr.parity_shards_m > ReedSolomonCodec::kMaxParityShards ||
        hdr.shard_index >= (hdr.data_shards_k + hdr.parity_shards_m)) {
        return ErrorCode::InvalidArg;
    }
    const size_t max_original = static_cast<size_t>(hdr.data_shards_k) * static_cast<size_t>(hdr.shard_len);
    if (hdr.original_len == 0u || static_cast<size_t>(hdr.original_len) > max_original) {
        return ErrorCode::InvalidArg;
    }

    *out_hdr = hdr;
    *out_shard_data = buf + kFecHeaderBytes;
    return ErrorCode::Ok;
}

ErrorCode MulticastFecGroup::packetize_chunk(const ReedSolomonCodec& rs,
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
                                             size_t* out_packet_len) noexcept {
    if (!rs.is_initialized() || chunk_data == nullptr || chunk_len == 0u ||
        out_packets == nullptr || out_packet_count == nullptr || out_packet_len == nullptr) {
        return ErrorCode::InvalidArg;
    }

    const size_t k = rs.data_shards();
    const size_t m = rs.parity_shards();
    const size_t n = k + m;
    const size_t shard_len = (chunk_len + k - 1u) / k;
    if (shard_len > kMaxShardBytes || n > max_packets ||
        packet_stride < (kFecOverheadBytes + shard_len)) {
        return ErrorCode::NoMemory;
    }

    // Pad last data shard with zeros cleanly inside shard_buf_.
    uint8_t* data_ptrs[ReedSolomonCodec::kMaxDataShards]{};
    uint8_t* parity_ptrs[ReedSolomonCodec::kMaxParityShards]{};
    for (size_t d = 0; d < k; ++d) {
        data_ptrs[d] = &shard_buf_[d * shard_len];
        const size_t src_off = d * shard_len;
        if (src_off < chunk_len) {
            const size_t copy_n = (chunk_len - src_off) < shard_len ? (chunk_len - src_off) : shard_len;
            std::memcpy(data_ptrs[d], chunk_data + src_off, copy_n);
            if (copy_n < shard_len) {
                std::memset(data_ptrs[d] + copy_n, 0, shard_len - copy_n);
            }
        } else {
            std::memset(data_ptrs[d], 0, shard_len);
        }
    }
    for (size_t p = 0; p < m; ++p) {
        parity_ptrs[p] = &shard_buf_[(k + p) * shard_len];
    }

    ErrorCode rc = rs.encode(data_ptrs, parity_ptrs, shard_len);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    FecPacketHeader hdr;
    hdr.group_id = group_id;
    hdr.gop_id = gop_id;
    hdr.chunk_index = chunk_index;
    hdr.pts_us = pts_us;
    hdr.data_shards_k = static_cast<uint8_t>(k);
    hdr.parity_shards_m = static_cast<uint8_t>(m);
    hdr.track_mask = track_mask;
    hdr.flags = flags;
    hdr.shard_len = static_cast<uint16_t>(shard_len);
    hdr.original_len = static_cast<uint32_t>(chunk_len);

    size_t written = 0;
    for (size_t i = 0; i < n; ++i) {
        hdr.shard_index = static_cast<uint8_t>(i);
        rc = fec_encode_packet(hdr,
                               &shard_buf_[i * shard_len],
                               out_packets + i * packet_stride,
                               packet_stride,
                               &written);
        if (rc != ErrorCode::Ok) {
            return rc;
        }
    }

    *out_packet_count = n;
    *out_packet_len = written;
    return ErrorCode::Ok;
}

ErrorCode MulticastFecGroup::reset_receive(const FecPacketHeader& first_hdr) noexcept {
    active_hdr_ = first_hdr;
    std::memset(present_, 0, sizeof(present_));
    received_count_ = 0;
    active_ = true;
    completed_ = false;
    return ErrorCode::Ok;
}

ErrorCode MulticastFecGroup::ingest_packet(const uint8_t* packet,
                                           size_t packet_len,
                                           uint8_t* out_chunk,
                                           size_t out_cap,
                                           size_t* out_chunk_len,
                                           bool* out_complete) noexcept {
    if (out_chunk == nullptr || out_chunk_len == nullptr || out_complete == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_complete = false;
    *out_chunk_len = 0;

    FecPacketHeader hdr;
    const uint8_t* shard_data = nullptr;
    ErrorCode rc = fec_decode_packet(packet, packet_len, &hdr, &shard_data);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    if (active_ && hdr.group_id != active_hdr_.group_id) {
        // Networks reorder packets: a straggler from a recent group must not wipe the
        // shards already collected for the current one. A larger step back means the
        // sender restarted its numbering.
        const uint32_t behind = active_hdr_.group_id - hdr.group_id;
        if (behind <= kReorderWindowGroups) {
            return ErrorCode::Ok;
        }
    }
    if (!active_ || hdr.group_id != active_hdr_.group_id) {
        reset_receive(hdr);
    }
    if (completed_) {
        return ErrorCode::Ok; // Duplicate packet after group already reconstructed
    }
    if (hdr.data_shards_k != active_hdr_.data_shards_k ||
        hdr.parity_shards_m != active_hdr_.parity_shards_m ||
        hdr.shard_len != active_hdr_.shard_len ||
        hdr.original_len != active_hdr_.original_len) {
        return ErrorCode::InvalidArg;
    }
    if (present_[hdr.shard_index]) {
        return ErrorCode::Ok; // Duplicate shard
    }

    std::memcpy(&shard_buf_[static_cast<size_t>(hdr.shard_index) * hdr.shard_len],
                shard_data,
                hdr.shard_len);
    present_[hdr.shard_index] = true;
    ++received_count_;

    if (received_count_ < hdr.data_shards_k) {
        return ErrorCode::Ok;
    }

    ReedSolomonCodec rs;
    rc = rs.init(hdr.data_shards_k, hdr.parity_shards_m);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    const size_t n = static_cast<size_t>(hdr.data_shards_k) + static_cast<size_t>(hdr.parity_shards_m);
    uint8_t* ptrs[ReedSolomonCodec::kMaxTotalShards]{};
    for (size_t i = 0; i < n; ++i) {
        ptrs[i] = &shard_buf_[i * hdr.shard_len];
    }

    rc = rs.decode(ptrs, present_, hdr.shard_len);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    const size_t exact_len = static_cast<size_t>(hdr.original_len);
    if (out_cap < exact_len) {
        return ErrorCode::NoMemory;
    }
    size_t remaining = exact_len;
    size_t out_off = 0;
    for (size_t d = 0; d < hdr.data_shards_k && remaining > 0u; ++d) {
        const size_t copy_n = remaining < hdr.shard_len ? remaining : hdr.shard_len;
        std::memcpy(out_chunk + out_off, ptrs[d], copy_n);
        out_off += copy_n;
        remaining -= copy_n;
    }
    *out_chunk_len = exact_len;
    *out_complete = true;
    completed_ = true;
    return ErrorCode::Ok;
}

} // namespace streamcore::transport
