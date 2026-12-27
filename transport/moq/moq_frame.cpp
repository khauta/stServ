#include "transport/moq/moq_frame.hpp"

#include <cstring>

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#  include <nmmintrin.h>
#  define SC_CRC32C_SSE42 1
#endif

namespace streamcore::transport {

namespace {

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

inline bool is_valid_msg_type(uint8_t t) noexcept {
    return t >= static_cast<uint8_t>(MoqMsgType::Object) &&
           t <= static_cast<uint8_t>(MoqMsgType::Telemetry);
}

/* Slicing-by-8 tables: t[k][b] advances byte b through k further zero bytes. */
struct Crc32cTables {
    uint32_t t[8][256];

    constexpr Crc32cTables() noexcept : t{} {
        for (uint32_t i = 0; i < 256u; ++i) {
            uint32_t c = i;
            for (int b = 0; b < 8; ++b) {
                c = (c >> 1) ^ ((c & 1u) != 0u ? 0x82F63B78u : 0u);
            }
            t[0][i] = c;
        }
        for (size_t k = 1; k < 8u; ++k) {
            for (size_t i = 0; i < 256u; ++i) {
                t[k][i] = (t[k - 1u][i] >> 8) ^ t[0][t[k - 1u][i] & 0xFFu];
            }
        }
    }
};

constexpr Crc32cTables kCrc{};

inline uint32_t read_le32(const uint8_t* p) noexcept {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
}

uint32_t crc32c_table(uint32_t crc, const uint8_t* data, size_t len) noexcept {
    for (; len >= 8u; data += 8, len -= 8u) {
        const uint32_t lo = crc ^ read_le32(data);
        const uint32_t hi = read_le32(data + 4);
        crc = kCrc.t[7][lo & 0xFFu] ^ kCrc.t[6][(lo >> 8) & 0xFFu] ^
              kCrc.t[5][(lo >> 16) & 0xFFu] ^ kCrc.t[4][lo >> 24] ^
              kCrc.t[3][hi & 0xFFu] ^ kCrc.t[2][(hi >> 8) & 0xFFu] ^
              kCrc.t[1][(hi >> 16) & 0xFFu] ^ kCrc.t[0][hi >> 24];
    }
    for (; len > 0u; ++data, --len) {
        crc = (crc >> 8) ^ kCrc.t[0][(crc ^ *data) & 0xFFu];
    }
    return crc;
}

#if defined(SC_CRC32C_SSE42)
__attribute__((target("sse4.2"))) uint32_t crc32c_sse42(uint32_t crc,
                                                         const uint8_t* data,
                                                         size_t len) noexcept {
    uint64_t c = crc;
    for (; len >= 8u; data += 8, len -= 8u) {
        uint64_t word = 0;
        std::memcpy(&word, data, sizeof(word));
        c = _mm_crc32_u64(c, word);
    }
    crc = static_cast<uint32_t>(c);
    for (; len > 0u; ++data, --len) {
        crc = _mm_crc32_u8(crc, *data);
    }
    return crc;
}
#endif

constexpr size_t kClientHelloPayloadBytes = 16u;
constexpr size_t kControlRatePayloadBytes = 4u;
constexpr size_t kControlSeekPayloadBytes = 8u;
constexpr size_t kTelemetryPayloadBytes = 44u;

} // namespace

uint32_t crc32c_update(uint32_t crc, const uint8_t* data, size_t len) noexcept {
    if (data == nullptr || len == 0) {
        return crc;
    }
#if defined(SC_CRC32C_SSE42)
    static const bool has_sse42 = __builtin_cpu_supports("sse4.2") != 0;
    if (has_sse42) {
        return crc32c_sse42(crc, data, len);
    }
#endif
    return crc32c_table(crc, data, len);
}

uint32_t crc32c_update_portable(uint32_t crc, const uint8_t* data, size_t len) noexcept {
    return (data == nullptr || len == 0) ? crc : crc32c_table(crc, data, len);
}

uint32_t crc32c(const uint8_t* data, size_t len) noexcept {
    return ~crc32c_update(0xFFFFFFFFu, data, len);
}

ErrorCode moq_encode_frame(const MoqObjectHeader& hdr,
                           const uint8_t* payload,
                           size_t payload_len,
                           uint8_t* out_buf,
                           size_t out_cap,
                           size_t* out_written) noexcept {
    if (out_buf == nullptr || out_written == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_written = 0;
    if (!is_valid_msg_type(hdr.msg_type)) {
        return ErrorCode::InvalidArg;
    }
    if (payload_len > kMoqMaxPayloadBytes || payload_len > UINT32_MAX) {
        return ErrorCode::InvalidArg;
    }
    if (payload_len > 0 && payload == nullptr) {
        return ErrorCode::InvalidArg;
    }
    if (out_cap < kMoqOverheadBytes || (out_cap - kMoqOverheadBytes) < payload_len) {
        return ErrorCode::NoMemory;
    }

    write_be32(out_buf + 0, kMoqMagic);
    out_buf[4] = kMoqVersion;
    out_buf[5] = hdr.msg_type;
    out_buf[6] = hdr.track_mask;
    out_buf[7] = hdr.frame_type;
    write_be32(out_buf + 8, hdr.flags);
    write_be64(out_buf + 12, hdr.gop_id);
    write_be64(out_buf + 20, hdr.chunk_index);
    write_be64(out_buf + 28, static_cast<uint64_t>(hdr.pts_us));
    write_be32(out_buf + 36, hdr.duration_us);
    write_be32(out_buf + 40, static_cast<uint32_t>(payload_len));

    if (payload_len > 0) {
        std::memcpy(out_buf + kMoqHeaderBytes, payload, payload_len);
    }

    const size_t crc_span = kMoqHeaderBytes + payload_len;
    const uint32_t checksum = crc32c(out_buf, crc_span);
    write_be32(out_buf + crc_span, checksum);

    *out_written = crc_span + kMoqTrailerBytes;
    return ErrorCode::Ok;
}

ErrorCode moq_decode_frame(const uint8_t* buf,
                           size_t buf_len,
                           MoqObjectHeader* out_hdr,
                           const uint8_t** out_payload,
                           size_t* out_consumed) noexcept {
    if (buf == nullptr || out_hdr == nullptr || out_payload == nullptr || out_consumed == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_payload = nullptr;
    *out_consumed = 0;

    if (buf_len < kMoqOverheadBytes) {
        return ErrorCode::WouldBlock; // Truncated header/trailer
    }
    if (read_be32(buf + 0) != kMoqMagic) {
        return ErrorCode::InvalidArg;
    }
    if (buf[4] != kMoqVersion) {
        return ErrorCode::InvalidArg;
    }
    const uint8_t msg_type = buf[5];
    if (!is_valid_msg_type(msg_type)) {
        return ErrorCode::InvalidArg;
    }

    const uint32_t payload_len = read_be32(buf + 40);
    if (static_cast<size_t>(payload_len) > kMoqMaxPayloadBytes) {
        return ErrorCode::InvalidArg;
    }
    if ((buf_len - kMoqOverheadBytes) < static_cast<size_t>(payload_len)) {
        return ErrorCode::WouldBlock; // Incomplete payload
    }

    const size_t crc_span = kMoqHeaderBytes + static_cast<size_t>(payload_len);
    const uint32_t expected_crc = read_be32(buf + crc_span);
    const uint32_t actual_crc = crc32c(buf, crc_span);
    if (actual_crc != expected_crc) {
        return ErrorCode::IoError; // CRC-32C mismatch
    }

    MoqObjectHeader hdr;
    hdr.msg_type = msg_type;
    hdr.track_mask = buf[6];
    hdr.frame_type = buf[7];
    hdr.flags = read_be32(buf + 8);
    hdr.gop_id = read_be64(buf + 12);
    hdr.chunk_index = read_be64(buf + 20);
    hdr.pts_us = static_cast<int64_t>(read_be64(buf + 28));
    hdr.duration_us = read_be32(buf + 36);
    hdr.payload_len = payload_len;

    *out_hdr = hdr;
    *out_payload = (payload_len > 0) ? (buf + kMoqHeaderBytes) : nullptr;
    *out_consumed = crc_span + kMoqTrailerBytes;
    return ErrorCode::Ok;
}

ErrorCode moq_encode_client_hello(const MoqClientHello& hello,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept {
    uint8_t payload[kClientHelloPayloadBytes];
    write_be32(payload + 0, hello.client_id);
    write_be32(payload + 4, hello.track_mask);
    write_be64(payload + 8, static_cast<uint64_t>(hello.start_offset_us));

    MoqObjectHeader hdr;
    hdr.msg_type = static_cast<uint8_t>(MoqMsgType::ClientHello);
    hdr.track_mask = static_cast<uint8_t>(hello.track_mask & 0xFFu);
    return moq_encode_frame(hdr, payload, sizeof(payload), out_buf, out_cap, out_written);
}

ErrorCode moq_decode_client_hello(const uint8_t* payload,
                                  size_t len,
                                  MoqClientHello* out_hello) noexcept {
    if (payload == nullptr || out_hello == nullptr || len != kClientHelloPayloadBytes) {
        return ErrorCode::InvalidArg;
    }
    MoqClientHello h;
    h.client_id = read_be32(payload + 0);
    h.track_mask = read_be32(payload + 4);
    h.start_offset_us = static_cast<int64_t>(read_be64(payload + 8));
    *out_hello = h;
    return ErrorCode::Ok;
}

ErrorCode moq_encode_control_rate(float rate,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept {
    uint32_t bits = 0;
    std::memcpy(&bits, &rate, sizeof(bits));
    uint8_t payload[kControlRatePayloadBytes];
    write_be32(payload, bits);

    MoqObjectHeader hdr;
    hdr.msg_type = static_cast<uint8_t>(MoqMsgType::ControlRate);
    return moq_encode_frame(hdr, payload, sizeof(payload), out_buf, out_cap, out_written);
}

ErrorCode moq_decode_control_rate(const uint8_t* payload,
                                  size_t len,
                                  float* out_rate) noexcept {
    if (payload == nullptr || out_rate == nullptr || len != kControlRatePayloadBytes) {
        return ErrorCode::InvalidArg;
    }
    const uint32_t bits = read_be32(payload);
    float rate = 0.0f;
    std::memcpy(&rate, &bits, sizeof(rate));
    *out_rate = rate;
    return ErrorCode::Ok;
}

ErrorCode moq_encode_control_seek(int64_t target_pts_us,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept {
    uint8_t payload[kControlSeekPayloadBytes];
    write_be64(payload, static_cast<uint64_t>(target_pts_us));

    MoqObjectHeader hdr;
    hdr.msg_type = static_cast<uint8_t>(MoqMsgType::ControlSeek);
    hdr.pts_us = target_pts_us;
    return moq_encode_frame(hdr, payload, sizeof(payload), out_buf, out_cap, out_written);
}

ErrorCode moq_decode_control_seek(const uint8_t* payload,
                                  size_t len,
                                  int64_t* out_target_pts_us) noexcept {
    if (payload == nullptr || out_target_pts_us == nullptr || len != kControlSeekPayloadBytes) {
        return ErrorCode::InvalidArg;
    }
    *out_target_pts_us = static_cast<int64_t>(read_be64(payload));
    return ErrorCode::Ok;
}

ErrorCode moq_encode_telemetry(const MoqTelemetry& tel,
                               uint8_t* out_buf,
                               size_t out_cap,
                               size_t* out_written) noexcept {
    uint8_t payload[kTelemetryPayloadBytes];
    std::memset(payload, 0, sizeof(payload));
    payload[0] = tel.fsm_state;
    write_be32(payload + 4, tel.live_gops);
    write_be64(payload + 8, tel.dropped_b_frames);
    write_be64(payload + 16, tel.dropped_p_frames);
    write_be64(payload + 24, tel.dropped_audio_frames);
    write_be32(payload + 32, tel.client_rtt_us);
    write_be64(payload + 36, static_cast<uint64_t>(tel.audio_out_latency_us));

    MoqObjectHeader hdr;
    hdr.msg_type = static_cast<uint8_t>(MoqMsgType::Telemetry);
    return moq_encode_frame(hdr, payload, sizeof(payload), out_buf, out_cap, out_written);
}

ErrorCode moq_decode_telemetry(const uint8_t* payload,
                               size_t len,
                               MoqTelemetry* out_tel) noexcept {
    if (payload == nullptr || out_tel == nullptr || len != kTelemetryPayloadBytes) {
        return ErrorCode::InvalidArg;
    }
    MoqTelemetry t;
    t.fsm_state = payload[0];
    t.live_gops = read_be32(payload + 4);
    t.dropped_b_frames = read_be64(payload + 8);
    t.dropped_p_frames = read_be64(payload + 16);
    t.dropped_audio_frames = read_be64(payload + 24);
    t.client_rtt_us = read_be32(payload + 32);
    t.audio_out_latency_us = static_cast<int64_t>(read_be64(payload + 36));
    *out_tel = t;
    return ErrorCode::Ok;
}

} // namespace streamcore::transport
