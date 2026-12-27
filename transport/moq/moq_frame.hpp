#ifndef STREAMCORE_TRANSPORT_MOQ_MOQ_FRAME_HPP
#define STREAMCORE_TRANSPORT_MOQ_MOQ_FRAME_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::transport {

inline constexpr uint32_t kMoqMagic = 0x4D4F5131u; // "MOQ1"
inline constexpr uint8_t kMoqVersion = 1u;
inline constexpr size_t kMoqHeaderBytes = 44u;
inline constexpr size_t kMoqTrailerBytes = 4u; // CRC-32C Castagnoli
inline constexpr size_t kMoqOverheadBytes = kMoqHeaderBytes + kMoqTrailerBytes;
inline constexpr size_t kMoqMaxPayloadBytes = 16u * 1024u * 1024u; // 16 MiB safety cap

enum class MoqMsgType : uint8_t {
    Object = 1,
    ClientHello = 2,
    ControlRate = 3,
    ControlSeek = 4,
    TelemetryRequest = 5,
    Telemetry = 6
};

struct MoqObjectHeader {
    uint8_t msg_type = static_cast<uint8_t>(MoqMsgType::Object);
    uint8_t track_mask = static_cast<uint8_t>(kTrackNone);
    uint8_t frame_type = static_cast<uint8_t>(FrameType::Metadata);
    uint32_t flags = kChunkFlagNone;
    uint64_t gop_id = 0;
    uint64_t chunk_index = 0;
    int64_t pts_us = 0;
    uint32_t duration_us = 0;
    uint32_t payload_len = 0;

    /* Canonical MoQ unidirectional QUIC stream ID: GOP-per-stream with independent
     * audio vs video lanes so packet loss in one video frame never blocks audio
     * or subsequent GOPs. */
    [[nodiscard]] constexpr uint64_t stream_id() const noexcept {
        const bool is_audio = (frame_type == static_cast<uint8_t>(FrameType::Audio)) ||
                              ((track_mask & static_cast<uint8_t>(kTrackAudio)) != 0u);
        return (gop_id << 1u) | (is_audio ? 0u : 1u);
    }
};

struct MoqClientHello {
    uint32_t client_id = 0;
    uint32_t track_mask = kTrackAll;
    int64_t start_offset_us = 0; // 0 = live edge, negative = history rewind
};

struct MoqTelemetry {
    uint8_t fsm_state = 0;
    uint32_t live_gops = 0;
    uint64_t dropped_b_frames = 0;
    uint64_t dropped_p_frames = 0;
    uint64_t dropped_audio_frames = 0;
    uint32_t client_rtt_us = 0;
    int64_t audio_out_latency_us = 0;
};

/* Castagnoli CRC-32C (reflected poly 0x82F63B78). */
[[nodiscard]] uint32_t crc32c_update(uint32_t crc, const uint8_t* data, size_t len) noexcept;
/* Same result without CPU-specific instructions; the fallback on other CPUs. */
[[nodiscard]] uint32_t crc32c_update_portable(uint32_t crc, const uint8_t* data, size_t len) noexcept;
[[nodiscard]] uint32_t crc32c(const uint8_t* data, size_t len) noexcept;

/* Generic framed object encode/decode (bounds-checked, CRC-32C verified). */
ErrorCode moq_encode_frame(const MoqObjectHeader& hdr,
                           const uint8_t* payload,
                           size_t payload_len,
                           uint8_t* out_buf,
                           size_t out_cap,
                           size_t* out_written) noexcept;

ErrorCode moq_decode_frame(const uint8_t* buf,
                           size_t buf_len,
                           MoqObjectHeader* out_hdr,
                           const uint8_t** out_payload,
                           size_t* out_consumed) noexcept;

/* Control & telemetry message helpers riding the exact same CRC-32C envelope. */
ErrorCode moq_encode_client_hello(const MoqClientHello& hello,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept;
ErrorCode moq_decode_client_hello(const uint8_t* payload,
                                  size_t len,
                                  MoqClientHello* out_hello) noexcept;

ErrorCode moq_encode_control_rate(float rate,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept;
ErrorCode moq_decode_control_rate(const uint8_t* payload,
                                  size_t len,
                                  float* out_rate) noexcept;

ErrorCode moq_encode_control_seek(int64_t target_pts_us,
                                  uint8_t* out_buf,
                                  size_t out_cap,
                                  size_t* out_written) noexcept;
ErrorCode moq_decode_control_seek(const uint8_t* payload,
                                  size_t len,
                                  int64_t* out_target_pts_us) noexcept;

ErrorCode moq_encode_telemetry(const MoqTelemetry& tel,
                               uint8_t* out_buf,
                               size_t out_cap,
                               size_t* out_written) noexcept;
ErrorCode moq_decode_telemetry(const uint8_t* payload,
                               size_t len,
                               MoqTelemetry* out_tel) noexcept;

} // namespace streamcore::transport

#endif // STREAMCORE_TRANSPORT_MOQ_MOQ_FRAME_HPP
