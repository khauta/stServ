#include "transport/moq/moq_frame.hpp"

#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <random>
#include <vector>

int main() {
    using namespace streamcore;
    using namespace streamcore::transport;

    // 1. Standard RFC/iSCSI CRC-32C check vector ("123456789" -> 0xE3069283).
    const char* vec = "123456789";
    assert(crc32c(reinterpret_cast<const uint8_t*>(vec), 9u) == 0xE3069283u);

    // 1b. The fast paths must match the bit-by-bit definition at every length and alignment.
    {
        std::mt19937 crc_rng(7u);
        std::vector<uint8_t> data(300u);
        for (auto& b : data) b = static_cast<uint8_t>(crc_rng());
        for (size_t start = 0; start < 9u; ++start) {
            for (size_t len = 0; start + len <= data.size(); ++len) {
                uint32_t ref = 0xFFFFFFFFu;
                for (size_t i = 0; i < len; ++i) {
                    ref ^= data[start + i];
                    for (int b = 0; b < 8; ++b) ref = (ref >> 1) ^ ((ref & 1u) != 0u ? 0x82F63B78u : 0u);
                }
                assert(crc32c(data.data() + start, len) == ~ref);
                assert(~crc32c_update_portable(0xFFFFFFFFu, data.data() + start, len) == ~ref);
            }
        }
    }

    // 2. Round-trip Object frame & verify MoQ GOP/track stream ID independence.
    const uint8_t media[137] = { 0x00, 0x00, 0x00, 0x01, 0x65, 0x42, 0x99 };
    MoqObjectHeader tx;
    tx.msg_type = static_cast<uint8_t>(MoqMsgType::Object);
    tx.track_mask = static_cast<uint8_t>(kTrackVideo);
    tx.frame_type = static_cast<uint8_t>(FrameType::VideoI);
    tx.flags = kChunkFlagKeyframe | kChunkFlagVideo;
    tx.gop_id = 42u;
    tx.chunk_index = 1001u;
    tx.pts_us = 1234567890123ll;
    tx.duration_us = 33333u;

    MoqObjectHeader tx_audio = tx;
    tx_audio.track_mask = static_cast<uint8_t>(kTrackAudio);
    tx_audio.frame_type = static_cast<uint8_t>(FrameType::Audio);
    tx_audio.flags = kChunkFlagAudio;

    MoqObjectHeader tx_next_gop = tx;
    tx_next_gop.gop_id = 43u;

    assert(tx.stream_id() != tx_audio.stream_id());
    assert(tx.stream_id() != tx_next_gop.stream_id());

    uint8_t wire[512]{};
    size_t written = 0;
    assert(moq_encode_frame(tx, media, sizeof(media), wire, sizeof(wire), &written) == ErrorCode::Ok);
    assert(written == kMoqOverheadBytes + sizeof(media));

    MoqObjectHeader rx;
    const uint8_t* rx_payload = nullptr;
    size_t consumed = 0;
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::Ok);
    assert(consumed == written);
    assert(rx.gop_id == 42u && rx.chunk_index == 1001u && rx.pts_us == 1234567890123ll);
    assert(rx.duration_us == 33333u && rx.payload_len == sizeof(media));
    assert(std::memcmp(rx_payload, media, sizeof(media)) == 0);

    // 3. Bit-flip CRC rejection, truncated buffer, and bad magic rejection.
    assert(moq_decode_frame(wire, written - 1u, &rx, &rx_payload, &consumed) == ErrorCode::WouldBlock);
    assert(moq_decode_frame(wire, 10u, &rx, &rx_payload, &consumed) == ErrorCode::WouldBlock);

    wire[kMoqHeaderBytes + 5u] ^= 0x01u;
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::IoError);
    wire[kMoqHeaderBytes + 5u] ^= 0x01u;
    wire[0] ^= 0xFFu;
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::InvalidArg);

    // 4. Control & Telemetry round-trips (including exact 64-bit audio_out_latency_us!).
    MoqClientHello hello_tx{ 77u, kTrackAudio | kTrackVideo, -30000000ll };
    assert(moq_encode_client_hello(hello_tx, wire, sizeof(wire), &written) == ErrorCode::Ok);
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::Ok);
    MoqClientHello hello_rx;
    assert(moq_decode_client_hello(rx_payload, rx.payload_len, &hello_rx) == ErrorCode::Ok);
    assert(hello_rx.client_id == 77u && hello_rx.track_mask == kTrackAll &&
           hello_rx.start_offset_us == -30000000ll);

    assert(moq_encode_control_rate(-2.5f, wire, sizeof(wire), &written) == ErrorCode::Ok);
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::Ok);
    float rate_rx = 0.0f;
    assert(moq_decode_control_rate(rx_payload, rx.payload_len, &rate_rx) == ErrorCode::Ok);
    assert(std::fabs(rate_rx + 2.5f) < 1e-6f);

    assert(moq_encode_control_seek(9876543210ll, wire, sizeof(wire), &written) == ErrorCode::Ok);
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::Ok);
    int64_t seek_rx = 0;
    assert(moq_decode_control_seek(rx_payload, rx.payload_len, &seek_rx) == ErrorCode::Ok);
    assert(seek_rx == 9876543210ll);

    MoqTelemetry tel_tx{ 5u, 12u, 100u, 25u, 0u, 18500u, 180000ll };
    assert(moq_encode_telemetry(tel_tx, wire, sizeof(wire), &written) == ErrorCode::Ok);
    assert(moq_decode_frame(wire, written, &rx, &rx_payload, &consumed) == ErrorCode::Ok);
    MoqTelemetry tel_rx;
    assert(moq_decode_telemetry(rx_payload, rx.payload_len, &tel_rx) == ErrorCode::Ok);
    assert(tel_rx.fsm_state == 5u && tel_rx.live_gops == 12u && tel_rx.dropped_b_frames == 100u &&
           tel_rx.dropped_p_frames == 25u && tel_rx.dropped_audio_frames == 0u &&
           tel_rx.client_rtt_us == 18500u && tel_rx.audio_out_latency_us == 180000ll);

    // 5. Fuzz-resistance: 10,000 random corrupted buffers must never crash/OOB.
    std::mt19937 rng(0x1234ABCDu);
    std::vector<uint8_t> fuzz(256u);
    for (int iter = 0; iter < 10000; ++iter) {
        const size_t flen = static_cast<size_t>(rng() % fuzz.size());
        for (size_t i = 0; i < flen; ++i) {
            fuzz[i] = static_cast<uint8_t>(rng() & 0xFFu);
        }
        if ((iter % 3) == 0 && flen >= 4u) {
            // Force valid magic so decoder exercises deeper validation branches.
            fuzz[0] = 0x4Du;
            fuzz[1] = 0x4Fu;
            fuzz[2] = 0x51u;
            fuzz[3] = 0x31u;
        }
        ErrorCode rc = moq_decode_frame(fuzz.data(), flen, &rx, &rx_payload, &consumed);
        assert(rc == ErrorCode::InvalidArg || rc == ErrorCode::WouldBlock ||
               rc == ErrorCode::IoError || rc == ErrorCode::Ok);
    }

    std::printf("PASS: test_transport_moq\n");
    return 0;
}
