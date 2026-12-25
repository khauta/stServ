/* Fuzzer for the MoQ frame decoder and its control-message payload decoders. */
#include "fuzz/fuzz_input.hpp"
#include "transport/moq/moq_frame.hpp"

#include <cstring>
#include <vector>

using namespace streamcore;
using namespace streamcore::transport;

namespace {

void decode(const std::vector<uint8_t>& buf) {
    MoqObjectHeader hdr;
    const uint8_t* payload = nullptr;
    size_t consumed = 0;
    if (moq_decode_frame(buf.data(), buf.size(), &hdr, &payload, &consumed) != ErrorCode::Ok) {
        return;
    }
    FUZZ_CHECK(consumed <= buf.size());
    FUZZ_CHECK(consumed == kMoqOverheadBytes + hdr.payload_len);

    // Any accepted frame must re-encode to the identical bytes.
    std::vector<uint8_t> again(consumed);
    size_t written = 0;
    FUZZ_CHECK(moq_encode_frame(hdr, payload, hdr.payload_len, again.data(), again.size(), &written) ==
               ErrorCode::Ok);
    FUZZ_CHECK(written == consumed && std::memcmp(again.data(), buf.data(), consumed) == 0);

    MoqClientHello hello;
    MoqTelemetry tel;
    float rate = 0.0f;
    int64_t pts = 0;
    (void)moq_decode_client_hello(payload, hdr.payload_len, &hello);
    (void)moq_decode_control_rate(payload, hdr.payload_len, &rate);
    (void)moq_decode_control_seek(payload, hdr.payload_len, &pts);
    (void)moq_decode_telemetry(payload, hdr.payload_len, &tel);
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    std::vector<uint8_t> buf(data, data + size);
    decode(buf);

    // Repair magic, version, length and CRC so mutations get past the checksum.
    if (size >= kMoqOverheadBytes) {
        const size_t body = size - kMoqTrailerBytes;
        const auto put32 = [&buf](size_t at, uint32_t v) {
            for (size_t i = 0; i < 4u; ++i) {
                buf[at + i] = static_cast<uint8_t>(v >> (24u - 8u * i));
            }
        };
        put32(0, kMoqMagic);
        buf[4] = kMoqVersion;
        put32(40, static_cast<uint32_t>(size - kMoqOverheadBytes));
        put32(body, crc32c(buf.data(), body));
        decode(buf);
    }
    return 0;
}
