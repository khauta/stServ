#ifndef STREAMCORE_HAL_VIDEO_CODEC_HAL_HPP
#define STREAMCORE_HAL_VIDEO_CODEC_HAL_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::hal {

enum class VideoCodecId : uint8_t {
    H264 = 1,
    Hevc = 2,
    Av1 = 3
};

enum class CodecMode : uint8_t {
    Encode = 0,
    Decode = 1
};

enum class PixelFormat : uint8_t {
    Nv12 = 1,
    Yuv420p = 2,
    Bgra32 = 3,
    OpaqueSurface = 4 // Zero-copy hardware surface (CVPixelBuffer / D3D11 / MediaCodec Surface)
};

struct VideoCodecConfig {
    VideoCodecId codec = VideoCodecId::H264;
    CodecMode mode = CodecMode::Encode;
    PixelFormat pixel_format = PixelFormat::Nv12;
    uint32_t width = 1280;
    uint32_t height = 720;
    uint32_t fps_num = 30;
    uint32_t fps_den = 1;
    uint32_t bitrate_bps = 2500000;
    uint32_t gop_frames = 30;
    bool low_latency = true;
    bool zero_copy_surface = false;
};

struct VideoCodecCaps {
    const char* backend_name = "unavailable";
    bool hardware_accelerated = false;
    bool supports_h264_enc = false;
    bool supports_h264_dec = false;
    bool supports_hevc_enc = false;
    bool supports_hevc_dec = false;
    bool supports_zero_copy_surface = false;
};

struct RawVideoFrame {
    const uint8_t* planes[3]{};
    uint32_t strides[3]{};
    uint32_t width = 0;
    uint32_t height = 0;
    PixelFormat format = PixelFormat::Nv12;
    int64_t pts_us = 0;
    bool force_keyframe = false;
    void* native_surface = nullptr;
};

struct EncodedVideoPacket {
    const uint8_t* data = nullptr;
    size_t size = 0;
    int64_t pts_us = 0;
    int64_t dts_us = 0;
    bool is_keyframe = false;
    FrameType frame_type = FrameType::VideoP;
};

/**
 * Cross-platform hardware video codec abstraction.
 * Implementations: AMediaCodec (Android), VideoToolbox (Apple), Media Foundation
 * (Windows), VA-API/NVENC/V4L2 (Linux), V4L2 M2M (Embedded Linux).
 * Compatible with -fno-exceptions -fno-rtti.
 */
class IVideoCodecHAL {
public:
    virtual ~IVideoCodecHAL() = default;

    [[nodiscard]] virtual VideoCodecCaps capabilities() const noexcept = 0;
    virtual ErrorCode init(const VideoCodecConfig& cfg) noexcept = 0;
    virtual ErrorCode encode_frame(const RawVideoFrame& frame,
                                   EncodedVideoPacket* out_packet) noexcept = 0;
    virtual ErrorCode decode_packet(const EncodedVideoPacket& packet,
                                    RawVideoFrame* out_frame) noexcept = 0;
    virtual ErrorCode request_keyframe() noexcept = 0;
    virtual ErrorCode flush() noexcept = 0;
    virtual void shutdown() noexcept = 0;
};

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_VIDEO_CODEC_HAL_HPP
