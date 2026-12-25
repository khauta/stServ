#ifndef STREAMCORE_HAL_LINUX_V4L2_CODEC_HPP
#define STREAMCORE_HAL_LINUX_V4L2_CODEC_HPP

#include "hal/include/video_codec_hal.hpp"

#include <cstddef>

namespace streamcore::hal {

/**
 * Linux V4L2 Memory-to-Memory (M2M) hardware codec probe & backend.
 * Enumerates `/dev/video*` using kernel `VIDIOC_QUERYCAP` / `VIDIOC_ENUM_FMT`.
 * Reports real hardware capabilities honestly and returns `ErrorCode::NotFound`
 * when no M2M encoder/decoder device is present on the host.
 */
class LinuxV4l2Codec final : public IVideoCodecHAL {
public:
    LinuxV4l2Codec() noexcept = default;
    ~LinuxV4l2Codec() noexcept override { shutdown(); }

    LinuxV4l2Codec(const LinuxV4l2Codec&) = delete;
    LinuxV4l2Codec& operator=(const LinuxV4l2Codec&) = delete;

    [[nodiscard]] VideoCodecCaps capabilities() const noexcept override;
    ErrorCode init(const VideoCodecConfig& cfg) noexcept override;
    ErrorCode encode_frame(const RawVideoFrame& frame,
                           EncodedVideoPacket* out_packet) noexcept override;
    ErrorCode decode_packet(const EncodedVideoPacket& packet,
                            RawVideoFrame* out_frame) noexcept override;
    ErrorCode request_keyframe() noexcept override;
    ErrorCode flush() noexcept override;
    void shutdown() noexcept override;

    static size_t enumerate_m2m_devices(char* out_first_path,
                                        size_t path_cap,
                                        VideoCodecCaps* out_caps) noexcept;

private:
    int device_fd_ = -1;
    VideoCodecCaps caps_{};
    bool initialized_ = false;
};

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_LINUX_V4L2_CODEC_HPP
