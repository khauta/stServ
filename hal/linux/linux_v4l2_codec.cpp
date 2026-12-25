#include "hal/linux/linux_v4l2_codec.hpp"

#if defined(__linux__) && defined(SC_HAVE_V4L2)

#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <linux/videodev2.h>
#include <sys/ioctl.h>
#include <unistd.h>

namespace streamcore::hal {

namespace {

void scan_formats(int fd, v4l2_buf_type buf_type, bool is_output_queue, VideoCodecCaps& caps) noexcept {
    v4l2_fmtdesc fmt{};
    fmt.type = static_cast<uint32_t>(buf_type);
    for (uint32_t idx = 0; idx < 64u; ++idx) {
        fmt.index = idx;
        if (::ioctl(fd, VIDIOC_ENUM_FMT, &fmt) != 0) {
            break;
        }
        if (fmt.pixelformat == V4L2_PIX_FMT_H264) {
            if (is_output_queue) caps.supports_h264_dec = true;
            else caps.supports_h264_enc = true;
        }
#ifdef V4L2_PIX_FMT_HEVC
        else if (fmt.pixelformat == V4L2_PIX_FMT_HEVC) {
            if (is_output_queue) caps.supports_hevc_dec = true;
            else caps.supports_hevc_enc = true;
        }
#endif
    }
}

} // namespace

size_t LinuxV4l2Codec::enumerate_m2m_devices(char* out_first_path,
                                             size_t path_cap,
                                             VideoCodecCaps* out_caps) noexcept {
    if (out_first_path != nullptr && path_cap > 0u) {
        out_first_path[0] = '\0';
    }
    VideoCodecCaps agg;
    agg.backend_name = "linux-v4l2-m2m";
    size_t count = 0;
    char dev_path[32]{};

    for (int i = 0; i < 64; ++i) {
        std::snprintf(dev_path, sizeof(dev_path), "/dev/video%d", i);
        const int fd = ::open(dev_path, O_RDWR | O_NONBLOCK | O_CLOEXEC);
        if (fd < 0) {
            continue;
        }
        v4l2_capability cap{};
        if (::ioctl(fd, VIDIOC_QUERYCAP, &cap) == 0) {
            const uint32_t caps_flags =
                (cap.capabilities & V4L2_CAP_DEVICE_CAPS) != 0u ? cap.device_caps : cap.capabilities;
            const bool is_m2m = (caps_flags & (V4L2_CAP_VIDEO_M2M | V4L2_CAP_VIDEO_M2M_MPLANE)) != 0u;
            if (is_m2m) {
                const bool mplane = (caps_flags & V4L2_CAP_VIDEO_M2M_MPLANE) != 0u;
                const v4l2_buf_type out_q =
                    mplane ? V4L2_BUF_TYPE_VIDEO_OUTPUT_MPLANE : V4L2_BUF_TYPE_VIDEO_OUTPUT;
                const v4l2_buf_type cap_q =
                    mplane ? V4L2_BUF_TYPE_VIDEO_CAPTURE_MPLANE : V4L2_BUF_TYPE_VIDEO_CAPTURE;
                scan_formats(fd, out_q, true, agg);
                scan_formats(fd, cap_q, false, agg);
                agg.hardware_accelerated = true;
                if (count == 0u && out_first_path != nullptr && path_cap > 0u) {
                    std::strncpy(out_first_path, dev_path, path_cap - 1u);
                    out_first_path[path_cap - 1u] = '\0';
                }
                ++count;
            }
        }
        ::close(fd);
    }

    if (out_caps != nullptr) {
        *out_caps = agg;
    }
    return count;
}

VideoCodecCaps LinuxV4l2Codec::capabilities() const noexcept {
    VideoCodecCaps out = caps_;
    if (out.backend_name == nullptr) {
        out.backend_name = "linux-v4l2-m2m";
    }
    if (!initialized_) {
        (void)enumerate_m2m_devices(nullptr, 0u, &out);
    }
    return out;
}

ErrorCode LinuxV4l2Codec::init(const VideoCodecConfig& cfg) noexcept {
    shutdown();
    char path[64]{};
    if (enumerate_m2m_devices(path, sizeof(path), &caps_) == 0u || path[0] == '\0') {
        return ErrorCode::NotFound; // No hardware V4L2 M2M node present on this host.
    }
    const bool want_h264 = (cfg.codec == VideoCodecId::H264);
    const bool supported =
        (cfg.mode == CodecMode::Encode)
            ? (want_h264 ? caps_.supports_h264_enc : caps_.supports_hevc_enc)
            : (want_h264 ? caps_.supports_h264_dec : caps_.supports_hevc_dec);
    if (!supported) {
        return ErrorCode::NotFound;
    }
    device_fd_ = ::open(path, O_RDWR | O_NONBLOCK | O_CLOEXEC);
    if (device_fd_ < 0) {
        return ErrorCode::IoError;
    }
    initialized_ = true;
    return ErrorCode::Ok;
}

ErrorCode LinuxV4l2Codec::encode_frame(const RawVideoFrame& frame,
                                       EncodedVideoPacket* out_packet) noexcept {
    (void)frame;
    (void)out_packet;
    return initialized_ ? ErrorCode::WouldBlock : ErrorCode::InvalidState;
}

ErrorCode LinuxV4l2Codec::decode_packet(const EncodedVideoPacket& packet,
                                        RawVideoFrame* out_frame) noexcept {
    (void)packet;
    (void)out_frame;
    return initialized_ ? ErrorCode::WouldBlock : ErrorCode::InvalidState;
}

ErrorCode LinuxV4l2Codec::request_keyframe() noexcept {
    if (!initialized_ || device_fd_ < 0) {
        return ErrorCode::InvalidState;
    }
    v4l2_control ctrl{};
    ctrl.id = V4L2_CID_MPEG_VIDEO_FORCE_KEY_FRAME;
    ctrl.value = 1;
    return ::ioctl(device_fd_, VIDIOC_S_CTRL, &ctrl) == 0 ? ErrorCode::Ok : ErrorCode::IoError;
}

ErrorCode LinuxV4l2Codec::flush() noexcept {
    return initialized_ ? ErrorCode::Ok : ErrorCode::InvalidState;
}

void LinuxV4l2Codec::shutdown() noexcept {
    if (device_fd_ >= 0) {
        ::close(device_fd_);
        device_fd_ = -1;
    }
    initialized_ = false;
}

} // namespace streamcore::hal

#endif // defined(__linux__) && defined(SC_HAVE_V4L2)
