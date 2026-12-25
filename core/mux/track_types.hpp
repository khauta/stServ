#ifndef STREAMCORE_CORE_MUX_TRACK_TYPES_HPP
#define STREAMCORE_CORE_MUX_TRACK_TYPES_HPP

#include <cstdint>

namespace streamcore {

enum class ErrorCode : int32_t {
    Ok = 0,
    InvalidArg = -1,
    NoMemory = -2,
    ArenaFull = -3,
    ArenaPinned = -4,
    NotFound = -5,
    WouldBlock = -6,
    InvalidState = -7,
    IoError = -8,
    MmapError = -9,
    InternalError = -10
};

/* Timestamps arrive from untrusted peers and containers: never let them overflow. */
[[nodiscard]] constexpr int64_t saturating_add(int64_t a, int64_t b) noexcept {
    if (b > 0 && a > INT64_MAX - b) {
        return INT64_MAX;
    }
    if (b < 0 && a < INT64_MIN - b) {
        return INT64_MIN;
    }
    return a + b;
}

enum TrackMask : uint32_t {
    kTrackNone = 0,
    kTrackAudio = 1u << 0,
    kTrackVideo = 1u << 1,
    kTrackAll = kTrackAudio | kTrackVideo
};

enum class FrameType : uint32_t {
    Audio = 0,
    VideoI = 1,
    VideoP = 2,
    VideoB = 3,
    Metadata = 4
};

enum ChunkFlags : uint32_t {
    kChunkFlagNone = 0,
    kChunkFlagKeyframe = 1u << 0,
    kChunkFlagAudio = 1u << 1,
    kChunkFlagVideo = 1u << 2,
    kChunkFlagEos = 1u << 3,
    kChunkFlagDiscontinuity = 1u << 4,
    kChunkFlagMmapBacked = 1u << 5,
    kChunkFlagBFrame = 1u << 6,
    kChunkFlagPFrame = 1u << 7
};

struct ChunkDesc {
    int64_t pts_us = 0;
    int64_t dts_us = 0;
    uint32_t duration_us = 0;
    uint32_t track_mask = kTrackNone;
    FrameType frame_type = FrameType::Metadata;
    uint32_t flags = kChunkFlagNone;

    [[nodiscard]] constexpr bool is_keyframe() const noexcept {
        return frame_type == FrameType::VideoI || (flags & kChunkFlagKeyframe) != 0u;
    }

    [[nodiscard]] constexpr bool is_audio() const noexcept {
        return frame_type == FrameType::Audio || (track_mask & kTrackAudio) != 0u ||
               (flags & kChunkFlagAudio) != 0u;
    }

    [[nodiscard]] constexpr bool is_video() const noexcept {
        return frame_type == FrameType::VideoI || frame_type == FrameType::VideoP ||
               frame_type == FrameType::VideoB || (track_mask & kTrackVideo) != 0u ||
               (flags & kChunkFlagVideo) != 0u;
    }

    [[nodiscard]] constexpr uint32_t normalized_flags() const noexcept {
        uint32_t f = flags;
        if (frame_type == FrameType::Audio) {
            f |= kChunkFlagAudio;
        } else if (frame_type == FrameType::VideoI) {
            f |= (kChunkFlagVideo | kChunkFlagKeyframe);
        } else if (frame_type == FrameType::VideoP) {
            f |= (kChunkFlagVideo | kChunkFlagPFrame);
        } else if (frame_type == FrameType::VideoB) {
            f |= (kChunkFlagVideo | kChunkFlagBFrame);
        }
        return f;
    }

    [[nodiscard]] constexpr uint32_t normalized_track_mask() const noexcept {
        uint32_t m = track_mask;
        if (frame_type == FrameType::Audio) {
            m |= kTrackAudio;
        } else if (frame_type == FrameType::VideoI || frame_type == FrameType::VideoP ||
                   frame_type == FrameType::VideoB) {
            m |= kTrackVideo;
        }
        return m;
    }
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MUX_TRACK_TYPES_HPP
