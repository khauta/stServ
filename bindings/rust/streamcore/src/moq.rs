//! Wire-compatible Rust codec for StreamCore's Media over QUIC (MoQ) envelope,
//! matching `transport/moq/moq_frame.hpp` byte-for-byte with CRC-32C verification.

use crate::types::{ChunkFlags, FrameType, TrackMask};
use crate::ScError;

pub const MOQ_MAGIC: u32 = 0x4D4F_5131; // "MOQ1"
pub const MOQ_VERSION: u8 = 1;
pub const MOQ_HEADER_BYTES: usize = 44;
pub const MOQ_TRAILER_BYTES: usize = 4;
pub const MOQ_OVERHEAD_BYTES: usize = MOQ_HEADER_BYTES + MOQ_TRAILER_BYTES;
pub const MOQ_MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MoqMsgType {
    Object = 1,
    ClientHello = 2,
    ControlRate = 3,
    ControlSeek = 4,
    TelemetryRequest = 5,
    Telemetry = 6,
}

impl MoqMsgType {
    pub fn from_u8(v: u8) -> Result<Self, ScError> {
        match v {
            1 => Ok(Self::Object),
            2 => Ok(Self::ClientHello),
            3 => Ok(Self::ControlRate),
            4 => Ok(Self::ControlSeek),
            5 => Ok(Self::TelemetryRequest),
            6 => Ok(Self::Telemetry),
            _ => Err(ScError::InvalidArg),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoqObjectHeader {
    pub msg_type: MoqMsgType,
    pub track_mask: u8,
    pub frame_type: u8,
    pub flags: u32,
    pub gop_id: u64,
    pub chunk_index: u64,
    pub pts_us: i64,
    pub duration_us: u32,
    pub payload_len: u32,
}

impl MoqObjectHeader {
    /// Canonical MoQ unidirectional stream ID: GOP-per-stream with independent
    /// audio vs video lanes so packet loss in video never stalls audio or later GOPs.
    #[inline]
    pub const fn stream_id(&self) -> u64 {
        let is_audio = (self.frame_type == FrameType::Audio as u8)
            || ((self.track_mask & TrackMask::AUDIO.bits() as u8) != 0);
        (self.gop_id << 1) | if is_audio { 0 } else { 1 }
    }

    #[inline]
    pub const fn is_audio(&self) -> bool {
        (self.frame_type == FrameType::Audio as u8)
            || ((self.track_mask & TrackMask::AUDIO.bits() as u8) != 0)
            || ((self.flags & ChunkFlags::AUDIO.bits()) != 0)
    }

    #[inline]
    pub const fn is_keyframe(&self) -> bool {
        (self.flags & ChunkFlags::KEYFRAME.bits()) != 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoqClientHello {
    pub client_id: u32,
    pub track_mask: TrackMask,
    pub start_offset_us: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoqTelemetry {
    pub fsm_state: u8,
    pub live_gops: u32,
    pub dropped_b_frames: u64,
    pub dropped_p_frames: u64,
    pub dropped_audio_frames: u64,
    pub client_rtt_us: u32,
    pub audio_out_latency_us: i64,
}

/// Castagnoli CRC-32C (reflected polynomial `0x82F63B78`).
pub fn crc32c(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // Safety: the required CPU feature was just detected.
        return !unsafe { crc32c_sse42(!0, data) };
    }
    !crc32c_table(!0, data)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(crc: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let words = data.chunks_exact(8);
    let tail = words.remainder();
    let wide = words.fold(u64::from(crc), |c, w| {
        _mm_crc32_u64(c, u64::from_le_bytes(w.try_into().unwrap()))
    });
    tail.iter().fold(wide as u32, |c, &b| _mm_crc32_u8(c, b))
}

/// Slicing-by-8 tables: `T[k][b]` advances byte `b` through `k` further zero bytes.
static CRC_TABLES: [[u32; 256]; 8] = {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = (c >> 1) ^ if c & 1 != 0 { 0x82F6_3B78 } else { 0 };
            bit += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = t[k - 1][i];
            t[k][i] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

fn crc32c_table(crc: u32, data: &[u8]) -> u32 {
    let t = &CRC_TABLES;
    let words = data.chunks_exact(8);
    let tail = words.remainder();
    let crc = words.fold(crc, |c, w| {
        let x = u64::from_le_bytes(w.try_into().unwrap()) ^ u64::from(c);
        (0..8).fold(0, |acc, i| acc ^ t[7 - i][(x >> (8 * i)) as usize & 0xFF])
    });
    tail.iter()
        .fold(crc, |c, &b| (c >> 8) ^ t[0][((c ^ u32::from(b)) & 0xFF) as usize])
}

pub fn encode_frame(hdr: &MoqObjectHeader, payload: &[u8]) -> Result<Vec<u8>, ScError> {
    if payload.len() > MOQ_MAX_PAYLOAD_BYTES || payload.len() > u32::MAX as usize {
        return Err(ScError::InvalidArg);
    }
    let mut buf = Vec::with_capacity(MOQ_OVERHEAD_BYTES + payload.len());
    buf.extend_from_slice(&MOQ_MAGIC.to_be_bytes());
    buf.push(MOQ_VERSION);
    buf.push(hdr.msg_type as u8);
    buf.push(hdr.track_mask);
    buf.push(hdr.frame_type);
    buf.extend_from_slice(&hdr.flags.to_be_bytes());
    buf.extend_from_slice(&hdr.gop_id.to_be_bytes());
    buf.extend_from_slice(&hdr.chunk_index.to_be_bytes());
    buf.extend_from_slice(&hdr.pts_us.to_be_bytes());
    buf.extend_from_slice(&hdr.duration_us.to_be_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    let checksum = crc32c(&buf);
    buf.extend_from_slice(&checksum.to_be_bytes());
    Ok(buf)
}

pub fn decode_frame(buf: &[u8]) -> Result<(MoqObjectHeader, &[u8], usize), ScError> {
    if buf.len() < MOQ_OVERHEAD_BYTES {
        return Err(ScError::WouldBlock);
    }
    let magic = u32::from_be_bytes(buf[0..4].try_into().unwrap());
    if magic != MOQ_MAGIC || buf[4] != MOQ_VERSION {
        return Err(ScError::InvalidArg);
    }
    let msg_type = MoqMsgType::from_u8(buf[5])?;
    let payload_len = u32::from_be_bytes(buf[40..44].try_into().unwrap());
    if payload_len as usize > MOQ_MAX_PAYLOAD_BYTES {
        return Err(ScError::InvalidArg);
    }
    if buf.len() - MOQ_OVERHEAD_BYTES < payload_len as usize {
        return Err(ScError::WouldBlock);
    }
    let crc_span = MOQ_HEADER_BYTES + payload_len as usize;
    let expected = u32::from_be_bytes(buf[crc_span..crc_span + 4].try_into().unwrap());
    if crc32c(&buf[..crc_span]) != expected {
        return Err(ScError::IoError);
    }
    let hdr = MoqObjectHeader {
        msg_type,
        track_mask: buf[6],
        frame_type: buf[7],
        flags: u32::from_be_bytes(buf[8..12].try_into().unwrap()),
        gop_id: u64::from_be_bytes(buf[12..20].try_into().unwrap()),
        chunk_index: u64::from_be_bytes(buf[20..28].try_into().unwrap()),
        pts_us: i64::from_be_bytes(buf[28..36].try_into().unwrap()),
        duration_us: u32::from_be_bytes(buf[36..40].try_into().unwrap()),
        payload_len,
    };
    Ok((hdr, &buf[MOQ_HEADER_BYTES..crc_span], crc_span + MOQ_TRAILER_BYTES))
}

pub fn encode_client_hello(hello: &MoqClientHello) -> Result<Vec<u8>, ScError> {
    let mut payload = [0u8; 16];
    payload[0..4].copy_from_slice(&hello.client_id.to_be_bytes());
    payload[4..8].copy_from_slice(&hello.track_mask.bits().to_be_bytes());
    payload[8..16].copy_from_slice(&hello.start_offset_us.to_be_bytes());
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::ClientHello,
        track_mask: hello.track_mask.bits() as u8,
        frame_type: FrameType::Metadata as u8,
        flags: 0,
        gop_id: 0,
        chunk_index: 0,
        pts_us: 0,
        duration_us: 0,
        payload_len: payload.len() as u32,
    };
    encode_frame(&hdr, &payload)
}

pub fn decode_client_hello(payload: &[u8]) -> Result<MoqClientHello, ScError> {
    if payload.len() != 16 {
        return Err(ScError::InvalidArg);
    }
    Ok(MoqClientHello {
        client_id: u32::from_be_bytes(payload[0..4].try_into().unwrap()),
        track_mask: TrackMask(u32::from_be_bytes(payload[4..8].try_into().unwrap())),
        start_offset_us: i64::from_be_bytes(payload[8..16].try_into().unwrap()),
    })
}

pub fn encode_control_rate(rate: f32) -> Result<Vec<u8>, ScError> {
    let payload = rate.to_bits().to_be_bytes();
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::ControlRate,
        track_mask: 0,
        frame_type: FrameType::Metadata as u8,
        flags: 0,
        gop_id: 0,
        chunk_index: 0,
        pts_us: 0,
        duration_us: 0,
        payload_len: 4,
    };
    encode_frame(&hdr, &payload)
}

pub fn decode_control_rate(payload: &[u8]) -> Result<f32, ScError> {
    if payload.len() != 4 {
        return Err(ScError::InvalidArg);
    }
    Ok(f32::from_bits(u32::from_be_bytes(payload.try_into().unwrap())))
}

pub fn encode_control_seek(target_pts_us: i64) -> Result<Vec<u8>, ScError> {
    let payload = target_pts_us.to_be_bytes();
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::ControlSeek,
        track_mask: 0,
        frame_type: FrameType::Metadata as u8,
        flags: 0,
        gop_id: 0,
        chunk_index: 0,
        pts_us: target_pts_us,
        duration_us: 0,
        payload_len: 8,
    };
    encode_frame(&hdr, &payload)
}

pub fn decode_control_seek(payload: &[u8]) -> Result<i64, ScError> {
    if payload.len() != 8 {
        return Err(ScError::InvalidArg);
    }
    Ok(i64::from_be_bytes(payload.try_into().unwrap()))
}

pub fn encode_telemetry_request() -> Result<Vec<u8>, ScError> {
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::TelemetryRequest,
        track_mask: 0,
        frame_type: FrameType::Metadata as u8,
        flags: 0,
        gop_id: 0,
        chunk_index: 0,
        pts_us: 0,
        duration_us: 0,
        payload_len: 0,
    };
    encode_frame(&hdr, &[])
}

pub fn encode_telemetry(tel: &MoqTelemetry) -> Result<Vec<u8>, ScError> {
    let mut payload = [0u8; 44];
    payload[0] = tel.fsm_state;
    payload[4..8].copy_from_slice(&tel.live_gops.to_be_bytes());
    payload[8..16].copy_from_slice(&tel.dropped_b_frames.to_be_bytes());
    payload[16..24].copy_from_slice(&tel.dropped_p_frames.to_be_bytes());
    payload[24..32].copy_from_slice(&tel.dropped_audio_frames.to_be_bytes());
    payload[32..36].copy_from_slice(&tel.client_rtt_us.to_be_bytes());
    payload[36..44].copy_from_slice(&tel.audio_out_latency_us.to_be_bytes());
    let hdr = MoqObjectHeader {
        msg_type: MoqMsgType::Telemetry,
        track_mask: 0,
        frame_type: FrameType::Metadata as u8,
        flags: 0,
        gop_id: 0,
        chunk_index: 0,
        pts_us: 0,
        duration_us: 0,
        payload_len: 44,
    };
    encode_frame(&hdr, &payload)
}

pub fn decode_telemetry(payload: &[u8]) -> Result<MoqTelemetry, ScError> {
    if payload.len() != 44 {
        return Err(ScError::InvalidArg);
    }
    Ok(MoqTelemetry {
        fsm_state: payload[0],
        live_gops: u32::from_be_bytes(payload[4..8].try_into().unwrap()),
        dropped_b_frames: u64::from_be_bytes(payload[8..16].try_into().unwrap()),
        dropped_p_frames: u64::from_be_bytes(payload[16..24].try_into().unwrap()),
        dropped_audio_frames: u64::from_be_bytes(payload[24..32].try_into().unwrap()),
        client_rtt_us: u32::from_be_bytes(payload[32..36].try_into().unwrap()),
        audio_out_latency_us: i64::from_be_bytes(payload[36..44].try_into().unwrap()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_the_bitwise_definition_on_every_path() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        let data: Vec<u8> = (0..300u32).map(|i| (i * 167 + 13) as u8).collect();
        for start in 0..9 {
            for end in start..data.len() {
                let d = &data[start..end];
                let want = !d.iter().fold(!0u32, |c, &b| {
                    (0..8).fold(c ^ u32::from(b), |c, _| (c >> 1) ^ if c & 1 != 0 { 0x82F6_3B78 } else { 0 })
                });
                assert_eq!(crc32c(d), want);
                assert_eq!(!crc32c_table(!0, d), want);
            }
        }
    }
}
