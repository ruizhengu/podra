use podra_core::PodraError;

/// H.264 NALU type: Sequence Parameter Set (SPS).
pub const NALU_TYPE_SPS: u8 = 7;
/// H.264 NALU type: Picture Parameter Set (PPS).
pub const NALU_TYPE_PPS: u8 = 8;
/// H.264 NALU type: Instantaneous Decoder Refresh (IDR) keyframe slice.
pub const NALU_TYPE_IDR: u8 = 5;

const PACKET_FLAG_CONFIG: u64 = 1 << 63;
const PACKET_FLAG_KEYFRAME: u64 = 1 << 62;
const PACKET_PTS_MASK: u64 = (1 << 62) - 1;

/// Initial 12-byte video stream header emitted by `scrcpy-server` v3.1 (`[codec:4][w:4][h:4]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrcpyVideoHeader {
    pub codec_id: [u8; 4],
    pub width: u32,
    pub height: u32,
}

/// Per-packet 12-byte framing header emitted by `scrcpy-server` when `send_frame_meta=true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrcpyPacketHeader {
    pub is_config: bool,
    pub is_keyframe: bool,
    pub pts: u64,
    pub packet_size: u32,
}

/// Parses and validates the 12-byte `scrcpy` v3.1 video stream header.
pub fn parse_scrcpy_video_header(buf: [u8; 12]) -> Result<ScrcpyVideoHeader, PodraError> {
    let codec_id = [buf[0], buf[1], buf[2], buf[3]];
    if &codec_id != b"h264" {
        return Err(PodraError::Protocol {
            message: format!(
                "unsupported scrcpy video codec {:?} (expected h264)",
                String::from_utf8_lossy(&codec_id)
            ),
        });
    }
    let width = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let height = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
    if width == 0 || height == 0 {
        return Err(PodraError::Protocol {
            message: format!("invalid scrcpy video dimensions {width}x{height}"),
        });
    }
    Ok(ScrcpyVideoHeader {
        codec_id,
        width,
        height,
    })
}

/// Parses the 12-byte `scrcpy` v3.1 per-packet header (`[pts_flags:8][packet_size:4]`).
#[must_use]
pub fn parse_scrcpy_packet_header(buf: [u8; 12]) -> ScrcpyPacketHeader {
    let pts_flags = u64::from_be_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]);
    let packet_size = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
    ScrcpyPacketHeader {
        is_config: (pts_flags & PACKET_FLAG_CONFIG) != 0,
        is_keyframe: (pts_flags & PACKET_FLAG_KEYFRAME) != 0,
        pts: pts_flags & PACKET_PTS_MASK,
        packet_size,
    }
}

/// Returns the 5-bit H.264 NALU type (`nalu[0] & 0x1F`), or `None` if empty.
#[must_use]
pub fn nalu_type(nalu: &[u8]) -> Option<u8> {
    nalu.first().map(|b| b & 0x1F)
}

/// Splits an H.264 Annex-B byte stream (3-byte `00 00 01` or 4-byte `00 00 00 01` start codes)
/// into individual raw NALUs with start codes stripped.
#[must_use]
pub fn split_annex_b_nalus(data: &[u8]) -> Vec<&[u8]> {
    let mut nalus = Vec::new();
    let len = data.len();
    let mut i = 0;
    let mut current_start: Option<usize> = None;

    while i < len {
        let sc_len = if i + 4 <= len
            && data[i] == 0
            && data[i + 1] == 0
            && data[i + 2] == 0
            && data[i + 3] == 1
        {
            4
        } else if i + 3 <= len && data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 1 {
            3
        } else {
            0
        };

        if sc_len > 0 {
            if let Some(start) = current_start
                && start < i
            {
                nalus.push(&data[start..i]);
            }
            i += sc_len;
            current_start = Some(i);
        } else {
            i += 1;
        }
    }

    if let Some(start) = current_start
        && start < len
    {
        nalus.push(&data[start..len]);
    }
    nalus
}

/// Encodes raw H.264 NALUs into 4-byte big-endian length-prefixed AVCC format required by
/// Apple VideoToolbox (`CMBlockBuffer` / `VTDecompressionSession`).
#[must_use]
pub fn nalus_to_avcc(nalus: &[&[u8]]) -> Vec<u8> {
    let total: usize = nalus.iter().map(|n| 4 + n.len()).sum();
    let mut out = Vec::with_capacity(total);
    for nalu in nalus {
        let Ok(nlen) = u32::try_from(nalu.len()) else {
            continue;
        };
        if nlen == 0 {
            continue;
        }
        out.extend_from_slice(&nlen.to_be_bytes());
        out.extend_from_slice(nalu);
    }
    out
}
