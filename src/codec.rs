use crate::types::Record;
use bytes::{Buf, BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::io;
use tokio_util::codec::{Decoder, Encoder};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LivenFrame {
    Query(String),
    Records(Vec<Record>),
    Connect {
        client_id: String,
        #[serde(default)]
        protocol_version: Option<u8>,
    },
    Ok,
    Err(String),
    Vector(Vec<i8>),
}

/// Default cap on one decoded frame (64 MiB). The server applies
/// `server.max_frame_mb`; clients use [`CLIENT_MAX_FRAME_LEN`].
pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;
/// Cap on one frame a client decodes (server responses can be large scans).
pub const CLIENT_MAX_FRAME_LEN: usize = 1024 * 1024 * 1024;

/// Version byte every current encoder writes.
const PROTOCOL_V1: u8 = 0x01;

pub struct LivenCodec {
    pub is_client: bool,
    max_frame_len: usize,
}

impl Default for LivenCodec {
    fn default() -> Self {
        Self::new(false)
    }
}

impl LivenCodec {
    pub fn new(is_client: bool) -> Self {
        Self {
            is_client,
            max_frame_len: if is_client {
                CLIENT_MAX_FRAME_LEN
            } else {
                DEFAULT_MAX_FRAME_LEN
            },
        }
    }

    /// Reject any frame whose declared length exceeds `max` bytes, before
    /// buffering it.
    pub fn with_max_frame_len(mut self, max: usize) -> Self {
        self.max_frame_len = max.max(1);
        self
    }

    pub fn max_frame_len(&self) -> usize {
        self.max_frame_len
    }

    fn too_large(&self, len: usize) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "frame of {len} bytes exceeds the {} byte limit",
                self.max_frame_len
            ),
        )
    }
}

impl Decoder for LivenCodec {
    type Item = LivenFrame;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.is_empty() {
            return Ok(None);
        }

        // The first byte tells the versions apart:
        // - 0x01: v1, `[version=0x01][length: u32 BE][discriminator][payload]`.
        //   Every current encoder writes this.
        // - 0x00: legacy v0, `[length: u32 BE][discriminator][payload]` with a
        //   length below 16 MiB (its high byte is 0x00).
        // - anything else: not a frame this server understands (a v0 frame of
        //   16 MiB or more cannot be told apart from v1 and is not supported).
        let (header_len, len) = match src[0] {
            PROTOCOL_V1 => {
                if src.len() < 5 {
                    return Ok(None);
                }
                let mut len_bytes = [0u8; 4];
                len_bytes.copy_from_slice(&src[1..5]);
                (5usize, u32::from_be_bytes(len_bytes) as usize)
            }
            0x00 => {
                if src.len() < 4 {
                    return Ok(None);
                }
                let mut len_bytes = [0u8; 4];
                len_bytes.copy_from_slice(&src[..4]);
                (4usize, u32::from_be_bytes(len_bytes) as usize)
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown protocol version byte 0x{other:02x}"),
                ));
            }
        };

        // Check the declared length before reserving or buffering anything.
        if len > self.max_frame_len {
            return Err(self.too_large(len));
        }
        if src.len() < header_len + len {
            src.reserve(header_len + len - src.len());
            return Ok(None);
        }
        src.advance(header_len);
        let data = src.split_to(len);
        Self::decode_frame(data)
    }
}

impl LivenCodec {
    /// Decode the frame payload after the length/version header has been stripped.
    fn decode_frame(data: BytesMut) -> Result<Option<LivenFrame>, io::Error> {
        if data.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Empty TCP frame payload",
            ));
        }

        let discriminator = data[0];

        if discriminator == 0x03 {
            // Convert &[u8] to Vec<i8> safely.
            // `as i8` is a defined numeric cast in Rust for all u8 values —
            // the bit pattern is preserved exactly, which is all we need for
            // the vector frame payload. LLVM optimises this to a memcpy in
            // release builds.
            let vec_i8: Vec<i8> = data[1..].iter().map(|&b| b as i8).collect();
            Ok(Some(LivenFrame::Vector(vec_i8)))
        } else if discriminator == 0x02 {
            let frame: LivenFrame = rmp_serde::from_slice(&data[1..])
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            Ok(Some(frame))
        } else {
            // Robust fallback for backward compatibility with v0 frames
            // that do not carry a discriminator byte.
            match rmp_serde::from_slice::<LivenFrame>(&data) {
                Ok(frame) => Ok(Some(frame)),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unknown TCP frame discriminator: {}", discriminator),
                )),
            }
        }
    }
}

/// The length field is a u32: refuse a payload it cannot describe instead of
/// writing a truncated length.
fn check_encodable(payload_len: usize) -> io::Result<()> {
    if payload_len > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame payload of {payload_len} bytes does not fit the u32 length field"),
        ));
    }
    Ok(())
}

impl Encoder<LivenFrame> for LivenCodec {
    type Error = io::Error;

    fn encode(&mut self, item: LivenFrame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        // Frame format: [version: u8][length: u32][discriminator: u8][payload]
        // version byte is always 0x01 for current protocol.
        match item {
            LivenFrame::Vector(vec) => {
                // payload = discriminator byte (0x03) + one byte per element
                let payload_len = 1 + vec.len();
                check_encodable(payload_len)?;
                dst.reserve(5 + payload_len);
                dst.extend_from_slice(&[0x01]);
                dst.extend_from_slice(&(payload_len as u32).to_be_bytes());
                dst.extend_from_slice(&[0x03]);
                // Write directly into dst — no intermediate allocation.
                // dst is already reserved so each put_u8 is a bounds-checked
                // write into pre-allocated memory. `as u8` is a defined cast
                // that preserves the bit pattern exactly.
                for b in &vec {
                    dst.put_u8(*b as u8);
                }
            }
            other => {
                let start = dst.len();
                dst.reserve(6 + 256);
                // Version byte + payload length placeholder + discriminator.
                dst.extend_from_slice(&[0x01, 0, 0, 0, 0, 0x02]);
                let result = {
                    let mut writer = (&mut *dst).writer();
                    rmp_serde::encode::write(&mut writer, &other)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
                };
                if let Err(e) = result {
                    dst.truncate(start);
                    return Err(e);
                }
                let payload_len = dst.len() - start - 5;
                if let Err(e) = check_encodable(payload_len) {
                    dst.truncate(start);
                    return Err(e);
                }
                dst[start + 1..start + 5].copy_from_slice(&(payload_len as u32).to_be_bytes());
            }
        }
        Ok(())
    }
}

impl Encoder<Vec<Record>> for LivenCodec {
    type Error = io::Error;

    fn encode(&mut self, item: Vec<Record>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.encode(LivenFrame::Records(item), dst)
    }
}

impl Encoder<String> for LivenCodec {
    type Error = io::Error;

    fn encode(&mut self, item: String, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.encode(LivenFrame::Query(item), dst)
    }
}

impl Encoder<&str> for LivenCodec {
    type Error = io::Error;

    fn encode(&mut self, item: &str, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.encode(LivenFrame::Query(item.to_string()), dst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DataValue;

    #[test]
    fn serde_frames_match_the_legacy_messagepack_wire_format() {
        let record = Record {
            sequence_id: 7,
            timestamp: 123456789,
            type_tag: 5,
            flags: 1,
            namespace: Vec::new(),
            stream_name: "bench".to_string(),
            key: crate::storage::key::StreamKey::from_str("k1").unwrap(),
            value: DataValue::String("value".to_string()),
        };
        let frames = vec![
            LivenFrame::Query("status()".to_string()),
            LivenFrame::Records(vec![record]),
            LivenFrame::Connect {
                client_id: "client-1".to_string(),
                protocol_version: Some(1),
            },
            LivenFrame::Ok,
            LivenFrame::Err("boom".to_string()),
        ];
        let mut codec = LivenCodec::default();
        let mut expected_all = Vec::new();
        let mut actual_all = BytesMut::new();
        for frame in frames {
            let payload = rmp_serde::to_vec(&frame).unwrap();
            let mut expected = Vec::new();
            expected.push(PROTOCOL_V1);
            expected.extend_from_slice(&((payload.len() + 1) as u32).to_be_bytes());
            expected.push(0x02);
            expected.extend_from_slice(&payload);

            let mut buf = BytesMut::new();
            codec.encode(frame.clone(), &mut buf).unwrap();
            assert_eq!(&buf[..], &expected[..]);
            codec.encode(frame, &mut actual_all).unwrap();
            expected_all.extend_from_slice(&expected);
        }
        // Multiple frames appended to one buffer keep prior frames intact.
        assert_eq!(&actual_all[..], &expected_all[..]);
        let mut decoded = bytes::BytesMut::from(&actual_all[..]);
        let mut decoded_frames = Vec::new();
        let mut decoder = LivenCodec::default();
        while !decoded.is_empty() {
            let frame = decoder.decode(&mut decoded).unwrap().unwrap();
            if let LivenFrame::Connect {
                client_id,
                protocol_version,
            } = &frame
            {
                assert_eq!(client_id, "client-1");
                assert_eq!(*protocol_version, Some(1));
                decoded_frames.push("connect".to_string());
                continue;
            }
            decoded_frames.push(format!("{frame:?}"));
        }
        assert_eq!(decoded_frames.len(), 5);
    }
}
