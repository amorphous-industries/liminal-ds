use std::io::{Read, Write};

use bytes::Bytes;

use crate::error::LiminalDsError;
use crate::metadata::JsonCompression;

/// Compress serialized JSON bytes with the given codec.
///
/// Takes ownership of the input `Vec` so the `None` case can wrap it as
/// `Bytes` without copying.
pub fn compress(data: Vec<u8>, compression: JsonCompression) -> Result<Bytes, LiminalDsError> {
    match compression {
        JsonCompression::None => Ok(Bytes::from(data)),
        JsonCompression::Lz4 => {
            let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
            encoder.write_all(&data).map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 compress: {e}"))
            })?;
            let buf = encoder.finish().map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 compress finish: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
        JsonCompression::Zstd => {
            // Level 0 = zstd default (level 3): good speed/ratio tradeoff.
            let buf = zstd::encode_all(data.as_slice(), 0).map_err(|e| {
                LiminalDsError::Serialization(format!("zstd compress: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
    }
}

/// Decompress stored bytes back to serialized JSON.
///
/// Takes ownership of the input `Bytes` so the `None` case can return it
/// without copying.
pub fn decompress(data: Bytes, compression: JsonCompression) -> Result<Bytes, LiminalDsError> {
    match compression {
        JsonCompression::None => Ok(data),
        JsonCompression::Lz4 => {
            let mut decoder = lz4_flex::frame::FrameDecoder::new(data.as_ref());
            let mut buf = Vec::new();
            decoder.read_to_end(&mut buf).map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 decompress: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
        JsonCompression::Zstd => {
            let buf = zstd::decode_all(data.as_ref()).map_err(|e| {
                LiminalDsError::Serialization(format!("zstd decompress: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn none_is_passthrough() {
        let data = b"hello world".to_vec();
        let compressed = compress(data.clone(), JsonCompression::None).unwrap();
        assert_eq!(&compressed[..], &data[..]);
        let decompressed = decompress(compressed, JsonCompression::None).unwrap();
        assert_eq!(&decompressed[..], &data[..]);
    }

    #[test]
    fn lz4_round_trip() {
        let data = br#"{"key": "value", "numbers": [1,2,3,4,5]}"#.to_vec();
        let compressed = compress(data.clone(), JsonCompression::Lz4).unwrap();
        let decompressed = decompress(compressed, JsonCompression::Lz4).unwrap();
        assert_eq!(&decompressed[..], &data[..]);
    }

    #[test]
    fn zstd_round_trip() {
        let data = br#"{"key": "value", "numbers": [1,2,3,4,5]}"#.to_vec();
        let compressed = compress(data.clone(), JsonCompression::Zstd).unwrap();
        let decompressed = decompress(compressed, JsonCompression::Zstd).unwrap();
        assert_eq!(&decompressed[..], &data[..]);
    }

    #[test]
    fn lz4_empty_input() {
        let compressed = compress(vec![], JsonCompression::Lz4).unwrap();
        let decompressed = decompress(compressed, JsonCompression::Lz4).unwrap();
        assert_eq!(&decompressed[..], b"");
    }

    #[test]
    fn zstd_empty_input() {
        let compressed = compress(vec![], JsonCompression::Zstd).unwrap();
        let decompressed = decompress(compressed, JsonCompression::Zstd).unwrap();
        assert_eq!(&decompressed[..], b"");
    }

    #[test]
    fn lz4_compresses_repetitive_data() {
        let data = r#"{"text": ""#.to_string() + &"a".repeat(10_000) + r#""}"#;
        let compressed = compress(data.as_bytes().to_vec(), JsonCompression::Lz4).unwrap();
        assert!(compressed.len() < data.len());
    }

    #[test]
    fn zstd_compresses_repetitive_data() {
        let data = r#"{"text": ""#.to_string() + &"a".repeat(10_000) + r#""}"#;
        let compressed = compress(data.as_bytes().to_vec(), JsonCompression::Zstd).unwrap();
        assert!(compressed.len() < data.len());
    }
}
