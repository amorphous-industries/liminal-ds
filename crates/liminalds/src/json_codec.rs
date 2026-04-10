use std::io::{Read, Write};

use bytes::Bytes;

use crate::error::LiminalDsError;
use crate::metadata::JsonCompression;

/// Compress serialized JSON bytes with the given codec.
pub fn compress(data: &[u8], compression: JsonCompression) -> Result<Bytes, LiminalDsError> {
    match compression {
        JsonCompression::None => Ok(Bytes::copy_from_slice(data)),
        JsonCompression::Lz4 => {
            let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
            encoder.write_all(data).map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 compress: {e}"))
            })?;
            let buf = encoder.finish().map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 compress finish: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
        JsonCompression::Zstd => {
            let buf = zstd::encode_all(data, 0).map_err(|e| {
                LiminalDsError::Serialization(format!("zstd compress: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
    }
}

/// Decompress stored bytes back to serialized JSON.
pub fn decompress(data: &[u8], compression: JsonCompression) -> Result<Bytes, LiminalDsError> {
    match compression {
        JsonCompression::None => Ok(Bytes::copy_from_slice(data)),
        JsonCompression::Lz4 => {
            let mut decoder = lz4_flex::frame::FrameDecoder::new(data);
            let mut buf = Vec::new();
            decoder.read_to_end(&mut buf).map_err(|e| {
                LiminalDsError::Serialization(format!("lz4 decompress: {e}"))
            })?;
            Ok(Bytes::from(buf))
        }
        JsonCompression::Zstd => {
            let buf = zstd::decode_all(data).map_err(|e| {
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
        let data = b"hello world";
        let compressed = compress(data, JsonCompression::None).unwrap();
        assert_eq!(&compressed[..], data);
        let decompressed = decompress(&compressed, JsonCompression::None).unwrap();
        assert_eq!(&decompressed[..], data);
    }

    #[test]
    fn lz4_round_trip() {
        let data = br#"{"key": "value", "numbers": [1,2,3,4,5]}"#;
        let compressed = compress(data, JsonCompression::Lz4).unwrap();
        let decompressed = decompress(&compressed, JsonCompression::Lz4).unwrap();
        assert_eq!(&decompressed[..], data);
    }

    #[test]
    fn zstd_round_trip() {
        let data = br#"{"key": "value", "numbers": [1,2,3,4,5]}"#;
        let compressed = compress(data, JsonCompression::Zstd).unwrap();
        let decompressed = decompress(&compressed, JsonCompression::Zstd).unwrap();
        assert_eq!(&decompressed[..], data);
    }

    #[test]
    fn lz4_empty_input() {
        let compressed = compress(b"", JsonCompression::Lz4).unwrap();
        let decompressed = decompress(&compressed, JsonCompression::Lz4).unwrap();
        assert_eq!(&decompressed[..], b"");
    }

    #[test]
    fn zstd_empty_input() {
        let compressed = compress(b"", JsonCompression::Zstd).unwrap();
        let decompressed = decompress(&compressed, JsonCompression::Zstd).unwrap();
        assert_eq!(&decompressed[..], b"");
    }

    #[test]
    fn lz4_compresses_repetitive_data() {
        let data = r#"{"text": ""#.to_string() + &"a".repeat(10_000) + r#""}"#;
        let compressed = compress(data.as_bytes(), JsonCompression::Lz4).unwrap();
        assert!(compressed.len() < data.len());
    }

    #[test]
    fn zstd_compresses_repetitive_data() {
        let data = r#"{"text": ""#.to_string() + &"a".repeat(10_000) + r#""}"#;
        let compressed = compress(data.as_bytes(), JsonCompression::Zstd).unwrap();
        assert!(compressed.len() < data.len());
    }
}
