use std::io::Cursor;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use arrow::ipc::CompressionType;
use bytes::Bytes;

use crate::error::LiminalDsError;
use crate::metadata::FeatherCompression;

impl FeatherCompression {
    /// Map to `arrow::ipc::CompressionType`.
    fn to_ipc(self) -> Option<CompressionType> {
        match self {
            FeatherCompression::Lz4 => Some(CompressionType::LZ4_FRAME),
            FeatherCompression::Zstd => Some(CompressionType::ZSTD),
            FeatherCompression::None => None,
        }
    }
}

/// Serialize multiple RecordBatches to Feather v2 (Arrow IPC file format) bytes.
///
/// Each batch is written sequentially — no concatenation or copying is needed.
/// The `schema` argument carries top-level metadata (e.g. pandas index info)
/// which individual batches may not preserve.
pub fn encode_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    compression: FeatherCompression,
) -> Result<Bytes, LiminalDsError> {
    let mut buf = Vec::new();
    let options = match compression.to_ipc() {
        Some(codec) => IpcWriteOptions::default()
            .try_with_compression(Some(codec))
            .map_err(|e| LiminalDsError::Arrow(e.to_string()))?,
        None => IpcWriteOptions::default(),
    };
    let mut writer = FileWriter::try_new_with_options(&mut buf, schema, options)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(Bytes::from(buf))
}

/// Serialize a single RecordBatch to Feather v2 (Arrow IPC file format) bytes.
pub fn encode(batch: &RecordBatch, compression: FeatherCompression) -> Result<Bytes, LiminalDsError> {
    encode_batches(batch.schema_ref(), std::slice::from_ref(batch), compression)
}

/// Deserialize Feather v2 bytes to a single RecordBatch.
///
/// If the file contains multiple record batches, they are concatenated
/// into a single batch via `arrow::compute::concat_batches`.
pub fn decode(bytes: &[u8]) -> Result<RecordBatch, LiminalDsError> {
    let cursor = Cursor::new(bytes);
    let reader = FileReader::try_new(cursor, None)?;
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    if batches.is_empty() {
        return Err(LiminalDsError::Arrow(
            "Feather file contains no record batches".into(),
        ));
    }
    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }
    arrow::compute::concat_batches(&schema, &batches)
        .map_err(|e| LiminalDsError::Arrow(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn sample_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob"), None])),
            ],
        )
        .unwrap()
    }

    fn empty_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )
        .unwrap()
    }

    #[test]
    fn encode_decode_round_trip() {
        let batch = sample_batch();
        // Use default compression (Lz4) for the general round-trip test.
        let bytes = encode(&batch, FeatherCompression::default()).expect("encode");
        let decoded = decode(&bytes).expect("decode");
        assert_eq!(batch, decoded);
    }

    #[test]
    fn encode_decode_lz4() {
        let batch = sample_batch();
        let bytes = encode(&batch, FeatherCompression::Lz4).expect("encode lz4");
        let decoded = decode(&bytes).expect("decode lz4");
        assert_eq!(batch, decoded);
    }

    #[test]
    fn encode_decode_zstd() {
        let batch = sample_batch();
        let bytes = encode(&batch, FeatherCompression::Zstd).expect("encode zstd");
        let decoded = decode(&bytes).expect("decode zstd");
        assert_eq!(batch, decoded);
    }

    #[test]
    fn encode_decode_none() {
        let batch = sample_batch();
        let bytes = encode(&batch, FeatherCompression::None).expect("encode none");
        let decoded = decode(&bytes).expect("decode none");
        assert_eq!(batch, decoded);
    }

    #[test]
    fn decode_rejects_garbage() {
        let result = decode(b"this is not a feather file");
        assert!(
            matches!(result, Err(LiminalDsError::Arrow(_))),
            "expected Arrow error, got: {:?}",
            result
        );
    }

    #[test]
    fn decode_empty_batch() {
        let batch = empty_batch();
        let bytes = encode(&batch, FeatherCompression::None).expect("encode empty");
        let decoded = decode(&bytes).expect("decode empty");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(decoded.num_rows(), 0);
        assert_eq!(batch.schema(), decoded.schema());
    }

    #[test]
    fn encode_batches_multi_batch_round_trip() {
        use std::collections::HashMap;

        // Build a schema with custom metadata
        let mut meta = HashMap::new();
        meta.insert("pandas".to_string(), "{\"index_columns\":[\"id\"]}".to_string());
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, true),
            ])
            .with_metadata(meta),
        );

        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])),
            ],
        )
        .unwrap();

        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();

        let bytes =
            encode_batches(&schema, &[batch1.clone(), batch2.clone()], FeatherCompression::Lz4)
                .expect("encode_batches");
        let decoded = decode(&bytes).expect("decode");

        // Should contain all 3 rows concatenated
        assert_eq!(decoded.num_rows(), 3);
        // Schema metadata must survive the round-trip
        assert_eq!(decoded.schema().metadata(), schema.metadata());
    }
}
