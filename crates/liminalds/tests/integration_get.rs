use std::sync::Arc;

use arrow::array::{Int32Array, StringArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use liminalds::{ArrowCompression, ContentType, LiminalDsError, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

#[tokio::test]
#[ignore]
async fn test_get_latest() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "data/sensor",
            Bytes::from_static(b"v1"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    // Small sleep so the second put gets a strictly later LdsTimestamp.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    store
        .put(
            "data/sensor",
            Bytes::from_static(b"v2"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    let (data, _meta, _layer_idx) = store
        .get("data/sensor", None)
        .await
        .expect("get should succeed");
    assert_eq!(data.as_ref(), b"v2", "latest version should be v2");
}

#[tokio::test]
#[ignore]
async fn test_get_specific_version() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let first_meta = store
        .put(
            "readings/temp",
            Bytes::from_static(b"first"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    store
        .put(
            "readings/temp",
            Bytes::from_static(b"second"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    let (data, _meta, _layer_idx) = store
        .get("readings/temp", Some(&first_meta.version))
        .await
        .expect("get specific version should succeed");
    assert_eq!(data.as_ref(), b"first", "specific version should return first data");
}

#[tokio::test]
#[ignore]
async fn test_get_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.get("nonexistent/item", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_get_respects_deletion() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "sensor",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("sensor").await.expect("delete should succeed");

    let result = store.get("sensor", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion, got: {:?}",
        result
    );
}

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

#[tokio::test]
#[ignore]
async fn test_get_arrow_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    store
        .put_arrow("arrow/data", &batch, ArrowCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_arrow should succeed");

    let (retrieved, meta, _layer_idx) = store
        .get_arrow("arrow/data", None)
        .await
        .expect("get_arrow should succeed");

    assert_eq!(retrieved, batch, "round-tripped RecordBatch should be identical");
    assert!(matches!(meta.content_type, ContentType::Arrow { .. }));
}

#[tokio::test]
#[ignore]
async fn test_get_arrow_on_non_arrow_item() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "json/item",
            Bytes::from_static(b"{}"),
            ContentType::Json,
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let result = store.get_arrow("json/item", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::UnsupportedContentType { .. })),
        "expected UnsupportedContentType error, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_get_raw_feather_bytes() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    store
        .put_arrow("arrow/raw", &batch, ArrowCompression::None, serde_json::Value::Null)
        .await
        .expect("put_arrow should succeed");

    // Fetch raw bytes via get() and decode manually
    let (data, _meta, _layer_idx) = store.get("arrow/raw", None).await.expect("get should succeed");
    let decoded = liminalds::arrow::decode(&data).expect("manual decode should succeed");
    assert_eq!(decoded, batch);
}

#[tokio::test]
#[ignore]
async fn test_get_metadata_fields_match_put() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let put_meta = store
        .put(
            "meta/item",
            Bytes::from_static(b"payload"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::json!({"source": "test"}),
        )
        .await
        .expect("put should succeed");

    let (meta, layer_idx) = store
        .get_metadata("meta/item", None)
        .await
        .expect("get_metadata should succeed");

    assert_eq!(meta.name, put_meta.name);
    assert_eq!(meta.version, put_meta.version);
    assert_eq!(meta.size, put_meta.size);
    assert_eq!(meta.id, put_meta.id);
    assert_eq!(meta.content_type, put_meta.content_type);
    assert_eq!(meta.user_metadata, put_meta.user_metadata);
    assert_eq!(layer_idx, 0);
}

#[tokio::test]
#[ignore]
async fn test_get_metadata_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.get_metadata("nonexistent/item", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_get_metadata_respects_deletion() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "sensor",
            Bytes::from_static(b"data"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("sensor").await.expect("delete should succeed");

    let result = store.get_metadata("sensor", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion, got: {:?}",
        result
    );
}
