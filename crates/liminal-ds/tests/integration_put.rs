mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, StringArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use liminal_ds::{FeatherCompression, JsonCompression, ContentType, LiminalDsError, LiminalDS, SystemMetadata};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

/// Build a per-test isolated store root to avoid cross-test interference.
fn test_root() -> String {
    common::init_tracing();
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

/// Fetch raw bytes from S3 using a fresh client (bypasses LiminalDS internals).
async fn fetch_s3_bytes(bucket: &str, key: &str) -> Bytes {
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
    let client = aws_sdk_s3::Client::new(&config);
    let resp = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .expect("get_object should succeed");
    resp.body
        .collect()
        .await
        .expect("reading body should succeed")
        .into_bytes()
}

/// Check that an object exists in S3 (HEAD request).
async fn s3_object_exists(bucket: &str, key: &str) -> bool {
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
    let client = aws_sdk_s3::Client::new(&config);
    client
        .head_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .is_ok()
}

// ---------------------------------------------------------------------------
// Helpers to compute the keys that `put` would write, mirroring object_key.rs
// ---------------------------------------------------------------------------

fn data_key(id: &Uuid) -> String {
    format!("data/{}", id.as_simple())
}

fn object_key(name: &str, version: &str, id: &Uuid) -> String {
    format!("objects/{name}.{version}.{}", id.as_simple())
}

fn metadata_key(id: &Uuid) -> String {
    format!("metadata/{}", id.as_simple())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_put_binary() {
    let root = test_root();
    // Extract the prefix from "s3://test-liminal-ds/{uuid}" -> "{uuid}" (owned so root can move).
    let prefix = root.strip_prefix(&format!("s3://{}/", TEST_BUCKET)).unwrap().to_string();

    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let data = Bytes::from_static(b"hello world");
    let meta = store
        .put(
            "my/item",
            data.clone(),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    // Check returned metadata fields.
    assert_eq!(meta.name, "my/item");
    assert_eq!(meta.size, 11);
    assert_eq!(
        meta.content_type,
        ContentType::Binary {
            mime_type: "application/octet-stream".into()
        }
    );
    assert_eq!(meta.metadata_version, 1);

    // Verify data blob content.
    let data_s3_key = format!("{}/{}", prefix, data_key(&meta.id));
    let fetched_data = fetch_s3_bytes(TEST_BUCKET, &data_s3_key).await;
    assert_eq!(fetched_data, data);

    // Verify the object index key exists and is 0-size.
    let version_str = meta.version.to_string();
    let obj_s3_key = format!("{}/{}", prefix, object_key("my/item", &version_str, &meta.id));
    let obj_bytes = fetch_s3_bytes(TEST_BUCKET, &obj_s3_key).await;
    assert!(obj_bytes.is_empty(), "object index key should be 0-size");

    // Verify metadata blob exists at metadata/{id} and deserialises correctly.
    let meta_s3_key = format!("{}/{}", prefix, metadata_key(&meta.id));
    let meta_bytes = fetch_s3_bytes(TEST_BUCKET, &meta_s3_key).await;
    let parsed: SystemMetadata =
        serde_json::from_slice(&meta_bytes).expect("metadata key should be valid JSON metadata");
    assert_eq!(parsed.id, meta.id);
    assert_eq!(parsed.name, meta.name);
    assert_eq!(parsed.size, meta.size);
}

#[tokio::test]
#[ignore]
async fn test_put_json() {
    let root = test_root();
    let prefix = root.strip_prefix(&format!("s3://{}/", TEST_BUCKET)).unwrap().to_string();

    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let data = Bytes::from_static(b"{\"foo\":\"bar\"}");
    let meta = store
        .put(
            "events/click",
            data,
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({"source": "test"}),
        )
        .await
        .expect("put should succeed");

    assert_eq!(meta.name, "events/click");
    assert_eq!(meta.content_type, ContentType::Json { compression: JsonCompression::None });

    // Verify the object index key exists.
    let version_str = meta.version.to_string();
    let obj_s3_key = format!("{}/{}", prefix, object_key("events/click", &version_str, &meta.id));
    assert!(
        s3_object_exists(TEST_BUCKET, &obj_s3_key).await,
        "object index key should exist in S3"
    );
}

#[tokio::test]
#[ignore]
async fn test_put_invalid_name() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store
        .put(
            "invalid.LDS.name",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await;

    assert!(
        matches!(result, Err(LiminalDsError::InvalidItemName { .. })),
        "expected InvalidItemName error, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_put_writes_in_order() {
    let root = test_root();
    let prefix = root.strip_prefix(&format!("s3://{}/", TEST_BUCKET)).unwrap().to_string();

    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let meta = store
        .put(
            "order/check",
            Bytes::from_static(b"payload"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let version_str = meta.version.to_string();

    // All three keys must exist after a successful put.
    let data_s3_key = format!("{}/{}", prefix, data_key(&meta.id));
    let meta_s3_key = format!("{}/{}", prefix, metadata_key(&meta.id));
    let obj_s3_key = format!("{}/{}", prefix, object_key("order/check", &version_str, &meta.id));

    assert!(
        s3_object_exists(TEST_BUCKET, &data_s3_key).await,
        "data/ key should exist"
    );
    assert!(
        s3_object_exists(TEST_BUCKET, &meta_s3_key).await,
        "metadata/ key should exist"
    );
    assert!(
        s3_object_exists(TEST_BUCKET, &obj_s3_key).await,
        "objects/ key should exist"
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
async fn test_put_feather() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    let meta = store
        .put_feather("feather/test", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    assert_eq!(meta.name, "feather/test");
    assert!(
        matches!(meta.content_type, ContentType::Feather { compression: FeatherCompression::Lz4 }),
        "expected Feather content type with Lz4 compression, got: {:?}",
        meta.content_type
    );
    assert!(meta.size > 0, "data size should be > 0");
}

#[tokio::test]
#[ignore]
async fn test_put_dotted_name() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let data = Bytes::from_static(b"model weights");
    let meta = store
        .put(
            "models/classifier.json",
            data.clone(),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put with dotted name should succeed");

    assert_eq!(meta.name, "models/classifier.json");

    let (fetched, _meta, _layer_idx) = store
        .get("models/classifier.json", None)
        .await
        .expect("get with dotted name should succeed");
    assert_eq!(fetched.as_ref(), b"model weights");
}
