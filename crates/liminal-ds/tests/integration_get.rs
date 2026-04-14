mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, StringArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use liminal_ds::{FeatherCompression, JsonCompression, ContentType, LiminalDsError, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    common::init_tracing();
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
async fn test_get_dotted_name() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "config.yaml",
            Bytes::from_static(b"key: value"),
            ContentType::Binary {
                mime_type: "text/yaml".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let (data, meta, _layer_idx) = store
        .get("config.yaml", None)
        .await
        .expect("get with dotted name should succeed");
    assert_eq!(data.as_ref(), b"key: value");
    assert_eq!(meta.name, "config.yaml");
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

// ---------------------------------------------------------------------------
// *_by_id methods
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_get_metadata_by_id() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let put_meta = store
        .put(
            "meta/byid",
            Bytes::from_static(b"payload"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::json!({"source": "test"}),
        )
        .await
        .expect("put should succeed");

    let (meta, layer_idx) = store
        .get_metadata_by_id(&put_meta.id)
        .await
        .expect("get_metadata_by_id should succeed");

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
async fn test_get_by_id_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let put_meta = store
        .put(
            "data/byid",
            Bytes::from_static(b"hello by id"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let (data, meta, _layer_idx) = store
        .get_by_id(&put_meta.id)
        .await
        .expect("get_by_id should succeed");
    assert_eq!(data.as_ref(), b"hello by id");
    assert_eq!(meta.name, "data/byid");
    assert_eq!(meta.id, put_meta.id);
    assert_eq!(meta.version, put_meta.version);
}

#[tokio::test]
#[ignore]
async fn test_get_by_id_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.get_by_id(&Uuid::new_v4()).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_get_feather_by_id_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    let put_meta = store
        .put_feather("feather/byid", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    let (retrieved, meta, _layer_idx) = store
        .get_feather_by_id(&put_meta.id)
        .await
        .expect("get_feather_by_id should succeed");

    assert_eq!(retrieved, batch);
    assert!(matches!(meta.content_type, ContentType::Feather { .. }));
    assert_eq!(meta.id, put_meta.id);
}

#[tokio::test]
#[ignore]
async fn test_get_json_by_id_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let value = serde_json::json!({"key": "value", "num": 42});
    let put_meta = store
        .put_json("json/byid", &value, JsonCompression::None, serde_json::Value::Null)
        .await
        .expect("put_json should succeed");

    let (retrieved, meta, _layer_idx) = store
        .get_json_by_id(&put_meta.id)
        .await
        .expect("get_json_by_id should succeed");

    assert_eq!(retrieved, value);
    assert!(matches!(meta.content_type, ContentType::Json { .. }));
    assert_eq!(meta.id, put_meta.id);
}

#[tokio::test]
#[ignore]
async fn test_get_by_id_respects_deletion() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let put_meta = store
        .put(
            "byid/deleted",
            Bytes::from_static(b"gone"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("byid/deleted").await.expect("delete should succeed");

    let result = store.get_by_id(&put_meta.id).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion, got: {:?}",
        result
    );

    let result = store.get_metadata_by_id(&put_meta.id).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound from get_metadata_by_id after deletion, got: {:?}",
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
async fn test_get_feather_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    store
        .put_feather("feather/data", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    let (retrieved, meta, _layer_idx) = store
        .get_feather("feather/data", None)
        .await
        .expect("get_feather should succeed");

    assert_eq!(retrieved, batch, "round-tripped RecordBatch should be identical");
    assert!(matches!(meta.content_type, ContentType::Feather { .. }));
}

#[tokio::test]
#[ignore]
async fn test_get_feather_on_non_feather_item() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "json/item",
            Bytes::from_static(b"{}"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let result = store.get_feather("json/item", None).await;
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
        .put_feather("feather/raw", &batch, FeatherCompression::None, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    // Fetch raw bytes via get() and decode manually
    let (data, _meta, _layer_idx) = store.get("feather/raw", None).await.expect("get should succeed");
    let decoded = liminal_ds::feather::decode(&data).expect("manual decode should succeed");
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

// ---------------------------------------------------------------------------
// batch_get_metadata
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_all_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let meta_a = store
        .put(
            "batch/a",
            Bytes::from_static(b"aaa"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::json!({"key": "a"}),
        )
        .await
        .expect("put a should succeed");

    let meta_b = store
        .put(
            "batch/b",
            Bytes::from_static(b"bbb"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await
        .expect("put b should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("batch/a", None),
        ("batch/b", None),
    ];
    let results = store.batch_get_metadata(items, None).await;

    assert_eq!(results.len(), 2, "should have one result per input");

    let (got_a, _) = results[0].as_ref().expect("batch/a should succeed");
    assert_eq!(got_a.name, "batch/a");
    assert_eq!(got_a.version, meta_a.version);
    assert_eq!(got_a.user_metadata, serde_json::json!({"key": "a"}));

    let (got_b, _) = results[1].as_ref().expect("batch/b should succeed");
    assert_eq!(got_b.name, "batch/b");
    assert_eq!(got_b.version, meta_b.version);
    assert!(matches!(got_b.content_type, ContentType::Json { .. }));
}

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let meta = store
        .put(
            "batch/exists",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("batch/exists", None),
        ("batch/missing", None),
        ("batch/also-missing", None),
    ];
    let results = store.batch_get_metadata(items, None).await;

    assert_eq!(results.len(), 3);
    assert!(results[0].is_ok(), "existing item should succeed");
    assert_eq!(results[0].as_ref().unwrap().0.version, meta.version);
    assert!(
        matches!(results[1], Err(LiminalDsError::ItemNotFound { .. })),
        "missing item should be ItemNotFound, got: {:?}",
        results[1]
    );
    assert!(
        matches!(results[2], Err(LiminalDsError::ItemNotFound { .. })),
        "missing item should be ItemNotFound, got: {:?}",
        results[2]
    );
}

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_ordering_preserved() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    // Write N items; verify results come back in the same order as input.
    let n = 10usize;
    let mut expected_versions = Vec::new();
    for i in 0..n {
        let meta = store
            .put(
                &format!("batch/item{i:02}"),
                Bytes::from(format!("data-{i}")),
                ContentType::Binary { mime_type: "application/octet-stream".into() },
                serde_json::Value::Null,
            )
            .await
            .expect("put should succeed");
        expected_versions.push(meta.version);
    }

    let names: Vec<String> = (0..n).map(|i| format!("batch/item{i:02}")).collect();
    let items: Vec<(&str, Option<liminal_ds::LdsTimestamp>)> =
        names.iter().map(|name| (name.as_str(), None)).collect();

    let results = store.batch_get_metadata(&items, Some(4)).await;

    assert_eq!(results.len(), n);
    for (i, result) in results.iter().enumerate() {
        let (meta, _) = result.as_ref().expect("each item should be found");
        assert_eq!(meta.name, names[i], "name at position {i} should match");
        assert_eq!(meta.version, expected_versions[i], "version at position {i} should match");
    }
}

// ---------------------------------------------------------------------------
// batch_get_raw
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_all_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let meta_a = store
        .put(
            "raw/a",
            Bytes::from_static(b"alpha"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::json!({"key": "a"}),
        )
        .await
        .expect("put a should succeed");

    let meta_b = store
        .put(
            "raw/b",
            Bytes::from_static(b"beta"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await
        .expect("put b should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("raw/a", None),
        ("raw/b", None),
    ];
    let results = store.batch_get_raw(items, None).await;

    assert_eq!(results.len(), 2);

    let (data_a, meta_got_a, _) = results[0].as_ref().expect("raw/a should succeed");
    assert_eq!(data_a.as_ref(), b"alpha");
    assert_eq!(meta_got_a.name, "raw/a");
    assert_eq!(meta_got_a.version, meta_a.version);

    let (data_b, meta_got_b, _) = results[1].as_ref().expect("raw/b should succeed");
    assert_eq!(data_b.as_ref(), b"beta");
    assert_eq!(meta_got_b.name, "raw/b");
    assert_eq!(meta_got_b.version, meta_b.version);
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let meta = store
        .put(
            "raw/exists",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("raw/exists", None),
        ("raw/missing", None),
        ("raw/also-missing", None),
    ];
    let results = store.batch_get_raw(items, None).await;

    assert_eq!(results.len(), 3);
    let (data, got_meta, _) = results[0].as_ref().expect("existing item should succeed");
    assert_eq!(data.as_ref(), b"data");
    assert_eq!(got_meta.version, meta.version);

    assert!(
        matches!(results[1], Err(LiminalDsError::ItemNotFound { .. })),
        "missing item should be ItemNotFound, got: {:?}",
        results[1]
    );
    assert!(
        matches!(results[2], Err(LiminalDsError::ItemNotFound { .. })),
        "missing item should be ItemNotFound, got: {:?}",
        results[2]
    );
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_ordering_preserved() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let n = 10usize;
    let mut expected: Vec<(liminal_ds::LdsTimestamp, Vec<u8>)> = Vec::new();
    for i in 0..n {
        let payload = format!("payload-{i}").into_bytes();
        let meta = store
            .put(
                &format!("raw/item{i:02}"),
                Bytes::from(payload.clone()),
                ContentType::Binary { mime_type: "application/octet-stream".into() },
                serde_json::Value::Null,
            )
            .await
            .expect("put should succeed");
        expected.push((meta.version, payload));
    }

    let names: Vec<String> = (0..n).map(|i| format!("raw/item{i:02}")).collect();
    let items: Vec<(&str, Option<liminal_ds::LdsTimestamp>)> =
        names.iter().map(|name| (name.as_str(), None)).collect();

    let results = store.batch_get_raw(&items, Some(4)).await;

    assert_eq!(results.len(), n);
    for (i, result) in results.iter().enumerate() {
        let (data, meta, _) = result.as_ref().expect("each item should be found");
        assert_eq!(meta.name, names[i], "name at position {i} should match");
        assert_eq!(meta.version, expected[i].0, "version at position {i} should match");
        assert_eq!(data.as_ref(), expected[i].1, "data at position {i} should match");
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_versioned() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let v1 = store
        .put(
            "raw/versioned",
            Bytes::from_static(b"v1"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    store
        .put(
            "raw/versioned",
            Bytes::from_static(b"v2"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("raw/versioned", Some(v1.version)),
        ("raw/versioned", None),
    ];
    let results = store.batch_get_raw(items, None).await;

    assert_eq!(results.len(), 2);
    let (data_v1, meta_v1, _) = results[0].as_ref().expect("pinned v1 should succeed");
    assert_eq!(data_v1.as_ref(), b"v1");
    assert_eq!(meta_v1.version, v1.version);

    let (data_latest, meta_latest, _) = results[1].as_ref().expect("latest should succeed");
    assert_eq!(data_latest.as_ref(), b"v2");
    assert_ne!(meta_latest.version, v1.version);
}

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_versioned_uri() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let v1 = store
        .put(
            "batch/versioned",
            Bytes::from_static(b"v1"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    store
        .put(
            "batch/versioned",
            Bytes::from_static(b"v2"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    // Fetch both: pinned to v1, and latest (v2).
    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("batch/versioned", Some(v1.version)),
        ("batch/versioned", None),
    ];
    let results = store.batch_get_metadata(items, None).await;

    assert_eq!(results.len(), 2);
    let (got_v1, _) = results[0].as_ref().expect("pinned version should succeed");
    assert_eq!(got_v1.version, v1.version, "first result should be v1");

    let (got_latest, _) = results[1].as_ref().expect("latest should succeed");
    assert_ne!(got_latest.version, v1.version, "second result should be v2 (latest)");
}

// ---------------------------------------------------------------------------
// batch_get_feather
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_feather_all_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();

    let meta_a = store
        .put_feather("feather/a", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather a should succeed");

    let meta_b = store
        .put_feather("feather/b", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather b should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("feather/a", None),
        ("feather/b", None),
    ];
    let results = store.batch_get_feather(items, None).await;

    assert_eq!(results.len(), 2);

    let (got_a, sys_meta_a, _) = results[0].as_ref().expect("feather/a should succeed");
    assert_eq!(*got_a, batch, "feather/a data should match sample_batch");
    assert_eq!(sys_meta_a.version, meta_a.version);

    let (got_b, sys_meta_b, _) = results[1].as_ref().expect("feather/b should succeed");
    assert_eq!(*got_b, batch, "feather/b data should match sample_batch");
    assert_eq!(sys_meta_b.version, meta_b.version);
}

#[tokio::test]
#[ignore]
async fn test_batch_get_feather_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();

    let meta = store
        .put_feather("feather/exists", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("feather/exists", None),
        ("feather/missing", None),
    ];
    let results = store.batch_get_feather(items, None).await;

    assert_eq!(results.len(), 2);
    let (_, sys_meta, _) = results[0].as_ref().expect("existing item should succeed");
    assert_eq!(sys_meta.version, meta.version);

    assert!(
        matches!(results[1], Err(LiminalDsError::ItemNotFound { .. })),
        "missing item should be ItemNotFound, got: {:?}",
        results[1]
    );
}

#[tokio::test]
#[ignore]
async fn test_batch_get_feather_ordering_preserved() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let batch = sample_batch();
    let n = 5usize;
    let mut expected_versions = Vec::new();

    for i in 0..n {
        let meta = store
            .put_feather(
                &format!("feather/item{i:02}"),
                &batch,
                FeatherCompression::Lz4,
                serde_json::Value::Null,
            )
            .await
            .expect("put_feather should succeed");
        expected_versions.push(meta.version);
    }

    let names: Vec<String> = (0..n).map(|i| format!("feather/item{i:02}")).collect();
    let items: Vec<(&str, Option<liminal_ds::LdsTimestamp>)> =
        names.iter().map(|name| (name.as_str(), None)).collect();

    let results = store.batch_get_feather(&items, Some(4)).await;

    assert_eq!(results.len(), n);
    for (i, result) in results.iter().enumerate() {
        let (_, sys_meta, _) = result.as_ref().expect("each item should be found");
        assert_eq!(sys_meta.name, names[i], "name at position {i} should match");
        assert_eq!(sys_meta.version, expected_versions[i], "version at position {i} should match");
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_get_feather_wrong_content_type() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "feather/binary-item",
            Bytes::from_static(b"not feather data"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    let items: &[(&str, Option<liminal_ds::LdsTimestamp>)] = &[
        ("feather/binary-item", None),
    ];
    let results = store.batch_get_feather(items, None).await;

    assert_eq!(results.len(), 1);
    assert!(
        matches!(results[0], Err(LiminalDsError::UnsupportedContentType { .. })),
        "non-feather item fetched via batch_get_feather should return UnsupportedContentType, got: {:?}",
        results[0]
    );
}
