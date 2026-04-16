mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::{ContentType, FeatherCompression, JsonCompression, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    common::init_tracing();
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

#[tokio::test]
#[ignore]
async fn test_list_all() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("a/one", Bytes::from_static(b"1"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put a/one");
    store
        .put("b/two", Bytes::from_static(b"2"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put b/two");
    store
        .put("c/three", Bytes::from_static(b"3"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put c/three");

    let results = store.list(None, false).try_collect::<Vec<_>>().await.expect("list should succeed");
    assert_eq!(results.len(), 3, "expected 3 results, got: {}", results.len());

    // Lexicographic order by name.
    assert_eq!(results[0].0.name, "a/one");
    assert_eq!(results[1].0.name, "b/two");
    assert_eq!(results[2].0.name, "c/three");
}

#[tokio::test]
#[ignore]
async fn test_list_prefix() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("sensors/temp", Bytes::from_static(b"t"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put sensors/temp");
    store
        .put(
            "sensors/humidity",
            Bytes::from_static(b"h"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await
        .expect("put sensors/humidity");
    store
        .put("logs/error", Bytes::from_static(b"e"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put logs/error");

    let results = store.list(Some("sensors"), false).try_collect::<Vec<_>>().await.expect("list with prefix should succeed");
    assert_eq!(results.len(), 2, "expected 2 results under 'sensors', got: {}", results.len());
    for (meta, _layer_idx) in &results {
        assert!(
            meta.name.starts_with("sensors/"),
            "expected name starting with 'sensors/', got: {}",
            meta.name
        );
    }
}

#[tokio::test]
#[ignore]
async fn test_list_includes_all_versions() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("data/sensor", Bytes::from_static(b"v1"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("first put");
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    store
        .put("data/sensor", Bytes::from_static(b"v2"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("second put");

    let results = store.list(None, false).try_collect::<Vec<_>>().await.expect("list should succeed");
    let sensor_entries: Vec<_> = results.iter().filter(|(m, _)| m.name == "data/sensor").collect();
    assert_eq!(
        sensor_entries.len(),
        2,
        "expected 2 versions of data/sensor, got: {}",
        sensor_entries.len()
    );
    // Ascending by version.
    assert!(
        sensor_entries[0].0.version < sensor_entries[1].0.version,
        "versions should be in ascending order"
    );
}

#[tokio::test]
#[ignore]
async fn test_list_versions() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("readings/x", Bytes::from_static(b"a"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("first put");
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    store
        .put("readings/x", Bytes::from_static(b"b"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("second put");
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    store
        .put("readings/x", Bytes::from_static(b"c"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("third put");

    let results = store.list_versions("readings/x").expect("list_versions should succeed").try_collect::<Vec<_>>().await.expect("list_versions collect");
    assert_eq!(results.len(), 3, "expected 3 versions, got: {}", results.len());
    // Ascending order.
    assert!(results[0].0.version < results[1].0.version);
    assert!(results[1].0.version < results[2].0.version);
}

#[tokio::test]
#[ignore]
async fn test_list_versions_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let results = store
        .list_versions("nonexistent")
        .expect("list_versions stream")
        .try_collect::<Vec<_>>()
        .await
        .expect("list_versions on empty store should return Ok, not an error");
    assert!(results.is_empty(), "expected empty vec for nonexistent item");
}

#[tokio::test]
#[ignore]
async fn test_list_with_metadata_mixed_feather_and_json() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    // Write a JSON item
    store
        .put("data/json", Bytes::from_static(b"{}"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put json");

    // Write a Feather item
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![42]))],
    )
    .unwrap();
    store
        .put_feather("data/feather", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather");

    let results = store.list_with_metadata(Some("data"), false).try_collect::<Vec<_>>().await.expect("list_with_metadata should succeed");
    assert_eq!(results.len(), 2, "expected 2 items");

    let (feather_item, _) = results.iter().find(|(m, _)| m.name == "data/feather").expect("should find feather item");
    assert!(
        matches!(feather_item.content_type, ContentType::Feather { .. }),
        "expected Feather content type"
    );

    let (json_item, _) = results.iter().find(|(m, _)| m.name == "data/json").expect("should find json item");
    assert_eq!(json_item.content_type, ContentType::Json { compression: JsonCompression::None });
}

#[tokio::test]
#[ignore]
async fn test_list_versions_dotted_name() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("config.json", Bytes::from_static(b"v1"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("first put");
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    store
        .put("config.json", Bytes::from_static(b"v2"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("second put");

    let results = store.list_versions("config.json").expect("list_versions stream").try_collect::<Vec<_>>().await.expect("list_versions should succeed");
    assert_eq!(results.len(), 2, "expected 2 versions of config.json, got: {}", results.len());
    assert!(results[0].0.version < results[1].0.version);
}

#[tokio::test]
#[ignore]
async fn test_list_versions_dot_prefix_overlap() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    // Create two items that share a dot-prefix: "data" and "data.csv"
    store
        .put("data", Bytes::from_static(b"plain"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put data");
    store
        .put("data.csv", Bytes::from_static(b"csv"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put data.csv");

    // list_versions("data") should return only the "data" item, not "data.csv"
    let data_versions = store.list_versions("data").expect("list_versions stream").try_collect::<Vec<_>>().await.expect("list_versions data");
    assert_eq!(data_versions.len(), 1, "expected 1 version of 'data', got: {}", data_versions.len());
    assert_eq!(data_versions[0].0.name, "data");

    // list_versions("data.csv") should return only the "data.csv" item
    let csv_versions = store.list_versions("data.csv").expect("list_versions stream").try_collect::<Vec<_>>().await.expect("list_versions data.csv");
    assert_eq!(csv_versions.len(), 1, "expected 1 version of 'data.csv', got: {}", csv_versions.len());
    assert_eq!(csv_versions[0].0.name, "data.csv");
}

#[tokio::test]
#[ignore]
async fn test_list_excludes_deleted_by_default() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put("keep/this", Bytes::from_static(b"alive"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put keep/this");
    store
        .put("delete/this", Bytes::from_static(b"gone"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put delete/this");

    store.delete("delete/this", None).await.expect("delete should succeed");

    // Default: deletion markers excluded
    let results = store.list(None, false).try_collect::<Vec<_>>().await.expect("list should succeed");
    assert!(
        results.iter().all(|(entry, _)| !entry.is_deleted),
        "default list should not contain deletion markers"
    );
    let names: Vec<_> = results.iter().map(|(entry, _)| entry.name.as_str()).collect();
    assert!(names.contains(&"keep/this"), "live item should be present");
    assert!(!names.contains(&"delete/this"), "deleted item should not appear in default list");

    // include_deleted=true: deletion markers included
    let results_all = store.list(None, true).try_collect::<Vec<_>>().await.expect("list with include_deleted should succeed");
    assert!(
        results_all.iter().any(|(entry, _)| entry.is_deleted),
        "include_deleted=true should contain deletion markers"
    );
}
