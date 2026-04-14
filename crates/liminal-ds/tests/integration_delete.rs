mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use liminal_ds::{ContentType, FeatherCompression, LiminalDsError, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    common::init_tracing();
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

#[tokio::test]
#[ignore]
async fn test_delete_makes_item_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "item/to/delete",
            Bytes::from_static(b"hello"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store
        .delete("item/to/delete")
        .await
        .expect("delete should succeed");

    let result = store.get("item/to/delete", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after delete, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_appears_in_list_versions() {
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

    let versions = store
        .list_versions("sensor")
        .await
        .expect("list_versions should succeed");

    assert_eq!(versions.len(), 2, "expected 1 version + 1 deletion marker");
    assert!(
        versions.last().unwrap().0.is_deleted,
        "last entry should be a deletion marker"
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_nonexistent_is_ok() {
    // delete is unconditional — writing a deletion marker for an item that
    // was never put is a valid (if unusual) operation.
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .delete("ghost/item")
        .await
        .expect("delete of nonexistent item should succeed");
}

#[tokio::test]
#[ignore]
async fn test_delete_invalid_name_rejected() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.delete("bad.LDS.name").await;
    assert!(
        matches!(result, Err(LiminalDsError::InvalidItemName { .. })),
        "expected InvalidItemName, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_feather_item() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();

    store
        .put_feather("feather/to/delete", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    store
        .delete("feather/to/delete")
        .await
        .expect("delete should succeed");

    let result = store.get_feather("feather/to/delete", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after delete, got: {:?}",
        result
    );
}

// -- batch_delete tests ------------------------------------------------------

fn binary_ct() -> ContentType {
    ContentType::Binary {
        mime_type: "application/octet-stream".to_string(),
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_by_names() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    for name in ["bd/a", "bd/b", "bd/c"] {
        store
            .put(name, Bytes::from_static(b"x"), binary_ct(), serde_json::Value::Null)
            .await
            .unwrap();
    }

    let result = store.batch_delete(&["bd/a", "bd/b"], &[], None).await;
    assert_eq!(result.deleted.len(), 2);
    assert!(result.errors.is_empty());

    // Deleted items should not be retrievable via get.
    assert!(matches!(store.get("bd/a", None).await, Err(LiminalDsError::ItemNotFound { .. })));
    assert!(matches!(store.get("bd/b", None).await, Err(LiminalDsError::ItemNotFound { .. })));
    // Undeleted item still accessible.
    store.get("bd/c", None).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_by_prefix() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    for name in ["pfx/x", "pfx/y", "other/z"] {
        store
            .put(name, Bytes::from_static(b"v"), binary_ct(), serde_json::Value::Null)
            .await
            .unwrap();
    }

    let result = store.batch_delete(&[], &["pfx/"], None).await;
    assert_eq!(result.deleted.len(), 2);
    assert!(result.errors.is_empty());

    // Prefix-deleted items should not be retrievable.
    assert!(matches!(store.get("pfx/x", None).await, Err(LiminalDsError::ItemNotFound { .. })));
    assert!(matches!(store.get("pfx/y", None).await, Err(LiminalDsError::ItemNotFound { .. })));
    // "other/z" should still be accessible.
    store.get("other/z", None).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_empty_is_noop() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let result = store.batch_delete(&[], &[], None).await;
    assert!(result.deleted.is_empty());
    assert!(result.errors.is_empty());
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_invalid_name_reported_as_error() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let result = store.batch_delete(&["good", "bad.LDS.name"], &[], None).await;
    // "good" succeeds (deletion marker for nonexistent item is valid).
    assert!(result.deleted.contains(&"good".to_string()));
    // "bad.LDS.name" should be an error.
    assert_eq!(result.errors.len(), 1);
    assert_eq!(result.errors[0].0, "bad.LDS.name");
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_deduplicates_names_and_prefixes() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    store
        .put("dup/item", Bytes::from_static(b"d"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Pass the same item both as an explicit name and via prefix expansion.
    let result = store.batch_delete(&["dup/item"], &["dup/"], None).await;
    // Should still only appear once in the deleted list.
    assert_eq!(result.deleted.len(), 1);
    assert_eq!(result.deleted[0], "dup/item");
    assert!(result.errors.is_empty());
}
