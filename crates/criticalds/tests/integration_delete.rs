use bytes::Bytes;
use criticalds::{ContentType, CriticalDsError, CriticalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-critical-ds";

fn test_root() -> String {
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

#[tokio::test]
#[ignore]
async fn test_delete_makes_item_not_found() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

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
        matches!(result, Err(CriticalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after delete, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_appears_in_list_versions() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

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
    assert_eq!(
        versions.last().unwrap().content_type,
        ContentType::Deleted,
        "last entry should be a deletion marker"
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_nonexistent_is_ok() {
    // delete is unconditional — writing a deletion marker for an item that
    // was never put is a valid (if unusual) operation.
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    store
        .delete("ghost/item")
        .await
        .expect("delete of nonexistent item should succeed");
}

#[tokio::test]
#[ignore]
async fn test_delete_invalid_name_rejected() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    let result = store.delete("bad.name").await;
    assert!(
        matches!(result, Err(CriticalDsError::InvalidItemName { .. })),
        "expected InvalidItemName, got: {:?}",
        result
    );
}
