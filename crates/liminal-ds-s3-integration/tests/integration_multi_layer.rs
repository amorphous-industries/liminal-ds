mod common;

use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::{ContentType, LiminalDsError, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    common::init_tracing();
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

fn binary_ct() -> ContentType {
    ContentType::Binary {
        mime_type: "application/octet-stream".to_string(),
    }
}

// ---------------------------------------------------------------------------
// Last-writer-wins across layers
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_lww_higher_layer_supersedes_lower() {
    let root0 = test_root();
    let root1 = test_root();

    // Write v1 to layer 0 via a single-layer store.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    store0
        .put("sensor", Bytes::from_static(b"v1-layer0"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Small sleep so layer 1 gets a strictly later timestamp.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Write v2 to layer 1 via a single-layer store.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.unwrap();
    store1
        .put("sensor", Bytes::from_static(b"v2-layer1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Open a two-layer store and read.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    let (data, _meta, layer_idx) = store.get("sensor", None).await.unwrap();

    assert_eq!(data.as_ref(), b"v2-layer1", "layer 1 version should win (later timestamp)");
    assert_eq!(layer_idx, 1, "winning entry should come from layer 1");
}

#[tokio::test]
#[ignore]
async fn test_lww_lower_layer_ignored_when_higher_has_later_version() {
    // Both layers have an entry for the same name but with different versions.
    // The higher layer's entry has a strictly later timestamp and should win.
    let root0 = test_root();
    let root1 = test_root();

    // Write an item to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let meta0 = store0
        .put("sensor", Bytes::from_static(b"layer0-data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Write a newer version to layer 1 (later timestamp).
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let store1 = LiminalDS::new(vec![root1.clone()]).await.unwrap();
    store1
        .put("sensor", Bytes::from_static(b"layer1-data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Combined store: get() returns the latest version, which lives on layer 1.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    let (data, meta, layer_idx) = store.get("sensor", None).await.unwrap();

    assert_eq!(data.as_ref(), b"layer1-data");
    assert_eq!(layer_idx, 1);
    assert_ne!(meta.version, meta0.version, "later version should have a different timestamp");
}

// ---------------------------------------------------------------------------
// Deletion markers across layers
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_delete_on_write_layer_hides_lower_layer_item() {
    let root0 = test_root();
    let root1 = test_root();

    // Write item to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let deleted_metadata = store0
        .put("sensor", Bytes::from_static(b"from-layer0"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Open two-layer store (layer 1 = write layer) and delete the item.
    let store = LiminalDS::new(vec![root0.clone(), root1.clone()]).await.unwrap();

    // Confirm the item is visible before deletion.
    let (data, _meta, _) = store.get("sensor", None).await.unwrap();
    assert_eq!(data.as_ref(), b"from-layer0");

    // Delete writes a marker to the write layer (layer 1).
    store.delete("sensor", &deleted_metadata.version).await.unwrap();

    // get() should return ItemNotFound.
    let result = store.get("sensor", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_marker_hides_item_from_list() {
    let root0 = test_root();
    let root1 = test_root();

    // Write items to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let deleted_metadata = store0
        .put("item/a", Bytes::from_static(b"a"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    store0
        .put("item/b", Bytes::from_static(b"b"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Open two-layer store, delete only item/a.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    store.delete("item/a", &deleted_metadata.version).await.unwrap();

    // Default list (include_deleted=false) should only show item/b.
    let results: Vec<_> = store.list(Some("item/"), false).try_collect().await.unwrap();
    let names: Vec<&str> = results.iter().map(|(e, _)| e.name.as_str()).collect();
    assert!(!names.contains(&"item/a"), "deleted item should not appear in list");
    assert!(names.contains(&"item/b"), "non-deleted item should still appear");

    // list(include_deleted=true) should show item/a as deleted.
    let results: Vec<_> = store.list(Some("item/"), true).try_collect().await.unwrap();
    let deleted: Vec<_> = results.iter().filter(|(e, _)| e.name == "item/a").collect();
    assert_eq!(deleted.len(), 1, "deleted item should appear once with include_deleted=true");
    assert!(deleted[0].0.is_deleted, "entry should be marked as deleted");
}

// ---------------------------------------------------------------------------
// get_metadata multi-layer
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_get_metadata_multi_layer_returns_latest() {
    let root0 = test_root();
    let root1 = test_root();

    // Write v1 to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let meta0 = store0
        .put("sensor", Bytes::from_static(b"v1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Write v2 to layer 1.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.unwrap();
    let meta1 = store1
        .put("sensor", Bytes::from_static(b"v2"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // get_metadata on the combined store should return the layer-1 version.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    let (meta, layer_idx) = store.get_metadata("sensor", None).await.unwrap();

    assert_eq!(meta.version, meta1.version, "latest version should come from layer 1");
    assert_ne!(meta.version, meta0.version);
    assert_eq!(layer_idx, 1);
}

#[tokio::test]
#[ignore]
async fn test_get_metadata_multi_layer_specific_version_on_lower_layer() {
    let root0 = test_root();
    let root1 = test_root();

    // Write v1 to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let meta0 = store0
        .put("sensor", Bytes::from_static(b"v1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Write v2 to layer 1.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.unwrap();
    store1
        .put("sensor", Bytes::from_static(b"v2"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Request the specific v1 version from the combined store.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    let (meta, layer_idx) = store
        .get_metadata("sensor", Some(&meta0.version))
        .await
        .unwrap();

    assert_eq!(meta.version, meta0.version, "should retrieve the pinned v1 version");
    assert_eq!(layer_idx, 0, "v1 lives on layer 0");
}

#[tokio::test]
#[ignore]
async fn test_get_metadata_multi_layer_respects_deletion() {
    let root0 = test_root();
    let root1 = test_root();

    // Write item to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let deleted_metadata = store0
        .put("sensor", Bytes::from_static(b"data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Delete via two-layer store.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    store.delete("sensor", &deleted_metadata.version).await.unwrap();

    let result = store.get_metadata("sensor", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion across layers, got: {:?}",
        result
    );
}

// ---------------------------------------------------------------------------
// delete() multi-layer
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_delete_multi_layer_item_not_found_after_delete() {
    let root0 = test_root();
    let root1 = test_root();

    // Write to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let deleted_metadata = store0
        .put("item/deep", Bytes::from_static(b"deep-data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Two-layer store: delete, then get.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    store.delete("item/deep", &deleted_metadata.version).await.unwrap();

    let result = store.get("item/deep", None).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_multi_layer_only_affects_targeted_item() {
    let root0 = test_root();
    let root1 = test_root();

    // Write two items to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    store0
        .put("keep/this", Bytes::from_static(b"keep"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    let deleted_metadata = store0
        .put("delete/this", Bytes::from_static(b"gone"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Two-layer store: delete one, verify the other is untouched.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    store.delete("delete/this", &deleted_metadata.version).await.unwrap();

    let result = store.get("delete/this", None).await;
    assert!(matches!(result, Err(LiminalDsError::ItemNotFound { .. })));

    let (data, _, _) = store.get("keep/this", None).await.unwrap();
    assert_eq!(data.as_ref(), b"keep", "unrelated item should be unaffected");
}

#[tokio::test]
#[ignore]
async fn test_write_after_delete_multi_layer() {
    let root0 = test_root();
    let root1 = test_root();

    // Write to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    let deleted_metadata = store0
        .put("sensor", Bytes::from_static(b"original"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Two-layer store: delete, then re-write.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    store.delete("sensor", &deleted_metadata.version).await.unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    store
        .put("sensor", Bytes::from_static(b"resurrected"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    let (data, _, layer_idx) = store.get("sensor", None).await.unwrap();
    assert_eq!(data.as_ref(), b"resurrected", "re-written item should be retrievable");
    assert_eq!(layer_idx, 1, "new write should land on the write layer");
}

// ---------------------------------------------------------------------------
// get_history across layers
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_get_history_multi_layer() {
    let root0 = test_root();
    let root1 = test_root();

    // Write v1 to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();
    store0
        .put("sensor", Bytes::from_static(b"v1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Write v2 to layer 1.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.unwrap();
    store1
        .put("sensor", Bytes::from_static(b"v2"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Both versions should appear in get_history.
    let store = LiminalDS::new(vec![root0, root1]).await.unwrap();
    let versions: Vec<_> = store
        .get_history("sensor", false)
        .expect("get_history stream")
        .try_collect()
        .await
        .unwrap();

    assert_eq!(versions.len(), 2, "both versions should be listed");
    assert!(!versions[0].0.is_deleted);
    assert!(!versions[1].0.is_deleted);
}

#[tokio::test]
#[ignore]
async fn test_delete_specific_version_on_layer_restores_when_layer_popped() {
    let root0 = test_root();
    let root1 = test_root();

    // Write three versions (v1, v2, v3) to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.unwrap();

    let meta_v1 = store0
        .put("sensor", Bytes::from_static(b"v1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let meta_v2 = store0
        .put("sensor", Bytes::from_static(b"v2"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let meta_v3 = store0
        .put("sensor", Bytes::from_static(b"v3"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    let v1 = meta_v1.version;
    let v2 = meta_v2.version;
    let v3 = meta_v3.version;

    // Open a two-layer store and delete the middle version (v2) on layer 1.
    let store = LiminalDS::new(vec![root0.clone(), root1.clone()]).await.unwrap();
    store.delete("sensor", &v2).await.unwrap();

    // v2 should be hidden.
    let result = store.get("sensor", Some(&v2)).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "v2 should be hidden after versioned delete, got: {:?}",
        result
    );

    // v1 and v3 should still be accessible.
    let (data, _, _) = store.get("sensor", Some(&v1)).await.unwrap();
    assert_eq!(data.as_ref(), b"v1");
    let (data, _, _) = store.get("sensor", Some(&v3)).await.unwrap();
    assert_eq!(data.as_ref(), b"v3");

    // Latest should be v3.
    let (data, _, _) = store.get("sensor", None).await.unwrap();
    assert_eq!(data.as_ref(), b"v3");

    // "Pop" the overlay by opening a store with only layer 0.
    let store_base = LiminalDS::new(vec![root0]).await.unwrap();

    // v2 should be restored — the deletion marker lived on layer 1.
    let (data, _, _) = store_base.get("sensor", Some(&v2)).await.unwrap();
    assert_eq!(data.as_ref(), b"v2", "v2 should be restored after popping the overlay layer");

    // All three versions should be live.
    let versions: Vec<_> = store_base
        .get_history("sensor", false)
        .expect("get_history stream")
        .try_collect()
        .await
        .unwrap();
    assert_eq!(versions.len(), 3, "all three versions should be live after popping overlay");
    assert!(versions.iter().all(|(e, _)| !e.is_deleted));
}
