mod common;

use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use liminal_ds::{BatchDeleteSpec, ContentType, FeatherCompression, LiminalDsError, LiminalDS};
use liminal_ds::{LdsTimestamp, LdsUri};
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

    let deleted_metadata = store
        .put(
            "item/to/delete",
            Bytes::from_static(b"hello"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store
        .delete("item/to/delete", &deleted_metadata.version)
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
async fn test_delete_appears_in_get_history() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let deleted_metadata = store
        .put(
            "sensor",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("sensor", &deleted_metadata.version).await.expect("delete should succeed");

    let versions: Vec<_> = store
        .get_history("sensor", true)
        .expect("get_history stream")
        .try_collect()
        .await
        .expect("get_history should succeed");

    // The deletion marker reuses the same (version, uuid) as the live version,
    // so dedup collapses them into one entry — the deletion marker wins.
    assert_eq!(versions.len(), 1, "expected 1 entry (deletion replaces live version via dedup)");
    assert!(
        versions[0].0.is_deleted,
        "entry should be a deletion marker"
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_nonexistent_returns_item_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.delete("ghost/item", &"LDS20200101.000000.000000Z".parse().unwrap()).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound for nonexistent item, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_specific_version() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    // Put two versions of the same item with a small sleep to ensure distinct timestamps.
    let meta_v1 = store
        .put(
            "versioned/item",
            Bytes::from_static(b"v1"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put v1 should succeed");

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let meta_v2 = store
        .put(
            "versioned/item",
            Bytes::from_static(b"v2"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put v2 should succeed");

    let v1 = meta_v1.version;
    let v2 = meta_v2.version;

    // Delete only v1.
    store
        .delete("versioned/item", &v1)
        .await
        .expect("delete v1 should succeed");

    // v2 should still be retrievable.
    let (data, _, _) = store.get("versioned/item", None).await.expect("get latest should succeed");
    assert_eq!(data.as_ref(), b"v2");

    // v1 should be gone.
    let result = store.get("versioned/item", Some(&v1)).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound for deleted v1, got: {:?}",
        result
    );

    // v2 should still be accessible by version.
    let (data, _, _) = store.get("versioned/item", Some(&v2)).await.expect("get v2 should succeed");
    assert_eq!(data.as_ref(), b"v2");
}

#[tokio::test]
#[ignore]
async fn test_delete_specific_version_nonexistent() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    store
        .put(
            "versioned/ghost",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    // Try to delete a version that doesn't exist.
    let fake_version: LdsTimestamp = "LDS20200101.000000.000000Z".parse().unwrap();
    let result = store.delete("versioned/ghost", &fake_version).await;
    assert!(
        matches!(result, Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound for nonexistent version, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_delete_invalid_name_rejected() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let result = store.delete("bad.LDS.name", &"LDS20200101.000000.000000Z".parse().unwrap()).await;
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

    let deleted_metadata = store
        .put_feather("feather/to/delete", &batch, FeatherCompression::Lz4, serde_json::Value::Null)
        .await
        .expect("put_feather should succeed");

    store
        .delete("feather/to/delete", &deleted_metadata.version)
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
async fn test_batch_delete_by_prefix() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    for name in ["pfx/x", "pfx/y", "other/z"] {
        store
            .put(name, Bytes::from_static(b"v"), binary_ct(), serde_json::Value::Null)
            .await
            .unwrap();
    }

    let outcomes = store.batch_delete(BatchDeleteSpec {
        prefixes: vec!["pfx/"],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 2);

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

    let outcomes = store.batch_delete(BatchDeleteSpec::default());
    futures_util::pin_mut!(outcomes);
    assert!(outcomes.next().await.is_none());
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_invalid_name_reported_as_error() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let version: LdsTimestamp = "LDS20200101.000000.000000Z".parse().unwrap();
    let outcomes = store.batch_delete(BatchDeleteSpec {
        versions: vec![("good", &version, None), ("bad.LDS.name", &version, None)],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut failures = 0;
    while let Some(outcome) = outcomes.next().await {
        match outcome.name.as_str() {
            "bad.LDS.name" => {
                assert!(matches!(outcome.result, Err(LiminalDsError::InvalidItemName { .. })));
            }
            "good" => {
                assert!(matches!(outcome.result, Err(LiminalDsError::ItemNotFound { .. })));
            }
            name => panic!("unexpected outcome: {name}"),
        }
        failures += 1;
    }
    assert_eq!(failures, 2);
}

#[tokio::test]
#[ignore]
async fn test_delete_removes_from_list() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let deleted_metadata = store
        .put(
            "vanish",
            Bytes::from_static(b"data"),
            binary_ct(),
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("vanish", &deleted_metadata.version).await.expect("delete should succeed");

    // Default list should NOT show the deleted item.
    let results: Vec<_> = store.list(None, false).try_collect().await.expect("list should succeed");
    assert!(
        !results.iter().any(|(e, _)| e.name == "vanish"),
        "deleted item should not appear in list(include_deleted=false)"
    );

    // With include_deleted, it should appear as deleted.
    let results: Vec<_> = store.list(None, true).try_collect().await.expect("list should succeed");
    let deleted_entries: Vec<_> = results.iter().filter(|(e, _)| e.name == "vanish").collect();
    assert_eq!(deleted_entries.len(), 1, "deleted item should appear once in list(include_deleted=true)");
    assert!(deleted_entries[0].0.is_deleted, "entry should be marked as deleted");
}

#[tokio::test]
#[ignore]
async fn test_delete_already_deleted_is_idempotent() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let deleted_metadata = store
        .put(
            "idem",
            Bytes::from_static(b"data"),
            binary_ct(),
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("idem", &deleted_metadata.version).await.expect("first delete should succeed");
    store.delete("idem", &deleted_metadata.version).await.expect("second delete should succeed");

    let results: Vec<_> = store.list(None, false).try_collect().await.expect("list should succeed");
    assert!(
        !results.iter().any(|(e, _)| e.name == "idem"),
        "item should not appear in list after double delete"
    );
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_removes_from_list() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let mut versions = Vec::new();
    for name in ["bl/a", "bl/b", "bl/keep"] {
        let metadata = store
            .put(name, Bytes::from_static(b"v"), binary_ct(), serde_json::Value::Null)
            .await
            .unwrap();
        versions.push(metadata.version);
    }

    let outcomes = store.batch_delete(BatchDeleteSpec {
        versions: vec![("bl/a", &versions[0], None)],
        prefixes: vec!["bl/b"],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 2);

    let results: Vec<_> = store.list(Some("bl/"), false).try_collect().await.expect("list should succeed");
    let names: Vec<&str> = results.iter().map(|(e, _)| e.name.as_str()).collect();
    assert!(!names.contains(&"bl/a"), "bl/a should not appear after batch delete");
    assert!(!names.contains(&"bl/b"), "bl/b should not appear after batch delete");
    assert!(names.contains(&"bl/keep"), "bl/keep should still appear");
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_with_absolute_uri() {
    let root = test_root();
    let store = LiminalDS::new(vec![root.clone()]).await.unwrap();

    let metadata = store
        .put("uri/item", Bytes::from_static(b"data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Construct an absolute lds:// URI for the item.
    let abs_uri = LdsUri::absolute_unversioned(store.write_layer().unwrap(), "uri/item").to_string();

    let outcomes = store.batch_delete(BatchDeleteSpec {
        versions: vec![(abs_uri.as_str(), &metadata.version, None)],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 1);

    // Item should be gone from list.
    let results: Vec<_> = store.list(Some("uri/"), false).try_collect().await.unwrap();
    assert!(
        !results.iter().any(|(e, _)| e.name == "uri/item"),
        "item deleted via lds:// URI should not appear in list"
    );
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_versions_multiple_same_item() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    // Put three versions of the same item.
    let mut versions = Vec::new();
    for i in 0..3u8 {
        let meta = store
            .put(
                "multi/item",
                Bytes::from(vec![i]),
                binary_ct(),
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        versions.push(meta.version);
    }

    // Delete the first and third versions via `versions`, leaving the second.
    // Pass None for id to exercise the LIST-based resolution path.
    let outcomes = store.batch_delete(BatchDeleteSpec {
        versions: vec![
            ("multi/item", &versions[0], None),
            ("multi/item", &versions[2], None),
        ],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 2);

    // Confirm exactly which versions have deletion markers via get_history.
    // Dedup collapses each (name, version) to one entry — deletion markers
    // replace the live entry for the same version.
    let all = store
        .get_history("multi/item", true)
        .expect("get_history stream")
        .try_collect::<Vec<_>>()
        .await
        .expect("get_history should succeed");
    assert_eq!(all.len(), 3, "3 versions (2 deleted, 1 live) after dedup");
    let deleted_versions: Vec<_> = all.iter().filter(|(e, _)| e.is_deleted).map(|(e, _)| &e.version).collect();
    assert_eq!(deleted_versions.len(), 2);
    assert!(deleted_versions.iter().any(|v| *v == &versions[0]), "v0 should be deleted");
    assert!(deleted_versions.iter().any(|v| *v == &versions[2]), "v2 should be deleted");

    // The second version should still be accessible.
    let (data, _, _) = store.get("multi/item", Some(&versions[1])).await.unwrap();
    assert_eq!(data.as_ref(), &[1u8]);

    // The first and third should be gone.
    assert!(matches!(
        store.get("multi/item", Some(&versions[0])).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
    assert!(matches!(
        store.get("multi/item", Some(&versions[2])).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_all_versions() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    // Put three versions of "av/item" and one unrelated item.
    for i in 0..3u8 {
        store
            .put(
                "av/item",
                Bytes::from(vec![i]),
                binary_ct(),
                serde_json::Value::Null,
            )
            .await
            .unwrap();
    }
    store
        .put("av/other", Bytes::from_static(b"keep"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    let outcomes = store.batch_delete(BatchDeleteSpec {
        all_versions: vec!["av/item"],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 3);

    // get_history should show all as deleted.
    let entries: Vec<_> = store
        .get_history("av/item", true)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(
        entries.iter().all(|(e, _)| e.is_deleted),
        "all versions should be marked deleted"
    );

    // The unrelated item should still be accessible.
    store.get("av/other", None).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_all_versions_skips_already_deleted() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    // Put two versions, delete the first manually.
    let v1 = store
        .put("skip/item", Bytes::from_static(b"v1"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    store
        .put("skip/item", Bytes::from_static(b"v2"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();
    store.delete("skip/item", &v1.version).await.unwrap();

    // all_versions should only delete the live version (v2), not re-mark v1.
    let outcomes = store.batch_delete(BatchDeleteSpec {
        all_versions: vec!["skip/item"],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 1);
}

#[tokio::test]
#[ignore]
async fn test_batch_delete_versions_with_known_id() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    // Put an item and capture its metadata (which includes id).
    let meta = store
        .put("id/item", Bytes::from_static(b"data"), binary_ct(), serde_json::Value::Null)
        .await
        .unwrap();

    // Delete using the known id — this should skip the S3 LIST call.
    let outcomes = store.batch_delete(BatchDeleteSpec {
        versions: vec![("id/item", &meta.version, Some(meta.id))],
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.expect("batch delete should succeed");
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 1);

    // Item should be gone.
    assert!(matches!(
        store.get("id/item", None).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}
