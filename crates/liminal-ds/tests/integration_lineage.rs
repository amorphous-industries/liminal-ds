mod common;

use bytes::Bytes;
use liminal_ds::{ContentType, JsonCompression, LdsUri, LiminalDS, LiminalDsError};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    common::init_tracing();
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

/// Put a JSON item with the given parents and return its absolute versioned URI.
async fn put_with_parents(
    store: &LiminalDS,
    name: &str,
    parents: &[&str],
) -> String {
    let user_metadata = serde_json::json!({ "parents": parents });
    let meta = store
        .put(
            name,
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            user_metadata,
        )
        .await
        .expect("put should succeed");

    let layer = store.write_layer().expect("must have a write layer");
    LdsUri::absolute(layer, &meta.name, &meta.version, Some(meta.id)).to_string()
}

#[tokio::test]
#[ignore]
async fn test_lineage_single_store_full_chain() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    // Build chain: C -> B -> A (C's parent is B, B's parent is A)
    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_c = put_with_parents(&store, "items/c", &[&uri_b]).await;

    // Full traversal from C.
    let graph = liminal_ds::get_lineage(&[&store], &uri_c, None, None, false, None)
        .await
        .expect("get_lineage should succeed");

    assert_eq!(graph.len(), 3, "should have 3 nodes");
    assert!(graph.contains_key(&uri_a));
    assert!(graph.contains_key(&uri_b));
    assert!(graph.contains_key(&uri_c));

    // Check parent/child relationships.
    assert_eq!(graph[&uri_c].parents, vec![uri_b.clone()]);
    assert!(graph[&uri_c].children.is_empty());

    assert_eq!(graph[&uri_b].parents, vec![uri_a.clone()]);
    assert_eq!(graph[&uri_b].children, vec![uri_c.clone()]);

    assert!(graph[&uri_a].parents.is_empty());
    assert_eq!(graph[&uri_a].children, vec![uri_b.clone()]);

    // All latest_version should be None when check_fresh=false.
    for node in graph.values() {
        assert!(node.latest_version.is_none());
    }
}

#[tokio::test]
#[ignore]
async fn test_lineage_depth_limited() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_c = put_with_parents(&store, "items/c", &[&uri_b]).await;

    // depth=0: seed only.
    let graph = liminal_ds::get_lineage(&[&store], &uri_c, None, Some(0), false, None)
        .await
        .expect("depth=0");
    assert_eq!(graph.len(), 1);
    assert!(graph.contains_key(&uri_c));

    // depth=1: seed + immediate parents.
    let graph = liminal_ds::get_lineage(&[&store], &uri_c, None, Some(1), false, None)
        .await
        .expect("depth=1");
    assert_eq!(graph.len(), 2);
    assert!(graph.contains_key(&uri_c));
    assert!(graph.contains_key(&uri_b));
    assert!(!graph.contains_key(&uri_a));
}

#[tokio::test]
#[ignore]
async fn test_lineage_multi_store() {
    let root1 = test_root();
    let root2 = test_root();
    let store1 = LiminalDS::new(vec![root1]).await.expect("new store1");
    let store2 = LiminalDS::new(vec![root2]).await.expect("new store2");

    // Put A in store1 (no parents).
    let uri_a = put_with_parents(&store1, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // Put B in store2, with parent pointing to A in store1.
    let uri_b = put_with_parents(&store2, "items/b", &[&uri_a]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // Put C in store2, with parent pointing to B.
    let uri_c = put_with_parents(&store2, "items/c", &[&uri_b]).await;

    // Traverse from C with both stores.
    let graph = liminal_ds::get_lineage(&[&store1, &store2], &uri_c, None, None, false, None)
        .await
        .expect("get_lineage multi-store");

    assert_eq!(graph.len(), 3);
    assert!(graph.contains_key(&uri_a));
    assert!(graph.contains_key(&uri_b));
    assert!(graph.contains_key(&uri_c));

    // A should be in store1 (store_idx=0), B and C in store2 (store_idx=1).
    assert_eq!(graph[&uri_a].store_idx, 0);
    assert_eq!(graph[&uri_b].store_idx, 1);
    assert_eq!(graph[&uri_c].store_idx, 1);
}

#[tokio::test]
#[ignore]
async fn test_lineage_check_fresh() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;

    // Write a newer version of A (making the pinned version stale).
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let _uri_a_v2 = put_with_parents(&store, "items/a", &[]).await;

    let graph = liminal_ds::get_lineage(&[&store], &uri_b, None, None, true, None)
        .await
        .expect("check_fresh");

    // B should be fresh (latest_version == metadata.version).
    let node_b = &graph[&uri_b];
    assert!(node_b.latest_version.is_some());
    assert_eq!(node_b.latest_version.unwrap(), node_b.metadata.version);

    // A (the old version) should be stale (latest_version > metadata.version).
    let node_a = &graph[&uri_a];
    assert!(node_a.latest_version.is_some());
    assert!(node_a.latest_version.unwrap() > node_a.metadata.version);
}

#[tokio::test]
#[ignore]
async fn test_lineage_unversioned_seed_resolves_latest() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_v1 = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let uri_v2 = put_with_parents(&store, "items/a", &[]).await;

    let layer = store.write_layer().unwrap();
    let unversioned_uri = LdsUri::absolute_unversioned(layer, "items/a").to_string();

    let graph = liminal_ds::get_lineage(&[&store], &unversioned_uri, None, None, false, None)
        .await
        .expect("unversioned seed should resolve to latest");
    assert_eq!(graph.len(), 1);
    assert!(
        graph.contains_key(&uri_v2),
        "graph should contain the latest versioned URI"
    );
    assert!(
        !graph.contains_key(&uri_v1),
        "graph should not contain the older versioned URI"
    );
}

#[tokio::test]
#[ignore]
async fn test_lineage_seed_only() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;

    let graph = liminal_ds::get_lineage(&[&store], &uri_a, None, None, false, None)
        .await
        .expect("seed only");
    assert_eq!(graph.len(), 1);
    assert!(graph.contains_key(&uri_a));
    assert!(graph[&uri_a].parents.is_empty());
    assert!(graph[&uri_a].children.is_empty());
}

// ---------------------------------------------------------------------------
// Bare name resolution tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_lineage_bare_name() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;

    // Use bare name instead of full URI — should resolve to latest version.
    let graph = liminal_ds::get_lineage(&[&store], "items/b", None, None, false, None)
        .await
        .expect("bare name should resolve");

    assert_eq!(graph.len(), 2);
    assert!(graph.contains_key(&uri_b));
    assert!(graph.contains_key(&uri_a));
}

#[tokio::test]
#[ignore]
async fn test_lineage_bare_name_with_version() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_v1 = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let _uri_v2 = put_with_parents(&store, "items/a", &[]).await;

    // Extract the version from uri_v1.
    let parsed = LdsUri::parse(&uri_v1).unwrap();
    let v1_ts = parsed.version.unwrap();

    // Use bare name + explicit version to pin to v1.
    let graph = liminal_ds::get_lineage(&[&store], "items/a", Some(&v1_ts), None, false, None)
        .await
        .expect("bare name + version should resolve");

    assert_eq!(graph.len(), 1);
    assert!(graph.contains_key(&uri_v1));
}

#[tokio::test]
#[ignore]
async fn test_lineage_bare_name_multi_store() {
    let root1 = test_root();
    let root2 = test_root();
    let store1 = LiminalDS::new(vec![root1]).await.expect("new store1");
    let store2 = LiminalDS::new(vec![root2]).await.expect("new store2");

    // Put item only in store2.
    let uri_a = put_with_parents(&store2, "items/a", &[]).await;

    // Bare name should find it in store2 (store_idx=1).
    let graph = liminal_ds::get_lineage(&[&store1, &store2], "items/a", None, None, false, None)
        .await
        .expect("bare name multi-store");

    assert_eq!(graph.len(), 1);
    assert!(graph.contains_key(&uri_a));
    assert_eq!(graph[&uri_a].store_idx, 1);
}

#[tokio::test]
#[ignore]
async fn test_lineage_bare_name_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = liminal_ds::get_lineage(&[&store], "nonexistent/item", None, None, false, None)
        .await;

    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), LiminalDsError::ItemNotFound { .. }),
        "bare name that doesn't exist should return ItemNotFound"
    );
}

// ---------------------------------------------------------------------------
// Parent URI validation tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_put_rejects_unversioned_parent_uri() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": ["lds://some-bucket/some-prefix/items/parent"] }),
        )
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, LiminalDsError::InvalidParentUri { .. }),
        "expected InvalidParentUri, got: {err:?}"
    );
}

#[tokio::test]
#[ignore]
async fn test_put_rejects_relative_parent_uri() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": ["items/parent?version=LDS20260308.143022.518734Z"] }),
        )
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, LiminalDsError::InvalidParentUri { .. }),
        "expected InvalidParentUri, got: {err:?}"
    );
}

#[tokio::test]
#[ignore]
async fn test_put_rejects_non_string_parent() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": [123] }),
        )
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, LiminalDsError::InvalidParentUri { .. }),
        "expected InvalidParentUri, got: {err:?}"
    );
}

#[tokio::test]
#[ignore]
async fn test_put_rejects_parents_not_array() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": "not-an-array" }),
        )
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, LiminalDsError::InvalidParentUri { .. }),
        "expected InvalidParentUri, got: {err:?}"
    );
}

#[tokio::test]
#[ignore]
async fn test_put_accepts_valid_parent_uris() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({
                "parents": [
                    "lds://some-bucket/some-prefix/items/a?version=LDS20260308.143022.518734Z",
                    "lds://some-bucket/some-prefix/items/b?version=LDS20260308.143022.518735Z"
                ]
            }),
        )
        .await;

    assert!(result.is_ok(), "valid parent URIs should be accepted: {result:?}");
}

#[tokio::test]
#[ignore]
async fn test_put_accepts_no_parents_key() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "other": "stuff" }),
        )
        .await;

    assert!(result.is_ok(), "no parents key should be accepted: {result:?}");
}

#[tokio::test]
#[ignore]
async fn test_put_accepts_null_parents() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": null }),
        )
        .await;

    assert!(result.is_ok(), "null parents should be accepted: {result:?}");
}

#[tokio::test]
#[ignore]
async fn test_put_accepts_null_user_metadata() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let result = store
        .put(
            "items/child",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::Value::Null,
        )
        .await;

    assert!(result.is_ok(), "null user_metadata should be accepted: {result:?}");
}

// ---------------------------------------------------------------------------
// batch_get_metadata_by_id tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_by_id_empty() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let results = store.batch_get_metadata_by_id(&[], None).await;
    assert!(results.is_empty());
}

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_by_id_valid_and_invalid() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    // Put an item and grab its id.
    let meta = store
        .put(
            "items/a",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({}),
        )
        .await
        .expect("put");

    let valid_id = meta.id;
    let bogus_id = Uuid::new_v4();

    let results = store
        .batch_get_metadata_by_id(&[valid_id, bogus_id], None)
        .await;

    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok(), "valid id should succeed");
    let (fetched_meta, _) = results[0].as_ref().unwrap();
    assert_eq!(fetched_meta.id, valid_id);
    assert_eq!(fetched_meta.name, "items/a");

    assert!(results[1].is_err(), "bogus id should fail");
    assert!(
        matches!(results[1], Err(LiminalDsError::ItemNotFound { .. })),
        "expected ItemNotFound for bogus id"
    );
}

// ---------------------------------------------------------------------------
// Lineage fast-path tests (id-based resolution)
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_lineage_fast_path_with_ids() {
    // Standard lineage traversal where parent URIs carry `&id=...`.
    // Since put_with_parents builds URIs with ids, this exercises the fast-path.
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let uri_c = put_with_parents(&store, "items/c", &[&uri_b]).await;

    // Verify all URIs carry the id parameter.
    assert!(LdsUri::parse(&uri_a).unwrap().id.is_some(), "uri_a should have id");
    assert!(LdsUri::parse(&uri_b).unwrap().id.is_some(), "uri_b should have id");
    assert!(LdsUri::parse(&uri_c).unwrap().id.is_some(), "uri_c should have id");

    let graph = liminal_ds::get_lineage(&[&store], &uri_c, None, None, false, None)
        .await
        .expect("fast-path lineage should succeed");

    assert_eq!(graph.len(), 3);
    assert!(graph.contains_key(&uri_a));
    assert!(graph.contains_key(&uri_b));
    assert!(graph.contains_key(&uri_c));

    assert_eq!(graph[&uri_c].parents, vec![uri_b.clone()]);
    assert_eq!(graph[&uri_b].parents, vec![uri_a.clone()]);
    assert!(graph[&uri_a].parents.is_empty());
}

#[tokio::test]
#[ignore]
async fn test_lineage_mixed_id_and_name_path() {
    // Some parent URIs have `id` (fast-path) and some don't (name-path).
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let uri_a = put_with_parents(&store, "items/a", &[]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // Strip the `id` from uri_a to force name-path resolution.
    // Use LdsUri::parse + rebuild so we don't depend on query parameter ordering.
    let mut parsed_a = LdsUri::parse(&uri_a).unwrap();
    parsed_a.id = None;
    let uri_a_no_id = parsed_a.to_string();
    assert!(LdsUri::parse(&uri_a_no_id).unwrap().id.is_none(), "uri_a_no_id should have no id");

    // B's parent is uri_a with id (fast-path).
    let uri_b = put_with_parents(&store, "items/b", &[&uri_a]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    // C has two parents: B (with id) and A without id (name-path).
    let meta_c = store
        .put(
            "items/c",
            Bytes::from_static(b"data"),
            ContentType::Json { compression: JsonCompression::None },
            serde_json::json!({ "parents": [&uri_b, &uri_a_no_id] }),
        )
        .await
        .expect("put c");
    let layer = store.write_layer().unwrap();
    let uri_c =
        LdsUri::absolute(layer, &meta_c.name, &meta_c.version, Some(meta_c.id)).to_string();

    let graph = liminal_ds::get_lineage(&[&store], &uri_c, None, None, false, None)
        .await
        .expect("mixed-path lineage should succeed");

    assert_eq!(graph.len(), 3, "should have 3 nodes in graph");

    // C should have 2 parents (one resolved via id-path, one via name-path).
    assert_eq!(graph[&uri_c].parents.len(), 2);

    // Both A and B should be in the graph (A might have a different canonical URI
    // since it was resolved via name-path, but it should still be present).
    let has_a = graph.values().any(|n| n.metadata.name == "items/a");
    let has_b = graph.values().any(|n| n.metadata.name == "items/b");
    assert!(has_a, "graph should contain items/a");
    assert!(has_b, "graph should contain items/b");
}
