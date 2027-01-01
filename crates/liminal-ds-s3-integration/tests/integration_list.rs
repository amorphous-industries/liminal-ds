mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::{ContentType, FeatherCompression, JsonCompression, LiminalDS, ListEntry, PrefixEntry};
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
async fn test_get_history() {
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

    let results = store.get_history("readings/x", false).expect("get_history should succeed").try_collect::<Vec<_>>().await.expect("get_history collect");
    assert_eq!(results.len(), 3, "expected 3 versions, got: {}", results.len());
    // Ascending order.
    assert!(results[0].0.version < results[1].0.version);
    assert!(results[1].0.version < results[2].0.version);
}

#[tokio::test]
#[ignore]
async fn test_get_history_not_found() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("LiminalDS::new should succeed");

    let results = store
        .get_history("nonexistent", false)
        .expect("get_history stream")
        .try_collect::<Vec<_>>()
        .await
        .expect("get_history on empty store should return Ok, not an error");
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
async fn test_get_history_dotted_name() {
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

    let results = store.get_history("config.json", false).expect("get_history stream").try_collect::<Vec<_>>().await.expect("get_history should succeed");
    assert_eq!(results.len(), 2, "expected 2 versions of config.json, got: {}", results.len());
    assert!(results[0].0.version < results[1].0.version);
}

#[tokio::test]
#[ignore]
async fn test_get_history_dot_prefix_overlap() {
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

    // get_history("data") should return only the "data" item, not "data.csv"
    let data_versions = store.get_history("data", false).expect("get_history stream").try_collect::<Vec<_>>().await.expect("get_history data");
    assert_eq!(data_versions.len(), 1, "expected 1 version of 'data', got: {}", data_versions.len());
    assert_eq!(data_versions[0].0.name, "data");

    // get_history("data.csv") should return only the "data.csv" item
    let csv_versions = store.get_history("data.csv", false).expect("get_history stream").try_collect::<Vec<_>>().await.expect("get_history data.csv");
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
    let deleted_metadata = store
        .put("delete/this", Bytes::from_static(b"gone"), ContentType::Json { compression: JsonCompression::None }, serde_json::Value::Null)
        .await
        .expect("put delete/this");

    store.delete("delete/this", &deleted_metadata.version).await.expect("delete should succeed");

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

// ---------------------------------------------------------------------------
// list_prefixes() tests
// ---------------------------------------------------------------------------

fn json_ct() -> ContentType {
    ContentType::Json { compression: JsonCompression::None }
}

fn binary_ct() -> ContentType {
    ContentType::Binary {
        mime_type: "application/octet-stream".to_string(),
    }
}

/// Collect prefix entries and split into leaf names (deduplicated) and directory names.
async fn collect_prefix_entries(
    stream: impl futures_util::TryStream<Ok = PrefixEntry<(ListEntry, usize)>, Error = liminal_ds::LiminalDsError>,
) -> (HashSet<String>, HashSet<String>) {
    use futures_util::TryStreamExt;
    let entries: Vec<PrefixEntry<(ListEntry, usize)>> = stream.try_collect().await.expect("collect prefix entries");
    let mut leaves = HashSet::new();
    let mut dirs = HashSet::new();
    for entry in entries {
        match entry {
            PrefixEntry::Leaf((le, _)) => { leaves.insert(le.name); }
            PrefixEntry::Directory { name: d, .. } => { dirs.insert(d); }
        }
    }
    (leaves, dirs)
}

/// Delimited LIST sizes distinguish present labels from removal values.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_labels() {
    let store = LiminalDS::new(vec![test_root()]).await.expect("new");
    store.put("sensors/temperature/station42", Bytes::from_static(b"1"), binary_ct(), serde_json::Value::Null)
        .await.expect("put station");
    store.set_prefix_labels("sensors/temperature/", &["draft"], &[])
        .await.expect("set initial label");
    store.set_prefix_labels("sensors/temperature/", &["approved"], &["draft"])
        .await.expect("replace label");

    let mut entries = store.list_prefixes(Some("sensors/"), false);
    match entries.try_next().await.expect("list prefixes").expect("directory") {
        PrefixEntry::Directory { name, labels } => {
            assert_eq!(name, "sensors/temperature/");
            assert_eq!(labels, ["approved"]);
        }
        PrefixEntry::Leaf(_) => panic!("expected a directory"),
    }
    assert!(entries.try_next().await.expect("end of listing").is_none());
}

/// Basic hierarchy: items at multiple levels produce directory prefixes and leaf entries.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_basic_hierarchy() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("a", Bytes::from_static(b"1"), json_ct(), serde_json::Value::Null).await.expect("put a");
    store.put("foo/b", Bytes::from_static(b"2"), json_ct(), serde_json::Value::Null).await.expect("put foo/b");
    store.put("foo/bar/c", Bytes::from_static(b"3"), json_ct(), serde_json::Value::Null).await.expect("put foo/bar/c");

    let (leaf_names, dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert_eq!(leaf_names, HashSet::from(["a".to_string()]), "expected only 'a' as a leaf");
    assert_eq!(dirs, HashSet::from(["foo/".to_string()]), "expected 'foo/' as the only directory prefix");
}

/// With a prefix filter, only the sub-hierarchy under that prefix is returned.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_with_prefix() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("a", Bytes::from_static(b"1"), json_ct(), serde_json::Value::Null).await.expect("put a");
    store.put("foo/b", Bytes::from_static(b"2"), json_ct(), serde_json::Value::Null).await.expect("put foo/b");
    store.put("foo/bar/c", Bytes::from_static(b"3"), json_ct(), serde_json::Value::Null).await.expect("put foo/bar/c");

    let (leaf_names, dirs) = collect_prefix_entries(store.list_prefixes(Some("foo/"), false)).await;

    assert_eq!(leaf_names, HashSet::from(["foo/b".to_string()]), "expected 'foo/b' as the only leaf");
    assert_eq!(dirs, HashSet::from(["foo/bar/".to_string()]), "expected 'foo/bar/' as the only directory prefix");
}

/// Multiple versions of the same leaf item collapse to a single name in the leaf set.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_leaf_dedup() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("item", Bytes::from_static(b"v1"), json_ct(), serde_json::Value::Null).await.expect("put v1");
    tokio::time::sleep(Duration::from_millis(2)).await;
    store.put("item", Bytes::from_static(b"v2"), json_ct(), serde_json::Value::Null).await.expect("put v2");
    tokio::time::sleep(Duration::from_millis(2)).await;
    store.put("item", Bytes::from_static(b"v3"), json_ct(), serde_json::Value::Null).await.expect("put v3");

    // The stream yields all versions; deduplicate by name to confirm a single logical item.
    let (leaf_names, _dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;
    assert_eq!(leaf_names, HashSet::from(["item".to_string()]), "multiple versions should collapse to a single leaf name");
}

/// Deleted items should not appear in list_prefixes results.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_deletion_markers_excluded() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("alive", Bytes::from_static(b"1"), json_ct(), serde_json::Value::Null).await.expect("put alive");
    let deleted_metadata = store.put("dead", Bytes::from_static(b"2"), json_ct(), serde_json::Value::Null).await.expect("put dead");
    store.delete("dead", &deleted_metadata.version).await.expect("delete dead");

    let (leaf_names, _dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;
    assert_eq!(leaf_names, HashSet::from(["alive".to_string()]), "deleted items should not appear");
}

/// Prefixes from different layers are merged and deduplicated.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_multi_layer_merge() {
    let root0 = test_root();
    let root1 = test_root();

    // Write to layer 0.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.expect("new layer0");
    store0.put("shared", Bytes::from_static(b"l0"), json_ct(), serde_json::Value::Null).await.expect("put shared l0");
    store0.put("only-l0", Bytes::from_static(b"a"), json_ct(), serde_json::Value::Null).await.expect("put only-l0");
    store0.put("dir/x", Bytes::from_static(b"b"), json_ct(), serde_json::Value::Null).await.expect("put dir/x l0");

    tokio::time::sleep(Duration::from_millis(10)).await;

    // Write to layer 1.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.expect("new layer1");
    store1.put("shared", Bytes::from_static(b"l1"), json_ct(), serde_json::Value::Null).await.expect("put shared l1");
    store1.put("only-l1", Bytes::from_static(b"c"), json_ct(), serde_json::Value::Null).await.expect("put only-l1");
    store1.put("dir/y", Bytes::from_static(b"d"), json_ct(), serde_json::Value::Null).await.expect("put dir/y l1");

    // Open combined store.
    let store = LiminalDS::new(vec![root0, root1]).await.expect("new combined");
    let (leaf_names, dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert!(leaf_names.contains("shared"), "shared leaf should appear");
    assert!(leaf_names.contains("only-l0"), "layer-0-only leaf should appear");
    assert!(leaf_names.contains("only-l1"), "layer-1-only leaf should appear");
    assert!(dirs.contains("dir/"), "directory prefix should appear");
    // "shared" should appear exactly once (deduped across layers).
    assert_eq!(
        leaf_names.iter().filter(|n| n.as_str() == "shared").count(),
        1,
        "shared should be deduplicated"
    );
}

/// Cross-layer deletion: higher layer deletes an item, but an older alive
/// version on a lower layer still appears (with include_deleted=false, only
/// deletion markers are filtered — alive versions are retained).
#[tokio::test]
#[ignore]
async fn test_list_prefixes_cross_layer_deletion() {
    let root0 = test_root();
    let root1 = test_root();

    // Layer 0: write a live item.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.expect("new layer0");
    store0.put("doomed", Bytes::from_static(b"alive"), json_ct(), serde_json::Value::Null).await.expect("put doomed");
    store0.put("survivor", Bytes::from_static(b"ok"), json_ct(), serde_json::Value::Null).await.expect("put survivor");

    tokio::time::sleep(Duration::from_millis(10)).await;

    // Layer 1 (higher): write + delete "doomed". The deletion marker
    // suppresses layer 1's version, but layer 0's older alive version
    // is a different (name, version) and still passes through.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.expect("new layer1");
    let deleted_metadata = store1.put("doomed", Bytes::from_static(b"temp"), json_ct(), serde_json::Value::Null).await.expect("put doomed l1");
    store1.delete("doomed", &deleted_metadata.version).await.expect("delete doomed l1");

    // Open combined store.
    let store = LiminalDS::new(vec![root0, root1]).await.expect("new combined");
    let (leaf_names, _dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert!(
        leaf_names.contains("survivor"),
        "survivor should still appear"
    );
    // "doomed" still appears via its alive V0 from layer 0 — the deletion
    // on layer 1 only suppressed layer 1's copy at V1.
    assert!(
        leaf_names.contains("doomed"),
        "doomed should appear — its older alive version from layer 0 is retained"
    );

    // With include_deleted=true, the deletion marker also appears.
    let entries: Vec<PrefixEntry<(ListEntry, usize)>> = store
        .list_prefixes(None, true)
        .try_collect()
        .await
        .expect("list_prefixes include_deleted");
    let doomed_entries: Vec<_> = entries
        .iter()
        .filter_map(|e| match e {
            PrefixEntry::Leaf((le, _)) if le.name == "doomed" => Some(le),
            _ => None,
        })
        .collect();
    assert!(
        doomed_entries.iter().any(|e| e.is_deleted),
        "should see the deletion marker with include_deleted=true"
    );
    assert!(
        doomed_entries.iter().any(|e| !e.is_deleted),
        "should also see the alive version"
    );
}

/// Cross-layer version ordering: lower layer has newer alive version (V2),
/// higher layer has older deleted version (V1). The item should appear in results
/// because the latest version across layers is alive.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_cross_layer_version_ordering() {
    let root0 = test_root();
    let root1 = test_root();

    // Layer 0 (lower): write V1 alive, then delete it.
    let store0 = LiminalDS::new(vec![root0.clone()]).await.expect("new layer0");
    let deleted_metadata = store0.put("item", Bytes::from_static(b"v1"), json_ct(), serde_json::Value::Null).await.expect("put item v1 l0");
    store0.delete("item", &deleted_metadata.version).await.expect("delete item l0");

    tokio::time::sleep(Duration::from_millis(10)).await;

    // Layer 1 (higher): write V2 alive after the deletion.
    let store1 = LiminalDS::new(vec![root1.clone()]).await.expect("new layer1");
    store1.put("item", Bytes::from_static(b"v2"), json_ct(), serde_json::Value::Null).await.expect("put item v2 l1");

    // Combined store: V2 (alive) is newer than the deletion marker, so item should appear.
    let store = LiminalDS::new(vec![root0, root1]).await.expect("new combined");
    let (leaf_names, _dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert!(
        leaf_names.contains("item"),
        "item should appear — newest version across layers is alive"
    );
}

/// Empty store returns no entries.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_empty() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let (leaf_names, dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert!(leaf_names.is_empty(), "empty store should yield no leaf entries");
    assert!(dirs.is_empty(), "empty store should yield no directory prefixes");
}

/// Enough items to trigger multi-page S3 responses (>1000 keys).
#[tokio::test]
#[ignore]
async fn test_list_prefixes_pagination() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    let n = 1100usize;
    let payload = Bytes::from_static(b"x");
    let ct = binary_ct();

    // Put items with bounded concurrency to avoid overwhelming S3.
    let sem = Arc::new(tokio::sync::Semaphore::new(64));
    let mut handles = Vec::with_capacity(n);
    for i in 0..n {
        let s = store.clone();
        let p = payload.clone();
        let c = ct.clone();
        let permit = sem.clone().acquire_owned().await.unwrap();
        let name = format!("item/{:04}", i);
        handles.push(tokio::spawn(async move {
            s.put(&name, p, c, serde_json::Value::Null)
                .await
                .unwrap_or_else(|e| panic!("put {name} failed: {e}"));
            drop(permit);
        }));
    }
    for h in handles {
        h.await.expect("join");
    }

    // At the top level, all items are under "item/", so we expect a single directory prefix.
    let (leaf_names, dirs) = collect_prefix_entries(store.list_prefixes(None, false)).await;

    assert!(leaf_names.is_empty(), "no top-level leaves — all items are under item/");
    assert_eq!(dirs, HashSet::from(["item/".to_string()]), "all 1100 items are under item/");

    // Drill into the prefix — should see all 1100 unique leaf names.
    let (inner_leaves, _inner_dirs) = collect_prefix_entries(store.list_prefixes(Some("item/"), false)).await;
    assert_eq!(inner_leaves.len(), n, "expected {n} leaf entries under item/");
}

// ---------------------------------------------------------------------------
// list_prefixes_with_metadata() tests
// ---------------------------------------------------------------------------

/// Items at multiple hierarchy levels: directory entries yield PrefixEntry::Directory
/// and leaf entries yield PrefixEntry::Leaf with correct SystemMetadata fields.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_with_metadata_mixed() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("top", Bytes::from_static(b"root item"), json_ct(), serde_json::Value::Null).await.expect("put top");
    store.put("sub/leaf", Bytes::from_static(b"nested item"), json_ct(), serde_json::Value::Null).await.expect("put sub/leaf");
    store.put("sub/deep/item", Bytes::from_static(b"deep item"), json_ct(), serde_json::Value::Null).await.expect("put sub/deep/item");

    let entries: Vec<PrefixEntry<liminal_ds::SystemMetadata>> = store
        .list_prefixes_with_metadata(None, false)
        .try_collect()
        .await
        .expect("list_prefixes_with_metadata");

    // Separate into directories and leaves.
    let dirs: Vec<&str> = entries
        .iter()
        .filter_map(|e| if let PrefixEntry::Directory { name: s, .. } = e { Some(s.as_str()) } else { None })
        .collect();
    let leaves: Vec<&liminal_ds::SystemMetadata> = entries
        .iter()
        .filter_map(|e| if let PrefixEntry::Leaf(m) = e { Some(m) } else { None })
        .collect();

    assert!(dirs.contains(&"sub/"), "expected 'sub/' as a directory entry");
    assert_eq!(leaves.len(), 1, "expected exactly one leaf at the top level");

    let leaf = leaves[0];
    assert_eq!(leaf.name, "top", "leaf name should be 'top'");
    assert_eq!(leaf.content_type, json_ct(), "leaf content type should be JSON");
    assert_eq!(leaf.size, b"root item".len() as u64, "leaf size should match payload length");
}

/// Write + delete an item: it should be excluded from list_prefixes_with_metadata results.
#[tokio::test]
#[ignore]
async fn test_list_prefixes_with_metadata_deleted_excluded() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.expect("new");

    store.put("alive", Bytes::from_static(b"keep"), json_ct(), serde_json::Value::Null).await.expect("put alive");
    let deleted_metadata = store.put("gone", Bytes::from_static(b"delete me"), json_ct(), serde_json::Value::Null).await.expect("put gone");
    store.delete("gone", &deleted_metadata.version).await.expect("delete gone");

    let entries: Vec<PrefixEntry<liminal_ds::SystemMetadata>> = store
        .list_prefixes_with_metadata(None, false)
        .try_collect()
        .await
        .expect("list_prefixes_with_metadata");

    let leaf_names: Vec<&str> = entries
        .iter()
        .filter_map(|e| if let PrefixEntry::Leaf(m) = e { Some(m.name.as_str()) } else { None })
        .collect();

    assert!(leaf_names.contains(&"alive"), "alive item should be present");
    assert!(!leaf_names.contains(&"gone"), "deleted item should be excluded");
}
