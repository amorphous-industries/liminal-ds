use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use liminal_ds::{
    get_lineage, BatchDeleteSpec, ContentType, JsonCompression, LdsUri, LiminalDS, LiminalDsError,
    PrefixEntry,
};
use serde_json::json;
use tempfile::TempDir;

fn file_root(dir: &TempDir) -> String {
    let path = dir.path().canonicalize().expect("absolute temp path");
    format!("file://{}", path.to_str().expect("UTF-8 temp path"))
}

fn binary_type() -> ContentType {
    ContentType::Binary {
        mime_type: "application/octet-stream".to_string(),
    }
}

#[tokio::test]
async fn local_store_round_trip_listing_history_delete_and_lineage() {
    let dir = tempfile::tempdir().expect("temp root");
    let root = file_root(&dir);
    let store = LiminalDS::new(vec![root.clone()])
        .await
        .expect("local store");
    assert!(store
        .list(None, false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());

    let value = json!({"enabled": true, "values": [1, 2, 3]});
    let first = store
        .put_json(
            "config.json",
            &value,
            JsonCompression::None,
            json!({"owner": "test"}),
        )
        .await
        .expect("put JSON");
    let parent_uri =
        LdsUri::absolute(store.write_layer().unwrap(), &first.name, &first.version).to_string();

    let payload = Bytes::from_static(b"\0raw\xff\n");
    let raw = store
        .put(
            "artifacts/raw.bin",
            payload.clone(),
            binary_type(),
            json!({"parents": [parent_uri.clone()]}),
        )
        .await
        .expect("put raw with absolute local parent");
    tokio::time::sleep(Duration::from_millis(2)).await;
    let newer_value = json!({"enabled": false});
    let second = store
        .put_json(
            "config.json",
            &newer_value,
            JsonCompression::Zstd,
            json!({}),
        )
        .await
        .expect("put newer JSON");
    assert!(second.version > first.version);

    // Reopen to verify persisted data rather than only the writing instance.
    let store = LiminalDS::new(vec![root])
        .await
        .expect("reopen local store");
    let (actual, meta, layer) = store.get_json("config.json", None).await.unwrap();
    assert_eq!(actual, newer_value);
    assert_eq!(meta.version, second.version);
    assert_eq!(layer, 0);
    let (actual, meta, layer) = store.get_json(&parent_uri, None).await.unwrap();
    assert_eq!(actual, value);
    assert_eq!(meta.version, first.version);
    assert_eq!(meta.user_metadata, json!({"owner": "test"}));
    assert_eq!(layer, 0);
    let (actual, meta, layer) = store.get("artifacts/raw.bin", None).await.unwrap();
    assert_eq!(actual, payload);
    assert_eq!(meta.version, raw.version);
    assert_eq!(meta.size, payload.len() as u64);
    assert_eq!(layer, 0);

    let batch = store
        .batch_get_raw(&[("artifacts/raw.bin", None), ("missing", None)], Some(2))
        .await;
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].as_ref().unwrap().0, payload);
    assert!(matches!(
        &batch[1],
        Err(LiminalDsError::ItemNotFound { .. })
    ));

    let entries = store
        .list(None, false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].0.name, "artifacts/raw.bin");
    assert_eq!(entries[1].0.version, first.version);
    assert_eq!(entries[2].0.version, second.version);
    assert!(entries
        .iter()
        .all(|(entry, layer)| !entry.is_deleted && *layer == 0));
    let filtered = store
        .list(Some("artifacts/"), false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].0.version, raw.version);

    let prefixes = store
        .list_prefixes(None, false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut directories = Vec::new();
    let mut leaves = Vec::new();
    for entry in prefixes {
        match entry {
            PrefixEntry::Directory { name, .. } => directories.push(name),
            PrefixEntry::Leaf((entry, layer)) => {
                assert_eq!(layer, 0);
                leaves.push(entry.name);
            }
        }
    }
    assert_eq!(directories, vec!["artifacts/"]);
    assert_eq!(leaves, vec!["config.json", "config.json"]);
    let nested = store
        .list_prefixes(Some("artifacts/"), false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(nested.len(), 1);
    assert!(matches!(&nested[0], PrefixEntry::Leaf((entry, 0)) if entry.version == raw.version));

    let history = store
        .get_history("config.json", false)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].0.version, first.version);
    assert_eq!(history[1].0.version, second.version);

    let child_uri =
        LdsUri::absolute(store.write_layer().unwrap(), &raw.name, &raw.version).to_string();
    let graph = get_lineage(&[&store], &child_uri, None, None, false, Some(2))
        .await
        .unwrap();
    assert_eq!(graph.len(), 2);
    assert_eq!(graph[&child_uri].parents, vec![parent_uri.clone()]);
    assert_eq!(graph[&parent_uri].children, vec![child_uri.clone()]);
    assert!(graph[&parent_uri].parents.is_empty());
    assert_eq!(graph[&parent_uri].metadata.version, first.version);

    let delete_uri =
        LdsUri::absolute_unversioned(store.write_layer().unwrap(), &raw.name).to_string();
    store
        .delete(&delete_uri, &raw.version)
        .await
        .expect("delete absolute local URI");
    assert!(matches!(
        store.get("artifacts/raw.bin", None).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
    assert!(store
        .list(Some("artifacts/"), false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .list_prefixes(Some("artifacts/"), false)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .get_history("artifacts/raw.bin", false)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    let deleted = store
        .get_history("artifacts/raw.bin", true)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(deleted.len(), 1);
    assert!(deleted[0].0.is_deleted);
    assert_eq!(deleted[0].0.version, raw.version);
    assert_eq!(deleted[0].1, 0);
}

#[tokio::test]
async fn upper_deletion_wins_with_an_intervening_lower_key() {
    let lower_dir = tempfile::tempdir().unwrap();
    let upper_dir = tempfile::tempdir().unwrap();
    let lower_root = file_root(&lower_dir);
    let lower = LiminalDS::new(vec![lower_root.clone()]).await.unwrap();
    for name in ["a-", "a"] {
        lower
            .put(name, Bytes::from_static(b"data"), binary_type(), json!({}))
            .await
            .unwrap();
    }
    let store = LiminalDS::new(vec![lower_root, file_root(&upper_dir)])
        .await
        .unwrap();
    let (metadata, _) = lower.get_metadata("a", None).await.unwrap();
    store.delete("a", &metadata.version).await.unwrap();
    let entries = store.list(None, false).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(
        entries.iter().map(|(entry, _)| entry.name.as_str()).collect::<Vec<_>>(),
        vec!["a-"]
    );
}

#[tokio::test]
async fn hierarchical_listing_merges_shared_directories_across_two_local_layers() {
    let lower_dir = tempfile::tempdir().unwrap();
    let upper_dir = tempfile::tempdir().unwrap();
    let lower_root = file_root(&lower_dir);
    let lower = LiminalDS::new(vec![lower_root.clone()]).await.unwrap();
    for name in ["sensors/humidity", "sensors/temp", "sensors/temp/indoor"] {
        lower
            .put(name, Bytes::from_static(b"lower"), binary_type(), json!({}))
            .await
            .unwrap();
    }
    let store = LiminalDS::new(vec![lower_root, file_root(&upper_dir)])
        .await
        .unwrap();
    for name in ["sensors/temp/indoor", "sensors/wind/north"] {
        store
            .put(name, Bytes::from_static(b"upper"), binary_type(), json!({}))
            .await
            .unwrap();
    }

    let mut entries = store.list_prefixes(Some("sensors/"), false);
    let mut metadata = store.list_prefixes_with_metadata(Some("sensors/"), false);
    for (name, layer) in [
        ("sensors/humidity", Some(0)),
        ("sensors/temp", Some(0)),
        ("sensors/temp/", None),
        ("sensors/wind/", None),
    ] {
        let entry = entries.try_next().await.unwrap().unwrap();
        let actual = match &entry {
            PrefixEntry::Directory { name, .. } => (name.as_str(), None),
            PrefixEntry::Leaf((entry, layer)) => (entry.name.as_str(), Some(*layer)),
        };
        assert_eq!(actual, (name, layer));

        let entry = metadata.try_next().await.unwrap().unwrap();
        let actual = match &entry {
            PrefixEntry::Directory { name, .. } => (name.as_str(), true),
            PrefixEntry::Leaf(meta) => (meta.name.as_str(), false),
        };
        assert_eq!(actual, (name, layer.is_none()));
    }
    assert!(entries.try_next().await.unwrap().is_none());
    assert!(metadata.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn relative_parent_lineage_is_scoped_to_each_local_store() {
    let left_dir = tempfile::tempdir().unwrap();
    let right_dir = tempfile::tempdir().unwrap();
    let left = LiminalDS::new(vec![file_root(&left_dir)]).await.unwrap();
    let right = LiminalDS::new(vec![file_root(&right_dir)]).await.unwrap();
    let left_base = left
        .put_json(
            "base",
            &json!({"source": "left"}),
            JsonCompression::None,
            json!({"source": "left"}),
        )
        .await
        .unwrap();
    let right_base = right
        .put_json(
            "base",
            &json!({"source": "right"}),
            JsonCompression::None,
            json!({"source": "right"}),
        )
        .await
        .unwrap();

    // Deleting the newest version makes the older live base fresh again.
    tokio::time::sleep(Duration::from_millis(2)).await;
    let newest = left
        .put_json("base", &json!("newest"), JsonCompression::None, json!({}))
        .await
        .unwrap();
    assert!(newest.version > left_base.version);
    left.delete("base", &newest.version).await.unwrap();

    for (index, (store, base, source)) in
        [(&left, &left_base, "left"), (&right, &right_base, "right")]
            .into_iter()
            .enumerate()
    {
        let relative = LdsUri::relative("base", &base.version).to_string();
        let child = store
            .put_json(
                "child",
                &json!(source),
                JsonCompression::None,
                json!({"parents": [relative.clone()]}),
            )
            .await
            .unwrap();
        assert_eq!(child.user_metadata["parents"], json!([relative.clone()]));
        let child_uri =
            LdsUri::absolute(store.write_layer().unwrap(), "child", &child.version).to_string();
        let base_uri =
            LdsUri::absolute(store.write_layer().unwrap(), "base", &base.version).to_string();
        let shallow = get_lineage(&[&left, &right], &child_uri, None, Some(0), false, Some(2))
            .await
            .unwrap();
        assert_eq!(shallow.len(), 1);
        assert_eq!(shallow[&child_uri].parents, vec![relative.clone()]);
        let graph = get_lineage(&[&left, &right], &child_uri, None, None, true, Some(2))
            .await
            .unwrap();
        assert_eq!(graph.len(), 2);
        let child = &graph[&child_uri];
        let parent = &graph[&base_uri];
        assert_eq!(child.store_idx, index);
        assert_eq!(child.layer_idx, 0);
        assert_eq!(child.parents, vec![base_uri.clone()]);
        assert!(child.children.is_empty());
        assert_eq!(parent.store_idx, index);
        assert_eq!(parent.layer_idx, 0);
        assert_eq!(parent.metadata.version, base.version);
        assert_eq!(parent.metadata.user_metadata, base.user_metadata);
        assert!(parent.parents.is_empty());
        assert_eq!(parent.children, vec![child_uri.clone()]);
        assert_eq!(parent.latest_version, Some(base.version));

        let downstream = store
            .put_json(
                "downstream",
                &json!(source),
                JsonCompression::None,
                json!({"parents": [child_uri.clone(), base_uri.clone()]}),
            )
            .await
            .unwrap();
        let downstream_uri =
            LdsUri::absolute(store.write_layer().unwrap(), "downstream", &downstream.version)
                .to_string();
        let graph = get_lineage(
            &[&left, &right],
            &downstream_uri,
            None,
            Some(1),
            false,
            Some(2),
        )
        .await
        .unwrap();
        assert_eq!(graph.len(), 3);
        assert_eq!(graph[&child_uri].parents, vec![base_uri.clone()]);
        let children = &graph[&base_uri].children;
        assert_eq!(children.len(), 2);
        assert!(children.contains(&child_uri));
        assert!(children.contains(&downstream_uri));
    }
}

#[tokio::test]
async fn two_local_layers_newer_upper_wins() {
    let lower_dir = tempfile::tempdir().unwrap();
    let upper_dir = tempfile::tempdir().unwrap();
    let lower_root = file_root(&lower_dir);
    let upper_root = file_root(&upper_dir);
    let lower = LiminalDS::new(vec![lower_root.clone()]).await.unwrap();
    let first = lower
        .put(
            "shared",
            Bytes::from_static(b"lower"),
            binary_type(),
            json!({}),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;

    let store = LiminalDS::new(vec![lower_root, upper_root.clone()])
        .await
        .unwrap();
    let second = store
        .put(
            "shared",
            Bytes::from_static(b"upper"),
            binary_type(),
            json!({}),
        )
        .await
        .unwrap();
    assert!(second.version > first.version);
    let (data, meta, layer) = store.get("shared", None).await.unwrap();
    assert_eq!(data.as_ref(), b"upper");
    assert_eq!(meta.version, second.version);
    assert_eq!(layer, 1);
    let (data, meta, layer) = store.get("shared", Some(&first.version)).await.unwrap();
    assert_eq!(data.as_ref(), b"lower");
    assert_eq!(meta.version, first.version);
    assert_eq!(layer, 0);

    let history = store
        .get_history("shared", false)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!((history[0].0.version, history[0].1), (first.version, 0));
    assert_eq!((history[1].0.version, history[1].1), (second.version, 1));
    let upper = LiminalDS::new(vec![upper_root]).await.unwrap();
    assert_eq!(upper.get("shared", None).await.unwrap().1.version, second.version);
    assert_eq!(lower.get("shared", None).await.unwrap().1.version, first.version);
}

#[tokio::test]
async fn latest_is_newest_live_version_across_local_layers() {
    let lower_dir = tempfile::tempdir().unwrap();
    let upper_dir = tempfile::tempdir().unwrap();
    let lower_root = file_root(&lower_dir);
    let lower = LiminalDS::new(vec![lower_root.clone()]).await.unwrap();
    let first = lower
        .put("item", Bytes::from_static(b"v1"), binary_type(), json!({}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let store = LiminalDS::new(vec![lower_root, file_root(&upper_dir)])
        .await
        .unwrap();
    let second = store
        .put("item", Bytes::from_static(b"v2"), binary_type(), json!({}))
        .await
        .unwrap();
    assert!(second.version > first.version);
    store.delete("item", &second.version).await.unwrap();
    let (metadata, layer) = store.get_metadata("item", None).await.unwrap();
    assert_eq!(metadata.version, first.version);
    assert_eq!(layer, 0);
    store.delete("item", &first.version).await.unwrap();
    assert!(matches!(
        store.get_metadata("item", None).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}

#[tokio::test]
async fn batch_delete_streams_prefix_and_all_version_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    for index in 0..40 {
        store
            .put(&format!("bulk/{index}"), Bytes::from_static(b"data"), binary_type(), json!({}))
            .await
            .unwrap();
    }
    for _ in 0..3 {
        store
            .put("multi", Bytes::from_static(b"data"), binary_type(), json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let outcomes = store.batch_delete(BatchDeleteSpec {
        prefixes: vec!["bulk/"],
        all_versions: vec!["multi"],
        concurrency: Some(4),
        ..Default::default()
    });
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0;
    while let Some(outcome) = outcomes.next().await {
        outcome.result.unwrap();
        assert!(outcome.version.is_some());
        deleted += 1;
    }
    assert_eq!(deleted, 43);
    assert!(store.list(Some("bulk/"), false).try_next().await.unwrap().is_none());
    assert!(matches!(
        store.get("multi", None).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}

#[tokio::test]
async fn absolute_parent_lineage_is_shared_across_local_stores_at_depth_cutoff() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = LiminalDS::new(vec![file_root(&a_dir)]).await.unwrap();
    let b = LiminalDS::new(vec![file_root(&b_dir)]).await.unwrap();
    let parent = a
        .put_json("p", &json!("parent"), JsonCompression::None, json!({}))
        .await
        .unwrap();
    let parent_uri = LdsUri::absolute(a.write_layer().unwrap(), "p", &parent.version).to_string();
    // The written URI resolves to p, but is not its canonical spelling.
    let parent_alias = format!("{parent_uri}&source=lineage");
    let child = b
        .put_json(
            "child",
            &json!("child"),
            JsonCompression::None,
            json!({"parents": [parent_alias.clone()]}),
        )
        .await
        .unwrap();
    let child_uri = LdsUri::absolute(b.write_layer().unwrap(), "child", &child.version).to_string();
    let seed = a
        .put_json(
            "seed",
            &json!("seed"),
            JsonCompression::None,
            json!({"parents": [child_uri.clone(), parent_alias]}),
        )
        .await
        .unwrap();
    let seed_uri = LdsUri::absolute(a.write_layer().unwrap(), "seed", &seed.version).to_string();

    let graph = get_lineage(&[&a, &b], &seed_uri, None, Some(1), false, Some(2))
        .await
        .unwrap();
    assert_eq!(graph.len(), 3);
    assert_eq!(
        graph[&seed_uri].parents,
        vec![child_uri.clone(), parent_uri.clone()]
    );
    assert_eq!(graph[&child_uri].parents, vec![parent_uri.clone()]);
    let children = &graph[&parent_uri].children;
    assert_eq!(children.len(), 2);
    assert!(children.contains(&seed_uri));
    assert!(children.contains(&child_uri));
}

#[tokio::test]
async fn versions_locate_payloads_and_preserve_rapid_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let mut versions = Vec::new();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        let metadata = store.put("item", Bytes::copy_from_slice(payload), binary_type(), json!({})).await.unwrap();
        let version = metadata.version.to_string();
        let tail = version.rsplit_once('.').unwrap().1;
        assert_eq!(std::fs::read(dir.path().join(format!("data/{tail}"))).unwrap(), payload);
        let stored: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.path().join(format!("metadata/{tail}"))).unwrap(),
        ).unwrap();
        assert_eq!(stored["version"], version);
        versions.push((metadata.version, payload));
    }
    assert_ne!(versions[0].0, versions[1].0);
    for (version, payload) in versions {
        assert_eq!(store.get("item", Some(&version)).await.unwrap().0.as_ref(), payload);
    }
}

#[tokio::test]
async fn stored_item_streams_raw_chunks_and_versioned_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let first_payload = Bytes::from_static(b"first version");
    let first = store
        .put("streamed", first_payload.clone(), binary_type(), json!({}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let chunk_size = 8 * 1024 * 1024;
    let payload = Bytes::from(
        (0..2 * chunk_size + 5).map(|index| (index % 251) as u8).collect::<Vec<_>>(),
    );
    let second = store
        .put("streamed", payload.clone(), binary_type(), json!({}))
        .await
        .unwrap();
    assert!(second.version > first.version);

    let (metadata, layer, mut chunks) = store.stream("streamed", None, None).await.unwrap();
    assert_eq!(metadata.version, second.version);
    assert_eq!(metadata.size, payload.len() as u64);
    assert_eq!(layer, 0);
    let mut offset = 0;
    for length in [chunk_size, chunk_size, 5] {
        let chunk = chunks.try_next().await.unwrap().unwrap();
        assert_eq!(chunk.len(), length);
        assert_eq!(chunk.as_ref(), &payload[offset..offset + length]);
        offset += length;
    }
    assert_eq!(offset, payload.len());
    assert!(chunks.try_next().await.unwrap().is_none());

    let size = payload.len() as u64;
    for range in [3..10, size - 3..size + 10, size..size + 10, 5..5] {
        let (_, _, mut chunks) = store
            .stream("streamed", Some(&second.version), Some(range.clone()))
            .await
            .unwrap();
        let mut offset = range.start as usize;
        while let Some(chunk) = chunks.try_next().await.unwrap() {
            assert!(!chunk.is_empty());
            assert_eq!(chunk.as_ref(), &payload[offset..offset + chunk.len()]);
            offset += chunk.len();
        }
        assert_eq!(offset, range.end.min(size) as usize, "range {range:?}");
    }

    let (_, _, mut chunks) = store
        .stream("streamed", Some(&first.version), Some(0..4))
        .await
        .unwrap();
    let mut offset = 0;
    while let Some(chunk) = chunks.try_next().await.unwrap() {
        assert_eq!(chunk.as_ref(), &first_payload[offset..offset + chunk.len()]);
        offset += chunk.len();
    }
    assert_eq!(offset, 4);

    store.delete("streamed", &second.version).await.unwrap();
    assert!(matches!(
        store.stream("streamed", Some(&second.version), None).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}

#[tokio::test]
async fn prefix_labels_merge_across_local_layers_and_listing_shapes() {
    let lower_dir = tempfile::tempdir().unwrap();
    let upper_dir = tempfile::tempdir().unwrap();
    let lower_root = file_root(&lower_dir);
    let lower = LiminalDS::new(vec![lower_root.clone()]).await.unwrap();
    for name in [
        "sensors/temperature.json",
        "sensors/temperature.json/station",
        "sensors/temperature/nested/station",
        "sensors/temperature/station",
    ] {
        lower.put(name, Bytes::from_static(b"reading"), binary_type(), json!({}))
            .await.unwrap();
    }
    for (prefix, labels) in [
        ("sensors/temperature/", &["approved", "restored"][..]),
        ("sensors/temperature.json/", &["json"][..]),
        ("sensors/temperature/nested/", &["nested"][..]),
        ("sensors/empty/", &["empty"][..]),
    ] {
        lower.set_prefix_labels(prefix, labels, &[]).await.unwrap();
    }
    let store = LiminalDS::new(vec![lower_root, file_root(&upper_dir)]).await.unwrap();
    store.set_prefix_labels("sensors/temperature/", &["beta"], &["approved", "restored"])
        .await.unwrap();
    store.set_prefix_labels("sensors/temperature/", &["restored"], &[]).await.unwrap();

    for (store, temperature_labels) in [
        (&lower, vec!["approved", "restored"]),
        (&store, vec!["beta", "restored"]),
    ] {
        for (prefix, labels) in [
            ("sensors/temperature/", temperature_labels.clone()),
            ("sensors/temperature.json/", vec!["json"]),
            ("sensors/temperature/nested/", vec!["nested"]),
            ("sensors/empty/", vec!["empty"]),
        ] {
            assert_eq!(store.get_prefix_labels(prefix).await.unwrap(), labels);
        }
        let mut entries = store.list_prefixes(Some("sensors/"), false);
        let mut metadata = store.list_prefixes_with_metadata(Some("sensors/"), false);
        for (name, labels) in [
            ("sensors/temperature.json", None),
            ("sensors/temperature.json/", Some(vec!["json"])),
            ("sensors/temperature/", Some(temperature_labels.clone())),
        ] {
            let entry = entries.try_next().await.unwrap().unwrap();
            let meta = metadata.try_next().await.unwrap().unwrap();
            match (entry, meta, labels) {
                (PrefixEntry::Directory { name: actual, labels: actual_labels },
                 PrefixEntry::Directory { name: meta_name, labels: meta_labels }, Some(labels)) => {
                    assert_eq!(actual, name);
                    assert_eq!(meta_name, name);
                    assert_eq!(actual_labels, labels);
                    assert_eq!(meta_labels, labels);
                }
                (PrefixEntry::Leaf((entry, layer)), PrefixEntry::Leaf(meta), None) => {
                    assert_eq!(entry.name, name);
                    assert_eq!(entry.version, meta.version);
                    assert_eq!(meta.name, name);
                    assert_eq!(layer, 0);
                }
                actual => panic!("unexpected hierarchical entry: {actual:?}"),
            }
        }
        assert!(entries.try_next().await.unwrap().is_none());
        assert!(metadata.try_next().await.unwrap().is_none());

        let mut entries = store.list_with_labels(Some("sensors/"), false);
        let mut metadata = store.list_with_labels_and_metadata(Some("sensors/"), false);
        let mut leaves = store.list(Some("sensors/"), false);
        for (name, labels) in [
            ("sensors/empty/", Some(vec!["empty"])),
            ("sensors/temperature/", Some(temperature_labels)),
            ("sensors/temperature.json/", Some(vec!["json"])),
            ("sensors/temperature.json", None),
            ("sensors/temperature.json/station", None),
            ("sensors/temperature/nested/", Some(vec!["nested"])),
            ("sensors/temperature/nested/station", None),
            ("sensors/temperature/station", None),
        ] {
            let entry = entries.try_next().await.unwrap().unwrap();
            let meta = metadata.try_next().await.unwrap().unwrap();
            match (entry, meta, labels) {
                (PrefixEntry::Directory { name: actual, labels: actual_labels },
                 PrefixEntry::Directory { name: meta_name, labels: meta_labels }, Some(labels)) => {
                    assert_eq!(actual, name);
                    assert_eq!(meta_name, name);
                    assert_eq!(actual_labels, labels);
                    assert_eq!(meta_labels, labels);
                }
                (PrefixEntry::Leaf((entry, layer)), PrefixEntry::Leaf((meta, meta_layer)), None) => {
                    let (ordinary, ordinary_layer) = leaves.try_next().await.unwrap().unwrap();
                    assert_eq!(entry.name, name);
                    assert_eq!(meta.name, name);
                    assert_eq!(entry.version, ordinary.version);
                    assert_eq!(entry.version, meta.version);
                    assert_eq!(layer, ordinary_layer);
                    assert_eq!(layer, meta_layer);
                }
                actual => panic!("unexpected flat entry: {actual:?}"),
            }
        }
        assert!(entries.try_next().await.unwrap().is_none());
        assert!(metadata.try_next().await.unwrap().is_none());
        assert!(leaves.try_next().await.unwrap().is_none());
    }

    let mut entries = store.list_with_labels(Some("sensors/temperature."), false);
    match entries.try_next().await.unwrap().unwrap() {
        PrefixEntry::Directory { name, labels } => {
            assert_eq!(name, "sensors/temperature.json/");
            assert_eq!(labels, ["json"]);
        }
        actual => panic!("unexpected flat entry: {actual:?}"),
    }
}

#[tokio::test]
async fn prefix_label_limit_allows_replacement_without_partial_changes() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let labels: Vec<_> = (0..16).map(|index| format!("label-{index:02}")).collect();
    let borrowed: Vec<_> = labels.iter().map(String::as_str).collect();
    store.set_prefix_labels("sensors/", &borrowed, &[]).await.unwrap();
    assert_eq!(store.get_prefix_labels("sensors/").await.unwrap(), labels);
    assert!(matches!(
        store.set_prefix_labels("sensors/", &["seventeenth"], &[]).await,
        Err(LiminalDsError::InvalidParameter { .. })
    ));
    assert_eq!(store.get_prefix_labels("sensors/").await.unwrap(), labels);
    store.set_prefix_labels("sensors/", &["replacement"], &["label-00"]).await.unwrap();
    let expected: Vec<_> = labels.into_iter().skip(1)
        .chain(std::iter::once("replacement".to_string())).collect();
    assert_eq!(store.get_prefix_labels("sensors/").await.unwrap(), expected);
}
