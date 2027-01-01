use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::object_key::{
    data_key, metadata_key, object_key, staging_head_key, staging_prefix, stream_event_key,
};
use liminal_ds::{ContentType, LdsUri, LiminalDS, LiminalDsError};
use liminal_ds_deleter::{
    abandon_stream, hard_delete, purge_staging, HardDeleteError, HardDeleteOutcome,
    HardDeleteStatus, LabelStatus, StagingStatus,
};

// Include directory entries and file contents so a dry run must leave everything intact.
fn snapshot(root: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    fn visit(root: &Path, path: &Path, entries: &mut Vec<(PathBuf, Option<Vec<u8>>)>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            let contents = if path.is_dir() {
                None
            } else {
                Some(fs::read(&path).unwrap())
            };
            let directory = contents.is_none();
            entries.push((path.strip_prefix(root).unwrap().to_owned(), contents));
            if directory {
                visit(root, &path, entries);
            }
        }
    }
    let mut entries = Vec::new();
    visit(root, root, &mut entries);
    entries.sort();
    entries
}

#[tokio::test]
async fn hard_delete_removes_all_local_versions_and_preserves_other_items() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())])
        .await
        .unwrap();
    let mut versions = Vec::new();
    for index in 0..3 {
        let metadata = if index == 0 {
            let (mut writer, _reader) = store
                .create_stream(
                    "nested/item",
                    ContentType::Binary {
                        mime_type: "application/octet-stream".to_string(),
                    },
                    serde_json::Value::Null,
                )
                .await
                .unwrap();
            writer.append(b"payload");
            writer.sync().await.unwrap();
            writer.commit().await.unwrap()
        } else {
            store
                .put(
                    "nested/item",
                    Bytes::from_static(b"payload"),
                    ContentType::Binary {
                        mime_type: "application/octet-stream".to_string(),
                    },
                    serde_json::Value::Null,
                )
                .await
                .unwrap()
        };
        versions.push(metadata);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let keep = store
        .put(
            "keep",
            Bytes::from_static(b"keep this"),
            ContentType::Binary {
                mime_type: "application/octet-stream".to_string(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();
    store
        .delete("nested/item", &versions[1].version)
        .await
        .unwrap();

    let before = snapshot(&path);
    let nonmatch = hard_delete(&store, "nested/item.", false).await.unwrap();
    futures_util::pin_mut!(nonmatch);
    assert!(matches!(nonmatch.try_next().await, Ok(None)));
    assert_eq!(snapshot(&path), before);

    let dry = hard_delete(&store, "nested/item", true).await.unwrap();
    futures_util::pin_mut!(dry);
    let mut planned = 0;
    let mut planned_keys = 0;
    while let Some(outcome) = dry.try_next().await.unwrap() {
        let HardDeleteOutcome::Version(outcome) = outcome else {
            panic!("expected version outcome");
        };
        assert_eq!(outcome.name, "nested/item");
        assert_eq!(outcome.version, versions[planned].version.to_string());
        let HardDeleteStatus::Planned { key_count } = outcome.result else {
            panic!("expected a planned version");
        };
        assert_eq!(key_count, 5);
        planned += 1;
        planned_keys += key_count;
    }
    assert_eq!(planned, 3);
    assert_eq!(snapshot(&path), before);

    let real = hard_delete(&store, "nested/item", false).await.unwrap();
    futures_util::pin_mut!(real);
    let mut removed = 0;
    let mut deleted_keys = 0;
    while let Some(outcome) = real.try_next().await.unwrap() {
        let HardDeleteOutcome::Version(outcome) = outcome else {
            panic!("expected version outcome");
        };
        assert_eq!(outcome.name, "nested/item");
        assert_eq!(outcome.version, versions[removed].version.to_string());
        let HardDeleteStatus::Removed {
            keys_deleted,
            failed_keys,
        } = outcome.result
        else {
            panic!("expected a removed version");
        };
        assert!(failed_keys.is_empty());
        deleted_keys += keys_deleted.len();
        removed += 1;
    }
    assert_eq!(removed, 3);
    assert_eq!(deleted_keys, planned_keys);
    for metadata in &versions {
        assert!(!path.join(stream_event_key("nested/item", &metadata.version)).exists());
    }
    // The stream's staging survives hard deletion, but it is no longer a stream.
    assert!(path.join(staging_head_key(&versions[0].version)).exists());
    let stream_uri = LdsUri::absolute(&store.layers()[0], "nested/item", &versions[0].version);
    assert!(matches!(
        store.durable_length(&stream_uri.to_string()).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
    assert_eq!(
        store.get("keep", None).await.unwrap().0,
        Bytes::from_static(b"keep this")
    );

    // Only the unrelated item's published files remain in these directories.
    // Committed staging is handled separately by purge_staging.
    for key in [
        object_key("keep", &keep.version),
        data_key(&keep.version),
        metadata_key(&keep.version),
    ] {
        let relative = Path::new(&key);
        let directory = path.join(relative.parent().unwrap());
        assert!(directory.is_dir());
        let remaining: Vec<_> = fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(remaining, vec![path.join(relative)]);
    }
}

#[tokio::test]
async fn purge_staging_keeps_open_streams_and_removes_committed_and_orphaned_staging() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())])
        .await
        .unwrap();
    let mut streams = Vec::new();
    for name in ["open", "committed", "orphan"] {
        let (mut writer, _reader) = store
            .create_stream(
                name,
                ContentType::Binary {
                    mime_type: "application/octet-stream".into(),
                },
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        writer.append(b"first");
        writer.sync().await.unwrap();
        writer.append(b"second");
        writer.sync().await.unwrap();
        streams.push(writer);
    }
    let orphan = streams.pop().unwrap();
    let committed = streams.pop().unwrap();
    let open = streams.pop().unwrap();
    let versions = [*open.version(), *committed.version(), *orphan.version()];
    let open_uri = open.uri().to_string();
    committed.commit().await.unwrap();
    fs::remove_file(path.join(stream_event_key("orphan", orphan.version()))).unwrap();
    let before = snapshot(&path);

    let mut dry = purge_staging(&store, true).await.unwrap();
    let mut planned = 0;
    let mut kept = 0;
    while let Some(outcome) = dry.try_next().await.unwrap() {
        if outcome.version == Some(versions[0]) {
            kept += 1;
            assert!(matches!(outcome.result, StagingStatus::Kept));
        } else {
            assert!(matches!(outcome.result, StagingStatus::Planned { key_count: 3 }));
            planned += 1;
        }
    }
    assert_eq!((kept, planned), (1, 2));
    assert_eq!(snapshot(&path), before);

    let mut real = purge_staging(&store, false).await.unwrap();
    let mut removed = 0;
    let mut kept = 0;
    while let Some(outcome) = real.try_next().await.unwrap() {
        if outcome.version == Some(versions[0]) {
            kept += 1;
            assert!(matches!(outcome.result, StagingStatus::Kept));
        } else {
            let StagingStatus::Removed { keys_deleted, failed_keys, failed_key_count } = outcome.result else {
                panic!("expected removed staging");
            };
            assert_eq!(keys_deleted, 3);
            assert!(failed_keys.is_empty());
            assert_eq!(failed_key_count, 0);
            removed += 1;
        }
    }
    assert_eq!((kept, removed), (1, 2));
    // Purging removes only staging, not the committed data or its start event.
    let expected: Vec<_> = before.into_iter().filter(|(key, _)| {
        ![versions[1], versions[2]].iter().any(|version| {
            key.starts_with(staging_prefix(version).trim_end_matches('/'))
                || key == Path::new(&staging_head_key(version))
        })
    }).collect();
    assert_eq!(snapshot(&path), expected);
    let chunks: Vec<_> = store.read_range(&open_uri, 0..11).try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"firstsecond");
    assert_eq!(store.get("committed", None).await.unwrap().0.as_ref(), b"firstsecond");
}

#[tokio::test]
async fn abandon_stream_plans_then_removes_open_stream_and_refuses_committed_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())])
        .await
        .unwrap();
    let (mut writer, _reader) = store.create_stream(
        "open",
        ContentType::Binary { mime_type: "application/octet-stream".into() },
        serde_json::Value::Null,
    ).await.unwrap();
    writer.append(b"payload");
    writer.sync().await.unwrap();
    let version = *writer.version();
    let uri = writer.uri().to_string();
    drop(writer);
    let before = snapshot(&path);
    let dry = abandon_stream(&store, &uri, true).await.unwrap();
    assert!(matches!(dry.result, StagingStatus::Planned { key_count: 3 }));
    assert_eq!(snapshot(&path), before);

    let real = abandon_stream(&store, &uri, false).await.unwrap();
    assert_eq!(real.name.as_deref(), Some("open"));
    assert_eq!(real.version, Some(version));
    let StagingStatus::Removed { keys_deleted, failed_keys, failed_key_count } = real.result else {
        panic!("expected abandoned stream");
    };
    assert_eq!(keys_deleted, 3);
    assert!(failed_keys.is_empty());
    assert_eq!(failed_key_count, 0);
    assert!(!path.join(stream_event_key("open", &version)).exists());
    assert!(!path.join(staging_head_key(&version)).exists());
    assert!(!path.join(staging_prefix(&version)).exists());
    assert!(store.list_uncommitted_streams(None).try_next().await.unwrap().is_none());

    let (mut committed, _reader) = store.create_stream(
        "committed",
        ContentType::Binary { mime_type: "application/octet-stream".into() },
        serde_json::Value::Null,
    ).await.unwrap();
    committed.append(b"keep");
    let uri = committed.uri().to_string();
    committed.commit().await.unwrap();
    let before = snapshot(&path);
    assert!(matches!(abandon_stream(&store, &uri, false).await, Err(HardDeleteError::InvalidTarget(_))));
    assert_eq!(snapshot(&path), before);
}

#[tokio::test]
async fn hard_delete_removes_versions_across_multiple_batches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())])
        .await
        .unwrap();
    for index in 0..300 {
        store
            .put(
                &format!("nested/item-{}", index % 5),
                Bytes::from_static(b"payload"),
                ContentType::Binary {
                    mime_type: "application/octet-stream".to_string(),
                },
                serde_json::Value::Null,
            )
            .await
            .unwrap();
    }

    let outcomes = hard_delete(&store, "nested/", false).await.unwrap();
    futures_util::pin_mut!(outcomes);
    let mut removed = 0;
    while let Some(outcome) = outcomes.try_next().await.unwrap() {
        let HardDeleteOutcome::Version(outcome) = outcome else {
            panic!("expected version outcome");
        };
        assert!(outcome.name.starts_with("nested/"));
        let HardDeleteStatus::Removed {
            keys_deleted,
            failed_keys,
        } = outcome.result
        else {
            panic!("expected a removed version");
        };
        assert_eq!(keys_deleted.len(), 5);
        assert!(failed_keys.is_empty());
        removed += 1;
    }
    assert_eq!(removed, 300);
    assert!(store
        .list(Some("nested/"), true)
        .try_next()
        .await
        .unwrap()
        .is_none());
    assert!(!path.join("objects/nested").exists());
    assert!(snapshot(&path)
        .iter()
        .all(|(_, contents)| contents.is_none()));
}

#[tokio::test]
async fn hard_delete_removes_prefix_labels_after_versions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())]).await.unwrap();
    for name in ["sensors/temperature/item", "sensors/humidity/item"] {
        store.put(
            name, Bytes::from_static(b"payload"),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        ).await.unwrap();
    }
    store.set_prefix_labels("sensors/temperature/", &["approved"], &["draft"]).await.unwrap();
    store.set_prefix_labels("sensors/temperature/nested/", &["reviewed"], &[]).await.unwrap();
    store.set_prefix_labels("sensors/humidity/", &["approved"], &[]).await.unwrap();
    let before = snapshot(&path);
    let mut keys = store.prefix_label_keys(0, "sensors/temperature/");
    let entries = [
        keys.try_next().await.unwrap().unwrap(),
        keys.try_next().await.unwrap().unwrap(),
        keys.try_next().await.unwrap().unwrap(),
    ];
    assert!(keys.try_next().await.unwrap().is_none());
    let expected = [
        ("sensors/temperature/", "approved"),
        ("sensors/temperature/", "draft"),
        ("sensors/temperature/nested/", "reviewed"),
    ];
    for (entry, expected) in entries.iter().zip(expected) {
        assert_eq!((entry.prefix.as_str(), entry.label.as_str()), expected);
        assert!(path.join(&entry.key).is_file());
    }

    let mut dry = hard_delete(&store, "sensors/temperature/", true).await.unwrap();
    let mut planned = 0;
    while let Some(outcome) = dry.try_next().await.unwrap() {
        if let HardDeleteOutcome::Label(outcome) = outcome {
            assert!(matches!(outcome.result, LabelStatus::Planned));
            assert_eq!((outcome.prefix.as_str(), outcome.label.as_str()), expected[planned]);
            planned += 1;
        }
    }
    assert_eq!(planned, 3);
    assert_eq!(snapshot(&path), before);

    let mut real = hard_delete(&store, "sensors/temperature/", false).await.unwrap();
    let mut versions = 0;
    let mut removed = 0;
    while let Some(outcome) = real.try_next().await.unwrap() {
        match outcome {
            HardDeleteOutcome::Version(outcome) => {
                assert_eq!(removed, 0, "versions must precede labels");
                assert!(matches!(outcome.result, HardDeleteStatus::Removed { ref failed_keys, .. } if failed_keys.is_empty()));
                versions += 1;
            }
            HardDeleteOutcome::Label(outcome) => {
                assert_eq!(versions, 1);
                assert!(matches!(outcome.result, LabelStatus::Removed));
                assert_eq!((outcome.prefix.as_str(), outcome.label.as_str()), expected[removed]);
                removed += 1;
            }
        }
    }
    assert_eq!((versions, removed), (1, 3));
    for entry in entries {
        assert!(!path.join(entry.key).exists());
    }
    let mut humidity = store.prefix_label_keys(0, "sensors/humidity/");
    let humidity_key = humidity.try_next().await.unwrap().unwrap().key;
    assert!(path.join(&humidity_key).is_file());
    assert!(humidity.try_next().await.unwrap().is_none());
    assert_eq!(store.get_prefix_labels("sensors/humidity/").await.unwrap(), vec!["approved"]);

    let before_nonmatch = snapshot(&path);
    let mut nonmatch = hard_delete(&store, "sensors/humidity.", false).await.unwrap();
    assert!(nonmatch.try_next().await.unwrap().is_none());
    assert_eq!(snapshot(&path), before_nonmatch);
    assert!(path.join(humidity_key).is_file());
}

#[tokio::test]
async fn hard_delete_keeps_labels_when_version_removal_is_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    let store = LiminalDS::new(vec![format!("file://{}", path.display())]).await.unwrap();
    let metadata = store.put(
        "sensors/temperature/item", Bytes::from_static(b"payload"),
        ContentType::Binary { mime_type: "application/octet-stream".into() },
        serde_json::Value::Null,
    ).await.unwrap();
    store.set_prefix_labels("sensors/temperature/", &["approved"], &["draft"]).await.unwrap();
    let mut keys = store.prefix_label_keys(0, "sensors/temperature/");
    let entries = [
        keys.try_next().await.unwrap().unwrap(),
        keys.try_next().await.unwrap().unwrap(),
    ];
    assert!(keys.try_next().await.unwrap().is_none());
    let labels_before = entries.map(|entry| {
        let file = path.join(entry.key);
        let contents = fs::read(&file).unwrap();
        (file, contents)
    });
    let blocked = path.join(data_key(&metadata.version));
    fs::remove_file(&blocked).unwrap();
    fs::create_dir(&blocked).unwrap();
    fs::write(blocked.join("blocker"), b"cannot remove as a file").unwrap();

    let mut outcomes = hard_delete(&store, "sensors/temperature/", false).await.unwrap();
    let mut versions = 0;
    while let Some(outcome) = outcomes.try_next().await.unwrap() {
        let HardDeleteOutcome::Version(outcome) = outcome else {
            panic!("an incomplete run must not remove labels");
        };
        let HardDeleteStatus::Removed { failed_keys, .. } = outcome.result else {
            panic!("expected attempted version removal");
        };
        assert_eq!(failed_keys, vec![data_key(&metadata.version)]);
        versions += 1;
    }
    assert_eq!(versions, 1);
    for (file, contents) in labels_before {
        assert_eq!(fs::read(file).unwrap(), contents);
    }
}
