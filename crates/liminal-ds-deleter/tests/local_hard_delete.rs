use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::object_key::{data_key, metadata_key, object_key};
use liminal_ds::{ContentType, LiminalDS};
use liminal_ds_deleter::{hard_delete, HardDeleteStatus};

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
    for _ in 0..3 {
        let metadata = store
            .put(
                "nested/item",
                Bytes::from_static(b"payload"),
                ContentType::Binary {
                    mime_type: "application/octet-stream".to_string(),
                },
                serde_json::Value::Null,
            )
            .await
            .unwrap();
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
        assert_eq!(outcome.name, "nested/item");
        assert_eq!(outcome.version, versions[planned].version.to_string());
        let HardDeleteStatus::Planned { key_count } = outcome.result else {
            panic!("expected a planned version");
        };
        assert_eq!(key_count, 4);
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
    assert_eq!(
        store.get("keep", None).await.unwrap().0,
        Bytes::from_static(b"keep this")
    );

    // Only the unrelated item's files remain, with no nested directories left behind.
    for key in [
        object_key("keep", &keep.version, &keep.id),
        data_key(&keep.id),
        metadata_key(&keep.id),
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
        assert!(outcome.name.starts_with("nested/"));
        let HardDeleteStatus::Removed {
            keys_deleted,
            failed_keys,
        } = outcome.result
        else {
            panic!("expected a removed version");
        };
        assert_eq!(keys_deleted.len(), 4);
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
