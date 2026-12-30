use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use liminal_ds::object_key::{data_key, metadata_key, object_key};
use liminal_ds::{ContentType, LiminalDS};
use liminal_ds_deleter::hard_delete;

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
        .delete("nested/item", Some(&versions[1].version))
        .await
        .unwrap();

    let before = snapshot(&path);
    let dry = hard_delete(&store, "nested/item", true).await.unwrap();
    assert_eq!(dry.items.len(), 1);
    assert_eq!(dry.items[0].versions_found, 3);
    assert_eq!(dry.total_keys_deleted, 11);
    assert_eq!(snapshot(&path), before);

    let real = hard_delete(&store, "nested/item", false).await.unwrap();
    assert_eq!(real.total_keys_deleted, dry.total_keys_deleted);
    assert_eq!(real.total_keys_failed, 0);
    assert!(real.failed_keys.is_empty());
    assert!(real.errors.is_empty());
    assert!(real.items[0].logical_delete_performed);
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
