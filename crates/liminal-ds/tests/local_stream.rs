use std::{fs, path::Path, time::SystemTime};

use futures_util::TryStreamExt;
use liminal_ds::{
    object_key::{
        data_key, metadata_key, object_key, staging_head_key, staging_prefix, staging_segment_key,
        stream_event_key,
    },
    ContentType, LdsUri, LdsVersion, LiminalDS,
};
use serde_json::{json, Value};
use tempfile::TempDir;

fn file_root(dir: &TempDir) -> String {
    format!(
        "file://{}",
        dir.path().canonicalize().unwrap().to_str().unwrap()
    )
}

fn binary_type() -> ContentType {
    ContentType::Binary {
        mime_type: "application/octet-stream".to_string(),
    }
}

fn file_count(path: &Path) -> usize {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => panic!("read staging directory: {error}"),
    };
    entries
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                file_count(&path)
            } else {
                1
            }
        })
        .sum()
}

fn file_state(path: &Path) -> (Vec<u8>, SystemTime) {
    (
        fs::read(path).unwrap(),
        fs::metadata(path).unwrap().modified().unwrap(),
    )
}

async fn assert_unpublished(store: &LiminalDS, dir: &TempDir, name: &str, version: &LdsVersion) {
    for key in [
        object_key(name, version),
        data_key(version),
        metadata_key(version),
    ] {
        assert!(!dir.path().join(key).exists());
    }
    assert!(store.list(None, false).try_next().await.unwrap().is_none());
    assert!(store
        .get_history(name, false)
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn local_stream_sync_and_commit_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let root = file_root(&dir);
    let store = LiminalDS::new(vec![root.clone()]).await.unwrap();
    let name = "streams/raw.bin";
    let user_metadata = json!({"owner": "stream-test"});
    let mut writer = store
        .create_stream(name, binary_type(), user_metadata.clone())
        .await
        .unwrap();
    let version = *writer.version();
    let uri = writer.uri();
    assert_eq!(
        uri.to_string(),
        LdsUri::absolute(store.write_layer().unwrap(), name, &version).to_string()
    );
    let head = dir.path().join(staging_head_key(&version));
    let staging = dir.path().join(staging_prefix(&version));
    assert_eq!(file_count(&staging), 0);
    let head_json: Value = serde_json::from_slice(&fs::read(&head).unwrap()).unwrap();
    assert_eq!(
        head_json,
        json!({"name": name, "version": version, "length": 0})
    );
    let event: Value = serde_json::from_slice(
        &fs::read(dir.path().join(stream_event_key(name, &version))).unwrap(),
    )
    .unwrap();
    assert_eq!(
        event,
        json!({"content_type": binary_type(), "user_metadata": user_metadata})
    );
    assert_unpublished(&store, &dir, name, &version).await;

    writer.append(b"\0first");
    writer.append(b"\xff");
    assert_eq!(writer.sync().await.unwrap(), 7);
    let first_segment = dir.path().join(staging_segment_key(&version, 7));
    assert_eq!(fs::read(&first_segment).unwrap(), b"\0first\xff");
    assert_eq!(file_count(&staging), 1);
    assert_unpublished(&store, &dir, name, &version).await;
    writer.append(b"second");
    assert_eq!(writer.sync().await.unwrap(), 13);
    assert_eq!(
        fs::read(dir.path().join(staging_segment_key(&version, 13))).unwrap(),
        b"second"
    );
    assert_eq!(fs::read(&first_segment).unwrap(), b"\0first\xff");
    assert_eq!(file_count(&staging), 2);
    writer.append(b"tail");
    assert_unpublished(&store, &dir, name, &version).await;

    let committed = writer.commit().await.unwrap();
    assert_eq!(committed.name, name);
    assert_eq!(committed.version, version);
    assert_eq!(committed.size, 17);
    assert_eq!(committed.content_type, binary_type());
    assert_eq!(committed.user_metadata, user_metadata);
    let store = LiminalDS::new(vec![root]).await.unwrap();
    let (bytes, metadata, layer) = store.get(&uri.to_string(), None).await.unwrap();
    assert_eq!(bytes.as_ref(), b"\0first\xffsecondtail");
    assert_eq!(
        serde_json::to_value(metadata).unwrap(),
        serde_json::to_value(&committed).unwrap()
    );
    assert_eq!(layer, 0);
    let mut entries = store.list(None, false);
    let (entry, layer) = entries.try_next().await.unwrap().unwrap();
    assert_eq!(
        (entry.name.as_str(), entry.version, layer),
        (name, version, 0)
    );
    assert!(entries.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn local_stream_empty_sync_is_a_noop_and_empty_commit_is_readable() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let mut writer = store
        .create_stream("empty-sync", binary_type(), json!({}))
        .await
        .unwrap();
    let version = *writer.version();
    let head = dir.path().join(staging_head_key(&version));
    let staging = dir.path().join(staging_prefix(&version));
    writer.append(b"payload");
    assert_eq!(writer.sync().await.unwrap(), 7);
    assert_eq!(file_count(&staging), 1);
    fs::File::options()
        .write(true)
        .open(&head)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH)
        .unwrap();
    let head_before = file_state(&head);

    assert_eq!(writer.sync().await.unwrap(), 7);
    assert_eq!(file_state(&head), head_before);
    assert_eq!(file_count(&staging), 1);
    assert_eq!(
        fs::read(dir.path().join(staging_segment_key(&version, 7))).unwrap(),
        b"payload"
    );

    writer.append(b"second");
    assert_eq!(writer.sync().await.unwrap(), 13);
    assert_eq!(file_count(&staging), 2);
    let committed = writer.commit().await.unwrap();
    assert_eq!(committed.version, version);
    assert_eq!(committed.size, 13);
    assert_eq!(
        store.get("empty-sync", None).await.unwrap().0.as_ref(),
        b"payloadsecond"
    );

    let empty = store
        .create_stream("empty-commit", binary_type(), json!({"empty": true}))
        .await
        .unwrap();
    let version = *empty.version();
    let uri = empty.uri();
    let metadata = empty.commit().await.unwrap();
    assert_eq!(metadata.version, version);
    assert_eq!(metadata.size, 0);
    assert_eq!(metadata.user_metadata, json!({"empty": true}));
    let (bytes, read_metadata, _) = store.get(&uri.to_string(), None).await.unwrap();
    assert!(bytes.is_empty());
    assert_eq!(
        serde_json::to_value(read_metadata).unwrap(),
        serde_json::to_value(metadata).unwrap()
    );
}
