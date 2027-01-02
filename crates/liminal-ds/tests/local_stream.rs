use std::{fs, path::Path, time::SystemTime};

use futures_util::TryStreamExt;
use liminal_ds::{
    object_key::{
        data_key, deletion_key, metadata_key, object_key, staging_head_key, staging_prefix,
        staging_segment_key, staging_tail, stream_event_key,
    },
    ContentType, FollowEvent, LdsUri, LdsVersion, LiminalDS, LiminalDsError,
    StagedStreamState, StreamStatus,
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
    let (mut writer, _reader) = store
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
async fn local_stream_reopen_and_commit() {
    let dir = tempfile::tempdir().unwrap();
    let root = file_root(&dir);
    let store = LiminalDS::new(vec![root.clone()]).await.unwrap();
    let name = "reopened/raw.bin";
    let content_type = ContentType::Binary { mime_type: "application/x-stream-test".into() };
    let user_metadata = json!({"owner": "reopen-test"});
    let (mut writer, _reader) = store
        .create_stream(name, content_type.clone(), user_metadata.clone())
        .await.unwrap();
    let version = *writer.version();
    let uri = writer.uri().to_string();
    let mut follower = store.follow_stream(&uri, 0).unwrap();
    for segment in [b"first-".as_slice(), b"second".as_slice()] {
        writer.append(segment);
        writer.sync().await.unwrap();
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), segment),
            _ => panic!("expected original synced bytes"),
        }
    }
    writer.append(b"unsynced");
    drop(writer);
    fs::write(
        dir.path().join(staging_head_key(&version)),
        serde_json::to_vec(&json!({"name": name, "version": version, "length": 6})).unwrap(),
    ).unwrap();

    let reopened = LiminalDS::new(vec![root]).await.unwrap();
    let (mut writer, mut reader) = reopened.reopen_stream(name, &version).await.unwrap();
    // Reading before even an empty sync proves that existing bytes are announced.
    match reader.next().await.unwrap() {
        FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), b"first-"),
        _ => panic!("expected bytes synced before reopen"),
    }
    assert_eq!(writer.sync().await.unwrap(), 12);
    assert_eq!(*writer.version(), version);
    assert_eq!(writer.uri().to_string(), uri);
    writer.append(b"-new");
    assert_eq!(writer.sync().await.unwrap(), 16);
    match follower.next().await.unwrap() {
        FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), b"-new"),
        _ => panic!("expected bytes synced after reopen"),
    }
    writer.commit().await.unwrap();
    let (bytes, metadata, _) = reopened.get(&uri, None).await.unwrap();
    assert_eq!(bytes.as_ref(), b"first-second-new");
    assert_eq!(metadata.version, version);
    assert_eq!(metadata.content_type, content_type);
    assert_eq!(metadata.user_metadata, user_metadata);
}

#[tokio::test]
async fn local_stream_reopen_without_head() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let name = "streams/raw.bin";
    let (writer, _reader) = store
        .create_stream(name, binary_type(), json!({}))
        .await
        .unwrap();
    let version = *writer.version();
    let uri = writer.uri().to_string();
    drop(writer);
    let head = dir.path().join(staging_head_key(&version));
    fs::remove_file(&head).unwrap();

    let mut entries = store.list_uncommitted_streams(None);
    let entry = entries.try_next().await.unwrap().unwrap();
    assert_eq!((entry.name.as_str(), entry.version), (name, version));
    assert_eq!(entry.durable_length, Some(0));
    assert!(entries.try_next().await.unwrap().is_none());
    assert_eq!(store.durable_length(&uri).await.unwrap(), 0);
    assert!(store.read_range(&uri, 0..1).try_next().await.unwrap().is_none());
    assert!(!head.exists());

    let (mut writer, _reader) = store.reopen_stream(name, &version).await.unwrap();
    assert!(head.is_file());
    writer.append(b"resumed");
    writer.sync().await.unwrap();
    assert_eq!(store.durable_length(&uri).await.unwrap(), 7);
    writer.commit().await.unwrap();
    let (bytes, _, _) = store.get(&uri, None).await.unwrap();
    assert_eq!(bytes.as_ref(), b"resumed");
}

#[tokio::test]
async fn local_stream_reopen_rejections() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    for (name, expected) in [
        ("committed", "InvalidParameter"),
        ("deleted", "ItemNotFound"),
        ("never-created", "ItemNotFound"),
        ("missing-segment", "StagingMissing"),
    ] {
        let version = if name == "never-created" {
            LdsVersion::new()
        } else {
            let (mut writer, _reader) = store
                .create_stream(name, binary_type(), json!({}))
                .await.unwrap();
            let version = *writer.version();
            writer.append(b"first");
            writer.sync().await.unwrap();
            writer.append(b"last");
            writer.sync().await.unwrap();
            if name == "missing-segment" {
                drop(writer);
                fs::remove_file(dir.path().join(staging_segment_key(&version, 9))).unwrap();
            } else {
                writer.commit().await.unwrap();
                if name == "deleted" {
                    store.delete(name, &version).await.unwrap();
                }
            }
            version
        };
        let error = match store.reopen_stream(name, &version).await {
            Err(error) => error,
            Ok(_) => panic!("expected {expected} for {name}"),
        };
        assert!(match (expected, error) {
            ("InvalidParameter", LiminalDsError::InvalidParameter { name, reason }) =>
                name == "version" && reason.contains("already committed"),
            ("ItemNotFound", LiminalDsError::ItemNotFound { .. }) => true,
            ("StagingMissing", LiminalDsError::StagingMissing { .. }) => true,
            _ => false,
        }, "expected {expected} for {name}");
    }
}

#[tokio::test]
async fn local_stream_follow_with_reader_notifications() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, mut reader) = store
        .create_stream("follow", binary_type(), json!({}))
        .await
        .unwrap();
    let mut follower = store.follow_stream(&writer.uri().to_string(), 0).unwrap();
    drop(store); // Both handles and the follower own their state.

    for segment in [b"first".as_slice(), b"second".as_slice()] {
        writer.append(segment);
        writer.sync().await.unwrap();
        reader.changed().await;
    }
    for expected in [b"first".as_slice(), b"second".as_slice()] {
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), expected),
            _ => panic!("expected synced bytes"),
        }
        match reader.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), expected),
            _ => panic!("expected synced reader bytes"),
        }
    }
    assert!(matches!(reader.next().await.unwrap(), FollowEvent::Pending));
    assert!(matches!(
        follower.next().await.unwrap(),
        FollowEvent::Pending
    ));

    writer.append(b"third");
    writer.sync().await.unwrap();
    reader.changed().await;
    writer.append(b"tail");
    writer.commit().await.unwrap();
    reader.changed().await;
    // Once closed, repeated waits must also resolve without a new notification.
    reader.changed().await;

    let mut rest = Vec::new();
    loop {
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => rest.extend_from_slice(&bytes),
            FollowEvent::Committed(metadata) => {
                assert_eq!(metadata.size, 20);
                break;
            }
            _ => panic!("expected remaining bytes or commit"),
        }
    }
    assert_eq!(rest, b"thirdtail");
    let mut reader_rest = Vec::new();
    loop {
        match reader.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => reader_rest.extend_from_slice(&bytes),
            FollowEvent::Committed(metadata) => {
                assert_eq!(metadata.size, 20);
                break;
            }
            _ => panic!("expected remaining reader bytes or commit"),
        }
    }
    assert_eq!(reader_rest, rest);
    assert!(matches!(reader.next().await.unwrap(), FollowEvent::Committed(_)));
    for _ in 0..2 {
        assert!(matches!(
            follower.next().await.unwrap(),
            FollowEvent::Committed(_)
        ));
    }
}

#[tokio::test]
async fn local_stream_follow_crosses_commit_after_staging_removal() {
    const MAX_CHUNK: usize = 8 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("cross-commit", binary_type(), json!({}))
        .await
        .unwrap();
    let version = *writer.version();
    let mut follower = store.follow_stream(&writer.uri().to_string(), 0).unwrap();
    writer.append(b"prefix");
    writer.sync().await.unwrap();
    match follower.next().await.unwrap() {
        FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), b"prefix"),
        _ => panic!("expected staged prefix"),
    }
    assert!(matches!(
        follower.next().await.unwrap(),
        FollowEvent::Pending
    ));

    let payload: Vec<u8> = (0..(2 * MAX_CHUNK + 137))
        .map(|offset| (offset % 251) as u8)
        .collect();
    writer.append(&payload);
    writer.sync().await.unwrap();
    writer.commit().await.unwrap();
    // Simulate disposal before the follower resumes, including its head hint.
    fs::remove_dir_all(dir.path().join(staging_prefix(&version))).unwrap();
    fs::remove_file(dir.path().join(staging_head_key(&version))).unwrap();
    // A fresh follower must also read the entire committed payload from zero.
    let uri = LdsUri::absolute(store.write_layer().unwrap(), "cross-commit", &version);
    let mut from_zero = store.follow_stream(&uri.to_string(), 0).unwrap();
    let mut complete = Vec::new();
    loop {
        match from_zero.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => complete.extend_from_slice(&bytes),
            FollowEvent::Committed(_) => break,
            _ => panic!("expected committed data"),
        }
    }
    assert_eq!(&complete[..6], b"prefix");
    assert_eq!(&complete[6..], payload.as_slice());
    let mut offset = 0;
    let mut chunks = 0;
    loop {
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => {
                assert!(!bytes.is_empty());
                assert!(bytes.len() <= MAX_CHUNK);
                assert_eq!(bytes.as_ref(), &payload[offset..offset + bytes.len()]);
                offset += bytes.len();
                chunks += 1;
            }
            FollowEvent::Committed(_) => break,
            _ => panic!("expected committed bytes after staging removal"),
        }
    }
    assert_eq!(offset, payload.len());
    assert!(chunks >= 3);
    assert!(matches!(
        follower.next().await.unwrap(),
        FollowEvent::Committed(_)
    ));
}

#[tokio::test]
async fn local_stream_follow_starts_mid_segment() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("mid-segment", binary_type(), json!({}))
        .await
        .unwrap();
    writer.append(b"abcdef");
    writer.sync().await.unwrap();
    writer.append(b"ghij");
    writer.sync().await.unwrap();
    let mut follower = store.follow_stream(&writer.uri().to_string(), 2).unwrap();
    for expected in [b"cdef".as_slice(), b"ghij".as_slice()] {
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), expected),
            _ => panic!("expected bytes from the requested offset"),
        }
    }
    assert!(matches!(
        follower.next().await.unwrap(),
        FollowEvent::Pending
    ));
    writer.commit().await.unwrap();
    assert!(matches!(
        follower.next().await.unwrap(),
        FollowEvent::Committed(_)
    ));
}

#[tokio::test]
async fn local_stream_follow_deleted_committed_version_is_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("deleted-follow", binary_type(), json!({}))
        .await
        .unwrap();
    let version = *writer.version();
    let mut follower = store.follow_stream(&writer.uri().to_string(), 0).unwrap();
    writer.append(b"committed but deleted before reading");
    writer.commit().await.unwrap();
    store.delete("deleted-follow", &version).await.unwrap();
    // A follower draining staging discovers publication only when it catches up.
    while matches!(follower.next().await.unwrap(), FollowEvent::Bytes(_)) {}
    for _ in 0..3 {
        assert!(matches!(
            follower.next().await.unwrap(),
            FollowEvent::Deleted
        ));
    }
}

async fn assert_stream_ranges(store: &LiminalDS, uri: &str) {
    assert_eq!(store.durable_length(uri).await.unwrap(), 12);
    for (range, expected) in [
        (1..3, b"bc".as_slice()),
        (0..12, b"abcDEFGHijkl".as_slice()),
        (4..10, b"EFGHij".as_slice()),
        (10..20, b"kl".as_slice()),
        (12..20, b"".as_slice()),
        (20..25, b"".as_slice()),
        (4..4, b"".as_slice()),
    ] {
        let bytes = store
            .read_range(uri, range.clone())
            .try_fold(Vec::new(), |mut bytes, chunk| async move {
                bytes.extend_from_slice(&chunk);
                Ok(bytes)
            })
            .await
            .unwrap();
        assert_eq!(bytes, expected, "range {range:?}");
    }
}

#[tokio::test]
async fn local_stream_ranges_before_and_after_commit() {
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("nested");
    fs::create_dir(&nested).unwrap();
    let root = format!(
        "file://{}",
        nested.canonicalize().unwrap().to_str().unwrap()
    );
    let store = LiminalDS::new(vec![root.clone()]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("ranges", binary_type(), json!({}))
        .await
        .unwrap();
    let uri = writer.uri().to_string();
    let version = *writer.version();
    for segment in [b"abc".as_slice(), b"DEFGH".as_slice(), b"ijkl".as_slice()] {
        writer.append(segment);
        writer.sync().await.unwrap();
    }
    // Resolve the writer's URI on a separately opened store with nested roots.
    // The shorter root must not turn the item name into "nested/ranges".
    let reader = LiminalDS::new(vec![file_root(&dir), root]).await.unwrap();
    assert_stream_ranges(&reader, &uri).await;

    for invalid in [
        format!("ranges?version={version}"),
        uri.split_once('?').unwrap().0.to_string(),
    ] {
        assert!(matches!(
            reader.durable_length(&invalid).await,
            Err(LiminalDsError::InvalidLdsUri { .. })
        ));
        for range in [0..0, 0..1] {
            assert!(matches!(
                reader.read_range(&invalid, range).try_next().await,
                Err(LiminalDsError::InvalidLdsUri { .. })
            ));
        }
    }
    let unmatched = format!("lds://s3:unmatched-root/ranges?version={version}");
    assert!(matches!(
        reader.durable_length(&unmatched).await,
        Err(LiminalDsError::ReadLayerMismatch { .. })
    ));
    for range in [0..0, 0..1] {
        assert!(matches!(
            reader.read_range(&unmatched, range).try_next().await,
            Err(LiminalDsError::ReadLayerMismatch { .. })
        ));
    }
    let mut range = reader.read_range(&uri, 1..10);
    let mut bytes = range.try_next().await.unwrap().unwrap().to_vec();
    writer.commit().await.unwrap();
    fs::remove_dir_all(nested.join(staging_prefix(&version))).unwrap();
    fs::remove_file(nested.join(staging_head_key(&version))).unwrap();
    while let Some(chunk) = range.try_next().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, b"bcDEFGHij");
    assert_stream_ranges(&reader, &uri).await;
    store.delete("ranges", &version).await.unwrap();
    assert!(matches!(
        reader.durable_length(&uri).await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
    assert!(matches!(
        reader.read_range(&uri, 0..12).try_next().await,
        Err(LiminalDsError::ItemNotFound { .. })
    ));
}

#[tokio::test]
async fn local_stream_length_hints_and_segment_contiguity() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("hints", binary_type(), json!({}))
        .await
        .unwrap();
    let uri = writer.uri().to_string();
    let version = *writer.version();
    for segment in [b"abc".as_slice(), b"DEFGH".as_slice(), b"ijkl".as_slice()] {
        writer.append(segment);
        writer.sync().await.unwrap();
    }
    let head = dir.path().join(staging_head_key(&version));
    let write_head = |length| {
        fs::write(
            &head,
            serde_json::to_vec(&json!({"name": "hints", "version": version, "length": length}))
                .unwrap(),
        )
        .unwrap();
    };
    write_head(3);
    assert_eq!(store.durable_length(&uri).await.unwrap(), 12);

    write_head(12);
    let last = dir.path().join(staging_segment_key(&version, 12));
    fs::remove_file(&last).unwrap();
    assert_eq!(store.durable_length(&uri).await.unwrap(), 8);

    fs::write(last, b"ijkl").unwrap();
    fs::remove_file(dir.path().join(staging_segment_key(&version, 8))).unwrap();
    // A lagging hint makes the length lookup traverse the missing middle segment.
    write_head(3);
    assert!(matches!(
        store.durable_length(&uri).await,
        Err(LiminalDsError::StagingMissing { .. })
    ));
    let mut chunks = store.read_range(&uri, 1..12);
    assert_eq!(chunks.try_next().await.unwrap().unwrap().as_ref(), b"bc");
    assert!(matches!(
        chunks.try_next().await,
        Err(LiminalDsError::StagingMissing { .. })
    ));
}

#[tokio::test]
async fn local_stream_empty_sync_is_a_noop_and_empty_commit_is_readable() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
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

    let (empty, _reader) = store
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

#[tokio::test]
async fn local_stream_discovery_and_staging_classification() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let user_metadata = json!({"owner": "discovery"});
    let mut streams = Vec::new();
    for name in ["open/live", "published", "deleted", "orphaned"] {
        let (mut writer, _reader) = store
            .create_stream(name, binary_type(), user_metadata.clone())
            .await.unwrap();
        writer.append(b"first");
        writer.sync().await.unwrap();
        writer.append(b"second");
        writer.sync().await.unwrap();
        streams.push(writer);
    }
    let orphaned = streams.pop().unwrap();
    let deleted = streams.pop().unwrap();
    let committed = streams.pop().unwrap();
    let open = streams.pop().unwrap();
    let open_uri = open.uri().to_string();
    let committed_uri = committed.uri().to_string();
    let deleted_uri = deleted.uri().to_string();
    let committed_version = *committed.version();
    let deleted_version = *deleted.version();
    let versions = [
        (*open.version(), "open/live", StagedStreamState::Uncommitted),
        (committed_version, "published", StagedStreamState::Committed),
        (deleted_version, "deleted", StagedStreamState::Committed),
        (*orphaned.version(), "orphaned", StagedStreamState::Orphaned),
    ];
    committed.commit().await.unwrap();
    deleted.commit().await.unwrap();
    store.delete("deleted", &deleted_version).await.unwrap();
    fs::remove_file(dir.path().join(stream_event_key("orphaned", orphaned.version())))
        .unwrap();

    let mut entries = store.list_uncommitted_streams(None);
    let entry = entries.try_next().await.unwrap().unwrap();
    assert!(entries.try_next().await.unwrap().is_none());
    assert_eq!(entry.name, "open/live");
    assert_eq!(entry.version, *open.version());
    assert_eq!(entry.uri.to_string(), open_uri);
    assert_eq!(entry.layer_idx, 0);
    assert_eq!(entry.content_type, binary_type());
    assert_eq!(entry.user_metadata, user_metadata);
    assert_eq!(entry.durable_length, Some(11));
    let mut filtered = store.list_uncommitted_streams(Some("open/"));
    assert_eq!(filtered.try_next().await.unwrap().unwrap().name, "open/live");
    assert!(filtered.try_next().await.unwrap().is_none());
    assert!(store.list_uncommitted_streams(Some("open/live."))
        .try_next().await.unwrap().is_none());

    let mut staged = store.staged_streams(0);
    let mut previous_tail = None;
    for _ in 0..versions.len() {
        let entry = staged.try_next().await.unwrap().unwrap();
        if let Some(previous) = previous_tail {
            assert!(previous < entry.tail);
        }
        let (version, name, state) = versions.iter()
            .find(|(version, _, _)| Some(*version) == entry.version).unwrap();
        assert_eq!(entry.tail, staging_tail(version));
        assert_eq!(entry.name.as_deref(), Some(*name));
        assert_eq!(entry.version, Some(*version));
        assert_eq!(entry.state, *state);
        previous_tail = Some(entry.tail);
    }
    assert!(staged.try_next().await.unwrap().is_none());
    let tail = staging_tail(&committed_version);
    let mut keys = store.staging_keys(0, &tail);
    for expected in [
        staging_head_key(&committed_version),
        staging_segment_key(&committed_version, 5),
        staging_segment_key(&committed_version, 11),
    ] {
        assert_eq!(keys.try_next().await.unwrap(), Some(expected));
    }
    assert!(keys.try_next().await.unwrap().is_none());
    assert_eq!(store.stream_status(&open_uri).await.unwrap(), StreamStatus::Uncommitted);
    assert_eq!(store.stream_status(&committed_uri).await.unwrap(), StreamStatus::Committed);
    assert_eq!(store.stream_status(&deleted_uri).await.unwrap(), StreamStatus::Deleted);
}

#[tokio::test]
async fn local_stream_discovery_during_publication() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (_a, _reader_a) = store
        .create_stream("a", binary_type(), json!({}))
        .await
        .unwrap();
    let (mut b, _reader_b) = store
        .create_stream("b", binary_type(), json!({}))
        .await
        .unwrap();
    let version = *b.version();
    b.append(b"published");

    let mut entries = store.list_uncommitted_streams(None);
    assert_eq!(entries.try_next().await.unwrap().unwrap().name, "a");

    // The listing has already read the index, but the length check has not run for b.
    b.commit().await.unwrap();
    fs::remove_dir_all(dir.path().join(staging_prefix(&version))).unwrap();
    fs::remove_file(dir.path().join(staging_head_key(&version))).unwrap();

    let entry = entries.try_next().await.unwrap().unwrap();
    assert_eq!((entry.name.as_str(), entry.version), ("b", version));
    assert_eq!(entry.durable_length, None);
    assert!(entries.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn local_stream_discovery_deduplicates_copied_layers() {
    let lower = tempfile::tempdir().unwrap();
    let upper = tempfile::tempdir().unwrap();
    let source = LiminalDS::new(vec![file_root(&lower)]).await.unwrap();
    let (mut writer, _reader) = source
        .create_stream("copied/live", binary_type(), json!({"copied": true}))
        .await.unwrap();
    writer.append(b"durable");
    writer.sync().await.unwrap();
    let version = *writer.version();
    for key in [
        stream_event_key("copied/live", &version),
        staging_head_key(&version),
        staging_segment_key(&version, 7),
    ] {
        let destination = upper.path().join(&key);
        fs::create_dir_all(destination.parent().unwrap()).unwrap();
        fs::copy(lower.path().join(key), destination).unwrap();
    }
    let store = LiminalDS::new(vec![file_root(&lower), file_root(&upper)]).await.unwrap();
    let mut entries = store.list_uncommitted_streams(None);
    let entry = entries.try_next().await.unwrap().unwrap();
    assert!(entries.try_next().await.unwrap().is_none());
    assert_eq!(entry.name, "copied/live");
    assert_eq!(entry.version, version);
    assert_eq!(entry.layer_idx, 1);
    assert_eq!(entry.durable_length, Some(7));
    assert_eq!(entry.uri.to_string(),
        LdsUri::absolute(store.layer(1).unwrap(), "copied/live", &version).to_string());

    writer.commit().await.unwrap();
    store.delete("copied/live", &version).await.unwrap();
    assert!(upper.path().join(deletion_key("copied/live", &version)).exists());
    assert!(!upper.path().join(object_key("copied/live", &version)).exists());
    assert!(!upper.path().join(metadata_key(&version)).exists());
    assert!(!upper.path().join(data_key(&version)).exists());
    let uri = entry.uri.to_string();
    assert_eq!(store.stream_status(&uri).await.unwrap(), StreamStatus::Deleted);
    let mut follower = store.follow_stream(&uri, 7).unwrap();
    for _ in 0..3 {
        assert!(matches!(follower.next().await.unwrap(), FollowEvent::Deleted));
    }
}

#[tokio::test]
async fn committed_stream_range_reads_bounded_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let store = LiminalDS::new(vec![file_root(&dir)]).await.unwrap();
    let (mut writer, _reader) = store
        .create_stream("chunked-range", binary_type(), json!({}))
        .await
        .unwrap();
    let uri = writer.uri().to_string();
    let chunk_size = 8 * 1024 * 1024;
    let payload = (0..chunk_size + 17)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    writer.append(&payload);
    writer.commit().await.unwrap();

    let mut chunks = store.read_range(&uri, 0..u64::MAX);
    let mut offset = 0;
    let mut count = 0;
    while let Some(chunk) = chunks.try_next().await.unwrap() {
        assert!(!chunk.is_empty());
        assert!(chunk.len() <= chunk_size);
        assert_eq!(chunk.as_ref(), &payload[offset..offset + chunk.len()]);
        offset += chunk.len();
        count += 1;
    }
    assert_eq!(offset, payload.len());
    assert!(count >= 2);
}
