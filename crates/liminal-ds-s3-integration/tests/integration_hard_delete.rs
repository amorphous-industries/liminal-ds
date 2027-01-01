use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::object_key::{data_key, metadata_key};
use liminal_ds::{ContentType, LiminalDS, Location};
use liminal_ds_deleter::{
    hard_delete, purge_staging, HardDeleteOutcome, HardDeleteStatus, LabelStatus, StagingStatus,
};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn purge_staging_removes_only_committed_stream_staging() {
    let root = format!("s3://test-liminal-ds/{}", Uuid::new_v4());
    let store = LiminalDS::new(vec![root]).await.unwrap();
    let mut streams = Vec::new();
    for name in ["open", "committed"] {
        let (mut writer, _reader) = store.create_stream(
            name,
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::Value::Null,
        ).await.unwrap();
        writer.append(b"first");
        writer.sync().await.unwrap();
        writer.append(b"second");
        writer.sync().await.unwrap();
        streams.push(writer);
    }
    let committed = streams.pop().unwrap();
    let open = streams.pop().unwrap();
    let committed_version = *committed.version();
    let open_version = *open.version();
    let open_uri = open.uri().to_string();
    committed.commit().await.unwrap();
    let mut outcomes = purge_staging(&store, false).await.unwrap();
    let mut count = 0;
    while let Some(outcome) = outcomes.try_next().await.unwrap() {
        count += 1;
        if outcome.version == Some(open_version) {
            assert!(matches!(outcome.result, StagingStatus::Kept));
        } else {
            assert_eq!(outcome.version, Some(committed_version));
            let StagingStatus::Removed { keys_deleted, failed_keys, failed_key_count } = outcome.result else {
                panic!("expected removed staging");
            };
            assert_eq!(keys_deleted, 3);
            assert!(failed_keys.is_empty());
            assert_eq!(failed_key_count, 0);
        }
    }
    assert_eq!(count, 2);
    let mut remaining = store.staged_streams(0);
    assert_eq!(remaining.try_next().await.unwrap().unwrap().version, Some(open_version));
    assert!(remaining.try_next().await.unwrap().is_none());
    let chunks: Vec<_> = store.read_range(&open_uri, 0..11).try_collect().await.unwrap();
    assert_eq!(chunks.concat(), b"firstsecond");
    assert_eq!(store.get("committed", None).await.unwrap().0.as_ref(), b"firstsecond");
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn hard_delete_removes_all_versions_and_markers() {
    let root = format!("s3://test-liminal-ds/{}", Uuid::new_v4());
    let store = LiminalDS::new(vec![root]).await.unwrap();
    let prefix = format!("hard-delete/{}/", Uuid::new_v4());
    let first = format!("{prefix}first");
    let second = format!("{prefix}second");
    let mut written = Vec::new();
    for name in [&first, &first, &second] {
        let metadata = store
            .put(
                name,
                Bytes::from_static(b"payload"),
                ContentType::Binary {
                    mime_type: "application/octet-stream".to_string(),
                },
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        written.push(metadata);
    }
    store.delete(&second, &written[2].version).await.unwrap();
    store.set_prefix_labels(&prefix, &["approved"], &["draft"]).await.unwrap();
    let mut keys = store.prefix_label_keys(0, &prefix);
    let label_keys = [
        keys.try_next().await.unwrap().unwrap(),
        keys.try_next().await.unwrap().unwrap(),
    ];
    assert!(keys.try_next().await.unwrap().is_none());
    let layer = &store.layers()[0];
    let Location::S3 {
        bucket,
        prefix: key_prefix,
    } = layer.location()
    else {
        panic!("expected S3 location");
    };
    let join_key = |key: &str| {
        if key_prefix.is_empty() {
            key.to_string()
        } else {
            format!("{key_prefix}/{key}")
        }
    };
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let client = aws_sdk_s3::Client::new(&config);
    let before: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert_eq!(before.len(), 3);

    let mut prefixes = vec![format!("{}{prefix}", join_key("objects/"))];
    prefixes.extend(label_keys.iter().map(|entry| join_key(&entry.key)));
    for metadata in &written {
        prefixes.push(join_key(&data_key(&metadata.version)));
        prefixes.push(join_key(&metadata_key(&metadata.version)));
    }
    let snapshot_keys = || async {
        let mut keys = Vec::new();
        for prefix in &prefixes {
            let response = client
                .list_objects_v2()
                .bucket(bucket)
                .prefix(prefix)
                .send()
                .await
                .unwrap();
            keys.extend(
                response
                    .contents()
                    .iter()
                    .map(|object| object.key().unwrap().to_string()),
            );
        }
        keys.sort_unstable();
        keys
    };
    let snapshot = snapshot_keys().await;
    let narrower_target = format!("{first}.");
    let narrower = hard_delete(&store, &narrower_target, true).await.unwrap();
    futures_util::pin_mut!(narrower);
    assert!(narrower.try_next().await.unwrap().is_none());

    let dry = hard_delete(&store, &prefix, true).await.unwrap();
    futures_util::pin_mut!(dry);
    let mut planned = 0;
    let mut planned_labels = 0;
    let mut planned_keys = 0;
    while let Some(outcome) = dry.try_next().await.unwrap() {
        let outcome = match outcome {
            HardDeleteOutcome::Version(outcome) => outcome,
            HardDeleteOutcome::Label(outcome) => {
                assert_eq!(planned, 3);
                assert_eq!(outcome.prefix, prefix);
                assert!(matches!(outcome.result, LabelStatus::Planned));
                planned_labels += 1;
                continue;
            }
        };
        assert_eq!(outcome.name, written[planned].name);
        assert_eq!(outcome.version, written[planned].version.to_string());
        let HardDeleteStatus::Planned { key_count } = outcome.result else {
            panic!("expected a planned version");
        };
        assert_eq!(key_count, 5);
        planned += 1;
        planned_keys += key_count;
    }
    assert_eq!(planned, 3);
    assert_eq!(planned_labels, 2);
    // Three absent start events and two markers for the live versions.
    assert_eq!(planned_keys, snapshot.len() - label_keys.len() + 5);
    let after_dry: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert_eq!(before, after_dry);
    assert_eq!(snapshot_keys().await, snapshot);

    let real = hard_delete(&store, &prefix, false).await.unwrap();
    futures_util::pin_mut!(real);
    let mut removed = 0;
    let mut removed_labels = 0;
    let mut deleted_keys = 0;
    while let Some(outcome) = real.try_next().await.unwrap() {
        let outcome = match outcome {
            HardDeleteOutcome::Version(outcome) => outcome,
            HardDeleteOutcome::Label(outcome) => {
                assert_eq!(removed, 3);
                assert_eq!(outcome.prefix, prefix);
                assert!(matches!(outcome.result, LabelStatus::Removed));
                removed_labels += 1;
                continue;
            }
        };
        assert_eq!(outcome.name, written[removed].name);
        assert_eq!(outcome.version, written[removed].version.to_string());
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
    assert_eq!(removed_labels, 2);
    assert_eq!(deleted_keys, planned_keys);

    let remaining: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert!(remaining.is_empty(), "remaining entries: {remaining:?}");
    let remaining_keys = snapshot_keys().await;
    assert!(
        remaining_keys.is_empty(),
        "remaining keys: {remaining_keys:?}"
    );
}
