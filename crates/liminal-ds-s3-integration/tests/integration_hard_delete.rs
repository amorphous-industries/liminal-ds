use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::object_key::{data_key, metadata_key};
use liminal_ds::{ContentType, LiminalDS, Location};
use liminal_ds_deleter::{hard_delete, HardDeleteStatus};
use uuid::Uuid;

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
    let mut planned_keys = 0;
    while let Some(outcome) = dry.try_next().await.unwrap() {
        assert_eq!(outcome.name, written[planned].name);
        assert_eq!(outcome.version, written[planned].version.to_string());
        let HardDeleteStatus::Planned { key_count } = outcome.result else {
            panic!("expected a planned version");
        };
        assert_eq!(key_count, 4);
        planned += 1;
        planned_keys += key_count;
    }
    assert_eq!(planned, 3);
    assert_eq!(planned_keys, snapshot.len() + 2);
    let after_dry: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert_eq!(before, after_dry);
    assert_eq!(snapshot_keys().await, snapshot);

    let real = hard_delete(&store, &prefix, false).await.unwrap();
    futures_util::pin_mut!(real);
    let mut removed = 0;
    let mut deleted_keys = 0;
    while let Some(outcome) = real.try_next().await.unwrap() {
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
    assert_eq!(deleted_keys, planned_keys);

    let remaining: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert!(remaining.is_empty(), "remaining entries: {remaining:?}");
    let remaining_keys = snapshot_keys().await;
    assert!(
        remaining_keys.is_empty(),
        "remaining keys: {remaining_keys:?}"
    );
}
