use bytes::Bytes;
use futures_util::TryStreamExt;
use liminal_ds::object_key::{data_key, metadata_key};
use liminal_ds::{ContentType, LiminalDS, Location};
use liminal_ds_deleter::hard_delete;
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
    store.delete(&second, None).await.unwrap();
    let layer = &store.layers()[0];
    let Location::S3 {
        bucket,
        prefix: key_prefix,
    } = layer.location() else {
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
        prefixes.push(join_key(&data_key(&metadata.id)));
        prefixes.push(join_key(&metadata_key(&metadata.id)));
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
    let narrower = hard_delete(&store, &format!("{first}."), true).await.unwrap();
    assert!(narrower.items.is_empty());

    let dry = hard_delete(&store, &prefix, true).await.unwrap();
    assert_eq!(dry.items.len(), 2);
    assert_eq!(dry.items[0].name, first);
    assert_eq!(dry.items[0].versions_found, 2);
    assert!(dry.items[0].logical_delete_performed);
    assert_eq!(dry.items[1].name, second);
    assert_eq!(dry.items[1].versions_found, 1);
    assert!(!dry.items[1].logical_delete_performed);
    assert_eq!(dry.total_s3_keys_deleted, snapshot.len() + 1);
    assert_eq!(
        dry.items
            .iter()
            .map(|item| item.s3_keys_targeted)
            .sum::<usize>(),
        dry.total_s3_keys_deleted
    );
    assert_eq!(dry.total_s3_keys_failed, 0);
    assert!(dry.failed_keys.is_empty());
    assert!(dry.errors.is_empty());
    let after_dry: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert_eq!(before, after_dry);
    assert_eq!(snapshot_keys().await, snapshot);

    let real = hard_delete(&store, &prefix, false).await.unwrap();
    assert_eq!(real.total_s3_keys_deleted, dry.total_s3_keys_deleted);
    assert_eq!(real.total_s3_keys_failed, 0);
    assert!(real.failed_keys.is_empty());
    assert!(real.errors.is_empty());
    assert!(real.items[0].logical_delete_performed);
    assert!(!real.items[1].logical_delete_performed);

    let remaining: Vec<_> = store.list(Some(&prefix), true).try_collect().await.unwrap();
    assert!(remaining.is_empty(), "remaining entries: {remaining:?}");
    let remaining_keys = snapshot_keys().await;
    assert!(remaining_keys.is_empty(), "remaining keys: {remaining_keys:?}");
}
