use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::{stream, StreamExt, TryStreamExt};
use liminal_ds_s3_backend::S3Storage;
use liminal_ds_storage::{Storage, StorageError, StorageObject};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

async fn storage() -> (S3Storage, String) {
    let prefix = format!("storage-integration/{}", Uuid::new_v4());
    let store = S3Storage::new(&[(TEST_BUCKET, prefix.as_str())])
        .await
        .pop()
        .expect("one storage root");
    (store, prefix)
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn service_time_reports_the_service_clock() {
    let (store, _) = storage().await;
    // No object is written: the HEAD's error response must still supply Date.
    let service = store
        .service_time()
        .await
        .unwrap()
        .expect("S3 service clock");
    assert_eq!(service.resolution, Duration::from_secs(1));
    let now = SystemTime::now();
    let difference = now
        .duration_since(service.time)
        .unwrap_or_else(|error| error.duration());
    assert!(difference < Duration::from_secs(5));
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn list_returns_relative_keys_sizes_and_exclusive_start_after() {
    let (store, _) = storage().await;
    let objects = [("items/a", 0usize), ("items/b", 17), ("items/c", 1025)];
    for (key, size) in objects {
        store.put(key, Bytes::from(vec![42; size])).await.unwrap();
    }
    store
        .put("outside", Bytes::from_static(b"not in prefix"))
        .await
        .unwrap();

    let mut all = store.list("items/", None);
    for (key, size) in objects {
        let object = all.try_next().await.unwrap().expect("listed object");
        assert_eq!(object.key, key);
        assert_eq!(object.size, size as u64);
    }
    assert!(all.try_next().await.unwrap().is_none());

    let mut after = store.list("items/", Some("items/b"));
    let object = after.try_next().await.unwrap().expect("last object");
    assert_eq!(object.key, "items/c");
    assert_eq!(object.size, 1025);
    assert!(after.try_next().await.unwrap().is_none());
    assert!(store
        .list("items/", Some("items/c"))
        .try_next()
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn get_range_returns_middle_whole_and_empty_ranges() {
    let (store, _) = storage().await;
    let data = Bytes::from_static(b"0123456789abcdef");
    store.put("range", data.clone()).await.unwrap();

    assert_eq!(
        store.get_range("range", 3..11).await.unwrap(),
        data.slice(3..11)
    );
    assert_eq!(
        store
            .get_range("range", 0..data.len() as u64)
            .await
            .unwrap(),
        data
    );
    for range in [0..0, 7..7, 16..16] {
        assert!(store.get_range("range", range).await.unwrap().is_empty());
    }
}

// Distinct, nonuniform payloads expose ordering, duplication and boundary errors.
async fn compose_and_check(store: &dyn Storage, sizes: &[usize]) {
    let mut sources = Vec::new();
    let mut expected = Vec::new();
    for (index, &size) in sizes.iter().enumerate() {
        let key = if index == 0 {
            "sources/space + percent% question? hash# café".to_string()
        } else {
            format!("sources/{index}")
        };
        let payload: Vec<u8> = (0..size)
            .map(|offset| ((offset * 31 + index * 47) % 251) as u8)
            .collect();
        expected.extend_from_slice(&payload);
        store.put(&key, Bytes::from(payload)).await.unwrap();
        sources.push(StorageObject {
            key,
            size: size as u64,
        });
    }
    let sources = stream::iter(sources.into_iter().map(Ok::<_, StorageError>)).boxed();
    store.compose("composed", sources).await.unwrap();
    assert_eq!(store.get("composed").await.unwrap().as_ref(), expected);
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn compose_mixed_large_and_small_sources_is_byte_exact() {
    let (store, _) = storage().await;
    let mut sizes = vec![6 * 1024 * 1024, 1024, 1024, 7 * 1024 * 1024, 2 * 1024];
    sizes.extend([700 * 1024; 12]);
    sizes.push(0);
    compose_and_check(&store, &sizes).await;
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn compose_total_below_multipart_minimum_is_byte_exact() {
    let (store, _) = storage().await;
    compose_and_check(&store, &[1024, 2048, 3072]).await;
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn compose_zero_sources_creates_empty_object() {
    let (store, _) = storage().await;
    // Also ensure composing nothing replaces an existing destination.
    store
        .put("composed", Bytes::from_static(b"previous contents"))
        .await
        .unwrap();
    store
        .compose(
            "composed",
            stream::empty::<Result<StorageObject, StorageError>>().boxed(),
        )
        .await
        .unwrap();
    assert!(store.get("composed").await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn tag_disposable_is_visible_in_aws_get_object_tagging() {
    let (store, prefix) = storage().await;
    let key = "tagged";
    store
        .put(key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    store.tag_disposable(key).await.unwrap();

    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let client = aws_sdk_s3::Client::new(&config);
    let response = client
        .get_object_tagging()
        .bucket(TEST_BUCKET)
        .key(format!("{prefix}/{key}"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.tag_set().len(), 1);
    assert!(response
        .tag_set()
        .iter()
        .any(|tag| tag.key() == "lds-staging" && tag.value() == "committed"));
    assert_eq!(store.get(key).await.unwrap().as_ref(), b"payload");
}
