use bytes::Bytes;
use criticalds::{ContentType, CriticalDsError, CriticalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-critical-ds";

fn test_root() -> String {
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

#[tokio::test]
#[ignore]
async fn test_get_latest() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    store
        .put(
            "data/sensor",
            Bytes::from_static(b"v1"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    // Small sleep so the second put gets a strictly later CdsTimestamp.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    store
        .put(
            "data/sensor",
            Bytes::from_static(b"v2"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    let (data, _meta) = store
        .get("data/sensor", None)
        .await
        .expect("get should succeed");
    assert_eq!(data.as_ref(), b"v2", "latest version should be v2");
}

#[tokio::test]
#[ignore]
async fn test_get_specific_version() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    let first_meta = store
        .put(
            "readings/temp",
            Bytes::from_static(b"first"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("first put should succeed");

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    store
        .put(
            "readings/temp",
            Bytes::from_static(b"second"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("second put should succeed");

    let (data, _meta) = store
        .get("readings/temp", Some(&first_meta.version))
        .await
        .expect("get specific version should succeed");
    assert_eq!(data.as_ref(), b"first", "specific version should return first data");
}

#[tokio::test]
#[ignore]
async fn test_get_not_found() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    let result = store.get("nonexistent/item", None).await;
    assert!(
        matches!(result, Err(CriticalDsError::ItemNotFound { .. })),
        "expected ItemNotFound, got: {:?}",
        result
    );
}

#[tokio::test]
#[ignore]
async fn test_get_respects_deletion() {
    let root = test_root();
    let store = CriticalDS::new(vec![root]).await.expect("CriticalDS::new should succeed");

    store
        .put(
            "sensor",
            Bytes::from_static(b"data"),
            ContentType::Binary { mime_type: "application/octet-stream".to_string() },
            serde_json::Value::Null,
        )
        .await
        .expect("put should succeed");

    store.delete("sensor").await.expect("delete should succeed");

    let result = store.get("sensor", None).await;
    assert!(
        matches!(result, Err(CriticalDsError::ItemNotFound { .. })),
        "expected ItemNotFound after deletion, got: {:?}",
        result
    );
}
