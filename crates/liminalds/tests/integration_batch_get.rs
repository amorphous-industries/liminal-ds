use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use liminalds::{ArrowCompression, ContentType, LiminalDS, LdsUri};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

fn test_root() -> String {
    format!("s3://{}/{}", TEST_BUCKET, Uuid::new_v4())
}

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
        ],
    )
    .unwrap()
}

// ---------------------------------------------------------------------------
// batch_get_raw
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_single_item() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    store
        .put(
            "batch/item",
            Bytes::from_static(b"hello"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    let uri = LdsUri::relative_unversioned("batch/item");
    let results = store.batch_get_raw(&[uri], None).await;
    assert_eq!(results.len(), 1);
    let (data, got_meta, _layer) = results.into_iter().next().unwrap().unwrap();
    assert_eq!(data.as_ref(), b"hello");
    assert_eq!(got_meta.name, "batch/item");
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_ordering_preserved() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    for i in 0..5u8 {
        store
            .put(
                &format!("order/item{i}"),
                Bytes::from(vec![i]),
                ContentType::Binary {
                    mime_type: "application/octet-stream".into(),
                },
                serde_json::Value::Null,
            )
            .await
            .unwrap();
    }

    let uris: Vec<LdsUri> = (0..5u8)
        .map(|i| LdsUri::relative_unversioned(&format!("order/item{i}")))
        .collect();

    let results = store.batch_get_raw(&uris, None).await;
    assert_eq!(results.len(), 5);
    for (i, result) in results.into_iter().enumerate() {
        let (data, _, _) = result.unwrap();
        assert_eq!(data.as_ref(), &[i as u8], "result at index {i} had wrong data");
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    store
        .put(
            "partial/exists",
            Bytes::from_static(b"data"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    let uris = vec![
        LdsUri::relative_unversioned("partial/exists"),
        LdsUri::relative_unversioned("partial/missing"),
    ];

    let results = store.batch_get_raw(&uris, None).await;
    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok(), "existing item should succeed");
    assert!(results[1].is_err(), "missing item should produce per-item error");
}

#[tokio::test]
#[ignore]
async fn test_batch_get_raw_versioned_and_unversioned_uris() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let meta = store
        .put(
            "ver/item",
            Bytes::from_static(b"v1"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    store
        .put(
            "ver/item",
            Bytes::from_static(b"v2"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    let uris = vec![
        LdsUri::relative("ver/item", &meta.version), // pinned to v1
        LdsUri::relative_unversioned("ver/item"),     // latest = v2
    ];

    let results = store.batch_get_raw(&uris, None).await;
    assert_eq!(results.len(), 2);
    let (data0, _, _) = results[0].as_ref().unwrap();
    let (data1, _, _) = results[1].as_ref().unwrap();
    assert_eq!(data0.as_ref(), b"v1");
    assert_eq!(data1.as_ref(), b"v2");
}

// ---------------------------------------------------------------------------
// batch_get_arrow
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_arrow_round_trip() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let batch = sample_batch();
    for i in 0..3u8 {
        store
            .put_arrow(
                &format!("arrow/item{i}"),
                &batch,
                ArrowCompression::Lz4,
                serde_json::Value::Null,
            )
            .await
            .unwrap();
    }

    let uris: Vec<LdsUri> = (0..3u8)
        .map(|i| LdsUri::relative_unversioned(&format!("arrow/item{i}")))
        .collect();

    let results = store.batch_get_arrow(&uris, None).await;
    assert_eq!(results.len(), 3);
    for result in results {
        let (got, _, _) = result.unwrap();
        assert_eq!(got, batch);
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_get_arrow_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let batch = sample_batch();
    store
        .put_arrow(
            "arrow/good",
            &batch,
            ArrowCompression::Lz4,
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    let uris = vec![
        LdsUri::relative_unversioned("arrow/good"),
        LdsUri::relative_unversioned("arrow/missing"),
    ];

    let results = store.batch_get_arrow(&uris, None).await;
    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok());
    assert!(results[1].is_err());
}

// ---------------------------------------------------------------------------
// batch_get_metadata
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_fields_match() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    let mut put_metas = Vec::new();
    for i in 0..4u8 {
        let m = store
            .put(
                &format!("meta/item{i}"),
                Bytes::from(vec![i]),
                ContentType::Binary {
                    mime_type: "application/octet-stream".into(),
                },
                serde_json::json!({"index": i}),
            )
            .await
            .unwrap();
        put_metas.push(m);
    }

    let uris: Vec<LdsUri> = (0..4u8)
        .map(|i| LdsUri::relative_unversioned(&format!("meta/item{i}")))
        .collect();

    let results = store.batch_get_metadata(&uris, None).await;
    assert_eq!(results.len(), 4);
    for (i, result) in results.into_iter().enumerate() {
        let (got_meta, _layer) = result.unwrap();
        assert_eq!(got_meta.name, put_metas[i].name);
        assert_eq!(got_meta.version, put_metas[i].version);
        assert_eq!(got_meta.size, put_metas[i].size);
        assert_eq!(got_meta.id, put_metas[i].id);
    }
}

#[tokio::test]
#[ignore]
async fn test_batch_get_metadata_partial_failure() {
    let root = test_root();
    let store = LiminalDS::new(vec![root]).await.unwrap();

    store
        .put(
            "meta/good",
            Bytes::from_static(b"x"),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .unwrap();

    let uris = vec![
        LdsUri::relative_unversioned("meta/good"),
        LdsUri::relative_unversioned("meta/missing"),
    ];

    let results = store.batch_get_metadata(&uris, None).await;
    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok());
    assert!(results[1].is_err());
}
