use liminal_ds::object_key::{staging_head_key, staging_segment_key};
use liminal_ds::{ContentType, LiminalDS};
use uuid::Uuid;

const TEST_BUCKET: &str = "test-liminal-ds";

#[tokio::test]
#[ignore = "requires AWS credentials and the test-liminal-ds S3 bucket"]
async fn commit_stream_is_byte_exact_and_tags_all_staging_objects() {
    let prefix = format!("stream-integration/{}", Uuid::new_v4());
    let store = LiminalDS::new(vec![format!("s3://{TEST_BUCKET}/{prefix}")])
        .await
        .expect("create store");
    let (mut writer, _reader) = store
        .create_stream(
            "streams/mixed",
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::Value::Null,
        )
        .await
        .expect("create stream");
    let version = *writer.version();
    let uri = writer.uri();
    assert_eq!(uri.version, Some(version));

    let mut expected = Vec::new();
    let mut segment_keys = Vec::new();
    // Sync each chunk separately: a multipart-sized segment followed by two
    // sub-minimum segments exercises S3 composition across these boundaries.
    for (index, size) in [6 * 1024 * 1024, 1024, 2048].into_iter().enumerate() {
        let payload: Vec<u8> = (0..size)
            .map(|offset| ((offset * 31 + index * 47) % 251) as u8)
            .collect();
        writer.append(&payload);
        expected.extend_from_slice(&payload);
        let end = writer.sync().await.expect("sync chunk");
        assert_eq!(end, expected.len() as u64);
        segment_keys.push(staging_segment_key(&version, end));
    }

    let metadata = writer.commit().await.expect("commit stream");
    assert_eq!(metadata.version, version);
    assert_eq!(metadata.name, "streams/mixed");
    assert_eq!(metadata.size, expected.len() as u64);

    let (data, fetched_metadata, _) = store
        .get(&uri.to_string(), None)
        .await
        .expect("get committed stream");
    assert_eq!(data.as_ref(), expected.as_slice());
    assert_eq!(fetched_metadata.version, version);
    assert_eq!(fetched_metadata.size, expected.len() as u64);

    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let client = aws_sdk_s3::Client::new(&config);
    for key in segment_keys
        .into_iter()
        .chain(std::iter::once(staging_head_key(&version)))
    {
        let response = client
            .get_object_tagging()
            .bucket(TEST_BUCKET)
            .key(format!("{prefix}/{key}"))
            .send()
            .await
            .expect("get staging object tags after commit");
        assert_eq!(response.tag_set().len(), 1, "unexpected tags for {key}");
        assert!(
            response
                .tag_set()
                .iter()
                .any(|tag| tag.key() == "lds-staging" && tag.value() == "committed"),
            "missing committed staging tag for {key}"
        );
    }
}
