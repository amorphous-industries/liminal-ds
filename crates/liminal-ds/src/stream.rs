use std::ops::Range;
use std::sync::Arc;

use async_stream::try_stream;
use bytes::{Bytes, BytesMut};
use futures_util::{future::BoxFuture, stream, Stream, StreamExt, TryStreamExt};
use liminal_ds_storage::{Storage, StorageError};
use serde::{Deserialize, Serialize};

use crate::object_key::{
    data_key, staging_head_key, staging_prefix, staging_segment_end, staging_segment_key,
    stream_event_key,
};
use crate::store::publish_version;
use crate::{ContentType, Layer, LdsUri, LdsVersion, LiminalDsError, SystemMetadata};

fn storage_error(error: StorageError) -> LiminalDsError {
    LiminalDsError::Storage(error.to_string())
}

struct PendingSegment {
    end: u64,
    bytes: Bytes,
    attempt: Option<BoxFuture<'static, Result<(), LiminalDsError>>>,
}

#[derive(Serialize, Deserialize)]
struct Head<N, V> {
    name: N,
    version: V,
    length: u64,
}

fn stream_segment_bounds(
    version: &LdsVersion,
    object: &liminal_ds_storage::StorageObject,
    uri: &str,
) -> Result<(u64, u64), LiminalDsError> {
    let missing = || LiminalDsError::StagingMissing { uri: uri.to_string() };
    let end = staging_segment_end(version, &object.key).ok_or_else(missing)?;
    let start = end.checked_sub(object.size).ok_or_else(missing)?;
    if start == end {
        return Err(missing());
    }
    Ok((start, end))
}

async fn require_start_event(
    storage: &dyn Storage,
    name: &str,
    version: &LdsVersion,
) -> Result<(), LiminalDsError> {
    storage.get(&stream_event_key(name, version)).await.map_err(|error| match error {
        StorageError::NotFound => LiminalDsError::ItemNotFound { name: name.to_string() },
        other => storage_error(other),
    })?;
    Ok(())
}

pub(crate) async fn staged_length(
    storage: &dyn Storage,
    name: &str,
    version: &LdsVersion,
    uri: &str,
) -> Result<u64, LiminalDsError> {
    let missing = || LiminalDsError::StagingMissing { uri: uri.to_string() };
    let bytes = match storage.get(&staging_head_key(version)).await {
        Ok(bytes) => bytes,
        Err(StorageError::NotFound) => {
            require_start_event(storage, name, version).await?;
            return Err(missing());
        }
        Err(error) => return Err(storage_error(error)),
    };
    let head: Head<String, LdsVersion> = serde_json::from_slice(&bytes)?;
    if head.name != name || head.version != *version {
        return Err(LiminalDsError::ItemNotFound { name: name.to_string() });
    }
    let hint = head.length;
    let prefix = staging_prefix(version);
    let seek = staging_segment_key(version, hint.saturating_sub(1));
    let mut listing = storage.list(&prefix, if hint > 0 { Some(&seek) } else { None });
    let mut first = listing.try_next().await.map_err(storage_error)?;
    let mut previous = Some(0);
    if hint > 0 {
        let hint_key = staging_segment_key(version, hint);
        if first.as_ref().is_some_and(|object| object.key == hint_key) {
            // The hinted segment anchors this suffix; its predecessors aren't scanned.
            previous = None;
        } else {
            listing = storage.list(&prefix, None);
            first = listing.try_next().await.map_err(storage_error)?;
        }
    }
    let mut length = 0;
    while let Some(object) = first {
        let (start, end) = stream_segment_bounds(version, &object, uri)?;
        if previous.is_some_and(|offset| offset != start) {
            return Err(missing());
        }
        length = end;
        previous = Some(end);
        first = listing.try_next().await.map_err(storage_error)?;
    }
    Ok(length)
}

pub(crate) fn staged_range<'a>(
    storage: &'a dyn Storage,
    name: &'a str,
    version: &'a LdsVersion,
    uri: &'a str,
    range: Range<u64>,
) -> impl Stream<Item = Result<Bytes, LiminalDsError>> + Send + 'a {
    try_stream! {
        require_start_event(storage, name, version).await?;
        let prefix = staging_prefix(version);
        let seek = staging_segment_key(version, range.start);
        let mut listing = storage.list(&prefix, Some(&seek));
        let mut offset = range.start;
        let mut first = true;
        while let Some(object) = listing.try_next().await.map_err(storage_error)? {
            let (start, end) = stream_segment_bounds(version, &object, uri)?;
            if (first && start > offset) || (!first && start != offset) {
                Err(LiminalDsError::StagingMissing { uri: uri.to_string() })?;
            }
            first = false;
            let stop = range.end.min(end);
            let bytes = storage.get_range(&object.key, (offset - start)..(stop - start))
                .await.map_err(|error| match error {
                    StorageError::NotFound => LiminalDsError::StagingMissing { uri: uri.to_string() },
                    other => storage_error(other),
                })?;
            yield bytes;
            if end >= range.end {
                break;
            }
            offset = end;
        }
    }
}

/// An unpublished append stream, owned independently of its store.
///
/// Memory is bounded by bytes appended since the last sync and, after an
/// interrupted sync, one pending segment. Callers choose when to sync.
/// Dropping the writer leaves its staging objects unpublished.
pub struct StreamWriter {
    storage: Arc<dyn Storage>,
    layer: Layer,
    name: String,
    version: LdsVersion,
    content_type: ContentType,
    user_metadata: serde_json::Value,
    buffer: BytesMut,
    pending: Option<PendingSegment>,
    length: u64,
}

impl StreamWriter {
    pub(crate) async fn create(
        storage: Arc<dyn Storage>,
        layer: Layer,
        name: String,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<Self, LiminalDsError> {
        let writer = Self {
            storage,
            layer,
            name,
            version: LdsVersion::new(),
            content_type,
            user_metadata,
            buffer: BytesMut::new(),
            pending: None,
            length: 0,
        };
        let event = serde_json::json!({
            "content_type": writer.content_type,
            "user_metadata": writer.user_metadata,
        });
        writer
            .storage
            .put(
                &stream_event_key(&writer.name, &writer.version),
                Bytes::from(serde_json::to_vec(&event)?),
            )
            .await
            .map_err(storage_error)?;
        Self::write_head(writer.storage.as_ref(), &writer.name, &writer.version, 0).await?;
        Ok(writer)
    }

    /// Returns the absolute, versioned URI on the stream's write layer.
    pub fn uri(&self) -> LdsUri {
        LdsUri::absolute(&self.layer, &self.name, &self.version)
    }

    /// Returns the version allocated when the stream was created.
    pub fn version(&self) -> &LdsVersion {
        &self.version
    }

    /// Buffers bytes without I/O. No automatic sync or size threshold is applied.
    pub fn append(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    async fn write_head(
        storage: &dyn Storage,
        name: &str,
        version: &LdsVersion,
        length: u64,
    ) -> Result<(), LiminalDsError> {
        let head = Head { name, version, length };
        storage
            .put(
                &staging_head_key(version),
                Bytes::from(serde_json::to_vec(&head)?),
            )
            .await
            .map_err(storage_error)
    }

    /// Makes one segment durable and returns the durable byte length.
    ///
    /// A failed or cancelled sync retains the exact segment for retry. Bytes
    /// appended after that attempt stay buffered until a subsequent sync.
    /// An empty sync performs no I/O.
    pub async fn sync(&mut self) -> Result<u64, LiminalDsError> {
        if self.pending.is_none() {
            if self.buffer.is_empty() {
                return Ok(self.length);
            }
            let end = self
                .length
                .checked_add(self.buffer.len() as u64)
                .ok_or_else(|| LiminalDsError::Storage("stream length overflow".into()))?;
            self.pending = Some(PendingSegment {
                end,
                bytes: std::mem::take(&mut self.buffer).freeze(),
                attempt: None,
            });
        }
        let pending = self.pending.as_mut().expect("pending segment");
        let end = pending.end;
        if pending.attempt.is_none() {
            let storage = Arc::clone(&self.storage);
            let version = self.version;
            let name = self.name.clone();
            let bytes = pending.bytes.clone();
            pending.attempt = Some(Box::pin(async move {
                storage
                    .put(&staging_segment_key(&version, end), bytes)
                    .await
                    .map_err(storage_error)?;
                Self::write_head(storage.as_ref(), &name, &version, end).await
            }));
        }
        // Keep the entire attempt installed across cancellation, including the head put.
        let result = pending.attempt.as_mut().expect("pending attempt").await;
        pending.attempt = None;
        result?;
        self.length = end;
        self.pending = None;
        Ok(self.length)
    }

    /// Publishes all appended bytes as an ordinary LDS version readable by `get`.
    ///
    /// Data composition precedes metadata and the atomic index commit point.
    /// Cleanup tagging after publication is best-effort and cannot fail commit.
    pub async fn commit(mut self) -> Result<SystemMetadata, LiminalDsError> {
        self.sync().await?;
        // A retried pending segment may have left newer appends in the buffer.
        if !self.buffer.is_empty() {
            self.sync().await?;
        }
        let prefix = staging_prefix(&self.version);
        let mut listing = self.storage.list(&prefix, None);
        let length = self.length;
        let sources = try_stream! {
            let mut size = 0u64;
            while let Some(object) = listing.try_next().await? {
                size = size.checked_add(object.size)
                    .ok_or_else(|| StorageError::Other("stream length overflow".into()))?;
                yield object;
            }
            if size != length {
                Err(StorageError::Other(format!(
                    "stream segments total {size} bytes, expected {length}",
                )))?;
            }
        };
        self.storage
            .compose(&data_key(&self.version), sources.boxed())
            .await
            .map_err(storage_error)?;
        let metadata = SystemMetadata::new(
            self.name.clone(),
            self.version,
            self.length,
            self.content_type.clone(),
            self.user_metadata.clone(),
        );
        publish_version(
            self.storage.as_ref(), &metadata, Bytes::from(serde_json::to_vec(&metadata)?),
        ).await?;

        let head = staging_head_key(&self.version);
        let keys = self
            .storage
            .list(&prefix, None)
            .map_ok(|object| object.key)
            .chain(stream::once(async { Ok(head) }));
        keys.for_each_concurrent(16, |key| async {
            match key {
                Ok(key) => {
                    if let Err(error) = self.storage.tag_disposable(&key).await {
                        tracing::warn!(%key, %error, "committed stream cleanup tagging failed");
                    }
                }
                Err(error) => tracing::warn!(%error, "committed stream cleanup listing failed"),
            }
        })
        .await;
        Ok(metadata)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures_util::{future::BoxFuture, stream::BoxStream};
    use liminal_ds_local_backend::LocalStorage;
    use liminal_ds_storage::{StorageEntry, StorageObject};

    use super::*;
    use crate::LiminalDS;

    struct FailingStorage {
        inner: LocalStorage,
        fail_segment: AtomicBool,
        fail_tags: bool,
    }

    impl Storage for FailingStorage {
        fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
            Box::pin(async move {
                if key.starts_with("staging/")
                    && !key.ends_with(".head")
                    && self.fail_segment.swap(false, Ordering::SeqCst)
                {
                    return Err(StorageError::Other("injected segment put failure".into()));
                }
                self.inner.put(key, data).await
            })
        }

        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            self.inner.get(key)
        }

        fn get_range<'a>(
            &'a self,
            key: &'a str,
            range: Range<u64>,
        ) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            self.inner.get_range(key, range)
        }

        fn compose<'a>(
            &'a self,
            dest: &'a str,
            sources: BoxStream<'a, Result<StorageObject, StorageError>>,
        ) -> BoxFuture<'a, Result<(), StorageError>> {
            self.inner.compose(dest, sources)
        }

        fn tag_disposable<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StorageError>> {
            if self.fail_tags {
                Box::pin(async { Err(StorageError::Other("injected tagging failure".into())) })
            } else {
                self.inner.tag_disposable(key)
            }
        }

        fn list<'a>(
            &'a self,
            prefix: &'a str,
            start_after: Option<&'a str>,
        ) -> BoxStream<'a, Result<StorageObject, StorageError>> {
            self.inner.list(prefix, start_after)
        }

        fn list_delimited<'a>(
            &'a self,
            prefix: &'a str,
        ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
            self.inner.list_delimited(prefix)
        }
    }

    fn local_storage(
        fail_segment: bool,
        fail_tags: bool,
    ) -> (tempfile::TempDir, String, Arc<FailingStorage>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        let path = path.to_str().unwrap();
        let root = format!("file://{path}");
        let storage = Arc::new(FailingStorage {
            inner: LocalStorage::new(path),
            fail_segment: AtomicBool::new(fail_segment),
            fail_tags,
        });
        (dir, root, storage)
    }

    async fn create_writer(storage: Arc<dyn Storage>, root: &str) -> StreamWriter {
        StreamWriter::create(
            storage,
            Layer::parse(root).unwrap(),
            "events".into(),
            ContentType::Binary {
                mime_type: "application/octet-stream".into(),
            },
            serde_json::json!({}),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn sync_retry_preserves_segment_and_buffers_later_append() {
        let (_dir, root, storage) = local_storage(true, false);
        let mut writer = create_writer(storage.clone(), &root).await;
        let version = *writer.version();
        writer.append(b"first-");
        assert!(writer.sync().await.is_err());
        writer.append(b"second");
        assert_eq!(writer.sync().await.unwrap(), 6);
        let first_key = staging_segment_key(&version, 6);
        assert_eq!(storage.get(&first_key).await.unwrap().as_ref(), b"first-");

        let metadata = writer.commit().await.unwrap();
        assert_eq!(metadata.version, version);
        assert_eq!(metadata.size, 12);
        let store = LiminalDS::new(vec![root]).await.unwrap();
        let (bytes, _, _) = store.get("events", Some(&version)).await.unwrap();
        assert_eq!(bytes.as_ref(), b"first-second");
    }

    #[tokio::test]
    async fn tagging_failure_does_not_fail_commit() {
        let (_dir, root, storage) = local_storage(false, true);
        let mut writer = create_writer(storage, &root).await;
        let version = *writer.version();
        writer.append(b"durable payload");
        let committed = writer.commit().await.unwrap();
        assert_eq!(committed.version, version);
        let store = LiminalDS::new(vec![root]).await.unwrap();
        let (bytes, metadata, layer) = store.get("events", Some(&version)).await.unwrap();
        assert_eq!(bytes.as_ref(), b"durable payload");
        assert_eq!(metadata.version, version);
        assert_eq!(metadata.size, 15);
        assert_eq!(layer, 0);
    }
}
