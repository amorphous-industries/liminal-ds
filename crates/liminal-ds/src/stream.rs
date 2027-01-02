use std::ops::Range;
use std::sync::Arc;

use async_stream::try_stream;
use bytes::{Bytes, BytesMut};
use futures_util::{future::BoxFuture, stream, Stream, StreamExt, TryStreamExt};
use liminal_ds_storage::{Storage, StorageError};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::object_key::{
    data_key, deletion_key, metadata_key, staging_head_key, staging_prefix,
    staging_segment_end, staging_segment_key, stream_event_key,
};
use crate::store::{publish_version, stream_index_status, StreamStatus};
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
struct StreamStart {
    content_type: ContentType,
    user_metadata: serde_json::Value,
}

pub(crate) fn decode_stream_start(
    bytes: &[u8],
) -> Result<(ContentType, serde_json::Value), LiminalDsError> {
    let start: StreamStart = serde_json::from_slice(bytes)?;
    Ok((start.content_type, start.user_metadata))
}

#[derive(Serialize, Deserialize)]
struct Head<N, V> {
    name: N,
    version: V,
    length: u64,
}

pub(crate) async fn staged_identity(
    storage: &dyn Storage,
    head_key: &str,
    tail: &str,
) -> Result<Option<(String, LdsVersion)>, LiminalDsError> {
    let bytes = match storage.get(head_key).await {
        Ok(bytes) => bytes,
        Err(StorageError::NotFound) => return Ok(None),
        Err(error) => return Err(storage_error(error)),
    };
    let head: Head<String, LdsVersion> = serde_json::from_slice(&bytes)?;
    if head.version.tail().to_string() != tail {
        return Err(LiminalDsError::Serialization("staging head tail mismatch".into()));
    }
    Ok(Some((head.name, head.version)))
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

pub(crate) async fn require_start_event(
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
) -> Result<(u64, Option<u64>), LiminalDsError> {
    let missing = || LiminalDsError::StagingMissing { uri: uri.to_string() };
    let hint = match storage.get(&staging_head_key(version)).await {
        Ok(bytes) => {
            let head: Head<String, LdsVersion> = serde_json::from_slice(&bytes)?;
            if head.name != name || head.version != *version {
                return Err(LiminalDsError::ItemNotFound { name: name.to_string() });
            }
            Some(head.length)
        }
        Err(StorageError::NotFound) => {
            // Purged staging is not an empty stream. Check the event after the
            // index so hard deletion cannot leave us relying on a stale event.
            if stream_index_status(storage, name, version).await?.is_some() {
                return Err(missing());
            }
            require_start_event(storage, name, version).await?;
            None
        }
        Err(error) => return Err(storage_error(error)),
    };
    let prefix = staging_prefix(version);
    let anchor = hint.filter(|&length| length > 0);
    let seek = anchor.map(|end| staging_segment_key(version, end - 1));
    let mut listing = storage.list(&prefix, seek.as_deref());
    let mut first = listing.try_next().await.map_err(storage_error)?;
    let mut previous = Some(0);
    if let Some(hint) = anchor {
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
    // Publication can make cleanup shorten even a contiguous headless scan.
    if hint.is_none() && stream_index_status(storage, name, version).await?.is_some() {
        return Err(missing());
    }
    Ok((length, hint))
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

/// One observation of an append stream. Terminal events repeat on every call.
#[derive(Debug, Clone)]
pub enum FollowEvent {
    /// The next newly durable bytes, in stream order.
    Bytes(Bytes),
    /// Nothing new is durable yet; this does not imply the writer is alive.
    Pending,
    /// Publication succeeded and all bytes from the requested offset were read.
    Committed(SystemMetadata),
    /// The committed version was logically deleted.
    Deleted,
}

#[derive(Clone, Default)]
struct WriterState {
    length: u64,
    committed: Option<SystemMetadata>,
}

// Shared byte-reading mechanics; discovery policy belongs to each reader.
struct StreamCursor {
    storage: Arc<dyn Storage>,
    version: LdsVersion,
    uri: String,
    offset: u64,
    terminal: Option<FollowEvent>,
}

impl StreamCursor {
    fn new(storage: Arc<dyn Storage>, version: LdsVersion, uri: String, offset: u64) -> Self {
        Self { storage, version, uri, offset, terminal: None }
    }

    fn missing(&self) -> LiminalDsError {
        LiminalDsError::StagingMissing { uri: self.uri.clone() }
    }

    async fn staged_next(&self, limit: u64) -> Result<Option<(Bytes, u64)>, LiminalDsError> {
        let prefix = staging_prefix(&self.version);
        let seek = staging_segment_key(&self.version, self.offset);
        let object = self.storage.list(&prefix, Some(&seek))
            .try_next().await.map_err(storage_error)?;
        let Some(object) = object else { return Ok(None) };
        let (start, end) = stream_segment_bounds(&self.version, &object, &self.uri)?;
        if start > self.offset {
            return Err(self.missing());
        }
        let stop = end.min(limit);
        let bytes = self.storage.get_range(&object.key, (self.offset - start)..(stop - start))
            .await.map_err(|error| match error {
                StorageError::NotFound => self.missing(),
                other => storage_error(other),
            })?;
        Ok(Some((bytes, stop)))
    }

    async fn committed_next(&mut self, metadata: SystemMetadata) -> Result<FollowEvent, LiminalDsError> {
        if self.offset < metadata.size {
            let end = self.offset.saturating_add(crate::COMMITTED_READ_CHUNK_SIZE).min(metadata.size);
            let bytes = self.storage.get_range(&data_key(&self.version), self.offset..end)
                .await.map_err(storage_error)?;
            self.offset = end;
            return Ok(FollowEvent::Bytes(bytes));
        }
        let event = FollowEvent::Committed(metadata);
        self.terminal = Some(event.clone());
        Ok(event)
    }
}

/// An independently owned follower. Callers decide when to retry `Pending`;
/// a slow writer and an abandoned stream are indistinguishable.
pub struct StreamFollower {
    cursor: StreamCursor,
    name: String,
    start_verified: bool,
    committed: Option<SystemMetadata>,
}

impl StreamFollower {
    pub(crate) fn new(
        storage: Arc<dyn Storage>, name: String, version: LdsVersion, uri: String, from: u64,
    ) -> Self {
        Self {
            cursor: StreamCursor::new(storage, version, uri, from),
            name,
            start_verified: false,
            committed: None,
        }
    }

    async fn probe_deleted(&mut self) -> Result<bool, LiminalDsError> {
        match self.cursor.storage.get(&deletion_key(&self.name, &self.cursor.version)).await {
            Ok(_) => {
                self.cursor.terminal = Some(FollowEvent::Deleted);
                Ok(true)
            }
            Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(storage_error(error)),
        }
    }

    /// Returns one segment's newly durable bytes, or the current stream state.
    /// After observing commit, reads use only the composed data object.
    pub async fn next(&mut self) -> Result<FollowEvent, LiminalDsError> {
        if let Some(event) = &self.cursor.terminal {
            return Ok(event.clone());
        }
        if let Some(metadata) = self.committed.clone() {
            if self.probe_deleted().await? {
                return Ok(FollowEvent::Deleted);
            }
            return self.cursor.committed_next(metadata).await;
        }
        let verified = if self.start_verified {
            Ok(())
        } else {
            require_start_event(self.cursor.storage.as_ref(), &self.name, &self.cursor.version)
                .await.map(|()| self.start_verified = true)
        };
        let staged = match verified {
            Ok(()) => self.cursor.staged_next(u64::MAX).await,
            Err(error @ LiminalDsError::ItemNotFound { .. }) => Err(error),
            Err(error) => return Err(error),
        };
        let staging_error = match staged {
            Ok(Some((bytes, stop))) => {
                self.cursor.offset = stop;
                return Ok(FollowEvent::Bytes(bytes));
            }
            Ok(None) => None,
            Err(error @ (LiminalDsError::StagingMissing { .. }
                | LiminalDsError::ItemNotFound { .. })) => Some(error),
            Err(error) => return Err(error),
        };
        match stream_index_status(
            self.cursor.storage.as_ref(), &self.name, &self.cursor.version,
        ).await? {
            Some(StreamStatus::Deleted) => {
                self.cursor.terminal = Some(FollowEvent::Deleted);
                Ok(FollowEvent::Deleted)
            }
            Some(_) => {
                let bytes = self.cursor.storage.get(&metadata_key(&self.cursor.version))
                    .await.map_err(storage_error)?;
                let metadata: SystemMetadata = serde_json::from_slice(&bytes)?;
                self.committed = Some(metadata.clone());
                self.cursor.committed_next(metadata).await
            }
            None => match staging_error {
                Some(error) => Err(error),
                None => Ok(FollowEvent::Pending),
            },
        }
    }
}

/// The writing program's reader, notified without polling index keys.
pub struct StreamReader {
    cursor: StreamCursor,
    name: String,
    state: watch::Receiver<WriterState>,
    committed: Option<SystemMetadata>,
}

impl StreamReader {
    /// Waits for the next writer notification. Once the writer is dropped,
    /// returns immediately on every call, including after an abandoned stream.
    pub async fn changed(&mut self) {
        let _ = self.state.changed().await;
    }

    /// Reads only bytes announced durable by the writer. While staging is
    /// readable no index LIST or GET is needed; after commit, staging is never
    /// needed either. When staging fails before the writer announces a commit,
    /// one exact-version index LIST detects publication or deletion.
    pub async fn next(&mut self) -> Result<FollowEvent, LiminalDsError> {
        if let Some(event) = &self.cursor.terminal {
            return Ok(event.clone());
        }
        let state = self.state.borrow().clone();
        if let Some(metadata) = self.committed.clone().or(state.committed) {
            return self.cursor.committed_next(metadata).await;
        }
        if self.cursor.offset >= state.length {
            return Ok(FollowEvent::Pending);
        }
        match self.cursor.staged_next(state.length).await {
            Ok(Some((bytes, stop))) => {
                self.cursor.offset = stop;
                Ok(FollowEvent::Bytes(bytes))
            }
            result => {
                // Publication and cleanup may have raced the staging read, and
                // the index can be visible before (or without) the writer's notice.
                let state = self.state.borrow().clone();
                if let Some(metadata) = state.committed {
                    return self.cursor.committed_next(metadata).await;
                }
                match stream_index_status(
                    self.cursor.storage.as_ref(), &self.name, &self.cursor.version,
                ).await? {
                    Some(StreamStatus::Deleted) => {
                        self.cursor.terminal = Some(FollowEvent::Deleted);
                        Ok(FollowEvent::Deleted)
                    }
                    Some(_) => {
                        let bytes = self.cursor.storage.get(&metadata_key(&self.cursor.version))
                            .await.map_err(storage_error)?;
                        let metadata: SystemMetadata = serde_json::from_slice(&bytes)?;
                        self.committed = Some(metadata.clone());
                        self.cursor.committed_next(metadata).await
                    }
                    None => {
                        result?;
                        Err(self.cursor.missing())
                    }
                }
            }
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
    start: StreamStart,
    buffer: BytesMut,
    pending: Option<PendingSegment>,
    length: u64,
    state: watch::Sender<WriterState>,
}

impl StreamWriter {
    pub(crate) async fn create(
        storage: Arc<dyn Storage>,
        layer: Layer,
        name: String,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<(Self, StreamReader), LiminalDsError> {
        let (writer, reader) = Self::pair(
            storage, layer, name, LdsVersion::new(),
            StreamStart { content_type, user_metadata }, 0,
        );
        writer
            .storage
            .put(
                &stream_event_key(&writer.name, &writer.version),
                Bytes::from(serde_json::to_vec(&writer.start)?),
            )
            .await
            .map_err(storage_error)?;
        Self::write_head(writer.storage.as_ref(), &writer.name, &writer.version, 0).await?;
        Ok((writer, reader))
    }

    pub(crate) async fn reopen(
        storage: Arc<dyn Storage>,
        layer: Layer,
        name: String,
        version: LdsVersion,
    ) -> Result<(Self, StreamReader), LiminalDsError> {
        match stream_index_status(storage.as_ref(), &name, &version).await? {
            Some(StreamStatus::Deleted) => {
                return Err(LiminalDsError::ItemNotFound { name });
            }
            Some(StreamStatus::Committed) => {
                return Err(LiminalDsError::InvalidParameter {
                    name: "version".into(), reason: "stream is already committed".into(),
                });
            }
            _ => {}
        }
        let bytes = storage.get(&stream_event_key(&name, &version)).await
            .map_err(|error| match error {
                StorageError::NotFound => LiminalDsError::ItemNotFound { name: name.clone() },
                other => storage_error(other),
            })?;
        let start: StreamStart = serde_json::from_slice(&bytes)?;
        let uri = LdsUri::absolute(&layer, &name, &version).to_string();
        let (length, hint) = staged_length(storage.as_ref(), &name, &version, &uri).await?;
        match hint {
            Some(hint) if length < hint => return Err(LiminalDsError::StagingMissing { uri }),
            None => Self::write_head(storage.as_ref(), &name, &version, length).await?,
            Some(_) => {}
        }
        Ok(Self::pair(storage, layer, name, version, start, length))
    }

    fn pair(
        storage: Arc<dyn Storage>,
        layer: Layer,
        name: String,
        version: LdsVersion,
        start: StreamStart,
        length: u64,
    ) -> (Self, StreamReader) {
        let (state, receiver) = watch::channel(WriterState { length, committed: None });
        let writer = Self {
            storage, layer, name, version, start,
            buffer: BytesMut::new(), pending: None, length, state,
        };
        let reader = StreamReader {
            cursor: StreamCursor::new(
                Arc::clone(&writer.storage), writer.version, writer.uri().to_string(), 0,
            ),
            name: writer.name.clone(),
            state: receiver,
            committed: None,
        };
        (writer, reader)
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
                self.state.send_replace(WriterState { length: self.length, committed: None });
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
        self.state.send_replace(WriterState { length: self.length, committed: None });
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
        let version = self.version;
        let sources = try_stream! {
            let mut size = 0u64;
            while let Some(object) = listing.try_next().await? {
                size = size.checked_add(object.size)
                    .ok_or_else(|| StorageError::Other("stream length overflow".into()))?;
                if object.size == 0 || staging_segment_end(&version, &object.key) != Some(size) {
                    Err(StorageError::Other("stream segments are not contiguous".into()))?;
                }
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
            self.start.content_type.clone(),
            self.start.user_metadata.clone(),
        );
        publish_version(
            self.storage.as_ref(), &metadata, Bytes::from(serde_json::to_vec(&metadata)?),
        ).await?;

        self.state.send_replace(WriterState {
            length: self.length, committed: Some(metadata.clone()),
        });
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
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;

    use futures_util::{future::BoxFuture, stream::BoxStream};
    use liminal_ds_local_backend::LocalStorage;
    use liminal_ds_storage::{StorageEntry, StorageObject};

    use super::*;
    use crate::LiminalDS;

    struct FailingStorage {
        inner: LocalStorage,
        fail_segment: AtomicBool,
        fail_tags: bool,
        hang_after_index: AtomicBool,
        index_written: tokio::sync::Notify,
        gets: Mutex<HashMap<String, usize>>,
        lists: AtomicUsize,
        ranges: AtomicUsize,
    }

    impl Storage for FailingStorage {
        fn service_time(&self) -> BoxFuture<'_, Result<Option<liminal_ds_storage::ServiceTime>, StorageError>> {
            Box::pin(async { Ok(None) })
        }

        fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
            Box::pin(async move {
                if key.starts_with("staging/")
                    && !key.ends_with(".head")
                    && self.fail_segment.swap(false, Ordering::SeqCst)
                {
                    return Err(StorageError::Other("injected segment put failure".into()));
                }
                let hang = key.starts_with("objects/") && self.hang_after_index.load(Ordering::SeqCst);
                self.inner.put(key, data).await?;
                if hang {
                    // The write is visible, but its caller never learns of it.
                    self.index_written.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }

        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            *self.gets.lock().unwrap().entry(key.to_string()).or_default() += 1;
            self.inner.get(key)
        }

        fn get_range<'a>(
            &'a self,
            key: &'a str,
            range: Range<u64>,
        ) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            self.ranges.fetch_add(1, Ordering::SeqCst);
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
            self.lists.fetch_add(1, Ordering::SeqCst);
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
            hang_after_index: AtomicBool::new(false),
            index_written: tokio::sync::Notify::new(),
            gets: Mutex::new(HashMap::new()),
            lists: AtomicUsize::new(0),
            ranges: AtomicUsize::new(0),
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
        .0
    }

    #[tokio::test]
    async fn reader_finds_unannounced_publication_after_staging_cleanup() {
        let (dir, root, storage) = local_storage(false, false);
        let (mut writer, mut reader) = StreamWriter::create(
            storage.clone(),
            Layer::parse(&root).unwrap(),
            "events".into(),
            ContentType::Binary { mime_type: "application/octet-stream".into() },
            serde_json::json!({}),
        )
        .await
        .unwrap();
        writer.append(b"durable bytes");
        writer.sync().await.unwrap();

        // Publish the index, then stop commit before it notifies the reader.
        storage.hang_after_index.store(true, Ordering::SeqCst);
        tokio::select! {
            _ = writer.commit() => panic!("commit should hang after publishing the index"),
            _ = storage.index_written.notified() => {}
        }
        std::fs::remove_dir_all(dir.path().join("staging")).unwrap();

        match reader.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), b"durable bytes"),
            _ => panic!("expected committed bytes"),
        }
        assert!(matches!(reader.next().await.unwrap(), FollowEvent::Committed(_)));
    }

    #[tokio::test]
    async fn uncommitted_follower_only_requests_staging_and_publication() {
        let (_dir, root, storage) = local_storage(false, false);
        let mut writer = create_writer(storage.clone(), &root).await;
        let version = *writer.version();
        let mut follower = StreamFollower::new(
            storage.clone(), "events".into(), version, writer.uri().to_string(), 0,
        );

        assert!(matches!(follower.next().await.unwrap(), FollowEvent::Pending));
        assert_eq!(*storage.gets.lock().unwrap(), HashMap::from([
            (stream_event_key("events", &version), 1),
        ]));
        assert_eq!(storage.lists.load(Ordering::SeqCst), 2);
        assert_eq!(storage.ranges.load(Ordering::SeqCst), 0);
        storage.gets.lock().unwrap().clear();
        storage.lists.store(0, Ordering::SeqCst);

        for _ in 0..2 {
            assert!(matches!(follower.next().await.unwrap(), FollowEvent::Pending));
        }
        assert!(storage.gets.lock().unwrap().is_empty());
        assert_eq!(storage.lists.load(Ordering::SeqCst), 4);
        assert_eq!(storage.ranges.load(Ordering::SeqCst), 0);
        storage.gets.lock().unwrap().clear();
        storage.lists.store(0, Ordering::SeqCst);

        writer.append(b"durable bytes");
        writer.sync().await.unwrap();
        match follower.next().await.unwrap() {
            FollowEvent::Bytes(bytes) => assert_eq!(bytes.as_ref(), b"durable bytes"),
            _ => panic!("expected newly durable bytes"),
        }
        assert!(storage.gets.lock().unwrap().is_empty());
        assert_eq!(storage.lists.load(Ordering::SeqCst), 1);
        assert_eq!(storage.ranges.load(Ordering::SeqCst), 1);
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
