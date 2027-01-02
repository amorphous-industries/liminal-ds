use std::collections::{BinaryHeap, HashMap};
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use async_stream::try_stream;
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt, stream::{self, StreamExt}};
use liminal_ds_local_backend::LocalStorage;
#[cfg(feature = "s3")]
use liminal_ds_s3_backend::S3Storage;
use liminal_ds_storage::{Storage, StorageEntry, StorageError};
use tracing::{debug, info, instrument, warn, Span};

use crate::clock_check::{self, ClockCheck};
use crate::error::LiminalDsError;
use crate::feather as feather_codec;
use crate::json_codec;
use crate::layer::{Layer, Location};
use crate::metadata::{ContentType, FeatherCompression, JsonCompression, SystemMetadata};
use crate::object_key::{
    data_key, deletion_key, metadata_key, object_key, objects_prefix, version_prefix, ListEntry,
    validate_item_name, ParsedObjectKey, PrefixEntry, parse_stream_event_key,
    staging_entry_tail, staging_head_key_for_tail, staging_tail_prefix, stream_event_key,
    STAGING_ROOT, STREAM_EVENT_ROOT,
};
use crate::version::LdsVersion;
use crate::uri::{
    reject_non_lds_scheme, resolve_delete_target, resolve_read_target, validate_write_target, LdsUri,
};

fn storage_error(error: StorageError) -> LiminalDsError {
    match error {
        StorageError::NotFound => LiminalDsError::Storage("object not found".to_string()),
        StorageError::Other(message) => LiminalDsError::Storage(message),
    }
}

pub(crate) async fn publish_version(
    storage: &dyn Storage,
    metadata: &SystemMetadata,
    metadata_bytes: Bytes,
) -> Result<(), LiminalDsError> {
    storage
        .put(&metadata_key(&metadata.version), metadata_bytes)
        .await
        .map_err(storage_error)?;
    storage
        .put(&object_key(&metadata.name, &metadata.version), Bytes::new())
        .await
        .map_err(storage_error)
}

pub(crate) async fn stream_index_status(
    storage: &dyn Storage,
    name: &str,
    version: &LdsVersion,
) -> Result<Option<StreamStatus>, LiminalDsError> {
    let key = object_key(name, version);
    let deleted = deletion_key(name, version);
    let mut listing = storage.list(&key, None);
    let mut status = None;
    while let Some(object) = listing.try_next().await.map_err(storage_error)? {
        if object.key == deleted {
            return Ok(Some(StreamStatus::Deleted));
        }
        if object.key == key {
            status = Some(StreamStatus::Committed);
        }
    }
    Ok(status)
}

/// Publication status on the stream URI's own layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamStatus {
    Uncommitted,
    Committed,
    Deleted,
}

/// Staging classification on one layer. Deleted versions are committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedStreamState {
    Uncommitted,
    Committed,
    Orphaned,
}

/// An unpublished stream, including open writers.
#[derive(Debug, Clone)]
pub struct UncommittedStream {
    pub name: String,
    pub version: LdsVersion,
    pub uri: LdsUri,
    pub layer_idx: usize,
    pub content_type: ContentType,
    pub user_metadata: serde_json::Value,
    /// Absent when staging is missing or broken.
    pub durable_length: Option<u64>,
}

/// One stream's staging, with identity absent when there is no head.
#[derive(Debug, Clone)]
pub struct StagedStream {
    pub tail: String,
    pub name: Option<String>,
    pub version: Option<LdsVersion>,
    pub state: StagedStreamState,
}

/// A node in a lineage graph returned by [`get_lineage`].
#[derive(Debug, Clone)]
pub struct LineageNode {
    /// Item metadata for this version.
    pub metadata: SystemMetadata,
    /// Index of the layer this item was found on.
    pub layer_idx: usize,
    /// Index of the store (in the input slice) that owns this node.
    pub store_idx: usize,
    /// Parent URIs extracted from `user_metadata["parents"]`.
    pub parents: Vec<String>,
    /// Child URIs (back-filled after BFS completes).
    /// Order is non-deterministic (depends on HashMap iteration order).
    pub children: Vec<String>,
    /// Most recent non-deleted version of this item, populated only when
    /// `check_fresh=true`. The node is "fresh" when
    /// `metadata.version == latest_version`.
    pub latest_version: Option<LdsVersion>,
}

/// Declarative specification for a [`LiminalDS::batch_delete`] operation.
///
/// Each field targets items in a different way; all fields are additive.
/// An empty spec is a no-op.
#[derive(Debug, Default)]
pub struct BatchDeleteSpec<'a> {
    /// Explicit `(name, version)` pairs — each version's merged winner is
    /// looked up to verify it exists, with no latest-version scan. Multiple
    /// versions of the same item are supported.
    pub versions: Vec<(&'a str, &'a LdsVersion)>,
    /// Item names for which *every* live (non-deleted) version is deleted.
    /// Internally enumerates versions via [`LiminalDS::get_history`].
    pub all_versions: Vec<&'a str>,
    /// Prefix strings — live items matching each prefix are discovered via
    /// [`LiminalDS::list`] and then deleted.
    pub prefixes: Vec<&'a str>,
    /// Maximum number of in-flight lookups and marker writes.
    /// Defaults to 16 — a conservative limit for write operations.
    pub concurrency: Option<usize>,
}

/// One outcome from a [`LiminalDS::batch_delete`] stream.
#[derive(Debug)]
pub struct DeleteOutcome {
    /// Canonical item name, or the input name/prefix when expansion fails.
    pub name: String,
    /// Target version; absent for invalid names or failed source listings.
    pub version: Option<LdsVersion>,
    /// Whether the deletion marker was successfully written.
    pub result: Result<(), LiminalDsError>,
}

/// Guard that logs item count and elapsed time when a list stream is dropped.
struct ListStreamGuard {
    span: Span,
    start: Instant,
    item_count: Arc<AtomicUsize>,
    error_count: Arc<AtomicUsize>,
    method: &'static str,
}

impl Drop for ListStreamGuard {
    fn drop(&mut self) {
        let _enter = self.span.enter();
        let item_count = self.item_count.load(Ordering::Relaxed);
        let error_count = self.error_count.load(Ordering::Relaxed);
        info!(
            method = self.method,
            item_count,
            error_count,
            total_ms = self.start.elapsed().as_millis() as u64,
            "{} stream dropped", self.method,
        );
    }
}

/// Wraps a fallible stream with a [`ListStreamGuard`] that counts yielded
/// `Ok` items and errors, and logs on drop (when the stream is consumed or
/// abandoned).
fn instrumented_list_stream<'a, T: Send + 'a>(
    inner: Pin<Box<dyn Stream<Item = Result<T, LiminalDsError>> + Send + 'a>>,
    span: Span,
    method: &'static str,
) -> Pin<Box<dyn Stream<Item = Result<T, LiminalDsError>> + Send + 'a>> {
    let item_count = Arc::new(AtomicUsize::new(0));
    let error_count = Arc::new(AtomicUsize::new(0));
    let guard = ListStreamGuard {
        span,
        start: Instant::now(),
        item_count: Arc::clone(&item_count),
        error_count: Arc::clone(&error_count),
        method,
    };
    Box::pin(
        inner
            .inspect_ok(move |_| {
                // Keep the guard owned by this combinator so it is dropped
                // with the stream, without adding an extra identity map.
                let _keep = &guard;
                item_count.fetch_add(1, Ordering::Relaxed);
            })
            .inspect_err(move |_| {
                error_count.fetch_add(1, Ordering::Relaxed);
            }),
    )
}

/// An append-only distributed data store.
///
/// A `LiminalDS` consists of `Layer`s: storage roots served by a backend.
/// Writes always go to the last layer. Reads and listings merge all layers,
/// with last-writer-wins semantics based on LDS versions (`{timestamp}.{tail}`).
#[derive(Clone)]
pub struct LiminalDS {
    storages: Vec<Arc<dyn Storage>>,
    layers: Vec<Layer>,
}

impl LiminalDS {
    /// Creates a new `LiminalDS` from S3 and local filesystem roots.
    ///
    /// Resolves `LDS_CLOCK_CHECK` (`off`, `warn`, or `error`), defaulting to `warn`.
    /// See [`Self::with_clock_check`] for explicit policy selection.
    #[instrument(level = "debug", skip_all, fields(layer_count = layers.len()))]
    pub async fn new(layers: Vec<String>) -> Result<Self, LiminalDsError> {
        let policy = match std::env::var("LDS_CLOCK_CHECK") {
            Ok(value) => value.parse::<ClockCheck>().map_err(|error| {
                LiminalDsError::InvalidParameter {
                    name: "LDS_CLOCK_CHECK".into(),
                    reason: error.to_string(),
                }
            })?,
            Err(std::env::VarError::NotPresent) => ClockCheck::Warn,
            Err(error) => return Err(LiminalDsError::InvalidParameter {
                name: "LDS_CLOCK_CHECK".into(),
                reason: error.to_string(),
            }),
        };
        Self::with_clock_check(layers, policy).await
    }

    /// Creates a store with an explicit clock-check policy, ignoring the environment.
    ///
    /// Roots are validated before creating backends. AWS configuration is loaded
    /// only when S3 roots are present, with a shared client. Only the write layer's
    /// service clock is checked, before construction completes.
    #[instrument(level = "debug", skip_all, fields(layer_count = layers.len()))]
    pub async fn with_clock_check(
        layers: Vec<String>,
        clock_check: ClockCheck,
    ) -> Result<Self, LiminalDsError> {
        let layers = layers.into_iter().map(|root| -> Result<_, LiminalDsError> {
            let layer = Layer::parse(&root)?;
            #[cfg(not(feature = "s3"))]
            if matches!(layer.location(), Location::S3 { .. }) {
                return Err(LiminalDsError::InvalidRoot {
                    root,
                    reason: "this build does not include the S3 backend".to_string(),
                });
            }
            Ok(layer)
        }).collect::<Result<Vec<_>, _>>()?;
        #[cfg(feature = "s3")]
        let roots: Vec<_> = layers.iter().filter_map(|layer| match layer.location() {
            Location::S3 { bucket, prefix } => Some((bucket.as_str(), prefix.as_str())),
            Location::Local { .. } => None,
        }).collect();
        #[cfg(feature = "s3")]
        let mut s3_storages = if roots.is_empty() {
            Vec::new()
        } else {
            S3Storage::new(&roots).await
        }.into_iter();
        let storages: Vec<Arc<dyn Storage>> = layers.iter().map(|layer| match layer.location() {
            #[cfg(not(feature = "s3"))]
            Location::S3 { .. } => unreachable!("S3 roots rejected before building backends"),
            #[cfg(feature = "s3")]
            Location::S3 { .. } => Arc::new(
                s3_storages.next().expect("S3 storage for each S3 root")
            ) as Arc<dyn Storage>,
            Location::Local { path } => Arc::new(LocalStorage::new(path)) as Arc<dyn Storage>,
        }).collect();
        if let Some((index, layer)) = Self::write_layer_from(&layers) {
            clock_check::check(clock_check, storages[index].as_ref(), layer.root()).await?;
        }
        let store = Self::from_storages(layers, storages);
        info!(layer_count = store.layers.len(), "store created");
        Ok(store)
    }

    fn from_storages(layers: Vec<Layer>, storages: Vec<Arc<dyn Storage>>) -> Self {
        assert_eq!(layers.len(), storages.len());
        LiminalDS { storages, layers }
    }

    fn write_layer_from(layers: &[Layer]) -> Option<(usize, &Layer)> {
        layers.iter().enumerate().next_back()
    }

    fn write_target(&self) -> Result<(usize, &Layer), LiminalDsError> {
        Self::write_layer_from(&self.layers)
            .ok_or_else(|| LiminalDsError::Storage("no layers configured".into()))
    }

    /// Writes a new version of `name` with the given data payload.
    ///
    /// Write ordering: data → metadata → objects (the objects key is the commit point).
    /// Returns the `SystemMetadata` for the newly written version.
    #[instrument(level = "debug", skip(self, data, user_metadata), fields(name, content_type = ?content_type, data_size = data.len()))]
    pub async fn put(
        &self,
        name: &str,
        data: Bytes,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let (layer_idx, layer) = self.write_target()?;

        let name = validate_write_target(name, layer)?;
        validate_parent_uris(&user_metadata)?;

        let storage = &self.storages[layer_idx];

        let version = LdsVersion::new();
        let metadata = SystemMetadata::new(
            name.clone(), version, data.len() as u64, content_type, user_metadata,
        );

        let metadata_bytes = Bytes::from(serde_json::to_vec(&metadata)?);
        let put_start = Instant::now();

        // Step 1: write data blob.
        storage.put(&data_key(&version), data).await.map_err(storage_error)?;

        publish_version(storage.as_ref(), &metadata, metadata_bytes).await?;

        info!(%name, %version, total_ms = put_start.elapsed().as_millis() as u64, "put succeeded");
        Ok(metadata)
    }

    /// Creates an unpublished append stream on the write layer.
    ///
    /// Appends stay in memory until `sync`; `commit` publishes an ordinary version.
    pub async fn create_stream(
        &self,
        name: &str,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<(crate::StreamWriter, crate::StreamReader), LiminalDsError> {
        let (layer_idx, layer) = self.write_target()?;
        let name = validate_write_target(name, layer)?;
        validate_parent_uris(&user_metadata)?;
        crate::StreamWriter::create(
            Arc::clone(&self.storages[layer_idx]), layer.clone(), name,
            content_type, user_metadata,
        ).await
    }

    /// Reopens an uncommitted append stream on the write layer, under the same
    /// version and URI. The reader starts at zero with durable bytes available.
    /// Reopening writes only the staging head if it is missing.
    ///
    /// Only reopen when you know the previous writer has stopped. LiminalDS does
    /// not check, lock or fence. A paused writer, or a dead process's request
    /// still on its way to storage, counts as running.
    /// Two writers can silently overwrite each other's synced segments and still
    /// commit; leave overlapping segments so commit fails; or replace the data
    /// of a version the other writer has already published.
    ///
    /// Bytes appended but not synced by the previous writer are lost. Before
    /// appending, call `sync` on the new writer: it returns the durable length
    /// without I/O, telling you where to resume. That length can exceed the last
    /// one the previous writer saw returned.
    pub async fn reopen_stream(
        &self,
        name: &str,
        version: &LdsVersion,
    ) -> Result<(crate::StreamWriter, crate::StreamReader), LiminalDsError> {
        let (layer_idx, layer) = self.write_target()?;
        let name = validate_write_target(name, layer)?;
        crate::StreamWriter::reopen(
            Arc::clone(&self.storages[layer_idx]), layer.clone(), name, *version,
        ).await
    }

    /// Follows durable bytes on the layer named by an absolute, versioned URI.
    /// The follower owns its storage handle; callers choose when to call `next`.
    pub fn follow_stream(&self, uri: &str, from: u64) -> Result<crate::StreamFollower, LiminalDsError> {
        let (index, name, version) = self.resolve_stream_target(uri)?;
        Ok(crate::StreamFollower::new(
            Arc::clone(&self.storages[index]), name, version, uri.to_string(), from,
        ))
    }

    fn resolve_stream_target(&self, input: &str) -> Result<(usize, String, LdsVersion), LiminalDsError> {
        let uri = LdsUri::parse(input)?;
        if !uri.is_absolute() || !uri.is_versioned() {
            return Err(LiminalDsError::InvalidLdsUri {
                value: input.to_string(),
                reason: "stream reads require an absolute, versioned lds:// URI".into(),
            });
        }
        let (index, _, name) = uri.resolve_best_layer(&self.layers)
            .ok_or_else(|| LiminalDsError::ReadLayerMismatch { uri: input.to_string() })?;
        validate_item_name(&name)?;
        Ok((index, name, uri.version.expect("versioned URI")))
    }

    async fn stream_is_committed(
        &self,
        index: usize,
        name: &str,
        version: &LdsVersion,
    ) -> Result<bool, LiminalDsError> {
        match stream_index_status(self.storages[index].as_ref(), name, version).await? {
            Some(StreamStatus::Deleted) => Err(LiminalDsError::ItemNotFound { name: name.to_string() }),
            Some(_) => Ok(true),
            None => Ok(false),
        }
    }

    /// Returns publication status on the absolute, versioned URI's own layer.
    pub async fn stream_status(&self, uri: &str) -> Result<StreamStatus, LiminalDsError> {
        let (index, name, version) = self.resolve_stream_target(uri)?;
        if let Some(status) = stream_index_status(self.storages[index].as_ref(), &name, &version).await? {
            return Ok(status);
        }
        self.get_object_bytes(index, &stream_event_key(&name, &version), &name).await?;
        Ok(StreamStatus::Uncommitted)
    }

    /// Discovers unpublished streams in index-key order, merging all layers.
    /// Open writers are included. A new stream can have length zero before its
    /// head is written; broken or purged staging has no durable length.
    pub fn list_uncommitted_streams(
        &self,
        prefix: Option<&str>,
    ) -> futures_util::stream::BoxStream<'_, Result<UncommittedStream, LiminalDsError>> {
        let name_prefix = prefix.unwrap_or_default().to_owned();
        let event_prefix = format!("{STREAM_EVENT_ROOT}{name_prefix}");
        let streams = self.storages.iter().enumerate().map(|(layer_idx, storage)| {
            let event_prefix = event_prefix.clone();
            Box::pin(try_stream! {
                let mut keys = storage.list(&event_prefix, None);
                while let Some(object) = keys.try_next().await.map_err(storage_error)? {
                    if let Some(entry) = parse_stream_event_key(&object.key) {
                        yield (entry, layer_idx);
                    }
                }
            }) as futures_util::stream::BoxStream<'_, Result<(ListEntry, usize), LiminalDsError>>
        }).collect();
        let mut events = adjacency_dedup(kway_merge(streams), true);
        let mut objects = self.list_flat(prefix, true);
        Box::pin(try_stream! {
            let mut object = objects.try_next().await?;
            while let Some((event, layer_idx)) = events.try_next().await? {
                if !event.name.starts_with(&name_prefix) {
                    continue;
                }
                let event_key = object_key(&event.name, &event.version);
                while object.as_ref().is_some_and(|(entry, _)| {
                    object_key(&entry.name, &entry.version) < event_key
                }) {
                    object = objects.try_next().await?;
                }
                if object.as_ref().is_some_and(|(entry, _)| {
                    entry.name == event.name && entry.version == event.version
                }) {
                    continue;
                }
                let bytes = self.get_object_bytes(
                    layer_idx, &stream_event_key(&event.name, &event.version), &event.name,
                ).await?;
                let (content_type, user_metadata) = crate::stream::decode_stream_start(&bytes)?;
                let uri = LdsUri::absolute(&self.layers[layer_idx], &event.name, &event.version);
                let durable_length = match crate::stream::staged_length(
                    self.storages[layer_idx].as_ref(), &event.name, &event.version, &uri.to_string(),
                ).await {
                    Ok((length, _)) => Some(length),
                    Err(LiminalDsError::StagingMissing { .. }
                        | LiminalDsError::ItemNotFound { .. }
                        | LiminalDsError::Serialization(_)) => None,
                    Err(error) => Err(error)?,
                };
                yield UncommittedStream {
                    name: event.name, version: event.version, uri, layer_idx,
                    content_type, user_metadata,
                    durable_length,
                };
            }
        })
    }

    fn staging_storage(&self, layer: usize) -> Result<&dyn Storage, LiminalDsError> {
        self.storages.get(layer).map(|storage| storage.as_ref()).ok_or_else(|| {
            LiminalDsError::InvalidParameter {
                name: "layer".into(), reason: format!("layer {layer} does not exist"),
            }
        })
    }

    /// Classifies each stream in one layer's staging, holding one tail at a time.
    pub fn staged_streams(
        &self,
        layer: usize,
    ) -> futures_util::stream::BoxStream<'_, Result<StagedStream, LiminalDsError>> {
        Box::pin(try_stream! {
            let storage = self.staging_storage(layer)?;
            let mut listing = storage.list_delimited(STAGING_ROOT);
            let mut previous = None;
            while let Some(entry) = listing.try_next().await.map_err(storage_error)? {
                let key = match entry {
                    StorageEntry::Key(key) | StorageEntry::Prefix(key) => key,
                };
                let Some(tail) = staging_entry_tail(&key) else { continue };
                if previous.as_deref() == Some(tail) {
                    continue;
                }
                let mut stream = StagedStream {
                    tail: tail.to_string(), name: None, version: None,
                    state: StagedStreamState::Orphaned,
                };
                let head_key = staging_head_key_for_tail(tail).expect("listing tail is valid");
                if let Some((name, version)) = crate::stream::staged_identity(storage, &head_key, tail).await? {
                    stream.state = match storage.get(&stream_event_key(&name, &version)).await {
                        Ok(_) => if stream_index_status(storage, &name, &version).await?.is_some() {
                            StagedStreamState::Committed
                        } else {
                            StagedStreamState::Uncommitted
                        },
                        Err(StorageError::NotFound) => StagedStreamState::Orphaned,
                        Err(error) => Err(storage_error(error))?,
                    };
                    stream.name = Some(name);
                    stream.version = Some(version);
                }
                previous = Some(stream.tail.clone());
                yield stream;
            }
        })
    }

    /// Streams the head and every segment key for exactly one tail on one layer.
    pub fn staging_keys<'a>(
        &'a self,
        layer: usize,
        tail: &'a str,
    ) -> futures_util::stream::BoxStream<'a, Result<String, LiminalDsError>> {
        Box::pin(try_stream! {
            let storage = self.staging_storage(layer)?;
            let prefix = staging_tail_prefix(tail).ok_or_else(|| LiminalDsError::InvalidParameter {
                name: "tail".into(), reason: "expected 32 lowercase hexadecimal digits".into(),
            })?;
            let head_key = staging_head_key_for_tail(tail).expect("tail was validated");
            match storage.get(&head_key).await {
                Ok(_) => yield head_key,
                Err(StorageError::NotFound) => {},
                Err(error) => Err(storage_error(error))?,
            }
            let mut listing = storage.list(&prefix, None);
            while let Some(object) = listing.try_next().await.map_err(storage_error)? {
                yield object.key;
            }
        })
    }

    async fn stream_committed_size(
        &self,
        index: usize,
        name: &str,
        version: &LdsVersion,
    ) -> Result<u64, LiminalDsError> {
        let bytes = self.get_object_bytes(index, &metadata_key(version), name).await?;
        let metadata: SystemMetadata = serde_json::from_slice(&bytes)?;
        Ok(metadata.size)
    }

    /// Returns a stream's durable length on the layer named by its absolute,
    /// versioned URI, before or after commit. A head is only a seek hint.
    /// Before commit, a missing start event is `ItemNotFound` even if staging remains.
    pub async fn durable_length(&self, uri: &str) -> Result<u64, LiminalDsError> {
        let (index, name, version) = self.resolve_stream_target(uri)?;
        if self.stream_is_committed(index, &name, &version).await? {
            return self.stream_committed_size(index, &name, &version).await;
        }
        // Hard deletion leaves staging behind; without a start event it is not a stream.
        crate::stream::require_start_event(self.storages[index].as_ref(), &name, &version).await?;
        let staged = match crate::stream::staged_length(
            self.storages[index].as_ref(), &name, &version, uri,
        ).await {
            Ok((length, hint)) if hint.is_none_or(|hint| length >= hint) => return Ok(length),
            Ok((length, _)) => Ok(length),
            Err(error @ LiminalDsError::StagingMissing { .. }) => Err(error),
            Err(error) => return Err(error),
        };
        if self.stream_is_committed(index, &name, &version).await? {
            self.stream_committed_size(index, &name, &version).await
        } else {
            staged
        }
    }

    /// Streams raw bytes in `[start, end)`, clipped to the durable length.
    /// Requires an absolute, versioned URI. Empty ranges validate it but perform no I/O.
    /// Uncommitted reads seek directly to the first overlapping segment.
    pub fn read_range<'a>(
        &'a self,
        uri: &'a str,
        range: Range<u64>,
    ) -> futures_util::stream::BoxStream<'a, Result<Bytes, LiminalDsError>> {
        Box::pin(try_stream! {
            let (index, name, version) = self.resolve_stream_target(uri)?;
            if range.start >= range.end {
                return;
            }
            let storage = &self.storages[index];
            let mut offset = range.start;
            if !self.stream_is_committed(index, &name, &version).await? {
                let chunks = crate::stream::staged_range(
                    storage.as_ref(), &name, &version, uri, range.clone(),
                );
                futures_util::pin_mut!(chunks);
                let missing = loop {
                    match chunks.try_next().await {
                        Ok(Some(chunk)) => {
                            offset += chunk.len() as u64;
                            yield chunk;
                            if offset >= range.end {
                                return;
                            }
                        }
                        Ok(None) => break None,
                        Err(error @ LiminalDsError::StagingMissing { .. }) => break Some(error),
                        Err(error) => Err(error)?,
                    }
                };
                if !self.stream_is_committed(index, &name, &version).await? {
                    if let Some(error) = missing {
                        Err(error)?;
                    }
                    return;
                }
            }
            let size = self.stream_committed_size(index, &name, &version).await?;
            let mut chunks = self.committed_range(index, &name, &version, size, offset..range.end);
            while let Some(chunk) = chunks.try_next().await? {
                yield chunk;
            }
        })
    }

    /// Reads a pinned committed payload lazily, clipping requests to its stored size.
    fn committed_range(
        &self,
        layer_idx: usize,
        name: &str,
        version: &LdsVersion,
        size: u64,
        range: Range<u64>,
    ) -> futures_util::stream::BoxStream<'_, Result<Bytes, LiminalDsError>> {
        let key = data_key(version);
        let name = name.to_string();
        Box::pin(try_stream! {
            let mut offset = range.start;
            let end = range.end.min(size);
            while offset < end {
                let chunk_end = offset.saturating_add(crate::COMMITTED_READ_CHUNK_SIZE).min(end);
                let chunk = self.storages[layer_idx].get_range(&key, offset..chunk_end)
                    .await.map_err(|error| match error {
                        StorageError::NotFound => LiminalDsError::ItemNotFound { name: name.clone() },
                        other => storage_error(other),
                    })?;
                offset = chunk_end;
                yield chunk;
            }
        })
    }

    /// Streams stored bytes of a live item without decoding or decompression.
    /// Resolves and pins the version before returning; chunks do not recheck liveness.
    /// Ranges are half-open and clipped to the stored size. Empty ranges fetch no data.
    pub async fn stream(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
        range: Option<Range<u64>>,
    ) -> Result<(SystemMetadata, usize, futures_util::stream::BoxStream<'_, Result<Bytes, LiminalDsError>>), LiminalDsError> {
        let (metadata, layer_idx) = self.get_metadata(name, version).await?;
        let chunks = self.committed_range(
            layer_idx, &metadata.name, &metadata.version, metadata.size,
            range.unwrap_or(0..metadata.size),
        );
        Ok((metadata, layer_idx, chunks))
    }

    /// Fetches an object using a layer-relative key and returns its body bytes.
    ///
    /// Maps `StorageError::NotFound` to `LiminalDsError::ItemNotFound`;
    /// everything else maps to `LiminalDsError::Storage`.
    #[instrument(level = "debug", skip(self, name), fields(layer_idx, key))]
    async fn get_object_bytes(
        &self,
        layer_idx: usize,
        key: &str,
        name: &str,
    ) -> Result<Bytes, LiminalDsError> {
        let t = Instant::now();
        let data = self.storages[layer_idx].get(key).await.map_err(|error| match error {
            StorageError::NotFound => LiminalDsError::ItemNotFound {
                name: name.to_string(),
            },
            other => storage_error(other),
        })?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "get_object_bytes");
        Ok(data)
    }

    /// Fetch metadata for a single item without downloading the data blob.
    ///
    /// Returns `(SystemMetadata, layer_idx)` with last-writer-wins semantics.
    /// A known version starts the narrow listing and a metadata GET per layer
    /// together; only the listing decides liveness and the serving layer.
    /// A latest read lists the whole history before fetching the winner's
    /// metadata. Neither path fetches the payload.
    #[instrument(level = "debug", skip(self), fields(name, versioned = version.is_some()))]
    pub async fn get_metadata(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
    ) -> Result<(SystemMetadata, usize), LiminalDsError> {
        let (_, metadata, layer_idx) = self.read_item(name, version, false).await?;
        Ok((metadata, layer_idx))
    }

    /// The index alone selects a live winner. Early GET outcomes are retained
    /// until that decision, and losing requests are dropped without waiting.
    async fn read_item(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
        payload: bool,
    ) -> Result<(Option<Bytes>, SystemMetadata, usize), LiminalDsError> {
        use std::future::Future;
        use futures_util::future::{maybe_done, poll_fn};

        let (name, effective_version) = resolve_read_target(name, version, &self.layers)?;
        let fetch = |layer_idx, version: LdsVersion| {
            let name = &name;
            (
                maybe_done(Box::pin(async move {
                    self.get_object_bytes(layer_idx, &metadata_key(&version), name).await
                })),
                maybe_done(Box::pin(async move {
                    if payload {
                        self.get_object_bytes(layer_idx, &data_key(&version), name).await.map(Some)
                    } else {
                        Ok(None)
                    }
                })),
            )
        };
        let mut requests: Vec<_> = effective_version.as_ref().map(|version| {
            (0..self.layers.len())
                .map(|layer_idx| fetch(layer_idx, *version))
                .collect()
        }).unwrap_or_default();

        // Build the S3 prefix: narrow to a single version if specified,
        // or all versions for latest-version resolution.
        let s3_prefix = match &effective_version {
            Some(v) => version_prefix(&name, v),
            None => objects_prefix(&name),
        };

        let t = Instant::now();
        let stream = self.version_entry_stream(&name, &s3_prefix, true);
        futures_util::pin_mut!(stream);

        // For specific version: the stream should yield exactly one entry
        // (or its deletion marker). For latest: consume to the end and
        // take the last live entry (highest live version wins via sorted merge).
        let listing = async {
            let winning = if effective_version.is_some() {
                // Specific version: take the first (and only) deduped entry.
                stream.next().await
            } else {
                // Latest version: consume the history, retaining one live entry.
                let mut last = None;
                while let Some(result) = stream.next().await {
                    let (entry, layer_idx) = result?;
                    if !entry.is_deleted {
                        last = Some(Ok((entry, layer_idx)));
                    }
                }
                last
            };

            let (entry, layer_idx) = match winning {
                Some(result) => result?,
                None => return Err(LiminalDsError::ItemNotFound { name: name.clone() }),
            };
            if entry.is_deleted {
                debug!(name = %name, "version is a deletion marker");
                return Err(LiminalDsError::ItemNotFound { name: name.clone() });
            }
            Ok((entry, layer_idx))
        };
        futures_util::pin_mut!(listing);
        let (entry, layer_idx) = poll_fn(|cx| {
            // Poll all GETs regardless of their outcomes. Only the listing can
            // authorize returning one; cancellation stays inside this future.
            for (metadata_request, data_request) in &mut requests {
                let _ = Pin::new(metadata_request).poll(cx);
                let _ = Pin::new(data_request).poll(cx);
            }
            listing.as_mut().poll(cx)
        }).await?;

        let (mut metadata_request, mut data_request) = if effective_version.is_some() {
            let winner = requests.swap_remove(layer_idx);
            drop(requests);
            winner
        } else {
            fetch(layer_idx, entry.version)
        };
        poll_fn(|cx| {
            let _ = Pin::new(&mut data_request).poll(cx);
            Pin::new(&mut metadata_request).poll(cx)
        }).await;
        let metadata_bytes = Pin::new(&mut metadata_request)
            .take_output().expect("completed metadata read")?;
        // Metadata fetch and decoding errors cancel the payload request.
        let metadata: SystemMetadata = serde_json::from_slice(&metadata_bytes)?;
        (&mut data_request).await;
        let data = Pin::new(&mut data_request).take_output().expect("completed payload read")?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "read_item resolved");
        Ok((data, metadata, layer_idx))
    }

    /// Retrieves a specific version of `name`, or the latest version if
    /// `version` is `None`.
    ///
    /// Returns the raw data bytes, the associated `SystemMetadata`, and the
    /// index of the layer the item was found on. For known versions, listing,
    /// metadata and payload requests start together on every layer, but only
    /// the listing selects the live winner. For latest reads, the whole history
    /// is listed first, then the winner's metadata and payload are fetched together.
    #[instrument(level = "debug", skip(self), fields(name))]
    pub async fn get(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
    ) -> Result<(Bytes, SystemMetadata, usize), LiminalDsError> {
        let get_start = Instant::now();

        let (data, meta, layer_idx) = self.read_item(name, version, true).await?;
        let data = data.expect("payload requested");

        info!(%name, total_ms = get_start.elapsed().as_millis() as u64, data_size = data.len(), "get succeeded");
        Ok((data, meta, layer_idx))
    }

    /// Lists parsed object keys under a layer-relative prefix.
    fn list_objects_prefix(
        &self,
        layer_idx: usize,
        prefix: &str,
    ) -> Pin<Box<dyn Stream<Item = Result<ParsedObjectKey, LiminalDsError>> + Send + '_>> {
        let prefix = prefix.to_string();
        Box::pin(try_stream! {
            let mut keys = self.storages[layer_idx].list(&prefix, None);
            while let Some(key) = keys.next().await {
                let key = key.map_err(storage_error)?.key;
                if let Some(parsed) = ParsedObjectKey::parse(&key) {
                    yield parsed;
                }
            }
        })
    }

    /// Streams byte-ordered, interleaved directory prefixes and leaves for one layer.
    fn list_objects_delimiter(
        &self,
        layer_idx: usize,
        prefix: &str,
    ) -> Pin<Box<dyn Stream<Item = Result<(PrefixEntry<ListEntry>, usize), LiminalDsError>> + Send + '_>> {
        let prefix = prefix.to_string();
        Box::pin(try_stream! {
            let mut entries = self.storages[layer_idx].list_delimited(&prefix);
            while let Some(entry) = entries.next().await {
                match entry.map_err(storage_error)? {
                    StorageEntry::Key(key) => {
                        if let Some(parsed) = ParsedObjectKey::parse(&key) {
                            yield (PrefixEntry::Leaf(ListEntry::from(parsed)), layer_idx);
                        }
                    }
                    StorageEntry::Prefix(prefix) => {
                        if let Some(item_prefix) = prefix.strip_prefix("objects/") {
                            if !item_prefix.is_empty() {
                                yield (PrefixEntry::Directory(item_prefix.to_string()), layer_idx);
                            }
                        }
                    }
                }
            }
        })
    }

    /// Fetches the full [`SystemMetadata`] for a [`ListEntry`].
    ///
    /// For live entries, fetches the metadata blob from `metadata/{tail}`.
    /// For deletion entries, constructs a synthetic `SystemMetadata` with
    /// `content_type: ContentType::Deleted` and sentinel zero values.
    #[instrument(level = "debug", skip(self, entry))]
    async fn fetch_metadata_for_entry(
        &self,
        entry: &ListEntry,
        layer_idx: usize,
    ) -> Result<SystemMetadata, LiminalDsError> {
        if entry.is_deleted {
            Ok(SystemMetadata {
                metadata_version: 1,
                name: entry.name.clone(),
                version: entry.version,
                size: 0,
                content_type: ContentType::Deleted,
                written_at: *entry.version.timestamp().as_datetime(),
                user_metadata: serde_json::Value::Null,
            })
        } else {
            let bytes = self.get_object_bytes(layer_idx, &metadata_key(&entry.version), &entry.name).await?;
            let metadata: SystemMetadata = serde_json::from_slice(&bytes)?;
            Ok(metadata)
        }
    }

    /// Concurrency limit for metadata fetches in
    /// `list_with_metadata` / `get_history_with_metadata`.
    const LIST_METADATA_CONCURRENCY: usize = 64;

    /// Flat listing core — no delimiter. Returns a merged, deduped stream
    /// of all `(name, version)` pairs across layers.
    fn list_flat(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>> {
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };

        let layer_streams: Vec<_> = self
            .layers
            .iter()
            .enumerate()
            .map(|(layer_idx, _)| {
                let s = self.list_objects_prefix(layer_idx, &s3_prefix);
                Box::pin(s.map(move |r| r.map(|pk| (ListEntry::from(pk), layer_idx))))
                    as Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>>
            })
            .collect();

        let merged = kway_merge(layer_streams);
        Box::pin(adjacency_dedup(merged, include_deleted))
    }

    /// Delimiter listing core: merges interleaved directories and leaves in
    /// byte order, deduplicating adjacent directories and `(name, version)` pairs.
    fn list_delimiter(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<PrefixEntry<(ListEntry, usize)>, LiminalDsError>> + Send + '_>> {
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };

        let layer_streams: Vec<_> = self
            .layers
            .iter()
            .enumerate()
            .map(|(layer_idx, _)| self.list_objects_delimiter(layer_idx, &s3_prefix))
            .collect();

        let merged = kway_merge(layer_streams);
        Box::pin(adjacency_dedup(merged, include_deleted).map(|result| {
            result.map(|(entry, layer_idx)| match entry {
                PrefixEntry::Directory(prefix) => PrefixEntry::Directory(prefix),
                PrefixEntry::Leaf(entry) => PrefixEntry::Leaf((entry, layer_idx)),
            })
        }))
    }

    /// Returns a stream of every `(name, version)` pair matching the prefix,
    /// globally sorted by index key through the version, with cross-layer dedup (highest
    /// `layer_idx` wins) and same-layer dedup (deletion markers win).
    ///
    /// **All versions** of each item are included — callers that want only the
    /// latest version per item must reduce client-side.
    ///
    /// Memory usage is O(k) where k is the number of layers.
    ///
    /// Unlike [`get_history`], this method returns the stream
    /// directly (no `Result` wrapper) because construction cannot fail —
    /// there is no URI validation step.
    pub fn list(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list stream created");
        instrumented_list_stream(self.list_flat(prefix, include_deleted), span, "list")
    }

    /// Returns a stream of [`PrefixEntry`] items — directory prefixes and
    /// leaf `(ListEntry, layer_idx)` pairs — for the first level of
    /// hierarchy under `prefix`.
    ///
    /// Uses delimiter-based grouping from each storage layer.
    /// Directory prefixes and leaves are interleaved in byte order of the
    /// directory prefix or leaf index key through the version, using O(k) memory
    /// for k layers.
    pub fn list_prefixes(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<PrefixEntry<(ListEntry, usize)>, LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list_prefixes", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list_prefixes stream created");

        instrumented_list_stream(
            self.list_delimiter(prefix, include_deleted),
            span,
            "list_prefixes",
        )
    }

    /// Returns a stream of [`PrefixEntry`] items — directory prefixes and
    /// leaf items with full [`SystemMetadata`].
    ///
    /// Leaf metadata fetches are pipelined with up to
    /// [`LIST_METADATA_CONCURRENCY`] in-flight. Directories and leaves remain
    /// interleaved in byte order of directory prefixes and leaf index keys through
    /// the version. Directories wait only for preceding leaves, never later ones.
    pub fn list_prefixes_with_metadata(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<PrefixEntry<SystemMetadata>, LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list_prefixes_with_metadata", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list_prefixes_with_metadata stream created");

        let entry_stream = self.list_delimiter(prefix, include_deleted);
        let store = self.clone();
        let inner = Box::pin(try_stream! {
            let mut entry_stream = std::pin::pin!(
                entry_stream
                    .map(move |result| {
                        let store = store.clone();
                        async move {
                            Ok::<PrefixEntry<SystemMetadata>, LiminalDsError>(match result? {
                                PrefixEntry::Directory(prefix) => PrefixEntry::Directory(prefix),
                                PrefixEntry::Leaf((entry, layer_idx)) => PrefixEntry::Leaf(
                                    store.fetch_metadata_for_entry(&entry, layer_idx).await?,
                                ),
                            })
                        }
                    })
                    .buffered(Self::LIST_METADATA_CONCURRENCY)
            );
            while let Some(item) = entry_stream.next().await {
                yield item?;
            }
        });
        instrumented_list_stream(inner, span, "list_prefixes_with_metadata")
    }

    /// Returns a stream of `(SystemMetadata, layer_idx)` pairs, globally
    /// sorted by index key through the version, with cross-layer dedup applied.
    ///
    /// Metadata fetches are pipelined with up to
    /// [`LIST_METADATA_CONCURRENCY`] in-flight, using `buffered()` (not
    /// `buffer_unordered`) to preserve sort order.
    pub fn list_with_metadata(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<(SystemMetadata, usize), LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list_with_metadata", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list_with_metadata stream created");

        let entry_stream = self.list_flat(prefix, include_deleted);
        let store = self.clone();
        let inner = Box::pin(
            entry_stream
                .map(move |result| {
                    let store = store.clone();
                    async move {
                        let (entry, layer_idx) = result?;
                        let metadata = store.fetch_metadata_for_entry(&entry, layer_idx).await?;
                        Ok((metadata, layer_idx))
                    }
                })
                .buffered(Self::LIST_METADATA_CONCURRENCY),
        );
        instrumented_list_stream(inner, span, "list_with_metadata")
    }

    /// Uninstrumented core of [`get_history`] — resolves the name, builds
    /// the merged/deduped stream, but does not wrap it in a tracing guard.
    fn get_history_raw(
        &self,
        name: &str,
        include_deleted: bool,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>>,
        LiminalDsError,
    > {
        let (resolved_name, effective_version) = resolve_read_target(name, None, &self.layers)?;
        if effective_version.is_some() {
            return Err(LiminalDsError::VersionedUriNotAccepted {
                uri: name.to_string(),
            });
        }
        let prefix = objects_prefix(&resolved_name);
        Ok(self.version_entry_stream(&resolved_name, &prefix, include_deleted))
    }

    /// Build a merged, deduped stream of `(ListEntry, layer_idx)` pairs from
    /// all layers.
    ///
    /// `name` is the exact item name to filter on (the S3 prefix may be broader
    /// than the exact name).  `s3_prefix` controls the `ListObjectsV2` prefix
    /// sent to each layer — callers choose between:
    /// - `objects/{name}.` — all versions of this item
    /// - `objects/{name}.{version}.` — a single version across layers
    ///
    /// The returned stream is sorted by version (oldest first) with cross-layer
    /// LWW dedup applied.
    fn version_entry_stream(
        &self,
        name: &str,
        s3_prefix: &str,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>> {
        let name = name.to_string();
        let s3_prefix = s3_prefix.to_string();

        let layer_streams: Vec<_> = self
            .layers
            .iter()
            .enumerate()
            .map(|(layer_idx, _)| {
                let name = name.clone();
                let s = self.list_objects_prefix(layer_idx, &s3_prefix);
                // The S3 prefix may match longer names (e.g. prefix "foo"
                // matches "foobar"), so we still need an exact-name filter.
                Box::pin(s.filter_map(move |r| {
                    let name = name.clone();
                    async move {
                        match r {
                            Err(e) => Some(Err(e)),
                            Ok(pk) if pk.name() == name => {
                                Some(Ok((ListEntry::from(pk), layer_idx)))
                            }
                            _ => None,
                        }
                    }
                }))
                    as Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>>
            })
            .collect();

        let merged = kway_merge(layer_streams);
        let deduped = adjacency_dedup(merged, include_deleted);
        Box::pin(deduped)
    }

    /// Returns a stream of `(ListEntry, layer_idx)` pairs for all versions
    /// of a single item, sorted by version (oldest first), with cross-layer
    /// dedup applied.
    ///
    /// By default, deletion markers are excluded. Pass `include_deleted = true`
    /// to include them.
    pub fn get_history(
        &self,
        name: &str,
        include_deleted: bool,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>>,
        LiminalDsError,
    > {
        let raw = self.get_history_raw(name, include_deleted)?;
        let span = tracing::debug_span!("get_history", %name, include_deleted);
        debug!(parent: &span, "get_history stream created");
        Ok(instrumented_list_stream(raw, span, "get_history"))
    }

    /// Returns a stream of `(SystemMetadata, layer_idx)` pairs for all
    /// versions of a single item, sorted by version (oldest first), with
    /// cross-layer dedup applied.
    ///
    /// By default, deletion markers are excluded. Pass `include_deleted = true`
    /// to include them.
    ///
    /// Metadata fetches are pipelined with up to
    /// [`LIST_METADATA_CONCURRENCY`] in-flight, using `buffered()` (not
    /// `buffer_unordered`) to preserve sort order.
    pub fn get_history_with_metadata(
        &self,
        name: &str,
        include_deleted: bool,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<(SystemMetadata, usize), LiminalDsError>> + Send + '_>>,
        LiminalDsError,
    > {
        let entry_stream = self.get_history_raw(name, include_deleted)?;
        let span = tracing::debug_span!("get_history_with_metadata", %name, include_deleted);
        debug!(parent: &span, "get_history_with_metadata stream created");
        let store = self.clone();
        let inner = Box::pin(
            entry_stream
                .map(move |result| {
                    let store = store.clone();
                    async move {
                        let (entry, layer_idx) = result?;
                        let metadata = store.fetch_metadata_for_entry(&entry, layer_idx).await?;
                        Ok((metadata, layer_idx))
                    }
                })
                .buffered(Self::LIST_METADATA_CONCURRENCY),
        );
        Ok(instrumented_list_stream(inner, span, "get_history_with_metadata"))
    }

    /// Write an Arrow RecordBatch as a new version of `name`.
    ///
    /// The batch is serialized to Feather v2 (Arrow IPC file format) with the
    /// given compression, then stored via the normal put path.
    #[instrument(level = "debug", skip(self, batch, user_metadata), fields(name))]
    pub async fn put_feather(
        &self,
        name: &str,
        batch: &RecordBatch,
        compression: FeatherCompression,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let t = Instant::now();
        let data = feather_codec::encode(batch, compression)?;
        debug!(elapsed_us = t.elapsed().as_micros() as u64, "feather encode");
        let ct = ContentType::Feather { compression };
        let result = self.put(name, data, ct, user_metadata).await;
        if result.is_ok() {
            info!(%name, total_ms = t.elapsed().as_millis() as u64, "put_feather succeeded");
        }
        result
    }

    /// Retrieve `name` as an Arrow RecordBatch.
    ///
    /// If `version` is `None`, returns the latest version. Errors if the
    /// stored content type is not Feather.
    ///
    /// Returns the RecordBatch, metadata, and the index of the layer the item
    /// was found on.
    #[instrument(level = "debug", skip(self), fields(name))]
    pub async fn get_feather(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
    ) -> Result<(RecordBatch, SystemMetadata, usize), LiminalDsError> {
        let get_start = Instant::now();
        let (data, meta, layer_idx) = self.get(name, version).await?;
        match &meta.content_type {
            ContentType::Feather { .. } => {}
            other => {
                return Err(LiminalDsError::UnsupportedContentType {
                    content_type: format!("expected feather, got {:?}", other),
                })
            }
        }
        let t = Instant::now();
        let batch = feather_codec::decode(&data)?;
        debug!(elapsed_us = t.elapsed().as_micros() as u64, "feather decode");
        info!(%name, total_ms = get_start.elapsed().as_millis() as u64, "get_feather succeeded");
        Ok((batch, meta, layer_idx))
    }

    /// Write a deletion marker to a pre-resolved layer index.
    ///
    /// This avoids redundant write-layer resolution when called in a loop
    /// (e.g. from [`batch_delete`]).
    async fn write_deletion_marker_to(
        &self,
        name: &str,
        version: &LdsVersion,
        layer_idx: usize,
    ) -> Result<(), LiminalDsError> {
        let del_key = deletion_key(name, version);
        self.storages[layer_idx].put(&del_key, Bytes::new()).await.map_err(storage_error)?;

        Ok(())
    }

    /// Writes a deletion marker for one explicit version to the last layer.
    ///
    /// `name` may be a bare name, relative URI or absolute `lds://` URI.
    /// A URI carrying `?version=` returns `ConflictingVersion`: the version
    /// must be supplied through the parameter. Missing versions return
    /// [`LiminalDsError::ItemNotFound`].
    #[instrument(level = "debug", skip(self), fields(name))]
    pub async fn delete(
        &self,
        name: &str,
        version: &LdsVersion,
    ) -> Result<(), LiminalDsError> {
        let t = Instant::now();
        let (layer_idx, layer) = self.write_target()?;
        let (name, _) = resolve_delete_target(name, Some(version), layer)?;
        let prefix = version_prefix(&name, version);
        let stream = self.version_entry_stream(&name, &prefix, true);
        futures_util::pin_mut!(stream);
        let _ = match stream.next().await {
            Some(result) => result?,
            None => return Err(LiminalDsError::ItemNotFound { name }),
        };
        self.write_deletion_marker_to(&name, version, layer_idx).await?;
        info!(%name, %version, total_ms = t.elapsed().as_millis() as u64, "delete succeeded");
        Ok(())
    }

    /// Logically delete multiple items according to a [`BatchDeleteSpec`].
    ///
    /// - **`versions`** — each `(name, version)` pair is targeted directly
    ///   (no latest-version scan). Multiple versions of the same item are
    ///   supported.
    /// - **`all_versions`** — every live (non-deleted) version of each name
    ///   is enumerated via [`get_history`] and deleted.
    /// - **`prefixes`** — live items matching each prefix are discovered via
    ///   [`list`] and deleted.
    ///
    /// All fields are additive. Each explicit `versions` tuple and each live
    /// version actually yielded by `all_versions` or `prefixes` gets an outcome;
    /// repeated targets are not deduplicated. Expansion and writes overlap, so
    /// later listings may skip versions already deleted by this batch. Overlapping
    /// listings therefore have no fixed outcome count.
    /// Expansion streams into at most `concurrency` lookups and marker writes;
    /// outcomes arrive as they finish, in any order.
    ///
    /// **Note:** prefix and `all_versions` expansion are not atomic — items
    /// written after expansion begins may not be deleted.
    #[instrument(level = "debug", skip(self, spec), fields(
        version_count = spec.versions.len(),
        all_versions_count = spec.all_versions.len(),
        prefix_count = spec.prefixes.len(),
        concurrency = spec.concurrency.unwrap_or(16),
    ))]
    pub fn batch_delete<'a>(
        &'a self,
        spec: BatchDeleteSpec<'a>,
    ) -> impl Stream<Item = DeleteOutcome> + Send + 'a {
        let concurrency = spec.concurrency.unwrap_or(16);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        // A source yields either a target (with its listing status) or an
        // expansion failure. Only the bounded write buffer retains targets.
        let targets = async_stream::stream! {
            for (raw, version) in spec.versions {
                let target = self.write_target()
                    .and_then(|(_, layer)| validate_write_target(raw, layer));
                match target {
                    Ok(name) => yield Ok((name, *version, false)),
                    Err(error) => yield Err(DeleteOutcome {
                        name: raw.to_string(), version: None, result: Err(error),
                    }),
                }
            }
            for raw in spec.all_versions {
                let target = self.write_target()
                    .and_then(|(_, layer)| validate_write_target(raw, layer));
                let name = match target {
                    Ok(name) => name,
                    Err(error) => {
                        yield Err(DeleteOutcome {
                            name: raw.to_string(), version: None, result: Err(error),
                        });
                        continue;
                    }
                };
                let history = match self.get_history(&name, false) {
                    Ok(history) => history,
                    Err(error) => {
                        yield Err(DeleteOutcome { name, version: None, result: Err(error) });
                        continue;
                    }
                };
                futures_util::pin_mut!(history);
                while let Some(entry) = history.next().await {
                    match entry {
                        Ok((entry, _)) => yield Ok((entry.name, entry.version, true)),
                        Err(error) => {
                            yield Err(DeleteOutcome {
                                name: name.clone(), version: None, result: Err(error),
                            });
                            break;
                        }
                    }
                }
            }
            for prefix in spec.prefixes {
                if let Err(error) = self.write_target() {
                    yield Err(DeleteOutcome {
                        name: prefix.to_string(), version: None, result: Err(error),
                    });
                    continue;
                }
                let entries = self.list(Some(prefix), false);
                futures_util::pin_mut!(entries);
                while let Some(entry) = entries.next().await {
                    match entry {
                        Ok((entry, _)) if entry.name.starts_with(prefix) => {
                            yield Ok((entry.name, entry.version, true));
                        }
                        Ok(_) => {}
                        Err(error) => {
                            yield Err(DeleteOutcome {
                                name: prefix.to_string(), version: None, result: Err(error),
                            });
                            break;
                        }
                    }
                }
            }
        };
        targets.map(move |target| async move {
            let (name, version, known) = match target {
                Ok(target) => target,
                Err(outcome) => return outcome,
            };
            let result = async {
                let (layer_idx, _) = self.write_target()?;
                if !known {
                    let prefix = version_prefix(&name, &version);
                    let entries = self.version_entry_stream(&name, &prefix, true);
                    futures_util::pin_mut!(entries);
                    match entries.next().await {
                        Some(entry) => { entry?; }
                        None => return Err(LiminalDsError::ItemNotFound { name: name.clone() }),
                    }
                }
                self.write_deletion_marker_to(&name, &version, layer_idx).await
            }.await;
            DeleteOutcome { name, version: Some(version), result }
        }).buffer_unordered(concurrency)
    }

    // -- Batch API ------------------------------------------------------------

    /// Fetch metadata for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// `concurrency` caps in-flight item reads, each of which may issue several
    /// storage requests. Defaults to 64 — reads are I/O-bound, so a value far
    /// above the CPU core count is appropriate. Must be >= 1.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_metadata(
        &self,
        items: &[(&str, Option<LdsVersion>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: storage backends are Arc-backed,
        // and layers is a small Vec of lightweight Layer structs.
        let store = Arc::new(self.clone());

        let mut handles = Vec::with_capacity(items.len());
        for (name, version) in items.iter() {
            let sem = semaphore.clone();
            let store = store.clone();
            let name = name.to_string();
            let version = *version;

            handles.push(tokio::spawn(async move {
                let _permit = sem
                    .acquire()
                    .await
                    .expect("batch_get_metadata semaphore closed unexpectedly");
                store.get_metadata(&name, version.as_ref()).await
            }));
        }

        // Collect results in spawn order; all tasks run concurrently.
        let mut out = Vec::with_capacity(items.len());
        for handle in handles {
            out.push(match handle.await {
                Ok(result) => result,
                Err(e) => Err(LiminalDsError::Storage(format!("batch task panicked: {e}"))),
            });
        }
        info!(batch_size = out.len(), concurrency = concurrency, total_ms = t.elapsed().as_millis() as u64, "batch_get_metadata succeeded");
        out
    }

    /// Fetch Feather RecordBatches for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// Returns `UnsupportedContentType` for any item whose stored content type
    /// is not Feather.
    ///
    /// `concurrency` caps in-flight item reads, each of which may issue several
    /// storage requests. Defaults to 64. Panics if `concurrency` is `Some(0)`.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_feather(
        &self,
        items: &[(&str, Option<LdsVersion>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(RecordBatch, SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: storage backends are Arc-backed,
        // and layers is a small Vec of lightweight Layer structs.
        let store = Arc::new(self.clone());

        let mut handles = Vec::with_capacity(items.len());
        for (name, version) in items.iter() {
            let sem = semaphore.clone();
            let store = store.clone();
            let name = name.to_string();
            let version = *version;

            handles.push(tokio::spawn(async move {
                let _permit = sem
                    .acquire()
                    .await
                    .expect("batch_get_feather semaphore closed unexpectedly");
                store.get_feather(&name, version.as_ref()).await
            }));
        }

        // Collect results in spawn order; all tasks run concurrently.
        let mut out = Vec::with_capacity(items.len());
        for handle in handles {
            out.push(match handle.await {
                Ok(result) => result,
                Err(e) => Err(LiminalDsError::Storage(format!("batch task panicked: {e}"))),
            });
        }
        info!(batch_size = out.len(), concurrency = concurrency, total_ms = t.elapsed().as_millis() as u64, "batch_get_feather succeeded");
        out
    }

    /// Fetch raw bytes for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// `concurrency` caps in-flight item reads, each of which may issue several
    /// storage requests. Defaults to 64. Panics if `concurrency` is `Some(0)`.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_raw(
        &self,
        items: &[(&str, Option<LdsVersion>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(Bytes, SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: storage backends are Arc-backed,
        // and layers is a small Vec of lightweight Layer structs.
        let store = Arc::new(self.clone());

        // Spawn all tasks upfront. Using Vec<JoinHandle> instead of JoinSet
        // preserves spawn order — awaiting handles sequentially collects results
        // in input order without index tracking.
        let mut handles = Vec::with_capacity(items.len());
        for (name, version) in items.iter() {
            let sem = semaphore.clone();
            let store = store.clone();
            let name = name.to_string();
            let version = *version;

            handles.push(tokio::spawn(async move {
                let _permit = sem
                    .acquire()
                    .await
                    .expect("batch_get_raw semaphore closed unexpectedly");
                store.get(&name, version.as_ref()).await
            }));
        }

        // Collect results in spawn order; all tasks run concurrently.
        let mut out = Vec::with_capacity(items.len());
        for handle in handles {
            out.push(match handle.await {
                Ok(result) => result,
                Err(e) => Err(LiminalDsError::Storage(format!("batch task panicked: {e}"))),
            });
        }
        info!(batch_size = out.len(), concurrency = concurrency, total_ms = t.elapsed().as_millis() as u64, "batch_get_raw succeeded");
        out
    }

    // -- Layer accessors ------------------------------------------------------

    /// Returns a reference to the layers slice.
    pub fn layers(&self) -> &[Layer] {
        &self.layers
    }

    /// Returns a reference to the write layer (last layer).
    ///
    /// Returns `None` if no layers are configured.
    pub fn write_layer(&self) -> Option<&Layer> {
        self.write_target().ok().map(|(_, layer)| layer)
    }

    /// Returns a reference to a layer by index.
    ///
    /// Returns `None` if `index` is out of bounds.
    pub fn layer(&self, index: usize) -> Option<&Layer> {
        self.layers.get(index)
    }

    /// Returns the S3 root URLs for all layers.
    pub fn layer_roots(&self) -> Vec<&str> {
        self.layers.iter().map(Layer::root).collect()
    }

    // -- Flat typed methods ---------------------------------------------------

    /// Write a JSON value as a new version of `name`.
    ///
    /// Serializes `data` to bytes, optionally compresses with the given
    /// `compression` codec, and stores with `ContentType::Json`.
    /// `JsonCompression::None` stores uncompressed.
    /// Accepts bare item names or absolute `lds://` URIs.
    #[instrument(level = "debug", skip(self, data, user_metadata), fields(name))]
    pub async fn put_json(
        &self,
        name: &str,
        data: &serde_json::Value,
        compression: JsonCompression,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let t = Instant::now();
        let raw = serde_json::to_vec(data)?;
        debug!(elapsed_us = t.elapsed().as_micros() as u64, "json serialize");
        let bytes = json_codec::compress(raw, compression)?;
        let ct = ContentType::Json { compression };
        let result = self.put(name, bytes, ct, user_metadata).await;
        if result.is_ok() {
            info!(%name, total_ms = t.elapsed().as_millis() as u64, "put_json succeeded");
        }
        result
    }

    /// Retrieve `name` as a JSON value.
    ///
    /// If `version` is `None`, returns the latest version. Errors if the
    /// stored content type is not JSON.
    ///
    /// Returns the deserialized value, metadata, and layer index.
    #[instrument(level = "debug", skip(self), fields(name))]
    pub async fn get_json(
        &self,
        name: &str,
        version: Option<&LdsVersion>,
    ) -> Result<(serde_json::Value, SystemMetadata, usize), LiminalDsError> {
        let get_start = Instant::now();
        let (data, meta, layer_idx) = self.get(name, version).await?;
        let compression = match &meta.content_type {
            ContentType::Json { compression } => *compression,
            other => {
                return Err(LiminalDsError::UnsupportedContentType {
                    content_type: format!("expected json, got {:?}", other),
                })
            }
        };
        let t = Instant::now();
        let decompressed = json_codec::decompress(data, compression)?;
        let value: serde_json::Value = serde_json::from_slice(&decompressed)?;
        debug!(elapsed_us = t.elapsed().as_micros() as u64, "json deserialize");
        info!(%name, total_ms = get_start.elapsed().as_millis() as u64, "get_json succeeded");
        Ok((value, meta, layer_idx))
    }
}

/// Shared merge view for flat leaves and hierarchical entries, without
/// allocating index keys or inventing leaf metadata for directories.
trait MergeEntry: Send {
    fn key_prefix(&self) -> (&str, &[u8]);
    fn leaf(&self) -> Option<&ListEntry>;
}

impl MergeEntry for ListEntry {
    fn key_prefix(&self) -> (&str, &[u8]) {
        (&self.name, b".LDS")
    }

    fn leaf(&self) -> Option<&ListEntry> {
        Some(self)
    }
}

impl MergeEntry for PrefixEntry<ListEntry> {
    fn key_prefix(&self) -> (&str, &[u8]) {
        match self {
            PrefixEntry::Directory(prefix) => (prefix, b""),
            PrefixEntry::Leaf(entry) => entry.key_prefix(),
        }
    }

    fn leaf(&self) -> Option<&ListEntry> {
        match self {
            PrefixEntry::Directory(_) => None,
            PrefixEntry::Leaf(entry) => Some(entry),
        }
    }
}

/// Wrapper for the min-heap: reversed index-key order through the version
/// so `BinaryHeap` (a max-heap) yields the smallest key first.
struct HeapItem<T> {
    entry: T,
    layer_idx: usize,
    /// Index into the `streams` vec so we know which stream to pull from next.
    stream_idx: usize, // not part of Ord — used only for stream bookkeeping
}

impl<T: MergeEntry> PartialEq for HeapItem<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl<T: MergeEntry> Eq for HeapItem<T> {}

impl<T: MergeEntry> PartialOrd for HeapItem<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: MergeEntry> Ord for HeapItem<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse index-key order through the version for the max-heap.
        // Include the delimiter so distinct names follow backend key order;
        // it is forbidden inside names, so equal sequences mean equal names.
        // Break ties by layer_idx (higher layer wins).
        let (name, suffix) = self.entry.key_prefix();
        let (other_name, other_suffix) = other.entry.key_prefix();
        other_name.bytes().chain(other_suffix.iter().copied())
            .cmp(name.bytes().chain(suffix.iter().copied()))
            .then_with(|| other.entry.leaf().cmp(&self.entry.leaf()))
            .then(self.layer_idx.cmp(&other.layer_idx))
    }
}

/// K-way merge of k sorted streams into a single globally-sorted stream.
///
/// Each input stream must yield `(entry, layer_idx)` pairs in byte order of
/// directory prefixes or leaf index keys through the version. Directories and
/// leaves are merged together, with one head per layer. First entries from
/// all layers are requested concurrently.
fn kway_merge<'a, T: MergeEntry + 'a>(
    streams: Vec<Pin<Box<dyn Stream<Item = Result<(T, usize), LiminalDsError>> + Send + 'a>>>,
) -> Pin<Box<dyn Stream<Item = Result<(T, usize), LiminalDsError>> + Send + 'a>> {
    Box::pin(try_stream! {
        let mut streams = streams;
        let mut heap = BinaryHeap::new();

        // Seed concurrently, retaining at most one head per layer.
        let mut heads = streams.iter_mut().enumerate().map(|(stream_idx, s)| async move {
            Ok::<_, LiminalDsError>((stream_idx, s.next().await.transpose()?))
        }).collect::<stream::FuturesUnordered<_>>();
        while let Some(result) = heads.next().await {
            let (stream_idx, head) = result?;
            if let Some((entry, layer_idx)) = head {
                heap.push(HeapItem { entry, layer_idx, stream_idx });
            }
        }
        drop(heads);

        while let Some(HeapItem { entry, layer_idx, stream_idx }) = heap.pop() {
            // Pull the next item from the same stream to maintain the heap invariant.
            if let Some(result) = streams[stream_idx].next().await {
                let (next_entry, next_layer_idx) = result?;
                heap.push(HeapItem { entry: next_entry, layer_idx: next_layer_idx, stream_idx });
            }
            yield (entry, layer_idx);
        }
    })
}

/// Adjacency-based dedup over a globally sorted stream of leaves and optional
/// directories. Equal directory prefixes are deduplicated as adjacent groups.
///
/// This deduplicates cross-layer duplicates of the same `(name, version)` pair
/// — it does **not** collapse multiple versions of the same item down to the
/// latest.  Both `list` and `get_history` yield every `(name, version)` pair;
/// this function only resolves which *layer's copy* of a given pair wins.
///
/// Since the input is in index-key order through the version, entries sharing
/// the same `(name, version)` are adjacent. For each group:
/// - Highest `layer_idx` wins across layers.
/// - Deletion markers win within the same layer.
/// - If the winner is a deletion and `include_deleted` is false, it is skipped.
fn adjacency_dedup<'a, T: MergeEntry + 'a>(
    stream: Pin<Box<dyn Stream<Item = Result<(T, usize), LiminalDsError>> + Send + 'a>>,
    include_deleted: bool,
) -> Pin<Box<dyn Stream<Item = Result<(T, usize), LiminalDsError>> + Send + 'a>> {
    Box::pin(try_stream! {
        let mut stream = stream;
        let mut current: Option<(T, usize)> = None;

        while let Some(result) = stream.next().await {
            let (entry, layer_idx) = result?;

            if let Some((ref cur_entry, cur_layer)) = current {
                if cur_entry.leaf().is_none() && entry.leaf().is_none()
                    && cur_entry.key_prefix() == entry.key_prefix()
                {
                    continue;
                }
                if let (Some(cur_entry), Some(leaf)) = (cur_entry.leaf(), entry.leaf()) {
                    if cur_entry.name == leaf.name && cur_entry.version == leaf.version {
                        // Same (name, version) — apply LWW.
                        let replace = if layer_idx != cur_layer {
                            layer_idx > cur_layer
                        } else if leaf.is_deleted != cur_entry.is_deleted {
                            // Same layer: deletion marker wins over live.
                            leaf.is_deleted
                        } else {
                            false
                        };
                        if replace {
                            current = Some((entry, layer_idx));
                        }
                        continue;
                    }
                }
                // Different key — emit the previous winner.
                let (winner, winner_layer) = current.take().unwrap();
                if include_deleted || !winner.leaf().is_some_and(|leaf| leaf.is_deleted) {
                    yield (winner, winner_layer);
                }
            }
            current = Some((entry, layer_idx));
        }

        // Emit the final buffered entry.
        if let Some((winner, winner_layer)) = current {
            if include_deleted || !winner.leaf().is_some_and(|leaf| leaf.is_deleted) {
                yield (winner, winner_layer);
            }
        }
    })
}

/// Validate that `user_metadata["parents"]`, if present, is an array of
/// versioned URIs, relative within the same store or absolute across stores.
fn validate_parent_uris(user_metadata: &serde_json::Value) -> Result<(), LiminalDsError> {
    let parents = match user_metadata.get("parents") {
        None => return Ok(()),
        Some(serde_json::Value::Null) => return Ok(()),
        Some(serde_json::Value::Array(arr)) => arr,
        Some(other) => {
            return Err(LiminalDsError::InvalidParentUri {
                uri: format!("{other}"),
                reason: "\"parents\" must be an array".to_string(),
            });
        }
    };

    for elem in parents {
        let uri_str = match elem.as_str() {
            Some(s) => s,
            None => {
                return Err(LiminalDsError::InvalidParentUri {
                    uri: format!("{elem}"),
                    reason: "each parent must be a string".to_string(),
                });
            }
        };

        let parsed = reject_non_lds_scheme(uri_str)
            .and_then(|()| LdsUri::parse(uri_str))
            .map_err(|e| LiminalDsError::InvalidParentUri {
                uri: uri_str.to_string(),
                reason: e.to_string(),
            })?;

        if !parsed.is_absolute() {
            validate_item_name(&parsed.name).map_err(|e| LiminalDsError::InvalidParentUri {
                uri: uri_str.to_string(),
                reason: e.to_string(),
            })?;
        }

        if !parsed.is_versioned() {
            return Err(LiminalDsError::InvalidParentUri {
                uri: uri_str.to_string(),
                reason: "parent URI must be versioned (?version=...)".to_string(),
            });
        }
    }

    Ok(())
}

/// Resolve a URI against multiple stores via [`LdsUri::resolve_best`],
/// returning the best match (longest prefix).
///
/// Returns `(store_idx, name, version)` on success, or `Err` if the URI
/// cannot be parsed, is not absolute, or no store matches.
fn resolve_uri_multi_store(
    uri: &str,
    stores: &[&LiminalDS],
) -> Result<(usize, String, Option<LdsVersion>), LiminalDsError> {
    let parsed = LdsUri::parse(uri)?;
    if !parsed.is_absolute() {
        return Err(LiminalDsError::ReadLayerMismatch {
            uri: uri.to_string(),
        });
    }

    let mut best: Option<(usize, usize, String, Option<LdsVersion>)> = None; // (prefix_len, store_idx, name, version)

    for (store_idx, store) in stores.iter().enumerate() {
        let resolved = parsed.clone().resolve_best(&store.layers);
        if let Some((prefix_len, name)) = resolved {
            if best.as_ref().map_or(true, |(best_len, ..)| prefix_len > *best_len) {
                best = Some((prefix_len, store_idx, name, parsed.version));
            }
        }
    }

    best.map(|(_, store_idx, name, version)| (store_idx, name, version))
        .ok_or_else(|| LiminalDsError::ReadLayerMismatch {
            uri: uri.to_string(),
        })
}

/// Extract parent URIs from metadata's `user_metadata["parents"]` field.
fn extract_parents(meta: &SystemMetadata) -> Vec<String> {
    meta.user_metadata
        .get("parents")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// Result of resolving the seed input for `get_lineage`.
struct ResolvedSeed {
    store_idx: usize,
    name: String,
    version: Option<LdsVersion>,
    /// Pre-fetched metadata when the seed was a bare name (avoids a second
    /// `get_metadata` call). `None` for absolute URIs.
    prefetched: Option<(SystemMetadata, usize)>,
}

/// Resolve the seed input for `get_lineage`.
///
/// If `input` is an absolute `lds://` URI, delegates to `resolve_uri_multi_store`.
/// If it is a bare item name, tries `get_metadata(name, version)` on each store
/// in order and returns the first hit (including the fetched metadata so the
/// caller can skip the redundant lookup).
async fn resolve_seed(
    input: &str,
    version: Option<&LdsVersion>,
    stores: &[&LiminalDS],
) -> Result<ResolvedSeed, LiminalDsError> {
    reject_non_lds_scheme(input)?;
    let parsed = LdsUri::parse(input)?;

    if parsed.is_absolute() {
        // Absolute URI path — use existing longest-prefix resolution.
        let (store_idx, name, uri_version) = resolve_uri_multi_store(input, stores)?;
        // Check for conflicting versions.
        if uri_version.is_some() && version.is_some() {
            return Err(LiminalDsError::ConflictingVersion {
                uri: input.to_string(),
            });
        }
        let effective_version = uri_version.or_else(|| version.copied());
        Ok(ResolvedSeed {
            store_idx,
            name,
            version: effective_version,
            prefetched: None,
        })
    } else {
        // Bare name — try each store in order, return first match.
        let name = parsed.name;
        // Check for conflicting versions (bare name with ?version= and explicit version param).
        if parsed.version.is_some() && version.is_some() {
            return Err(LiminalDsError::ConflictingVersion {
                uri: input.to_string(),
            });
        }
        let effective_version = parsed.version.or_else(|| version.copied());
        let v_ref = effective_version.as_ref();

        for (store_idx, store) in stores.iter().enumerate() {
            match store.get_metadata(&name, v_ref).await {
                Ok(result) => {
                    return Ok(ResolvedSeed {
                        store_idx,
                        name,
                        version: effective_version,
                        prefetched: Some(result),
                    });
                }
                Err(LiminalDsError::ItemNotFound { .. }) => continue,
                Err(e) => return Err(e),
            }
        }

        Err(LiminalDsError::ItemNotFound {
            name: name.to_string(),
        })
    }
}

/// Walk the parent chain from `name` and return a lineage graph.
///
/// Performs a BFS traversal starting from `name`, fetching only metadata
/// (not data blobs) at each level. All S3 operations within a level run
/// concurrently via [`LiminalDS::batch_get_metadata`], and different
/// stores are fetched in parallel.
///
/// # Parameters
///
/// - `stores` — stores to resolve URIs against (matched by longest prefix).
/// - `name` — item name or absolute `lds://` URI to start from. Bare names
///   (e.g. `"features/extraction"`) are resolved by trying each store in
///   order and using the first match. Absolute URIs are resolved via
///   longest-prefix matching. Relative parents resolve within the child's store;
///   absolute parents resolve across all supplied stores.
/// - `version` — optional version to pin the seed lookup. If `name` is a
///   versioned URI and `version` is also provided, returns
///   `ConflictingVersion`.
/// - `depth` — max hops to follow. `None` = full ancestry. `Some(0)` = seed only.
/// - `check_fresh` — when `true`, calls `get_history` per unique item to
///   populate `latest_version`. **Warning:** this incurs one extra S3
///   `get_history` call per unique item in the graph.
/// - `concurrency` — cap on in-flight item reads per store. Each read may issue
///   several storage requests. Defaults to 64.
///   Must be >= 1.
///
/// # Errors
///
/// Returns an error if any URI (seed or parent) is invalid or doesn't match
/// any of the provided stores. An unversioned seed resolves to the latest
/// version. All stores referenced by the lineage graph must be included in
/// `stores`.
#[instrument(level = "debug", skip(stores), fields(name, depth, check_fresh, store_count = stores.len()))]
pub async fn get_lineage(
    stores: &[&LiminalDS],
    name: &str,
    version: Option<&LdsVersion>,
    depth: Option<usize>,
    check_fresh: bool,
    concurrency: Option<usize>,
) -> Result<HashMap<String, LineageNode>, LiminalDsError> {
    let t = Instant::now();
    if let Some(c) = concurrency {
        if c == 0 {
            return Err(LiminalDsError::InvalidParameter {
                name: "concurrency".to_string(),
                reason: "must be >= 1, got 0".to_string(),
            });
        }
    }

    // 1. Resolve seed: absolute URI or bare name.
    let resolved = resolve_seed(name, version, stores).await?;
    let store_idx = resolved.store_idx;

    // 2. Fetch seed metadata (reuse prefetched result for bare names).
    let (seed_meta, seed_layer_idx) = match resolved.prefetched {
        Some(result) => result,
        None => {
            let v = resolved.version.as_ref();
            stores[store_idx]
                .get_metadata(&resolved.name, v)
                .await?
        }
    };

    // 3. Construct canonical URI for seed.
    let seed_layer = stores[store_idx]
        .layer(seed_layer_idx)
        .expect("layer_idx from get_metadata must be valid");
    let seed_canonical =
        LdsUri::absolute(seed_layer, &seed_meta.name, &seed_meta.version).to_string();

    let parents = extract_parents(&seed_meta);
    let mut graph: HashMap<String, LineageNode> = HashMap::new();
    graph.insert(
        seed_canonical.clone(),
        LineageNode {
            metadata: seed_meta,
            layer_idx: seed_layer_idx,
            store_idx,
            parents: parents.clone(),
            children: Vec::new(),
            latest_version: None,
        },
    );

    // 4. BFS level loop.
    // Cycle safety: `graph.contains_key()` checks prevent re-visiting nodes,
    // so cycles in metadata (A→B→A) terminate without infinite loops.
    //
    // Absolute URIs have the same meaning across stores; relative URIs
    // identify parents only within the referring store.
    type AliasKey = (Option<usize>, String);
    let alias_key = |origin: usize, text: &str, parsed: &LdsUri| -> AliasKey {
        ((!parsed.is_absolute()).then_some(origin), text.to_owned())
    };
    let mut aliases: HashMap<AliasKey, String> = HashMap::new();
    let mut frontier: Vec<(usize, String)> = parents.into_iter()
        .map(|uri| (store_idx, uri)).collect();
    let mut current_depth: usize = 0;

    while !frontier.is_empty() {
        if let Some(max_depth) = depth {
            if current_depth >= max_depth {
                break;
            }
        }

        // Resolve all unvisited parent URIs, grouped by store.
        let mut name_by_store: HashMap<usize, Vec<(AliasKey, String, Option<LdsVersion>)>> =
            HashMap::new();

        for (origin, parent_uri) in &frontier {
            if graph.contains_key(parent_uri) {
                continue;
            }
            let parsed = LdsUri::parse(parent_uri)?;
            let key = alias_key(*origin, parent_uri, &parsed);
            if aliases.contains_key(&key) {
                continue;
            }
            let (si, name, version) = if parsed.is_absolute() {
                resolve_uri_multi_store(parent_uri, stores)?
            } else {
                let (name, version) = resolve_read_target(parent_uri, None, &stores[*origin].layers)?;
                (*origin, name, version)
            };
            name_by_store
                .entry(si)
                .or_default()
                .push((key, name, version));
        }

        // Build futures per store and run them all concurrently.
        // Each result retains the alias scope and written URI alongside the resolved store.
        type FetchResult = Vec<(AliasKey, usize, Result<(SystemMetadata, usize), LiminalDsError>)>;
        let mut fetch_futures: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = FetchResult> + Send + '_>>> =
            Vec::new();

        for (&si, items) in &name_by_store {
            let batch_items_owned: Vec<(String, Option<LdsVersion>)> = items
                .iter()
                .map(|(_, name, version)| (name.clone(), *version))
                .collect();
            let alias_keys: Vec<AliasKey> = items.iter().map(|(key, _, _)| key.clone()).collect();
            let store = stores[si];
            fetch_futures.push(Box::pin(async move {
                let refs: Vec<(&str, Option<LdsVersion>)> = batch_items_owned
                    .iter()
                    .map(|(n, v)| (n.as_str(), *v))
                    .collect();
                let results = store.batch_get_metadata(&refs, concurrency).await;
                alias_keys
                    .into_iter()
                    .zip(results)
                    .map(|(key, r)| (key, si, r))
                    .collect()
            }));
        }

        let all_results = futures_util::future::join_all(fetch_futures).await;

        // Process results and build next frontier.
        let mut next_frontier: Vec<(usize, String)> = Vec::new();

        for batch in all_results {
            for (key, si, result) in batch {
                if graph.contains_key(&key.1) || aliases.contains_key(&key) {
                    continue;
                }

                let (meta, layer_idx) = result.map_err(|e| {
                    LiminalDsError::Storage(format!(
                        "failed to fetch metadata for parent '{}': {}",
                        &key.1, e
                    ))
                })?;

                let layer = stores[si]
                    .layer(layer_idx)
                    .expect("layer_idx from batch_get_metadata must be valid");
                let canonical_uri =
                    LdsUri::absolute(layer, &meta.name, &meta.version).to_string();

                aliases.insert(key, canonical_uri.clone());
                if graph.contains_key(&canonical_uri) {
                    continue;
                }

                let parents = extract_parents(&meta);
                next_frontier.extend(parents.iter().cloned().map(|p| (si, p)));

                graph.insert(
                    canonical_uri,
                    LineageNode {
                        metadata: meta,
                        layer_idx,
                        store_idx: si,
                        parents,
                        children: Vec::new(),
                        latest_version: None,
                    },
                );
            }
        }

        debug!(depth = current_depth, frontier_size = next_frontier.len(), "BFS level completed");
        frontier = next_frontier;
        current_depth += 1;
    }

    // 7. Post-process: resolve any remaining non-canonical parent URIs.
    // At a depth cutoff, a relative parent may already be fetched under another
    // spelling. Index only existing nodes, including the seed, within their store.
    {
        let mut fetched = HashMap::new();
        if !frontier.is_empty() {
            for (uri, node) in &graph {
                fetched.insert(
                    (node.store_idx, node.metadata.name.clone(), node.metadata.version),
                    uri.clone(),
                );
            }
        }
        // Keep unfetched parents as written. Absolute aliases are shared;
        // relative aliases and fetched-name lookups stay within their store.
        if !aliases.is_empty() || !fetched.is_empty() {
            for node in graph.values_mut() {
                for parent in &mut node.parents {
                    let Ok(parsed) = LdsUri::parse(parent) else { continue };
                    let canonical = aliases.get(&alias_key(node.store_idx, parent, &parsed)).or_else(|| {
                        if fetched.is_empty() || parsed.is_absolute() {
                            return None;
                        }
                        fetched.get(&(node.store_idx, parsed.name, parsed.version?))
                    });
                    if let Some(canonical) = canonical {
                        *parent = canonical.clone();
                    }
                }
            }
        }
    }

    // 8. Back-fill children.
    // Parents are now canonical, so we can look up graph nodes directly.
    let uris: Vec<String> = graph.keys().cloned().collect();
    for uri in &uris {
        let parents = graph[uri].parents.clone();
        for parent_uri in &parents {
            if let Some(parent_node) = graph.get_mut(parent_uri) {
                parent_node.children.push(uri.clone());
            }
        }
    }

    // 9. Freshness check.
    if check_fresh {
        // Collect unique (store_idx, item_name) → [node_uris].
        let mut unique_items: HashMap<(usize, String), Vec<String>> = HashMap::new();
        for (uri, node) in &graph {
            unique_items
                .entry((node.store_idx, node.metadata.name.clone()))
                .or_default()
                .push(uri.clone());
        }

        // Flatten into a stream of futures, bounded by buffer_unordered.
        // This avoids tokio::spawn and the Semaphore that the old approach used.
        // Each future owns a clone of its store (LiminalDS::clone is cheap —
        // storage backends are Arc-backed).
        let concurrency_limit = concurrency.unwrap_or(64);

        let version_tasks: Vec<_> = unique_items
            .into_iter()
            .map(|((si, name), node_uris)| {
                let store = stores[si].clone();
                async move {
                    let latest: Result<_, LiminalDsError> = async {
                        let mut history = store.get_history(&name, true)?;
                        let mut latest = None;
                        while let Some((entry, _)) = history.try_next().await? {
                            if !entry.is_deleted {
                                latest = Some(entry.version);
                            }
                        }
                        Ok(latest)
                    }.await;
                    (node_uris, latest)
                }
            })
            .collect();

        let results: Vec<_> = stream::iter(version_tasks)
            .buffer_unordered(concurrency_limit)
            .collect()
            .await;

        for (node_uris, latest_result) in results {
            if let Ok(latest) = latest_result {
                for node_uri in &node_uris {
                    if let Some(node) = graph.get_mut(node_uri) {
                        node.latest_version = latest;
                    }
                }
            }
        }
    }

    info!(%name, node_count = graph.len(), total_ms = t.elapsed().as_millis() as u64, "get_lineage succeeded");
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures_util::{future::BoxFuture, stream::BoxStream};

    #[tokio::test]
    async fn get_overlaps_layer_io_and_preserves_resolution() {
        use liminal_ds_storage::{ServiceTime, StorageObject};
        use std::time::Duration;
        use tokio::sync::Barrier;

        #[derive(Clone, Copy, Debug)]
        enum Case {
            KnownLowerVersion,
            UpperDeletion,
            Latest,
        }

        struct Gates {
            case: Case,
            requests: Barrier,
            listings_done: AtomicUsize,
            gets: AtomicUsize,
            payloads: Barrier,
        }

        struct GatedStorage {
            inner: Arc<dyn Storage>,
            gates: Arc<Gates>,
        }

        impl Storage for GatedStorage {
            fn service_time(&self) -> BoxFuture<'_, Result<Option<ServiceTime>, StorageError>> {
                self.inner.service_time()
            }

            fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
                self.inner.put(key, data)
            }

            fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
                Box::pin(async move {
                    self.gates.gets.fetch_add(1, Ordering::SeqCst);
                    match self.gates.case {
                        Case::KnownLowerVersion => {
                            // Two listings plus metadata and payload in both layers
                            // must all be polled before any request can finish.
                            self.gates.requests.wait().await;
                        }
                        Case::UpperDeletion => {
                            // A tombstone must resolve without waiting for any GET.
                            return std::future::pending().await;
                        }
                        Case::Latest => {
                            assert_eq!(self.gates.listings_done.load(Ordering::SeqCst), 2,
                                "GET started before both listings finished");
                            self.gates.payloads.wait().await;
                        }
                    }
                    self.inner.get(key).await
                })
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
                self.inner.tag_disposable(key)
            }

            fn list<'a>(
                &'a self,
                prefix: &'a str,
                start_after: Option<&'a str>,
            ) -> BoxStream<'a, Result<StorageObject, StorageError>> {
                Box::pin(try_stream! {
                    self.gates.requests.wait().await;
                    let mut listing = self.inner.list(prefix, start_after);
                    while let Some(object) = listing.next().await {
                        yield object?;
                    }
                    if matches!(self.gates.case, Case::Latest) {
                        self.gates.listings_done.fetch_add(1, Ordering::SeqCst);
                    }
                })
            }

            fn list_delimited<'a>(
                &'a self,
                prefix: &'a str,
            ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
                self.inner.list_delimited(prefix)
            }
        }

        for case in [Case::KnownLowerVersion, Case::UpperDeletion, Case::Latest] {
            let directory = tempfile::tempdir().unwrap();
            let mut layers = Vec::new();
            let mut locals = Vec::new();
            let name = "gated/item";
            let version = make_entry(name, 20, false).version;
            let older = make_entry(name, 10, false).version;
            let expected_data = Bytes::from_static(b"lower payload");
            let expected_metadata = SystemMetadata::new(
                name.to_owned(), version, expected_data.len() as u64,
                ContentType::Binary { mime_type: "application/octet-stream".into() },
                serde_json::json!({"layer": "lower"}),
            );

            for layer_idx in 0..2 {
                let path = directory.path().join(format!("layer-{layer_idx}"));
                let local = Arc::new(LocalStorage::new(path.to_str().unwrap()));
                layers.push(Layer::parse(&format!("file://{}", path.display())).unwrap());
                if layer_idx == 0 {
                    local.put(&data_key(&version), expected_data.clone()).await.unwrap();
                    publish_version(local.as_ref(), &expected_metadata,
                        Bytes::from(serde_json::to_vec(&expected_metadata).unwrap()))
                        .await.unwrap();
                } else if matches!(case, Case::UpperDeletion) {
                    local.put(&deletion_key(name, &version), Bytes::new()).await.unwrap();
                } else {
                    // The upper layer is populated, but cannot win this read.
                    let metadata = SystemMetadata::new(
                        name.to_owned(), older, 5,
                        ContentType::Binary { mime_type: "application/octet-stream".into() },
                        serde_json::json!({"layer": "upper"}),
                    );
                    local.put(&data_key(&older), Bytes::from_static(b"older")).await.unwrap();
                    publish_version(local.as_ref(), &metadata,
                        Bytes::from(serde_json::to_vec(&metadata).unwrap()))
                        .await.unwrap();
                }
                locals.push(local);
            }

            let gates = Arc::new(Gates {
                case,
                requests: Barrier::new(if matches!(case, Case::KnownLowerVersion) { 6 } else { 2 }),
                listings_done: AtomicUsize::new(0),
                gets: AtomicUsize::new(0),
                payloads: Barrier::new(2),
            });
            let storages = locals.into_iter().map(|local| {
                Arc::new(GatedStorage { inner: local, gates: gates.clone() }) as Arc<dyn Storage>
            }).collect();
            let store = LiminalDS::from_storages(layers, storages);
            let requested_version = if matches!(case, Case::Latest) { None } else { Some(&version) };
            let result = tokio::time::timeout(
                Duration::from_secs(5), store.get(name, requested_version),
            ).await.unwrap_or_else(|_| panic!("{case:?}: read did not complete through I/O gates"));

            if matches!(case, Case::UpperDeletion) {
                assert!(matches!(result, Err(LiminalDsError::ItemNotFound { name: missing }) if missing == name),
                    "{case:?}: expected tombstone to win");
                assert_eq!(gates.gets.load(Ordering::SeqCst), 4,
                    "all GETs started and remained unanswered");
            } else {
                let (data, metadata, layer_idx) = result.unwrap();
                assert_eq!(data, expected_data, "{case:?}");
                assert_eq!(serde_json::to_value(metadata).unwrap(),
                    serde_json::to_value(&expected_metadata).unwrap(), "{case:?}");
                assert_eq!(layer_idx, 0, "{case:?}");
                assert_eq!(gates.gets.load(Ordering::SeqCst),
                    if matches!(case, Case::Latest) { 2 } else { 4 }, "{case:?}");
            }
        }
    }

    struct StubStorage;

    impl Storage for StubStorage {
        fn service_time(&self) -> BoxFuture<'_, Result<Option<liminal_ds_storage::ServiceTime>, StorageError>> {
            Box::pin(async { Ok(None) })
        }

        fn put<'a>(&'a self, _key: &'a str, _data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn get<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn get_range<'a>(
            &'a self,
            _key: &'a str,
            _range: std::ops::Range<u64>,
        ) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn compose<'a>(
            &'a self,
            _dest: &'a str,
            _sources: BoxStream<'a, Result<liminal_ds_storage::StorageObject, StorageError>>,
        ) -> BoxFuture<'a, Result<(), StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn tag_disposable<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<(), StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn list<'a>(
            &'a self,
            _prefix: &'a str,
            _start_after: Option<&'a str>,
        ) -> BoxStream<'a, Result<liminal_ds_storage::StorageObject, StorageError>> {
            panic!("unexpected storage I/O");
        }

        fn list_delimited<'a>(
            &'a self,
            _prefix: &'a str,
        ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
            panic!("unexpected storage I/O");
        }
    }

    /// Build a store for unit tests that don't perform storage I/O.
    fn store(roots: Vec<String>) -> LiminalDS {
        let layers: Vec<_> = roots.into_iter().map(|root| Layer::parse(&root).unwrap()).collect();
        let storages = layers.iter()
            .map(|_| Arc::new(StubStorage) as Arc<dyn Storage>)
            .collect();
        LiminalDS::from_storages(layers, storages)
    }

    #[test]
    fn write_layer_returns_last() {
        let store = store(vec!["s3://a/x".into(), "s3://b/y".into()]);
        let wl = store.write_layer().unwrap();
        assert_eq!(wl.root(), "s3://b/y");
    }

    #[test]
    fn write_layer_single_layer() {
        let store = store(vec!["s3://bucket/prefix".into()]);
        let wl = store.write_layer().unwrap();
        assert_eq!(wl.root(), "s3://bucket/prefix");
    }

    #[test]
    fn write_layer_empty_returns_none() {
        let store = store(vec![]);
        assert!(store.write_layer().is_none());
    }

    #[test]
    fn layer_by_index() {
        let store = store(vec!["s3://a/x".into(), "s3://b/y".into(), "s3://c/z".into()]);
        assert_eq!(store.layer(0).unwrap().root(), "s3://a/x");
        assert_eq!(store.layer(1).unwrap().root(), "s3://b/y");
        assert_eq!(store.layer(2).unwrap().root(), "s3://c/z");
        assert!(store.layer(3).is_none());
    }

    #[test]
    fn layer_by_index_empty_returns_none() {
        let store = store(vec![]);
        assert!(store.layer(0).is_none());
    }

    #[test]
    fn layer_roots_returns_all_roots() {
        let store = store(vec!["s3://a/x".into(), "s3://b/y".into(), "s3://c/z".into()]);
        assert_eq!(store.layer_roots(), vec!["s3://a/x", "s3://b/y", "s3://c/z"]);
    }

    #[test]
    fn layer_roots_empty() {
        let store = store(vec![]);
        assert!(store.layer_roots().is_empty());
    }

    /// Verify the S3 prefix construction used by `list()` and
    /// `list_with_metadata()`.  The prefix should NOT include a trailing
    /// slash so that `prefix="sensor"` matches both `sensors` and
    /// `sensors/temp`.
    ///
    /// NOTE: This test mirrors the `match` expression from the production
    /// `list()` / `list_with_metadata()` methods rather than calling them
    /// directly (those require an S3 backend).  If the prefix construction
    /// logic in those methods changes, this test must be updated to match.
    #[test]
    fn list_prefix_no_trailing_slash() {
        // With a non-empty prefix, the S3 prefix should be "objects/{p}"
        // (no trailing slash).
        let prefix = Some("sensor");
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };
        assert_eq!(s3_prefix, "objects/sensor");

        // With a prefix that looks like a directory, no extra slash is added.
        let prefix_dir = Some("sensors/");
        let s3_prefix_dir = match prefix_dir {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };
        assert_eq!(s3_prefix_dir, "objects/sensors/");

        // Empty or None prefix falls back to "objects/".
        let empty = Some("");
        let s3_prefix_empty = match empty {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };
        assert_eq!(s3_prefix_empty, "objects/");

        let none: Option<&str> = None;
        let s3_prefix_none = match none {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };
        assert_eq!(s3_prefix_none, "objects/");
    }

    // --- kway_merge / adjacency_dedup unit tests ---

    fn make_entry(name: &str, version_secs: i64, is_deleted: bool) -> ListEntry {
        use chrono::TimeZone;
        let dt = chrono::Utc.timestamp_opt(version_secs, 0).unwrap();
        ListEntry {
            name: name.to_string(),
            version: format!("{}.00000000000000000000000000000001", crate::LdsTimestamp::from_datetime(dt)).parse().unwrap(),
            is_deleted,
        }
    }

    fn entry_stream(
        items: Vec<(ListEntry, usize)>,
    ) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>> {
        Box::pin(futures_util::stream::iter(
            items.into_iter().map(Ok).collect::<Vec<_>>(),
        ))
    }

    #[tokio::test]
    async fn kway_merge_single_stream() {
        let a = make_entry("a", 1, false);
        let b = make_entry("b", 2, false);
        let stream = entry_stream(vec![(a.clone(), 0), (b.clone(), 0)]);

        let merged: Vec<_> = kway_merge(vec![stream]).try_collect().await.unwrap();
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].0.name, "a");
        assert_eq!(merged[1].0.name, "b");
    }

    #[tokio::test]
    async fn kway_merge_interleaves_sorted() {
        let a1 = make_entry("a", 1, false);
        let c1 = make_entry("c", 3, false);
        let b1 = make_entry("b", 2, false);
        let d1 = make_entry("d", 4, false);

        let s0 = entry_stream(vec![(a1.clone(), 0), (c1.clone(), 0)]);
        let s1 = entry_stream(vec![(b1.clone(), 1), (d1.clone(), 1)]);

        let merged: Vec<_> = kway_merge(vec![s0, s1]).try_collect().await.unwrap();
        let names: Vec<&str> = merged.iter().map(|(e, _)| e.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b", "c", "d"]);
    }

    #[tokio::test]
    async fn kway_merge_empty_streams() {
        let s0: Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>> =
            Box::pin(futures_util::stream::empty());
        let s1 = entry_stream(vec![(make_entry("a", 1, false), 0)]);

        let merged: Vec<_> = kway_merge(vec![s0, s1]).try_collect().await.unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].0.name, "a");
    }

    #[tokio::test]
    async fn adjacency_dedup_cross_layer_lww() {
        // Same (name, version) in two layers — higher layer_idx wins.
        let e0 = make_entry("x", 10, false);
        let e1 = e0.clone();

        let stream = entry_stream(vec![(e0.clone(), 0), (e1.clone(), 1)]);
        let result: Vec<_> = adjacency_dedup(stream, true).try_collect().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1, 1); // layer 1 wins
    }

    #[tokio::test]
    async fn adjacency_dedup_same_layer_deletion_wins() {
        // Same (name, version, layer) — deletion marker wins over live.
        let live = make_entry("x", 10, false);
        let mut deleted = live.clone();
        deleted.is_deleted = true;

        let stream = entry_stream(vec![(live.clone(), 0), (deleted.clone(), 0)]);
        let result: Vec<_> = adjacency_dedup(stream, true).try_collect().await.unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].0.is_deleted);
    }

    #[tokio::test]
    async fn adjacency_dedup_filters_deleted_when_not_included() {
        let live = make_entry("a", 1, false);
        let deleted = make_entry("b", 2, true);

        let stream = entry_stream(vec![(live.clone(), 0), (deleted.clone(), 0)]);
        let result: Vec<_> = adjacency_dedup(stream, false).try_collect().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0.name, "a");
    }

    #[tokio::test]
    async fn adjacency_dedup_includes_deleted_when_requested() {
        let live = make_entry("a", 1, false);
        let deleted = make_entry("b", 2, true);

        let stream = entry_stream(vec![(live.clone(), 0), (deleted.clone(), 0)]);
        let result: Vec<_> = adjacency_dedup(stream, true).try_collect().await.unwrap();
        assert_eq!(result.len(), 2);
    }

    #[tokio::test]
    async fn kway_merge_then_dedup_integration() {
        // Two layers with overlapping entries: layer 1 deletes "a".
        let a_live = make_entry("a", 1, false);
        let b_live = make_entry("b", 2, false);
        let mut a_del = a_live.clone();
        a_del.is_deleted = true;

        let s0 = entry_stream(vec![(a_live.clone(), 0), (b_live.clone(), 0)]);
        let s1 = entry_stream(vec![(a_del.clone(), 1)]);

        let merged = kway_merge(vec![s0, s1]);
        let result: Vec<_> = adjacency_dedup(merged, false).try_collect().await.unwrap();
        // "a" is deleted in layer 1 (wins), filtered out; only "b" remains.
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0.name, "b");
    }

    #[tokio::test]
    async fn get_lineage_rejects_zero_concurrency() {
        let store = store(vec!["s3://a/x".into()]);
        let err = get_lineage(&[&store], "any/item", None, None, false, Some(0))
            .await
            .unwrap_err();
        match err {
            LiminalDsError::InvalidParameter { ref name, .. } => {
                assert_eq!(name, "concurrency");
            }
            other => panic!("expected InvalidParameter, got: {other}"),
        }
        assert!(
            err.to_string().contains("must be >= 1"),
            "error message should mention the constraint: {}",
            err
        );
    }
}
