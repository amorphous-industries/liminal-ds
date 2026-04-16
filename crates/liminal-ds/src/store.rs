use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use arrow::array::RecordBatch;
use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use chrono::Utc;
use async_stream::{stream, try_stream};
use futures_util::{Stream, TryStreamExt, stream::{self, StreamExt}};
use std::collections::BinaryHeap;
use std::pin::Pin;
use tracing::{debug, info, instrument, warn, Span};
use uuid::Uuid;

/// Wraps a [`tokio::task::JoinHandle`] and aborts the task when dropped,
/// preventing detached S3 requests from completing uselessly when a
/// listing stream is dropped early (e.g. `--limit`).
struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn await_result(mut self) -> Result<T, tokio::task::JoinError> {
        // Take the handle out so Drop doesn't abort it after we've awaited.
        self.0.take().expect("handle already consumed").await
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

use crate::feather as feather_codec;
use crate::error::LiminalDsError;
use crate::json_codec;
use crate::layer::Layer;
use crate::metadata::{ContentType, FeatherCompression, JsonCompression, SystemMetadata};
use crate::object_key::{
    data_key, deletion_key, metadata_key, object_key, objects_prefix, ListEntry, ParsedObjectKey,
    PrefixEntry,
};
use crate::timestamp::LdsTimestamp;
use crate::uri::{reject_non_lds_scheme, resolve_delete_target, resolve_read_target, validate_write_target, LdsUri};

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
    pub latest_version: Option<LdsTimestamp>,
}

/// Declarative specification for a [`LiminalDS::batch_delete`] operation.
///
/// Each field targets items in a different way; all fields are additive.
/// An empty spec is a no-op.
#[derive(Debug, Default)]
pub struct BatchDeleteSpec<'a> {
    /// Bare item names — the latest version of each is resolved and deleted.
    pub names: Vec<&'a str>,
    /// Explicit `(name, version, id)` tuples — each version is targeted
    /// directly, with no latest-version scan. Multiple versions of the same
    /// item are supported. When the `id` is provided, the deletion marker is
    /// written immediately (no S3 LIST call); when `None`, the id is resolved
    /// via a LIST on the `objects/` prefix for that version.
    pub versions: Vec<(&'a str, &'a LdsTimestamp, Option<Uuid>)>,
    /// Item names for which *every* live (non-deleted) version is deleted.
    /// Internally enumerates versions via [`LiminalDS::get_history`].
    pub all_versions: Vec<&'a str>,
    /// Prefix strings — live items matching each prefix are discovered via
    /// [`LiminalDS::list`] and then deleted.
    pub prefixes: Vec<&'a str>,
    /// Maximum number of in-flight S3 PutObject calls.
    /// Defaults to 16 — a conservative limit for write operations.
    pub concurrency: Option<usize>,
}

/// Result of a [`LiminalDS::batch_delete`] operation.
#[derive(Debug)]
pub struct BatchDeleteResult {
    /// Names for which deletion markers were successfully written.
    pub deleted: Vec<String>,
    /// `(name, error)` pairs for items that failed.
    pub errors: Vec<(String, LiminalDsError)>,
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

/// An S3-backed append-only distributed data store.
///
/// A `LiminalDS` consists of one or more `Layer`s (S3 roots). Writes always go to
/// the last layer. Reads and listings merge all layers, with last-writer-wins
/// semantics based on LDS timestamp.
#[derive(Clone)]
pub struct LiminalDS {
    pub(crate) client: aws_sdk_s3::Client,
    layers: Vec<Layer>,
}

impl LiminalDS {
    /// Creates a new `LiminalDS` by loading AWS config from the environment.
    ///
    /// Each string in `layers` is an S3 root URL, e.g. `s3://mybucket/myprefix`.
    #[instrument(level = "debug", skip_all, fields(layer_count = layers.len()))]
    pub async fn new(layers: Vec<String>) -> Result<Self, LiminalDsError> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
        let client = aws_sdk_s3::Client::new(&config);
        let store = Self::with_client(client, layers);
        info!(layer_count = store.layers.len(), "store created");
        Ok(store)
    }

    /// Creates a `LiminalDS` with a pre-built client (useful for testing).
    pub fn with_client(client: aws_sdk_s3::Client, layers: Vec<String>) -> Self {
        let layers = layers.into_iter().map(Layer::new).collect();
        LiminalDS { client, layers }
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
        let layer = self
            .layers
            .last()
            .ok_or_else(|| LiminalDsError::S3("no layers configured".to_string()))?;

        let name = validate_write_target(name, layer)?;
        validate_parent_uris(&user_metadata)?;
        let id = Uuid::new_v4();

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        // Own the bucket string so borrows on `layer` can be reused below.
        let bucket = bucket.to_string();

        let version = LdsTimestamp::now();
        let metadata = SystemMetadata {
            metadata_version: 1,
            id,
            name: name.clone(),
            version,
            size: data.len() as u64,
            content_type,
            written_at: Utc::now(),
            user_metadata,
        };

        let metadata_bytes = Bytes::from(serde_json::to_vec(&metadata)?);
        let put_start = Instant::now();

        // Step 1: write data blob.
        let t = Instant::now();
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&data_key(&id)))
            .body(ByteStream::from(data))
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "S3 PutObject failed (data blob)");
                LiminalDsError::S3(e.to_string())
            })?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "s3 put data blob");

        // Step 2: write metadata blob.
        let t = Instant::now();
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&metadata_key(&id)))
            .body(ByteStream::from(metadata_bytes))
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "S3 PutObject failed (metadata blob)");
                LiminalDsError::S3(e.to_string())
            })?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "s3 put metadata blob");

        // Step 3: write 0-size object index key (commit point).
        let t = Instant::now();
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&object_key(&name, &version, &id)))
            .body(ByteStream::from(Bytes::new()))
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "S3 PutObject failed (object index)");
                LiminalDsError::S3(e.to_string())
            })?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "s3 put object index");

        info!(%name, %version, %id, total_ms = put_start.elapsed().as_millis() as u64, "put succeeded");
        Ok(metadata)
    }

    /// Fetches an S3 object and returns its body bytes.
    ///
    /// Maps `NoSuchKey` → `LiminalDsError::ItemNotFound`; everything else
    /// maps to `LiminalDsError::S3`.
    #[instrument(level = "debug", skip(self, name), fields(bucket, key))]
    async fn get_object_bytes(
        &self,
        bucket: &str,
        key: &str,
        name: &str,
    ) -> Result<Bytes, LiminalDsError> {
        use aws_sdk_s3::error::SdkError;
        use aws_sdk_s3::operation::get_object::GetObjectError;

        let t_send = Instant::now();
        let resp = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| match &e {
                SdkError::ServiceError(se)
                    if matches!(se.err(), GetObjectError::NoSuchKey(_)) =>
                {
                    LiminalDsError::ItemNotFound {
                        name: name.to_string(),
                    }
                }
                _ => LiminalDsError::S3(e.to_string()),
            })?;
        let send_ms = t_send.elapsed().as_millis() as u64;

        let t_collect = Instant::now();
        let data = resp.body
            .collect()
            .await
            .map(|data| data.into_bytes())
            .map_err(|e| LiminalDsError::S3(e.to_string()))?;
        let collect_ms = t_collect.elapsed().as_millis() as u64;
        debug!(send_ms, collect_ms, "get_object_bytes");
        Ok(data)
    }

    /// Fetch metadata for a single item without downloading the data blob.
    ///
    /// Scans all layers with last-writer-wins semantics (identical to `get()`).
    /// Returns `(SystemMetadata, layer_idx)`. Saves exactly one S3 GET vs
    /// `get()` by skipping the data-blob fetch. When `version` is `None` the
    /// same `ListObjectsV2` calls are still required to find the latest version.
    ///
    /// `get()` delegates to this method and then fetches the data blob.
    #[instrument(level = "debug", skip(self), fields(name, versioned = version.is_some()))]
    pub async fn get_metadata(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(SystemMetadata, usize), LiminalDsError> {
        let (name, effective_version) = resolve_read_target(name, version, &self.layers)?;

        // Build the S3 prefix: narrow to a single version if specified,
        // or all versions for latest-version resolution.
        let s3_prefix = match &effective_version {
            Some(v) => format!("objects/{name}.{v}."),
            None => objects_prefix(&name),
        };

        let t = Instant::now();
        let stream = self.version_entry_stream(&name, &s3_prefix, true);
        futures_util::pin_mut!(stream);

        // For specific version: the stream should yield exactly one entry
        // (or its deletion marker). For latest: consume to the end and
        // take the last entry (highest version wins via sorted merge).
        let winning = if effective_version.is_some() {
            // Specific version: take the first (and only) deduped entry.
            stream.next().await
        } else {
            // Latest version: consume the entire stream, keep the last entry.
            let mut last = None;
            while let Some(result) = stream.next().await {
                last = Some(result);
            }
            last
        };

        let (entry, layer_idx) = match winning {
            Some(result) => result?,
            None => return Err(LiminalDsError::ItemNotFound { name }),
        };

        if entry.is_deleted {
            debug!(name = %name, "version is a deletion marker");
            return Err(LiminalDsError::ItemNotFound { name });
        }

        // Fetch the metadata blob for the winning entry.
        let layer = &self.layers[layer_idx];
        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        let meta_full_key = layer.full_key(&metadata_key(&entry.id));
        let metadata_bytes =
            self.get_object_bytes(bucket, &meta_full_key, &name).await?;
        let metadata: SystemMetadata = serde_json::from_slice(&metadata_bytes)?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "get_metadata resolved");
        Ok((metadata, layer_idx))
    }

    /// Retrieves a specific version of `name`, or the latest version if
    /// `version` is `None`.
    ///
    /// Returns the raw data bytes, the associated `SystemMetadata`, and the
    /// index of the layer the item was found on.
    #[instrument(level = "debug", skip(self), fields(name))]
    pub async fn get(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata, usize), LiminalDsError> {
        let get_start = Instant::now();

        let t = Instant::now();
        let (meta, layer_idx) = self.get_metadata(name, version).await?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, "get_metadata");

        let layer = &self.layers[layer_idx];
        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        let bucket = bucket.to_string();
        let t = Instant::now();
        let data = self
            .get_object_bytes(&bucket, &layer.full_key(&data_key(&meta.id)), name)
            .await?;
        debug!(elapsed_ms = t.elapsed().as_millis() as u64, data_size = data.len(), "s3 get data blob");

        info!(%name, total_ms = get_start.elapsed().as_millis() as u64, data_size = data.len(), "get succeeded");
        Ok((data, meta, layer_idx))
    }

    /// Lists all `ParsedObjectKey`s under a given relative key prefix in a single layer.
    /// Handles S3 pagination internally, yielding each `ParsedObjectKey` individually.
    fn list_objects_prefix(
        &self,
        layer: &Layer,
        prefix: &str,
    ) -> Pin<Box<dyn Stream<Item = Result<ParsedObjectKey, LiminalDsError>> + Send + '_>> {
        let (bucket_ref, key_prefix_ref) = match layer.bucket_and_prefix() {
            Some(bp) => bp,
            None => return Box::pin(stream::empty()),
        };
        let bucket = bucket_ref.to_string();
        let key_prefix = key_prefix_ref.to_string();
        let full_prefix = layer.full_key(prefix);
        let key_prefix_slash = format!("{key_prefix}/");

        Box::pin(stream! {
            let mut total_keys: usize = 0;
            debug!(%bucket, %full_prefix, "list_objects_prefix started");

            // Fetch the first page.
            let first = self
                .client
                .list_objects_v2()
                .bucket(&bucket)
                .prefix(&full_prefix)
                .send()
                .await
                .map_err(|e| {
                    warn!(error = %e, "S3 ListObjectsV2 failed");
                    LiminalDsError::S3(e.to_string())
                })?;

            let mut resp = first;
            loop {
                // If there is a next page, start fetching it now in a
                // background task so the network round-trip overlaps with
                // the consumer processing the current page.
                let prefetch = if resp.is_truncated().unwrap_or(false) {
                    let token = match resp.next_continuation_token() {
                        Some(token) => token.to_string(),
                        None => {
                            warn!(
                                %bucket,
                                %full_prefix,
                                "S3 ListObjectsV2 response was truncated but missing next continuation token"
                            );
                            yield Err(LiminalDsError::S3(
                                "S3 ListObjectsV2 response was truncated but missing next continuation token".to_string()
                            ));
                            break;
                        }
                    };
                    let client = self.client.clone();
                    let b = bucket.clone();
                    let p = full_prefix.clone();
                    Some(AbortOnDrop::new(tokio::spawn(async move {
                        client
                            .list_objects_v2()
                            .bucket(&b)
                            .prefix(&p)
                            .continuation_token(&token)
                            .send()
                            .await
                    })))
                } else {
                    None
                };

                // Yield items from the current page while the next page
                // is being fetched in the background.
                for obj in resp.contents() {
                    if let Some(key) = obj.key() {
                        let rel = if key_prefix.is_empty() {
                            key.to_string()
                        } else {
                            key.strip_prefix(&key_prefix_slash)
                                .unwrap_or(key)
                                .to_string()
                        };
                        if let Some(parsed) = ParsedObjectKey::parse(&rel) {
                            total_keys += 1;
                            yield Ok(parsed);
                        }
                    }
                }

                // Await the pre-fetched next page, or break if there
                // are no more pages.
                match prefetch {
                    Some(handle) => {
                        resp = handle.await_result().await.map_err(|e| {
                            warn!(error = %e, "S3 ListObjectsV2 prefetch task failed");
                            LiminalDsError::S3(format!("S3 ListObjectsV2 prefetch task failed: {e}"))
                        })?.map_err(|e| {
                            warn!(error = %e, "S3 ListObjectsV2 failed");
                            LiminalDsError::S3(e.to_string())
                        })?;
                    }
                    None => break,
                }
            }
            debug!(%bucket, %full_prefix, key_count = total_keys, "list_objects_prefix completed");
        })
    }

    /// Like [`list_objects_prefix`] but with `Delimiter="/"` for
    /// hierarchical listing. Yields leaf `(ListEntry, layer_idx)` from
    /// `Contents` and inserts directory prefixes from `CommonPrefixes`
    /// into `dir_sink`.
    fn list_objects_delimiter(
        &self,
        layer: &Layer,
        prefix: &str,
        layer_idx: usize,
        dir_sink: Arc<Mutex<HashSet<String>>>,
    ) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>> {
        let (bucket_ref, key_prefix_ref) = match layer.bucket_and_prefix() {
            Some(bp) => bp,
            None => return Box::pin(stream::empty()),
        };
        let bucket = bucket_ref.to_string();
        let key_prefix = key_prefix_ref.to_string();
        let full_prefix = layer.full_key(prefix);
        let key_prefix_slash = format!("{key_prefix}/");

        Box::pin(stream! {
            let mut total_keys: usize = 0;
            debug!(%bucket, %full_prefix, "list_objects_delimiter started");

            // Fetch the first page.
            let first = self
                .client
                .list_objects_v2()
                .bucket(&bucket)
                .prefix(&full_prefix)
                .delimiter("/")
                .send()
                .await
                .map_err(|e| {
                    warn!(error = %e, "S3 ListObjectsV2 (delimiter) failed");
                    LiminalDsError::S3(e.to_string())
                })?;

            let mut resp = first;
            loop {
                // Pre-fetch the next page in the background.
                let prefetch = if resp.is_truncated().unwrap_or(false) {
                    let token = match resp.next_continuation_token() {
                        Some(token) => token.to_string(),
                        None => {
                            warn!(
                                %bucket,
                                %full_prefix,
                                "S3 ListObjectsV2 (delimiter) response was truncated but missing next continuation token"
                            );
                            yield Err(LiminalDsError::S3(
                                "S3 ListObjectsV2 (delimiter) response was truncated but missing next continuation token".to_string()
                            ));
                            break;
                        }
                    };
                    let client = self.client.clone();
                    let b = bucket.clone();
                    let p = full_prefix.clone();
                    Some(AbortOnDrop::new(tokio::spawn(async move {
                        client
                            .list_objects_v2()
                            .bucket(&b)
                            .prefix(&p)
                            .delimiter("/")
                            .continuation_token(&token)
                            .send()
                            .await
                    })))
                } else {
                    None
                };

                // Directory prefixes — insert into shared set.
                for cp in resp.common_prefixes() {
                    if let Some(p) = cp.prefix() {
                        let rel = if key_prefix.is_empty() {
                            p.to_string()
                        } else {
                            p.strip_prefix(&key_prefix_slash)
                                .unwrap_or(p)
                                .to_string()
                        };
                        if let Some(item_prefix) = rel.strip_prefix("objects/") {
                            if !item_prefix.is_empty() {
                                let mut dir_set = match dir_sink.lock() {
                                    Ok(guard) => guard,
                                    Err(poisoned) => {
                                        warn!("dir_sink lock poisoned; recovering inner state");
                                        poisoned.into_inner()
                                    }
                                };
                                dir_set.insert(item_prefix.to_string());
                            }
                        }
                    }
                }

                // Leaf objects.
                for obj in resp.contents() {
                    if let Some(key) = obj.key() {
                        let rel = if key_prefix.is_empty() {
                            key.to_string()
                        } else {
                            key.strip_prefix(&key_prefix_slash)
                                .unwrap_or(key)
                                .to_string()
                        };
                        if let Some(parsed) = ParsedObjectKey::parse(&rel) {
                            total_keys += 1;
                            yield Ok((ListEntry::from(parsed), layer_idx));
                        }
                    }
                }

                // Await the pre-fetched next page, or break.
                match prefetch {
                    Some(handle) => {
                        resp = handle.await_result().await.map_err(|e| {
                            warn!(error = %e, "S3 ListObjectsV2 (delimiter) prefetch task failed");
                            LiminalDsError::S3(format!("S3 ListObjectsV2 (delimiter) prefetch task failed: {e}"))
                        })?.map_err(|e| {
                            warn!(error = %e, "S3 ListObjectsV2 (delimiter) failed");
                            LiminalDsError::S3(e.to_string())
                        })?;
                    }
                    None => break,
                }
            }
            debug!(%bucket, %full_prefix, key_count = total_keys, "list_objects_delimiter completed");
        })
    }

    /// Fetches the full [`SystemMetadata`] for a [`ListEntry`].
    ///
    /// For live entries, fetches the metadata blob from `metadata/{id}`.
    /// For deletion entries, constructs a synthetic `SystemMetadata` with
    /// `content_type: ContentType::Deleted` and sentinel zero values.
    #[instrument(level = "debug", skip(self, entry))]
    async fn fetch_metadata_for_entry(
        &self,
        entry: &ListEntry,
        layer_idx: usize,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let layer = &self.layers[layer_idx];
        if entry.is_deleted {
            Ok(SystemMetadata {
                metadata_version: 1,
                id: entry.id,
                name: entry.name.clone(),
                version: entry.version,
                size: 0,
                content_type: ContentType::Deleted,
                written_at: *entry.version.as_datetime(),
                user_metadata: serde_json::Value::Null,
            })
        } else {
            let (bucket, _) = layer
                .bucket_and_prefix()
                .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
            let bucket = bucket.to_string();
            let full_key = layer.full_key(&metadata_key(&entry.id));
            let bytes = self.get_object_bytes(&bucket, &full_key, &entry.name).await?;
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
            .map(|(layer_idx, layer)| {
                let s = self.list_objects_prefix(layer, &s3_prefix);
                Box::pin(s.map(move |r| r.map(|pk| (ListEntry::from(pk), layer_idx))))
                    as Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>>
            })
            .collect();

        let merged = kway_merge(layer_streams);
        Box::pin(adjacency_dedup(merged, include_deleted))
    }

    /// Delimiter listing core — uses `Delimiter="/"` for hierarchical
    /// listing. Returns a merged, deduped leaf stream plus a directory
    /// set that is populated as the stream is consumed.
    fn list_delimiter(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> (
        Arc<Mutex<HashSet<String>>>,
        Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + '_>>,
    ) {
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}"),
            _ => "objects/".to_string(),
        };

        let dir_set = Arc::new(Mutex::new(HashSet::new()));
        let layer_streams: Vec<_> = self
            .layers
            .iter()
            .enumerate()
            .map(|(layer_idx, layer)| {
                self.list_objects_delimiter(
                    layer,
                    &s3_prefix,
                    layer_idx,
                    Arc::clone(&dir_set),
                ) as Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send>>
            })
            .collect();

        let merged = kway_merge(layer_streams);
        (dir_set, Box::pin(adjacency_dedup(merged, include_deleted)))
    }

    /// Returns a stream of every `(name, version)` pair matching the prefix,
    /// globally sorted by `(name, version)`, with cross-layer dedup (highest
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
    /// Uses S3's `Delimiter` parameter for server-side grouping.
    /// Leaf entries are yielded first (globally sorted), followed by
    /// directory prefixes.
    pub fn list_prefixes(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<PrefixEntry<(ListEntry, usize)>, LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list_prefixes", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list_prefixes stream created");

        let (dir_set, entry_stream) = self.list_delimiter(prefix, include_deleted);
        let inner = Box::pin(try_stream! {
            let mut entry_stream = std::pin::pin!(entry_stream);
            while let Some(item) = entry_stream.next().await {
                let (entry, layer_idx) = item?;
                yield PrefixEntry::Leaf((entry, layer_idx));
            }
            let dirs: Vec<String> = match dir_set.lock() {
                Ok(mut guard) => guard.drain().collect(),
                Err(poisoned) => {
                    warn!("dir_set lock poisoned; recovering inner state");
                    poisoned.into_inner().drain().collect()
                }
            };
            for dir in dirs {
                yield PrefixEntry::Directory(dir);
            }
        });
        instrumented_list_stream(inner, span, "list_prefixes")
    }

    /// Returns a stream of [`PrefixEntry`] items — directory prefixes and
    /// leaf items with full [`SystemMetadata`].
    ///
    /// Leaf metadata fetches are pipelined with up to
    /// [`LIST_METADATA_CONCURRENCY`] in-flight. Directory prefixes are
    /// yielded after all leaf entries (since directories are collected
    /// from S3 responses as a side-effect of pagination).
    pub fn list_prefixes_with_metadata(
        &self,
        prefix: Option<&str>,
        include_deleted: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<PrefixEntry<SystemMetadata>, LiminalDsError>> + Send + '_>> {
        let span = tracing::debug_span!("list_prefixes_with_metadata", prefix = ?prefix, include_deleted);
        debug!(parent: &span, "list_prefixes_with_metadata stream created");

        let (dir_set, entry_stream) = self.list_delimiter(prefix, include_deleted);
        let store = self.clone();
        let inner = Box::pin(try_stream! {
            let mut leaf_stream = std::pin::pin!(
                entry_stream
                    .map(move |result| {
                        let store = store.clone();
                        async move {
                            let (entry, layer_idx) = result?;
                            let metadata =
                                store.fetch_metadata_for_entry(&entry, layer_idx).await?;
                            Ok::<PrefixEntry<SystemMetadata>, LiminalDsError>(PrefixEntry::Leaf(metadata))
                        }
                    })
                    .buffered(Self::LIST_METADATA_CONCURRENCY)
            );
            while let Some(item) = leaf_stream.next().await {
                yield item?;
            }
            let dirs: Vec<String> = dir_set.lock()
                .expect("dir_set lock poisoned")
                .drain()
                .collect();
            for dir in dirs {
                yield PrefixEntry::Directory(dir);
            }
        });
        instrumented_list_stream(inner, span, "list_prefixes_with_metadata")
    }

    /// Returns a stream of `(SystemMetadata, layer_idx)` pairs, globally
    /// sorted by `(name, version)`, with cross-layer dedup applied.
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
            .map(|(layer_idx, layer)| {
                let name = name.clone();
                let s = self.list_objects_prefix(layer, &s3_prefix);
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
        version: Option<&LdsTimestamp>,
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

    /// Resolve the latest version key for an item across all layers using LWW.
    ///
    /// Returns `Some((version, id))` for the winning entry (whether live or
    /// deleted), or `None` if no entries exist at all.
    async fn resolve_latest_version_key(
        &self,
        name: &str,
    ) -> Result<Option<(LdsTimestamp, Uuid)>, LiminalDsError> {
        let prefix = objects_prefix(name);
        let stream = self.version_entry_stream(name, &prefix, true);
        futures_util::pin_mut!(stream);
        let mut last: Option<(ListEntry, usize)> = None;
        while let Some(result) = stream.next().await {
            last = Some(result?);
        }
        Ok(last.map(|(entry, _)| (entry.version, entry.id)))
    }

    /// Write a deletion marker for `(name, version, id)` to the write layer.
    ///
    /// This is the shared implementation used by [`delete`] and [`batch_delete`].
    async fn write_deletion_marker(
        &self,
        name: &str,
        version: &LdsTimestamp,
        id: &Uuid,
    ) -> Result<(), LiminalDsError> {
        let layer = self
            .layers
            .last()
            .ok_or_else(|| LiminalDsError::S3("no layers configured".to_string()))?;

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;

        self.write_deletion_marker_to(name, version, id, layer, bucket).await
    }

    /// Write a deletion marker to a pre-resolved layer and bucket.
    ///
    /// This avoids redundant layer/bucket resolution when called in a loop
    /// (e.g. from [`batch_delete`]).
    async fn write_deletion_marker_to(
        &self,
        name: &str,
        version: &LdsTimestamp,
        id: &Uuid,
        layer: &Layer,
        bucket: &str,
    ) -> Result<(), LiminalDsError> {
        let del_key = deletion_key(name, version, id);
        let full_key = layer.full_key(&del_key);

        self.client
            .put_object()
            .bucket(bucket)
            .key(full_key.clone())
            .body(ByteStream::from(Bytes::new()))
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, %name, %version, %id, key = %full_key, "S3 PutObject failed (deletion marker)");
                LiminalDsError::S3(e.to_string())
            })?;

        Ok(())
    }

    /// Writes a deletion marker for `name` to the last layer.
    ///
    /// `name` may be either a plain item name or an `lds://` URI. A version
    /// may be provided either via the URI query (`?version=`) or via the
    /// `version` parameter.
    ///
    /// When both the URI query and `version` provide a version,
    /// `ConflictingVersion` is returned — provide the version in one
    /// place only. When neither provides a
    /// version, the latest version is resolved and deleted.
    ///
    /// Returns [`LiminalDsError::ItemNotFound`] if the item (or specific
    /// version) does not exist.
    #[instrument(level = "debug", skip(self), fields(name, versioned = version.is_some()))]
    pub async fn delete(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(), LiminalDsError> {
        let t = Instant::now();
        let layer = self
            .layers
            .last()
            .ok_or_else(|| LiminalDsError::S3("no layers configured".to_string()))?;

        let (name, effective_version) = resolve_delete_target(name, version, layer)?;

        let (version, id) = match effective_version {
            Some(v) => {
                // Specific version: narrow the S3 prefix and take the first entry.
                let s3_prefix = format!("objects/{name}.{v}.");
                let stream = self.version_entry_stream(&name, &s3_prefix, true);
                futures_util::pin_mut!(stream);
                match stream.next().await {
                    Some(result) => {
                        let (entry, _) = result?;
                        (entry.version, entry.id)
                    }
                    None => return Err(LiminalDsError::ItemNotFound { name }),
                }
            }
            None => match self.resolve_latest_version_key(&name).await? {
                Some(vk) => vk,
                None => return Err(LiminalDsError::ItemNotFound { name }),
            },
        };

        self.write_deletion_marker(&name, &version, &id).await?;

        info!(%name, %version, total_ms = t.elapsed().as_millis() as u64, "delete succeeded");
        Ok(())
    }

    /// Logically delete multiple items according to a [`BatchDeleteSpec`].
    ///
    /// - **`names`** — latest version of each name is resolved and deleted.
    /// - **`versions`** — each `(name, version)` pair is targeted directly
    ///   (no latest-version scan). Multiple versions of the same item are
    ///   supported.
    /// - **`all_versions`** — every live (non-deleted) version of each name
    ///   is enumerated via [`get_history`] and deleted.
    /// - **`prefixes`** — live items matching each prefix are discovered via
    ///   [`list`] and deleted.
    ///
    /// All fields are additive. Duplicate targets (same name + version) are
    /// coalesced so each version is deleted at most once.
    ///
    /// **Note:** prefix and `all_versions` expansion are not atomic — items
    /// written after expansion begins may not be deleted.
    #[instrument(level = "debug", skip(self, spec), fields(
        name_count = spec.names.len(),
        version_count = spec.versions.len(),
        all_versions_count = spec.all_versions.len(),
        prefix_count = spec.prefixes.len(),
        concurrency = spec.concurrency.unwrap_or(16),
    ))]
    pub async fn batch_delete(&self, spec: &BatchDeleteSpec<'_>) -> BatchDeleteResult {
        let t = Instant::now();
        let concurrency = spec.concurrency.unwrap_or(16);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        let mut result = BatchDeleteResult {
            deleted: Vec::new(),
            errors: Vec::new(),
        };

        if spec.names.is_empty()
            && spec.versions.is_empty()
            && spec.all_versions.is_empty()
            && spec.prefixes.is_empty()
        {
            return result;
        }

        // Resolve write layer once for the whole batch.
        let layer = match self.layers.last() {
            Some(l) => l,
            None => {
                let msg = "no layers configured".to_string();
                result.errors.push(("batch_delete".to_string(), LiminalDsError::S3(msg)));
                return result;
            }
        };

        let (bucket, _) = match layer.bucket_and_prefix() {
            Some(bp) => bp,
            None => {
                let msg = "invalid layer root URL".to_string();
                result.errors.push(("batch_delete".to_string(), LiminalDsError::S3(msg)));
                return result;
            }
        };
        let bucket = bucket.to_string();

        // Collect all targets keyed by (canonical_name, version) to
        // deduplicate across fields while allowing multiple versions of
        // the same item.
        let mut targets: HashMap<(String, LdsTimestamp), Uuid> = HashMap::new();

        // -- prefixes -------------------------------------------------------
        for prefix in &spec.prefixes {
            match self
                .list(Some(prefix), false)
                .try_collect::<Vec<_>>()
                .await
            {
                Ok(entries) => {
                    for (entry, _layer_idx) in entries {
                        targets
                            .entry((entry.name, entry.version))
                            .or_insert(entry.id);
                    }
                }
                Err(e) => {
                    result.errors.push((format!("prefix:{prefix}"), e));
                }
            }
        }

        // -- all_versions ---------------------------------------------------
        for name_str in &spec.all_versions {
            let raw = name_str.to_string();
            let canonical = match validate_write_target(&raw, layer) {
                Ok(c) => c,
                Err(e) => { result.errors.push((raw, e)); continue; }
            };
            let stream = match self.get_history(&canonical, true) {
                Ok(s) => s,
                Err(e) => { result.errors.push((canonical, e)); continue; }
            };
            match stream.try_collect::<Vec<_>>().await {
                Ok(entries) => {
                    for (entry, _layer_idx) in entries {
                        if !entry.is_deleted {
                            targets
                                .entry((entry.name, entry.version))
                                .or_insert(entry.id);
                        }
                    }
                }
                Err(e) => {
                    result.errors.push((canonical, e));
                }
            }
        }

        // -- versions (explicit (name, version, optional id) tuples) ---------
        let mut versioned_lookups: Vec<(String, LdsTimestamp)> = Vec::new();
        for (name_str, version, maybe_id) in &spec.versions {
            let raw = name_str.to_string();
            match validate_write_target(&raw, layer) {
                Ok(canonical) => {
                    let key = (canonical.clone(), (*version).clone());
                    if !targets.contains_key(&key) {
                        if let Some(id) = maybe_id {
                            // Caller already knows the id — skip LIST.
                            targets.insert(key, *id);
                        } else {
                            versioned_lookups.push((canonical, (*version).clone()));
                        }
                    }
                }
                Err(e) => {
                    result.errors.push((raw, e));
                }
            }
        }

        if !versioned_lookups.is_empty() {
            let store = self.clone();
            let vlookup_results: Vec<(String, LdsTimestamp, Result<Option<Uuid>, LiminalDsError>)> =
                stream::iter(versioned_lookups)
                    .map(|(canonical, version)| {
                        let store = store.clone();
                        async move {
                            let s3_prefix = format!("objects/{canonical}.{version}.");
                            let stream = store.version_entry_stream(&canonical, &s3_prefix, true);
                            futures_util::pin_mut!(stream);
                            let res = match stream.next().await {
                                Some(Ok((entry, _))) => Ok(Some(entry.id)),
                                Some(Err(e)) => Err(e),
                                None => Ok(None),
                            };
                            (canonical, version, res)
                        }
                    })
                    .buffer_unordered(concurrency)
                    .collect()
                    .await;

            for (canonical, version, res) in vlookup_results {
                match res {
                    Ok(Some(id)) => {
                        targets.insert((canonical, version), id);
                    }
                    Ok(None) => {
                        let err = LiminalDsError::ItemNotFound { name: canonical.clone() };
                        result.errors.push((canonical, err));
                    }
                    Err(e) => {
                        result.errors.push((canonical, e));
                    }
                }
            }
        }

        // -- names (latest version of each) ---------------------------------
        let mut name_set: HashSet<String> = HashSet::with_capacity(spec.names.len());
        for name_str in &spec.names {
            let raw = name_str.to_string();
            match validate_write_target(&raw, layer) {
                Ok(canonical) => {
                    name_set.insert(canonical);
                }
                Err(e) => {
                    result.errors.push((raw, e));
                }
            }
        }
        let name_lookups: Vec<String> = name_set.into_iter().collect();

        let store = self.clone();
        let lookup_results: Vec<(String, Result<Option<(LdsTimestamp, Uuid)>, LiminalDsError>)> =
            stream::iter(name_lookups)
                .map(|canonical| {
                    let store = store.clone();
                    async move {
                        let res = store.resolve_latest_version_key(&canonical).await;
                        (canonical, res)
                    }
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;

        for (canonical, res) in lookup_results {
            match res {
                Ok(Some((version, id))) => {
                    targets.insert((canonical, version), id);
                }
                Ok(None) => {
                    let err = LiminalDsError::ItemNotFound { name: canonical.clone() };
                    result.errors.push((canonical, err));
                }
                Err(e) => {
                    result.errors.push((canonical, e));
                }
            }
        }

        if targets.is_empty() {
            return result;
        }

        // All targets are already validated/canonical — collect them directly.
        let valid_targets: Vec<(String, LdsTimestamp, Uuid)> = targets
            .into_iter()
            .map(|((name, version), id)| (name, version, id))
            .collect();

        // Write deletion markers concurrently, reusing the pre-resolved
        // layer and bucket to avoid redundant parsing per iteration.
        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        let store = self.clone();
        let layer = layer.clone();

        let mut handles = Vec::with_capacity(valid_targets.len());
        for (name, version, id) in valid_targets {
            let sem = semaphore.clone();
            let store = store.clone();
            let layer = layer.clone();
            let bucket = bucket.clone();

            handles.push(tokio::spawn(async move {
                let _permit = sem
                    .acquire()
                    .await
                    .expect("batch_delete semaphore closed unexpectedly");

                match store.write_deletion_marker_to(&name, &version, &id, &layer, &bucket).await {
                    Ok(()) => Ok(name),
                    Err(e) => Err((name, e)),
                }
            }));
        }

        for handle in handles {
            match handle.await {
                Ok(Ok(name)) => result.deleted.push(name),
                Ok(Err((name, err))) => result.errors.push((name, err)),
                Err(e) => result.errors.push(("(unknown)".to_string(), LiminalDsError::S3(format!("batch task panicked: {e}")))),
            }
        }

        result.deleted.sort();
        result.errors.sort_by(|(a, _), (b, _)| a.cmp(b));
        info!(
            deleted = result.deleted.len(),
            errors = result.errors.len(),
            total_ms = t.elapsed().as_millis() as u64,
            "batch_delete completed",
        );
        result
    }

    // -- Batch API ------------------------------------------------------------

    /// Fetch metadata for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// `concurrency` caps the number of in-flight S3 operations. Defaults to
    /// 64 — `get_metadata` is I/O-bound (S3 GET), so a value far above the
    /// CPU core count is appropriate. Must be >= 1.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_metadata(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: the S3 client is Arc-backed internally,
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
                Err(e) => Err(LiminalDsError::S3(format!("batch task panicked: {e}"))),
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
    /// `concurrency` caps the number of in-flight S3 operations. Defaults to
    /// 64. Panics if `concurrency` is `Some(0)`.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_feather(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(RecordBatch, SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: the S3 client is Arc-backed internally,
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
                Err(e) => Err(LiminalDsError::S3(format!("batch task panicked: {e}"))),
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
    /// `concurrency` caps the number of in-flight S3 operations. Defaults to
    /// 64. Panics if `concurrency` is `Some(0)`.
    #[instrument(level = "debug", skip(self, items), fields(batch_size = items.len(), concurrency))]
    pub async fn batch_get_raw(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(Bytes, SystemMetadata, usize), LiminalDsError>> {
        let t = Instant::now();
        let concurrency = concurrency.unwrap_or(64);
        assert!(concurrency > 0, "`concurrency` must be >= 1, got {concurrency}");

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: the S3 client is Arc-backed internally,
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
                Err(e) => Err(LiminalDsError::S3(format!("batch task panicked: {e}"))),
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
        self.layers.last()
    }

    /// Returns a reference to a layer by index.
    ///
    /// Returns `None` if `index` is out of bounds.
    pub fn layer(&self, index: usize) -> Option<&Layer> {
        self.layers.get(index)
    }

    /// Returns the S3 root URLs for all layers.
    pub fn layer_roots(&self) -> Vec<&str> {
        self.layers.iter().map(|l| l.root.as_str()).collect()
    }

    // -- Flat typed methods ---------------------------------------------------

    /// Write a JSON value as a new version of `name`.
    ///
    /// Serializes `data` to bytes, optionally compresses with the given
    /// `compression` codec, and stores with `ContentType::Json`.
    /// `JsonCompression::None` stores uncompressed (backward-compatible
    /// with the legacy `{"content_type":"json"}` metadata format).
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
        version: Option<&LdsTimestamp>,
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

/// Wrapper for the min-heap: ordered by `ListEntry` with a reversed `Ord`
/// impl so `BinaryHeap` (a max-heap) yields the smallest entry first.
struct HeapItem {
    entry: ListEntry,
    layer_idx: usize,
    /// Index into the `streams` vec so we know which stream to pull from next.
    stream_idx: usize, // not part of Ord — used only for stream bookkeeping
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.entry == other.entry
    }
}
impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse because BinaryHeap is a max-heap — we want the smallest
        // (name, version) to come out first.  Break ties by layer_idx
        // (higher layer wins) so adjacency_dedup sees the winner first.
        other
            .entry
            .cmp(&self.entry)
            .then(self.layer_idx.cmp(&other.layer_idx))
    }
}

/// K-way merge of k sorted streams into a single globally-sorted stream.
///
/// Each input stream must yield `(ListEntry, layer_idx)` pairs in sorted
/// order (by name, then version). The output is globally sorted.
fn kway_merge<'a>(
    streams: Vec<Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + 'a>>>,
) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + 'a>> {
    Box::pin(try_stream! {
        let mut streams = streams;
        let mut heap = BinaryHeap::new();

        // Seed the heap with the first item from each stream.
        for (stream_idx, s) in streams.iter_mut().enumerate() {
            if let Some(result) = s.next().await {
                let (entry, layer_idx) = result?;
                heap.push(HeapItem { entry, layer_idx, stream_idx });
            }
        }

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

/// Adjacency-based dedup over a globally sorted stream of `(ListEntry, layer_idx)`.
///
/// This deduplicates cross-layer duplicates of the same `(name, version)` pair
/// — it does **not** collapse multiple versions of the same item down to the
/// latest.  Both `list` and `get_history` yield every `(name, version)` pair;
/// this function only resolves which *layer's copy* of a given pair wins.
///
/// Since the input is sorted by `(name, version)`, entries sharing the same
/// key are adjacent. For each group:
/// - Highest `layer_idx` wins across layers.
/// - Deletion markers win within the same layer.
/// - If the winner is a deletion and `include_deleted` is false, it is skipped.
fn adjacency_dedup<'a>(
    stream: Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + 'a>>,
    include_deleted: bool,
) -> Pin<Box<dyn Stream<Item = Result<(ListEntry, usize), LiminalDsError>> + Send + 'a>> {
    Box::pin(try_stream! {
        let mut stream = stream;
        let mut current: Option<(ListEntry, usize)> = None;

        while let Some(result) = stream.next().await {
            let (entry, layer_idx) = result?;

            if let Some((ref cur_entry, cur_layer)) = current {
                if cur_entry.name == entry.name && cur_entry.version == entry.version {
                    // Same (name, version) — apply LWW.
                    let replace = if layer_idx != cur_layer {
                        layer_idx > cur_layer
                    } else if entry.is_deleted != cur_entry.is_deleted {
                        // Same layer: deletion marker wins over live.
                        entry.is_deleted
                    } else {
                        // Same layer, same liveness — deterministic
                        // tie-break on max UUID (pathological duplicate).
                        if cur_entry.id != entry.id {
                            warn!(
                                name = %entry.name,
                                version = %entry.version,
                                id_a = %cur_entry.id,
                                id_b = %entry.id,
                                layer = cur_layer,
                                "duplicate live objects for same (name, version) on one layer; \
                                 picking max UUID"
                            );
                        }
                        entry.id > cur_entry.id
                    };
                    if replace {
                        current = Some((entry, layer_idx));
                    }
                    continue;
                }
                // Different key — emit the previous winner.
                let (winner, winner_layer) = current.take().unwrap();
                if include_deleted || !winner.is_deleted {
                    yield (winner, winner_layer);
                }
            }
            current = Some((entry, layer_idx));
        }

        // Emit the final buffered entry.
        if let Some((winner, winner_layer)) = current {
            if include_deleted || !winner.is_deleted {
                yield (winner, winner_layer);
            }
        }
    })
}

/// Validate that `user_metadata["parents"]`, if present, is an array of
/// absolute versioned `lds://` URIs.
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

        let parsed = LdsUri::parse(uri_str).map_err(|e| LiminalDsError::InvalidParentUri {
            uri: uri_str.to_string(),
            reason: e.to_string(),
        })?;

        if !parsed.is_absolute() {
            return Err(LiminalDsError::InvalidParentUri {
                uri: uri_str.to_string(),
                reason: "parent URI must be absolute (lds://...)".to_string(),
            });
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
) -> Result<(usize, String, Option<LdsTimestamp>), LiminalDsError> {
    let parsed = LdsUri::parse(uri)?;
    if !parsed.is_absolute() {
        return Err(LiminalDsError::ReadLayerMismatch {
            uri: uri.to_string(),
        });
    }

    let mut best: Option<(usize, usize, String, Option<LdsTimestamp>)> = None; // (prefix_len, store_idx, name, version)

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
    version: Option<LdsTimestamp>,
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
    version: Option<&LdsTimestamp>,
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
///   longest-prefix matching as before.
/// - `version` — optional version to pin the seed lookup. If `name` is a
///   versioned URI and `version` is also provided, returns
///   `ConflictingVersion`.
/// - `depth` — max hops to follow. `None` = full ancestry. `Some(0)` = seed only.
/// - `check_fresh` — when `true`, calls `get_history` per unique item to
///   populate `latest_version`. **Warning:** this incurs one extra S3
///   `get_history` call per unique item in the graph.
/// - `concurrency` — cap on in-flight S3 operations per store. Defaults to 64.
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
    version: Option<&LdsTimestamp>,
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
    // Alias map: tracks original_uri → canonical_uri so we can correctly
    // detect visited nodes and back-fill children edges.
    let mut aliases: HashMap<String, String> = HashMap::new();
    let mut frontier: Vec<String> = parents;
    let mut current_depth: usize = 0;

    while !frontier.is_empty() {
        if let Some(max_depth) = depth {
            if current_depth >= max_depth {
                break;
            }
        }

        // Resolve all unvisited parent URIs, grouped by store.
        let mut name_by_store: HashMap<usize, Vec<(String, String, Option<LdsTimestamp>)>> =
            HashMap::new();

        for parent_uri in &frontier {
            if graph.contains_key(parent_uri) || aliases.contains_key(parent_uri) {
                continue;
            }
            let (si, name, version) = resolve_uri_multi_store(parent_uri, stores)?;
            name_by_store
                .entry(si)
                .or_default()
                .push((parent_uri.clone(), name, version));
        }

        // Build futures per store and run them all concurrently.
        // Each future returns Vec<(uri_string, store_idx, Result<(SystemMetadata, usize)>)>.
        type FetchResult = Vec<(String, usize, Result<(SystemMetadata, usize), LiminalDsError>)>;
        let mut fetch_futures: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = FetchResult> + Send + '_>>> =
            Vec::new();

        for (&si, items) in &name_by_store {
            let batch_items_owned: Vec<(String, Option<LdsTimestamp>)> = items
                .iter()
                .map(|(_, name, version)| (name.clone(), *version))
                .collect();
            let uri_strings: Vec<String> = items.iter().map(|(uri, _, _)| uri.clone()).collect();
            let store = stores[si];
            fetch_futures.push(Box::pin(async move {
                let refs: Vec<(&str, Option<LdsTimestamp>)> = batch_items_owned
                    .iter()
                    .map(|(n, v)| (n.as_str(), *v))
                    .collect();
                let results = store.batch_get_metadata(&refs, concurrency).await;
                uri_strings
                    .into_iter()
                    .zip(results)
                    .map(|(uri, r)| (uri, si, r))
                    .collect()
            }));
        }

        let all_results = futures_util::future::join_all(fetch_futures).await;

        // Process results and build next frontier.
        let mut next_frontier: Vec<String> = Vec::new();

        for batch in all_results {
            for (parent_uri, si, result) in batch {
                if graph.contains_key(&parent_uri) || aliases.contains_key(&parent_uri) {
                    continue;
                }

                let (meta, layer_idx) = result.map_err(|e| {
                    LiminalDsError::S3(format!(
                        "failed to fetch metadata for parent '{}': {}",
                        parent_uri, e
                    ))
                })?;

                let layer = stores[si]
                    .layer(layer_idx)
                    .expect("layer_idx from batch_get_metadata must be valid");
                let canonical_uri =
                    LdsUri::absolute(layer, &meta.name, &meta.version).to_string();

                // Record alias if the original URI differs from canonical.
                if parent_uri != canonical_uri {
                    aliases.insert(parent_uri, canonical_uri.clone());
                }

                let raw_parents = extract_parents(&meta);
                next_frontier.extend(
                    raw_parents
                        .iter()
                        .filter(|p| !graph.contains_key(*p) && !aliases.contains_key(*p))
                        .cloned(),
                );

                // Store canonical parent URIs so that node.parents keys
                // match graph keys directly (resolve through alias map).
                let parents = raw_parents
                    .into_iter()
                    .map(|p| aliases.get(&p).cloned().unwrap_or(p))
                    .collect();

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
    // Parents are canonicalized at insertion time using aliases known at that
    // BFS level, but earlier nodes (e.g. the seed) may reference parents
    // whose aliases were discovered in later levels.
    if !aliases.is_empty() {
        for node in graph.values_mut() {
            for parent in &mut node.parents {
                if let Some(canonical) = aliases.get(parent.as_str()) {
                    *parent = canonical.clone();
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
        // the S3 client is Arc-backed internally).
        let concurrency_limit = concurrency.unwrap_or(64);

        let version_tasks: Vec<_> = unique_items
            .into_iter()
            .map(|((si, name), node_uris)| {
                let store = stores[si].clone();
                async move {
                    let versions: Result<Vec<_>, _> = match store.get_history(&name, true) {
                        Ok(stream) => stream.try_collect().await,
                        Err(e) => Err(e),
                    };
                    (node_uris, versions)
                }
            })
            .collect();

        let results: Vec<_> = stream::iter(version_tasks)
            .buffer_unordered(concurrency_limit)
            .collect()
            .await;

        for (node_uris, versions_result) in results {
            if let Ok(versions) = versions_result {
                // Find latest non-deleted version.
                let latest = versions
                    .iter()
                    .rev()
                    .find(|(entry, _)| !entry.is_deleted)
                    .map(|(entry, _)| entry.version);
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

    /// Create a dummy client for unit tests that don't make S3 calls.
    fn dummy_client() -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    #[test]
    fn write_layer_returns_last() {
        let store = LiminalDS::with_client(
            dummy_client(),
            vec!["s3://a/x".into(), "s3://b/y".into()],
        );
        let wl = store.write_layer().unwrap();
        assert_eq!(wl.root, "s3://b/y");
    }

    #[test]
    fn write_layer_single_layer() {
        let store = LiminalDS::with_client(dummy_client(), vec!["s3://bucket/prefix".into()]);
        let wl = store.write_layer().unwrap();
        assert_eq!(wl.root, "s3://bucket/prefix");
    }

    #[test]
    fn write_layer_empty_returns_none() {
        let store = LiminalDS::with_client(dummy_client(), vec![]);
        assert!(store.write_layer().is_none());
    }

    #[test]
    fn layer_by_index() {
        let store = LiminalDS::with_client(
            dummy_client(),
            vec!["s3://a/x".into(), "s3://b/y".into(), "s3://c/z".into()],
        );
        assert_eq!(store.layer(0).unwrap().root, "s3://a/x");
        assert_eq!(store.layer(1).unwrap().root, "s3://b/y");
        assert_eq!(store.layer(2).unwrap().root, "s3://c/z");
        assert!(store.layer(3).is_none());
    }

    #[test]
    fn layer_by_index_empty_returns_none() {
        let store = LiminalDS::with_client(dummy_client(), vec![]);
        assert!(store.layer(0).is_none());
    }

    #[test]
    fn layer_roots_returns_all_roots() {
        let store = LiminalDS::with_client(
            dummy_client(),
            vec!["s3://a/x".into(), "s3://b/y".into(), "s3://c/z".into()],
        );
        assert_eq!(store.layer_roots(), vec!["s3://a/x", "s3://b/y", "s3://c/z"]);
    }

    #[test]
    fn layer_roots_empty() {
        let store = LiminalDS::with_client(dummy_client(), vec![]);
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
            version: LdsTimestamp::from_datetime(dt),
            is_deleted,
            id: Uuid::new_v4(),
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
        let mut e1 = e0.clone();
        e1.id = Uuid::new_v4(); // different entry from higher layer

        let stream = entry_stream(vec![(e0.clone(), 0), (e1.clone(), 1)]);
        let result: Vec<_> = adjacency_dedup(stream, true).try_collect().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1, 1); // layer 1 wins
        assert_eq!(result[0].0.id, e1.id);
    }

    #[tokio::test]
    async fn adjacency_dedup_same_layer_deletion_wins() {
        // Same (name, version, layer) — deletion marker wins over live.
        let live = make_entry("x", 10, false);
        let mut deleted = live.clone();
        deleted.is_deleted = true;
        deleted.id = Uuid::new_v4();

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
        a_del.id = Uuid::new_v4();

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
        let store = LiminalDS::with_client(dummy_client(), vec!["s3://a/x".into()]);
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
