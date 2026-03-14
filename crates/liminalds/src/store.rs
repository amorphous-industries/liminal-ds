use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use chrono::Utc;
use uuid::Uuid;

use crate::arrow as arrow_codec;
use crate::error::LiminalDsError;
use crate::layer::Layer;
use crate::metadata::{ArrowCompression, ContentType, SystemMetadata};
use crate::object_key::{
    data_key, deletion_key, metadata_key, object_key, objects_prefix, validate_item_name,
    ParsedObjectKey,
};
use crate::timestamp::LdsTimestamp;
use crate::typed::{ArrowAccessor, BinaryAccessor, JsonAccessor};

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
    pub async fn new(layers: Vec<String>) -> Result<Self, LiminalDsError> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
        let client = aws_sdk_s3::Client::new(&config);
        Ok(Self::with_client(client, layers))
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
    pub async fn put(
        &self,
        name: &str,
        data: Bytes,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        validate_item_name(name)?;

        let id = Uuid::new_v4();

        let layer = self
            .layers
            .last()
            .ok_or_else(|| LiminalDsError::S3("no layers configured".to_string()))?;

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        // Own the bucket string so borrows on `layer` can be reused below.
        let bucket = bucket.to_string();

        let version = LdsTimestamp::now();
        let metadata = SystemMetadata {
            metadata_version: 1,
            id,
            name: name.to_string(),
            version,
            size: data.len() as u64,
            content_type,
            written_at: Utc::now(),
            user_metadata,
        };

        let metadata_bytes = Bytes::from(serde_json::to_vec(&metadata)?);

        // Step 1: write data blob.
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&data_key(&id)))
            .body(ByteStream::from(data))
            .send()
            .await
            .map_err(|e| LiminalDsError::S3(e.to_string()))?;

        // Step 2: write metadata blob.
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&metadata_key(&id)))
            .body(ByteStream::from(metadata_bytes.clone()))
            .send()
            .await
            .map_err(|e| LiminalDsError::S3(e.to_string()))?;

        // Step 3: write object index key (commit point).
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&object_key(name, &version)))
            .body(ByteStream::from(metadata_bytes))
            .send()
            .await
            .map_err(|e| LiminalDsError::S3(e.to_string()))?;

        Ok(metadata)
    }

    /// Fetches an S3 object and returns its body bytes.
    ///
    /// Maps `NoSuchKey` → `LiminalDsError::ItemNotFound`; everything else
    /// maps to `LiminalDsError::S3`.
    async fn get_object_bytes(
        &self,
        bucket: &str,
        key: &str,
        name: &str,
    ) -> Result<Bytes, LiminalDsError> {
        use aws_sdk_s3::error::SdkError;
        use aws_sdk_s3::operation::get_object::GetObjectError;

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

        resp.body
            .collect()
            .await
            .map(|data| data.into_bytes())
            .map_err(|e| LiminalDsError::S3(e.to_string()))
    }

    /// Fetch metadata for a single item without downloading the data blob.
    ///
    /// Scans all layers with last-writer-wins semantics (identical to `get()`).
    /// Returns `(SystemMetadata, layer_idx)`. Saves exactly one S3 GET vs
    /// `get()` by skipping the data-blob fetch. When `version` is `None` the
    /// same `ListObjectsV2` calls are still required to find the latest version.
    ///
    /// `get()` delegates to this method and then fetches the data blob.
    pub async fn get_metadata(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(SystemMetadata, usize), LiminalDsError> {
        if let Some(v) = version {
            // Specific version: scan layers from last to first so that the
            // returned layer_idx reflects last-layer-wins semantics.
            let rel_key = object_key(name, v);
            for (layer_idx, layer) in self.layers.iter().enumerate().rev() {
                let (bucket, _) = match layer.bucket_and_prefix() {
                    Some(bp) => bp,
                    None => continue,
                };
                let bucket = bucket.to_string();
                let full_key = layer.full_key(&rel_key);

                match self.get_object_bytes(&bucket, &full_key, name).await {
                    Ok(metadata_bytes) => {
                        let metadata: SystemMetadata =
                            serde_json::from_slice(&metadata_bytes)?;
                        return Ok((metadata, layer_idx));
                    }
                    Err(LiminalDsError::ItemNotFound { .. }) => continue,
                    Err(e) => return Err(e),
                }
            }
            Err(LiminalDsError::ItemNotFound {
                name: name.to_string(),
            })
        } else {
            // Latest version: list all layers, collect all version/deletion keys, apply LWW.
            let prefix = objects_prefix(name);
            let mut all_entries: Vec<(LdsTimestamp, usize, ParsedObjectKey)> = Vec::new();

            for (layer_idx, layer) in self.layers.iter().enumerate() {
                let parsed_keys = self.list_objects_prefix(layer, &prefix).await?;
                for parsed in parsed_keys {
                    let ts = match &parsed {
                        ParsedObjectKey::Version { version, .. } => *version,
                        ParsedObjectKey::Deletion { version, .. } => *version,
                    };
                    all_entries.push((ts, layer_idx, parsed));
                }
            }

            if all_entries.is_empty() {
                return Err(LiminalDsError::ItemNotFound {
                    name: name.to_string(),
                });
            }

            // Last-writer-wins: highest timestamp wins; ties broken by layer_idx
            // so the last (highest-index) layer takes precedence.
            let (_, layer_idx, winning) = all_entries
                .into_iter()
                .max_by_key(|(ts, layer_idx, _)| (*ts, *layer_idx))
                .unwrap();

            match winning {
                ParsedObjectKey::Deletion { .. } => Err(LiminalDsError::ItemNotFound {
                    name: name.to_string(),
                }),
                ParsedObjectKey::Version { version, .. } => {
                    let layer = &self.layers[layer_idx];
                    let (bucket, _) = layer
                        .bucket_and_prefix()
                        .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
                    let bucket = bucket.to_string();
                    let obj_full_key = layer.full_key(&object_key(name, &version));
                    let metadata_bytes =
                        self.get_object_bytes(&bucket, &obj_full_key, name).await?;
                    let metadata: SystemMetadata = serde_json::from_slice(&metadata_bytes)?;
                    Ok((metadata, layer_idx))
                }
            }
        }
    }

    /// Retrieves a specific version of `name`, or the latest version if
    /// `version` is `None`.
    ///
    /// Returns the raw data bytes, the associated `SystemMetadata`, and the
    /// index of the layer the item was found on.
    pub async fn get(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata, usize), LiminalDsError> {
        let (meta, layer_idx) = self.get_metadata(name, version).await?;
        let layer = &self.layers[layer_idx];
        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        let bucket = bucket.to_string();
        let data = self
            .get_object_bytes(&bucket, &layer.full_key(&data_key(&meta.id)), name)
            .await?;
        Ok((data, meta, layer_idx))
    }

    /// Lists all `ParsedObjectKey`s under a given relative key prefix in a single layer.
    /// Handles S3 pagination internally.
    async fn list_objects_prefix(
        &self,
        layer: &Layer,
        prefix: &str,
    ) -> Result<Vec<ParsedObjectKey>, LiminalDsError> {
        let (bucket, key_prefix) = match layer.bucket_and_prefix() {
            Some(bp) => bp,
            None => return Ok(vec![]),
        };
        let bucket = bucket.to_string();
        let key_prefix = key_prefix.to_string();
        let full_prefix = layer.full_key(prefix);

        let mut results = Vec::new();
        let mut continuation_token: Option<String> = None;
        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&bucket)
                .prefix(&full_prefix);
            if let Some(ref token) = continuation_token {
                req = req.continuation_token(token);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| LiminalDsError::S3(e.to_string()))?;

            for obj in resp.contents() {
                if let Some(key) = obj.key() {
                    let rel = if key_prefix.is_empty() {
                        key.to_string()
                    } else {
                        key.strip_prefix(&format!("{key_prefix}/"))
                            .unwrap_or(key)
                            .to_string()
                    };
                    if let Some(parsed) = ParsedObjectKey::parse(&rel) {
                        results.push(parsed);
                    }
                }
            }

            if resp.is_truncated().unwrap_or(false) {
                continuation_token = resp.next_continuation_token().map(|s| s.to_string());
            } else {
                break;
            }
        }
        Ok(results)
    }

    /// For a Version key, fetches and deserialises the object-index blob.
    /// For a Deletion key, constructs a synthetic `SystemMetadata` with
    /// `content_type: ContentType::Deleted` and sentinel zero values.
    async fn fetch_metadata_for_key(
        &self,
        layer: &Layer,
        parsed: &ParsedObjectKey,
    ) -> Result<SystemMetadata, LiminalDsError> {
        match parsed {
            ParsedObjectKey::Version { name, version } => {
                let (bucket, _) = layer
                    .bucket_and_prefix()
                    .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
                let bucket = bucket.to_string();
                let full_key = layer.full_key(&object_key(name, version));
                let bytes = self.get_object_bytes(&bucket, &full_key, name).await?;
                let metadata: SystemMetadata = serde_json::from_slice(&bytes)?;
                Ok(metadata)
            }
            ParsedObjectKey::Deletion { name, version } => Ok(SystemMetadata {
                metadata_version: 1,
                id: Uuid::nil(),
                name: name.clone(),
                version: *version,
                size: 0,
                content_type: ContentType::Deleted,
                // Use the actual deletion time encoded in the version timestamp,
                // not the current wall clock time.
                written_at: *version.as_datetime(),
                user_metadata: serde_json::Value::Null,
            }),
        }
    }

    /// Lists item metadata across all layers, optionally filtered by name prefix.
    ///
    /// **Performance:** makes one `GetObject` call per version entry (O(n) S3
    /// round-trips). Concurrent fetching is a future improvement (see batch
    /// API future work).
    ///
    /// Deletion markers are included; callers can detect them via
    /// `content_type == ContentType::Deleted`.  Results are sorted
    /// lexicographically by `(name, version)`.
    ///
    /// Each result includes the index of the layer the item was found on.
    pub async fn list(
        &self,
        prefix: Option<&str>,
    ) -> Result<Vec<(SystemMetadata, usize)>, LiminalDsError> {
        // Append "/" so "sensors" matches "sensors/temp" but not "sensorXYZ/foo".
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}/"),
            _ => "objects/".to_string(),
        };

        // same (name, version) can appear in multiple layers during migration; last-layer wins
        let mut map: HashMap<(String, LdsTimestamp), (SystemMetadata, usize)> = HashMap::new();
        for (layer_idx, layer) in self.layers.iter().enumerate() {
            let parsed_keys = self.list_objects_prefix(layer, &s3_prefix).await?;
            for parsed in parsed_keys {
                let metadata = self.fetch_metadata_for_key(layer, &parsed).await?;
                map.insert((metadata.name.clone(), metadata.version), (metadata, layer_idx));
            }
        }

        let mut results: Vec<(SystemMetadata, usize)> = map.into_values().collect();
        results.sort_by(|(a, _), (b, _)| a.name.cmp(&b.name).then(a.version.cmp(&b.version)));
        Ok(results)
    }

    /// Lists all versions of a specific item across all layers, ordered by
    /// LDS timestamp (oldest first).  Deletion markers are included.
    ///
    /// Each result includes the index of the layer the item was found on.
    pub async fn list_versions(
        &self,
        name: &str,
    ) -> Result<Vec<(SystemMetadata, usize)>, LiminalDsError> {
        let prefix = objects_prefix(name);

        // same (name, version) can appear in multiple layers during migration; last-layer wins
        let mut map: HashMap<(String, LdsTimestamp), (SystemMetadata, usize)> = HashMap::new();
        for (layer_idx, layer) in self.layers.iter().enumerate() {
            let parsed_keys = self.list_objects_prefix(layer, &prefix).await?;
            for parsed in parsed_keys {
                let metadata = self.fetch_metadata_for_key(layer, &parsed).await?;
                map.insert((metadata.name.clone(), metadata.version), (metadata, layer_idx));
            }
        }

        let mut results: Vec<(SystemMetadata, usize)> = map.into_values().collect();
        results.sort_by_key(|(m, _)| m.version);
        Ok(results)
    }

    /// Write an Arrow RecordBatch as a new version of `name`.
    ///
    /// The batch is serialized to Feather v2 (Arrow IPC file format) with the
    /// given compression, then stored via the normal put path.
    pub async fn put_arrow(
        &self,
        name: &str,
        batch: &RecordBatch,
        compression: ArrowCompression,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let data = arrow_codec::encode(batch, compression)?;
        let ct = ContentType::Arrow { compression };
        self.put(name, data, ct, user_metadata).await
    }

    /// Retrieve `name` as an Arrow RecordBatch.
    ///
    /// If `version` is `None`, returns the latest version. Errors if the
    /// stored content type is not Arrow.
    ///
    /// Returns the RecordBatch, metadata, and the index of the layer the item
    /// was found on.
    pub async fn get_arrow(
        &self,
        name: &str,
        version: Option<&LdsTimestamp>,
    ) -> Result<(RecordBatch, SystemMetadata, usize), LiminalDsError> {
        let (data, meta, layer_idx) = self.get(name, version).await?;
        match &meta.content_type {
            ContentType::Arrow { .. } => {}
            other => {
                return Err(LiminalDsError::UnsupportedContentType {
                    content_type: format!("expected arrow, got {:?}", other),
                })
            }
        }
        let batch = arrow_codec::decode(&data)?;
        Ok((batch, meta, layer_idx))
    }

    /// Writes a deletion marker for `name` to the last layer.
    ///
    /// The marker is written as `objects/{name}.{version}.DELETED` where `version`
    /// is a freshly generated LDS timestamp. Subsequent reads and listings will
    /// treat the item as deleted.
    pub async fn delete(&self, name: &str) -> Result<(), LiminalDsError> {
        validate_item_name(name)?;

        let layer = self
            .layers
            .last()
            .ok_or_else(|| LiminalDsError::S3("no layers configured".to_string()))?;

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| LiminalDsError::S3("invalid layer root URL".to_string()))?;
        let bucket = bucket.to_string();

        let version = LdsTimestamp::now();
        let del_key = deletion_key(name, &version);
        let full_key = layer.full_key(&del_key);

        self.client
            .put_object()
            .bucket(&bucket)
            .key(full_key)
            .body(ByteStream::from(Bytes::new()))
            .send()
            .await
            .map_err(|e| LiminalDsError::S3(e.to_string()))?;

        Ok(())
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
    pub async fn batch_get_metadata(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(SystemMetadata, usize), LiminalDsError>> {
        let concurrency = concurrency.unwrap_or(64).max(1); // guard against concurrency=0

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // One Arc clone before the loop; each task gets a cheap bump, not a
        // full Vec<Layer> clone.
        let store = Arc::new(self.clone());
        let mut join_set = tokio::task::JoinSet::new();

        for (i, (name, version)) in items.iter().enumerate() {
            let sem = semaphore.clone();
            let store = store.clone();
            let name = name.to_string();
            let version = *version;

            join_set.spawn(async move {
                let _permit = sem.acquire().await.unwrap();
                (i, store.get_metadata(&name, version.as_ref()).await)
            });
        }

        // Pre-allocate output indexed by position; avoids a sort pass.
        let mut out: Vec<Option<Result<(SystemMetadata, usize), LiminalDsError>>> =
            (0..items.len()).map(|_| None).collect();

        while let Some(join_result) = join_set.join_next().await {
            match join_result {
                Ok((i, result)) => out[i] = Some(result),
                Err(e) => {
                    // A task panicked or was cancelled. We cannot recover which
                    // index it was, so fill every currently-empty slot with an
                    // error. Tasks that complete successfully after this will
                    // overwrite their own slots with real results, so only the
                    // truly-lost slot keeps the error.
                    let msg = e.to_string();
                    for slot in out.iter_mut().filter(|s| s.is_none()) {
                        *slot = Some(Err(LiminalDsError::S3(format!("batch task failed: {msg}"))));
                    }
                }
            }
        }

        out.into_iter()
            .map(|slot| slot.expect("all result slots filled"))
            .collect()
    }

    /// Fetch Arrow RecordBatches for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// Returns `UnsupportedContentType` for any item whose stored content type
    /// is not Arrow.
    ///
    /// `concurrency` caps the number of in-flight S3 operations. Defaults to
    /// 64. Panics if `concurrency` is `Some(0)`.
    pub async fn batch_get_arrow(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(RecordBatch, SystemMetadata, usize), LiminalDsError>> {
        let concurrency = match concurrency {
            Some(0) => panic!("`concurrency` must be >= 1, got 0"),
            Some(c) => c,
            None => 64,
        };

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
                    .expect("batch_get_arrow semaphore closed unexpectedly");
                store.get_arrow(&name, version.as_ref()).await
            }));
        }

        // Collect results in spawn order; all tasks run concurrently.
        // Safety: every handle is awaited exactly once, so every slot is filled.
        let mut out: Vec<Option<Result<(RecordBatch, SystemMetadata, usize), LiminalDsError>>> =
            (0..items.len()).map(|_| None).collect();

        for (i, handle) in handles.into_iter().enumerate() {
            out[i] = Some(match handle.await {
                Ok(result) => result,
                Err(e) => Err(LiminalDsError::S3(format!("batch task panicked: {e}"))),
            });
        }

        out.into_iter()
            .map(|slot| slot.expect("all result slots filled"))
            .collect()
    }

    /// Fetch raw bytes for multiple items concurrently.
    ///
    /// Each element of `items` is `(name, version)`. Results are returned in
    /// the same order as the input slice. One failed item does not abort the
    /// batch — its slot holds an `Err`.
    ///
    /// `concurrency` caps the number of in-flight S3 operations. Defaults to
    /// 64. Panics if `concurrency` is `Some(0)`.
    pub async fn batch_get_raw(
        &self,
        items: &[(&str, Option<LdsTimestamp>)],
        concurrency: Option<usize>,
    ) -> Vec<Result<(Bytes, SystemMetadata, usize), LiminalDsError>> {
        let concurrency = match concurrency {
            Some(0) => panic!("`concurrency` must be >= 1, got 0"),
            Some(c) => c,
            None => 64,
        };

        if items.is_empty() {
            return vec![];
        }

        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
        // LiminalDS::clone is cheap: the S3 client is Arc-backed internally,
        // and layers is a small Vec of lightweight Layer structs.
        let store = Arc::new(self.clone());

        // Spawn all tasks upfront. Using Vec<JoinHandle> instead of JoinSet
        // preserves the task index when a task panics — a JoinError carries no
        // return value, so the outer Vec position is the only attribution we
        // have for the panicking slot.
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

        // Collect results in spawn order. All tasks are already running; awaiting
        // in sequence only affects when we observe the result, not concurrency.
        // Safety: every handle is awaited exactly once, so every slot is filled —
        // either from a successful result or from the panic-attribution Err branch.
        let mut out: Vec<Option<Result<(Bytes, SystemMetadata, usize), LiminalDsError>>> =
            (0..items.len()).map(|_| None).collect();

        for (i, handle) in handles.into_iter().enumerate() {
            out[i] = Some(match handle.await {
                Ok(result) => result,
                Err(e) => Err(LiminalDsError::S3(format!("batch task panicked: {e}"))),
            });
        }

        out.into_iter()
            .map(|slot| slot.expect("all result slots filled"))
            .collect()
    }

    // -- Layer accessors ------------------------------------------------------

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

    // -- Typed accessors ------------------------------------------------------

    /// Returns a name-bound Arrow accessor with the given compression.
    pub fn arrow(&self, name: &str, compression: ArrowCompression) -> ArrowAccessor<'_> {
        ArrowAccessor::new(self, name.to_string(), compression)
    }

    /// Returns a name-bound JSON accessor.
    pub fn json(&self, name: &str) -> JsonAccessor<'_> {
        JsonAccessor::new(self, name.to_string())
    }

    /// Returns a name-bound binary accessor with the given MIME type.
    pub fn binary(&self, name: &str, mime_type: &str) -> BinaryAccessor<'_> {
        BinaryAccessor::new(self, name.to_string(), mime_type.to_string())
    }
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
}
