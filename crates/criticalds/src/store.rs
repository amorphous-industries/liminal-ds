use std::collections::HashMap;

use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use chrono::Utc;
use uuid::Uuid;

use crate::error::CriticalDsError;
use crate::layer::Layer;
use crate::metadata::{ContentType, SystemMetadata};
use crate::object_key::{
    data_key, deletion_key, metadata_key, object_key, objects_prefix, validate_item_name,
    ParsedObjectKey,
};
use crate::timestamp::CdsTimestamp;

/// An S3-backed append-only distributed data store.
///
/// A `CriticalDS` consists of one or more `Layer`s (S3 roots). Writes always go to
/// the last layer. Reads and listings merge all layers, with last-writer-wins
/// semantics based on CDS timestamp.
pub struct CriticalDS {
    pub(crate) client: aws_sdk_s3::Client,
    layers: Vec<Layer>,
}

impl CriticalDS {
    /// Creates a new `CriticalDS` by loading AWS config from the environment.
    ///
    /// Each string in `layers` is an S3 root URL, e.g. `s3://mybucket/myprefix`.
    pub async fn new(layers: Vec<String>) -> Result<Self, CriticalDsError> {
        let config = aws_config::from_env().load().await;
        let client = aws_sdk_s3::Client::new(&config);
        Ok(Self::with_client(client, layers))
    }

    /// Creates a `CriticalDS` with a pre-built client (useful for testing).
    pub fn with_client(client: aws_sdk_s3::Client, layers: Vec<String>) -> Self {
        let layers = layers.into_iter().map(Layer::new).collect();
        CriticalDS { client, layers }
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
    ) -> Result<SystemMetadata, CriticalDsError> {
        validate_item_name(name)?;

        let id = Uuid::new_v4();

        let layer = self
            .layers
            .last()
            .ok_or_else(|| CriticalDsError::S3("no layers configured".to_string()))?;

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| CriticalDsError::S3("invalid layer root URL".to_string()))?;
        // Own the bucket string so borrows on `layer` can be reused below.
        let bucket = bucket.to_string();

        let version = CdsTimestamp::now();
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
            .map_err(|e| CriticalDsError::S3(e.to_string()))?;

        // Step 2: write metadata blob.
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&metadata_key(&id)))
            .body(ByteStream::from(metadata_bytes.clone()))
            .send()
            .await
            .map_err(|e| CriticalDsError::S3(e.to_string()))?;

        // Step 3: write object index key (commit point).
        self.client
            .put_object()
            .bucket(&bucket)
            .key(layer.full_key(&object_key(name, &version)))
            .body(ByteStream::from(metadata_bytes))
            .send()
            .await
            .map_err(|e| CriticalDsError::S3(e.to_string()))?;

        Ok(metadata)
    }

    /// Fetches an S3 object and returns its body bytes.
    ///
    /// Maps `NoSuchKey` → `CriticalDsError::ItemNotFound`; everything else
    /// maps to `CriticalDsError::S3`.
    async fn get_object_bytes(
        &self,
        bucket: &str,
        key: &str,
        name: &str,
    ) -> Result<Bytes, CriticalDsError> {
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
                    CriticalDsError::ItemNotFound {
                        name: name.to_string(),
                    }
                }
                _ => CriticalDsError::S3(e.to_string()),
            })?;

        resp.body
            .collect()
            .await
            .map(|data| data.into_bytes())
            .map_err(|e| CriticalDsError::S3(e.to_string()))
    }

    /// Retrieves a specific version of `name`, or the latest version if
    /// `version` is `None`.
    ///
    /// Returns the raw data bytes and the associated `SystemMetadata`.
    pub async fn get(
        &self,
        name: &str,
        version: Option<&CdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata), CriticalDsError> {
        if let Some(v) = version {
            // Specific version: scan all layers for objects/{name}.{version}.
            let rel_key = object_key(name, v);
            for layer in &self.layers {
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
                        let data_full_key = layer.full_key(&data_key(&metadata.id));
                        let data =
                            self.get_object_bytes(&bucket, &data_full_key, name).await?;
                        return Ok((data, metadata));
                    }
                    Err(CriticalDsError::ItemNotFound { .. }) => continue,
                    Err(e) => return Err(e),
                }
            }
            Err(CriticalDsError::ItemNotFound {
                name: name.to_string(),
            })
        } else {
            // Latest version: list all layers, collect all version/deletion keys, apply LWW.
            let prefix = objects_prefix(name);
            let mut all_entries: Vec<(CdsTimestamp, usize, ParsedObjectKey)> = Vec::new();

            for (layer_idx, layer) in self.layers.iter().enumerate() {
                let (bucket, key_prefix) = match layer.bucket_and_prefix() {
                    Some(bp) => bp,
                    None => continue,
                };
                let bucket = bucket.to_string();
                let key_prefix = key_prefix.to_string();
                let full_prefix = layer.full_key(&prefix);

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
                        .map_err(|e| CriticalDsError::S3(e.to_string()))?;

                    for obj in resp.contents() {
                        if let Some(key) = obj.key() {
                            // Strip the layer key prefix to get the relative key.
                            let rel = if key_prefix.is_empty() {
                                key.to_string()
                            } else {
                                key.strip_prefix(&format!("{key_prefix}/"))
                                    .unwrap_or(key)
                                    .to_string()
                            };
                            if let Some(parsed) = ParsedObjectKey::parse(&rel) {
                                let ts = match &parsed {
                                    ParsedObjectKey::Version { version, .. } => *version,
                                    ParsedObjectKey::Deletion { version, .. } => *version,
                                };
                                all_entries.push((ts, layer_idx, parsed));
                            }
                        }
                    }

                    if resp.is_truncated().unwrap_or(false) {
                        continuation_token =
                            resp.next_continuation_token().map(|s| s.to_string());
                    } else {
                        break;
                    }
                }
            }

            if all_entries.is_empty() {
                return Err(CriticalDsError::ItemNotFound {
                    name: name.to_string(),
                });
            }

            // Last-writer-wins: entry with the highest CdsTimestamp wins.
            let (_, layer_idx, winning) =
                all_entries.into_iter().max_by_key(|(ts, _, _)| *ts).unwrap();

            match winning {
                ParsedObjectKey::Deletion { .. } => Err(CriticalDsError::ItemNotFound {
                    name: name.to_string(),
                }),
                ParsedObjectKey::Version { version, .. } => {
                    let layer = &self.layers[layer_idx];
                    let (bucket, _) = layer
                        .bucket_and_prefix()
                        .ok_or_else(|| CriticalDsError::S3("invalid layer root URL".to_string()))?;
                    let bucket = bucket.to_string();
                    let obj_full_key = layer.full_key(&object_key(name, &version));
                    let metadata_bytes =
                        self.get_object_bytes(&bucket, &obj_full_key, name).await?;
                    let metadata: SystemMetadata = serde_json::from_slice(&metadata_bytes)?;
                    let data_full_key = layer.full_key(&data_key(&metadata.id));
                    let data = self.get_object_bytes(&bucket, &data_full_key, name).await?;
                    Ok((data, metadata))
                }
            }
        }
    }

    /// Lists all `ParsedObjectKey`s under a given relative key prefix in a single layer.
    /// Handles S3 pagination internally.
    async fn list_objects_prefix(
        &self,
        layer: &Layer,
        prefix: &str,
    ) -> Result<Vec<ParsedObjectKey>, CriticalDsError> {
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
                .map_err(|e| CriticalDsError::S3(e.to_string()))?;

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
    ) -> Result<SystemMetadata, CriticalDsError> {
        match parsed {
            ParsedObjectKey::Version { name, version } => {
                let (bucket, _) = layer
                    .bucket_and_prefix()
                    .ok_or_else(|| CriticalDsError::S3("invalid layer root URL".to_string()))?;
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
    pub async fn list(
        &self,
        prefix: Option<&str>,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        // Append "/" so "sensors" matches "sensors/temp" but not "sensorXYZ/foo".
        let s3_prefix = match prefix {
            Some(p) if !p.is_empty() => format!("objects/{p}/"),
            _ => "objects/".to_string(),
        };

        // same (name, version) can appear in multiple layers during migration; last-layer wins
        let mut map: HashMap<(String, CdsTimestamp), SystemMetadata> = HashMap::new();
        for layer in &self.layers {
            let parsed_keys = self.list_objects_prefix(layer, &s3_prefix).await?;
            for parsed in parsed_keys {
                let metadata = self.fetch_metadata_for_key(layer, &parsed).await?;
                map.insert((metadata.name.clone(), metadata.version), metadata);
            }
        }

        let mut results: Vec<SystemMetadata> = map.into_values().collect();
        results.sort_by(|a, b| a.name.cmp(&b.name).then(a.version.cmp(&b.version)));
        Ok(results)
    }

    /// Lists all versions of a specific item across all layers, ordered by
    /// CDS timestamp (oldest first).  Deletion markers are included.
    pub async fn list_versions(
        &self,
        name: &str,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        let prefix = objects_prefix(name);

        // same (name, version) can appear in multiple layers during migration; last-layer wins
        let mut map: HashMap<(String, CdsTimestamp), SystemMetadata> = HashMap::new();
        for layer in &self.layers {
            let parsed_keys = self.list_objects_prefix(layer, &prefix).await?;
            for parsed in parsed_keys {
                let metadata = self.fetch_metadata_for_key(layer, &parsed).await?;
                map.insert((metadata.name.clone(), metadata.version), metadata);
            }
        }

        let mut results: Vec<SystemMetadata> = map.into_values().collect();
        results.sort_by_key(|m| m.version);
        Ok(results)
    }

    /// Writes a deletion marker for `name` to the last layer.
    ///
    /// The marker is written as `objects/{name}.{version}.DELETED` where `version`
    /// is a freshly generated CDS timestamp. Subsequent reads and listings will
    /// treat the item as deleted.
    pub async fn delete(&self, name: &str) -> Result<(), CriticalDsError> {
        validate_item_name(name)?;

        let layer = self
            .layers
            .last()
            .ok_or_else(|| CriticalDsError::S3("no layers configured".to_string()))?;

        let (bucket, _) = layer
            .bucket_and_prefix()
            .ok_or_else(|| CriticalDsError::S3("invalid layer root URL".to_string()))?;
        let bucket = bucket.to_string();

        let version = CdsTimestamp::now();
        let del_key = deletion_key(name, &version);
        let full_key = layer.full_key(&del_key);

        self.client
            .put_object()
            .bucket(&bucket)
            .key(full_key)
            .body(ByteStream::from(Bytes::new()))
            .send()
            .await
            .map_err(|e| CriticalDsError::S3(e.to_string()))?;

        Ok(())
    }
}
