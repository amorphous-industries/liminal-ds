use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use chrono::Utc;
use uuid::Uuid;

use crate::error::CriticalDsError;
use crate::layer::Layer;
use crate::metadata::{ContentType, SystemMetadata};
use crate::object_key::{data_key, metadata_key, object_key, validate_item_name};
use crate::timestamp::CdsTimestamp;

/// An S3-backed append-only distributed data store.
///
/// A store consists of one or more `Layer`s (S3 roots). Writes always go to
/// the last layer. Reads and listings merge all layers, with last-writer-wins
/// semantics based on CDS timestamp.
pub struct Store {
    pub(crate) client: aws_sdk_s3::Client,
    layers: Vec<Layer>,
}

impl Store {
    /// Creates a new `Store` by loading AWS config from the environment.
    ///
    /// Each string in `layers` is an S3 root URL, e.g. `s3://mybucket/myprefix`.
    pub async fn new(layers: Vec<String>) -> Result<Self, CriticalDsError> {
        let config = aws_config::from_env().load().await;
        let client = aws_sdk_s3::Client::new(&config);
        Ok(Self::with_client(client, layers))
    }

    /// Creates a `Store` with a pre-built client (useful for testing).
    pub fn with_client(client: aws_sdk_s3::Client, layers: Vec<String>) -> Self {
        let layers = layers.into_iter().map(Layer::new).collect();
        Store { client, layers }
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

    /// Retrieves a specific version of `name`, or the latest version if
    /// `version` is `None`.
    ///
    /// Returns the raw data bytes and the associated `SystemMetadata`.
    pub async fn get(
        &self,
        name: &str,
        version: Option<&CdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata), CriticalDsError> {
        todo!()
    }

    /// Lists item metadata across all layers, optionally filtered by name prefix.
    ///
    /// If `latest_only` is true, only the most recent non-deleted version of
    /// each item is returned.
    pub async fn list(
        &self,
        prefix: Option<&str>,
        latest_only: bool,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        todo!()
    }

    /// Lists all versions of a specific item across all layers, ordered by
    /// CDS timestamp (oldest first).
    pub async fn list_versions(
        &self,
        name: &str,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        todo!()
    }

    /// Writes a deletion marker for the latest version of `name`.
    ///
    /// Returns the `SystemMetadata` of the version that was marked deleted.
    pub async fn delete(&self, name: &str) -> Result<SystemMetadata, CriticalDsError> {
        todo!()
    }
}
