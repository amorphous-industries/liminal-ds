use arrow::array::RecordBatch;
use bytes::Bytes;

use crate::{ArrowCompression, ContentType, LdsTimestamp, LiminalDS, LiminalDsError, SystemMetadata};

/// A name-bound accessor for Arrow (Feather v2) data.
///
/// All `put` calls pin `ContentType::Arrow` and all `get` calls verify that
/// the stored content type is Arrow, returning `UnsupportedContentType` otherwise.
pub struct ArrowAccessor<'a> {
    store: &'a LiminalDS,
    name: String,
    compression: ArrowCompression,
}

impl<'a> ArrowAccessor<'a> {
    pub(crate) fn new(store: &'a LiminalDS, name: String, compression: ArrowCompression) -> Self {
        Self {
            store,
            name,
            compression,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn compression(&self) -> ArrowCompression {
        self.compression
    }

    pub async fn put(
        &self,
        batch: &RecordBatch,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        self.store
            .put_arrow(&self.name, batch, self.compression, user_metadata)
            .await
    }

    pub async fn get(
        &self,
        version: Option<&LdsTimestamp>,
    ) -> Result<(RecordBatch, SystemMetadata, usize), LiminalDsError> {
        self.store.get_arrow(&self.name, version).await
    }

    pub async fn list_versions(&self) -> Result<Vec<(SystemMetadata, usize)>, LiminalDsError> {
        self.store.list_versions(&self.name).await
    }

    pub async fn delete(&self) -> Result<(), LiminalDsError> {
        self.store.delete(&self.name).await
    }
}

/// A name-bound accessor for JSON data.
///
/// `put` serializes a `serde_json::Value` to bytes; `get` deserializes and
/// verifies the stored content type is JSON.
pub struct JsonAccessor<'a> {
    store: &'a LiminalDS,
    name: String,
}

impl<'a> JsonAccessor<'a> {
    pub(crate) fn new(store: &'a LiminalDS, name: String) -> Self {
        Self { store, name }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn put(
        &self,
        data: &serde_json::Value,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let bytes = serde_json::to_vec(data)?;
        self.store
            .put(&self.name, Bytes::from(bytes), ContentType::Json, user_metadata)
            .await
    }

    pub async fn get(
        &self,
        version: Option<&LdsTimestamp>,
    ) -> Result<(serde_json::Value, SystemMetadata, usize), LiminalDsError> {
        let (data, meta, layer_idx) = self.store.get(&self.name, version).await?;
        match &meta.content_type {
            ContentType::Json => {}
            other => {
                return Err(LiminalDsError::UnsupportedContentType {
                    content_type: format!("expected json, got {:?}", other),
                })
            }
        }
        let value: serde_json::Value = serde_json::from_slice(&data)?;
        Ok((value, meta, layer_idx))
    }

    pub async fn list_versions(&self) -> Result<Vec<(SystemMetadata, usize)>, LiminalDsError> {
        self.store.list_versions(&self.name).await
    }

    pub async fn delete(&self) -> Result<(), LiminalDsError> {
        self.store.delete(&self.name).await
    }
}

/// A name-bound accessor for binary data.
///
/// Pins `ContentType::Binary` with a fixed MIME type. `get` verifies the
/// stored content type is binary.
pub struct BinaryAccessor<'a> {
    store: &'a LiminalDS,
    name: String,
    mime_type: String,
}

impl<'a> BinaryAccessor<'a> {
    pub(crate) fn new(store: &'a LiminalDS, name: String, mime_type: String) -> Self {
        Self {
            store,
            name,
            mime_type,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn mime_type(&self) -> &str {
        &self.mime_type
    }

    pub async fn put(
        &self,
        data: Bytes,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, LiminalDsError> {
        let ct = ContentType::Binary {
            mime_type: self.mime_type.clone(),
        };
        self.store
            .put(&self.name, data, ct, user_metadata)
            .await
    }

    pub async fn get(
        &self,
        version: Option<&LdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata, usize), LiminalDsError> {
        let (data, meta, layer_idx) = self.store.get(&self.name, version).await?;
        match &meta.content_type {
            ContentType::Binary { mime_type } if *mime_type == self.mime_type => {}
            other => {
                return Err(LiminalDsError::UnsupportedContentType {
                    content_type: format!(
                        "expected binary with mime_type {:?}, got {:?}",
                        self.mime_type, other
                    ),
                })
            }
        }
        Ok((data, meta, layer_idx))
    }

    pub async fn list_versions(&self) -> Result<Vec<(SystemMetadata, usize)>, LiminalDsError> {
        self.store.list_versions(&self.name).await
    }

    pub async fn delete(&self) -> Result<(), LiminalDsError> {
        self.store.delete(&self.name).await
    }
}
