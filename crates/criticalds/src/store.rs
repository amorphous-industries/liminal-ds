use bytes::Bytes;

use crate::error::CriticalDsError;
use crate::layer::Layer;
use crate::metadata::{ContentType, SystemMetadata};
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
    pub fn with_client(client: aws_sdk_s3::Client, layers: Vec<String>) -> Self {
        let layers = layers.into_iter().map(Layer::new).collect();
        Store { client, layers }
    }

    pub async fn put(
        &self,
        name: &str,
        data: Bytes,
        content_type: ContentType,
        user_metadata: serde_json::Value,
    ) -> Result<SystemMetadata, CriticalDsError> {
        todo!()
    }

    pub async fn get(
        &self,
        name: &str,
        version: Option<&CdsTimestamp>,
    ) -> Result<(Bytes, SystemMetadata), CriticalDsError> {
        todo!()
    }

    pub async fn list(
        &self,
        prefix: Option<&str>,
        latest_only: bool,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        todo!()
    }

    pub async fn list_versions(
        &self,
        name: &str,
    ) -> Result<Vec<SystemMetadata>, CriticalDsError> {
        todo!()
    }

    pub async fn delete(&self, name: &str) -> Result<SystemMetadata, CriticalDsError> {
        todo!()
    }
}
