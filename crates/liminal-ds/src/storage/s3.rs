use std::time::Instant;

use async_stream::try_stream;
use aws_sdk_s3::{
    error::SdkError, operation::get_object::GetObjectError,
    operation::list_objects_v2::ListObjectsV2Output, primitives::ByteStream, Client,
};
use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream, StreamExt};
use tracing::{debug, warn};

use super::{Storage, StorageEntry, StorageError};
use crate::layer::Layer;

/// Cancels a pending page request when its stream is dropped.
struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    async fn await_result(mut self) -> Result<T, tokio::task::JoinError> {
        let result = self.0.as_mut().expect("pending page task").await;
        self.0.take();
        result
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub(crate) struct S3Storage {
    client: Client,
    bucket: String,
    root_prefix: String,
}

impl S3Storage {
    pub(crate) async fn new(layers: &[Layer]) -> Result<Vec<Self>, StorageError> {
        // Reject every malformed root before consulting the environment.
        let roots: Vec<_> = layers
            .iter()
            .map(Self::parse_root)
            .collect::<Result<_, _>>()?;
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let client = Client::new(&config);
        Ok(roots
            .into_iter()
            .map(|(bucket, prefix)| Self::from_parts(client.clone(), bucket, prefix))
            .collect())
    }

    fn parse_root(layer: &Layer) -> Result<(&str, &str), StorageError> {
        layer
            .bucket_and_prefix()
            .ok_or_else(|| StorageError::Other(format!("invalid S3 root: {}", layer.root)))
    }

    fn from_parts(client: Client, bucket: &str, prefix: &str) -> Self {
        Self {
            client,
            bucket: bucket.to_owned(),
            root_prefix: if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(layer: &Layer) -> Self {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        let (bucket, prefix) = Self::parse_root(layer).expect("valid test root");
        Self::from_parts(Client::from_conf(config), bucket, prefix)
    }

    fn full_key(&self, key: &str) -> String {
        format!("{}{key}", self.root_prefix)
    }

    fn relative_key(&self, key: &str) -> String {
        key.strip_prefix(&self.root_prefix)
            .unwrap_or(key)
            .to_owned()
    }

    fn pages<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'static str>,
    ) -> BoxStream<'a, Result<ListObjectsV2Output, StorageError>> {
        Box::pin(try_stream! {
            let started = Instant::now();
            let full_prefix = self.full_key(prefix);
            debug!(bucket = %self.bucket, %full_prefix, ?delimiter, "S3 list started");
            let mut page = self.client.list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&full_prefix)
                .set_delimiter(delimiter.map(str::to_owned))
                .send().await.map_err(|e| {
                    warn!(error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 list failed");
                    StorageError::Other(e.to_string())
                })?;
            let mut count = 0usize;
            loop {
                let prefetch = if page.is_truncated().unwrap_or(false) {
                    let token = page.next_continuation_token().ok_or_else(|| {
                        let message = "S3 list response was truncated but missing next continuation token";
                        warn!("{message}");
                        StorageError::Other(message.to_owned())
                    })?.to_owned();
                    let client = self.client.clone();
                    let bucket = self.bucket.clone();
                    let prefix = full_prefix.clone();
                    Some(AbortOnDrop(Some(tokio::spawn(async move {
                        client.list_objects_v2()
                            .bucket(bucket)
                            .prefix(prefix)
                            .set_delimiter(delimiter.map(str::to_owned))
                            .continuation_token(token)
                            .send().await
                    }))))
                } else {
                    None
                };

                count += page.contents().len() + page.common_prefixes().len();
                yield page;
                match prefetch {
                    Some(task) => {
                        page = task.await_result().await.map_err(|e| {
                            warn!(error = %e, "S3 list prefetch task failed");
                            StorageError::Other(format!("S3 list prefetch task failed: {e}"))
                        })?.map_err(|e| {
                            warn!(error = %e, "S3 list failed");
                            StorageError::Other(e.to_string())
                        })?;
                    }
                    None => break,
                }
            }
            debug!(bucket = %self.bucket, %full_prefix, count,
                elapsed_ms = started.elapsed().as_millis() as u64, "S3 list completed");
        })
    }
}

impl Storage for S3Storage {
    fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let started = Instant::now();
            self.client.put_object()
                .bucket(&self.bucket)
                .key(self.full_key(key))
                .body(ByteStream::from(data))
                .send().await.map_err(|e| {
                    warn!(error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 put failed");
                    StorageError::Other(e.to_string())
                })?;
            debug!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                "S3 put completed"
            );
            Ok(())
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
        Box::pin(async move {
            let started = Instant::now();
            let response = self.client.get_object()
                .bucket(&self.bucket)
                .key(self.full_key(key))
                .send().await.map_err(|e| {
                    warn!(error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get failed");
                    match &e {
                        SdkError::ServiceError(service)
                            if matches!(service.err(), GetObjectError::NoSuchKey(_)) => StorageError::NotFound,
                        _ => StorageError::Other(e.to_string()),
                    }
                })?;
            let data = response.body.collect().await.map_err(|e| {
                warn!(error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get body failed");
                StorageError::Other(e.to_string())
            })?.into_bytes();
            debug!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                "S3 get completed"
            );
            Ok(data)
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxStream<'a, Result<String, StorageError>> {
        Box::pin(try_stream! {
            let mut pages = self.pages(prefix, None);
            while let Some(page) = pages.next().await {
                let page = page?;
                for object in page.contents() {
                    if let Some(key) = object.key() {
                        yield self.relative_key(key);
                    }
                }
            }
        })
    }

    fn list_delimited<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
        Box::pin(try_stream! {
            let mut pages = self.pages(prefix, Some("/"));
            while let Some(page) = pages.next().await {
                let page = page?;
                let mut entries: Vec<StorageEntry> = page.contents().iter()
                    .filter_map(|object| object.key())
                    .map(|key| StorageEntry::Key(self.relative_key(key)))
                    .collect();
                entries.extend(page.common_prefixes().iter()
                    .filter_map(|common| common.prefix())
                    .map(|prefix| StorageEntry::Prefix(self.relative_key(prefix))));
                entries.sort_by(|a, b| {
                    let (StorageEntry::Key(a) | StorageEntry::Prefix(a)) = a;
                    let (StorageEntry::Key(b) | StorageEntry::Prefix(b)) = b;
                    a.as_bytes().cmp(b.as_bytes())
                });
                for entry in entries {
                    yield entry;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_key_mapping() {
        for (root, full_key, full_prefix) in [
            (
                "s3://bucket/nested/root",
                "nested/root/file",
                "nested/root/dir/",
            ),
            ("s3://bucket", "file", "dir/"),
        ] {
            let storage = S3Storage::for_test(&Layer::new(root));
            assert_eq!(storage.full_key("file"), full_key);
            assert_eq!(storage.relative_key(full_key), "file");
            assert_eq!(storage.full_key("dir/"), full_prefix);
            assert_eq!(storage.relative_key(full_prefix), "dir/");
        }
    }
}
