use std::time::Instant;

use async_stream::try_stream;
use aws_sdk_s3::{
    error::SdkError, operation::get_object::GetObjectError,
    operation::list_objects_v2::ListObjectsV2Output, primitives::ByteStream, Client,
};
use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream, StreamExt};
use tracing::{debug, warn};

use liminal_ds_storage::{Storage, StorageEntry, StorageError};

const LOG_TARGET: &str = "liminal_ds::storage::s3";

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

pub struct S3Storage {
    client: Client,
    bucket: String,
    root_prefix: String,
}

impl S3Storage {
    pub async fn new(roots: &[(&str, &str)]) -> Vec<Self> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let client = Client::new(&config);
        roots
            .iter()
            .map(|(bucket, prefix)| Self::from_parts(client.clone(), bucket, prefix))
            .collect()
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
    fn test_storage(bucket: &str, prefix: &str) -> Self {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        Self::from_parts(Client::from_conf(config), bucket, prefix)
    }

    fn join_key(&self, key: &str) -> String {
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
            let full_prefix = self.join_key(prefix);
            debug!(target: LOG_TARGET, bucket = %self.bucket, %full_prefix, ?delimiter, "S3 list started");
            let mut page = self.client.list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&full_prefix)
                .set_delimiter(delimiter.map(str::to_owned))
                .send().await.map_err(|e| {
                    warn!(target: LOG_TARGET, error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 list failed");
                    StorageError::Other(e.to_string())
                })?;
            let mut count = 0usize;
            loop {
                let prefetch = if page.is_truncated().unwrap_or(false) {
                    let token = page.next_continuation_token().ok_or_else(|| {
                        let message = "S3 list response was truncated but missing next continuation token";
                        warn!(target: LOG_TARGET, "{message}");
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
                            warn!(target: LOG_TARGET, error = %e, "S3 list prefetch task failed");
                            StorageError::Other(format!("S3 list prefetch task failed: {e}"))
                        })?.map_err(|e| {
                            warn!(target: LOG_TARGET, error = %e, "S3 list failed");
                            StorageError::Other(e.to_string())
                        })?;
                    }
                    None => break,
                }
            }
            debug!(target: LOG_TARGET, bucket = %self.bucket, %full_prefix, count,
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
                .key(self.join_key(key))
                .body(ByteStream::from(data))
                .send().await.map_err(|e| {
                    warn!(target: LOG_TARGET, error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 put failed");
                    StorageError::Other(e.to_string())
                })?;
            debug!(
                target: LOG_TARGET,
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
                .key(self.join_key(key))
                .send().await.map_err(|e| {
                    warn!(target: LOG_TARGET, error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get failed");
                    match &e {
                        SdkError::ServiceError(service)
                            if matches!(service.err(), GetObjectError::NoSuchKey(_)) => StorageError::NotFound,
                        _ => StorageError::Other(e.to_string()),
                    }
                })?;
            let data = response.body.collect().await.map_err(|e| {
                warn!(target: LOG_TARGET, error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get body failed");
                StorageError::Other(e.to_string())
            })?.into_bytes();
            debug!(
                target: LOG_TARGET,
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

/// Create a remover for root-relative keys, returning relative keys that failed.
///
/// Create one callable per operation, then call it with each batch of owned keys.
/// AWS configuration is loaded lazily on the first nonempty call and the storage
/// is shared for the callable's lifetime. Empty calls do not initialize it.
/// All request batches are drained before returning the first request-level error.
#[cfg(feature = "hard-delete")]
pub fn delete_objects(
    bucket: &str,
    prefix: &str,
) -> impl Fn(Vec<String>) -> BoxFuture<'static, Result<Vec<String>, StorageError>> + Send + Sync + 'static {
    let state = std::sync::Arc::new((
        bucket.to_owned(),
        prefix.to_owned(),
        tokio::sync::OnceCell::<S3Storage>::new(),
    ));
    move |keys: Vec<String>| -> BoxFuture<'static, Result<Vec<String>, StorageError>> {
        let state = std::sync::Arc::clone(&state);
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let (bucket, prefix, storage) = &*state;
            let storage = storage
                .get_or_init(|| async {
                    let mut stores = S3Storage::new(&[(bucket, prefix)]).await;
                    stores.pop().expect("one S3 root")
                })
                .await;
            delete_objects_with_storage(storage, &keys).await
        })
    }
}

#[cfg(feature = "hard-delete")]
async fn delete_objects_with_storage(
    storage: &S3Storage,
    keys: &[String],
) -> Result<Vec<String>, StorageError> {
    use aws_sdk_s3::types::{Delete, ObjectIdentifier};

    let mut requests = futures_util::stream::iter(keys.chunks(1000).map(<[String]>::to_vec))
        .map(|batch| {
            async move {
                let objects = batch
                    .iter()
                    .map(|key| {
                        ObjectIdentifier::builder()
                            .key(storage.join_key(key))
                            .build()
                            .map_err(|error| StorageError::Other(error.to_string()))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let delete = Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()
                    .map_err(|error| StorageError::Other(error.to_string()))?;
                storage
                    .client
                    .delete_objects()
                    .bucket(&storage.bucket)
                    .delete(delete)
                    .send()
                    .await
                    .map_err(|error| StorageError::Other(error.to_string()))
            }
        })
        .buffer_unordered(16);
    let mut failures = Vec::new();
    let mut first_error = None;
    while let Some(result) = requests.next().await {
        match result {
            Ok(response) => {
                failures.extend(response.errors().iter().map(|error| {
                    storage.relative_key(error.key().unwrap_or_default())
                }));
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(failures),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_key_mapping() {
        for (prefix, joined_key, full_prefix) in [
            (
                "nested/root",
                "nested/root/file",
                "nested/root/dir/",
            ),
            ("", "file", "dir/"),
        ] {
            let storage = S3Storage::test_storage("bucket", prefix);
            assert_eq!(storage.join_key("file"), joined_key);
            assert_eq!(storage.relative_key(joined_key), "file");
            assert_eq!(storage.join_key("dir/"), full_prefix);
            assert_eq!(storage.relative_key(full_prefix), "dir/");
        }
    }
}
