use std::{
    ops::Range,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use async_stream::try_stream;
use aws_sdk_s3::{
    error::ProvideErrorMetadata,
    error::SdkError,
    operation::list_objects_v2::ListObjectsV2Output,
    primitives::{AggregatedBytes, ByteStream, DateTime, DateTimeFormat},
    types::{CompletedMultipartUpload, CompletedPart, Tag, Tagging},
    Client,
};
use bytes::{Buf, Bytes};
use futures_util::{future::BoxFuture, stream::BoxStream, StreamExt};
use tracing::{debug, warn};

use liminal_ds_storage::{ServiceTime, Storage, StorageEntry, StorageError, StorageObject};

const LOG_TARGET: &str = "liminal_ds::storage::s3";
const MIN_PART: u64 = 5 * 1024 * 1024;
const COMPOSE_READ_AHEAD: usize = 8;
const MAX_PART: u64 = 5 * 1024 * 1024 * 1024;
const MAX_PARTS: usize = 10_000;

#[derive(Debug)]
struct ServiceDate(Arc<Mutex<Option<String>>>);

impl aws_sdk_s3::config::Intercept for ServiceDate {
    fn name(&self) -> &'static str {
        "ServiceDate"
    }

    fn read_before_deserialization(
        &self,
        context: &aws_sdk_s3::config::interceptors::BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &aws_sdk_s3::config::RuntimeComponents,
        _cfg: &mut aws_sdk_s3::config::ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        *self.0.lock().expect("service date lock") =
            context.response().headers().get("date").map(str::to_owned);
        Ok(())
    }
}

fn s3_error<E>(error: SdkError<E>) -> StorageError
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
{
    if error
        .as_service_error()
        .is_some_and(|e| matches!(e.code(), Some("NoSuchKey" | "NotFound" | "NoSuchObject")))
    {
        StorageError::NotFound
    } else {
        StorageError::Other(error.to_string())
    }
}

/// Encode the entire bucket/key path, preserving only path separators and
/// RFC 3986 unreserved bytes. In particular, `%`, `?` and `#` are literal keys.
fn copy_source(bucket: &str, key: &str) -> String {
    let mut encoded = String::new();
    for byte in format!("{bucket}/{key}").bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                encoded.push(char::from(byte));
            }
            _ => {
                use std::fmt::Write;
                write!(encoded, "%{byte:02X}").expect("write to string");
            }
        }
    }
    encoded
}

fn next_part(parts: &[CompletedPart]) -> Result<i32, StorageError> {
    if parts.len() >= MAX_PARTS {
        return Err(StorageError::Other("S3 compose exceeds 10000 parts".into()));
    }
    Ok(parts.len() as i32 + 1)
}

fn fill_part(buffer: &mut Vec<u8>, data: &mut impl Buf) {
    while data.has_remaining() && buffer.len() < MIN_PART as usize {
        let chunk = data.chunk();
        let count = chunk.len().min(MIN_PART as usize - buffer.len());
        buffer.extend_from_slice(&chunk[..count]);
        data.advance(count);
    }
}

enum ComposeSource {
    Small(AggregatedBytes),
    Large(StorageObject),
}

/// Cancels a spawned request when its owner is dropped.
struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    async fn await_result(mut self) -> Result<T, tokio::task::JoinError> {
        let result = self.0.as_mut().expect("pending task").await;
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

    async fn read_range(
        &self,
        key: &str,
        range: Range<u64>,
        source_etag: Option<&str>,
    ) -> Result<AggregatedBytes, StorageError> {
        let response = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.join_key(key))
            .range(format!("bytes={}-{}", range.start, range.end - 1))
            .set_if_match(source_etag.map(str::to_owned))
            .send()
            .await
            .map_err(s3_error)?;
        let expected = range.end - range.start;
        // S3 may truncate a range at EOF; never return a silently short read.
        let expected_prefix = format!("bytes {}-{}/", range.start, range.end - 1);
        if !response
            .content_range()
            .is_some_and(|value| value.starts_with(&expected_prefix))
            || response
                .content_length()
                .and_then(|n| u64::try_from(n).ok())
                != Some(expected)
        {
            return Err(StorageError::Other(
                "S3 returned an inexact byte range".into(),
            ));
        }
        let data = response
            .body
            .collect()
            .await
            .map_err(|e| StorageError::Other(e.to_string()))?;
        if data.remaining() as u64 != expected {
            return Err(StorageError::Other(
                "S3 returned an inexact byte range body".into(),
            ));
        }
        Ok(data)
    }

    fn prefetch_small_source(
        &self,
        source: &StorageObject,
    ) -> AbortOnDrop<Result<AggregatedBytes, StorageError>> {
        let request = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.join_key(&source.key));
        let size = source.size;
        AbortOnDrop(Some(tokio::spawn(async move {
            let size_changed = || StorageError::Other("S3 compose source size changed".into());
            let response = request.send().await.map_err(s3_error)?;
            if response.content_length().and_then(|n| u64::try_from(n).ok()) != Some(size) {
                return Err(size_changed());
            }
            let data = response
                .body
                .collect()
                .await
                .map_err(|e| StorageError::Other(e.to_string()))?;
            if data.remaining() as u64 != size {
                return Err(size_changed());
            }
            Ok(data)
        })))
    }

    async fn multipart_id(
        &self,
        dest: &str,
        id: &mut Option<String>,
    ) -> Result<String, StorageError> {
        if let Some(id) = id {
            return Ok(id.clone());
        }
        let response = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(self.join_key(dest))
            .send()
            .await
            .map_err(|e| StorageError::Other(e.to_string()))?;
        let upload_id = response
            .upload_id()
            .ok_or_else(|| {
                StorageError::Other("S3 create multipart upload omitted upload ID".into())
            })?
            .to_owned();
        *id = Some(upload_id.clone());
        Ok(upload_id)
    }

    async fn upload_buffer(
        &self,
        dest: &str,
        id: &mut Option<String>,
        parts: &mut Vec<CompletedPart>,
        buffer: Vec<u8>,
    ) -> Result<(), StorageError> {
        let number = next_part(parts)?;
        let upload_id = self.multipart_id(dest, id).await?;
        let response = self
            .client
            .upload_part()
            .bucket(&self.bucket)
            .key(self.join_key(dest))
            .upload_id(upload_id)
            .part_number(number)
            .body(ByteStream::from(buffer))
            .send()
            .await
            .map_err(|e| StorageError::Other(e.to_string()))?;
        let etag = response
            .e_tag()
            .ok_or_else(|| StorageError::Other("S3 upload part omitted ETag".into()))?;
        parts.push(
            CompletedPart::builder()
                .part_number(number)
                .e_tag(etag)
                .build(),
        );
        Ok(())
    }

    fn pages<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'static str>,
        start_after: Option<&'a str>,
    ) -> BoxStream<'a, Result<ListObjectsV2Output, StorageError>> {
        Box::pin(try_stream! {
            let started = Instant::now();
            let full_prefix = self.join_key(prefix);
            debug!(target: LOG_TARGET, bucket = %self.bucket, %full_prefix, ?delimiter, "S3 list started");
            let mut page = self.client.list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&full_prefix)
                .set_delimiter(delimiter.map(str::to_owned))
                .set_start_after(start_after.map(|key| self.join_key(key)))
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
    fn service_time(&self) -> BoxFuture<'_, Result<Option<ServiceTime>, StorageError>> {
        Box::pin(async move {
            // Capture the raw header before deserialization, including error responses.
            let date = Arc::new(Mutex::new(None));
            let result = self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(self.join_key("objects/"))
                .customize()
                .interceptor(ServiceDate(Arc::clone(&date)))
                .send()
                .await;
            let date = date.lock().expect("service date lock").take().ok_or_else(|| {
                let reason = match result {
                    Err(error) => format!("S3 service time unavailable: {error}; no Date header"),
                    Ok(_) => "S3 service time response omitted Date header".to_owned(),
                };
                StorageError::Other(reason)
            })?;
            let time = DateTime::from_str(&date, DateTimeFormat::HttpDate)
                .map_err(|error| StorageError::Other(format!("invalid S3 Date header: {error}")))?;
            let time = SystemTime::try_from(time)
                .map_err(|error| StorageError::Other(format!("invalid S3 service time: {error}")))?;
            Ok(Some(ServiceTime {
                time,
                resolution: Duration::from_secs(1),
            }))
        })
    }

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
                    let error = s3_error(e);
                    if matches!(&error, StorageError::NotFound) {
                        debug!(target: LOG_TARGET, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get missing key");
                    } else {
                        warn!(target: LOG_TARGET, error = %error, elapsed_ms = started.elapsed().as_millis() as u64, "S3 get failed");
                    }
                    error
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

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StorageError>> {
        Box::pin(async move {
            if range.start > range.end {
                return Err(StorageError::Other("invalid byte range".into()));
            }
            if range.is_empty() {
                return Ok(Bytes::new());
            }
            Ok(self.read_range(key, range, None).await?.into_bytes())
        })
    }

    fn compose<'a>(
        &'a self,
        dest: &'a str,
        sources: BoxStream<'a, Result<StorageObject, StorageError>>,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let mut upload_id = None;
            let result = async {
                let mut sources = sources
                    .map(|source| {
                        // Spawn as the slot is filled, even if assembly stops polling
                        // the stream to upload or copy a part.
                        let read = source
                            .as_ref()
                            .ok()
                            .filter(|source| source.size < MIN_PART)
                            .map(|source| self.prefetch_small_source(source));
                        async move {
                            if let Some(read) = read {
                                let data = read
                                    .await_result()
                                    .await
                                    .map_err(|e| StorageError::Other(e.to_string()))??;
                                Ok(ComposeSource::Small(data))
                            } else {
                                source.map(ComposeSource::Large)
                            }
                        }
                    })
                    .buffered(COMPOSE_READ_AHEAD);
                let mut parts = Vec::new();
                let mut buffer = Vec::with_capacity(MIN_PART as usize);
                while let Some(source) = sources.next().await {
                    let source = match source? {
                        ComposeSource::Large(source) => source,
                        ComposeSource::Small(mut data) => {
                            fill_part(&mut buffer, &mut data);
                            if buffer.len() as u64 == MIN_PART {
                                self.upload_buffer(
                                    dest,
                                    &mut upload_id,
                                    &mut parts,
                                    std::mem::take(&mut buffer),
                                )
                                .await?;
                                buffer = Vec::with_capacity(MIN_PART as usize);
                                fill_part(&mut buffer, &mut data);
                            }
                            continue;
                        }
                    };
                    let head = self.client.head_object()
                        .bucket(&self.bucket)
                        .key(self.join_key(&source.key))
                        .send().await.map_err(|error| {
                            // HEAD may omit the service code for a missing object.
                            if error.raw_response().is_some_and(|r| r.status().as_u16() == 404)
                                && error.as_service_error().and_then(|e| e.code()).is_none()
                            {
                                StorageError::NotFound
                            } else {
                                s3_error(error)
                            }
                        })?;
                    if head.content_length().and_then(|n| u64::try_from(n).ok())
                        != Some(source.size)
                    {
                        return Err(StorageError::Other("S3 compose source size changed".into()));
                    }
                    let source_etag = head.e_tag().ok_or_else(|| {
                        StorageError::Other("S3 compose source omitted ETag".into())
                    })?;
                    let mut offset = 0;
                    while offset < source.size {
                        let remaining = source.size - offset;
                        if buffer.is_empty() && remaining >= MIN_PART {
                            let number = next_part(&parts)?;
                            let id = self.multipart_id(dest, &mut upload_id).await?;
                            let length = if remaining <= MAX_PART {
                                remaining
                            } else {
                                MAX_PART.min(remaining - MIN_PART)
                            };
                            let response = self
                                .client
                                .upload_part_copy()
                                .bucket(&self.bucket)
                                .key(self.join_key(dest))
                                .upload_id(id)
                                .part_number(number)
                                .copy_source(copy_source(&self.bucket, &self.join_key(&source.key)))
                                .copy_source_if_match(source_etag)
                                .copy_source_range(format!(
                                    "bytes={}-{}",
                                    offset,
                                    offset + length - 1
                                ))
                                .send()
                                .await
                                .map_err(s3_error)?;
                            let etag = response
                                .copy_part_result()
                                .and_then(|part| part.e_tag())
                                .ok_or_else(|| {
                                    StorageError::Other("S3 copy part omitted ETag".into())
                                })?;
                            parts.push(
                                CompletedPart::builder()
                                    .part_number(number)
                                    .e_tag(etag)
                                    .build(),
                            );
                            offset += length;
                        } else {
                            let length = remaining.min(MIN_PART - buffer.len() as u64);
                            {
                                let mut data = self
                                    .read_range(
                                        &source.key,
                                        offset..offset + length,
                                        Some(source_etag),
                                    )
                                    .await?;
                                fill_part(&mut buffer, &mut data);
                            }
                            offset += length;
                            if buffer.len() as u64 == MIN_PART {
                                self.upload_buffer(
                                    dest,
                                    &mut upload_id,
                                    &mut parts,
                                    std::mem::take(&mut buffer),
                                )
                                .await?;
                                buffer = Vec::with_capacity(MIN_PART as usize);
                            }
                        }
                    }
                }
                if upload_id.is_none() {
                    // Includes an empty stream and any number of empty sources.
                    return self.put(dest, Bytes::from(buffer)).await;
                }
                if !buffer.is_empty() {
                    self.upload_buffer(dest, &mut upload_id, &mut parts, buffer)
                        .await?;
                }
                self.client
                    .complete_multipart_upload()
                    .bucket(&self.bucket)
                    .key(self.join_key(dest))
                    .upload_id(upload_id.as_deref().expect("multipart upload started"))
                    .multipart_upload(
                        CompletedMultipartUpload::builder()
                            .set_parts(Some(parts))
                            .build(),
                    )
                    .send()
                    .await
                    .map_err(|e| StorageError::Other(e.to_string()))?;
                Ok(())
            }
            .await;
            if result.is_err() {
                if let Some(id) = upload_id {
                    if let Err(error) = self
                        .client
                        .abort_multipart_upload()
                        .bucket(&self.bucket)
                        .key(self.join_key(dest))
                        .upload_id(id)
                        .send()
                        .await
                    {
                        warn!(target: LOG_TARGET, %error, "S3 compose abort failed");
                    }
                }
            }
            result
        })
    }

    fn tag_disposable<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let tag = Tag::builder()
                .key("lds-staging")
                .value("committed")
                .build()
                .map_err(|e| StorageError::Other(e.to_string()))?;
            let tagging = Tagging::builder()
                .tag_set(tag)
                .build()
                .map_err(|e| StorageError::Other(e.to_string()))?;
            self.client
                .put_object_tagging()
                .bucket(&self.bucket)
                .key(self.join_key(key))
                .tagging(tagging)
                .send()
                .await
                .map_err(s3_error)?;
            Ok(())
        })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxStream<'a, Result<StorageObject, StorageError>> {
        Box::pin(try_stream! {
            let mut pages = self.pages(prefix, None, start_after);
            while let Some(page) = pages.next().await {
                let page = page?;
                for object in page.contents() {
                    if let Some(key) = object.key() {
                        let size = object.size().and_then(|n| u64::try_from(n).ok())
                            .ok_or_else(|| StorageError::Other("S3 listing has missing or negative size".into()))?;
                        yield StorageObject { key: self.relative_key(key), size };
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
            let mut pages = self.pages(prefix, Some("/"), None);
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
