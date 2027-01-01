//! Backend-neutral storage of bytes under relative keys.

use std::ops::Range;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream};

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("key not found")]
    NotFound,
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageEntry {
    Key(StorageObject),
    Prefix(String),
}

/// A root-relative object and its size in bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageObject {
    pub key: String,
    pub size: u64,
}

/// The service clock's reading when it answered, in `[time, time + resolution)`.
#[derive(Debug, Clone, Copy)]
pub struct ServiceTime {
    pub time: SystemTime,
    pub resolution: Duration,
}

/// Cloud object storage, as the store relies on it.
///
/// Every backend presents the semantics of a cloud object store such as S3,
/// whatever its medium. The store depends on exactly these guarantees. A backend
/// that stores objects some other way (the local filesystem, for example) does
/// whatever it must internally to provide them.
///
/// - **Flat, opaque keys.** Keys are UTF-8 strings relative to the backend root.
///   There are no directories: `/` means something only to `list_delimited`,
///   and a prefix exists only while some key starts with it. The backend never
///   rewrites a key. A key it can't store is an error.
/// - **Atomic, durable writes.** A reader sees an object's previous contents or
///   its complete new contents, never a partial write. When `put` or `compose`
///   returns, the object survives a crash.
/// - **Read-after-write consistency.** Once `put` or `compose` returns, every
///   later `get` and listing, from any process, sees the object.
/// - **Ordered, streamed listings.** Listings use string-prefix matching and
///   yield entries in strictly increasing byte order, across all pages, as a
///   stream. Both `list` and `list_delimited` include each object's byte size.
///   With `start_after`, `list` yields only keys strictly after that key bytewise,
///   still under the prefix.
///   Callers consume listings a page at a time and never collect them.
/// - **Exact ranged reads.** `get_range` returns exactly the half-open byte
///   range requested; an end beyond the object is `Other`, never a short read.
///   Empty ranges return empty bytes without I/O; missing objects are `NotFound`.
/// - **Streaming composition.** `compose` consumes sources in stream order,
///   without collecting them, and atomically and durably writes their concatenation.
///   A missing source is `NotFound`; no sources writes an empty object.
/// - **Disposable objects.** `tag_disposable` marks an existing object as safe
///   for operator cleanup rules. Backends without tags may make this a no-op.
/// - **Service clock.** `service_time` reports the backend service's absolute
///   clock reading and its resolution. `Ok(None)` means the backend uses the
///   local clock, so there is nothing to compare. Failure to obtain a service
///   reading is an error, not `None`.
/// - **Concurrent access.** Several processes may read and write one root at
///   the same time, with these guarantees intact. Concurrent `put`s to one key
///   leave one of the written values.
///
/// Cloud backends hold at most a page of entries at a time. The local backend,
/// meant for development and modest stores, may read and sort a directory in
/// memory to produce the same ordered stream.
///
/// There is no delete: physical deletion lives outside the store.
pub trait Storage: Send + Sync {
    /// Reports the service's clock, or `None` when it is the local clock.
    fn service_time(&self) -> BoxFuture<'_, Result<Option<ServiceTime>, StorageError>>;

    /// Writes bytes atomically and durably, replacing any existing object at the key.
    fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Reads bytes, returning `NotFound` for a missing object.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>>;
    /// Reads exactly `[range.start, range.end)`; empty ranges require no I/O.
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StorageError>>;
    /// Atomically writes the concatenation of streamed sources in their given order.
    fn compose<'a>(
        &'a self,
        dest: &'a str,
        sources: BoxStream<'a, Result<StorageObject, StorageError>>,
    ) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Marks an existing object for cleanup rules; may be a no-op.
    fn tag_disposable<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Streams keys and sizes under the prefix, strictly after `start_after` if given.
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
    ) -> BoxStream<'a, Result<StorageObject, StorageError>>;
    /// Streams keys with byte sizes and common prefixes using `/` as the delimiter,
    /// merged in byte order. Common prefixes end in `/`. Each is reported once,
    /// and only while some key lies under it.
    fn list_delimited<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxStream<'a, Result<StorageEntry, StorageError>>;
}
