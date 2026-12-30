//! Backend-neutral storage of bytes under relative keys.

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
    Key(String),
    Prefix(String),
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
///   its complete new contents, never a partial write. When `put` returns, the
///   object survives a crash.
/// - **Read-after-write consistency.** Once `put` returns, every later `get` and
///   listing, from any process, sees the object.
/// - **Ordered, streamed listings.** Listings use string-prefix matching and
///   yield entries in strictly increasing byte order, across all pages, as a
///   stream. Callers consume them a page at a time and never collect them.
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
    /// Writes bytes atomically and durably, replacing any existing object at the key.
    fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Reads bytes, returning `NotFound` for a missing object.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>>;
    /// Streams every key starting with the prefix, in byte order.
    fn list<'a>(&'a self, prefix: &'a str) -> BoxStream<'a, Result<String, StorageError>>;
    /// Streams keys and common prefixes using `/` as the delimiter, merged in
    /// byte order. Common prefixes end in `/`. Each is reported once, and only
    /// while some key lies under it.
    fn list_delimited<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxStream<'a, Result<StorageEntry, StorageError>>;
}
