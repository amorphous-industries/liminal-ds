//! Backend-neutral storage of bytes under relative keys.

pub(crate) mod local;
pub(crate) mod s3;

use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream};

#[derive(Debug, thiserror::Error)]
pub(crate) enum StorageError {
    #[error("key not found")]
    NotFound,
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StorageEntry {
    Key(String),
    Prefix(String),
}

/// Keys and prefixes are relative to the backend root.
/// Listings cover all pages in byte order.
pub(crate) trait Storage: Send + Sync {
    /// Writes bytes, replacing any existing object at the key.
    fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Reads bytes, returning `NotFound` for a missing object.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>>;
    /// Streams every key starting with the prefix.
    fn list<'a>(&'a self, prefix: &'a str) -> BoxStream<'a, Result<String, StorageError>>;
    /// Streams keys and common prefixes using `/` as the delimiter.
    /// Common prefixes end in `/`.
    fn list_delimited<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxStream<'a, Result<StorageEntry, StorageError>>;
}
