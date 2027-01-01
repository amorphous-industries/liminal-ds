# Local filesystem storage backend

`liminal-ds-local-backend` implements `Storage` from `liminal-ds-storage`,
imported as `liminal_ds_local_backend`. See the
[root instructions](../../AGENTS.md) for repository-wide concepts and workflow.

## API and boundaries

`src/lib.rs` defines `LocalStorage`, mapping root-relative keys to files beneath
its root. Reject keys with empty, `.` or `..` segments or NUL. Missing files
map to `StorageError::NotFound`; other I/O failures include path context.
The core store owns LDS semantics and data → metadata → index commit ordering;
physical deletion is orchestrated by `liminal-ds-deleter` through this backend's
feature-gated free functions.

`service_time` returns `Ok(None)` without filesystem or network I/O: this
backend uses the local clock, so there is no separate service clock to compare.

## Durability and listings

- `put` and `compose` share one atomic-write implementation: write to a unique
  temporary file beneath `{root}/.tmp/`, fsync the file, then atomically rename
  it to the final key path. Failed or cancelled writes clean up staging files.
  `compose` consumes source objects as a stream in supplied order, copying one
  file at a time with bounded memory; it never collects sources or their bytes.
  Failures before rename leave the destination unchanged, and an empty source
  stream uses `put` to write an empty file.
- `get_range` seeks and reads exactly the half-open byte range, rejecting short
  reads, with the same key validation, exact-case checks and missing-key errors
  as `get`. Empty ranges return empty bytes without I/O.
  `tag_disposable` does nothing locally and returns success.
- Before reporting success, fsync the temporary directory and the destination
  directory and every ancestor through `/`, including the store root and its
  parents. Syncing only directories created by this call is insufficient:
  concurrent creators can leave visible ancestors whose parents are not synced.
- This backend emulates a cloud object store. It provides the full `Storage`
  contract (see `liminal-ds-storage`), whatever that takes on a filesystem.
  Store each key at the same relative path under the root, so that copying a
  store to cloud storage stays a plain sync. Anything the backend keeps for
  its own use, such as `.tmp/`, lives at a dot-prefixed path at the root. No
  LDS key can collide with such a path, and a copy excludes it. Empty
  directories never appear as prefixes.
- This backend is exempt from the streaming rule's memory bound, and only
  this backend. Filesystems return directory entries unordered, so a listing
  may read a directory into memory and sort it. It still yields one ordered
  stream, and recursive listings hold one directory per level, not the whole
  tree. The backend is for development and modest stores; scale lives in
  cloud storage. Keep no index, database or other derived state.
- Delimited prefixes exist only while a regular file lies beneath them; on macOS,
  reads and listings require exact-case paths, and writes reject directory case conflicts.
- Both listings report file byte sizes from metadata, skipping files that
  disappear before metadata is read. Read each file's size only once per listing.
  Delimited keys carry `StorageEntry::Key(StorageObject)` values.
- Recursive `list` returns `StorageObject` values with file byte sizes and
  honors an exclusive `start_after` bound. Prune subdirectories wholly before
  the bound, but still descend when the bound starts with the directory's
  slash-terminated prefix. Never traverse skipped subtrees just to filter them.
- Listings use string-prefix matching and bytewise lexicographic ordering.
  Compare directories with their trailing `/`, not their bare names: `a-`
  sorts before `a/`, which sorts before `a0`. Recursive traversal and delimited
  listings must agree with S3 key ordering; delimited prefixes retain `/`.

## Filesystem requirements

Local stores require local disks on Unix-like systems. NFS and other network
filesystems, and Windows, are not supported. Use a case-sensitive filesystem
or avoid names (including directory components) that differ only by case.
Paths are literal; root URL parsing and validation belong to the core layer
module, not this backend.

## Hard deletion

The `hard-delete` feature is off by default and enabled only by
`liminal-ds-deleter`. It exposes synchronous free functions, called by the
deleter inside `spawn_blocking`:

- `remove_file(root: &str, key: &str) -> Result<(), StorageError>` validates
  keys exactly as `LocalStorage::key_path` does; missing files are success.
- `prune_empty_directories<'a>(root: &str, keys: impl IntoIterator<Item = &'a str>)` best-effort removes
  empty parent directories for valid keys.
  It preserves the first key segment (for example, `objects/`) and the root,
  ignores already missing directories, and stops ascending on any other removal
  error. It never recursively removes a directory.

## Tests

Unit tests are inline `#[cfg(test)]` modules and need no AWS credentials.
Run `cargo test -p liminal-ds-local-backend --lib` or `make rust-test` from the
root. Core `tests/local_store.rs` covers local LDS behavior end to end;
`make rust-test` includes it.
