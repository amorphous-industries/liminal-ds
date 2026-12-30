# Local filesystem storage backend

`liminal-ds-local-backend` implements `Storage` from `liminal-ds-storage`,
imported as `liminal_ds_local_backend`. See the
[root instructions](../../AGENTS.md) for repository-wide concepts and workflow.

## API and boundaries

`src/lib.rs` defines `LocalStorage`, mapping root-relative keys to files beneath
its root. Reject keys with empty, `.` or `..` segments or NUL. Missing files
map to `StorageError::NotFound`; other I/O failures include path context.
The core store owns LDS semantics and data → metadata → index commit ordering;
physical deletion belongs to `liminal-ds-deleter`.

## Durability and listings

- Write to a unique temporary file beneath `{root}/.tmp/`, fsync the file, then
  atomically rename it to the final key path.
- Before reporting success, fsync the temporary directory and the destination
  directory and every ancestor through `/`, including the store root and its
  parents. Syncing only directories created by this call is insufficient:
  concurrent creators can leave visible ancestors whose parents are not synced.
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

## Tests

Unit tests are inline `#[cfg(test)]` modules and need no AWS credentials.
Run `cargo test -p liminal-ds-local-backend --lib` or `make rust-test` from the
root. Core `tests/local_store.rs` covers local LDS behavior end to end;
`make rust-test` includes it.
