# Storage boundary

`liminal-ds-storage` defines backend-neutral byte storage, imported as
`liminal_ds_storage`. See the [root instructions](../../AGENTS.md) for
repository-wide concepts and workflow.

## API and boundaries

`src/lib.rs` defines `Storage`, `StorageObject`, `StorageEntry`, `ServiceTime`
and `StorageError`.
`Storage: Send + Sync` provides async/streaming operations on keys and
prefixes relative to a backend root:

- `service_time`: report the service clock as `ServiceTime { time, resolution }`,
  meaning its reading was in `[time, time + resolution)` when it answered.
  Return `None` without I/O when the backend uses the local clock; inability to
  obtain a service reading is an error.
- `put`: write bytes, replacing any existing value at the key.
- `get`: read bytes; return `StorageError::NotFound` for a missing key.
- `get_range`: read an exact half-open byte range; empty ranges do no I/O,
  and ranges ending beyond the object fail rather than returning short data.
- `compose`: atomically and durably concatenate sources in stream order, without
  collecting them; missing sources fail with `NotFound`, and no sources writes empty bytes.
- `tag_disposable`: mark an existing object for operator cleanup; may be a no-op.
- `list`: stream `StorageObject` keys and byte sizes under the prefix, across all
  pages, strictly bytewise after `start_after` when supplied.
- `list_delimited`: stream `StorageEntry::Key(StorageObject)` keys with byte
  sizes and common prefixes using `/` as the delimiter; common prefixes end in `/`.

**The contract is cloud object storage.** The store assumes the semantics of
a cloud object store such as S3, and every backend provides them, whatever its
medium. The local backend is in effect an emulated cloud store, and it does
whatever it must internally to look like one. The full contract is the
`Storage` doc comment in `src/lib.rs`:
- flat, opaque keys, with no directories;
- atomic, durable writes;
- read-after-write consistency across processes;
- ordered, streamed listings;
- safe concurrent access by several processes.

Change the contract there first. Never weaken it to suit one backend.

Both listing methods must preserve bytewise lexicographic order across all
pages. Listings are streams, and callers never collect them. Cloud backends
hold at most one page of entries at a time. The local backend is the one
exception: it may read and sort a directory in memory (see its instructions).
The contract is about what callers observe, not how a backend works inside. `StorageEntry` distinguishes `Key` from `Prefix`; `StorageError` carries
`NotFound` or an `Other` message. Keep this crate independent of the AWS SDK,
filesystem implementations and core LDS types.

There is deliberately no delete method: physical deletion is provided by the
backend crates' `hard-delete` feature, enabled only by `liminal-ds-deleter`.
The core store owns LDS key formats, metadata, version and
layer merging, logical deletion and data → metadata → index commit ordering.
Backends implement storage, not LDS semantics.

## Tests

Run `cargo test -p liminal-ds-storage --lib` or `make rust-test` from the root.
Backend-specific tests live in the backend crates; core store integration tests
exercise the boundary end to end.
