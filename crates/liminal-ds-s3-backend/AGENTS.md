# S3 storage backend

`liminal-ds-s3-backend` implements `Storage` from `liminal-ds-storage`, imported
as `liminal_ds_s3_backend`. See the [root instructions](../../AGENTS.md) for
repository-wide concepts and workflow.

## API and boundaries

`src/lib.rs` defines `S3Storage`. Only this crate touches the AWS SDK for store
backend operations. It owns the client and configuration, S3 root-prefix
mapping, pagination and next-page prefetch. This ownership is backend-scoped:
core integration tests also use the AWS SDK. Physical deletion is orchestrated
by `liminal-ds-deleter` through this backend's feature-gated free function.
Do not add AWS SDK types to the storage trait or core public API.

- Map root-relative keys and listing prefixes to bucket keys by prepending the
  root prefix with one trailing `/` (or nothing for a bucket root). Strip that
  prefix from returned keys and common prefixes.
- `list` returns root-relative `StorageObject` keys and byte sizes, and applies
  the exclusive root-relative `start_after` only to the first page. Later pages
  use continuation tokens alone.
- Follow every `ListObjectsV2` continuation token. A truncated response without
  a next token is an error, not the end of a successful listing.
- Prefetch the next page while consumers process the current page. Dropping a
  stream must abort its outstanding prefetch task.
- Stream pages: hold at most the current page and one prefetched page, never
  the whole listing.
- Preserve bytewise key order across all pages. Delimited listings merge keys
  and common prefixes in byte order, retaining trailing `/` on prefixes.
  Delimited keys carry `StorageObject` byte sizes from the LIST response, with
  no extra request. Both listing methods reject missing or negative sizes.
- Map missing objects to `StorageError::NotFound`; propagate other SDK and body
  collection failures as storage errors.

## Service clock

`service_time` sends one `HeadObject` for the root-relative `objects/` key,
which LDS never writes, using the ordinary root-prefix mapping. It reads the
raw HTTP `Date` header on both success and error responses (including 404,
403 and `RequestTimeTooSkewed`), parses it with the SDK's `DateTime` as an
absolute instant, and reports a 1 s resolution. No HTTP response, a missing
header or an invalid date returns `StorageError::Other`. The backend does not
compare clocks, log skew or add retries beyond the SDK policy. The request uses
`s3:GetObject`; denied responses still supply the clock, so no new IAM action
is needed.

## Range reads, composition and disposable objects

- `get_range` uses half-open byte ranges and rejects short or inexact responses.
  Empty ranges return empty bytes without I/O.
- `compose` consumes sources in stream order, never collecting them. It buffers
  at most one 5 MiB upload part (plus one bounded range response), copies aligned
  source ranges directly in parts from 5 MiB through 5 GiB, and allows only the
  final buffered multipart part below 5 MiB. Totals below 5 MiB, including zero,
  use ordinary PUT. At most 10,000 part descriptors are retained.
- Percent-encode copy-source bucket/key paths; literal `%`, spaces, Unicode,
  `?` and `#` must not change the source key. Map missing sources to NotFound,
  including copy failures. Abort an active multipart upload on every returned
  error, including source-stream and completion errors, retaining the original
  error if abort also fails.
- `tag_disposable` replaces the object's tag set with the single tag
  `lds-staging=committed`; a missing object is NotFound. Tagging is not deletion.
  Physical deletion remains feature-gated and outside the storage trait.

The core store selects backends per layer and owns LDS semantics and commit
ordering. Environment AWS configuration is loaded only when S3 layers exist;
all-local stores require neither AWS configuration nor credentials.

## Hard deletion

The `hard-delete` feature is off by default and enabled only by
`liminal-ds-deleter`. It exposes
`delete_objects(bucket: &str, prefix: &str)` as a factory returning an opaque
`Fn(Vec<String>) -> BoxFuture<'static, Result<Vec<String>, StorageError>>` that
is `Send + Sync + 'static`. Create one callable per deletion operation and invoke
it for each batch of owned root-relative keys. It owns the root strings and
lazily loads environment AWS configuration on the first nonempty invocation,
sharing one `S3Storage` for its lifetime; empty calls do not initialize it.
Keys use the same prefix joining as `S3Storage`. The remover sends quiet batches
of at most 1,000 keys with concurrency 16 and returns the relative keys S3
reported as failed. It drains every batch before returning the first observed
request-level error as `StorageError::Other`.

## Tests

Unit tests are inline `#[cfg(test)]` modules and check root-prefix mapping
without S3 access. Run `cargo test -p liminal-ds-s3-backend --lib` or
`make rust-test` from the root. Ignored direct-storage and end-to-end S3 tests live in
`liminal-ds-s3-integration`; see the core
[test instructions](../liminal-ds/AGENTS.md#tests) for prerequisites.
