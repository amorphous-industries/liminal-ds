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
- Follow every `ListObjectsV2` continuation token. A truncated response without
  a next token is an error, not the end of a successful listing.
- Prefetch the next page while consumers process the current page. Dropping a
  stream must abort its outstanding prefetch task.
- Stream pages: hold at most the current page and one prefetched page, never
  the whole listing.
- Preserve bytewise key order across all pages. Delimited listings merge keys
  and common prefixes in byte order, retaining trailing `/` on prefixes.
- Map missing objects to `StorageError::NotFound`; propagate other SDK and body
  collection failures as storage errors.

The core store selects backends per layer and owns LDS semantics and commit
ordering. Environment AWS configuration is loaded only when S3 layers exist;
all-local stores require neither AWS configuration nor credentials.

## Hard deletion

The `hard-delete` feature is off by default and enabled only by
`liminal-ds-deleter`. It exposes
`delete_objects(bucket: &str, prefix: &str, keys: &[String])` as an async free
function returning `Result<Vec<String>, StorageError>`. Keys are root-relative
and use the same prefix joining as `S3Storage`. The helper loads environment AWS
configuration, sends quiet batches of at most 1,000 keys with concurrency 16,
and returns the relative keys S3 reported as failed. It drains every batch
before returning the first observed request-level error as `StorageError::Other`.

## Tests

Unit tests are inline `#[cfg(test)]` modules and check root-prefix mapping
without S3 access. Run `cargo test -p liminal-ds-s3-backend --lib` or
`make rust-test` from the root. End-to-end S3 tests remain in the core crate;
see its [test instructions](../liminal-ds/AGENTS.md#tests) for prerequisites.
