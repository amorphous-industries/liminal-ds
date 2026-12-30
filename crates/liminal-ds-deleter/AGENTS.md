# Hard deletion

The Rust library `liminal_ds_deleter` provides physical deletion for
single-layer stores. See the [root instructions](../../AGENTS.md) for
repository-wide workflow.

## Features

The default `s3` feature enables S3 support in the core and hard-delete backend.
Disable default features for local-only deletion without the AWS SDK. Without
`s3`, dispatching hard deletion to an S3 layer returns
`HardDeleteError::BackendNotBuilt` with the message
`this build does not include the S3 backend`.

## API and boundaries

Its public API is `hard_delete(store, target, dry_run)`, `HardDeleteResult`,
`ItemDeleteDetail` and `HardDeleteError`. It accepts a prefix, item name or
unversioned absolute `lds://s3:{bucket}/{path}` or `lds://file:/abs/path/item`
URI for a store with exactly one S3 or `file://` layer. A dry run plans
what would be removed without mutating anything. Backend-neutral counters
`total_keys_deleted` and `total_keys_failed` summarize the result; each
`ItemDeleteDetail` reports `keys_targeted`. In a dry run,
`total_keys_deleted` is the planned key count. Partial failures are
reported in the result, including `failed_keys`.

Physical deletion stays separate from `liminal-ds`, which owns listing,
logical deletion and key formats. The deleter uses those public APIs to
enumerate versions and write logical deletion markers. It decides which keys
to remove and in what order, then calls the backend crates' `hard-delete`
functions to remove S3 objects and local files. It never reaches S3 or the
filesystem itself and has no AWS client of its own. The local backend prunes
empty directories beneath `objects/`, `metadata/`, and `data/`, preserving
those layout roots and the store root. Only the deleter enables the backend
`hard-delete` features. All-local deletion does not require AWS credentials.
It is not exposed to Python.

Hard deletion streams (see "Scale" in the
[root instructions](../../AGENTS.md#key-concepts)):
- It walks the store's listing once, grouping each item's adjacent versions.
- It logically deletes and physically removes in bounded batches as it goes,
  never planning the whole prefix first.
- Its result must not grow with the number of items or keys deleted.

## Tests

- `cargo test -p liminal-ds-deleter --lib` runs the key-planning unit test; `make rust-test` includes it.
- `cargo test -p liminal-ds-deleter --test local_hard_delete` runs local hard-delete tests without AWS credentials; `make rust-test` includes it.
- `../liminal-ds-s3-integration/tests/integration_hard_delete.rs` contains the S3 integration test. Run it with `cargo test -p liminal-ds-s3-integration --test integration_hard_delete -- --ignored` against `test-liminal-ds` with AWS credentials; `make integration-test` includes it. Do not run this without authorized S3 access.
