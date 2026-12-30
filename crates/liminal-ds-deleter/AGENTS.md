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

Its public API is `hard_delete(store, target, dry_run)`, `HardDeleteOutcome`,
`HardDeleteStatus` and `HardDeleteError`. It accepts a prefix, item name or
unversioned absolute `lds://s3:{bucket}/{path}` or `lds://file:/abs/path/item`
URI for a store with exactly one S3 or `file://` layer. Validation errors are
returned up front. Success returns a stream of per-version outcomes: removed
(with deleted and failed keys), planned (with key count), skipped because live,
or marker write failed (with message). A terminal listing or request failure
is yielded as an error and ends the stream. A dry run writes nothing and plans
each version's keys, including the marker that would be written for a live one.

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
- Phase 1 consumes `store.batch_delete` with `prefixes: [prefix]` and
  `concurrency: Some(64)` to completion before any physical removal. Every live
  version is marked; only failed marker writes produce outcomes in this phase.
- Phase 2 starts a fresh listing including deleted winners. A still-live version
  is never removed, including one whose marker failed or a concurrent new write;
  it produces a skipped outcome.
- Deleted versions form batches of at most 250. Remove all index keys first and
  wait, then remove marker, metadata and data keys only for versions whose index
  removal succeeded. Nil-UUID markers have no index and enter the second step.
  Prune empty local directories for each batch's removed keys.
- Dry runs skip phase 1 and stream plans instead of removing keys.
- Memory stays bounded by one batch plus listing state; outcomes are streamed,
  never accumulated with the target.

## Tests

- `cargo test -p liminal-ds-deleter --lib` runs the key-planning unit test; `make rust-test` includes it.
- `cargo test -p liminal-ds-deleter --test local_hard_delete` runs local hard-delete tests without AWS credentials; `make rust-test` includes it.
- `../liminal-ds-s3-integration/tests/integration_hard_delete.rs` contains the S3 integration test. Run it with `cargo test -p liminal-ds-s3-integration --test integration_hard_delete -- --ignored` against `test-liminal-ds` with AWS credentials; `make integration-test` includes it. Do not run this without authorized S3 access.
