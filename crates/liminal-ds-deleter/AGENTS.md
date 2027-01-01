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

Its public API includes `hard_delete(store, target, dry_run)`, `HardDeleteOutcome`,
`VersionOutcome`, `HardDeleteStatus`, `LabelOutcome`, `LabelStatus`,
`purge_staging(store, dry_run)`,
`abandon_stream(store, uri, dry_run)`, `StagingOutcome`, `StagingStatus` and
`HardDeleteError`. Hard deletion accepts a prefix, item name or
unversioned absolute `lds://s3:{bucket}/{path}` or `lds://file:/abs/path/item`
URI for a store with exactly one S3 or `file://` layer. Validation errors are
returned up front. Success returns a stream of `HardDeleteOutcome::Version`
and `HardDeleteOutcome::Label` outcomes. Version outcomes are removed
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
empty directories beneath the layout roots, preserving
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
  wait, then remove stream start events only for versions whose index removal
  succeeded. Wait again, then remove marker, metadata and data only for versions
  whose index and event removals both succeeded. This keeps deleted streams
  deleted during partial removal. Absent start events need no lookup.
  Prune empty local directories for each batch's removed keys.
- After every version outcome, stream `store.prefix_label_keys(0, prefix)`:
  present and removed label keys whose labeled `/`-terminated prefix starts
  with the target. This includes a `/`-terminated target's own labels and
  descendants; an empty target covers every label. The store owns selection
  and label key parsing; the deleter never parses or builds label keys.
- Remove labels last in batches of at most 1,000, sending one `Removed` or
  `Failed` label outcome per key. Skip all label work after any live skip,
  failed marker write or failed version key. These labels stay because they
  still describe remaining contents; a later complete run can remove them.
- Dry runs skip phase 1 and stream plans instead of removing keys. They always
  reach label planning, sending `Planned` for every matching label key.
- Logical deletion, including `batch_delete`, and staging cleanup through
  `purge_staging` or `abandon_stream` do not touch labels.
- Memory stays bounded by one batch plus listing state; outcomes are streamed,
  never accumulated with the target.

## Staging cleanup

Both cleanup functions require exactly one layer and use the same backend
checks as hard deletion. `purge_staging` streams one `StagingOutcome` per
stream: uncommitted staging is always kept; committed and orphaned staging is
removed. It touches only `staging/`, never publication keys or start events.

`abandon_stream` accepts an absolute, versioned stream URI and requires its
status to be uncommitted. The caller must know that the writer is gone; this
operation does not coordinate with writers. It returns one `StagingOutcome`,
removing the start event first and then staging. If event removal fails, staging
is untouched. An interrupted run can leave orphaned staging for a later purge.

Cleanup streams keys through batches of at most 1,000, never collecting a
stream's keys or the list of streams. Removed outcomes report a successful-key
count, the total failed-key count and a sample of at most 1,000 failed keys.
Listing and request failures stop work with an error. Dry runs write nothing
and report planned key counts; abandonment includes the start event in its count.

## Tests

- `cargo test -p liminal-ds-deleter --test local_hard_delete` runs local hard-delete tests without AWS credentials; `make rust-test` includes it.
- `../liminal-ds-s3-integration/tests/integration_hard_delete.rs` contains the S3 integration test. Run it with `cargo test -p liminal-ds-s3-integration --test integration_hard_delete -- --ignored` against `test-liminal-ds` with AWS credentials; `make integration-test` includes it. Do not run this without authorized S3 access.
