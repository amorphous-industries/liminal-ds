# Hard deletion

The Rust library `liminal_ds_deleter` provides physical deletion for
single-layer stores. See the [root instructions](../../AGENTS.md) for
repository-wide workflow.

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
enumerate versions and write logical deletion markers, then removes the
associated keys (S3 objects or local files). Local deletion prunes empty
directories beneath `objects/`, `metadata/`, and `data/`, preserving those
layout roots and the store root. It owns key planning, local file removal,
its own AWS client and `DeleteObjects`; besides `liminal-ds`, it is the only
production code that reaches S3, and only to remove objects. All-local
deletion does not require AWS credentials. It is not exposed to Python.

## Tests

- `cargo test -p liminal-ds-deleter --lib` runs the key-planning unit test; `make rust-test` includes it.
- `cargo test -p liminal-ds-deleter --test local_hard_delete` runs local hard-delete tests without AWS credentials; `make rust-test` includes it.
- `cargo test -p liminal-ds-deleter --tests -- --ignored` runs the S3 integration test against `test-liminal-ds` with AWS credentials; `make integration-test` includes it. Do not run this without authorized S3 access.
