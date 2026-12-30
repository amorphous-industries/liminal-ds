# Hard deletion

Pure-Python package `liminal_ds_deleter`, built with setuptools. See the [root instructions](../../AGENTS.md) for repository-wide workflow.

## Rust crate

The Rust library `liminal_ds_deleter` lives alongside the independent Python package. Its public API is `hard_delete(store, target, dry_run)`, `HardDeleteResult`, `ItemDeleteDetail` and `HardDeleteError`. It accepts a prefix, item name or unversioned absolute `lds://` URI for a single-layer store.

Physical deletion stays separate from `liminal-ds`, which owns listing, logical deletion and key formats. The Rust deleter uses those public APIs and owns key planning, its own AWS client and `DeleteObjects`; it is not exposed to Python.

- `cargo test -p liminal-ds-deleter --lib` runs the key-planning unit test; `make rust-test` includes it.
- `cargo test -p liminal-ds-deleter --tests -- --ignored` runs the S3 integration test against `test-liminal-ds` with AWS credentials; `make integration-test` includes it. Do not run this without S3 access.

## API and boundaries

- `python/liminal_ds_deleter/__init__.py` exports `hard_delete`, `HardDeleteResult` and `ItemDeleteDetail`.
- `_deleter.py` coordinates hard deletion: enumerate versions through `liminal_ds`, write logical deletion markers through its public API, then physically remove associated S3 keys with boto3. `hard_delete` requires a single-layer store; `dry_run=True` performs no mutations.
- This package is the only production Python code that talks directly to S3, and only to remove objects. `_s3.py` builds removal keys from the version metadata returned by the store's lightweight listing; do not add direct S3 reads or writes.
- The package depends on `liminal-ds`. CI pins that dependency to the exact version it publishes.

## Tests

- `make deleter-test` runs `tests/test_unit.py` with mocked store and boto3 calls.
- `make deleter-integration-test` runs `tests/test_integration.py` against S3; see the root build-and-test guidance for prerequisites.
