# Hard deletion

Pure-Python package `liminal_ds_deleter`, built with setuptools; this directory has no Rust code despite its `crates/` location. See the [root instructions](../../AGENTS.md) for repository-wide workflow.

## API and boundaries

- `python/liminal_ds_deleter/__init__.py` exports `hard_delete`, `HardDeleteResult` and `ItemDeleteDetail`.
- `_deleter.py` coordinates hard deletion: enumerate versions through `liminal_ds`, write logical deletion markers through its public API, then physically remove associated S3 keys with boto3. `hard_delete` requires a single-layer store; `dry_run=True` performs no mutations.
- This package is the only production Python code that talks directly to S3, and only to remove objects. `_s3.py` builds removal keys from the version metadata returned by the store's lightweight listing; do not add direct S3 reads or writes.
- The package depends on `liminal-ds`. CI pins that dependency to the exact version it publishes.

## Tests

- `make deleter-test` runs `tests/test_unit.py` with mocked store and boto3 calls.
- `make deleter-integration-test` runs `tests/test_integration.py` against S3; see the root build-and-test guidance for prerequisites.
