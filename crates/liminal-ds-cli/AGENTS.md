# CLI

## Rust binary

Install the read-only Rust `lds` with `cargo install --path crates/liminal-ds-cli`.
It currently supports `ls`, `history`, `info`, `cat`, `layers` and `lineage`;
`get`, `put` and `rm` remain Python-only.

- `src/store_choice.rs` owns lazy configuration and store/root selection.
- `src/commands.rs` owns clap arguments, option checks and store calls.
- `src/output.rs` owns all record shapes and text/JSON rendering.
- `src/main.rs` dispatches commands and handles exit status.

Output must match the Python CLI byte for byte: field order, ASCII-escaped
JSON, Python timestamps and dict/boolean cells, and table padding included.
Only clap help/version, store-error presentation, Arrow type/cell display and
URI-sorted lineage differ deliberately.

Run `cargo test -p liminal-ds-cli --bin lds` for rendering and store-choice
unit tests (`make rust-test` includes them). The S3 end-to-end test is
`cargo test -p liminal-ds-cli --test read_only -- --ignored`, also included in
`make integration-test`; it requires AWS credentials and `test-liminal-ds`.
Do not run it without authorized S3 access.

## Python package

Pure-Python package `liminal_ds_cli`, built with setuptools. Its `lds` entry point uses click. See the [root instructions](../../AGENTS.md) for repository-wide workflow.

## Layout and boundaries

- `python/liminal_ds_cli/__init__.py` registers `ls`, `get`, `cat`, `put`, `rm`, `info`, `history`, `layers` and `lineage`.
- `_commands.py` implements the commands; `_output.py` formats their output.
- Default store roots come from repeated `--store` flags, falling back to `stores` in `~/.config/liminal_ds/config.toml`. Absolute item URIs are matched against known roots from both sources.
- Use `liminal_ds` and `liminal_ds_deleter` only through their public APIs; store operations and hard deletion belong to those packages.

## Checks

There are no CLI tests. `make check` lints and checks formatting here, but does not type-check this package. CI neither builds nor publishes it.
