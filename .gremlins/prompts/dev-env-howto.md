## Development environment

A Rust workspace with Python packages on top:

| Crate dir | Language | What it is |
|---|---|---|
| `crates/liminal-ds` | Rust | Core library. Rust crate name `liminal_ds`. |
| `crates/liminal-ds-py` | Rust + Python | PyO3/maturin bindings (`src/lib.rs`, also built as a crate named `liminal_ds`), the Python package `python/liminal_ds/` with its type stubs `_liminal_ds.pyi`, and Python tests. |
| `crates/liminal-ds-deleter` | Python | `liminal_ds_deleter`, hard deletion of S3 objects. |
| `crates/liminal-ds-cli` | Python | `liminal_ds_cli`, the `lds` command. |
| `notebooks/` | Python | jupytext demo notebooks, linted with the bindings. |

A change to the Rust API that Python exposes usually touches `liminal-ds`,
the bindings in `liminal-ds-py/src/lib.rs`, the `.pyi` stubs and the Python
callers together. Keep the stubs in step with the bindings.

This worktree has its own Python venv at `target/venv` (already on `PATH` and
set as `VIRTUAL_ENV`). Python code imports the compiled extension from it, so
**after changing Rust code, run `py_dev_env` before running Python tests**.
It rebuilds the extension with `maturin develop` and, the first time, creates
the venv and installs the test dependencies. Do not `pip install` into other
environments.

## Makefile recipes

| Recipe | What it does | When to use |
|---|---|---|
| `make check` | `lint` + `fmt` + `typecheck`: ruff check, ruff format --check and pyright over the Python packages and notebooks. | Python lint gate. |
| `make fmt-fix` | ruff format + ruff check --fix. | After messy Python edits. |
| `make test` | `rust-test` + `python-test` + `deleter-test`: core crate unit tests and the Python unit tests. | The full unit suite. Needs `py_dev_env` first. |
| `make rust-test` | `cargo test -p liminal-ds --lib`. | Rust unit tests only. |
| `make python-test` | pytest on `crates/liminal-ds-py/tests/test_unit.py`. | Binding unit tests. |
| `make deleter-test` | pytest on `crates/liminal-ds-deleter/tests/test_unit.py`. | Deleter unit tests. |

The verify stage runs `make check`, `cargo check --workspace --all-targets`
(which also compiles the bindings and the integration tests), `py_dev_env` and
`make test`.

Do **not** run `make integration-test`, `make deleter-integration-test`,
`make notebook-test`, `cargo test -- --ignored` or the `test_integration.py`
files: they need AWS credentials and a real S3 bucket. Keep integration tests
compiling, and update them when you change an API they use. Don't run
`make dev`, `make install` or `make clean` either; use `py_dev_env`.

The Rust code is not `cargo fmt`-clean and has outstanding clippy warnings.
Don't run `cargo fmt` or `cargo clippy --fix` over the workspace: that rewrites
unrelated files. Format only the lines you write, matching the style around
them.

### Running tests

To run a targeted Rust test:

```bash
cargo test -p liminal-ds --lib -- <test_name>
```

To run a targeted Python test:

```bash
py_dev_env   # only needed if Rust code changed since the last build
cd crates/liminal-ds-py && python -m pytest tests/test_unit.py -k <name>
```

## Batch replacement over iterative edits

When making the same mechanical change across many files (e.g., renaming a
method across the Rust API, the bindings, the stubs and the Python callers),
do a single `rg` to enumerate all occurrences, then apply every edit in one
batch pass. Iterating "find one → fix → find another" wastes turns and risks
introducing regressions from partial fixes.
