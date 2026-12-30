# CLI

Pure-Python package `liminal_ds_cli`, built with setuptools. Its `lds` entry point uses click. See the [root instructions](../../AGENTS.md) for repository-wide workflow.

## Layout and boundaries

- `python/liminal_ds_cli/__init__.py` registers `ls`, `get`, `cat`, `put`, `rm`, `info`, `history`, `layers` and `lineage`.
- `_commands.py` implements the commands; `_output.py` formats their output.
- Default store roots come from repeated `--store` flags, falling back to `stores` in `~/.config/liminal_ds/config.toml`. Absolute item URIs are matched against known roots from both sources.
- Use `liminal_ds` and `liminal_ds_deleter` only through their public APIs; store operations and hard deletion belong to those packages.

## Checks

There are no CLI tests. `make check` lints and checks formatting here, but does not type-check this package. CI neither builds nor publishes it.
