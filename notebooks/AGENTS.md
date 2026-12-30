# Notebooks

The tracked notebooks are jupytext percent-format `.py` files. `*.ipynb` files are gitignored. See the [root instructions](../AGENTS.md) for repository-wide workflow and test prerequisites.

- `make notebook-test` executes the notebooks against S3 with jupytext, writing executed `.ipynb` files to `_build/notebooks/`.
- CI executes them on pushes and same-repository PRs. On pushes to `main`, it publishes the executed notebooks to the `notebooks` branch.
- `make check` lints and checks their formatting alongside the bindings.
- When changing a public Python API used by a notebook, update its callers here in the same change.
