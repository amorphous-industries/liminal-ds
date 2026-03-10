# LiminalDS

Distributed, append-only data store built on S3 with versioned storage for Arrow, JSON, and binary data.

## Project Structure

```
Cargo.toml                  # Workspace root (resolver v2)
crates/
  liminalds/                # Core Rust library
    src/
      lib.rs                # Public API re-exports
      store.rs              # LiminalDS store (put/get/list/delete/put_arrow/get_arrow)
      typed.rs              # Typed accessors (ArrowAccessor, JsonAccessor, BinaryAccessor)
      layer.rs              # Multi-layer merge logic
      metadata.rs           # Metadata document types & serialization
      object_key.rs         # Object key parsing (name.version split)
      timestamp.rs          # LDS timestamp format (LDS{YYYYMMDD}.{HHmmss}.{µs}Z)
      error.rs              # Error types
      arrow.rs              # Arrow/Feather v2 encode+decode helpers
    tests/
      integration_*.rs      # Integration tests (require S3 bucket)
  liminalds-py/             # Python bindings via PyO3/Maturin
    src/lib.rs              # asyncio-compatible wrapper (native extension)
    python/liminalds/       # Pure-Python modules alongside the native extension
      __init__.py           # Re-exports from native extension
      lineage.py            # Lineage helpers (parents_from, lineage_graph, stale_items)
```

## Key Concepts

- **S3 layout**: `objects/` (index/commit point), `data/{uuid}` (payload), `metadata/{uuid}` (JSON doc). Arrow schemas are embedded in the Feather v2 file footer — no `schemas/` prefix.
- **LDS timestamps**: `LDS20260307.191028.123456Z` — fixed-width, lexicographically sortable, microsecond-precision UTC
- **Item names** may contain `/` but must NOT contain `.` (dot separates name from version)
- **Deletion markers**: `objects/{name}.{version}.DELETED` — sorts after live versions lexicographically
- **Layering**: Multiple S3 roots merged via last-writer-wins by LDS timestamp. Writes go to last layer.
- **Write order**: data → metadata → objects key (objects key is the atomic commit point)

## Build & Test

```bash
# Build and run unit tests
cargo test

# Integration tests (require real S3 bucket `test-liminal-ds` + AWS creds)
cargo test --test integration_put -- --ignored
cargo test --test integration_get -- --ignored
cargo test --test integration_delete -- --ignored
cargo test --test integration_list -- --ignored

# Python bindings (dev mode)
cd crates/liminalds-py && maturin develop
```

## Dependencies

- **Rust**: tokio, aws-sdk-s3, arrow (v54), serde/serde_json, chrono, uuid, sha2, thiserror, bytes
- **Python bindings**: pyo3 0.28, pyo3-async-runtimes (tokio), maturin

## Design References

- `liminalds_design.md` — full design spec with rationale
- `README.md` — S3 object schema, metadata format, API examples
- `../plans/liminal_ds-*.md` — implementation plans (in shared plans directory)

## API

### Typed accessors (recommended)

Name-bound, type-safe wrappers. Each pins a content type and exposes `put`, `get`, `list_versions`, `delete`.

- `store.json(name)` → `JsonAccessor` — auto-serializes/deserializes JSON
- `store.arrow(name, compression)` → `ArrowAccessor` — put/get Arrow RecordBatches; also has `put_pandas`/`get_pandas` (Python). `compression` defaults to `"lz4"` in Python, required in Rust.
- `store.binary(name, mime_type)` → `BinaryAccessor` — pass-through bytes with a fixed MIME type. `mime_type` defaults to `"application/octet-stream"` in Python, required in Rust.

### Untyped API (escape hatch)

- `put(name, data, content_type, user_metadata)` → metadata
- `get(name, version?)` → (data, metadata) — omit version for latest
- `list(prefix?)` → all versions including deletion markers
- `list_versions(name)` → all versions of a single item
- `delete(name)` → writes a deletion marker
- `put_arrow(name, &RecordBatch, compression, user_metadata)` → metadata
- `get_arrow(name, version?)` → (RecordBatch, metadata)
- `put_pandas(name, df, compression, preserve_index, user_metadata)` → metadata — Python only
- `get_pandas(name, version?)` → (DataFrame, metadata) — Python only
- `uri(name, version)` → `LdsUri` — absolute URI for an item at a specific version
- `uri_latest(name)` → `LdsUri` — absolute URI for the latest version (async)

### URI type

- `LdsUri.parse(s)` — parse an absolute or relative URI string
- `LdsUri.relative(name, version)` / `LdsUri.relative_unversioned(name)` — construct relative URI
- `LdsUri.absolute(layer_or_s3_root, name, version)` / `LdsUri.absolute_unversioned(...)` — construct absolute URI
- Properties: `name`, `version`, `bucket`, `prefix`, `is_absolute`, `is_versioned`
- `str(uri)` — format as `lds://bucket/prefix/name?version=...` or `name?version=...`

### Lineage helpers (Python only)

Pure-Python module `liminalds.lineage` for tracking data derivation via `user_metadata.parents`:

- `parents_from(store, *metadata_dicts)` → `list[str]` — extract absolute parent URIs from metadata dicts
- `lineage_graph(store, prefix?, depth?)` → `dict` — build the lineage DAG with `parents`/`children` edges
- `stale_items(store, prefix?)` → `list[dict]` — find items whose parents have newer versions

## Versioning

- **Source of truth:** `VERSION` file at the repo root (e.g. `0.2.0`).
- **Cargo.toml / pyproject.toml** contain `0.0.0` placeholders — CI stamps the real version at build time.
- **Releases:** Create a GitHub Release via the UI, which creates a `v{VERSION}` tag. The tag push triggers CI to build and publish the wheel to CodeArtifact. CI verifies the tag matches the `VERSION` file.
- **Prereleases:** On PRs, CI publishes a dev version like `0.2.0.dev42001` (PEP 440) to CodeArtifact.
- **Bumping:** When a PR should trigger a release, bump `VERSION` as part of the PR:
  - **Patch** (bug fix): `0.2.0` → `0.2.1`
  - **Minor** (new feature): `0.2.0` → `0.3.0`
  - **Major** (breaking change): `0.2.0` → `1.0.0`
- **Release workflow:** Merge the PR that bumps `VERSION`, then create a GitHub Release targeting `main` with tag `v{VERSION}`. Use GitHub's auto-generated release notes.
- **PR labels for release notes:** Label PRs with `enhancement`, `bug`, or `breaking` so auto-generated release notes are categorized correctly (configured in `.github/release.yml`).

## Development Workflow

All new work should follow this process:

1. **Create a feature branch** from `main`:
   ```bash
   git checkout main && git pull
   git checkout -b <branch-name>
   ```

2. **Develop on the branch.** Make commits as you go. Run `cargo test` before pushing.

3. **Push and open a PR:**
   ```bash
   git push -u origin <branch-name>
   gh pr create --title "<title>" --body "<description>"
   ```

4. **Request a review from Copilot**, then address any comments:
   ```bash
   gh pr edit --add-reviewer @copilot
   ```
   Wait for the review, read the comments (`gh api repos/{owner}/{repo}/pulls/{number}/comments`), and push fixes as needed.

   **When addressing review comments:** After fixing each comment, reply to the comment on GitHub describing the action taken, then resolve the comment thread:
   ```bash
   # Reply to the review comment explaining what was done
   gh api repos/{owner}/{repo}/pulls/{number}/comments/{comment_id}/replies \
     -f body="Fixed — <description of what was changed>"
   # Resolve the review thread
   gh api graphql -f query='mutation { resolveReviewThread(input: {threadId: "<thread_node_id>"}) { thread { isResolved } } }'
   ```
   To get thread node IDs, use the GraphQL API:
   ```bash
   gh api graphql -f query='query { repository(owner: "{owner}", name: "{repo}") { pullRequest(number: {number}) { reviewThreads(first: 50) { nodes { id isResolved comments(first: 1) { nodes { body databaseId } } } } } } }'
   ```

5. **Merge when CI passes:**
   ```bash
   gh pr merge --merge
   ```

6. **Clean up:**
   ```bash
   git checkout main && git pull
   git branch -d <branch-name>
   ```
