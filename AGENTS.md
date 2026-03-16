# LiminalDS

Distributed, append-only data store built on S3 with versioned storage for Arrow, JSON, and binary data.

## Project Structure

```
Cargo.toml                  # Workspace root (resolver v2)
crates/
  liminalds/                # Core Rust library
    src/
      lib.rs                # Public API re-exports
      store.rs              # LiminalDS store (put/get/list/delete/put_feather/get_feather)
      # typed.rs removed — flat methods on LiminalDS replace accessor structs
      layer.rs              # Multi-layer merge logic
      metadata.rs           # Metadata document types & serialization
      object_key.rs         # Object key parsing (name.version split)
      timestamp.rs          # LDS timestamp format (LDS{YYYYMMDD}.{HHmmss}.{µs}Z)
      error.rs              # Error types
      feather.rs            # Feather v2 (Arrow IPC) encode+decode helpers
    tests/
      integration_*.rs      # Integration tests (require S3 bucket)
  liminalds-py/             # Python bindings via PyO3/Maturin
    src/lib.rs              # asyncio-compatible wrapper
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

### Flat typed methods

All methods live directly on `LiminalDS`. All accept bare item names or `lds://` URIs.

- `put_json(name, data, user_metadata)` → metadata
- `get_json(name, version?)` → (data, metadata)
- `put_feather(name, batch, compression, user_metadata)` → metadata
- `get_feather(name, version?)` → (RecordBatch, metadata)
- `put_dataframe(name, df, compression, preserve_index, user_metadata)` → metadata — Python only
- `get_dataframe(name, version?)` → (DataFrame, metadata) — Python only

### Generic API

- `put(name, data, content_type, user_metadata, mime_type, compression)` → metadata — auto-serializes based on content_type
- `get(name, version?)` → (data, metadata) — auto-deserializes based on stored content_type
- `list(prefix?)` → all versions including deletion markers
- `list_versions(name)` → all versions of a single item
- `delete(name)` → writes a deletion marker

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

All new work should follow this process.

**Prefer small diffs.** Each PR should be a focused, reviewable unit of work. Break larger features into multiple sequential PRs — e.g. Rust core first, then Python bindings, then tests or docs. Smaller PRs are easier to review, less likely to conflict, and safer to merge. If a single PR touches more than ~300 lines across unrelated concerns, consider splitting it.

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
