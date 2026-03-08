# LiminalDS

Distributed, append-only data store built on S3 with versioned storage for Arrow, JSON, and binary data.

## Project Structure

```
Cargo.toml                  # Workspace root (resolver v2)
crates/
  liminalds/                # Core Rust library
    src/
      lib.rs                # Public API re-exports
      store.rs              # LiminalDS store (put/get/list/delete)
      layer.rs              # Multi-layer merge logic
      metadata.rs           # Metadata document types & serialization
      object_key.rs         # Object key parsing (name.version split)
      timestamp.rs          # LDS timestamp format (LDS{YYYYMMDD}.{HHmmss}.{µs}Z)
      error.rs              # Error types
    tests/
      integration_*.rs      # Integration tests (require S3 bucket)
  liminalds-py/             # Python bindings via PyO3/Maturin
    src/lib.rs              # asyncio-compatible wrapper
```

## Key Concepts

- **S3 layout**: `objects/` (index/commit point), `data/{uuid}` (payload), `metadata/{uuid}` (JSON doc), `schemas/{sha256}` (Arrow IPC)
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
- `agent_plans/` — implementation plans (gitignored)

## API (5 operations)

- `put(name, data, content_type, user_metadata)` → metadata
- `get(name, version?)` → (data, metadata) — omit version for latest
- `list(prefix?)` → all versions including deletion markers
- `list_versions(name)` → all versions of a single item
- `delete(name)` → writes a deletion marker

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

5. **Merge when CI passes:**
   ```bash
   gh pr merge --merge
   ```

6. **Clean up:**
   ```bash
   git checkout main && git pull
   git branch -d <branch-name>
   ```
