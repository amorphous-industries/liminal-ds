# LiminalDS

## Project

LiminalDS is a distributed data store with append-only, versioned Arrow, JSON and binary payloads, and replaceable prefix labels.

## Layout

| Directory | Scope and instructions |
| --- | --- |
| [`crates/liminal-ds/`](crates/liminal-ds/AGENTS.md) | Core Rust library |
| [`crates/liminal-ds-storage/`](crates/liminal-ds-storage/AGENTS.md) | Backend-neutral storage trait and types |
| [`crates/liminal-ds-s3-backend/`](crates/liminal-ds-s3-backend/AGENTS.md) | S3 storage backend |
| [`crates/liminal-ds-local-backend/`](crates/liminal-ds-local-backend/AGENTS.md) | Local filesystem storage backend |
| `crates/liminal-ds-s3-integration/` | Test-only package holding the `#[ignore]`d S3 integration suites for the core and hard-delete crates |
| [`crates/liminal-ds-py/`](crates/liminal-ds-py/AGENTS.md) | Python bindings and typed API |
| [`crates/liminal-ds-deleter/`](crates/liminal-ds-deleter/AGENTS.md) | Rust hard-delete crate |
| [`crates/liminal-ds-cli/`](crates/liminal-ds-cli/AGENTS.md) | Rust `lds` command-line interface |
| [`notebooks/`](notebooks/AGENTS.md) | Executable demonstrations |

- `DESIGN.md`: system design: why the key layout, merge, streaming rule, backends and deletion boundary are the way they are.
- `README.md`: S3 object schema, metadata format and user-facing API examples.
- `Makefile`: shared build, lint and test recipes.
- `.github/`: CI workflows and release-note configuration.

## Key concepts

- **S3 layout:** relative to each root, `objects/{name}.{version}` is a zero-byte index; `metadata/{tail}` holds JSON metadata and `data/{tail}` holds the payload. The tail is the version's random UUIDv4, encoded as 32 lowercase hex digits, so a version names its own keys.
- **Versions:** `LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000` is fixed-width at 59 characters: a 26-character UTC timestamp with microsecond precision, a `.`, and the random tail. Byte order is timestamp order, then tail order; versions within one microsecond order randomly. A bare timestamp is not a version and is rejected where a version is expected. Version order trusts writers' clocks, which are assumed synchronized (NTP). Versions written more than a few milliseconds apart order correctly, including across machines. Opening a store whose write-layer backend reports its own clock checks the local clock against it once per process (`LDS_CLOCK_CHECK` / `clock_check`: `off`, `warn` (default) or `error`, with a 1 s tolerance). Clock skew is an accepted limitation, not a defect; do not raise it in plans or reviews.
- **Names:** names must be nonempty and contain none of NUL, `.LDS` (the separator between the name and timestamp in index keys), or `.LABEL` (reserved for prefix labels). `/`-separated segments must not be empty, `.` or `..`, so leading/trailing `/` and `//` are forbidden. Dots within segments (`config.json`, `a..b`) and leading dots (`.hidden`) are allowed. Names are limited to 187 UTF-8 bytes per segment and 512 UTF-8 bytes in total.
- **Deletion markers:** `objects/{name}.{version}.DELETED` logically deletes a version. Within one layer, deletion wins over a live entry for the same name/version. Deletion always targets one version, by name and version. LDS never deletes a name or "the latest version". Deleting every version of a name, or everything under a prefix, needs an explicit request (`batch_delete`'s `all_versions` or `prefixes`, or a CLI flag).
- **Prefix labels:** Callers label exact non-root, store-relative `/`-terminated prefixes, without inheritance. `objects/{prefix without trailing slash}.LABEL.{label}` is replaceable: zero size means present; any other size means removed (LDS writes `DELETED`). Labels contain 1–40 characters from `a-z`, `0-9`, `-` and `_`. The highest layer's state wins, including removals. The store checks a 16-label limit when adding, without locking; readers never truncate. Hierarchical listings attach labels without per-directory requests; flat label listings also include empty labeled prefixes. Label keys can keep ancestor directories visible even after removal. Logical deletion (including `batch_delete`), `purge_staging` and `abandon_stream` leave them intact. Hard deletion covers present and removed label keys whose labeled `/`-terminated prefix starts with its target, including the target itself when it ends in `/`. Labels go last, only after every version was processed without a live skip, failed marker write or failed key. An incomplete version run preserves all labels because they still describe remaining contents.
- **Latest version:** the newest live version after the merge. Deleting the newest version makes the previous live version the latest. An item is missing only when no version is live.
- **Layering:** merge versions across S3 roots; the latest version is chosen by timestamp, then tail. For the same name/version, the higher layer index wins. Writes go to the last layer.
- **Write order:** data → metadata → zero-byte index key, which is the atomic commit point.
- **Streams:** Rust append streams have one writer on one root and an absolute, versioned URI. `append` buffers bytes, `sync` makes nonempty segments durable, and `commit` composes them into an ordinary version before writing metadata and the index. Readers can follow durable bytes before publication.
- **`events/`:** persistent facts about versions, keyed by name and version, with one event type per prefix. `events/stream/{name}.{version}` records stream creation; commit and logical deletion never hide or remove it. Physical removal belongs to the deleter.
- **`staging/`:** scratch space outside the store: `staging/{tail}/{end:020}` holds segments keyed by exclusive end offset, and `staging/{tail}.head` holds identity and a length hint. LDS never deletes staging; commit tags it for cleanup best-effort. The deleter's `purge_staging` removes committed/orphaned staging, keeping uncommitted streams; `abandon_stream` requires the caller to know the writer is gone.
- **Scale: stream, never collect.** A store may hold billions of objects. Anything that walks a listing processes it as a stream:
  - storage `list`/`list_delimited`, the k-way merge across layers, `list`, `list_prefixes`, `get_history`, latest-version lookups, `batch_delete` prefix and all-version expansion, and hard deletion.
  - Memory stays bounded by the number of layers plus one storage page or one fixed-size batch. The local backend alone may read and sort one directory in memory per listing level; nothing above the `Storage` trait may. It never grows with the number of objects, versions, items or directory entries under a prefix.
  - Never collect a listing into a `Vec`, `HashMap`, `HashSet` or `BTreeMap`, and never sort one in memory. Order comes from storage listing order and the k-way merge.
  - An operation's result must not grow with the listing either: stream per-item results, or report counts and a bounded sample.
  - Group consecutive entries instead of collecting them. An item's versions are adjacent in listing order, because names cannot contain `.LDS`.
  - Code that collects a listing is a defect to fix, not a precedent. Plans and reviews treat a new collection as a finding.
  - The reasoning is in [`DESIGN.md`](DESIGN.md#5-scale-stream-never-collect).

## Build and test

Run recipes from the root. Python tests and notebook execution need an installed extension; build it with `make dev` and rebuild after Rust changes. Install the relevant package/test dependencies in your virtual environment too. S3 integration tests and notebooks require AWS credentials and the `test-liminal-ds` bucket; unit tests do not.

Code that starts using a new S3 action must add it to the [S3 permissions](README.md#s3-permissions) table and to CI's IAM role `github-actions-integration-tests` (inline policy `s3-test-liminal-ds`). CI's role lists actions explicitly, so a missing one fails only in CI; gremlins never run S3 tests.

| Target | Runs |
| --- | --- |
| `make check` | Ruff lint and format checks for Python packages and notebooks, plus pyright in the bindings package |
| `make fmt-fix` | Ruff formatting and auto-fixes over the same Python sources |
| `make test` | Rust and bindings unit-test targets; needs the built extension |
| `make rust-test` | Core, storage, backend, hard-delete and CLI unit tests, plus local store and hard-delete tests |
| `make feature-check` | Verify Python excludes hard-delete, the local-only CLI excludes AWS crates, and the CLI builds without default features |
| `make python-test` | Bindings unit tests; needs the built extension |
| `make dev` | Build/install the debug Python extension with maturin |
| `make integration-test` | Ignored Rust integration tests and parallel bindings integration tests; needs extension and S3 access |
| `make notebook-test` | Execute the notebook sources; needs extension, notebook dependencies and S3 access |

Directory instructions give test paths and package-specific commands. Install the Rust `lds` binary with `cargo install --path crates/liminal-ds-cli`. Add `--no-default-features` to build `lds` without S3 or the AWS SDK.

## Versioning and releases

- Git tags are the release-version source of truth; manifests contain `0.0.0` placeholders.
- On every push to `main`, CI's prerelease job derives the next patch from the latest tag and stamps Python package versions as `<next patch>.dev<run number>`, e.g. `0.3.2.dev42`. Cargo versions remain placeholders for prereleases.
- Create a GitHub Release with a `v{VERSION}` tag. A `v*` tag push triggers release publication; CI verifies that the tagged commit is on `main`, then stamps the release version into the two Rust manifests and the bindings' Python manifest.
- After the required checks pass, both publication jobs build `liminal-ds` wheels for Linux x86_64 and macOS arm64 and upload them to CodeArtifact. Rust crates and `liminal-ds-cli` are not published.
- Label PRs `enhancement`, `bug` or `breaking` for categorized release notes, configured in `.github/release.yml`.

## Development workflow

**Prefer small diffs.** Keep each PR focused and reviewable. Split larger features into sequential PRs (core, bindings, then callers/docs as appropriate). Consider splitting changes over roughly 300 lines across unrelated concerns.

1. Create a feature branch from `main`:
   ```bash
   git checkout main && git pull
   git checkout -b <branch-name>
   ```
2. Develop on the branch and commit as you go. Run `make check` and `make test` before pushing.
3. Push and open a PR:
   ```bash
   git push -u origin <branch-name>
   gh pr create --title "<title>" --body "<description>"
   ```
4. Request Copilot review:
   ```bash
   gh pr edit --add-reviewer @copilot
   ```
   Wait for Copilot to finish the review, then fetch the comments:
   ```bash
   gh api repos/{owner}/{repo}/pulls/{number}/comments
   ```
   Address the comments and push fixes. Reply to each addressed comment, then resolve its thread:
   ```bash
   gh api repos/{owner}/{repo}/pulls/{number}/comments/{comment_id}/replies \
     -f body="Fixed — <description of what was changed>"
   gh api graphql -f query='query { repository(owner: "{owner}", name: "{repo}") { pullRequest(number: {number}) { reviewThreads(first: 50) { nodes { id isResolved comments(first: 1) { nodes { body databaseId } } } } } } }'
   gh api graphql -f query='mutation { resolveReviewThread(input: {threadId: "<thread_node_id>"}) { thread { isResolved } } }'
   ```
5. Merge when CI passes:
   ```bash
   gh pr merge --squash
   ```
6. Clean up:
   ```bash
   git checkout main && git pull
   git branch -d <branch-name>
   ```

## Design references

- `DESIGN.md`: design rationale. Read it before changing the key layout, the merge, listings, backends or deletion.
- `README.md`: user documentation.
- `../plans/liminal_ds-*.md`: implementation plans in the shared plans directory.

Check implementation facts against code, manifests, `Makefile` and CI. `DESIGN.md` must describe the code as it is; a contradiction between them is a defect in one or the other.
