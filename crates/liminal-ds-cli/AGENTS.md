# CLI

The Rust `lds` binary supports `ls`, `history`, `info`, `cat`, `layers`,
`lineage`, `get`, `put` and `rm`. Install it with
`cargo install --path crates/liminal-ds-cli`. Add `--no-default-features` to
build `lds` without S3 or the AWS SDK. See the
[root instructions](../../AGENTS.md) for repository-wide workflow.

## Layout and boundaries

- `src/store_choice.rs` owns lazy configuration and store/root selection. Default roots come from repeated `--store` flags, falling back to `stores` in `~/.config/liminal_ds/config.toml`. Absolute item URIs are matched against known roots from both sources.
- `src/commands.rs` owns clap arguments, option checks and store calls.
- `src/output.rs` owns all record shapes and text/JSON rendering, including batch-delete and hard-delete reports.
- `src/main.rs` dispatches commands and handles exit status.
- Store access, URIs and codecs belong to `liminal_ds`; physical deletion belongs to the Rust `liminal_ds_deleter` crate. Use only their public APIs; the CLI must not talk directly to S3.

The output contract preserves field order, ASCII-escaped JSON, Python-style
timestamps and dict/boolean cells, and table padding. Deliberate differences
from the original CLI are clap help/version, `Error:` messages instead of
tracebacks, Arrow type/cell display, URI-sorted lineage, and the corrected
Feather get/put and compression handling.

`history` displays versions oldest first. `--limit N` selects the oldest N;
`--last N` selects the newest N, still displayed oldest first. Both accept
positive unsigned integers and are mutually exclusive.

With `--json`, `ls`, `history`, `rm -R`, `rm --all-versions` and `rm --hard -R` emit JSONL:
one JSON object per line, with no array wrapper and no output for empty results.
Other commands retain their existing JSON shapes; `cat` retains its content output.

`rm` requires an explicit target form:

- `lds rm NAME --version V` deletes one version.
- `lds rm --id UUID` deletes one version by UUID on the default store.
- `lds rm NAME --all-versions` deletes every version of that name.
- `lds rm -R PREFIX` deletes all versions under a prefix.
- `lds rm --hard -R PREFIX [--dry-run]` physically deletes a prefix.

Logical `rm -R` and `rm --all-versions` consume the store's `DeleteOutcome`
stream without collecting it. Text output prints `deleted: NAME VERSION` on
stdout or `error: NAME[ VERSION]: message` on stderr. JSONL records have `name`,
`version` (or null), `deleted` (boolean), and `error` (message or null). Both modes
finish with `deleted: N; failed: N` on stderr; per-item failures do not change
the exit code. The output module owns rendering and the bounded counters.

Hard `rm --hard -R` consumes the deleter's per-version outcome stream without
collecting it. The deleter first marks every live version and finishes that
phase, then lists again and never removes a still-live version. Deleted
versions are removed in batches of at most 250: index keys first, then marker,
metadata and data only after successful index removal. Dry runs write nothing
and plan each version's keys, including a live version's prospective marker.
Text mode prints one line per outcome, with failures and skips on stderr;
`--json` prints one JSON line per outcome. Both modes finish with totals on
stderr: removed, planned, skipped, failed, keys deleted and keys failed.
Per-version failures keep the existing exit status; terminal errors propagate.

The version, ID, all-versions and recursive selectors are mutually exclusive;
`--id` takes no NAME. Invalid combinations return exit code 2.

## Checks

Run `cargo test -p liminal-ds-cli --bin lds` for rendering and store-choice
unit tests (`make rust-test` includes them). Run
`cargo test -p liminal-ds-cli --test end_to_end` for rejected `rm` forms.
The S3 end-to-end test is
`cargo test -p liminal-ds-cli --test end_to_end -- --ignored`, also included in
`make integration-test`; it requires AWS credentials and `test-liminal-ds`.
Do not run it without authorized S3 access.
