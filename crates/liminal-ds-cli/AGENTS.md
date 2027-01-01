# CLI

The Rust `lds` binary supports `ls`, `history`, `info`, `cat`, `layers`,
`lineage`, `get`, `put`, `label`, `rm`, `purge-staging` and `abandon`. Install it with
`cargo install --path crates/liminal-ds-cli`. Add `--no-default-features` to
build `lds` without S3 or the AWS SDK. See the
[root instructions](../../AGENTS.md) for repository-wide workflow.

## Layout and boundaries

- `src/store_choice.rs` owns lazy configuration and store/root selection. Default roots come from repeated `--store` flags, falling back to `stores` in `~/.config/liminal_ds/config.toml`. Absolute item URIs are matched against known roots from both sources. The global `--clock-check <off|warn|error>` overrides the optional top-level `clock_check` config string. Both use `ClockCheck::from_str`; the resolved setting applies to every store. If neither is supplied, core `new` resolves `LDS_CLOCK_CHECK`, then defaults to `warn`.
- `src/commands.rs` owns clap arguments, option checks and store calls.
- `src/output.rs` owns all record shapes and text/JSON rendering, including batch-delete, hard-delete, uncommitted discovery and staging cleanup reports.
- `src/main.rs` dispatches commands and handles exit status. It installs a fixed `WARN` tracing subscriber writing to stderr (no environment filter); warnings never contaminate stdout or JSONL.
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
Uncommitted-stream discovery and staging cleanup also emit JSONL. Other commands
retain their existing JSON shapes; `cat` retains its content output. Streaming
`cat` writes each raw chunk unchanged and flushes it, without decoding, JSON
wrapping, terminal warnings or added newlines.

`rm` requires an explicit target form:

- `lds rm NAME --version V` deletes one version.
- `lds rm NAME --all-versions` deletes every version of that name.
- `lds rm -R PREFIX` deletes all versions under a prefix.
- `lds rm --hard -R PREFIX [--dry-run]` physically deletes a prefix.

Logical `rm -R` and `rm --all-versions` consume the store's `DeleteOutcome`
stream without collecting it. Text output prints `deleted: NAME VERSION` on
stdout or `error: NAME[ VERSION]: message` on stderr. JSONL records have `name`,
`version` (or null), `deleted` (boolean), and `error` (message or null). Both modes
finish with `deleted: N; failed: N` on stderr; per-item failures do not change
the exit code. The output module owns rendering and the bounded counters.

Hard `rm --hard -R` consumes the deleter's version and label outcome stream without
collecting it. The deleter first marks every live version and finishes that
phase, then lists again and never removes a still-live version. Deleted
versions are removed in batches of at most 250: index keys first, then marker,
metadata and data only after successful index removal. Dry runs write nothing
and plan each version's keys, including a live version's prospective marker.
Text mode prints one line per outcome, with failures and skips on stderr;
`--json` prints one JSON line per outcome. Both modes finish with totals on
stderr: removed, planned, skipped, failed, keys deleted and keys failed.
The version totals (removed, planned, skipped and failed) count versions only.
After every version outcome, labels whose `/`-terminated prefix starts with the
target are removed, including present and removed label keys. A `/`-terminated
target includes its own labels and descendants; an empty target covers all.
Label removal is skipped after any live skip, failed marker write or failed
version key: labels stay because they still describe remaining contents. Dry
runs always plan labels. Text renders `removed: label LABEL on PREFIX` or
`planned: label LABEL on PREFIX` on stdout, and `failed: label LABEL on PREFIX`
on stderr, escaping prefixes like item names. JSONL label records have `prefix`,
`label` and `status` (`planned`, `removed` or `failed`). A removed label adds one
to keys deleted, and a failed label adds one to keys failed. Logical deletion,
`purge-staging` and `abandon` do not touch labels.
Per-outcome failures keep the existing exit status; terminal errors propagate.

`lds label PREFIX [--add LABEL]... [--remove LABEL]...` uses the default store.
Each repeatable flag takes one label; mutations print nothing, including with
`--json`. Without flags, it prints one label per line (nothing if empty), or
one JSON object `{"name": PREFIX, "labels": [...]}` with `--json`. Labels apply
only to the exact store-relative, non-root, `/`-terminated prefix; they do not
inherit to descendants.

`lds ls --labels` shows directory labels in short, long (`-l`) and recursive
(`-R`) listings, and works with `-a`, `--limit` and `--json`. Text appends
` [approved, draft]` to labeled directories; unlabeled directories stay plain.
JSON directory records include `labels`, empty when unlabeled. Recursive
listings include labeled prefixes among items in store order; those prefixes
count toward `--limit`.

`lds ls --uncommitted [PREFIX]` lists unpublished streams as a stream. It cannot
be combined with `-l`, `-a`, `-R`, `--limit` or `--labels` (exit code 2).

`lds cat URI` prints an uncommitted stream's durable bytes when URI is absolute
and versioned and `--version` is absent.
`lds cat --range START..END NAME [--version V]` accepts any item target and
prints stored bytes in `[START, END)`, clipped to payload size, without decoding
or decompression. For an absolute, versioned URI with no `--version`, an
uncommitted stream instead uses
`read_range`, clipped to its durable length. Every other ranged target uses
`store.stream`; the CLI writes each chunk as it arrives. Without `--range`,
`cat` retains its current behavior, including content-type rendering for
committed items.

`lds get --range START..END NAME -o FILE [--version V]` uses `store.stream`
and writes each chunk directly to the file, raw and never decoded, then prints
the same output record as an unranged `get`. It cannot read uncommitted append
streams. Both commands use the same `START..END` parser; suffix and open-ended
ranges are not supported. `get` without `--range` keeps its existing behavior.

`lds purge-staging [--dry-run]` cleans staging in the default store.
`lds abandon URI [--dry-run]` abandons one stream; its writer must be gone.
Both use the same per-outcome text/JSONL rendering.

Uncommitted discovery includes open writers, not just abandoned streams. Text
records contain the absolute versioned URI and durable length (or `-` when
staging is missing or broken). JSONL fields are `name`, `version`, `uri`,
`durable_length` (or null), `content_type` and `user_metadata`.
Metadata keys are sorted; content types use the existing CLI representation.

Staging cleanup uses the deleter's `purge_staging` and `abandon_stream` APIs.
Both require exactly one layer and support dry runs. Purging keeps uncommitted
staging and removes only committed/orphaned staging; it never removes start
events or publication keys. Abandoning requires an absolute versioned URI and
an uncommitted stream whose writer is known to be gone. It removes the start
event first, then staging. Neither operation coordinates with active writers.

The `staging` renderer streams outcomes without collecting them. Text identifies
a stream by its write-layer URI when name/version are known, otherwise by tail;
per-stream failures go to stderr. JSONL fields are `tail`, `name`, `version`,
`uri` (null without identity), and `status`: `kept`, `planned` (with `key_count`),
or `removed` / `failed` (both with numeric `keys_deleted`, bounded `failed_keys`
sample and `failed_key_count`). Any nonzero `failed_key_count` makes a removal
`failed` in both formats, including partial and complete failures.
Both modes finish with stderr totals: kept, planned, removed, keys deleted
and keys failed. The removed total counts only successful removals. Failed-key
totals use `failed_key_count`, not sample length.
Per-stream failures retain the existing exit status; terminal errors propagate
only after totals are printed, matching hard deletion.

The version, all-versions and recursive selectors are mutually exclusive.
Versions must be full 59-character timestamp-plus-random-tail strings.
Invalid combinations return exit code 2.

## Checks

Run `cargo test -p liminal-ds-cli --bin lds` for rendering and store-choice
unit tests (`make rust-test` includes them). Run
`cargo test -p liminal-ds-cli --test end_to_end` for argument rejections and local stream commands.
The S3 end-to-end test is
`cargo test -p liminal-ds-cli --test end_to_end -- --ignored`, also included in
`make integration-test`; it requires AWS credentials and `test-liminal-ds`.
Do not run it without authorized S3 access.
