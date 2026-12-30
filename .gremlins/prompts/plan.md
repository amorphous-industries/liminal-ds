<!-- placeholders: plan, instructions -->
You are creating an implementation plan for a single gremlin.

## Where to write

Write your final plan to the file at `{plan}`. This file does not exist yet — you are creating it.

## Instructions

{instructions}

## Gather context

Read any relevant source files to understand the existing code and identify what needs to change.

## Plan anatomy

Write the plan following the structure below. The gremlin explores the repo, reads the code, and figures out the specific files and edits — the plan gives it the destination, not driving directions.

### 1. Goal (one sentence)

What changes and why. If the motivation requires more than a sentence, give it its own short section, but keep it tight.

### 2. Changes

Describe the changes at the level of crates, packages, and modules — not individual files, line numbers, or diffs. The repo's own AGENTS.md files already document what each piece is for; the plan says what happens to them.

Each change names a crate, package, or module and describes the general transformation:

- **Good:** "Add a `get_history` method to `LiminalDS` in the `liminal-ds` crate. Expose it through the `liminal-ds-py` bindings and their type stubs. The `lds history` command in `liminal-ds-cli` calls it instead of filtering `list` output itself."
- **Avoid:** "Edit `crates/liminal-ds-cli/python/liminal_ds_cli/_commands.py` line 31: replace the `list` call with `get_history`."

The gremlin reads the code and discovers which specific files need editing. Giving it a file-by-file script is both wasteful and counterproductive.

### 3. Constraints and guardrails

Non-obvious rules the gremlin must respect — gotchas that wouldn't be apparent from reading the code or the project's AGENTS.md files:

- "Must handle None inputs" (when the type system won't catch it)
- "No backward-compatibility shims" (project convention)
- "Errors must surface as `LiminalDsError` variants, mapped to Python exceptions the way the bindings already do" (consistency)
- "The S3 key layout must not change; existing stores must stay readable" (compatibility)
- "Don't touch `liminal-ds-deleter`" (intentional exclusion)

Omit constraints that are already obvious from the code or project conventions.

### 4. Verification

How to know the work is done, in behavioral terms. The project already has `make test` and `make check` (unit tests and Python lint only; S3 integration tests do not run in a gremlin); describe what correctness looks like:

- What behavior should hold when the work is done
- Any new promise the system makes that deserves a permanent test. Often there is none.
- Any non-obvious verification step that `make test` won't catch, such as behavior only an S3 integration test can show

Don't list test files or test commands — describe what "correct" means, not how to run the suite.

## Rules

- **No design options.** State what will be done. If the approach isn't obvious enough to commit to in writing, the plan isn't ready.
- **One gremlin's worth.** The plan must be completable in one gremlin invocation. If the work is too large, say so.
- **Not a change script.** Do not list files, line numbers, or diffs. Describe at the level of crates, packages, and modules.

Start the plan with a `# Title` H1 header that concisely summarizes the work.