from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any

import click

from liminal_ds_cli._output import (
    emit_hard_delete_result,
    emit_item_line,
    emit_items,
    emit_json,
    emit_metadata,
    warn_binary_tty,
)


def _default_store(ctx: click.Context) -> Any:
    from liminal_ds_cli import get_store

    return get_store(ctx)


def _store_for(ctx: click.Context, name: str) -> Any:
    from liminal_ds_cli import get_store_for_name

    return get_store_for_name(ctx, name)


def _run(coro_or_fn: Any) -> Any:
    if callable(coro_or_fn):

        async def _wrap() -> Any:
            return await coro_or_fn()

        return asyncio.run(_wrap())
    return asyncio.run(coro_or_fn)


# ---------------------------------------------------------------------------
# ls
# ---------------------------------------------------------------------------


@click.command()
@click.argument("prefix", required=False, default=None)
@click.option("-l", "long", is_flag=True, help="Long format (fetch full metadata).")
@click.option("-a", "--include-deleted", "all_", is_flag=True, help="Include deleted items.")
@click.option("-R", "--recursive", is_flag=True, help="List all items recursively.")
@click.option("--versions", "versions_name", default=None, help="List all versions of NAME.")
@click.option("--limit", type=int, default=None, help="Max items to show.")
@click.pass_context
def ls(
    ctx: click.Context,
    prefix: str | None,
    long: bool,
    all_: bool,
    recursive: bool,
    versions_name: str | None,
    limit: int | None,
) -> None:
    """List items in the store.

    Shows the first level of hierarchy by default, like `aws s3 ls`.
    Use -R for a full recursive listing.
    """
    json_output = ctx.obj["json_output"]

    if versions_name is not None:
        store = _store_for(ctx, versions_name)
    elif prefix is not None:
        store = _store_for(ctx, prefix)
    else:
        store = _default_store(ctx)

    if not recursive and not all_ and versions_name is None:
        # Non-recursive without -a: use list_prefixes (S3 delimiter) for
        # the hierarchy, then fetch metadata only for displayed leaf items
        # when -l is set.  This avoids the expensive recursive list +
        # per-object HEAD that the old path performed.

        async def _hierarchy_prefixes() -> None:
            if json_output:
                # JSON needs the full structure before emitting.
                dirs: list[str] = []
                leaves: list[str] = []
                async for entry in store.list_prefixes(prefix=prefix):
                    if entry.endswith("/"):
                        dirs.append(entry)
                    else:
                        leaves.append(entry)
                if limit is not None:
                    if len(dirs) >= limit:
                        dirs = dirs[:limit]
                        leaves = []
                    else:
                        leaves = leaves[: limit - len(dirs)]
                json_entries: list[dict] = [
                    {"name": d, "type": "prefix"} for d in dirs
                ]
                if long and leaves:
                    results = await store.batch_get_metadata(leaves)
                    json_entries.extend(
                        r for r in results if not isinstance(r, Exception)
                    )
                else:
                    json_entries.extend({"name": leaf} for leaf in leaves)
                emit_json(json_entries)
                return

            # Streaming text output: print dirs immediately, collect
            # leaves for a batch metadata fetch when -l is set.
            count = 0
            leaves: list[str] = []
            async for entry in store.list_prefixes(prefix=prefix):
                if limit is not None and count >= limit:
                    break
                if entry.endswith("/"):
                    click.echo(entry)
                    count += 1
                else:
                    leaves.append(entry)

            if limit is not None:
                leaves = leaves[: limit - count]

            if long and leaves:
                results = await store.batch_get_metadata(leaves)
                leaf_metadata = [
                    r for r in results if not isinstance(r, Exception)
                ]
                emit_items(leaf_metadata, long=True, json_output=False)
            else:
                for leaf in leaves:
                    click.echo(leaf)

        _run(_hierarchy_prefixes())
        return

    if recursive or versions_name is not None:
        # Streaming path: print each item as it arrives.

        async def _stream_items() -> None:
            if versions_name is not None:
                aiter = store.get_history(
                    versions_name,
                    fetch_metadata=long,
                    include_deleted=all_,
                )
            else:
                aiter = store.list(
                    prefix=prefix, include_deleted=all_, fetch_metadata=long,
                )

            if json_output:
                items: list[dict[str, Any]] = []
                async for entry in aiter:
                    items.append(entry)
                    if limit and len(items) >= limit:
                        break
                emit_json(items)
            else:
                count = 0
                async for entry in aiter:
                    emit_item_line(entry, long=long)
                    count += 1
                    if limit and count >= limit:
                        break

        _run(_stream_items())
        return

    # Non-recursive with -a (include_deleted): list_prefixes doesn't
    # support deletion markers, so fall back to list() + hierarchy grouping.

    async def _ls() -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        async for entry in store.list(prefix=prefix, include_deleted=all_, fetch_metadata=long):
            items.append(entry)
            if limit and len(items) >= limit:
                break
        return items

    items = _run(_ls())
    _emit_hierarchy(items, prefix, long=long, json_output=json_output, limit=limit)


def _emit_hierarchy(
    items: list[dict[str, Any]],
    prefix: str | None,
    *,
    long: bool,
    json_output: bool,
    limit: int | None = None,
) -> None:
    """Group items into first-level entries and directory prefixes."""
    # Normalize prefix so we can strip it from names.
    strip = (prefix.rstrip("/") + "/") if prefix else ""

    dirs: dict[str, None] = {}  # ordered set of directory prefixes
    leaves: list[dict[str, Any]] = []

    for item in items:
        name = item.get("name", "")
        if strip:
            if name.startswith(strip):
                relative = name[len(strip) :]
            else:
                # Exact match or doesn't fall under the prefix — treat as leaf.
                leaves.append(item)
                continue
        else:
            relative = name
        slash = relative.find("/")
        if slash == -1:
            # Leaf item at this level.
            leaves.append(item)
        else:
            # Directory prefix — take the first component.
            dir_name = relative[: slash + 1]
            full_dir = strip + dir_name
            dirs[full_dir] = None

    # Apply limit to the displayed entries (dirs + leaves combined).
    dir_list = list(dirs)
    if limit is not None:
        total = len(dir_list) + len(leaves)
        if total > limit:
            # Directories are shown first; cap them, then cap remaining leaves.
            if len(dir_list) >= limit:
                dir_list = dir_list[:limit]
                leaves = []
            else:
                leaves = leaves[: limit - len(dir_list)]

    if json_output:
        entries: list[dict[str, Any]] = [{"name": d, "type": "prefix"} for d in dir_list]
        entries.extend(item for item in leaves)
        emit_json(entries)
        return

    # Print directories first, then leaf items.
    for d in dir_list:
        click.echo(d)
    if leaves:
        emit_items(leaves, long=long, json_output=False)


# ---------------------------------------------------------------------------
# cat
# ---------------------------------------------------------------------------


@click.command()
@click.argument("name")
@click.option("--version", "version_", default=None, help="LDS timestamp.")
@click.pass_context
def cat(ctx: click.Context, name: str, version_: str | None) -> None:
    """Print item content to stdout."""
    store = _store_for(ctx, name)
    json_output = ctx.obj["json_output"]

    data, meta = _run(lambda: store.get(name, version=version_))
    content_type = meta.get("content_type", {})
    ct = content_type.get("type", "") if isinstance(content_type, dict) else str(content_type)

    if json_output:
        if ct == "json":
            emit_json({"data": data, "metadata": meta})
        elif ct == "feather":
            emit_json({"data": _feather_summary(data), "metadata": meta})
        else:
            emit_json({"data": f"<{len(data)} bytes>", "metadata": meta})
        return

    if ct == "json":
        click.echo(json.dumps(data, indent=2))
    elif ct == "feather":
        _print_feather(data)
    else:
        warn_binary_tty()
        sys.stdout.buffer.write(data if isinstance(data, bytes) else bytes(data))


# ---------------------------------------------------------------------------
# get
# ---------------------------------------------------------------------------


@click.command()
@click.argument("name")
@click.option("--version", "version_", default=None, help="LDS timestamp.")
@click.option("-o", "--output", "output_path", required=True, help="Output file path.")
@click.pass_context
def get(ctx: click.Context, name: str, version_: str | None, output_path: str) -> None:
    """Download item data to a file."""
    store = _store_for(ctx, name)
    json_output = ctx.obj["json_output"]

    data, meta = _run(lambda: store.get(name, version=version_))
    content_type = meta.get("content_type", {})
    ct = content_type.get("type", "") if isinstance(content_type, dict) else str(content_type)

    path = Path(output_path)
    if ct == "json":
        path.write_text(json.dumps(data, indent=2))
    elif isinstance(data, bytes):
        path.write_bytes(data)
    else:
        path.write_bytes(bytes(data))

    if json_output:
        emit_json({"file": str(path), "metadata": meta})
    else:
        click.echo(f"wrote {path} ({meta.get('size', '?')} bytes)")


# ---------------------------------------------------------------------------
# info
# ---------------------------------------------------------------------------


@click.command()
@click.argument("name")
@click.option("--version", "version_", default=None, help="LDS timestamp.")
@click.pass_context
def info(ctx: click.Context, name: str, version_: str | None) -> None:
    """Show metadata without downloading data."""
    store = _store_for(ctx, name)
    json_output = ctx.obj["json_output"]

    if version_ and "?" in name:
        raise click.UsageError("Cannot use --version when NAME already contains a query string.")

    uri = name
    if version_:
        uri = f"{name}?version={version_}"

    meta = _run(lambda: store.get_metadata(uri))
    emit_metadata(meta, json_output)


# ---------------------------------------------------------------------------
# put
# ---------------------------------------------------------------------------


_EXT_TO_CONTENT_TYPE = {
    ".json": "json",
    ".feather": "feather",
    ".arrow": "feather",
}


@click.command()
@click.argument("name")
@click.argument("file", required=False, default=None)
@click.option(
    "--content-type",
    "content_type",
    type=click.Choice(["json", "feather", "binary"]),
    default=None,
    help="Content type. Inferred from file extension if omitted.",
)
@click.option(
    "--compression",
    type=click.Choice(["none", "lz4", "zstd"]),
    default=None,
    help="Compression codec.",
)
@click.option("--user-metadata", default=None, help="JSON string for user_metadata.")
@click.pass_context
def put(
    ctx: click.Context,
    name: str,
    file: str | None,
    content_type: str | None,
    compression: str | None,
    user_metadata: str | None,
) -> None:
    """Store data from FILE or stdin."""
    store = _store_for(ctx, name)
    json_output = ctx.obj["json_output"]

    # Read data.
    if file is None or file == "-":
        if file is None and sys.stdin.isatty():
            click.echo("Reading from stdin (press Ctrl-D when done)...", err=True)
        raw = sys.stdin.buffer.read()
        file = None  # normalize "-" to None for extension inference below
    else:
        path = Path(file)
        if not path.exists():
            raise click.BadParameter(f"Path '{file}' does not exist.", param_hint="'FILE'")
        raw = path.read_bytes()

    # Infer content type from file extension if not specified.
    if content_type is None and file is not None:
        ext = Path(file).suffix.lower()
        content_type = _EXT_TO_CONTENT_TYPE.get(ext)
    if content_type is None:
        content_type = "binary"

    if user_metadata:
        try:
            um = json.loads(user_metadata)
        except json.JSONDecodeError as exc:
            raise click.BadParameter("Invalid JSON for --user-metadata.") from exc
    else:
        um = None

    kwargs: dict[str, Any] = {"user_metadata": um}
    if compression is not None:
        kwargs["compression"] = compression

    if content_type == "json":
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            source = f"file '{file}'" if file is not None else "stdin"
            raise click.ClickException(f"Invalid JSON from {source}.") from exc
        meta = _run(lambda: store.put_json(name, data, **kwargs))
    else:
        meta = _run(lambda: store.put(name, raw, content_type, **kwargs))

    emit_metadata(meta, json_output)


# ---------------------------------------------------------------------------
# rm
# ---------------------------------------------------------------------------


@click.command()
@click.argument("name", required=False, default=None)
@click.option("--version", "version_", default=None, help="LDS timestamp.")
@click.option("-R", "--recursive", is_flag=True, help="Delete all items under NAME as a prefix.")
@click.option("--hard", is_flag=True, help="Hard delete (physical S3 removal).")
@click.option("--dry-run", is_flag=True, help="Preview hard deletion without mutating.")
@click.option("--concurrency", type=int, default=None, help="Concurrency for recursive delete.")
@click.pass_context
def rm(
    ctx: click.Context,
    name: str | None,
    version_: str | None,
    recursive: bool,
    hard: bool,
    dry_run: bool,
    concurrency: int | None,
) -> None:
    """Delete items from the store.

    \b
    lds rm NAME                       Soft-delete the latest version.
    lds rm NAME --version TIMESTAMP   Soft-delete a specific version.
    lds rm -R PREFIX                  Soft-delete all items under PREFIX.
    lds rm --hard -R PREFIX           Hard-delete all items under PREFIX (physical S3 removal).
    """
    json_output = ctx.obj["json_output"]

    if name is None:
        raise click.UsageError("NAME is required.")

    if dry_run and not hard:
        raise click.UsageError("--dry-run can only be used with --hard.")

    if hard and not recursive:
        raise click.UsageError(
            "--hard requires -R/--recursive (hard delete operates as a prefix match)."
        )

    if version_ and (recursive or hard):
        raise click.UsageError("--version cannot be combined with -R/--recursive or --hard.")

    store = _store_for(ctx, name)

    if hard:
        _rm_hard(store, name, dry_run, json_output)
    elif recursive:
        _rm_recursive(store, name, concurrency, json_output)
    else:
        _run(lambda: store.delete(name, version=version_))
        if json_output:
            emit_json({"deleted": name, "version": version_})
        else:
            suffix = f" (version {version_})" if version_ else ""
            click.echo(f"deleted: {name}{suffix}")


def _rm_recursive(
    store: Any,
    prefix: str,
    concurrency: int | None,
    json_output: bool,
) -> None:
    kwargs: dict[str, Any] = {}
    if concurrency is not None:
        kwargs["concurrency"] = concurrency
    result = _run(lambda: store.batch_delete(prefixes=[prefix], **kwargs))
    if json_output:
        emit_json(result)
    else:
        for n in result.get("deleted", []):
            click.echo(f"deleted: {n}")
        for n, msg in result.get("errors", []):
            click.echo(f"error: {n}: {msg}", err=True)


def _rm_hard(store: Any, target: str, dry_run: bool, json_output: bool) -> None:
    from liminal_ds_deleter import hard_delete

    result = _run(lambda: hard_delete(store, target, dry_run=dry_run))
    emit_hard_delete_result(result, json_output)


# ---------------------------------------------------------------------------
# layers
# ---------------------------------------------------------------------------


@click.command()
@click.pass_context
def layers(ctx: click.Context) -> None:
    """Show configured store layers."""
    store = _default_store(ctx)
    json_output = ctx.obj["json_output"]

    layer_list = store.layers
    if json_output:
        emit_json(layer_list)
    else:
        for layer in layer_list:
            click.echo(layer)


# ---------------------------------------------------------------------------
# lineage
# ---------------------------------------------------------------------------


@click.command()
@click.argument("name")
@click.option("--version", "version_", default=None, help="LDS timestamp.")
@click.option("--depth", type=int, default=None, help="Max hops to follow.")
@click.option("--check-fresh", is_flag=True, help="Check if each item is at latest version.")
@click.pass_context
def lineage(
    ctx: click.Context,
    name: str,
    version_: str | None,
    depth: int | None,
    check_fresh: bool,
) -> None:
    """Trace data provenance via parent metadata."""
    from liminal_ds import get_lineage

    store = _store_for(ctx, name)
    json_output = ctx.obj["json_output"]

    kwargs: dict[str, Any] = {}
    if version_ is not None:
        kwargs["version"] = version_
    if depth is not None:
        kwargs["depth"] = depth
    if check_fresh:
        kwargs["check_fresh"] = True

    graph = _run(lambda: get_lineage([store], name, **kwargs))

    if json_output:
        emit_json(graph)
        return

    # Human-readable: show each node with its parents and children.
    for uri, node in graph.items():
        meta = node.get("metadata", {})
        click.echo(f"{uri}")
        click.echo(f"  version:  {meta.get('version', '?')}")
        if node.get("latest_version"):
            fresh = "yes" if meta.get("version") == node["latest_version"] else "no"
            click.echo(f"  fresh:    {fresh} (latest: {node['latest_version']})")
        parents = node.get("parents", [])
        if parents:
            click.echo(f"  parents:  {', '.join(parents)}")
        children = node.get("children", [])
        if children:
            click.echo(f"  children: {', '.join(children)}")
        click.echo()


# ---------------------------------------------------------------------------
# Feather helpers
# ---------------------------------------------------------------------------


def _feather_summary(data: Any) -> dict[str, Any]:
    """Build a JSON-friendly summary of a feather RecordBatch."""
    try:
        return {
            "num_rows": data.num_rows,
            "num_columns": data.num_columns,
            "schema": [{"name": field.name, "type": str(field.type)} for field in data.schema],
        }
    except Exception:
        return {"repr": repr(data)}


def _print_feather(data: Any) -> None:
    """Print a human-readable summary of a feather RecordBatch."""
    try:
        click.echo(f"rows: {data.num_rows}  columns: {data.num_columns}")
        click.echo()
        for field in data.schema:
            click.echo(f"  {field.name}: {field.type}")
    except Exception:
        click.echo(repr(data))
