from __future__ import annotations

import datetime
import json
import sys
from typing import Any

import click


def _serialize(obj: Any) -> Any:
    """Make an object JSON-serializable."""
    if isinstance(obj, datetime.datetime):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return f"<{len(obj)} bytes>"
    return repr(obj)


def emit_json(data: Any) -> None:
    """Write JSON to stdout."""
    click.echo(json.dumps(data, indent=2, default=_serialize))


def emit_table(rows: list[dict[str, Any]], columns: list[str]) -> None:
    """Print a simple aligned table to stdout."""
    if not rows:
        return

    # Compute column widths.
    widths = {col: len(col) for col in columns}
    str_rows: list[dict[str, str]] = []
    for row in rows:
        str_row = {}
        for col in columns:
            val = row.get(col, "")
            s = str(val) if val is not None else ""
            str_row[col] = s
            widths[col] = max(widths[col], len(s))
        str_rows.append(str_row)

    # Header.
    header = "  ".join(col.upper().ljust(widths[col]) for col in columns)
    click.echo(header)

    # Rows.
    for str_row in str_rows:
        line = "  ".join(str_row[col].ljust(widths[col]) for col in columns)
        click.echo(line)


class StreamingTable:
    """Streams table rows, sizing columns from the first batch."""

    def __init__(self, columns: list[str]) -> None:
        self._columns = columns
        self._widths: dict[str, int] = {col: len(col) for col in columns}
        self._header_printed = False
        self._buffer: list[dict[str, str]] = []

    def _stringify(self, row: dict[str, Any]) -> dict[str, str]:
        str_row: dict[str, str] = {}
        for col in self._columns:
            val = row.get(col, "")
            str_row[col] = str(val) if val is not None else ""
        return str_row

    def _format_row(self, str_row: dict[str, str]) -> str:
        return "  ".join(str_row[col].ljust(self._widths[col]) for col in self._columns)

    def _flush_buffer(self) -> None:
        header = "  ".join(
            col.upper().ljust(self._widths[col]) for col in self._columns
        )
        click.echo(header)
        self._header_printed = True
        for str_row in self._buffer:
            click.echo(self._format_row(str_row))
        self._buffer.clear()

    def add(self, row: dict[str, Any]) -> None:
        """Add a row. Buffered rows are flushed after :meth:`freeze`."""
        str_row = self._stringify(row)
        if not self._header_printed:
            for col in self._columns:
                self._widths[col] = max(self._widths[col], len(str_row[col]))
            self._buffer.append(str_row)
        else:
            click.echo(self._format_row(str_row))

    def freeze(self) -> None:
        """Lock column widths and flush buffered rows."""
        if not self._header_printed and self._buffer:
            self._flush_buffer()


def emit_metadata(meta: dict[str, Any], json_output: bool) -> None:
    """Display a single metadata dict."""
    if json_output:
        emit_json(meta)
        return

    for key in (
        "name",
        "version",
        "uri",
        "id",
        "size",
        "content_type",
        "written_at",
        "user_metadata",
        "is_deleted",
    ):
        if key in meta:
            val = meta[key]
            if isinstance(val, datetime.datetime):
                val = val.isoformat()
            elif isinstance(val, dict):
                val = json.dumps(val, default=_serialize)
            click.echo(f"{key}: {val}")


def _item_columns(long: bool) -> list[str]:
    if long:
        return ["name", "version", "size", "content_type", "written_at"]
    return ["name", "version"]


def emit_items(items: list[dict[str, Any]], long: bool, json_output: bool) -> None:
    """Display a list of items from ls or versions."""
    if json_output:
        emit_json(items)
        return

    if not items:
        return

    # Filter columns to only those present in the data.
    present = [c for c in _item_columns(long) if c in items[0]]
    emit_table(items, present)


def emit_hard_delete_result(result: Any, json_output: bool) -> None:
    """Display a HardDeleteResult."""
    if json_output:
        emit_json(
            {
                "target": result.target,
                "dry_run": result.dry_run,
                "items": [
                    {
                        "name": item.name,
                        "versions_found": item.versions_found,
                        "s3_keys_targeted": item.s3_keys_targeted,
                        "logical_delete_performed": item.logical_delete_performed,
                    }
                    for item in result.items
                ],
                "total_s3_keys_deleted": result.total_s3_keys_deleted,
                "total_s3_keys_failed": result.total_s3_keys_failed,
                "failed_keys": result.failed_keys,
                "errors": result.errors,
            }
        )
        return

    prefix = "[DRY RUN] " if result.dry_run else ""
    click.echo(f"{prefix}target: {result.target}")
    click.echo()

    if result.items:
        emit_table(
            [
                {
                    "name": item.name,
                    "versions": item.versions_found,
                    "s3_keys": item.s3_keys_targeted,
                    "logical_delete": item.logical_delete_performed,
                }
                for item in result.items
            ],
            ["name", "versions", "s3_keys", "logical_delete"],
        )
        click.echo()

    click.echo(f"s3 keys deleted: {result.total_s3_keys_deleted}")
    if result.total_s3_keys_failed:
        click.echo(f"s3 keys failed: {result.total_s3_keys_failed}", err=True)
    if result.errors:
        for err in result.errors:
            click.echo(f"error: {err}", err=True)


def warn_binary_tty() -> None:
    """Warn if about to write binary to a terminal."""
    if sys.stdout.isatty():
        click.echo(
            "Warning: writing binary data to terminal. Pipe to a file or use `lds get -o FILE`.",
            err=True,
        )
