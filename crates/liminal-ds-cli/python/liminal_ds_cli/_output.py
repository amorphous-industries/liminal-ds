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
    """Aligned table that streams rows to stdout.

    Buffers up to *page_size* rows to determine column widths from the
    first page, then emits all subsequent rows immediately.
    """

    def __init__(self, columns: list[str], page_size: int = 64) -> None:
        self.columns = columns
        self._page_size = page_size
        self._buffer: list[dict[str, str]] = []
        self._widths: dict[str, int] = {col: len(col) for col in columns}
        self._flushed = False

    def _stringify(self, row: dict[str, Any]) -> dict[str, str]:
        sr: dict[str, str] = {}
        for col in self.columns:
            val = row.get(col, "")
            sr[col] = str(val) if val is not None else ""
        return sr

    def _emit_row(self, sr: dict[str, str]) -> None:
        line = "  ".join(sr[col].ljust(self._widths[col]) for col in self.columns)
        click.echo(line)

    def add(self, row: dict[str, Any]) -> None:
        """Add a row.  Flushes the first page once *page_size* is reached."""
        sr = self._stringify(row)
        if not self._flushed:
            self._buffer.append(sr)
            for col in self.columns:
                self._widths[col] = max(self._widths[col], len(sr[col]))
            if len(self._buffer) >= self._page_size:
                self.flush()
        else:
            self._emit_row(sr)

    def flush(self) -> None:
        """Emit the header and any buffered rows.  Safe to call multiple times."""
        if self._flushed:
            return
        self._flushed = True
        if not self._buffer:
            return
        header = "  ".join(col.upper().ljust(self._widths[col]) for col in self.columns)
        click.echo(header)
        for sr in self._buffer:
            self._emit_row(sr)
        self._buffer.clear()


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


def emit_items(items: list[dict[str, Any]], long: bool, json_output: bool) -> None:
    """Display a list of items from ls or versions."""
    if json_output:
        emit_json(items)
        return

    if not items:
        return

    if long:
        columns = ["name", "version", "size", "content_type", "written_at"]
    else:
        columns = ["name", "version"]

    # Filter columns to only those present in the data.
    present = [c for c in columns if c in items[0]]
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
