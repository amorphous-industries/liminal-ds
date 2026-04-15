from __future__ import annotations

import sys
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import click
from liminal_ds import LiminalDS

from liminal_ds_cli._commands import cat, get, info, layers, lineage, ls, put, rm

CONFIG_PATH = Path.home() / ".config" / "liminal_ds" / "config.toml"


def _load_config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        return {}
    with CONFIG_PATH.open("rb") as f:
        return tomllib.load(f)


def _all_stores(cli_stores: tuple[str, ...]) -> list[str]:
    """Return ALL known store roots: config file stores + --store flags (deduplicated)."""
    config = _load_config()
    config_stores = config.get("stores", [])
    if not isinstance(config_stores, list) or not all(isinstance(s, str) for s in config_stores):
        click.echo(f"Error: 'stores' in {CONFIG_PATH} must be a list of strings.", err=True)
        sys.exit(1)
    seen: set[str] = set()
    result: list[str] = []
    for s in list(config_stores) + list(cli_stores):
        if s not in seen:
            seen.add(s)
            result.append(s)
    return result


def _resolve_stores(cli_stores: tuple[str, ...]) -> list[str]:
    """Return the store list from --store flags, falling back to config file."""
    if cli_stores:
        return list(cli_stores)
    config = _load_config()
    stores = config.get("stores", [])
    if not isinstance(stores, list) or not all(isinstance(s, str) for s in stores):
        click.echo(f"Error: 'stores' in {CONFIG_PATH} must be a list of strings.", err=True)
        sys.exit(1)
    return stores


def _s3_root_to_lds_path(s3_root: str) -> tuple[str, str] | None:
    """Convert 's3://bucket/prefix' to ('bucket', 'prefix').

    Returns None if the URL can't be parsed.
    """
    parsed = urlparse(s3_root)
    if parsed.scheme != "s3" or not parsed.hostname:
        return None
    prefix = parsed.path.lstrip("/").rstrip("/")
    return (parsed.hostname, prefix)


def _match_uri_to_store(uri: str, store_roots: list[str]) -> str | None:
    """Find the store root that best matches a lds:// URI (longest prefix wins).

    Returns the matching s3:// root, or None if no store matches.
    """
    parsed = urlparse(uri.split("?")[0])  # strip ?version=...
    if parsed.scheme != "lds" or not parsed.hostname:
        return None

    uri_bucket = parsed.hostname
    uri_path = parsed.path.lstrip("/")  # "prefix/item/name"

    best_root: str | None = None
    best_prefix_len = -1

    for root in store_roots:
        parts = _s3_root_to_lds_path(root)
        if parts is None:
            continue
        root_bucket, root_prefix = parts

        if uri_bucket != root_bucket:
            continue

        # Check that the URI path starts with the store prefix.
        if root_prefix == "":
            # Bucket-only store matches everything in that bucket.
            if best_prefix_len < 0:
                best_root = root
                best_prefix_len = 0
        elif uri_path == root_prefix or uri_path.startswith(root_prefix + "/"):
            if len(root_prefix) > best_prefix_len:
                best_root = root
                best_prefix_len = len(root_prefix)

    return best_root


class _LazyStore:
    """Defers LiminalDS construction until first access."""

    def __init__(self, cli_stores: tuple[str, ...]) -> None:
        self._cli_stores = cli_stores
        self._default_store: LiminalDS | None = None
        self._uri_stores: dict[str, LiminalDS] = {}

    @property
    def store(self) -> LiminalDS:
        """Default store from --store / config file."""
        if self._default_store is None:
            stores = _resolve_stores(self._cli_stores)
            if not stores:
                click.echo(
                    f"Error: No stores configured. Use --store or add stores to {CONFIG_PATH}.",
                    err=True,
                )
                sys.exit(1)
            self._default_store = LiminalDS(stores)
        return self._default_store

    def store_for_uri(self, uri: str) -> LiminalDS | None:
        """If uri is a lds:// URI, return a store matched from all known roots.

        Returns None if the URI is not absolute or no store matches.
        """
        if not uri.startswith("lds://"):
            return None

        all_roots = _all_stores(self._cli_stores)
        matched = _match_uri_to_store(uri, all_roots)
        if matched is None:
            return None

        if matched not in self._uri_stores:
            self._uri_stores[matched] = LiminalDS([matched])
        return self._uri_stores[matched]


@click.group()
@click.option(
    "--store",
    "-s",
    multiple=True,
    help="S3 root URI (repeatable). Overrides config file.",
)
@click.option("--json", "json_output", is_flag=True, help="Machine-readable JSON output.")
@click.version_option(package_name="liminal-ds-cli")
@click.pass_context
def cli(ctx: click.Context, store: tuple[str, ...], json_output: bool) -> None:
    """Explore and manage a LiminalDS store."""
    ctx.ensure_object(dict)
    ctx.obj["json_output"] = json_output
    ctx.obj["_lazy"] = _LazyStore(store)


cli.add_command(ls)
cli.add_command(cat)
cli.add_command(get)
cli.add_command(info)
cli.add_command(put)
cli.add_command(rm)
cli.add_command(layers)
cli.add_command(lineage)


def get_store(ctx: click.Context) -> LiminalDS:
    """Retrieve the default LiminalDS instance."""
    return ctx.obj["_lazy"].store


def get_store_for_name(ctx: click.Context, name: str) -> LiminalDS:
    """Return the store to use for *name*.

    If *name* is a ``lds://`` URI that matches a known store root,
    returns a single-layer store for that root (URI takes precedence).
    Otherwise falls back to the default store.
    """
    lazy: _LazyStore = ctx.obj["_lazy"]
    uri_store = lazy.store_for_uri(name)
    if uri_store is not None:
        return uri_store
    return lazy.store


def main() -> None:
    cli()
