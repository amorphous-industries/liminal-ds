from __future__ import annotations

import sys
import tomllib
from pathlib import Path
from typing import Any

import click
from liminal_ds import LiminalDS

from liminal_ds_cli._commands import cat, get, info, layers, lineage, ls, put, rm

CONFIG_PATH = Path.home() / ".config" / "liminal_ds" / "config.toml"


def _load_config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        return {}
    with CONFIG_PATH.open("rb") as f:
        return tomllib.load(f)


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


class _LazyStore:
    """Defers LiminalDS construction until first access."""

    def __init__(self, cli_stores: tuple[str, ...]) -> None:
        self._cli_stores = cli_stores
        self._store: LiminalDS | None = None

    @property
    def store(self) -> LiminalDS:
        if self._store is None:
            stores = _resolve_stores(self._cli_stores)
            if not stores:
                click.echo(
                    f"Error: No stores configured. Use --store or add stores to {CONFIG_PATH}.",
                    err=True,
                )
                sys.exit(1)
            self._store = LiminalDS(stores)
        return self._store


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
    """Retrieve the LiminalDS instance, constructing on first use."""
    return ctx.obj["_lazy"].store


def main() -> None:
    cli()
