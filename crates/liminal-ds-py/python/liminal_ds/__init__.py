from __future__ import annotations

from importlib.metadata import version

from typing import TYPE_CHECKING, Any

from liminal_ds import lineage
from liminal_ds._liminal_ds import (
    LdsUri,
    LiminalDS,
    datetime_to_lds,
    get_lineage,
    lds_to_datetime,
)

if TYPE_CHECKING:
    from typing import TypedDict

    class LineageNode(TypedDict):
        """A single node in the lineage graph returned by :func:`get_lineage`."""

        metadata: dict[str, Any]
        parents: list[str]
        children: list[str]
        latest_version: str | None


__version__ = version("liminal-ds")

__all__ = [
    "LiminalDS",
    "LdsUri",
    "LineageNode",
    "__version__",
    "lds_to_datetime",
    "datetime_to_lds",
    "get_lineage",
    "lineage",
]
