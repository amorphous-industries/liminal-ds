from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ItemDeleteDetail:
    """Details about one logically distinct item that was hard-deleted."""

    name: str
    versions_found: int
    s3_keys_targeted: int
    logical_delete_performed: bool


@dataclass
class HardDeleteResult:
    """Result of a hard_delete operation."""

    target: str
    items: list[ItemDeleteDetail] = field(default_factory=list)
    total_s3_keys_deleted: int = 0
    total_s3_keys_failed: int = 0
    failed_keys: list[str] = field(default_factory=list)
    dry_run: bool = False
    errors: list[str] = field(default_factory=list)
