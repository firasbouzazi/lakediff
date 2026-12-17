"""Diff result model and its renderings (text summary, JSON-ready dict)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa

from lakediff.normalize import IDENTICAL, INCOMPATIBLE


@dataclass
class ColumnComparison:
    name: str  # left name, used everywhere in the report
    right_name: str
    left_type: str
    right_type: str
    status: str  # identical | widened | narrowed | compatible | incompatible
    left_nullable: bool
    right_nullable: bool
    is_key: bool = False


@dataclass
class SchemaResult:
    columns: list[ColumnComparison]
    only_left: list[str] = field(default_factory=list)
    only_right: list[str] = field(default_factory=list)
    excluded: list[str] = field(default_factory=list)

    @property
    def incompatible(self) -> list[ColumnComparison]:
        return [c for c in self.columns if c.status == INCOMPATIBLE]

    @property
    def changed_types(self) -> list[ColumnComparison]:
        return [c for c in self.columns if c.status != IDENTICAL]

    @property
    def nullability_changes(self) -> list[ColumnComparison]:
        return [c for c in self.columns if c.left_nullable != c.right_nullable]

    @property
    def has_differences(self) -> bool:
        return bool(self.only_left or self.only_right or self.incompatible)


@dataclass
class CountResult:
    left: int
    right: int
    source: str  # "metadata" or "scan"

    @property
    def equal(self) -> bool:
        return self.left == self.right


@dataclass
class BucketResult:
    total: int
    mismatched: int


@dataclass
class ColumnProfile:
    column: str
    affected: int
    examples: list[dict[str, Any]]
    hints: list[str]


@dataclass
class DiffResult:
    left: str  # resolved labels, e.g. cat.ns.t@snapshot=1
    right: str
    key: list[str]
    schema: SchemaResult
    counts: CountResult | None = None
    buckets: BucketResult | None = None
    only_left: int = 0
    only_right: int = 0
    changed: int = 0
    duplicate_keys: int = 0
    profiles: list[ColumnProfile] = field(default_factory=list)
    mismatches: pa.Table | None = None
    name: str | None = None

    @property
    def data_identical(self) -> bool:
        counts_ok = self.counts is None or self.counts.equal
        # A mismatched bucket is not a difference by itself: with float_tolerance, values within
        # tolerance can round apart. The row-level step (which then always runs) decides.
        buckets_ok = self.buckets is None or self.buckets.mismatched == 0 or self.mismatches is not None
        rows_ok = not (self.only_left or self.only_right or self.changed or self.duplicate_keys)
        return counts_ok and buckets_ok and rows_ok

    @property
    def identical(self) -> bool:
        return not self.schema.has_differences and self.data_identical

    def summary(self) -> str:
        return render_text(self)

    def to_dict(self) -> dict[str, Any]:
        return render_dict(self)


def render_text(r: DiffResult) -> str:
    """Plain-text summary (the CLI renders the same information with rich)."""
    lines = [f"{r.name + ': ' if r.name else ''}{r.left} vs {r.right}"]
    s = r.schema
    lines.append(f"schema: {'differences' if s.has_differences else 'compatible'}")
    for c in s.changed_types:
        lines.append(f"  {c.name}: {c.left_type} -> {c.right_type} ({c.status})")
    for name in s.only_left:
        lines.append(f"  {name}: only in left")
    for name in s.only_right:
        lines.append(f"  {name}: only in right")
    if r.counts:
        lines.append(f"rows: {r.counts.left:,} vs {r.counts.right:,} ({r.counts.source})")
    return "\n".join(lines)


def render_dict(r: DiffResult) -> dict[str, Any]:
    return {
        "name": r.name,
        "left": r.left,
        "right": r.right,
        "key": r.key,
        "identical": r.identical,
        "schema": {
            "columns": [vars(c) for c in r.schema.columns],
            "only_left": r.schema.only_left,
            "only_right": r.schema.only_right,
            "excluded": r.schema.excluded,
        },
        "counts": vars(r.counts) if r.counts else None,
    }
