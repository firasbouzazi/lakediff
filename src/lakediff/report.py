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
    notes: list[str] = field(default_factory=list)  # e.g. "left: read 2 of 30 partitions (where)"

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


PASS, WARN, DIFF = "PASS", "WARN", "DIFF"


@dataclass
class ReportLine:
    status: str | None  # PASS / WARN / DIFF, or None for a detail line
    text: str


def _plural(n: int, word: str) -> str:
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def _fmt(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return repr(value)
    return str(value)


def build_report(r: DiffResult) -> list[ReportLine]:
    """The report as status lines; render_text and the CLI style the same lines."""
    out = [ReportLine(None, f"{r.name + ': ' if r.name else ''}{r.left} vs {r.right}")]

    s = r.schema
    notes = []
    for status in ("widened", "narrowed", "compatible"):
        n = sum(c.status == status for c in s.columns)
        if n:
            notes.append(f"{_plural(n, 'type')} {status}")
    if s.nullability_changes:
        notes.append(_plural(len(s.nullability_changes), "nullability change"))
    suffix = f" ({', '.join(notes)})" if notes else ""
    if s.has_differences:
        problems = []
        if s.only_left:
            problems.append(f"{_plural(len(s.only_left), 'column')} only in left")
        if s.only_right:
            problems.append(f"{_plural(len(s.only_right), 'column')} only in right")
        if s.incompatible:
            problems.append(f"{_plural(len(s.incompatible), 'incompatible type')}")
        out.append(ReportLine(DIFF, f"schema differs: {', '.join(problems)}{suffix}"))
    elif notes:
        out.append(ReportLine(PASS, f"schema compatible{suffix}"))
    else:
        out.append(ReportLine(PASS, f"schema identical ({_plural(len(s.columns), 'column')})"))
    for c in s.changed_types:
        out.append(ReportLine(None, f"`{c.name}` {c.left_type} -> {c.right_type} ({c.status})"))
    for c in s.nullability_changes:
        change = "nullable -> required" if c.left_nullable else "required -> nullable"
        out.append(ReportLine(None, f"`{c.name}` {change}"))
    out += [ReportLine(None, f"`{n}` only in left") for n in s.only_left]
    out += [ReportLine(None, f"`{n}` only in right") for n in s.only_right]

    if r.counts:
        c = r.counts
        if c.equal:
            out.append(ReportLine(PASS, f"{_plural(c.left, 'row')} on both sides ({c.source})"))
        else:
            out.append(
                ReportLine(DIFF, f"{c.left:,} vs {c.right:,} rows ({c.right - c.left:+,}, {c.source})")
            )
    out += [ReportLine(None, note) for note in r.notes]

    if r.buckets:
        b = r.buckets
        rows = r.only_left + r.only_right + r.changed + r.duplicate_keys
        if b.mismatched == 0:
            out.append(ReportLine(PASS, f"all {b.total:,} buckets match"))
        elif rows == 0:
            out.append(
                ReportLine(PASS, f"{b.mismatched:,} / {b.total:,} buckets differ only within tolerance")
            )
        else:
            out.append(
                ReportLine(DIFF, f"{b.mismatched:,} / {b.total:,} buckets differ -> {_plural(rows, 'row')}")
            )
            parts = [
                (r.only_left, "only in left"),
                (r.only_right, "only in right"),
                (r.changed, "changed"),
                (r.duplicate_keys, "duplicate keys" if r.duplicate_keys != 1 else "duplicate key"),
            ]
            out.append(ReportLine(None, ", ".join(f"{n:,} {label}" for n, label in parts if n)))

    for p in r.profiles:
        hint = f"  <- {'; '.join(p.hints)}" if p.hints else ""
        out.append(ReportLine(WARN, f"`{p.column}` differs on {_plural(p.affected, 'row')}{hint}"))
        if p.examples:
            e = p.examples[0]
            key = ", ".join(f"{k}={_fmt(v)}" for k, v in e["key"].items())
            out.append(ReportLine(None, f"e.g. {key}: {_fmt(e['left'])} -> {_fmt(e['right'])}"))

    out.append(ReportLine(PASS if r.identical else DIFF, "identical" if r.identical else "tables differ"))
    return out


def render_text(r: DiffResult) -> str:
    lines = []
    for line in build_report(r):
        prefix = f"{line.status:<5}" if line.status else "     "
        lines.append(f"{prefix} {line.text}" if lines else line.text)
    return "\n".join(lines)


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(v) for v in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)  # Decimal, bytes, ...


def render_dict(r: DiffResult) -> dict[str, Any]:
    """JSON-ready dict of the whole result. ``mismatches`` holds at most ``max_rows`` rows."""
    return _jsonable(
        {
            "name": r.name,
            "left": r.left,
            "right": r.right,
            "key": r.key,
            "identical": r.identical,
            "schema": {
                "identical": not r.schema.changed_types and not r.schema.has_differences,
                "columns": [vars(c) for c in r.schema.columns],
                "only_left": r.schema.only_left,
                "only_right": r.schema.only_right,
                "excluded": r.schema.excluded,
            },
            "counts": vars(r.counts) if r.counts else None,
            "notes": r.notes,
            "buckets": vars(r.buckets) if r.buckets else None,
            "rows": {
                "only_left": r.only_left,
                "only_right": r.only_right,
                "changed": r.changed,
                "duplicate_keys": r.duplicate_keys,
            },
            "profiles": [vars(p) for p in r.profiles],
            "mismatches": r.mismatches.to_pylist() if r.mismatches is not None else [],
        }
    )
