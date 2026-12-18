"""Table sources: open a table reference at a pinned version and stream it as Arrow."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Protocol

import pyarrow as pa

from lakediff.config import TableRef
from lakediff.normalize import Rules, normalize_arrow_type

# read(columns, where): ``where`` is a hint a source may use to skip data that cannot match.
ReadFn = Callable[[Sequence[str] | None, str | None], pa.RecordBatchReader]


@dataclass
class ChecksumRequest:
    """What the engine needs from a remote side (SPEC.md section 12)."""

    columns: list[str]  # compared columns, in this table's names
    types: list[str]  # their common DuckDB types
    key_idx: list[int]
    buckets: int
    rules: Rules
    where: str | None


class RemoteChecksums(Protocol):
    """Bucket checksums computed by the engine that serves the table."""

    engine: str  # for the report, e.g. "HiveServer2"

    def prepare(self, request: ChecksumRequest) -> None:
        """Build the queries; raise ``lakediff.checksum.Unsupported`` when it cannot."""

    def checksums(self) -> list[tuple[int, int, int, int]]:
        """(bucket, rows, sum of hash part 0, sum of hash part 1) for every non-empty bucket."""

    def fetch(self, buckets: Sequence[int] | None) -> pa.RecordBatchReader:
        """Rows of these buckets (all rows if None): the compared columns, then ``__bucket``."""


@dataclass
class OpenedTable:
    """A table resolved to one immutable version, ready to be read."""

    ref: TableRef
    version: str  # e.g. "snapshot=8421" or "version=12"
    schema: pa.Schema  # logical schema, see lakediff.normalize.normalize_arrow_type
    metadata_row_count: int | None  # exact row count from metadata, None if not exact
    _read: ReadFn
    # What the last read skipped, for the report, e.g. "read 2 of 30 partitions (where)".
    scan_notes: list[str] = field(default_factory=list)
    remote: RemoteChecksums | None = None  # set when the catalog computes checksums remotely

    @property
    def label(self) -> str:
        base = self.ref.raw.split("@", 1)[0] if self.ref.pin else self.ref.raw
        return f"{base}@{self.version}"

    def read(self, columns: Sequence[str] | None = None, where: str | None = None) -> pa.RecordBatchReader:
        """Stream the table (with deletes applied) as Arrow record batches.

        ``where`` lets a source skip data that cannot match (e.g. Hive partitions); rows that do
        not match may still be returned: the caller applies the predicate itself.
        """
        return self._read(columns, where)


def normalize_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([pa.field(f.name, normalize_arrow_type(f.type), nullable=f.nullable) for f in schema])


def open_table(ref: TableRef) -> OpenedTable:
    if ref.format == "iceberg":
        from lakediff.sources.iceberg import open_iceberg

        return open_iceberg(ref)
    if ref.format == "delta":
        from lakediff.sources.delta import open_delta

        return open_delta(ref)
    if ref.format == "glue":
        from lakediff.sources.glue import open_glue

        return open_glue(ref)
    if ref.format == "unity":
        from lakediff.sources.unity import open_unity

        return open_unity(ref)
    if ref.format == "hive":
        from lakediff.sources.hive import open_hive

        return open_hive(ref)
    raise ValueError(f"unsupported format {ref.format!r}")
