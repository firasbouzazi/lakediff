"""Table sources: open a table reference at a pinned version and stream it as Arrow."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import pyarrow as pa

from lakediff.config import TableRef
from lakediff.normalize import normalize_arrow_type

ReadFn = Callable[[Sequence[str] | None], pa.RecordBatchReader]


@dataclass
class OpenedTable:
    """A table resolved to one immutable version, ready to be read."""

    ref: TableRef
    version: str  # e.g. "snapshot=8421" or "version=12"
    schema: pa.Schema  # logical schema, see lakediff.normalize.normalize_arrow_type
    metadata_row_count: int | None  # exact row count from metadata, None if not exact
    _read: ReadFn

    @property
    def label(self) -> str:
        base = self.ref.raw.split("@", 1)[0] if self.ref.pin else self.ref.raw
        return f"{base}@{self.version}"

    def read(self, columns: Sequence[str] | None = None) -> pa.RecordBatchReader:
        """Stream the table (with deletes applied) as Arrow record batches."""
        return self._read(columns)


def normalize_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([pa.field(f.name, normalize_arrow_type(f.type), nullable=f.nullable) for f in schema])


def open_table(ref: TableRef) -> OpenedTable:
    if ref.format == "iceberg":
        from lakediff.sources.iceberg import open_iceberg

        return open_iceberg(ref)
    if ref.format == "delta":
        from lakediff.sources.delta import open_delta

        return open_delta(ref)
    if ref.format == "hive":
        from lakediff.sources.hive import open_hive

        return open_hive(ref)
    raise ValueError(f"unsupported format {ref.format!r}")
