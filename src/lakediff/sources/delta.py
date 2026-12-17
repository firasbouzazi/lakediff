"""Delta source via delta-rs. Deletion vectors are applied by delta-rs' DataFusion scan."""

from __future__ import annotations

from collections.abc import Sequence

import pyarrow as pa

from lakediff.config import TableRef, expand_env
from lakediff.errors import SourceError
from lakediff.sources import OpenedTable, normalize_schema
from lakediff.sources.pushdown import build_pushdown, to_datafusion


def open_delta(ref: TableRef) -> OpenedTable:
    storage_options = {
        k: str(v) for k, v in expand_env(ref.catalog.properties.get("storage_options") or {}).items()
    }
    return open_delta_location(ref, ref.identifier, storage_options)


def open_delta_location(ref: TableRef, path: str, storage_options: dict[str, str]) -> OpenedTable:
    """Open the Delta table at ``path`` at the version pinned by ``ref``."""
    from deltalake import DeltaTable

    try:
        if ref.pin is not None and ref.pin.kind == "version":
            dt = DeltaTable(path, version=ref.pin.as_int(), storage_options=storage_options or None)
        else:
            dt = DeltaTable(path, storage_options=storage_options or None)
            if ref.pin is not None:  # ts
                dt.load_as_version(ref.pin.as_datetime())
    except Exception as e:
        raise SourceError(f"{ref.raw}: cannot open Delta table: {e}") from e

    version = dt.version()
    schema = pa.schema(dt.schema().to_arrow())

    # dt.count() sums per-file numRecords stats minus deletion-vector cardinalities;
    # it is exact only if every file has stats.
    add_actions = pa.table(dt.get_add_actions(flatten=True))
    if add_actions.num_rows == 0:
        row_count: int | None = 0
    elif add_actions["num_records"].null_count == 0:
        row_count = dt.count()
    else:
        row_count = None

    def read(columns: Sequence[str] | None, where: str | None = None) -> pa.RecordBatchReader:
        selected = list(columns) if columns else None
        opened.scan_notes.clear()
        pushdown = build_pushdown(where, schema)
        if pushdown is not None:
            try:
                stream = dt.scan(columns=selected, predicate=to_datafusion(pushdown))
                opened.scan_notes.append(f"where pushed to the Delta scan: {pushdown.sql}")
                return pa.RecordBatchReader.from_stream(stream)
            except Exception as e:  # the row filter still applies: read everything instead
                opened.scan_notes.append(f"where not pushed to the Delta scan ({e})")
        try:
            return pa.RecordBatchReader.from_stream(dt.scan(columns=selected))
        except Exception as e:
            raise SourceError(f"{ref.raw}: cannot read Delta table: {e}") from e

    opened = OpenedTable(
        ref=ref,
        version=f"version={version}",
        schema=normalize_schema(schema),
        metadata_row_count=row_count,
        _read=read,
    )
    return opened
