"""Iceberg source via PyIceberg. Position delete files are applied by PyIceberg's reader."""

from __future__ import annotations

from collections.abc import Sequence

import pyarrow as pa

from lakediff.config import TableRef
from lakediff.errors import SourceError
from lakediff.sources import OpenedTable, normalize_schema
from lakediff.sources.pushdown import build_pushdown, to_iceberg

# Catalog settings for lakediff itself, not passed to PyIceberg.
_LAKEDIFF_KEYS = ("checksums", "trino")


def _load_table(ref: TableRef):  # type: ignore[no-untyped-def]
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import NoSuchTableError

    from lakediff.config import expand_env

    props = {k: str(v) for k, v in expand_env(ref.catalog.properties).items() if k not in _LAKEDIFF_KEYS}
    # The PyIceberg catalog name (it scopes tables in SQL catalogs); defaults to the alias.
    name = props.pop("name", ref.catalog.name)
    try:
        catalog = load_catalog(name, **props)
        return catalog.load_table(ref.identifier)
    except NoSuchTableError as e:
        raise SourceError(f"{ref.raw}: Iceberg table not found") from e
    except Exception as e:
        raise SourceError(f"{ref.raw}: cannot open Iceberg table: {e}") from e


def open_iceberg(ref: TableRef) -> OpenedTable:
    opened = open_iceberg_table(ref, _load_table(ref))
    props = ref.catalog.properties
    trino = str(props.get("checksums", "local")).lower() == "trino" and props.get("trino")
    if trino and opened.version != "snapshot=none":  # an empty table is read locally
        from lakediff.sources.trino import TrinoChecksums, TrinoClient

        namespace, _, name = ref.identifier.rpartition(".")
        snapshot = int(opened.version.removeprefix("snapshot="))
        opened.remote = TrinoChecksums(TrinoClient(props["trino"]), namespace, name, opened.schema, snapshot)
    return opened


def open_iceberg_table(ref: TableRef, table) -> OpenedTable:  # type: ignore[no-untyped-def]
    """Open a loaded PyIceberg table at the snapshot pinned by ``ref``."""
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    if ref.pin is None:
        snapshot = table.current_snapshot()
    elif ref.pin.kind == "snapshot":
        snapshot = table.snapshot_by_id(ref.pin.as_int())
        if snapshot is None:
            raise SourceError(f"{ref.raw}: snapshot {ref.pin.value} does not exist")
    else:  # ts
        ms = int(ref.pin.as_datetime().timestamp() * 1000)
        snapshot = table.snapshot_as_of_timestamp(ms)
        if snapshot is None:
            raise SourceError(f"{ref.raw}: no snapshot at or before {ref.pin.value}")

    if snapshot is None:  # table created but never written
        schema = schema_to_pyarrow(table.schema(), include_field_ids=False)

        def read_empty(columns: Sequence[str] | None, where: str | None = None) -> pa.RecordBatchReader:
            projected = pa.schema([schema.field(c) for c in columns]) if columns else schema
            return pa.RecordBatchReader.from_batches(projected, [])

        return OpenedTable(
            ref=ref,
            version="snapshot=none",
            schema=normalize_schema(schema),
            metadata_row_count=0,
            _read=read_empty,
        )

    snapshot_id = snapshot.snapshot_id
    iceberg_schema = table.scan(snapshot_id=snapshot_id).projection()
    schema = schema_to_pyarrow(iceberg_schema, include_field_ids=False)

    try:
        tasks = list(table.scan(snapshot_id=snapshot_id).plan_files())
    except ValueError as e:  # e.g. equality deletes, which PyIceberg cannot apply
        raise SourceError(f"{ref.raw}: {e}") from e
    # Data file record counts are exact only when no delete file applies to them.
    exact = all(not t.delete_files for t in tasks)
    row_count = sum(t.file.record_count for t in tasks) if exact else None

    def read(columns: Sequence[str] | None, where: str | None = None) -> pa.RecordBatchReader:
        fields = tuple(columns) if columns else ("*",)
        opened.scan_notes.clear()
        pushdown = build_pushdown(where, schema)
        if pushdown is not None:
            try:
                reader = table.scan(
                    row_filter=to_iceberg(pushdown), snapshot_id=snapshot_id, selected_fields=fields
                ).to_arrow_batch_reader()
                opened.scan_notes.append(f"where pushed to the Iceberg scan: {pushdown.sql}")
                return reader
            except Exception as e:  # the row filter still applies: read everything instead
                opened.scan_notes.append(f"where not pushed to the Iceberg scan ({e})")
        try:
            return table.scan(snapshot_id=snapshot_id, selected_fields=fields).to_arrow_batch_reader()
        except ValueError as e:
            raise SourceError(f"{ref.raw}: {e}") from e

    opened = OpenedTable(
        ref=ref,
        version=f"snapshot={snapshot_id}",
        schema=normalize_schema(schema),
        metadata_row_count=row_count,
        _read=read,
    )
    return opened
