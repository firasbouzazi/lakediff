"""Integration tests for the Iceberg and Delta readers on local tables."""

from __future__ import annotations

import time

import pytest
from lakehelpers import add_delta_deletion_vector, add_iceberg_position_deletes

from lakediff.config import parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table


def test_iceberg_read_and_metadata_count(lake, orders):
    ref, table = lake.iceberg("orders", orders)
    opened = open_table(parse_table_ref(ref, lake.config))
    assert opened.version == f"snapshot={table.current_snapshot().snapshot_id}"
    assert opened.metadata_row_count == 100
    assert opened.schema.field("order_id").nullable is False
    assert opened.read(["order_id"]).read_all().num_rows == 100


def test_iceberg_position_deletes_are_applied(lake, orders):
    ref, table = lake.iceberg("orders", orders)
    add_iceberg_position_deletes(table, [0, 5, 99])
    opened = open_table(parse_table_ref(ref, lake.config))
    ids = opened.read(["order_id"]).read_all()["order_id"].to_pylist()
    assert len(ids) == 97
    assert {1, 6, 100}.isdisjoint(ids)
    # record counts of data files no longer give the row count
    assert opened.metadata_row_count is None


def test_iceberg_snapshot_and_ts_pins(lake, orders):
    ref, table = lake.iceberg("orders", orders.slice(0, 10))
    first = table.current_snapshot()
    time.sleep(0.01)
    table.append(orders.slice(10, 5))
    current = open_table(parse_table_ref(ref, lake.config))
    assert current.metadata_row_count == 15

    pinned = open_table(parse_table_ref(f"{ref}@snapshot={first.snapshot_id}", lake.config))
    assert pinned.read().read_all().num_rows == 10
    assert pinned.label == f"{ref}@snapshot={first.snapshot_id}"

    from datetime import UTC, datetime

    ts = datetime.fromtimestamp(first.timestamp_ms / 1000, tz=UTC).isoformat()
    at_ts = open_table(parse_table_ref(f"{ref}@ts={ts}", lake.config))
    assert at_ts.version == f"snapshot={first.snapshot_id}"

    with pytest.raises(SourceError, match="does not exist"):
        open_table(parse_table_ref(f"{ref}@snapshot=1", lake.config))
    with pytest.raises(SourceError, match="no snapshot at or before"):
        open_table(parse_table_ref(f"{ref}@ts=2000-01-01T00:00:00+00:00", lake.config))


def test_iceberg_missing_table(lake):
    with pytest.raises(SourceError, match="not found"):
        open_table(parse_table_ref("ice.sales.nope", lake.config))


def test_delta_read_and_metadata_count(lake, orders):
    ref, _ = lake.delta("orders", orders)
    opened = open_table(parse_table_ref(ref, lake.config))
    assert opened.version == "version=0"
    assert opened.metadata_row_count == 100
    assert opened.read(["order_id", "amount"]).read_all().num_columns == 2


def test_delta_deletion_vectors_are_applied(lake, orders):
    ref, path = lake.delta("orders", orders)
    add_delta_deletion_vector(path, [0, 5, 99])
    opened = open_table(parse_table_ref(ref, lake.config))
    assert opened.version == "version=1"
    ids = opened.read(["order_id"]).read_all()["order_id"].to_pylist()
    assert len(ids) == 97
    assert {1, 6, 100}.isdisjoint(ids)
    assert opened.metadata_row_count == 97

    before = open_table(parse_table_ref(f"{ref}@version=0", lake.config))
    assert before.read(["order_id"]).read_all().num_rows == 100


def test_delta_missing_table(lake, tmp_path):
    with pytest.raises(SourceError, match="cannot open Delta table"):
        open_table(parse_table_ref(f"delta:{tmp_path}/nope", lake.config))


def test_iceberg_catalog_name_differs_from_alias(lake, orders):
    from lakediff.config import parse_config

    lake.iceberg("orders", orders)  # created in PyIceberg catalog "ice"
    config = parse_config({"catalogs": {"prod": {"format": "iceberg", "name": "ice", **lake.catalog_props}}})
    opened = open_table(parse_table_ref("prod.sales.orders", config))
    assert opened.metadata_row_count == 100
