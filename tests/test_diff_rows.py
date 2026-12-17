"""Bucketed checksums and row-level diff on local Iceberg and Delta tables."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from lakehelpers import add_delta_deletion_vector, add_iceberg_position_deletes

from lakediff import diff


def _drop_ids(table: pa.Table, ids: list[int]) -> pa.Table:
    return table.filter(pc.invert(pc.is_in(table["order_id"], pa.array(ids, pa.int64()))))


def _set(table: pa.Table, column: str, values: dict[int, object]) -> pa.Table:
    ids = table["order_id"].to_pylist()
    new = [values.get(i, v) for i, v in zip(ids, table[column].to_pylist(), strict=True)]
    idx = table.schema.get_field_index(column)
    return table.set_column(idx, table.schema.field(column), pa.array(new, table.schema.field(column).type))


def _by_kind(r) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for row in r.mismatches.to_pylist():
        out.setdefault(row["kind"], []).append(row)
    return out


def test_identical_tables(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders)
    r = diff(left, right, key="order_id", config=lake.config)
    assert r.buckets.total == 1024
    assert r.buckets.mismatched == 0
    assert r.identical
    assert r.mismatches is None


def test_row_order_does_not_matter(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    shuffled = orders.take(pa.array(list(range(99, -1, -1))))
    right, _ = lake.delta("orders", shuffled)
    assert diff(left, right, key="order_id", config=lake.config).identical


def test_missing_and_extra_rows(lake, orders):
    left, _ = lake.iceberg("orders", _drop_ids(orders, [50]))
    right, _ = lake.delta("orders", _drop_ids(orders, [3, 17, 88]))
    r = diff(left, right, key="order_id", buckets=16, config=lake.config)
    assert not r.identical
    assert (r.only_left, r.only_right, r.changed, r.duplicate_keys) == (3, 1, 0, 0)
    kinds = _by_kind(r)
    assert [row["order_id"] for row in kinds["only_left"]] == [3, 17, 88]
    assert [row["order_id"] for row in kinds["only_right"]] == [50]
    only_left = kinds["only_left"][0]
    assert (only_left["left_rows"], only_left["right_rows"]) == (1, 0)
    assert only_left["right"] is None
    assert only_left["left"]["customer"] == orders["customer"][2].as_py()
    assert 1 <= r.buckets.mismatched <= 4


def test_changed_values(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    changed = _set(orders, "amount", {10: 1.0, 20: 2.0})
    changed = _set(changed, "customer", {20: "zz", 30: "yy"})
    right, _ = lake.delta("orders", changed)
    r = diff(left, right, key="order_id", config=lake.config)
    assert (r.only_left, r.only_right, r.changed) == (0, 0, 3)
    rows = {row["order_id"]: row for row in _by_kind(r)["changed"]}
    assert rows[10]["changed_columns"] == ["amount"]
    assert rows[20]["changed_columns"] == ["customer", "amount"]
    assert rows[30]["changed_columns"] == ["customer"]
    assert rows[10]["left"]["amount"] == orders["amount"][9].as_py()
    assert rows[10]["right"]["amount"] == 1.0


def test_null_vs_value_is_a_change(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", _set(orders, "note", {2: None}))
    r = diff(left, right, key="order_id", config=lake.config)
    (row,) = r.mismatches.to_pylist()
    assert row["changed_columns"] == ["note"]
    assert row["right"]["note"] is None


def test_duplicate_keys(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    dup = pa.concat_tables([orders, orders.slice(6, 1)])  # order_id 7 twice
    right, _ = lake.delta("orders", dup)
    r = diff(left, right, key="order_id", config=lake.config)
    assert not r.identical
    assert (r.only_left, r.only_right, r.changed, r.duplicate_keys) == (0, 0, 0, 1)
    (row,) = r.mismatches.to_pylist()
    assert row["kind"] == "duplicate_key"
    assert (row["order_id"], row["left_rows"], row["right_rows"]) == (7, 1, 2)


def test_composite_key(lake, orders):
    data = orders.append_column("line", pa.array([i % 3 for i in range(100)], pa.int32()))
    left, _ = lake.iceberg("lines", data)
    right, _ = lake.delta("lines", _set(data, "amount", {5: 0.0}))
    r = diff(left, right, key=["order_id", "line"], config=lake.config)
    (row,) = r.mismatches.to_pylist()
    assert (row["order_id"], row["line"], row["changed_columns"]) == (5, 1, ["amount"])
    assert r.key == ["order_id", "line"]


def test_widened_types_compare_equal(lake, orders):
    narrow = orders.cast(
        pa.schema(
            [
                pa.field("order_id", pa.int32(), nullable=False),
                *[orders.schema.field(n) for n in orders.column_names[1:]],
            ]
        )
    )
    narrow = narrow.set_column(2, "amount", pc.cast(narrow["amount"], pa.float32()))
    wide = orders.set_column(2, "amount", pc.cast(pc.cast(orders["amount"], pa.float32()), pa.float64()))
    left, _ = lake.iceberg("orders", narrow)
    right, _ = lake.delta("orders", wide)
    r = diff(left, right, key="order_id", config=lake.config)
    statuses = {c.name: c.status for c in r.schema.columns}
    assert statuses["order_id"] == statuses["amount"] == "widened"
    assert r.identical


def test_max_rows_caps_mismatches_not_counts(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders.slice(0, 50))
    r = diff(left, right, key="order_id", config=lake.config, max_rows=5)
    assert r.only_left == 50
    assert r.mismatches.num_rows == 5


@pytest.mark.parametrize("buckets", [1, 7, 100_000])
def test_any_bucket_count(lake, orders, buckets):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", _set(orders, "customer", {42: "x"}))
    r = diff(left, right, key="order_id", buckets=buckets, config=lake.config)
    assert r.buckets.mismatched == 1
    assert r.changed == 1


def test_iceberg_delete_files_respected(lake, orders):
    """Iceberg rows removed by position deletes must not appear, Delta has the same rows."""
    left, table = lake.iceberg("orders", orders)
    add_iceberg_position_deletes(table, [0, 1, 2])  # order_id 1, 2, 3
    right, _ = lake.delta("orders", _drop_ids(orders, [1, 2, 3]))
    assert diff(left, right, key="order_id", config=lake.config).identical

    stale, _ = lake.delta("stale", orders)  # a replica that missed the delete
    r = diff(left, stale, key="order_id", config=lake.config)
    assert r.only_right == 3
    assert sorted(row["order_id"] for row in r.mismatches.to_pylist()) == [1, 2, 3]


def test_delta_deletion_vectors_respected(lake, orders):
    left, _ = lake.iceberg("orders", _drop_ids(orders, [10, 20]))
    right, path = lake.delta("orders", orders)
    add_delta_deletion_vector(path, [9, 19])  # order_id 10, 20
    assert diff(left, right, key="order_id", config=lake.config).identical

    r = diff(left, f"{right}@version=0", key="order_id", config=lake.config)
    assert r.right.endswith("@version=0")
    assert r.only_right == 2
