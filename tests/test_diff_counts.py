from __future__ import annotations

from lakehelpers import add_delta_deletion_vector, add_iceberg_position_deletes

from lakediff import diff


def test_identical_counts_from_metadata(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders)
    r = diff(left, right, key="order_id", config=lake.config)
    assert r.counts.source == "metadata"
    assert (r.counts.left, r.counts.right) == (100, 100)
    assert not r.schema.has_differences
    assert r.left.startswith("ice.sales.orders@snapshot=")
    assert r.right.endswith("@version=0")


def test_missing_rows_counted(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders.slice(0, 95))
    r = diff(left, right, key="order_id", config=lake.config)
    assert (r.counts.left, r.counts.right) == (100, 95)
    assert not r.counts.equal
    assert not r.identical


def test_counts_with_deletes_fall_back_to_scan(lake, orders):
    left, table = lake.iceberg("orders", orders)
    add_iceberg_position_deletes(table, [1, 2])
    right, path = lake.delta("orders", orders)
    add_delta_deletion_vector(path, [1, 2])
    r = diff(left, right, key="order_id", config=lake.config)
    assert r.counts.source == "scan"
    assert (r.counts.left, r.counts.right) == (98, 98)


def test_where_filters_both_sides(lake, orders):
    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders)
    r = diff(left, right, key="order_id", where="customer = 'c1'", exclude=["customer"], config=lake.config)
    assert r.counts.source == "scan"
    assert r.counts.left == r.counts.right == len([i for i in range(100) if i % 7 == 1])
