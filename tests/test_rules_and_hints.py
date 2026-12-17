"""Normalization rules and pattern hints, end to end on Iceberg vs Delta."""

from __future__ import annotations

from datetime import timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from lakediff import diff


def _replace(table: pa.Table, column: str, fn, ids: set[int] | None = None, type_=None) -> pa.Table:
    """Apply ``fn`` to ``column`` for rows whose order_id is in ``ids`` (all rows if None)."""
    values = [
        fn(v) if ids is None or oid in ids else v
        for oid, v in zip(table["order_id"].to_pylist(), table[column].to_pylist(), strict=True)
    ]
    field = table.schema.field(column)
    type_ = type_ or field.type
    return table.set_column(
        table.schema.get_field_index(column), pa.field(column, type_), pa.array(values, type_)
    )


def _profile(r, column):
    return next(p for p in r.profiles if p.column == column)


def _run(lake, left_table, right_table, **kwargs):
    left, _ = lake.iceberg("orders", left_table)
    right, _ = lake.delta("orders", right_table)
    return diff(left, right, key="order_id", config=lake.config, **kwargs)


SOME = {3, 14, 15, 92}


def test_null_vs_empty_string(lake, orders):
    nulls = {
        oid
        for oid, n in zip(orders["order_id"].to_pylist(), orders["note"].to_pylist(), strict=True)
        if n is None
    }
    right = _replace(orders, "note", lambda v: "", nulls)
    r = _run(lake, orders, right)
    p = _profile(r, "note")
    assert p.affected == len(nulls) == 20
    assert p.hints == ["NULL vs empty string, see rule null_equals_empty_string"]
    assert len(p.examples) == 3
    assert p.examples[0] == {"key": {"order_id": 1}, "left": None, "right": ""}

    r = diff(r.left, r.right, key="order_id", config=lake.config, rules={"null_equals_empty_string": True})
    assert r.identical


def test_whitespace(lake, orders):
    right = _replace(orders, "customer", lambda v: f" {v}  ", SOME)
    r = _run(lake, orders, right)
    assert _profile(r, "customer").hints == ["whitespace-only differences, see rule trim_strings"]
    assert diff(r.left, r.right, key="order_id", config=lake.config, rules={"trim_strings": True}).identical


def test_case_only(lake, orders):
    r = _run(lake, orders, _replace(orders, "customer", str.upper, SOME))
    assert _profile(r, "customer").hints == ["case-only differences"]


def test_float_tolerance(lake, orders):
    right = _replace(orders, "amount", lambda v: v + 0.004, SOME)
    r = _run(lake, orders, right)
    assert r.changed == 4
    assert _profile(r, "amount").hints == ["constant offset +0.004"]

    r = diff(r.left, r.right, key="order_id", config=lake.config, rules={"float_tolerance": 0.01})
    assert r.identical


def test_float_tolerance_values_rounding_apart(lake, orders):
    """1.004 and 1.006 are within 0.01 but round to 1.00 and 1.01: the row step resolves it."""
    left = _replace(orders, "amount", lambda v: 1.004, {7})
    right = _replace(orders, "amount", lambda v: 1.006, {7})
    r = _run(lake, left, right, rules={"float_tolerance": 0.01})
    assert r.buckets.mismatched == 1
    assert r.changed == 0
    assert r.identical


def test_rounding_hint(lake, orders):
    right = _replace(orders, "amount", lambda v: round(v, 1))
    r = _run(lake, orders, right)
    p = _profile(r, "amount")
    assert p.affected > 50
    assert p.hints == ["right is left rounded to 1 decimals"]


def test_constant_numeric_offset(lake, orders):
    r = _run(lake, orders, _replace(orders, "amount", lambda v: v + 5, SOME))
    assert _profile(r, "amount").hints == ["constant offset +5"]


def test_timezone_shift_hint(lake, orders):
    shifted = _replace(orders, "created_at", lambda v: v + timedelta(hours=1), set(range(1, 31)))
    r = _run(lake, orders, shifted)
    p = _profile(r, "created_at")
    assert p.affected == 30
    assert p.hints == ["shifted +1h, likely a timezone issue"]


def test_mixed_whole_hour_shifts(lake, orders):
    right = _replace(orders, "created_at", lambda v: v + timedelta(hours=1), {1, 2, 3})
    right = _replace(right, "created_at", lambda v: v + timedelta(hours=2), {4, 5})
    r = _run(lake, orders, right)
    assert _profile(r, "created_at").hints == ["shifted by whole hours, likely a timezone or DST issue"]


def test_partial_pattern_reported_with_share(lake, orders):
    right = _replace(orders, "created_at", lambda v: v + timedelta(hours=-3), {1, 2, 3})
    right = _replace(right, "created_at", lambda v: v + timedelta(minutes=7), {4})
    r = _run(lake, orders, right)
    assert _profile(r, "created_at").hints == ["shifted -3h, likely a timezone issue (on 3 of 4 rows)"]


def test_naive_local_timestamps_vs_utc(lake, orders):
    """Hive-style naive local time (Europe/Paris, UTC+1 in January) vs UTC timestamps."""
    naive_local = _replace(
        orders,
        "created_at",
        lambda v: (v + timedelta(hours=1)).replace(tzinfo=None),
        type_=pa.timestamp("us"),
    )
    r = _run(lake, naive_local, orders)
    assert next(c for c in r.schema.columns if c.name == "created_at").status == "compatible"
    assert _profile(r, "created_at").hints == ["shifted -1h, likely a timezone issue"]

    r = diff(r.left, r.right, key="order_id", config=lake.config, rules={"timezone": "Europe/Paris"})
    assert r.identical


def test_timestamp_precision(lake, orders):
    left = _replace(orders, "created_at", lambda v: v + timedelta(microseconds=1234))
    right = orders.set_column(
        3, orders.schema.field("created_at"), pc.add(orders["created_at"], pa.scalar(1000, pa.duration("us")))
    )
    r = _run(lake, left, right)
    assert _profile(r, "created_at").hints == ["sub-second differences, see rule timestamp_precision"]
    assert diff(
        r.left, r.right, key="order_id", config=lake.config, rules={"timestamp_precision": "ms"}
    ).identical


def test_null_on_one_side(lake, orders):
    r = _run(lake, orders, _replace(orders, "amount", lambda v: None, SOME))
    assert _profile(r, "amount").hints == ["NULL on the right only"]


@pytest.mark.parametrize("excluded", [["amount"], ["AMOUNT"]])
def test_excluded_columns_are_not_compared(lake, orders, excluded):
    r = _run(lake, orders, _replace(orders, "amount", lambda v: v + 5, SOME), exclude=excluded)
    assert r.identical
    assert r.schema.excluded == ["amount"]


def test_renamed_columns(lake, orders):
    right = orders.rename_columns(["order_id", "customer", "amount_eur", "created_at", "note"])
    r = _run(lake, orders, right, rename={"amount": "amount_eur"})
    assert r.identical
    r = diff(r.left, r.right, key="order_id", config=lake.config)
    assert r.schema.only_left == ["amount"] and r.schema.only_right == ["amount_eur"]
    assert not r.identical
