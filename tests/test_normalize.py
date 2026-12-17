from __future__ import annotations

from datetime import datetime

import duckdb
import pytest

from lakediff.errors import ConfigError
from lakediff.normalize import Rules, differs_expr, hash_expr, normalize_expr, tolerance_decimals


def _eval(expr: str, value_sql: str):
    return duckdb.sql(f"SELECT {expr.replace('x', '(' + value_sql + ')', 1)}").fetchall()[0][0]


@pytest.mark.parametrize(
    ("rules", "value", "expected"),
    [
        (Rules(), "'  a '", "  a "),
        (Rules(trim_strings=True), "'  a '", "a"),
        (Rules(null_equals_empty_string=True), "''", None),
        (Rules(null_equals_empty_string=True), "'a'", "a"),
        (Rules(trim_strings=True, null_equals_empty_string=True), "'   '", None),
    ],
)
def test_string_rules(rules, value, expected):
    assert _eval(normalize_expr("x", "VARCHAR", rules), value) == expected


@pytest.mark.parametrize(
    ("rules", "duck_type", "value", "expected"),
    [
        # tz-aware values become naive UTC
        (
            Rules(),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMPTZ '2024-01-01 10:00:00+02'",
            datetime(2024, 1, 1, 8),
        ),
        # naive values are interpreted in rules.timezone (Paris is UTC+1 in January)
        (Rules(), "TIMESTAMP", "TIMESTAMP '2024-01-01 10:00:00'", datetime(2024, 1, 1, 10)),
        (
            Rules(timezone="Europe/Paris"),
            "TIMESTAMP",
            "TIMESTAMP '2024-01-01 10:00:00'",
            datetime(2024, 1, 1, 9),
        ),
        (
            Rules(timestamp_precision="s"),
            "TIMESTAMP",
            "TIMESTAMP '2024-01-01 10:00:00.123456'",
            datetime(2024, 1, 1, 10),
        ),
        (
            Rules(timestamp_precision="ms"),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMPTZ '2024-01-01 10:00:00.123456+00'",
            datetime(2024, 1, 1, 10, 0, 0, 123000),
        ),
    ],
)
def test_timestamp_rules(rules, duck_type, value, expected):
    assert _eval(normalize_expr("x", duck_type, rules), value) == expected


def test_other_types_untouched():
    rules = Rules(trim_strings=True, null_equals_empty_string=True, timestamp_precision="s")
    assert normalize_expr('"c"', "BIGINT", rules) == '"c"'


@pytest.mark.parametrize(
    ("tolerance", "decimals"), [(1, 0), (0.5, 1), (0.1, 1), (0.05, 2), (0.01, 2), (1e-6, 6)]
)
def test_tolerance_decimals(tolerance, decimals):
    assert tolerance_decimals(tolerance) == decimals
    assert 10**-decimals <= tolerance


def test_hash_expr_rounds_floats_only_with_tolerance():
    assert hash_expr("c", "DOUBLE", Rules()) == "c"
    assert hash_expr("c", "DOUBLE", Rules(float_tolerance=0.01)) == "round(c, 2)"
    assert hash_expr("c", "DECIMAL(10,2)", Rules(float_tolerance=0.01)) == "c"


@pytest.mark.parametrize(
    ("left", "right", "rules", "expected"),
    [
        ("1.0", "1.0", Rules(), False),
        ("1.0", "1.001", Rules(), True),
        ("NULL", "NULL", Rules(), False),
        ("NULL", "1.0", Rules(float_tolerance=0.01), True),
        ("1.004", "1.006", Rules(float_tolerance=0.01), False),
        ("0.3", "0.2 + 0.1", Rules(float_tolerance=1e-12), False),
        ("0.3", "0.2", Rules(float_tolerance=0.1), False),
        ("1.0", "1.02", Rules(float_tolerance=0.01), True),
    ],
)
def test_differs_expr(left, right, rules, expected):
    expr = differs_expr(f"({left})::DOUBLE", f"({right})::DOUBLE", "DOUBLE", rules)
    assert duckdb.sql(f"SELECT {expr}").fetchall()[0][0] is expected


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"float_tolerance": 0}, "must be > 0"),
        ({"timestamp_precision": "ns"}, "timestamp_precision"),
        ({"timezone": "Mars/Olympus"}, "unknown timezone"),
    ],
)
def test_invalid_rules(kwargs, message):
    with pytest.raises(ConfigError, match=message):
        Rules(**kwargs)
