"""Normalization rules applied identically to both sides before comparing."""

from __future__ import annotations

import math
import zoneinfo
from dataclasses import dataclass, fields
from typing import Any

import pyarrow as pa

from lakediff.errors import ConfigError

TIMESTAMP_PRECISIONS = {"s": "second", "ms": "millisecond", "us": "microsecond"}


@dataclass(frozen=True)
class Rules:
    null_equals_empty_string: bool = False
    trim_strings: bool = False
    float_tolerance: float | None = None
    timestamp_precision: str | None = None
    timezone: str = "UTC"

    def __post_init__(self) -> None:
        if self.float_tolerance is not None and self.float_tolerance <= 0:
            raise ConfigError("float_tolerance must be > 0")
        try:
            zoneinfo.ZoneInfo(self.timezone)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError):
            raise ConfigError(f"unknown timezone {self.timezone!r}") from None
        if self.timestamp_precision is not None and self.timestamp_precision not in TIMESTAMP_PRECISIONS:
            raise ConfigError(f"timestamp_precision must be one of {sorted(TIMESTAMP_PRECISIONS)}")

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Rules:
        names = {f.name for f in fields(cls)}
        unknown = set(data) - names
        if unknown:
            raise ConfigError(f"unknown rules {sorted(unknown)}; valid rules: {sorted(names)}")
        return cls(**data)


def normalize_arrow_type(t: pa.DataType) -> pa.DataType:
    """Collapse physical Arrow variants that carry the same logical type."""
    if pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return pa.string()
    if pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
        return pa.binary()
    if pa.types.is_large_list(t) or pa.types.is_list_view(t) or pa.types.is_large_list_view(t):
        return pa.list_(normalize_arrow_type(t.value_type))
    return t


# --- Type compatibility -------------------------------------------------------------------

IDENTICAL = "identical"
WIDENED = "widened"  # right can hold every left value (e.g. int -> bigint)
NARROWED = "narrowed"  # left can hold every right value, the reverse of widened
COMPATIBLE = "compatible"  # comparable after a cast, with semantic caveats (e.g. tz vs no tz)
INCOMPATIBLE = "incompatible"  # compared as strings only

_INT_BITS = {
    pa.int8(): 8,
    pa.int16(): 16,
    pa.int32(): 32,
    pa.int64(): 64,
    pa.uint8(): 8,
    pa.uint16(): 16,
    pa.uint32(): 32,
    pa.uint64(): 64,
}
_FLOAT_BITS = {pa.float16(): 16, pa.float32(): 32, pa.float64(): 64}


def _direction(left_rank: int, right_rank: int) -> str:
    if left_rank == right_rank:
        return IDENTICAL
    return WIDENED if left_rank < right_rank else NARROWED


def classify_types(left: pa.DataType, right: pa.DataType) -> str:
    """Classify how a column's type changed from ``left`` to ``right``.

    Physical Arrow variants (string vs large_string vs string_view) count as identical.
    """
    left, right = normalize_arrow_type(left), normalize_arrow_type(right)
    if left.equals(right):
        return IDENTICAL

    if left in _INT_BITS and right in _INT_BITS:
        if pa.types.is_signed_integer(left) != pa.types.is_signed_integer(right):
            return COMPATIBLE
        return _direction(_INT_BITS[left], _INT_BITS[right])
    if left in _FLOAT_BITS and right in _FLOAT_BITS:
        return _direction(_FLOAT_BITS[left], _FLOAT_BITS[right])
    if pa.types.is_decimal(left) and pa.types.is_decimal(right):
        if left.scale == right.scale:
            return _direction(left.precision, right.precision)
        return COMPATIBLE
    if _is_numeric(left) and _is_numeric(right):
        return COMPATIBLE

    if pa.types.is_date(left) and pa.types.is_timestamp(right):
        return WIDENED
    if pa.types.is_timestamp(left) and pa.types.is_date(right):
        return NARROWED
    if pa.types.is_date(left) and pa.types.is_date(right):
        return IDENTICAL  # date32 vs date64: same logical type
    if pa.types.is_timestamp(left) and pa.types.is_timestamp(right):
        return COMPATIBLE  # unit or timezone changed

    if pa.types.is_string(left) and pa.types.is_string(right):
        return IDENTICAL
    if pa.types.is_binary(left) and pa.types.is_binary(right):
        return IDENTICAL
    return INCOMPATIBLE


def _is_numeric(t: pa.DataType) -> bool:
    return pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t)


# --- SQL expressions (DuckDB) -------------------------------------------------------------


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def is_string_type(duck_type: str) -> bool:
    return duck_type.upper() in ("VARCHAR", "TEXT", "STRING")


def is_float_type(duck_type: str) -> bool:
    return duck_type.upper() in ("FLOAT", "DOUBLE", "REAL")


def is_numeric_type(duck_type: str) -> bool:
    t = duck_type.upper()
    ints = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER")
    return is_float_type(t) or t.startswith("DECIMAL") or t in (*ints, "UBIGINT", "UHUGEINT")


def is_timestamp_type(duck_type: str) -> bool:
    return duck_type.upper().startswith("TIMESTAMP")


def normalize_expr(col: str, duck_type: str, rules: Rules) -> str:
    """SQL expression normalizing one side's column before it is cast to the common type.

    Timestamps all become naive UTC: tz-aware values are converted to UTC, naive values are
    interpreted in ``rules.timezone``.
    """
    t = duck_type.upper()
    expr = col
    if is_string_type(t):
        if rules.trim_strings:
            expr = f"trim({expr})"
        if rules.null_equals_empty_string:
            expr = f"nullif({expr}, '')"
    elif t == "TIMESTAMP WITH TIME ZONE":
        expr = f"({expr} AT TIME ZONE 'UTC')"
    elif is_timestamp_type(t) and rules.timezone.upper() != "UTC":
        expr = f"(({expr}::TIMESTAMP AT TIME ZONE {_sql_str(rules.timezone)}) AT TIME ZONE 'UTC')"
    if is_timestamp_type(t) and rules.timestamp_precision:
        unit = TIMESTAMP_PRECISIONS[rules.timestamp_precision]
        expr = f"date_trunc('{unit}', {expr}::TIMESTAMP)"
    return expr


def tolerance_decimals(tolerance: float) -> int:
    """Decimals ``d`` such that ``round(a, d) == round(b, d)`` implies ``|a - b| <= tolerance``."""
    return max(0, math.ceil(-math.log10(tolerance)))


def hash_expr(col: str, duck_type: str, rules: Rules) -> str:
    """SQL expression fed to the row hash for an already normalized and cast column."""
    if rules.float_tolerance is not None and is_float_type(duck_type):
        return f"round({col}, {tolerance_decimals(rules.float_tolerance)})"
    return col


def differs_expr(left: str, right: str, duck_type: str, rules: Rules) -> str:
    """SQL predicate: true when two normalized values count as different."""
    if rules.float_tolerance is not None and is_float_type(duck_type):
        # The relative slack absorbs binary floating-point noise (0.3 - 0.2 > 0.1).
        tol = rules.float_tolerance * (1 + 1e-9)
        within = f"coalesce(abs({left} - {right}) <= {tol!r}, false)"  # NULL vs value: not within
        return f"(NOT ({left} IS NOT DISTINCT FROM {right} OR {within}))"
    return f"({left} IS DISTINCT FROM {right})"
