"""Push the translatable terms of ``where`` down to the Iceberg and Delta readers.

``where`` is applied to every row after reading, so a pushed filter only has to keep every row
that ``where`` keeps. ``where`` is parsed by DuckDB and split on its top-level ``AND``; each term
made of column-vs-literal comparisons (``= <> < <= > >=``, ``IN``, ``NOT IN``, ``BETWEEN``,
``IS [NOT] NULL``, and ``OR`` of those) is translated, the others are left to the row filter.
Literals are converted to the column's type and a term is pushed only where the reader compares
exactly like DuckDB: no 32-bit float columns, integer columns take integer literals, decimal
literals must fit the column's scale, naive timestamp literals on a timestamptz column are UTC
(lakediff's DuckDB session time zone).
"""

from __future__ import annotations

import datetime as dt
import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import duckdb
import pyarrow as pa

from lakediff.checksum import hive_ident, hive_string, trino_string
from lakediff.sources.pruning import parse_where, predicate_text, render_terms

_OPS = {
    "COMPARE_EQUAL": "=",
    "COMPARE_NOTEQUAL": "!=",
    "COMPARE_LESSTHAN": "<",
    "COMPARE_GREATERTHAN": ">",
    "COMPARE_LESSTHANOREQUALTO": "<=",
    "COMPARE_GREATERTHANOREQUALTO": ">=",
}
_FLIP = {"=": "=", "!=": "!=", "<": ">", ">": "<", "<=": ">=", ">=": "<="}
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


# --- Terms ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Cmp:
    column: str
    op: str  # = != < <= > >=
    value: Any


@dataclass(frozen=True)
class In:
    column: str
    values: tuple[Any, ...]
    negated: bool = False


@dataclass(frozen=True)
class IsNull:
    column: str
    negated: bool = False


@dataclass(frozen=True)
class Or:
    terms: tuple[Term, ...]


@dataclass(frozen=True)
class And:
    terms: tuple[Term, ...]


Term = Cmp | In | IsNull | Or | And


@dataclass
class Pushdown:
    terms: list[Term]
    sql: str  # the pushed terms as DuckDB SQL, for the report
    schema: pa.Schema
    complete: bool = False  # every top-level term of where was translated


# --- From the DuckDB parse tree -------------------------------------------------------------


class _NotPushable(Exception):
    pass


def _column(node: dict[str, Any], schema: pa.Schema) -> pa.Field:
    if node.get("class") != "COLUMN_REF" or len(node.get("column_names") or []) != 1:
        raise _NotPushable
    name = str(node["column_names"][0]).lower()
    matches = [f for f in schema if f.name.lower() == name]
    if len(matches) != 1:
        raise _NotPushable
    return matches[0]


def _literal(node: dict[str, Any]) -> tuple[str, str]:
    """(kind, text) of a constant, kind being INTEGER, NUMERIC, STRING, BOOLEAN, DATE or TIMESTAMP."""
    if node.get("class") == "CAST" and not node.get("try_cast"):
        type_name = str((node.get("type_expr") or {}).get("type_name", "")).upper()
        kind, text = _literal(node["child"])
        if kind == "STRING" and type_name in ("DATE", "TIMESTAMP"):
            return type_name, text
        raise _NotPushable
    if node.get("class") != "CONSTANT":
        raise _NotPushable
    literal = node.get("literal") or {}
    kind = str(literal.get("kind", ""))
    if kind not in ("INTEGER", "BIGINT", "HUGEINT", "NUMERIC", "DECIMAL", "DOUBLE", "STRING", "BOOLEAN"):
        raise _NotPushable  # NULL and anything else
    return kind, str(literal.get("text", ""))


def _value(kind: str, text: str, t: pa.DataType) -> Any:
    """The literal as a Python value of column type ``t``, if both sides compare it like DuckDB."""
    try:
        if pa.types.is_integer(t):
            if kind not in ("INTEGER", "BIGINT", "HUGEINT"):
                raise _NotPushable
            value = int(text)
            info = (
                (0, 2**t.bit_width - 1)
                if pa.types.is_unsigned_integer(t)
                else (-(2 ** (t.bit_width - 1)), 2 ** (t.bit_width - 1) - 1)
            )
            if not info[0] <= value <= info[1]:
                raise _NotPushable
            return value
        if pa.types.is_float64(t):
            if kind not in ("INTEGER", "BIGINT", "HUGEINT", "NUMERIC", "DECIMAL", "DOUBLE"):
                raise _NotPushable
            value = float(text)
            if not math.isfinite(value):
                raise _NotPushable
            return value
        if pa.types.is_decimal(t):
            if kind not in ("INTEGER", "BIGINT", "HUGEINT", "NUMERIC", "DECIMAL") or "e" in text.lower():
                raise _NotPushable
            d = Decimal(text)
            exponent = d.as_tuple().exponent
            if (
                not isinstance(exponent, int)
                or -exponent > t.scale
                or abs(d) >= Decimal(10) ** (t.precision - t.scale)
            ):
                raise _NotPushable
            return d.quantize(Decimal(1).scaleb(-t.scale))  # exact: the scale fits
        if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
            if kind != "STRING":
                raise _NotPushable
            return text
        if pa.types.is_boolean(t):
            if kind != "BOOLEAN":
                raise _NotPushable
            return text.lower() == "true"
        if pa.types.is_date32(t):
            if kind not in ("STRING", "DATE") or not _DATE.match(text):
                raise _NotPushable
            return dt.date.fromisoformat(text)
        if pa.types.is_timestamp(t):
            if kind not in ("STRING", "TIMESTAMP"):
                raise _NotPushable
            value = dt.datetime.fromisoformat(text)
            if value.tzinfo is not None:
                raise _NotPushable  # DuckDB and the readers convert offsets differently
            return value.replace(tzinfo=dt.UTC) if t.tz else value
    except (ValueError, InvalidOperation):
        raise _NotPushable from None
    raise _NotPushable  # float32, binary, nested and other types


def _term(node: dict[str, Any], schema: pa.Schema) -> Term:
    cls, kind = node.get("class"), node.get("type")
    if cls == "COMPARISON" and kind in _OPS:
        op, left, right = _OPS[kind], node["left"], node["right"]
        if left.get("class") != "COLUMN_REF":
            left, right, op = right, left, _FLIP[op]
        f = _column(left, schema)
        return Cmp(f.name, op, _value(*_literal(right), f.type))
    if cls == "BETWEEN":
        f = _column(node["input"], schema)
        low, high = _value(*_literal(node["lower"]), f.type), _value(*_literal(node["upper"]), f.type)
        return And((Cmp(f.name, ">=", low), Cmp(f.name, "<=", high)))
    if cls == "OPERATOR" and kind == "COMPARE_IN":
        f = _column(node["children"][0], schema)
        return In(f.name, tuple(_value(*_literal(c), f.type) for c in node["children"][1:]))
    if cls == "OPERATOR" and kind == "OPERATOR_NOT":
        inner = node["children"][0]
        if inner.get("type") == "COMPARE_IN":
            term = _term(inner, schema)
            if isinstance(term, In):
                return In(term.column, term.values, negated=True)
        raise _NotPushable
    if cls == "OPERATOR" and kind in ("OPERATOR_IS_NULL", "OPERATOR_IS_NOT_NULL"):
        f = _column(node["children"][0], schema)
        if pa.types.is_nested(f.type):
            raise _NotPushable
        return IsNull(f.name, negated=kind == "OPERATOR_IS_NOT_NULL")
    if cls == "CONJUNCTION" and kind == "CONJUNCTION_OR":
        return Or(tuple(_term(c, schema) for c in node["children"]))
    if cls == "CONJUNCTION" and kind == "CONJUNCTION_AND":
        return And(tuple(_term(c, schema) for c in node["children"]))
    raise _NotPushable


def build_pushdown(where: str | None, schema: pa.Schema) -> Pushdown | None:
    """The terms of ``where`` that can be pushed to a reader of a table with ``schema``."""
    if not where:
        return None
    con = duckdb.connect()
    try:
        parsed_terms = parse_where(con, where)
        if parsed_terms is None:
            return None
        parsed, conjuncts = parsed_terms
        terms, nodes = [], []
        for node in conjuncts:
            try:
                terms.append(_term(node, schema))
                nodes.append(node)
            except (_NotPushable, KeyError, IndexError, TypeError):
                continue
        if not terms:
            return None
        sql = predicate_text(render_terms(con, parsed, nodes))
        return Pushdown(terms, sql, schema, complete=len(terms) == len(conjuncts))
    finally:
        con.close()


# --- To PyIceberg -----------------------------------------------------------------------------


def to_iceberg(pushdown: Pushdown) -> Any:
    from pyiceberg import expressions as ex

    def convert(term: Term) -> Any:
        if isinstance(term, Cmp):
            cls = {
                "=": ex.EqualTo,
                "!=": ex.NotEqualTo,
                "<": ex.LessThan,
                "<=": ex.LessThanOrEqual,
                ">": ex.GreaterThan,
                ">=": ex.GreaterThanOrEqual,
            }[term.op]
            return cls(term.column, _iceberg_value(term.value))
        if isinstance(term, In):
            values = {_iceberg_value(v) for v in term.values}
            return ex.NotIn(term.column, values) if term.negated else ex.In(term.column, values)
        if isinstance(term, IsNull):
            return ex.NotNull(term.column) if term.negated else ex.IsNull(term.column)
        children = [convert(t) for t in term.terms]
        combine = ex.Or if isinstance(term, Or) else ex.And
        result = children[0]
        for child in children[1:]:
            result = combine(result, child)
        return result

    expressions = [convert(t) for t in pushdown.terms]
    result = expressions[0]
    for e in expressions[1:]:
        result = ex.And(result, e)
    return result


def _iceberg_value(value: Any) -> Any:
    # PyIceberg literals take dates and timestamps as ISO strings, bound to the column's type.
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    return value


# --- To DataFusion SQL (delta-rs) -------------------------------------------------------------


def _df_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _df_literal(value: Any, t: pa.DataType) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, Decimal):
        return f"CAST('{value}' AS DECIMAL({t.precision},{t.scale}))"
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            return f"CAST('{value.isoformat()}' AS TIMESTAMP WITH TIME ZONE)"
        return f"CAST('{value.isoformat()}' AS TIMESTAMP)"
    if isinstance(value, dt.date):
        return f"CAST('{value.isoformat()}' AS DATE)"
    return "'" + str(value).replace("'", "''") + "'"


def to_datafusion(pushdown: Pushdown) -> str:
    schema = pushdown.schema

    def convert(term: Term) -> str:
        if isinstance(term, Cmp):
            t = schema.field(term.column).type
            return f"{_df_ident(term.column)} {term.op} {_df_literal(term.value, t)}"
        if isinstance(term, In):
            t = schema.field(term.column).type
            values = ", ".join(_df_literal(v, t) for v in term.values)
            return f"{_df_ident(term.column)} {'NOT IN' if term.negated else 'IN'} ({values})"
        if isinstance(term, IsNull):
            return f"{_df_ident(term.column)} IS {'NOT NULL' if term.negated else 'NULL'}"
        joiner = " OR " if isinstance(term, Or) else " AND "
        return "(" + joiner.join(convert(t) for t in term.terms) + ")"

    return " AND ".join(f"({convert(t)})" for t in pushdown.terms)


# --- To HiveQL --------------------------------------------------------------------------------


def _hive_literal(value: Any, t: pa.DataType) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"cast('{value!r}' as double)"
    if isinstance(value, Decimal):
        return f"cast('{value}' as decimal({t.precision},{t.scale}))"
    if isinstance(value, dt.datetime):
        return f"timestamp '{value.replace(tzinfo=None).isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"date '{value.isoformat()}'"
    return hive_string(str(value))


def _spark_literal(value: Any, t: pa.DataType) -> str:
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:  # a timestamp column: the literal is UTC (see build_pushdown)
            return f"TIMESTAMP '{value.astimezone(dt.UTC).replace(tzinfo=None).isoformat(sep=' ')}+00:00'"
        return f"TIMESTAMP_NTZ '{value.isoformat(sep=' ')}'"
    return _hive_literal(value, t)


def to_spark_sql(pushdown: Pushdown) -> str:
    """The pushed terms in Spark SQL (Databricks)."""
    return to_hiveql(pushdown, hive_ident, literal=_spark_literal)


def to_hiveql(
    pushdown: Pushdown,
    column: Callable[[str], str],
    literal: Callable[[Any, pa.DataType], str] = _hive_literal,
) -> str:
    """The pushed terms in HiveQL; ``column`` renders a column as lakediff reads it."""
    schema = pushdown.schema

    def convert(term: Term) -> str:
        if isinstance(term, Cmp):
            t = schema.field(term.column).type
            op = "<>" if term.op == "!=" else term.op
            return f"{column(term.column)} {op} {literal(term.value, t)}"
        if isinstance(term, In):
            t = schema.field(term.column).type
            values = ", ".join(literal(v, t) for v in term.values)
            return f"{column(term.column)} {'NOT IN' if term.negated else 'IN'} ({values})"
        if isinstance(term, IsNull):
            return f"{column(term.column)} IS {'NOT NULL' if term.negated else 'NULL'}"
        joiner = " OR " if isinstance(term, Or) else " AND "
        return "(" + joiner.join(convert(t) for t in term.terms) + ")"

    return " AND ".join(f"({convert(t)})" for t in pushdown.terms)


# --- To Trino SQL -----------------------------------------------------------------------------


def _trino_literal(value: Any, t: pa.DataType) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"DOUBLE '{value!r}'"
    if isinstance(value, Decimal):
        return f"CAST(DECIMAL '{value}' AS decimal({t.precision},{t.scale}))"
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:  # a timestamp-with-time-zone column: the literal is UTC
            return f"TIMESTAMP '{value.astimezone(dt.UTC).replace(tzinfo=None).isoformat(sep=' ')} UTC'"
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"
    return trino_string(str(value))


def to_trino_sql(pushdown: Pushdown, column: Callable[[str], str]) -> str:
    """The pushed terms in Trino SQL; ``column`` renders a column as lakediff reads it."""
    return to_hiveql(pushdown, column, literal=_trino_literal)
