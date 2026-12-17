"""Convert Hive values given as text (text files) or JSON (HiveServer2) to declared Arrow types.

Both read routes go through these functions so a value converts the same way whichever route
reads it. As in Hive, a value that does not parse as its column's type becomes NULL.
"""

from __future__ import annotations

import base64
import binascii
import datetime as dt
import json
import re
from collections.abc import Sequence
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

import duckdb
import pyarrow as pa

_FRACTION = re.compile(r"(\.\d{6})\d+")  # Python parses at most microseconds

_DUCKDB_TYPES = {
    pa.int8(): "TINYINT",
    pa.int16(): "SMALLINT",
    pa.int32(): "INTEGER",
    pa.int64(): "BIGINT",
    pa.bool_(): "BOOLEAN",
    pa.float32(): "FLOAT",
    pa.float64(): "DOUBLE",
    pa.string(): "VARCHAR",
    pa.date32(): "DATE",
    pa.timestamp("us"): "TIMESTAMP",
}


def duckdb_type(t: pa.DataType) -> str:
    if pa.types.is_decimal(t):
        return f"DECIMAL({t.precision},{t.scale})"
    return _DUCKDB_TYPES[t]


def cast_strings(strings: pa.Table, schema: pa.Schema) -> pa.Table:
    """Cast the string columns of ``strings``, by position, to the primitive types of ``schema``."""
    con = duckdb.connect()
    try:
        con.register("strings", strings)
        exprs = []
        for name, f in zip(strings.column_names, schema, strict=True):
            col = '"' + name.replace('"', '""') + '"'
            if f.type in (pa.string(), pa.binary()):
                exprs.append(col)
            elif f.type == pa.bool_():  # Hive accepts only true/false, unlike DuckDB (yes, 1, t, ...)
                exprs.append(f"CASE lower({col}) WHEN 'true' THEN true WHEN 'false' THEN false END")
            else:
                exprs.append(f"TRY_CAST({col} AS {duckdb_type(f.type)})")
        relation = con.sql(f"SELECT {', '.join(f'{e} AS c{i}' for i, e in enumerate(exprs))} FROM strings")
        fetch = getattr(relation, "to_arrow_table", None) or relation.arrow
        table = fetch()
    finally:
        con.close()
    columns = [
        _decode_binary(table.column(i)) if f.type == pa.binary() else table.column(i).cast(f.type)
        for i, f in enumerate(schema)
    ]
    return pa.Table.from_arrays(columns, schema=schema)


def _decode_binary(strings: pa.ChunkedArray) -> pa.Array:
    """Hive text files store binary as base64; values that are not base64 are kept as raw bytes."""
    out = []
    for v in strings.to_pylist():
        if v is None:
            out.append(None)
            continue
        try:
            out.append(base64.b64decode(v, validate=True))
        except (binascii.Error, ValueError):
            out.append(v.encode())
    return pa.array(out, pa.binary())


def as_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def convert_json(value: Any, t: pa.DataType) -> Any:
    """Convert one JSON-decoded value to a Python value of Arrow type ``t`` (None if invalid)."""
    if value is None:
        return None
    try:
        if pa.types.is_list(t):
            return [convert_json(v, t.value_type) for v in value] if isinstance(value, list) else None
        if pa.types.is_map(t):
            if not isinstance(value, dict):
                return None
            items = [(convert_json(k, t.key_type), convert_json(v, t.item_type)) for k, v in value.items()]
            return [(k, v) for k, v in items if k is not None]
        if pa.types.is_struct(t):
            if not isinstance(value, dict):
                return None
            by_lower = {str(k).lower(): v for k, v in value.items()}
            return {f.name: convert_json(by_lower.get(f.name.lower()), f.type) for f in t}
        if pa.types.is_boolean(t):
            if isinstance(value, bool):
                return value
            return {"true": True, "false": False}.get(as_text(value).lower())
        if pa.types.is_integer(t):
            return int(as_text(value).strip())
        if pa.types.is_floating(t):
            return float(as_text(value).strip())
        if pa.types.is_decimal(t):
            d = Decimal(as_text(value).strip())
            return d.quantize(Decimal(1).scaleb(-t.scale), ROUND_HALF_UP) if d.is_finite() else None
        if pa.types.is_date(t):
            return dt.date.fromisoformat(as_text(value).strip()[:10])
        if pa.types.is_timestamp(t):
            return dt.datetime.fromisoformat(_FRACTION.sub(r"\1", as_text(value).strip()))
        if pa.types.is_binary(t):
            return value if isinstance(value, bytes) else as_text(value).encode()
        return as_text(value)
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        return None


def _fits(value: Any, t: pa.DataType) -> bool:
    try:
        pa.array([value], t)
    except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
        return False
    return True


def _convert_nested(values: Sequence[Any], t: pa.DataType) -> pa.Array:
    out = []
    for v in values:
        try:
            out.append(None if v is None else convert_json(json.loads(as_text(v)), t))
        except ValueError:
            out.append(None)
    try:
        return pa.array(out, t)
    except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):  # e.g. an int out of range
        return pa.array([v if _fits(v, t) else None for v in out], t)


def convert_columns(columns: Sequence[Sequence[Any]], schema: pa.Schema) -> pa.Table:
    """Convert raw columns (strings, numbers, bytes, JSON text for complex types) to ``schema``."""
    arrays: list[Any] = [None] * len(schema)
    primitive: list[int] = []
    for i, (values, f) in enumerate(zip(columns, schema, strict=True)):
        if pa.types.is_nested(f.type):
            arrays[i] = _convert_nested(values, f.type)
        elif pa.types.is_binary(f.type):
            arrays[i] = pa.array(
                [None if v is None else v if isinstance(v, bytes) else as_text(v).encode() for v in values],
                pa.binary(),
            )
        else:
            primitive.append(i)
    if primitive:
        strings = pa.table(
            {
                f"c{i}": pa.array([None if v is None else as_text(v) for v in columns[i]], pa.string())
                for i in primitive
            }
        )
        cast = cast_strings(strings, pa.schema([schema.field(i) for i in primitive]))
        for j, i in enumerate(primitive):
            arrays[i] = cast.column(j).combine_chunks()
    return pa.Table.from_arrays(arrays, schema=schema)
