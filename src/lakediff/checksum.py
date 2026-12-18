"""The portable checksum (SPEC.md section 12): the same bucket totals from DuckDB and HiveQL.

Every compared column becomes canonical text, rows are encoded unambiguously and hashed with
md5, which both engines compute on the same UTF-8 bytes. Each engine's canonical text parses
back to the value, so equal totals mean equal rows; where the engines print an equal value
differently, the bucket only looks different and is then compared row by row.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

import pyarrow as pa

from lakediff.normalize import Rules, tolerance_decimals

# Text length of a timestamp up to and including the kept fraction digits, per precision rule.
_TIMESTAMP_KEEP = {"s": 20, "ms": 23, "us": 26}
_TIMESTAMP_LEN = 29  # yyyy-MM-dd HH:mm:ss.fffffffff
DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"


def _scale_duckdb(rules: Rules) -> str:
    return f"CAST('1e{tolerance_decimals(rules.float_tolerance or 1)}' AS DOUBLE)"


def _scale_hive(rules: Rules) -> str:
    return f"cast('1e{tolerance_decimals(rules.float_tolerance or 1)}' as double)"


# With float_tolerance, doubles are compared as round(x * 10^d): both engines compute the
# product identically (IEEE 754) and round an exact double the same way (half away from zero),
# where round(x, d) differs (Hive rounds the shortest decimal form: round(2.675, 2) = 2.68).


class Unsupported(Exception):
    """The checksum cannot be computed remotely; the message says why."""


# --- DuckDB -------------------------------------------------------------------------------

# Java's Double.toString, from DuckDB's shortest round-trip digits: plain notation for
# 1e-3 <= |x| < 1e7 (at least one fraction digit), else d.dddE<exp>.
DUCKDB_MACROS = [
    """CREATE OR REPLACE MACRO __ld_jd3(d, pp) AS CASE WHEN pp - 1 >= -3 AND pp - 1 < 7 THEN
        CASE WHEN pp <= 0 THEN '0.' || repeat('0', -pp) || d
             WHEN pp >= length(d) THEN d || repeat('0', pp - length(d)) || '.0'
             ELSE d[1:pp] || '.' || d[pp + 1:] END
        ELSE d[1:1] || '.' || CASE WHEN length(d) > 1 THEN d[2:] ELSE '0' END
             || 'E' || CAST(pp - 1 AS VARCHAR) END""",
    """CREATE OR REPLACE MACRO __ld_jd2(dall, intlen, e) AS
        __ld_jd3(rtrim(ltrim(dall, '0'), '0'), intlen + e - (length(dall) - length(ltrim(dall, '0'))))""",
    """CREATE OR REPLACE MACRO __ld_jd1(m, e) AS
        __ld_jd2(replace(m, '.', ''),
                 CASE WHEN contains(m, '.') THEN strpos(m, '.') - 1 ELSE length(m) END, e)""",
    """CREATE OR REPLACE MACRO __ld_jd0(s) AS
        __ld_jd1(split_part(s, 'e', 1),
                 CASE WHEN contains(s, 'e') THEN CAST(split_part(s, 'e', 2) AS INTEGER) ELSE 0 END)""",
    """CREATE OR REPLACE MACRO java_double(x) AS CASE
        WHEN isnan(x) THEN 'NaN'
        WHEN isinf(x) THEN CASE WHEN x > 0 THEN 'Infinity' ELSE '-Infinity' END
        WHEN x = 0 THEN CASE WHEN signbit(x) THEN '-0.0' ELSE '0.0' END
        -- Java's plain range, where DuckDB prints the same text: the common case, 70x faster
        WHEN abs(x) >= 0.001 AND abs(x) < 10000000 THEN CAST(x AS VARCHAR)
        ELSE CASE WHEN x < 0 THEN '-' ELSE '' END || __ld_jd0(CAST(abs(x) AS VARCHAR)) END""",
]

_INTEGER_TYPES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
)


def duckdb_text(col: str, duck_type: str, rules: Rules) -> str:
    """Canonical text of a normalized column already cast to the common type ``duck_type``."""
    t = duck_type.upper()
    if t == "BOOLEAN":
        return f"CASE WHEN {col} THEN 'true' WHEN NOT {col} THEN 'false' END"  # NULL stays NULL
    if t in _INTEGER_TYPES or t.startswith("DECIMAL") or t in ("VARCHAR", "DATE"):
        return f"CAST({col} AS VARCHAR)"
    if t in ("FLOAT", "DOUBLE", "REAL"):
        x = f"CAST({col} AS DOUBLE)"
        if rules.float_tolerance is not None:
            # + 0.0 turns -0.0 into 0.0, as Java's BigDecimal rounding does
            x = f"(round({x} * {_scale_duckdb(rules)}) + 0.0)"
        return f"java_double({x})"
    if t == "TIMESTAMP_NS":
        return f"strftime({col}, '%Y-%m-%d %H:%M:%S.%n')"
    if t in ("TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP_S"):
        return f"(strftime(CAST({col} AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%f') || '000')"
    if t == "BLOB":
        return f"to_base64({col})"
    raise Unsupported(f"no portable checksum for type {duck_type}")


def duckdb_encode(texts: Sequence[str]) -> str:
    """Unambiguous concatenation: ``N`` for NULL, else ``<bytes>:<text>``."""
    parts = [
        f"(CASE WHEN {t} IS NULL THEN 'N' ELSE CAST(strlen({t}) AS VARCHAR) || ':' || {t} END)" for t in texts
    ]
    return " || ".join(parts)


def duckdb_bucket(key_text: str, buckets: int) -> str:
    return f"(CAST('0x' || substr(md5({key_text}), 1, 8) AS BIGINT) % {buckets})"


def duckdb_hash_part(h: str, part: int) -> str:
    """The ``part``-th (0 or 1) 32-bit chunk of an md5 hex digest, as a BIGINT."""
    return f"CAST('0x' || substr({h}, {1 + 8 * part}, 8) AS BIGINT)"


# --- HiveQL -------------------------------------------------------------------------------

_HIVE_INTEGERS = ("tinyint", "smallint", "int", "integer", "bigint")
_HIVE_UNSUPPORTED = ("array", "map", "struct", "uniontype", "interval", "void")


def hive_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def hive_string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def hive_column(name: str, hive_type: str, *, partition: bool = False) -> str:
    """The column as lakediff reads it: char without padding, default partition as NULL."""
    t = hive_type.strip().lower()
    expr = hive_ident(name)
    if t.startswith(("char", "varchar")):
        expr = f"cast({expr} as string)"
    if partition and t.startswith(("string", "char", "varchar")):
        expr = f"if({expr} = '{DEFAULT_PARTITION}', NULL, {expr})"
    return expr


def hive_text(name: str, hive_type: str, duck_type: str, rules: Rules, *, partition: bool = False) -> str:
    """Canonical text, in HiveQL, of column ``name`` normalized and cast to ``duck_type``."""
    h = hive_type.strip().lower()
    t = duck_type.upper()
    if h.startswith(_HIVE_UNSUPPORTED) or "local time zone" in h:
        raise Unsupported(f"column {name} of type {hive_type}")
    is_string = h.startswith(("string", "char", "varchar"))
    x = hive_column(name, h, partition=partition)
    if is_string:
        if rules.trim_strings:
            x = f"trim({x})"
        if rules.null_equals_empty_string:
            x = f"if({x} = '', NULL, {x})"
    if h == "timestamp" and rules.timezone.upper() != "UTC":
        x = f"to_utc_timestamp({x}, {hive_string(rules.timezone)})"

    if t == "BOOLEAN" and h == "boolean":
        return f"if({x} IS NULL, NULL, if({x}, 'true', 'false'))"
    if t in _INTEGER_TYPES and h.startswith(_HIVE_INTEGERS):
        return f"cast({x} as string)"
    m = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", t)
    if m and (h.startswith(_HIVE_INTEGERS) or h.startswith("decimal")):
        return f"cast(cast({x} as decimal({m.group(1)},{m.group(2)})) as string)"
    if t in ("FLOAT", "DOUBLE", "REAL") and (
        h in ("float", "double") or h.startswith(("decimal", *_HIVE_INTEGERS))
    ):
        x = f"cast({x} as double)"
        if rules.float_tolerance is not None:
            x = f"round({x} * {_scale_hive(rules)}, 0)"
        return f"cast({x} as string)"
    if t == "VARCHAR":
        return x if is_string else f"cast({x} as string)"
    if t == "DATE" and h == "date":
        return f"cast({x} as string)"
    if t.startswith("TIMESTAMP") and h in ("timestamp", "date"):
        s = f"cast(cast({x} as timestamp) as string)"
        full = f"rpad(if(instr({s}, '.') = 0, concat({s}, '.'), {s}), {_TIMESTAMP_LEN}, '0')"
        if rules.timestamp_precision:
            keep = _TIMESTAMP_KEEP[rules.timestamp_precision]
            full = f"rpad(substr({full}, 1, {keep}), {_TIMESTAMP_LEN}, '0')"
        return full
    if t == "BLOB" and h == "binary":
        return f"base64({x})"
    raise Unsupported(f"column {name}: {hive_type} compared as {duck_type}")


def hive_encode(texts: Sequence[str]) -> str:
    parts = [f"if({t} IS NULL, 'N', concat(cast(octet_length({t}) as string), ':', {t}))" for t in texts]
    return parts[0] if len(parts) == 1 else f"concat({', '.join(parts)})"


def hive_bucket(key_text: str, buckets: int) -> str:
    return f"pmod(cast(conv(substr(md5({key_text}), 1, 8), 16, 10) as bigint), {buckets})"


def hive_hash_part(h: str, part: int) -> str:
    return f"cast(conv(substr({h}, {1 + 8 * part}, 8), 16, 10) as bigint)"


# --- Spark SQL (Databricks) ---------------------------------------------------------------
# The same functions as HiveQL (md5, conv, octet_length, pmod, concat): hive_encode,
# hive_bucket and hive_hash_part apply as they are. Column types come from the Delta schema.

_MICROS_PER_DAY = 86_400_000_000


def _spark_utc_text(x: str) -> str:
    """yyyy-MM-dd HH:mm:ss.ffffff000 of a Spark TIMESTAMP in UTC, whatever the session time zone."""
    m = f"unix_micros({x})"
    tod = f"pmod({m}, {_MICROS_PER_DAY})"
    day = f"cast(({m} - {tod}) div {_MICROS_PER_DAY} as int)"

    def two(expr: str) -> str:
        return f"lpad(cast({expr} as string), 2, '0')"

    return (
        f"concat(cast(date_from_unix_date({day}) as string), ' ', {two(f'{tod} div 3600000000')}, ':', "
        f"{two(f'pmod({tod} div 60000000, 60)')}, ':', {two(f'pmod({tod} div 1000000, 60)')}, '.', "
        f"lpad(cast(pmod({tod}, 1000000) as string), 6, '0'), '000')"
    )


def spark_text(name: str, arrow_type: pa.DataType, duck_type: str, rules: Rules) -> str:
    """Canonical text, in Spark SQL, of Delta column ``name`` normalized and cast to ``duck_type``."""
    a, t = arrow_type, duck_type.upper()
    x = hive_ident(name)
    is_string = pa.types.is_string(a) or pa.types.is_large_string(a) or pa.types.is_string_view(a)
    if pa.types.is_nested(a) or not (
        is_string
        or pa.types.is_integer(a)
        or pa.types.is_floating(a)
        or pa.types.is_decimal(a)
        or pa.types.is_boolean(a)
        or pa.types.is_date(a)
        or pa.types.is_timestamp(a)
        or pa.types.is_binary(a)
        or pa.types.is_large_binary(a)
    ):
        raise Unsupported(f"column {name} of type {a}")
    numeric = pa.types.is_integer(a) or pa.types.is_decimal(a)
    if is_string:
        if rules.trim_strings:
            x = f"trim({x})"
        if rules.null_equals_empty_string:
            x = f"if({x} = '', NULL, {x})"
    naive = pa.types.is_timestamp(a) and a.tz is None
    if naive and rules.timezone.upper() != "UTC":
        raise Unsupported(f"column {name}: timestamp_ntz with the timezone rule {rules.timezone}")

    if t == "BOOLEAN" and pa.types.is_boolean(a):
        return f"if({x} IS NULL, NULL, if({x}, 'true', 'false'))"
    if t in _INTEGER_TYPES and pa.types.is_integer(a):
        return f"cast({x} as string)"
    m = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", t)
    if m and numeric:
        return f"cast(cast({x} as decimal({m.group(1)},{m.group(2)})) as string)"
    if t in ("FLOAT", "DOUBLE", "REAL") and (numeric or pa.types.is_floating(a)):
        x = f"cast({x} as double)"
        if rules.float_tolerance is not None:
            x = f"round({x} * {_scale_hive(rules)}, 0)"
        return f"cast({x} as string)"
    if t == "VARCHAR":
        return x if is_string else f"cast({x} as string)"
    if t == "DATE" and pa.types.is_date(a):
        return f"cast({x} as string)"
    if t.startswith("TIMESTAMP") and (pa.types.is_timestamp(a) or pa.types.is_date(a)):
        if pa.types.is_timestamp(a) and a.tz is not None:
            full = _spark_utc_text(x)
        else:
            s = f"cast({x if naive else f'cast({x} as timestamp_ntz)'} as string)"
            full = f"rpad(if(instr({s}, '.') = 0, concat({s}, '.'), {s}), {_TIMESTAMP_LEN}, '0')"
        if rules.timestamp_precision:
            keep = _TIMESTAMP_KEEP[rules.timestamp_precision]
            full = f"rpad(substr({full}, 1, {keep}), {_TIMESTAMP_LEN}, '0')"
        return full
    if t == "BLOB" and (pa.types.is_binary(a) or pa.types.is_large_binary(a)):
        return f"base64({x})"
    raise Unsupported(f"column {name}: {a} compared as {duck_type}")


# --- Queries (HiveQL and Spark SQL) -------------------------------------------------------

_B, _H = "`__lakediff_b`", "`__lakediff_h`"  # not to clash with the table's columns


def checksum_query(bucket: str, row_hash: str, source: str) -> str:
    """Per bucket: rows and the sums of the two hash parts."""
    return (
        f"SELECT {_B}, count(*), sum({hive_hash_part(_H, 0)}), sum({hive_hash_part(_H, 1)}) "
        f"FROM (SELECT {bucket} AS {_B}, {row_hash} AS {_H} FROM {source}) x GROUP BY {_B}"
    )


def fetch_query(columns: Sequence[str], bucket: str, source: str, buckets: Sequence[int] | None) -> str:
    """The columns and the bucket of every row in ``buckets`` (all rows if None)."""
    cols = ", ".join(hive_ident(c) for c in columns)
    sql = f"SELECT {cols}, {_B} FROM (SELECT {cols}, {bucket} AS {_B} FROM {source}) x"
    if buckets is not None:
        sql += f" WHERE {_B} IN ({', '.join(str(int(b)) for b in buckets)})"
    return sql


# --- Trino --------------------------------------------------------------------------------
# Column types come from Trino itself (information_schema.columns), e.g. ``decimal(12,2)``,
# ``timestamp(6) with time zone``, ``char(4)``.

_TRINO_INTEGERS = ("tinyint", "smallint", "integer", "bigint")
_TRINO_TIMESTAMP = re.compile(r"timestamp(?:\((\d+)\))?( with time zone)?")


def trino_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def trino_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def trino_timestamp_digits(trino_type: str) -> int | None:
    """Fraction digits of a Trino timestamp type, None for other types."""
    m = _TRINO_TIMESTAMP.fullmatch(trino_type.strip().lower())
    return None if m is None else int(m.group(1) or 3)


def trino_column(name: str, trino_type: str) -> str:
    """The column as lakediff reads it: char without its padding."""
    x = trino_ident(name)
    return f"rtrim(cast({x} as varchar))" if trino_type.strip().lower().startswith("char") else x


def _trino_ts9(x: str, trino_type: str, rules: Rules) -> str:
    """A timestamp(9) in UTC wall time, whatever the session time zone."""
    m = _TRINO_TIMESTAMP.fullmatch(trino_type)
    if m and m.group(2):
        return f"cast(at_timezone({x}, 'UTC') as timestamp(9))"
    if m and rules.timezone.upper() != "UTC":
        return f"cast(at_timezone(with_timezone({x}, {trino_string(rules.timezone)}), 'UTC') as timestamp(9))"
    return f"cast({x} as timestamp(9))"


def trino_text(name: str, trino_type: str, duck_type: str, rules: Rules) -> str:
    """Canonical text, in Trino SQL, of column ``name`` normalized and cast to ``duck_type``."""
    tt = trino_type.strip().lower()
    t = duck_type.upper()
    is_string = tt.startswith(("varchar", "char"))
    is_integer = tt in _TRINO_INTEGERS
    is_numeric = is_integer or tt.startswith("decimal")
    is_timestamp = _TRINO_TIMESTAMP.fullmatch(tt) is not None
    if not (
        is_string or is_numeric or is_timestamp or tt in ("boolean", "real", "double", "date", "varbinary")
    ):
        raise Unsupported(f"column {name} of type {trino_type}")
    x = trino_column(name, tt)
    if is_string:
        if rules.trim_strings:
            x = f"trim(BOTH ' ' FROM {x})"
        if rules.null_equals_empty_string:
            x = f"nullif({x}, '')"

    if t == "BOOLEAN" and tt == "boolean":
        return f"CASE WHEN {x} THEN 'true' WHEN NOT {x} THEN 'false' END"  # if(NULL, ..) is false
    if t in _INTEGER_TYPES and is_integer:
        return f"cast({x} as varchar)"
    m = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", t)
    if m and is_numeric:
        return f"cast(cast({x} as decimal({m.group(1)},{m.group(2)})) as varchar)"
    if t in ("FLOAT", "DOUBLE", "REAL") and (is_numeric or tt in ("real", "double")):
        x = f"cast({x} as double)"
        if rules.float_tolerance is not None:
            d = tolerance_decimals(rules.float_tolerance)
            x = f"(round({x} * DOUBLE '1e{d}') + 0e0)"  # + 0e0 turns -0.0 into 0.0
        # Java's Double.toString; cast(double as varchar) is always scientific
        return f"CASE WHEN {x} IS NOT NULL THEN format('%s', {x}) END"
    if t == "VARCHAR" and (is_string or is_integer or tt == "boolean"):
        return x if is_string else f"cast({x} as varchar)"
    if t == "DATE" and tt == "date":
        return f"cast({x} as varchar)"
    if t.startswith("TIMESTAMP") and (is_timestamp or tt == "date"):
        full = f"cast({_trino_ts9(x, tt, rules)} as varchar)"
        if rules.timestamp_precision:
            keep = _TIMESTAMP_KEEP[rules.timestamp_precision]
            full = f"rpad(substr({full}, 1, {keep}), {_TIMESTAMP_LEN}, '0')"
        return full
    if t == "BLOB" and tt == "varbinary":
        return f"to_base64({x})"
    raise Unsupported(f"column {name}: {trino_type} compared as {duck_type}")


def trino_encode(texts: Sequence[str]) -> str:
    parts = [
        f"(CASE WHEN {t} IS NULL THEN 'N' ELSE cast(length(to_utf8({t})) as varchar) || ':' || {t} END)"
        for t in texts
    ]
    return " || ".join(parts)


def trino_md5(text: str) -> str:
    return f"to_hex(md5(to_utf8({text})))"


def trino_hash_part(h: str, part: int) -> str:
    return f"from_base(substr({h}, {1 + 8 * part}, 8), 16)"


def trino_bucket(key_text: str, buckets: int) -> str:
    return f"({trino_hash_part(trino_md5(key_text), 0)} % {buckets})"


_TB, _TH = '"__lakediff_b"', '"__lakediff_h"'


def trino_checksum_query(bucket: str, row_hash: str, source: str) -> str:
    return (
        f"SELECT {_TB}, count(*), sum({trino_hash_part(_TH, 0)}), sum({trino_hash_part(_TH, 1)}) "
        f"FROM (SELECT {bucket} AS {_TB}, {row_hash} AS {_TH} FROM {source}) x GROUP BY {_TB}"
    )


def trino_fetch_query(
    columns: Sequence[tuple[str, str]], bucket: str, source: str, buckets: Sequence[int] | None
) -> str:
    """``columns`` as (name, expression); every row in ``buckets`` (all rows if None)."""
    inner = ", ".join(f"{expr} AS {trino_ident(n)}" for n, expr in columns)
    outer = ", ".join(trino_ident(n) for n, _ in columns)
    sql = f"SELECT {outer}, {_TB} FROM (SELECT {inner}, {bucket} AS {_TB} FROM {source}) x"
    if buckets is not None:
        sql += f" WHERE {_TB} IN ({', '.join(str(int(b)) for b in buckets)})"
    return sql
