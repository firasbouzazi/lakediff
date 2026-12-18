"""The portable checksum (SPEC.md section 12): the same bucket totals from DuckDB and HiveQL.

Every compared column becomes canonical text, rows are encoded unambiguously and hashed with
md5, which both engines compute on the same UTF-8 bytes. Each engine's canonical text parses
back to the value, so equal totals mean equal rows; where the engines print an equal value
differently, the bucket only looks different and is then compared row by row.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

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
