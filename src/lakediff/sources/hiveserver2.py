"""Read Hive tables through HiveServer2 (impyla), for what cannot be read from files.

Used for transactional (ACID) tables, views and storage formats lakediff cannot read itself.
Values are fetched without client-side conversion (strings, complex types as JSON) and converted
to the metastore's declared types, the same way as values parsed from text files.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from lakediff.checksum import DEFAULT_PARTITION
from lakediff.errors import SourceError
from lakediff.sources.hivevalues import convert_columns

DEFAULT_BATCH_SIZE = 10_000


def connect_hiveserver2(cfg: dict[str, Any]) -> Any:
    """Open a DB-API connection to HiveServer2 (tests replace this with a fake one)."""
    from impala.dbapi import connect

    kwargs: dict[str, Any] = {
        "host": str(cfg["host"]),
        "port": int(cfg.get("port", 10000)),
        "auth_mechanism": str(cfg.get("auth", "PLAIN")).upper(),
        "use_ssl": bool(cfg.get("use_ssl", False)),
    }
    if cfg.get("user") is not None:
        kwargs["user"] = str(cfg["user"])
    if cfg.get("password") is not None:
        kwargs["password"] = str(cfg["password"])
    if kwargs["auth_mechanism"] == "GSSAPI":
        kwargs["kerberos_service_name"] = str(cfg.get("kerberos_service_name", "hive"))
    if cfg.get("http_path"):
        kwargs.update(use_http_transport=True, http_path=str(cfg["http_path"]))
    try:
        return connect(**kwargs)
    except Exception as e:
        raise SourceError(f"cannot connect to HiveServer2 {kwargs['host']}:{kwargs['port']}: {e}") from e


def _ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def build_select(database: str, table: str, columns: list[str]) -> str:
    return f"SELECT {', '.join(_ident(c) for c in columns)} FROM {_ident(database)}.{_ident(table)}"


_NUMERIC = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
_NUMERIC_TYPES = ("tinyint", "smallint", "int", "integer", "bigint", "float", "double", "decimal")


def _hive_literal(value: str, hive_type: str) -> str:
    base = hive_type.strip().lower()
    if base.startswith(_NUMERIC_TYPES) and _NUMERIC.match(value):
        return value
    if base == "boolean" and value.lower() in ("true", "false"):
        return value.lower()
    # Hive string literals use backslash escapes.
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _default_partition(name: str) -> str:
    # HiveServer2 returns the default partition of a string column as the marker itself, so
    # `IS NULL` alone does not select it; other types read as NULL.
    return f"({_ident(name)} IS NULL OR {_ident(name)} = '{DEFAULT_PARTITION}')"


def _key_condition(name: str, hive_type: str, value: str) -> str:
    if value == DEFAULT_PARTITION:
        return _default_partition(name)
    return f"{_ident(name)} = {_hive_literal(value, hive_type)}"


def partition_predicate(keys: list[tuple[str, str]], partitions: list[list[str]]) -> str:
    """HiveQL condition selecting exactly these partitions, built from their metastore values."""
    if len(keys) == 1:
        (name, hive_type) = keys[0]
        values = [p[0] for p in partitions]
        literals = [_hive_literal(v, hive_type) for v in values if v != DEFAULT_PARTITION]
        terms = [f"{_ident(name)} IN ({', '.join(literals)})"] if literals else []
        if DEFAULT_PARTITION in values:
            terms.append(_default_partition(name))
        return terms[0] if len(terms) == 1 else "(" + " OR ".join(terms) + ")"
    rows = [
        "(" + " AND ".join(_key_condition(n, t, v) for (n, t), v in zip(keys, p, strict=True)) + ")"
        for p in partitions
    ]
    return "(" + " OR ".join(rows) + ")"


def read_hiveserver2(
    cfg: dict[str, Any],
    database: str,
    table: str,
    schema: pa.Schema,
    char_columns: set[str],
    condition: str | None = None,
    partition_columns: set[str] | None = None,
) -> pa.RecordBatchReader:
    """Stream ``SELECT <schema columns> FROM database.table [WHERE condition]`` as ``schema``."""
    sql = build_select(database, table, schema.names)
    if condition:
        sql += f" WHERE {condition}"
    return stream_query(cfg, sql, schema, char_columns, partition_columns)


def run_query(cfg: dict[str, Any], sql: str) -> list[tuple]:
    """Run a query returning few rows (e.g. aggregates)."""
    return list(stream_rows(cfg, sql))


def stream_rows(cfg: dict[str, Any], sql: str, batch_size: int | None = None) -> Iterator[Any]:
    """Raw rows of a query, in batches of ``batch_size`` (lists of rows), or one by one."""
    session = {str(k): str(v) for k, v in (cfg.get("session_config") or {}).items()}
    conn = connect_hiveserver2(cfg)
    try:
        cursor = conn.cursor(convert_types=False, configuration=session or None)
        try:
            cursor.execute(sql)
            while rows := cursor.fetchmany(batch_size or DEFAULT_BATCH_SIZE):
                if batch_size:
                    yield rows
                else:
                    yield from rows
        except SourceError:
            raise
        except Exception as e:
            raise SourceError(f"HiveServer2 query failed ({sql}): {e}") from e
        finally:
            cursor.close()
    finally:
        conn.close()


def stream_query(
    cfg: dict[str, Any],
    sql: str,
    schema: pa.Schema,
    char_columns: set[str],
    partition_columns: set[str] | None = None,
) -> pa.RecordBatchReader:
    """Stream a query's rows (one column per field of ``schema``) converted to ``schema``."""
    batch_size = int(cfg.get("batch_size", DEFAULT_BATCH_SIZE))
    markers = [i for i, name in enumerate(schema.names) if name in (partition_columns or set())]

    def batches() -> Iterator[pa.RecordBatch]:
        for rows in stream_rows(cfg, sql, batch_size):
            columns = [[r[i] for r in rows] for i in range(len(schema))]
            for i in markers:  # the default partition is NULL, as when reading files
                columns[i] = [None if v == DEFAULT_PARTITION else v for v in columns[i]]
            table = convert_columns(columns, schema)
            for name in char_columns & set(schema.names):
                i = schema.get_field_index(name)
                table = table.set_column(i, schema.field(i), pc.utf8_rtrim(table[name], " "))
            yield from table.to_batches()

    return pa.RecordBatchReader.from_batches(schema, batches())
