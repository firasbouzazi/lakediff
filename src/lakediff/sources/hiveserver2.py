"""Read Hive tables through HiveServer2 (impyla), for what cannot be read from files.

Used for transactional (ACID) tables, views and storage formats lakediff cannot read itself.
Values are fetched without client-side conversion (strings, complex types as JSON) and converted
to the metastore's declared types, the same way as values parsed from text files.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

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


def read_hiveserver2(
    cfg: dict[str, Any],
    database: str,
    table: str,
    schema: pa.Schema,
    char_columns: set[str],
) -> pa.RecordBatchReader:
    """Stream ``SELECT <schema columns> FROM database.table`` as batches of ``schema``."""
    batch_size = int(cfg.get("batch_size", DEFAULT_BATCH_SIZE))
    session = {str(k): str(v) for k, v in (cfg.get("session_config") or {}).items()}
    sql = build_select(database, table, schema.names)

    def batches() -> Iterator[pa.RecordBatch]:
        conn = connect_hiveserver2(cfg)
        try:
            cursor = conn.cursor(convert_types=False, configuration=session or None)
            try:
                cursor.execute(sql)
                while rows := cursor.fetchmany(batch_size):
                    table = convert_columns([[r[i] for r in rows] for i in range(len(schema))], schema)
                    for name in char_columns & set(schema.names):
                        i = schema.get_field_index(name)
                        table = table.set_column(i, schema.field(i), pc.utf8_rtrim(table[name], " "))
                    yield from table.to_batches()
            except SourceError:
                raise
            except Exception as e:
                raise SourceError(f"HiveServer2 query failed ({sql}): {e}") from e
            finally:
                cursor.close()
        finally:
            conn.close()

    return pa.RecordBatchReader.from_batches(schema, batches())
