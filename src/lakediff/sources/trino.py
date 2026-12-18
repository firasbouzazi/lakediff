"""Bucket checksums computed by Trino (SPEC.md section 14)."""

from __future__ import annotations

import getpass
from collections.abc import Iterator, Sequence
from typing import Any

import pyarrow as pa

from lakediff.checksum import (
    Unsupported,
    trino_bucket,
    trino_checksum_query,
    trino_column,
    trino_encode,
    trino_fetch_query,
    trino_ident,
    trino_md5,
    trino_string,
    trino_text,
    trino_timestamp_digits,
)
from lakediff.config import expand_env
from lakediff.errors import SourceError
from lakediff.sources import ChecksumRequest
from lakediff.sources.pushdown import build_pushdown, to_trino_sql

BUCKET_COLUMN = "__bucket"
# Above this many mismatched buckets, fetch the whole table rather than a long IN list.
MAX_FETCHED_BUCKETS = 512
FETCH_ROWS = 10_000
_UNIT_DIGITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}


class TrinoClient:
    """Runs read-only queries on a Trino cluster with the settings of a catalog's ``trino`` block."""

    def __init__(self, cfg: dict[str, Any], *, hive: bool = False) -> None:
        self.cfg = cfg
        self.catalog = str(cfg["catalog"])
        self.hive = hive

    def _connect(self) -> Any:
        try:
            import trino
            from trino.auth import BasicAuthentication, JWTAuthentication
        except ImportError:
            raise SourceError(
                "checksums: trino needs the Trino client: pip install 'lakediff[trino]'"
            ) from None
        cfg = expand_env(self.cfg)
        user = str(cfg.get("user") or getpass.getuser())
        auth = None
        if cfg.get("password"):
            auth = BasicAuthentication(user, str(cfg["password"]))
        elif cfg.get("token"):
            auth = JWTAuthentication(str(cfg["token"]))
        scheme = str(cfg.get("http_scheme", "http")).lower()
        # The Hive connector reads timestamps to the millisecond unless asked for more.
        session = {f"{self.catalog}.timestamp_precision": "NANOSECONDS"} if self.hive else {}
        session.update({str(k): str(v) for k, v in (cfg.get("session_properties") or {}).items()})
        return trino.dbapi.connect(
            host=str(cfg["host"]),
            port=int(cfg.get("port", 443 if scheme == "https" else 8080)),
            user=user,
            http_scheme=scheme,
            auth=auth,
            verify=cfg.get("verify", True),
            session_properties=session,
            source="lakediff",
        )

    def _execute(self, sql: str) -> Any:
        cursor = self._connect().cursor()
        try:
            cursor.execute(sql)
        except Exception as e:
            if self.hive and "timestamp_precision' does not exist" in str(e):
                raise SourceError(
                    f"Trino: catalog {self.catalog!r} is not a Hive connector catalog; trino.catalog must "
                    "name the Trino catalog that serves this metastore"
                ) from e
            raise _error(e) from e
        return cursor

    def rows(self, sql: str) -> list[Sequence[Any]]:
        cursor = self._execute(sql)
        try:
            return list(cursor.fetchall())
        except Exception as e:
            raise _error(e) from e

    def batches(self, sql: str, size: int = FETCH_ROWS) -> Iterator[list[Sequence[Any]]]:
        cursor = self._execute(sql)
        try:
            while rows := cursor.fetchmany(size):
                yield rows
        except Exception as e:
            raise _error(e) from e
        finally:
            cursor.close()


def _error(e: Exception) -> SourceError:
    message = getattr(e, "message", None) or str(e)
    name = getattr(e, "error_name", None)
    if name == "PERMISSION_DENIED" or "401" in message:
        return SourceError(f"Trino: not authorized ({message}); the user needs SELECT on the table")
    return SourceError(f"Trino: {message}")


class TrinoChecksums:
    engine = "Trino"

    def __init__(
        self,
        client: TrinoClient,
        schema_name: str,
        table: str,
        schema: pa.Schema,
        snapshot: int | None = None,
    ) -> None:
        self.client, self.schema_name, self.table, self.schema = client, schema_name, table, schema
        self.snapshot = snapshot
        self.name = ".".join(trino_ident(p) for p in (client.catalog, schema_name, table))
        self.types: dict[str, str] | None = None
        self.request: ChecksumRequest | None = None

    def trino_types(self) -> dict[str, str]:
        """Column name -> Trino type, read from Trino (once)."""
        if self.types is None:
            columns = f"{trino_ident(self.client.catalog)}.information_schema.columns"
            rows = self.client.rows(
                f"SELECT column_name, data_type FROM {columns} "
                f"WHERE table_schema = {trino_string(self.schema_name.lower())} "
                f"AND table_name = {trino_string(self.table.lower())}"
            )
            if not rows:
                raise SourceError(
                    f"Trino: table {self.client.catalog}.{self.schema_name}.{self.table} not found "
                    "(trino.catalog must name the Trino catalog that serves this table)"
                )
            self.types = {str(n).lower(): str(t).lower() for n, t in rows}
        return self.types

    def prepare(self, request: ChecksumRequest) -> None:
        types = self.trino_types()
        for c in request.columns:
            if c not in types:
                raise Unsupported(f"column {c} is not in the Trino table {self.name}")
            digits = trino_timestamp_digits(types[c])
            a = self.schema.field(c).type
            if digits is not None and pa.types.is_timestamp(a) and digits < _UNIT_DIGITS[a.unit]:
                raise Unsupported(f"Trino reads column {c} as {types[c]}, lakediff to the {a.unit}")
        source = self.name
        if self.snapshot is not None:
            source += f" FOR VERSION AS OF {int(self.snapshot)}"
        if request.where:
            pushdown = build_pushdown(request.where, self.schema)
            if pushdown is None or not pushdown.complete:
                raise Unsupported(
                    "where cannot be translated to Trino SQL exactly (only column-vs-literal terms can)"
                )
            try:
                source += f" WHERE {to_trino_sql(pushdown, lambda c: trino_column(c, types[c]))}"
            except KeyError as e:
                raise Unsupported(f"where uses column {e.args[0]}, which is not in the Trino table") from None
        texts = [
            trino_text(c, types[c], t, request.rules)
            for c, t in zip(request.columns, request.types, strict=True)
        ]
        self.bucket = trino_bucket(trino_encode([texts[i] for i in request.key_idx]), request.buckets)
        self.row_hash = trino_md5(trino_encode(texts))
        self.source = source
        self.request = request

    def checksum_query(self) -> str:
        return trino_checksum_query(self.bucket, self.row_hash, self.source)

    def _fetch_expr(self, name: str) -> str:
        """The column as lakediff reads it; timestamps as UTC text, parsed here (no client conversion)."""
        trino_type = self.trino_types()[name]
        if trino_timestamp_digits(trino_type) is None:
            return trino_column(name, trino_type)
        x = trino_ident(name)
        if trino_type.endswith("with time zone"):
            x = f"at_timezone({x}, 'UTC')"
        return f"cast(cast({x} as timestamp(9)) as varchar)"

    def fetch_query(self, buckets: Sequence[int] | None) -> str:
        if self.request is None:
            raise RuntimeError("prepare() first")
        columns = [(c, self._fetch_expr(c)) for c in self.request.columns]
        return trino_fetch_query(columns, self.bucket, self.source, buckets)

    def checksums(self) -> list[tuple[int, int, int, int]]:
        return [
            (int(b), int(n), int(s1), int(s2)) for b, n, s1, s2 in self.client.rows(self.checksum_query())
        ]

    def fetch(self, buckets: Sequence[int] | None) -> pa.RecordBatchReader:
        if self.request is None:
            raise RuntimeError("prepare() first")
        if buckets is not None and len(buckets) > MAX_FETCHED_BUCKETS:
            buckets = None
        fields = [self.schema.field(c) for c in self.request.columns]
        schema = pa.schema([*fields, pa.field(BUCKET_COLUMN, pa.int64())])
        sql = self.fetch_query(buckets)

        def batches() -> Iterator[pa.RecordBatch]:
            for rows in self.client.batches(sql):
                columns = list(zip(*rows, strict=True))
                arrays = [to_arrow(list(values), f.type) for values, f in zip(columns, schema, strict=True)]
                yield pa.RecordBatch.from_arrays(arrays, schema=schema)

        return pa.RecordBatchReader.from_batches(schema, batches())


def to_arrow(values: list[Any], t: pa.DataType) -> pa.Array:
    """Values from the Trino client as ``t``; timestamps arrive as yyyy-MM-dd HH:mm:ss.fffffffff."""
    if pa.types.is_timestamp(t):
        digits = _UNIT_DIGITS[t.unit]
        width = 19 + (digits + 1 if digits else 0)
        text = pa.array([None if v is None else str(v)[:width] for v in values], pa.string())
        return text.cast(pa.timestamp(t.unit)).cast(t)
    return pa.array(values, type=t)


__all__ = ["BUCKET_COLUMN", "TrinoChecksums", "TrinoClient", "Unsupported"]
