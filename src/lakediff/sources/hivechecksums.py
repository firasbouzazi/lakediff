"""Bucket checksums computed by HiveServer2 (SPEC.md section 12)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pyarrow as pa

from lakediff.checksum import (
    Unsupported,
    hive_bucket,
    hive_column,
    hive_encode,
    hive_hash_part,
    hive_ident,
    hive_text,
)
from lakediff.sources import ChecksumRequest
from lakediff.sources.hiveserver2 import run_query, stream_query
from lakediff.sources.pushdown import build_pushdown, to_hiveql

BUCKET_COLUMN = "__bucket"
# Above this many mismatched buckets, fetch the whole table rather than a long IN list.
MAX_FETCHED_BUCKETS = 512
_B, _H = "`__lakediff_b`", "`__lakediff_h`"  # not to clash with the table's columns


class HiveServer2Checksums:
    engine = "HiveServer2"

    def __init__(
        self,
        cfg: dict[str, Any],
        database: str,
        table: str,
        hive_types: dict[str, str],
        partition_columns: set[str],
        schema: pa.Schema,
    ) -> None:
        self.cfg, self.database, self.table = cfg, database, table
        self.hive_types, self.partition_columns, self.schema = hive_types, partition_columns, schema
        self.char_columns = {n for n, t in hive_types.items() if t.strip().lower().startswith("char")}
        self.request: ChecksumRequest | None = None

    def _column(self, name: str) -> str:
        return hive_column(name, self.hive_types[name], partition=name in self.partition_columns)

    def prepare(self, request: ChecksumRequest) -> None:
        source = f"{hive_ident(self.database)}.{hive_ident(self.table)}"
        if request.where:
            pushdown = build_pushdown(request.where, self.schema)
            if pushdown is None or not pushdown.complete:
                raise Unsupported(
                    "where cannot be translated to HiveQL exactly (only column-vs-literal terms can)"
                )
            source += f" WHERE {to_hiveql(pushdown, self._column)}"
        texts = [
            hive_text(c, self.hive_types[c], t, request.rules, partition=c in self.partition_columns)
            for c, t in zip(request.columns, request.types, strict=True)
        ]
        self.bucket = hive_bucket(hive_encode([texts[i] for i in request.key_idx]), request.buckets)
        self.row_hash = f"md5({hive_encode(texts)})"
        self.source = source
        self.request = request

    def checksum_query(self) -> str:
        return (
            f"SELECT {_B}, count(*), sum({hive_hash_part(_H, 0)}), sum({hive_hash_part(_H, 1)}) "
            f"FROM (SELECT {self.bucket} AS {_B}, {self.row_hash} AS {_H} FROM {self.source}) x GROUP BY {_B}"
        )

    def fetch_query(self, buckets: Sequence[int] | None) -> str:
        if self.request is None:
            raise RuntimeError("prepare() first")
        cols = ", ".join(hive_ident(c) for c in self.request.columns)
        sql = f"SELECT {cols}, {_B} FROM (SELECT {cols}, {self.bucket} AS {_B} FROM {self.source}) x"
        if buckets is not None:
            sql += f" WHERE {_B} IN ({', '.join(str(int(b)) for b in buckets)})"
        return sql

    def checksums(self) -> list[tuple[int, int, int, int]]:
        rows = run_query(self.cfg, self.checksum_query())
        return [(int(b), int(n), int(s1), int(s2)) for b, n, s1, s2 in rows]

    def fetch(self, buckets: Sequence[int] | None) -> pa.RecordBatchReader:
        if self.request is None:
            raise RuntimeError("prepare() first")
        if buckets is not None and len(buckets) > MAX_FETCHED_BUCKETS:
            buckets = None
        fields = [self.schema.field(c) for c in self.request.columns]
        schema = pa.schema([*fields, pa.field(BUCKET_COLUMN, pa.int64())])
        return stream_query(
            self.cfg, self.fetch_query(buckets), schema, self.char_columns, self.partition_columns
        )


__all__ = ["BUCKET_COLUMN", "HiveServer2Checksums", "Unsupported"]
