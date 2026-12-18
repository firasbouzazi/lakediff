"""Bucket checksums computed by a Databricks SQL warehouse (SPEC.md section 13).

Statements go through the SQL Statement Execution API. Only SELECT statements are sent.
"""

from __future__ import annotations

import contextlib
import json
import time
import urllib.error
import urllib.request
from collections.abc import Iterator, Sequence
from typing import Any

import pyarrow as pa

from lakediff.checksum import (
    Unsupported,
    checksum_query,
    fetch_query,
    hive_bucket,
    hive_encode,
    hive_ident,
    spark_text,
)
from lakediff.errors import SourceError
from lakediff.sources import ChecksumRequest
from lakediff.sources.pushdown import build_pushdown, to_spark_sql
from lakediff.sources.unity import TIMEOUT_SECONDS, UnityClient

STATEMENTS = "/api/2.0/sql/statements"
BUCKET_COLUMN = "__bucket"
MAX_FETCHED_BUCKETS = 512
DEFAULT_STATEMENT_TIMEOUT = 3600
_DONE = ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED")


class StatementClient:
    """Run SELECT statements on a SQL warehouse and read their results."""

    def __init__(
        self,
        unity: UnityClient,
        warehouse_id: str,
        timeout: float = DEFAULT_STATEMENT_TIMEOUT,
        poll_seconds: float = 1.0,
    ) -> None:
        self.unity, self.warehouse_id = unity, warehouse_id
        self.timeout, self.poll_seconds = timeout, poll_seconds

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        bearer = self.unity._bearer()
        if bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(f"{self.unity.uri}{path}", data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as e:
            raise _http_error(e, self.unity.uri) from None
        except (urllib.error.URLError, OSError) as e:
            reason = getattr(e, "reason", e)
            raise SourceError(f"cannot reach the Databricks SQL API at {self.unity.uri}: {reason}") from None
        except ValueError as e:
            raise SourceError(f"Databricks SQL API: invalid JSON response: {e}") from None

    def execute(self, sql: str, *, disposition: str, fmt: str) -> dict[str, Any]:
        """Run ``sql`` and wait for it; returns the final statement response."""
        deadline = time.monotonic() + self.timeout
        response = self._call(
            "POST",
            STATEMENTS,
            {
                "warehouse_id": self.warehouse_id,
                "statement": sql,
                "wait_timeout": "30s",
                "on_wait_timeout": "CONTINUE",
                "disposition": disposition,
                "format": fmt,
            },
        )
        statement_id = response.get("statement_id")
        try:
            while _state(response) not in _DONE:
                if time.monotonic() > deadline:
                    raise SourceError(
                        f"Databricks SQL statement did not finish within {self.timeout:g} s "
                        "(statement_timeout); it was cancelled"
                    )
                time.sleep(self.poll_seconds)
                response = self._call("GET", f"{STATEMENTS}/{statement_id}")
        except BaseException:
            if statement_id and _state(response) not in _DONE:
                with contextlib.suppress(SourceError):  # the original error matters more
                    self._call("POST", f"{STATEMENTS}/{statement_id}/cancel", {})
            raise
        state = _state(response)
        if state != "SUCCEEDED":
            error = (response.get("status") or {}).get("error") or {}
            detail = f"{error.get('error_code', state)}: {error.get('message', '')}".rstrip(": ")
            raise SourceError(f"Databricks SQL statement {state.lower()} ({detail}): {sql}")
        return response

    def _chunks(self, response: dict[str, Any]) -> Iterator[dict[str, Any]]:
        """The result chunks of a finished statement, following the chunk links."""
        result = response.get("result")
        while result:
            yield result
            link = result.get("next_chunk_internal_link")
            if not link and result.get("external_links"):
                link = result["external_links"][-1].get("next_chunk_internal_link")
            result = self._call("GET", link) if link else None

    def rows(self, sql: str) -> list[list[Any]]:
        """All rows, as the API's JSON values (strings or null)."""
        response = self.execute(sql, disposition="INLINE", fmt="JSON_ARRAY")
        return [row for chunk in self._chunks(response) for row in chunk.get("data_array") or []]

    def arrow(self, sql: str) -> Iterator[pa.RecordBatch]:
        """The result as Arrow batches, downloaded from the external links."""
        response = self.execute(sql, disposition="EXTERNAL_LINKS", fmt="ARROW_STREAM")
        for chunk in self._chunks(response):
            for link in chunk.get("external_links") or []:
                # Presigned cloud storage URLs: the workspace token must not be sent.
                request = urllib.request.Request(str(link["external_link"]), method="GET")
                try:
                    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as data:
                        payload = data.read()
                except (urllib.error.URLError, OSError) as e:
                    raise SourceError(f"cannot download a Databricks SQL result chunk: {e}") from None
                yield from pa.ipc.open_stream(payload)


def _state(response: dict[str, Any]) -> str:
    return str((response.get("status") or {}).get("state") or "PENDING")


def _http_error(e: urllib.error.HTTPError, uri: str) -> SourceError:
    try:
        payload = json.loads(e.read() or b"{}")
    except ValueError:
        payload = {}
    detail = ": ".join(str(v) for v in (payload.get("error_code"), payload.get("message")) if v) or str(
        e.reason
    )
    if e.code == 404:
        return SourceError(
            f"Databricks SQL API not found at {uri} ({detail}); checksums: databricks_sql needs a "
            "Databricks workspace (the open-source Unity Catalog server has no SQL endpoint)"
        )
    if e.code in (401, 403):
        return SourceError(
            f"Databricks SQL API: not authorized (HTTP {e.code}, {detail}); the token needs CAN USE "
            "on the warehouse and SELECT on the table"
        )
    return SourceError(f"Databricks SQL API: HTTP {e.code} ({detail})")


class DatabricksChecksums:
    engine = "Databricks SQL"

    def __init__(self, client: StatementClient, full_name: str, version: int, schema: pa.Schema) -> None:
        self.client, self.full_name, self.version, self.schema = client, full_name, version, schema
        self.request: ChecksumRequest | None = None

    def prepare(self, request: ChecksumRequest) -> None:
        name = ".".join(hive_ident(part) for part in self.full_name.split("."))
        source = f"{name} VERSION AS OF {self.version}"
        if request.where:
            pushdown = build_pushdown(request.where, self.schema)
            if pushdown is None or not pushdown.complete:
                raise Unsupported(
                    "where cannot be translated to Spark SQL exactly (only column-vs-literal terms can)"
                )
            source += f" WHERE {to_spark_sql(pushdown)}"
        texts = [
            spark_text(c, self.schema.field(c).type, t, request.rules)
            for c, t in zip(request.columns, request.types, strict=True)
        ]
        self.bucket = hive_bucket(hive_encode([texts[i] for i in request.key_idx]), request.buckets)
        self.row_hash = f"md5({hive_encode(texts)})"
        self.source = source
        self.request = request

    def checksum_query(self) -> str:
        return checksum_query(self.bucket, self.row_hash, self.source)

    def fetch_query(self, buckets: Sequence[int] | None) -> str:
        if self.request is None:
            raise RuntimeError("prepare() first")
        return fetch_query(self.request.columns, self.bucket, self.source, buckets)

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
            for batch in self.client.arrow(sql):
                arrays = [batch.column(i).cast(f.type) for i, f in enumerate(schema)]
                yield pa.RecordBatch.from_arrays(arrays, schema=schema)

        return pa.RecordBatchReader.from_batches(schema, batches())
