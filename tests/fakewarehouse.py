"""A fake Databricks SQL Statement Execution API (POST /api/2.0/sql/statements and friends).

It follows the documented request and response shapes: statements start PENDING, results come
in chunks, INLINE results as JSON_ARRAY strings, EXTERNAL_LINKS results as Arrow IPC streams at
URLs that must be fetched without the workspace token. ``executor`` runs the SQL: canned tables
in unit tests, a local Spark session in the integration tests.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from typing import Any

import pyarrow as pa

API = "/api/2.0/sql/statements"


class FakeWarehouse:
    def __init__(self, executor: Callable[[str], pa.Table], chunk_rows: int = 100, polls: int = 1) -> None:
        self.executor, self.chunk_rows, self.polls = executor, chunk_rows, polls
        self.statements: dict[str, dict[str, Any]] = {}
        self.requests: list[dict[str, Any]] = []
        self.files: dict[str, bytes] = {}

    @property
    def sql(self) -> list[str]:
        return [s["statement"] for s in self.statements.values()]

    def handle(
        self, method: str, path: str, body: str, headers: dict[str, str], base: str
    ) -> tuple[int, str, bytes]:
        self.requests.append({"method": method, "path": path, "auth": headers.get("Authorization")})
        if path.startswith("/files/"):
            return 200, "application/vnd.apache.arrow.stream", self.files[path]
        if method == "POST" and path == API:
            request = json.loads(body)
            sid = uuid.uuid4().hex
            self.statements[sid] = {**request, "id": sid, "polls": 0, "state": "PENDING"}
            return self._json(200, {"statement_id": sid, "status": {"state": "PENDING"}})
        parts = path[len(API) + 1 :].split("/")
        statement = self.statements.get(parts[0])
        if statement is None:
            return self._json(404, {"error_code": "NOT_FOUND", "message": "no such statement"})
        if parts[1:] == ["cancel"]:
            statement["state"] = "CANCELED"
            return self._json(200, {})
        if len(parts) == 1:
            return self._json(200, self._poll(statement, base))
        if parts[1:3] == ["result", "chunks"]:
            return self._json(200, self._chunk(statement, int(parts[3]), base))
        return self._json(400, {"error_code": "BAD_REQUEST", "message": path})

    def _poll(self, statement: dict[str, Any], base: str) -> dict[str, Any]:
        statement["polls"] += 1
        if statement["state"] == "PENDING" and statement["polls"] > self.polls:
            try:
                statement["table"] = self.executor(statement["statement"])
                statement["state"] = "SUCCEEDED"
            except Exception as e:
                statement["state"] = "FAILED"
                statement["error"] = {"error_code": "BAD_REQUEST", "message": str(e).splitlines()[0]}
        response: dict[str, Any] = {"statement_id": statement["id"], "status": {"state": statement["state"]}}
        if statement["state"] == "FAILED":
            response["status"]["error"] = statement["error"]
        if statement["state"] == "SUCCEEDED":
            table: pa.Table = statement["table"]
            count = max(1, -(-table.num_rows // self.chunk_rows)) if table.num_rows else 0
            statement["chunks"] = count
            response["manifest"] = {
                "format": statement["format"],
                "total_chunk_count": count,
                "total_row_count": table.num_rows,
                "schema": {"column_count": table.num_columns},
            }
            if count:
                response["result"] = self._chunk(statement, 0, base)
        return response

    def _chunk(self, statement: dict[str, Any], index: int, base: str) -> dict[str, Any]:
        table: pa.Table = statement["table"]
        part = table.slice(index * self.chunk_rows, self.chunk_rows)
        sid = statement["id"]
        more = index + 1 < statement["chunks"]
        next_link = {
            "next_chunk_index": index + 1,
            "next_chunk_internal_link": f"{API}/{sid}/result/chunks/{index + 1}",
        }
        if statement["disposition"] == "INLINE":
            rows = [[None if v is None else str(v) for v in row.values()] for row in part.to_pylist()]
            return {
                "chunk_index": index,
                "row_count": part.num_rows,
                "data_array": rows,
                **(next_link if more else {}),
            }
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, part.schema) as writer:
            writer.write_table(part)
        path = f"/files/{sid}/{index}"
        self.files[path] = sink.getvalue().to_pybytes()
        link = {"chunk_index": index, "external_link": f"{base}{path}", "expiration": "2099-01-01T00:00:00Z"}
        return {"external_links": [{**link, **(next_link if more else {})}]}

    @staticmethod
    def _json(status: int, payload: dict[str, Any]) -> tuple[int, str, bytes]:
        return status, "application/json", json.dumps(payload).encode()
