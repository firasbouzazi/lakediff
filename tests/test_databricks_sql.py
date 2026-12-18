"""Databricks SQL checksums without Spark: the Statement Execution API client, errors, config.

The SQL itself runs on Spark in test_databricks_sql_integration.py.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator

import pyarrow as pa
import pytest
from fakewarehouse import FakeWarehouse
from test_unity import FakeUnity

from lakediff.checksum import Unsupported, spark_text
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import ConfigError, SourceError
from lakediff.normalize import Rules
from lakediff.sources import ChecksumRequest, open_table
from lakediff.sources.databricks_sql import DatabricksChecksums, StatementClient
from lakediff.sources.pushdown import build_pushdown, to_spark_sql
from lakediff.sources.unity import UnityClient

TABLE = pa.table({"b": pa.array(range(250), pa.int64()), "n": pa.array([7] * 250, pa.int64())})


@pytest.fixture
def uc() -> Iterator[FakeUnity]:
    fake = FakeUnity()
    fake.warehouse = FakeWarehouse(lambda sql: TABLE, chunk_rows=100, polls=2)
    thread = threading.Thread(target=fake.server.serve_forever, daemon=True)
    thread.start()
    yield fake
    fake.server.shutdown()


def _client(uc: FakeUnity, timeout: float = 30) -> StatementClient:
    return StatementClient(UnityClient(uc.uri, token="pat"), "wh-1", timeout=timeout, poll_seconds=0.01)


def test_inline_rows_follow_chunks_and_polling(uc) -> None:
    rows = _client(uc).rows("SELECT b, n FROM t")
    assert len(rows) == 250 and rows[0] == ["0", "7"] and rows[-1] == ["249", "7"]
    post = next(r for r in uc.warehouse.statements.values())
    assert (post["warehouse_id"], post["disposition"], post["format"]) == ("wh-1", "INLINE", "JSON_ARRAY")
    api = [r for r in uc.warehouse.requests if r["path"].startswith("/api/")]
    assert all(r["auth"] == "Bearer pat" for r in api)
    assert sum(r["path"].endswith(("/chunks/1", "/chunks/2")) for r in api) == 2  # 3 chunks of 100


def test_arrow_results_are_downloaded_without_the_token(uc) -> None:
    table = pa.Table.from_batches(list(_client(uc).arrow("SELECT b, n FROM t")))
    assert table.equals(TABLE)
    files = [r for r in uc.warehouse.requests if r["path"].startswith("/files/")]
    assert len(files) == 3 and all(r["auth"] is None for r in files)


def test_failed_statement(uc) -> None:
    def fail(sql: str) -> pa.Table:
        raise ValueError("[UNRESOLVED_COLUMN] A column `x` cannot be resolved")

    uc.warehouse.executor = fail
    with pytest.raises(SourceError, match=r"statement failed \(BAD_REQUEST: \[UNRESOLVED_COLUMN\]"):
        _client(uc).rows("SELECT x FROM t")


def test_timeout_cancels_the_statement(uc) -> None:
    uc.warehouse.polls = 10**9  # never finishes
    with pytest.raises(SourceError, match=r"did not finish within 0.05 s \(statement_timeout\)"):
        _client(uc, timeout=0.05).rows("SELECT 1")
    assert [s["state"] for s in uc.warehouse.statements.values()] == ["CANCELED"]


@pytest.mark.parametrize(
    ("status", "message"),
    [
        (404, "needs a Databricks workspace"),
        (403, r"not authorized \(HTTP 403, PERMISSION_DENIED: nope\); the token needs CAN USE"),
    ],
)
def test_http_errors(uc, status: int, message: str) -> None:
    uc.errors["/api/2.0/sql/"] = (status, {"error_code": "PERMISSION_DENIED", "message": "nope"})
    with pytest.raises(SourceError, match=message):
        _client(uc).rows("SELECT 1")


def test_queries() -> None:
    schema = pa.schema([("id", pa.int64()), ("ts", pa.timestamp("us", tz="UTC")), ("v", pa.string())])
    remote = DatabricksChecksums(None, "main.sales.orders", 12, schema)  # type: ignore[arg-type]
    where = "ts >= '2024-06-01' AND v IN ('a', 'it''s')"
    remote.prepare(
        ChecksumRequest(["id", "ts", "v"], ["BIGINT", "TIMESTAMP", "VARCHAR"], [0], 1024, Rules(), where)
    )
    sql = remote.checksum_query()
    assert (
        "FROM `main`.`sales`.`orders` VERSION AS OF 12 WHERE (`ts` >= TIMESTAMP '2024-06-01 00:00:00+00:00')"
        in sql
    )
    assert "AND (`v` IN ('a', 'it\\'s'))" in sql
    assert "unix_micros(`ts`)" in sql  # independent of the session time zone
    assert remote.fetch_query([1, 2]).endswith("WHERE `__lakediff_b` IN (1, 2)")
    with pytest.raises(Unsupported, match="where cannot be translated to Spark SQL"):
        remote.prepare(ChecksumRequest(["id"], ["BIGINT"], [0], 1024, Rules(), "upper(v) = 'A'"))


@pytest.mark.parametrize(
    ("arrow_type", "duck_type", "rules", "message"),
    [
        (pa.list_(pa.int64()), "BIGINT[]", Rules(), "of type list"),
        (
            pa.timestamp("us"),
            "TIMESTAMP",
            Rules(timezone="Europe/Paris"),
            "timestamp_ntz with the timezone rule",
        ),
        (pa.bool_(), "INTEGER", Rules(), "compared as INTEGER"),
    ],
)
def test_spark_unsupported(arrow_type, duck_type, rules, message) -> None:
    with pytest.raises(Unsupported, match=message):
        spark_text("c", arrow_type, duck_type, rules)


def test_spark_literals() -> None:
    schema = pa.schema([("ntz", pa.timestamp("us")), ("d", pa.date32()), ("x", pa.float64())])
    p = build_pushdown("ntz < '2024-01-01 10:00:00' AND d = '2024-01-05' AND x > 1.5", schema)
    assert p is not None and p.complete
    assert to_spark_sql(p) == (
        "(`ntz` < TIMESTAMP_NTZ '2024-01-01 10:00:00') AND (`d` = date '2024-01-05') "
        "AND (`x` > cast('1.5' as double))"
    )


@pytest.mark.parametrize(
    ("props", "message"),
    [
        ({"checksums": "photon"}, "checksums must be 'local' or 'databricks_sql'"),
        ({"checksums": "databricks_sql"}, "needs warehouse_id"),
        ({"checksums": "databricks_sql", "warehouse_id": "w", "statement_timeout": 0}, "statement_timeout"),
    ],
)
def test_config_errors(props: dict, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": {"dbx": {"format": "unity", "uri": "https://x", **props}}})


def test_remote_only_when_configured(uc, lake) -> None:
    from deltalake import write_deltalake

    path = lake.root / "orders"
    write_deltalake(str(path), TABLE)
    uc.add("main.sales.orders", str(path))
    for props, expected in (
        ({}, None),
        ({"checksums": "databricks_sql", "warehouse_id": "w"}, DatabricksChecksums),
    ):
        config = parse_config({"catalogs": {"dbx": {"format": "unity", "uri": uc.uri, **props}}})
        opened = open_table(parse_table_ref("dbx.main.sales.orders", config))
        assert (type(opened.remote) if opened.remote else None) is expected
