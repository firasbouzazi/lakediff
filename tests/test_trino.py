"""Trino checksums without a Trino server (SPEC.md section 14): queries, config, conversions."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Sequence
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest

from lakediff.checksum import Unsupported, trino_text
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import ConfigError, SourceError
from lakediff.normalize import Rules
from lakediff.sources import ChecksumRequest, open_table
from lakediff.sources.pushdown import build_pushdown, to_trino_sql
from lakediff.sources.trino import TrinoChecksums, TrinoClient, to_arrow

TYPES = {
    "id": "bigint",
    "amount": "decimal(12,2)",
    "c": "char(4)",
    "ts": "timestamp(3)",
    "tsz": "timestamp(6) with time zone",
    "b": "boolean",
    "d": "double",
}
SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("amount", pa.decimal128(12, 2)),
        ("c", pa.string()),
        ("ts", pa.timestamp("ms")),
        ("tsz", pa.timestamp("us", tz="UTC")),
        ("b", pa.bool_()),
        ("d", pa.float64()),
    ]
)


class FakeClient:
    catalog = "hive"

    def __init__(self, types: dict[str, str] | None = None, rows: list | None = None) -> None:
        self.types = TYPES if types is None else types
        self.result = rows or []
        self.sql: list[str] = []

    def rows(self, sql: str) -> list[Sequence[Any]]:
        self.sql.append(sql)
        if "information_schema.columns" in sql:
            return list(self.types.items())
        return self.result

    def batches(self, sql: str):
        self.sql.append(sql)
        yield self.result


def _request(columns: list[str], types: list[str], where: str | None = None, **rules) -> ChecksumRequest:
    return ChecksumRequest(columns, types, [0], 1024, Rules(**rules), where)


def test_queries() -> None:
    client = FakeClient()
    remote = TrinoChecksums(client, "sales", "orders", SCHEMA, snapshot=42)  # type: ignore[arg-type]
    remote.prepare(_request(["id", "c", "b", "d"], ["BIGINT", "VARCHAR", "BOOLEAN", "DOUBLE"], "id > 5"))
    assert client.sql[0] == (
        'SELECT column_name, data_type FROM "hive".information_schema.columns '
        "WHERE table_schema = 'sales' AND table_name = 'orders'"
    )
    sql = remote.checksum_query()
    assert sql.startswith('SELECT "__lakediff_b", count(*), sum(from_base(substr("__lakediff_h", 1, 8), 16))')
    assert (
        'FROM "hive"."sales"."orders" FOR VERSION AS OF 42 WHERE ("id" > 5)) x GROUP BY "__lakediff_b"' in sql
    )
    assert 'rtrim(cast("c" as varchar))' in sql  # char without its padding
    assert "CASE WHEN \"b\" THEN 'true' WHEN NOT \"b\" THEN 'false' END" in sql
    assert "format('%s', cast(\"d\" as double))" in sql  # Java's Double.toString
    assert remote.fetch_query([3, 7]).endswith('x WHERE "__lakediff_b" IN (3, 7)')


def test_timestamps_are_read_in_utc_and_fetched_as_text() -> None:
    remote = TrinoChecksums(FakeClient(), "sales", "orders", SCHEMA)  # type: ignore[arg-type]
    remote.prepare(
        _request(["id", "ts", "tsz"], ["BIGINT", "TIMESTAMP", "TIMESTAMP"], timezone="Europe/Paris")
    )
    sql = remote.checksum_query()
    assert "cast(at_timezone(with_timezone(\"ts\", 'Europe/Paris'), 'UTC') as timestamp(9))" in sql
    assert "cast(at_timezone(\"tsz\", 'UTC') as timestamp(9))" in sql
    fetch = remote.fetch_query(None)
    assert 'cast(cast("ts" as timestamp(9)) as varchar) AS "ts"' in fetch
    assert 'cast(cast(at_timezone("tsz", \'UTC\') as timestamp(9)) as varchar) AS "tsz"' in fetch


def test_fetch_converts_to_the_schema() -> None:
    rows = [
        (
            1,
            Decimal("1.50"),
            "ab",
            "2024-01-02 03:04:05.123000000",
            "2024-01-02 03:04:05.123456789",
            True,
            0.5,
            9,
        ),
        (2, None, None, None, None, None, None, 4),
    ]
    remote = TrinoChecksums(FakeClient(rows=rows), "sales", "orders", SCHEMA)  # type: ignore[arg-type]
    remote.prepare(
        _request(
            SCHEMA.names,
            ["BIGINT", "DECIMAL(12,2)", "VARCHAR", "TIMESTAMP", "TIMESTAMP", "BOOLEAN", "DOUBLE"],
        )
    )
    table = remote.fetch([9, 4]).read_all()
    assert table.schema.field("tsz").type == pa.timestamp("us", tz="UTC")
    first = table.to_pylist()[0]
    assert first["ts"] == dt.datetime(2024, 1, 2, 3, 4, 5, 123000)
    assert first["tsz"] == dt.datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=dt.UTC)  # truncated, not rounded
    assert first["__bucket"] == 9 and table.to_pylist()[1]["amount"] is None


def test_to_arrow_timestamps() -> None:
    values = ["0001-01-01 00:00:00.000000999", "9999-12-31 23:59:59.999999999", None]
    assert to_arrow(values, pa.timestamp("us")).to_pylist()[1] == dt.datetime(
        9999, 12, 31, 23, 59, 59, 999999
    )
    assert to_arrow(values, pa.timestamp("s")).to_pylist()[0] == dt.datetime(1, 1, 1)
    ns = to_arrow(["2024-01-02 03:04:05.123456789"], pa.timestamp("ns")).cast(pa.int64())
    assert ns[0].as_py() % 1_000_000_000 == 123_456_789


@pytest.mark.parametrize(
    ("types", "columns", "where", "message"),
    [
        ({**TYPES, "tags": "array(varchar)"}, ["id", "tags"], None, "column tags of type array(varchar)"),
        (
            {"id": "bigint"},
            ["id", "amount"],
            None,
            'column amount is not in the Trino table "hive"."sales"."orders"',
        ),
        (TYPES, ["id"], "lower(c) = 'a'", "where cannot be translated to Trino SQL exactly"),
        ({"id": "bigint"}, ["id"], "amount > 1", "where uses column amount, which is not in the Trino table"),
        ({**TYPES, "tsz": "timestamp(3) with time zone"}, ["id", "tsz"], None, "Trino reads column tsz as"),
    ],
)
def test_unsupported(types, columns, where, message) -> None:
    schema = pa.schema([*SCHEMA, ("tags", pa.list_(pa.string()))])
    remote = TrinoChecksums(FakeClient(types), "sales", "orders", schema)  # type: ignore[arg-type]
    duck = {"id": "BIGINT", "amount": "DECIMAL(12,2)", "tags": "VARCHAR[]", "tsz": "TIMESTAMP"}
    with pytest.raises(Unsupported, match=re.escape(message)):
        remote.prepare(_request(columns, [duck[c] for c in columns], where))


@pytest.mark.parametrize(
    ("trino_type", "duck_type", "message"),
    [
        ("time(6)", "TIME", "column x of type time(6)"),
        ("uuid", "UUID", "column x of type uuid"),
        ("date", "BIGINT", "column x: date compared as BIGINT"),
    ],
)
def test_trino_text_unsupported(trino_type, duck_type, message) -> None:
    with pytest.raises(Unsupported, match=re.escape(message)):
        trino_text("x", trino_type, duck_type, Rules())


def test_trino_text_rules() -> None:
    assert trino_text("s", "varchar", "VARCHAR", Rules(trim_strings=True, null_equals_empty_string=True)) == (
        "nullif(trim(BOTH ' ' FROM \"s\"), '')"
    )
    assert "(round(cast(\"d\" as double) * DOUBLE '1e2') + 0e0)" in trino_text(
        "d", "double", "DOUBLE", Rules(float_tolerance=0.01)
    )
    assert trino_text("t", "timestamp(6)", "TIMESTAMP", Rules(timestamp_precision="ms")) == (
        "rpad(substr(cast(cast(\"t\" as timestamp(9)) as varchar), 1, 23), 29, '0')"
    )


def test_table_not_found() -> None:
    remote = TrinoChecksums(FakeClient({}), "sales", "orders", SCHEMA)  # type: ignore[arg-type]
    with pytest.raises(SourceError, match=r"Trino: table hive\.sales\.orders not found"):
        remote.prepare(_request(["id"], ["BIGINT"]))


def test_trino_literals() -> None:
    schema = pa.schema(
        [
            ("d", pa.float64()),
            ("m", pa.decimal128(10, 2)),
            ("tsz", pa.timestamp("us", tz="UTC")),
            ("ts", pa.timestamp("us")),
            ("dt", pa.date32()),
            ("s", pa.string()),
        ]
    )
    where = (
        "d = 1.5 AND m <= 2.25 AND tsz >= '2024-01-01 10:00:00' AND ts < '2024-01-01' "
        "AND dt = '2024-01-01' AND s IN ('it''s', 'x')"
    )
    pushdown = build_pushdown(where, schema)
    assert pushdown is not None and pushdown.complete
    assert to_trino_sql(pushdown, lambda c: f'"{c}"') == (
        "(\"d\" = DOUBLE '1.5') AND (\"m\" <= CAST(DECIMAL '2.25' AS decimal(10,2))) "
        "AND (\"tsz\" >= TIMESTAMP '2024-01-01 10:00:00 UTC') AND (\"ts\" < TIMESTAMP '2024-01-01 00:00:00') "
        "AND (\"dt\" = DATE '2024-01-01') AND (\"s\" IN ('it''s', 'x'))"
    )


def test_session_properties() -> None:
    import trino

    calls: list[dict] = []

    def connect(**kwargs):
        calls.append(kwargs)
        raise RuntimeError("stop")

    cfg = {"host": "t", "catalog": "cdh", "session_properties": {"query_max_run_time": "1h"}}
    original = trino.dbapi.connect
    trino.dbapi.connect = connect
    try:
        for hive in (True, False):
            with pytest.raises(RuntimeError):
                TrinoClient(cfg, hive=hive).rows("SELECT 1")
    finally:
        trino.dbapi.connect = original
    assert calls[0]["session_properties"] == {
        "cdh.timestamp_precision": "NANOSECONDS",
        "query_max_run_time": "1h",
    }
    assert calls[1]["session_properties"] == {"query_max_run_time": "1h"}
    assert (calls[0]["port"], calls[0]["http_scheme"], calls[0]["source"]) == (8080, "http", "lakediff")


@pytest.mark.parametrize(
    ("fmt", "props", "message"),
    [
        ("hive", {"checksums": "trino"}, "checksums: trino needs a trino block"),
        ("iceberg", {"checksums": "trino"}, "checksums: trino needs a trino block"),
        ("iceberg", {"checksums": "hiveserver2"}, "checksums must be 'local' or 'trino'"),
        ("hive", {"checksums": "trino", "trino": {"host": "t"}}, "trino needs at least host and catalog"),
        ("hive", {"trino": {"host": "t", "catalog": "c", "http_scheme": "ftp"}}, "http_scheme must be"),
        ("hive", {"trino": {"host": "t", "catalog": "c", "password": "${P}"}}, "need http_scheme: https"),
        (
            "hive",
            {
                "trino": {
                    "host": "t",
                    "catalog": "c",
                    "http_scheme": "https",
                    "password": "${P}",
                    "token": "${T}",
                }
            },
            "either password or token",
        ),
        ("hive", {"trino": {"host": "t", "catalog": "c", "password": "secret"}}, "looks like a secret"),
        ("hive", {"trino": {"host": "t", "catalog": "c", "port": "80"}}, "trino.port must be a port number"),
        ("hive", {"trino": {"host": "t", "catalog": "c", "session_properties": ["a"]}}, "must be a mapping"),
    ],
)
def test_config_errors(fmt: str, props: dict, message: str) -> None:
    base = {"uri": "thrift://h:9083"} if fmt == "hive" else {"type": "sql", "uri": "sqlite://"}
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": {"c": {"format": fmt, **base, **props}}})


def test_iceberg_remote_only_when_configured(lake, orders) -> None:
    name, table = lake.iceberg("orders", orders)
    trino = {"host": "localhost", "catalog": "iceberg"}
    props = {"format": "iceberg", **lake.catalog_props}
    for checksums, expected in (("local", False), ("trino", True)):
        config = parse_config({"catalogs": {"ice": {**props, "checksums": checksums, "trino": trino}}})
        opened = open_table(parse_table_ref(name, config))  # PyIceberg ignores the lakediff settings
        assert (opened.remote is not None) == expected
    assert opened.remote.engine == "Trino"
    assert opened.remote.snapshot == table.current_snapshot().snapshot_id
    assert opened.remote.name == '"iceberg"."sales"."orders"'
