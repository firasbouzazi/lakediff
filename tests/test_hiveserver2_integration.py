"""Integration tests against a real Hive Metastore and HiveServer2 (apache/hive:4.0.1).

Tables are created, updated and deleted through HiveServer2, then read by lakediff. Start both
with tests/docker-compose.hive.yml, then:

    LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HS2_HOST=localhost \\
        pytest tests/test_hiveserver2_integration.py
"""

from __future__ import annotations

import datetime as dt
import os
import time
import uuid
from decimal import Decimal

import pyarrow as pa
import pytest

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table

HMS_URI = os.environ.get("LAKEDIFF_HMS_URI")
HS2_HOST = os.environ.get("LAKEDIFF_HS2_HOST")
HS2 = {
    "host": HS2_HOST,
    "port": int(os.environ.get("LAKEDIFF_HS2_PORT", "10000")),
    "auth": "PLAIN",
    "user": "hive",
}

pytestmark = pytest.mark.skipif(
    not (HMS_URI and HS2_HOST), reason="set LAKEDIFF_HMS_URI and LAKEDIFF_HS2_HOST to run against HiveServer2"
)


def _connect():
    from impala.dbapi import connect

    return connect(host=HS2_HOST, port=HS2["port"], auth_mechanism="PLAIN", user="hive", password="x")


@pytest.fixture(scope="module")
def hs2():
    """A HiveServer2 cursor and a fresh database, filled through HiveServer2."""
    error: Exception | None = None
    for _ in range(90):  # HiveServer2 takes a while to start
        try:
            conn = _connect()
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchall()
            break
        except Exception as e:
            error = e
            time.sleep(2)
    else:
        pytest.fail(f"HiveServer2 did not start: {error}")
    db = f"lakediff_{uuid.uuid4().hex[:8]}"
    cursor.execute(f"CREATE DATABASE {db}")
    cursor.execute(f"USE {db}")
    yield cursor, db
    cursor.execute(f"DROP DATABASE {db} CASCADE")
    conn.close()


def _run(cursor, *statements: str) -> None:
    for sql in statements:
        cursor.execute(sql)


def _config(**hive):
    catalog = {"format": "hive", "uri": HMS_URI, "hiveserver2": HS2, **hive}
    return parse_config({"catalogs": {"hms": catalog}})


def _read(ref: str, **hive) -> pa.Table:
    return open_table(parse_table_ref(ref, _config(**hive))).read().read_all()


def test_acid_table_after_updates_and_deletes(hs2, lake):
    cursor, db = hs2
    _run(
        cursor,
        "CREATE TABLE orders (order_id BIGINT, amount DECIMAL(10,2), ts TIMESTAMP, code CHAR(4)) "
        "PARTITIONED BY (dt STRING) STORED AS ORC TBLPROPERTIES ('transactional'='true')",
        "INSERT INTO orders PARTITION (dt='2024-01-01') VALUES "
        "(1, 1.50, '2024-01-01 10:00:00', 'ab'), (2, 2.00, '2024-01-01 11:00:00.123', 'cd'), "
        "(3, 3.25, '2024-01-01 12:00:00', NULL)",
        "INSERT INTO orders PARTITION (dt='2024-01-02') VALUES (4, 4.00, '2024-01-02 09:30:00', 'ef')",
        "UPDATE orders SET amount = 9.99 WHERE order_id = 2",
        "DELETE FROM orders WHERE order_id = 3",
    )
    expected = pa.table(
        {
            "order_id": pa.array([1, 2, 4], pa.int64()),
            "amount": pa.array([Decimal("1.50"), Decimal("9.99"), Decimal("4.00")], pa.decimal128(10, 2)),
            "ts": pa.array(
                [
                    dt.datetime(2024, 1, 1, 10),
                    dt.datetime(2024, 1, 1, 11, 0, 0, 123000),
                    dt.datetime(2024, 1, 2, 9, 30),
                ],
                pa.timestamp("us"),
            ),
            "code": ["ab", "cd", "ef"],
            "dt": ["2024-01-01", "2024-01-01", "2024-01-02"],
        }
    )
    assert _read(f"hms.{db}.orders").sort_by("order_id").equals(expected)

    right, _ = lake.delta("orders", expected)
    r = diff(f"hms.{db}.orders", right, key="order_id", config=_config())
    assert r.identical, r
    stale, _ = lake.delta(
        "stale",
        expected.set_column(
            1, "amount", pa.array([Decimal("1.50"), Decimal("2.00"), Decimal("4.00")], pa.decimal128(10, 2))
        ),
    )
    r = diff(f"hms.{db}.orders", stale, key="order_id", config=_config())
    assert r.changed == 1

    with pytest.raises(SourceError, match=r"transactional \(ACID\).*read: files"):
        open_table(parse_table_ref(f"hms.{db}.orders", _config(read="files")))


def test_complex_types(hs2):
    cursor, db = hs2
    _run(
        cursor,
        "CREATE TABLE nested (id INT, tags ARRAY<STRING>, m MAP<STRING,INT>, "
        "s STRUCT<a:INT,b:STRING,d:DECIMAL(5,2)>, raw BINARY, ok BOOLEAN) "
        "STORED AS ORC TBLPROPERTIES ('transactional'='true')",
        "INSERT INTO nested SELECT 1, array('a', 'b'), map('k', 1), "
        "named_struct('a', 1, 'b', 'x', 'd', CAST(1.5 AS DECIMAL(5,2))), CAST('hi' AS BINARY), true",
        "INSERT INTO nested SELECT 2, array(CAST(NULL AS STRING)), map('k', CAST(NULL AS INT)), "
        "named_struct('a', CAST(NULL AS INT), 'b', 'y', 'd', CAST(NULL AS DECIMAL(5,2))), "
        "CAST(NULL AS BINARY), CAST(NULL AS BOOLEAN)",
    )
    rows = _read(f"hms.{db}.nested").sort_by("id").to_pylist()
    assert rows == [
        {
            "id": 1,
            "tags": ["a", "b"],
            "m": [("k", 1)],
            "s": {"a": 1, "b": "x", "d": Decimal("1.50")},
            "raw": b"hi",
            "ok": True,
        },
        {
            "id": 2,
            "tags": [None],
            "m": [("k", None)],
            "s": {"a": None, "b": "y", "d": None},
            "raw": None,
            "ok": None,
        },
    ]


def test_insert_only_table(hs2):
    cursor, db = hs2
    _run(
        cursor,
        "CREATE TABLE io (id INT, name STRING) STORED AS PARQUET "
        "TBLPROPERTIES ('transactional'='true', 'transactional_properties'='insert_only')",
        "INSERT INTO io VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE TABLE io SELECT id, upper(name) FROM io WHERE id = 2",
    )
    assert _read(f"hms.{db}.io").to_pylist() == [{"id": 2, "name": "B"}]


def test_view_and_avro_table(hs2):
    cursor, db = hs2
    _run(
        cursor,
        "CREATE TABLE av (id INT, name STRING) STORED AS AVRO",
        "INSERT INTO av VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "CREATE VIEW big AS SELECT id, upper(name) AS name FROM av WHERE id > 1",
    )
    assert _read(f"hms.{db}.av").sort_by("id")["name"].to_pylist() == ["a", "b", "c"]
    assert _read(f"hms.{db}.big").sort_by("id").to_pylist() == [
        {"id": 2, "name": "B"},
        {"id": 3, "name": "C"},
    ]


def test_read_mode_hiveserver2_for_a_plain_table(hs2):
    cursor, db = hs2
    _run(
        cursor,
        "CREATE EXTERNAL TABLE ext (id INT) PARTITIONED BY (p INT) STORED AS PARQUET",
        "INSERT INTO ext PARTITION (p=7) VALUES (1), (2)",
    )
    t = _read(f"hms.{db}.ext", read="hiveserver2")
    assert sorted(t.to_pylist(), key=lambda r: r["id"]) == [{"id": 1, "p": 7}, {"id": 2, "p": 7}]


def test_partition_pruning_through_hiveserver2(hs2):
    cursor, db = hs2
    _run(
        cursor,
        "SET hive.exec.dynamic.partition.mode=nonstrict",
        "CREATE TABLE parts (id INT) PARTITIONED BY (y INT, name STRING) "
        "STORED AS ORC TBLPROPERTIES ('transactional'='true')",
        "INSERT INTO parts PARTITION (y, name) VALUES "
        # HiveQL escapes with backslashes: 'it\\'s' is it's ('it''s' would be "its").
        "(1, 2024, 'it\\'s'), (2, 2024, 'a\\\\b'), (3, 2023, 'x'), (4, 2024, NULL)",
        "DELETE FROM parts WHERE id = 3",
    )
    table = open_table(parse_table_ref(f"hms.{db}.parts", _config()))

    def ids(where: str) -> list[int]:
        rows = table.read(where=where).read_all().to_pylist()
        return sorted(r["id"] for r in rows)  # the engine applies where itself; ids show what was read

    assert ids("y = 2024") == [1, 2, 4]
    assert table.scan_notes == ["read 3 of 4 partitions (where)"]
    assert ids("y = 2024 AND name <> 'zzz'") == [1, 2]  # NULL <> 'zzz' is not TRUE
    assert table.scan_notes == ["read 2 of 4 partitions (where)"]
    assert ids("name IN ('it''s', 'a\\b')") == [1, 2]
    assert table.scan_notes == ["read 2 of 4 partitions (where)"]
    assert ids("name IS NULL") == [4]
    rows = {r["id"]: r for r in table.read().read_all().to_pylist()}
    assert (rows[1]["name"], rows[2]["name"], rows[4]["name"]) == ("it's", "a\\b", None)
    assert ids("y = 2023") == []  # partition left, rows deleted
    assert table.scan_notes == ["read 1 of 4 partitions (where)"]
