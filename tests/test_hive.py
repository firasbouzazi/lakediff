"""Hive source against an in-memory metastore over real Parquet/ORC/text files."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
from hivehelpers import MemoryMetastore, storage, write_file

import lakediff.sources.hive as hive
from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table
from lakediff.sources.hive import HivePartition, HiveTable, parse_hive_type

COLUMNS = [
    ("order_id", "bigint"),
    ("customer", "varchar(20)"),
    ("amount", "decimal(10,2)"),
    ("ts", "timestamp"),
]
CONFIG = parse_config({"catalogs": {"cdh": {"format": "hive", "uri": "thrift://unused:9083"}}})


def _orders(ids: range) -> pa.Table:
    return pa.table(
        {
            "order_id": pa.array(list(ids), pa.int64()),
            "customer": [f"c{i % 3}" for i in ids],
            "amount": pa.array([Decimal(i) / 4 for i in ids], pa.decimal128(10, 2)),
            "ts": pa.array(
                [dt.datetime(2024, 1, 1, 10) + dt.timedelta(hours=i) for i in ids], pa.timestamp("us")
            ),
        }
    )


@pytest.fixture
def metastore(monkeypatch) -> MemoryMetastore:
    ms = MemoryMetastore()
    monkeypatch.setattr(hive, "connect_metastore", lambda props: ms)
    return ms


def _read(ref: str, columns=None) -> pa.Table:
    return open_table(parse_table_ref(ref, CONFIG)).read(columns).read_all()


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("bigint", pa.int64()),
        ("INT", pa.int32()),
        ("tinyint", pa.int8()),
        ("decimal(10,2)", pa.decimal128(10, 2)),
        ("decimal", pa.decimal128(10, 0)),
        ("varchar(255)", pa.string()),
        ("char(3)", pa.string()),
        ("timestamp", pa.timestamp("us")),
        ("date", pa.date32()),
        ("array<string>", pa.list_(pa.string())),
        ("map<string,array<int>>", pa.map_(pa.string(), pa.list_(pa.int32()))),
        (
            "struct<a:int, b : struct<c:double>>",
            pa.struct([("a", pa.int32()), ("b", pa.struct([("c", pa.float64())]))]),
        ),
    ],
)
def test_parse_hive_type(text, expected):
    assert parse_hive_type(text) == expected


@pytest.mark.parametrize(
    "text", ["uniontype<int,string>", "array<int", "interval_day_time", "decimal(10,2) x"]
)
def test_parse_hive_type_errors(text):
    with pytest.raises(SourceError, match="cannot map Hive type"):
        parse_hive_type(text)


@pytest.mark.parametrize("fmt", ["parquet", "orc", "text"])
def test_unpartitioned_formats(metastore, tmp_path, fmt):
    loc = tmp_path / "orders"
    write_file(loc, "000000_0", _orders(range(1, 6)), fmt)
    write_file(loc / "HIVE_UNION_SUBDIR_1", "000000_0", _orders(range(6, 9)), fmt)  # nested dir
    (loc / "_SUCCESS").write_text("")
    (loc / ".hive-staging_1").mkdir()
    (loc / ".hive-staging_1" / "junk").write_text("not data")
    metastore.add(HiveTable("sales", "orders", COLUMNS, [], storage(loc, fmt)))

    opened = open_table(parse_table_ref("cdh.sales.orders", CONFIG))
    assert opened.version == "unversioned"
    assert opened.metadata_row_count is None
    assert opened.schema.field("amount").type == pa.decimal128(10, 2)
    t = opened.read().read_all()
    assert sorted(t["order_id"].to_pylist()) == list(range(1, 9))
    row = next(r for r in t.to_pylist() if r["order_id"] == 2)
    assert row == {
        "order_id": 2,
        "customer": "c2",
        "amount": Decimal("0.50"),
        "ts": dt.datetime(2024, 1, 1, 12),
    }


def test_partitions_read_from_their_own_locations(metastore, tmp_path):
    write_file(tmp_path / "p1", "f", _orders(range(1, 4)), "parquet")
    write_file(tmp_path / "elsewhere" / "x", "f", _orders(range(4, 6)), "orc")  # per-partition format
    write_file(tmp_path / "p3", "f", _orders(range(6, 7)), "parquet")
    metastore.add(
        HiveTable(
            "sales", "orders", COLUMNS, [("dt", "date"), ("region", "string")], storage(tmp_path, "parquet")
        ),
        [
            HivePartition(["2024-01-01", "eu"], storage(tmp_path / "p1", "parquet")),
            HivePartition(["2024-01-02", "us"], storage(tmp_path / "elsewhere" / "x", "orc")),
            HivePartition(["__HIVE_DEFAULT_PARTITION__", "eu"], storage(tmp_path / "p3", "parquet")),
        ],
    )
    t = _read("cdh.sales.orders")
    assert t.schema.field("dt").type == pa.date32()
    by_id = {r["order_id"]: (r["dt"], r["region"]) for r in t.to_pylist()}
    assert by_id[1] == (dt.date(2024, 1, 1), "eu")
    assert by_id[5] == (dt.date(2024, 1, 2), "us")
    assert by_id[6] == (None, "eu")
    assert len(by_id) == 6

    projected = _read("cdh.sales.orders", ["order_id", "region"])
    assert projected.column_names == ["order_id", "region"]


def test_schema_is_authoritative(metastore, tmp_path):
    """Files keep their own types/case/columns; the metastore schema wins."""
    old = pa.table({"ORDER_ID": pa.array([1, 2], pa.int32()), "Customer": ["a", "b"]})
    write_file(tmp_path, "old", old, "parquet")  # written before 'amount' and 'ts' were added
    write_file(tmp_path, "new", _orders(range(3, 4)), "parquet")
    metastore.add(HiveTable("sales", "orders", COLUMNS, [], storage(tmp_path, "parquet")))
    t = _read("cdh.sales.orders")
    assert t.schema.field("order_id").type == pa.int64()
    rows = {r["order_id"]: r for r in t.to_pylist()}
    assert rows[1] == {"order_id": 1, "customer": "a", "amount": None, "ts": None}
    assert rows[3]["amount"] == Decimal("0.75")


def test_positional_orc_columns(metastore, tmp_path):
    legacy = pa.table({"_col0": pa.array([7], pa.int64()), "_col1": ["x"]})
    write_file(tmp_path, "f", legacy, "orc")
    metastore.add(
        HiveTable("sales", "t", [("id", "bigint"), ("name", "string")], [], storage(tmp_path, "orc"))
    )
    assert _read("cdh.sales.t").to_pylist() == [{"id": 7, "name": "x"}]


def test_char_columns_are_right_trimmed(metastore, tmp_path):
    write_file(tmp_path, "f", pa.table({"code": ["ab   ", "c"]}), "parquet")
    metastore.add(HiveTable("s", "t", [("code", "char(5)")], [], storage(tmp_path, "parquet")))
    assert _read("cdh.s.t")["code"].to_pylist() == ["ab", "c"]


def test_text_semantics(metastore, tmp_path):
    """Custom delimiter, NULL marker, short rows padded with NULL, bad values become NULL."""
    (tmp_path / "f").write_text("1|a|1.5\n2|\\N|oops\n3\n4||2\n")
    cols = [("id", "int"), ("name", "string"), ("v", "double")]
    metastore.add(HiveTable("s", "t", cols, [], storage(tmp_path, "text", **{"field.delim": "|"})))
    assert _read("cdh.s.t").to_pylist() == [
        {"id": 1, "name": "a", "v": 1.5},
        {"id": 2, "name": None, "v": None},
        {"id": 3, "name": None, "v": None},
        {"id": 4, "name": "", "v": 2.0},
    ]


def test_empty_and_crlf_text_files(metastore, tmp_path):
    (tmp_path / "empty").write_text("")
    (tmp_path / "crlf").write_bytes(b"1\x01a\r\n2\x01b\r\n")
    metastore.add(HiveTable("s", "t", [("id", "int"), ("name", "string")], [], storage(tmp_path, "text")))
    assert _read("cdh.s.t").to_pylist() == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]


def test_compressed_text(metastore, tmp_path):
    import gzip

    (tmp_path / "f.gz").write_bytes(gzip.compress(b"1\x01a\n2\x01b\n"))
    metastore.add(HiveTable("s", "t", [("id", "int"), ("name", "string")], [], storage(tmp_path, "text")))
    assert _read("cdh.s.t")["name"].to_pylist() == ["a", "b"]


@pytest.mark.parametrize(
    ("params", "table_type", "fmt", "columns", "message"),
    [
        (
            {"transactional": "true"},
            "MANAGED_TABLE",
            "orc",
            COLUMNS,
            "transactional \\(ACID\\).*configure hiveserver2",
        ),
        (
            {"transactional": "true", "transactional_properties": "insert_only"},
            "MANAGED_TABLE",
            "parquet",
            COLUMNS,
            "insert-only transactional",
        ),
        ({}, "VIRTUAL_VIEW", "parquet", COLUMNS, "view, which has no files; configure hiveserver2"),
        ({"table_type": "ICEBERG"}, "EXTERNAL_TABLE", "parquet", COLUMNS, "format: iceberg"),
        ({"spark.sql.sources.provider": "delta"}, "EXTERNAL_TABLE", "parquet", COLUMNS, "delta:<location>"),
        (
            {"spark.sql.sources.provider": "parquet"},
            "EXTERNAL_TABLE",
            "parquet",
            [("col", "array<string>")],
            "Spark datasource",
        ),
        ({}, "EXTERNAL_TABLE", "avro", COLUMNS, "unsupported Hive storage.*configure hiveserver2"),
    ],
)
def test_unsupported_tables(metastore, tmp_path, params, table_type, fmt, columns, message):
    metastore.add(HiveTable("s", "t", columns, [], storage(tmp_path, fmt), table_type, params))
    with pytest.raises(SourceError, match=message):
        open_table(parse_table_ref("cdh.s.t", CONFIG))


def test_text_with_complex_types_rejected(metastore, tmp_path):
    (tmp_path / "f").write_text("1\n")
    metastore.add(HiveTable("s", "t", [("tags", "array<string>")], [], storage(tmp_path, "text")))
    with pytest.raises(SourceError, match="complex types"):
        _read("cdh.s.t")


def test_missing_table(metastore):
    with pytest.raises(SourceError, match="not found"):
        open_table(parse_table_ref("cdh.s.nope", CONFIG))


def test_hive_vs_delta_migration(metastore, tmp_path, lake):
    """The main use case: a partitioned Hive table vs its Delta copy, with a timezone bug."""
    write_file(tmp_path / "d1", "f", _orders(range(1, 51)), "orc")
    write_file(tmp_path / "d2", "f", _orders(range(51, 101)), "text")
    metastore.add(
        HiveTable("sales", "orders", COLUMNS, [("dt", "string")], storage(tmp_path, "orc")),
        [
            HivePartition(["2024-01-01"], storage(tmp_path / "d1", "orc")),
            HivePartition(["2024-01-02"], storage(tmp_path / "d2", "text")),
        ],
    )
    delta = _orders(range(1, 101))
    delta = delta.append_column("dt", pa.array(["2024-01-01"] * 50 + ["2024-01-02"] * 50))
    shifted = [
        t + dt.timedelta(hours=1) if i <= 10 else t
        for i, t in zip(range(1, 101), delta["ts"].to_pylist(), strict=True)
    ]
    delta = delta.set_column(3, "ts", pa.array(shifted, pa.timestamp("us")))
    right, _ = lake.delta("orders", delta)

    config = parse_config({"catalogs": {"cdh": {"format": "hive", "uri": "thrift://unused:9083"}}})
    r = diff("cdh.sales.orders", right, key="order_id", config=config)
    assert r.left == "cdh.sales.orders@unversioned"
    assert r.counts.source == "scan"
    assert (r.counts.left, r.counts.right) == (100, 100)
    assert r.changed == 10
    (profile,) = r.profiles
    assert profile.column == "ts"
    assert profile.hints == ["shifted +1h, likely a timezone issue"]


def test_unreachable_metastore():
    config = parse_config({"catalogs": {"hms": {"format": "hive", "uri": "thrift://127.0.0.1:1"}}})
    with pytest.raises(SourceError, match="cannot connect to Hive Metastore"):
        open_table(parse_table_ref("hms.db.t", config))


def test_text_binary_is_base64(metastore, tmp_path):
    (tmp_path / "f").write_text("1\x01aGk=\n2\x01not base64!\n3\x01\\N\n")
    metastore.add(HiveTable("s", "t", [("id", "int"), ("raw", "binary")], [], storage(tmp_path, "text")))
    assert _read("cdh.s.t")["raw"].to_pylist() == [b"hi", b"not base64!", None]
