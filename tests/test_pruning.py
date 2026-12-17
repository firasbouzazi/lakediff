"""Hive partition pruning from a ``where`` predicate (files route)."""

from __future__ import annotations

import datetime as dt

import duckdb
import pyarrow as pa
import pytest
from hivehelpers import MemoryMetastore, storage, write_file

import lakediff.sources.hive as hive
from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.report import render_dict, render_text
from lakediff.sources import open_table
from lakediff.sources.hive import DEFAULT_PARTITION, HivePartition, HiveTable
from lakediff.sources.pruning import has_partition_terms, partition_filter

CONFIG = parse_config({"catalogs": {"cdh": {"format": "hive", "uri": "thrift://unused:9083"}}})
COLUMNS = [("id", "bigint"), ("amount", "double")]
KEYS = [("p", "int"), ("dt", "string"), ("d", "date")]
PARTITIONS = [
    ("1", "2024-01-01", "2024-01-01"),
    ("2", "2024-01-02", "2024-01-02"),
    ("3", "2024-02-01", "2024-02-01"),
    (DEFAULT_PARTITION, DEFAULT_PARTITION, DEFAULT_PARTITION),
]


@pytest.fixture
def metastore(monkeypatch) -> MemoryMetastore:
    ms = MemoryMetastore()
    monkeypatch.setattr(hive, "connect_metastore", lambda props: ms)
    return ms


@pytest.fixture
def table(metastore, tmp_path) -> str:
    """Four partitions of five rows each; amount = id."""
    parts = []
    for i, values in enumerate(PARTITIONS):
        ids = list(range(i * 5, i * 5 + 5))
        loc = tmp_path / f"part{i}"
        write_file(
            loc,
            "f",
            pa.table({"id": pa.array(ids, pa.int64()), "amount": [float(x) for x in ids]}),
            "parquet",
        )
        parts.append(HivePartition(list(values), storage(loc, "parquet")))
    metastore.add(HiveTable("s", "t", COLUMNS, KEYS, storage(tmp_path, "parquet")), parts)
    return "cdh.s.t"


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        (
            "dt >= '2024-01-02' AND amount > 5 AND p IN (1,2) AND (amount = 1 OR dt = 'a')",
            "dt >= '2024-01-02'",
        ),
        ("dt = '2024-01-01' OR amount > 5", None),
        ("amount > 5", None),
        ("\"DT\" = 'x' AND random() < 0.5 AND dt IN (SELECT 1)", "DT = 'x'"),
        ("not valid ((", None),
        ("dt = 'x'; DROP TABLE t", None),
    ],
)
def test_partition_filter_keeps_only_partition_terms(where, expected):
    query = partition_filter(duckdb.connect(), where, {"dt", "p"})
    if expected is None:
        assert query is None
    else:
        assert query is not None
        assert expected in query
        assert "amount" not in query
        assert "random" not in query.lower()
        assert "SELECT 1" not in query
    assert has_partition_terms(where, {"DT", "p"}) == (expected is not None)


WHERES = [
    ("p = 2", 1),
    ("p IN (1, 3) AND amount > 3", 2),
    ("p > 1 AND amount >= 0", 2),
    ("p IS NULL", 1),
    ("coalesce(p, 0) = 0", 1),
    ("NOT (p = 1)", 2),
    ("p = 1 OR amount > 14", None),
    ("d >= DATE '2024-01-02' AND d < DATE '2024-02-01'", 1),
    ("dt LIKE '2024-01%'", 2),
    ("lower(dt) = '2024-02-01' AND p + 0 = 3", 1),
    ("random() < 2 AND p = 1", 1),
    ("p = 1 AND p = 2", 0),
    ("id = 7", None),
    ("amount > 100 AND dt IS NOT NULL", 3),
]


@pytest.mark.parametrize(("where", "read"), WHERES)
def test_pruning_never_changes_the_result(table, where, read):
    """Pruned read + filter == full read + filter, for predicates mixing partition and data columns."""
    opened = open_table(parse_table_ref(table, CONFIG))
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.register("pruned_rows", opened.read(where=where).read_all())
    notes = list(opened.scan_notes)
    con.register("all_rows", opened.read().read_all())
    expected = con.execute(f"SELECT * FROM all_rows WHERE {where} ORDER BY id").fetchall()
    assert con.execute(f"SELECT * FROM pruned_rows WHERE {where} ORDER BY id").fetchall() == expected
    assert notes == ([] if read is None else [f"read {read} of 4 partitions (where)"])


def test_pruned_partitions_are_not_read(metastore, table, tmp_path, lake):
    (tmp_path / "part2" / "f").write_bytes(b"corrupt")  # partition p=3
    with pytest.raises(SourceError, match="cannot read parquet file"):
        diff(table, table, key="id", config=CONFIG)

    expected = pa.table(
        {
            "id": pa.array(range(10), pa.int64()),
            "amount": [float(x) for x in range(10)],
            "p": pa.array([1] * 5 + [2] * 5, pa.int32()),
            "dt": ["2024-01-01"] * 5 + ["2024-01-02"] * 5,
            "d": pa.array([dt.date(2024, 1, 1)] * 5 + [dt.date(2024, 1, 2)] * 5, pa.date32()),
        }
    )
    right, _ = lake.delta("expected", expected)
    r = diff(table, right, key="id", where="dt < '2024-02-01'", config=CONFIG)
    assert r.identical
    assert r.notes == [
        "left: read 2 of 4 partitions (where)",
        "right: where pushed to the Delta scan: (dt < '2024-02-01')",
    ]
    assert "      left: read 2 of 4 partitions (where)" in render_text(r).splitlines()
    assert render_dict(r)["notes"] == r.notes


def test_type_errors_are_left_to_the_row_filter(table):
    opened = open_table(parse_table_ref(table, CONFIG))
    assert opened.read(where="p = 'abc'").read_all().num_rows == 20  # not pruned: no error here
    assert opened.scan_notes == []


def test_read_errors_exit_2_from_the_cli(table, tmp_path, capsys, monkeypatch):
    """A file that breaks mid-read is a source error (exit 2), not a DuckDB traceback."""
    from lakediff.cli import main

    (tmp_path / "part2" / "f").write_bytes(b"corrupt")
    (tmp_path / "lakediff.yml").write_text(
        "catalogs:\n  cdh:\n    format: hive\n    uri: thrift://unused:9083\n"
    )
    monkeypatch.chdir(tmp_path)
    assert main([table, table, "--key", "id"]) == 2
    err = capsys.readouterr().err
    assert "cannot read parquet file" in err
    assert "Traceback" not in err
    assert main([table, table, "--key", "id", "--where", "p < 3"]) == 0
    assert "left: read 2 of 4 partitions (where)" in capsys.readouterr().out
