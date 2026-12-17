"""Pushing ``where`` down to the Iceberg and Delta readers."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

import lakediff.sources.delta as delta_source
from lakediff import diff
from lakediff.config import parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table
from lakediff.sources.pushdown import build_pushdown, to_datafusion

SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("amount", pa.decimal128(10, 2)),
        ("x", pa.float64()),
        ("f", pa.float32()),
        ("s", pa.string()),
        ("d", pa.date32()),
        ("ts", pa.timestamp("us")),
        ("tz", pa.timestamp("us", "UTC")),
        ("b", pa.bool_()),
    ]
)


def _rows(ids) -> pa.Table:
    """Every column has NULLs (id % 5 == 0), so NULL handling is exercised everywhere."""
    base = dt.datetime(2024, 1, 1, 10)
    cols: dict[str, list] = {n: [] for n in SCHEMA.names}
    for i in ids:
        null = i % 5 == 0
        cols["id"].append(i)
        cols["amount"].append(None if null else Decimal(i) / 4)
        cols["x"].append(None if null else i / 3)
        cols["f"].append(None if null else i / 10)
        cols["s"].append(None if null else "abcde"[i % 5] + str(i))
        cols["d"].append(None if null else dt.date(2024, 1, 1) + dt.timedelta(days=i))
        cols["ts"].append(None if null else base + dt.timedelta(minutes=30 * i))
        cols["tz"].append(None if null else (base + dt.timedelta(minutes=30 * i)).replace(tzinfo=dt.UTC))
        cols["b"].append(None if null else i % 2 == 0)
    return pa.table(cols, schema=SCHEMA)


@pytest.mark.parametrize(
    ("where", "pushed"),
    [
        (
            "id > 5 AND amount >= 1.5 AND s IN ('a', 'it''s') AND x < 1e3",
            "((id > 5) AND (amount >= 1.5) AND (s IN ('a', 'it''s')) AND (x < 1e3))",
        ),
        ("ID = 7 AND lower(s) = 'a'", "(ID = 7)"),
        (
            "(id = 1 OR s IS NULL) AND id NOT IN (3, 4)",
            "(((id = 1) OR (s IS NULL)) AND (NOT (id IN (3, 4))))",
        ),
        (
            "d BETWEEN DATE '2024-01-01' AND '2024-01-31'",
            "(d BETWEEN CAST('2024-01-01' AS DATE) AND '2024-01-31')",
        ),
        # Not pushed: a reader could drop rows DuckDB keeps, or the term is not a column vs literal.
        ("id > 2.5", None),
        ("amount = 1.005", None),
        ("f > 0.1", None),
        ("id = 1 OR amount > x", None),
        ("s IN ('a', NULL)", None),
        ("tz > '2024-01-01 10:00:00+02:00'", None),
        ("b", None),
        ("id = (SELECT 1)", None),
        ("nope = 1", None),
        ("not valid ((", None),
    ],
)
def test_translatable_terms(where, pushed):
    p = build_pushdown(where, SCHEMA)
    assert (p.sql if p else None) == pushed


def test_datafusion_literals():
    p = build_pushdown(
        "amount >= 1.5 AND s = 'it''s' AND d = '2024-01-02' "
        "AND ts < '2024-01-01 10:00' AND tz < '2024-02-01'",
        SCHEMA,
    )
    assert to_datafusion(p) == (
        "(\"amount\" >= CAST('1.50' AS DECIMAL(10,2))) AND (\"s\" = 'it''s')"
        " AND (\"d\" = CAST('2024-01-02' AS DATE))"
        " AND (\"ts\" < CAST('2024-01-01T10:00:00' AS TIMESTAMP))"
        " AND (\"tz\" < CAST('2024-02-01T00:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
    )


WHERES = [
    "id > 12",
    "id >= 3 AND id < 9",
    "ID BETWEEN 2 AND 4",
    "id NOT IN (1, 2, 3)",
    "amount <= 2.50",
    "amount > 1",
    "x > 1e1",
    "x <= 2",
    "s >= 'c'",
    "s <> 'a1'",
    "s IN ('b2', 'c3', 'zz')",
    "s IS NULL",
    "s IS NOT NULL AND id < 8",
    "d = '2024-01-04'",
    "d > DATE '2024-01-10'",
    "ts >= '2024-01-01 13:00:00'",
    "ts < TIMESTAMP '2024-01-01 12:30'",
    "tz >= '2024-01-01 14:00'",
    "tz < TIMESTAMP '2024-01-01 12:00:00'",
    "b = false",
    "(id < 3 OR s IS NULL) AND amount IS NULL",
    "(id < 3 OR (id > 15 AND x < 6)) AND s <> 'zz'",
    "f > 0.3 AND id < 10",
]


def _read(table, where: str | None) -> pa.Table:
    return table.read(where=where).read_all()


@pytest.fixture(params=["iceberg", "delta"])
def table(request, lake):
    data = _rows(range(1, 21))
    if request.param == "iceberg":
        ref, _ = lake.iceberg("rows", data)
    else:
        ref, _ = lake.delta("rows", data)
    return open_table(parse_table_ref(ref, lake.config)), request.param


@pytest.mark.parametrize("where", WHERES)
def test_pushdown_never_changes_the_result(table, where):
    opened, kind = table
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")  # as the diff engine
    con.register("pushed_rows", _read(opened, where))
    notes = list(opened.scan_notes)
    con.register("all_rows", _read(opened, None))
    query = "SELECT * FROM {} WHERE " + where + " ORDER BY id"
    expected = con.execute(query.format("all_rows")).fetchall()
    assert con.execute(query.format("pushed_rows")).fetchall() == expected
    assert len(notes) == 1
    assert notes[0].startswith(f"where pushed to the {kind.capitalize()} scan: ")


def _corrupt(path: Path) -> None:
    path.write_bytes(b"not a parquet file")


def test_iceberg_skips_files_by_statistics(lake):
    ref, table = lake.iceberg("files", _rows(range(1, 11)))
    table.append(_rows(range(11, 21)))
    files = sorted(t.file.file_path.removeprefix("file://") for t in table.scan().plan_files())
    assert len(files) == 2
    for f in files:  # corrupt the file holding ids 11..20
        rows = pa.parquet.read_table(f)["id"].to_pylist()
        if min(rows) == 11:
            _corrupt(Path(f))
    with pytest.raises(SourceError):
        diff(ref, ref, key="id", config=lake.config)
    r = diff(ref, ref, key="id", where="id <= 10", config=lake.config)
    assert r.identical and r.counts.left == 10
    assert r.notes == [
        "left: where pushed to the Iceberg scan: (id <= 10)",
        "right: where pushed to the Iceberg scan: (id <= 10)",
    ]


def test_delta_skips_files_by_statistics(lake):
    _, path = lake.delta("files", _rows(range(1, 11)))
    write_deltalake(str(path), _rows(range(11, 21)), mode="append")
    for f in DeltaTable(str(path)).file_uris():
        local = Path(f.removeprefix("file://"))
        if min(pa.parquet.read_table(local)["id"].to_pylist()) == 11:
            _corrupt(local)
    ref = f"delta:{path}"
    with pytest.raises(SourceError):
        diff(ref, ref, key="id", config=lake.config)
    r = diff(ref, ref, key="id", where="id <= 10", config=lake.config)
    assert r.identical and r.counts.left == 10


def test_reader_rejecting_the_filter_falls_back_to_a_full_read(lake, monkeypatch):
    monkeypatch.setattr(delta_source, "to_datafusion", lambda p: "this is not sql (((")
    ref, _ = lake.delta("rows", _rows(range(1, 11)))
    t = open_table(parse_table_ref(ref, lake.config))
    assert _read(t, "id > 5").num_rows == 10  # everything: the engine filters
    assert len(t.scan_notes) == 1
    assert t.scan_notes[0].startswith("where not pushed to the Delta scan (")
