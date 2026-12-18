"""Checksums computed by "Databricks SQL" (SPEC.md section 13), run on open-source Spark 4 + Delta.

The SQL lakediff generates runs on a local Spark session behind a fake SQL Statement Execution
API (tests/fakewarehouse.py); table metadata comes from the fake Unity Catalog server. Spark's
session time zone is not UTC on purpose. Needs Java 17+ and pyspark + delta-spark:

    uv run --with pyspark==4.0.1 --with delta-spark==4.0.0 pytest tests/test_databricks_sql_integration.py

Photon (Databricks' native engine) is not covered: see SPEC.md section 13.
"""

from __future__ import annotations

import datetime as dt
import random
import threading
import uuid
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import write_deltalake
from fakewarehouse import FakeWarehouse
from test_unity import FakeUnity

from lakediff import diff
from lakediff.config import parse_config

pyspark = pytest.importorskip("pyspark", reason="needs pyspark and delta-spark (see the module docstring)")
pytest.importorskip("delta", reason="needs delta-spark")

ROWS = 1500


@pytest.fixture(scope="module")
def spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("lakediff-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "America/New_York")  # the API cannot set it: must not matter
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    assert session.conf.get("spark.sql.ansi.enabled") == "true"  # as on Databricks SQL warehouses
    yield session
    session.stop()


def _data(rnd: random.Random, n: int) -> pa.Table:
    def maybe(v):
        return None if rnd.random() < 0.08 else v

    special = [0.0, 1e7, 1234567.0, 0.001, 1e-5, 123456789.123, -2.5e-8, 3.0e15, float("nan"), float("inf")]
    strings = ["", "  padded ", "café", "日本語", "it's", "back\\slash", "a,b", "N", "3:abc"]
    base = dt.datetime(2024, 1, 1)
    rows = []
    for i in range(1, n + 1):
        ts = base + dt.timedelta(
            seconds=rnd.randint(0, 3 * 10**7), microseconds=rnd.choice([0, 500000, 123, 999999])
        )
        rows.append(
            {
                "id": i,
                "ti": maybe(rnd.randint(-128, 127)),
                "si": maybe(rnd.randint(-32768, 32767)),
                "i": maybe(rnd.randint(-(2**31), 2**31 - 1)),
                "f": maybe(round(rnd.uniform(-1000, 1000), 3)),
                "d": maybe(
                    rnd.choice([round(rnd.uniform(-1e6, 1e6), 2), rnd.uniform(-1, 1), rnd.choice(special)])
                ),
                "small_dec": maybe(Decimal(f"{rnd.uniform(-1e6, 1e6):.2f}")),
                "big_dec": maybe(Decimal(f"{rnd.uniform(-1e9, 1e9):.10f}")),
                "s": maybe(rnd.choice(strings) + str(rnd.randint(0, 9))),
                "b": maybe(rnd.random() < 0.5),
                "dt": maybe(dt.date(rnd.randint(1990, 2030), rnd.randint(1, 12), rnd.randint(1, 28))),
                "ts": maybe(ts.replace(tzinfo=dt.UTC)),
                "ts_ntz": maybe(ts),
                "bin": maybe(rnd.choice([b"", b"bytes", "\u00e9t\u00e9".encode()])),
                "region": rnd.choice(["eu", "us", None]),
            }
        )
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("ti", pa.int8()),
            ("si", pa.int16()),
            ("i", pa.int32()),
            ("f", pa.float32()),
            ("d", pa.float64()),
            ("small_dec", pa.decimal128(10, 2)),
            ("big_dec", pa.decimal128(38, 10)),
            ("s", pa.string()),
            ("b", pa.bool_()),
            ("dt", pa.date32()),
            ("ts", pa.timestamp("us", tz="UTC")),
            ("ts_ntz", pa.timestamp("us")),
            ("bin", pa.binary()),
            ("region", pa.string()),
        ]
    )
    return pa.Table.from_pylist(rows, schema=schema)


@pytest.fixture(scope="module")
def workspace(spark, tmp_path_factory):
    """Fake Unity Catalog + SQL warehouse; ``main.sales.t`` is a Delta table with two versions."""
    root = tmp_path_factory.mktemp("dbx")
    data = _data(random.Random(42), ROWS)
    path = root / "t"
    write_deltalake(str(path), data.slice(0, 1000))  # version 0
    write_deltalake(str(path), data.slice(1000), mode="append")  # version 1
    spark.sql("CREATE DATABASE IF NOT EXISTS sales")
    spark.sql(f"CREATE TABLE IF NOT EXISTS sales.t USING DELTA LOCATION '{path}'")

    def run(sql: str) -> pa.Table:
        # Unity Catalog's three-part names: the local session catalog has no `main` catalog.
        return spark.sql(sql.replace("`main`.", "")).toArrow()

    uc = FakeUnity()
    uc.warehouse = FakeWarehouse(run, chunk_rows=400)
    uc.add("main.sales.t", str(path))
    thread = threading.Thread(target=uc.server.serve_forever, daemon=True)
    thread.start()
    yield uc, data, root
    uc.server.shutdown()


def _config(uc, checksums: str = "databricks_sql"):
    catalog = {"format": "unity", "uri": uc.uri, "checksums": checksums, "warehouse_id": "wh-1"}
    return parse_config({"catalogs": {"dbx": catalog}})


def _delta(root, data: pa.Table) -> str:
    path = root / f"copy_{uuid.uuid4().hex[:6]}"
    write_deltalake(str(path), data)
    return f"delta:{path}"


def test_equal_data_gives_no_mismatched_bucket(workspace) -> None:
    uc, data, root = workspace
    r = diff("dbx.main.sales.t", _delta(root, data), key="id", config=_config(uc))
    assert r.notes == ["left: checksums computed by Databricks SQL"]
    assert r.buckets.mismatched == 0, r.summary()
    assert r.identical
    assert "VERSION AS OF 1" in uc.warehouse.sql[-1]
    files = [q for q in uc.warehouse.requests if q["path"].startswith("/files/")]
    assert files == []  # nothing fetched


@pytest.mark.parametrize(
    "rules",
    [
        {"trim_strings": True},
        {"null_equals_empty_string": True},
        {"timestamp_precision": "s"},
        {"timestamp_precision": "ms"},
        {"float_tolerance": 0.01},
    ],
)
def test_rules_give_no_mismatched_bucket(workspace, rules) -> None:
    uc, data, root = workspace
    r = diff("dbx.main.sales.t", _delta(root, data), key="id", rules=rules, config=_config(uc))
    assert r.notes == ["left: checksums computed by Databricks SQL"]
    assert r.buckets.mismatched == 0, r.summary()


def test_timezone_rule_with_timestamp_ntz_falls_back(workspace) -> None:
    uc, data, root = workspace
    rules = {"timezone": "Europe/Paris"}
    r = diff("dbx.main.sales.t", _delta(root, data), key="id", rules=rules, config=_config(uc))
    assert r.notes[0] == (
        "left: checksums computed locally: column ts_ntz: timestamp_ntz with the timezone rule Europe/Paris"
    )
    assert r.identical
    without_ntz = diff(
        "dbx.main.sales.t", _delta(root, data), key="id", rules=rules, exclude=["ts_ntz"], config=_config(uc)
    )
    assert without_ntz.notes == ["left: checksums computed by Databricks SQL"]
    assert without_ntz.buckets.mismatched == 0


def test_pinned_version(workspace) -> None:
    uc, data, root = workspace
    r = diff("dbx.main.sales.t@version=0", _delta(root, data.slice(0, 1000)), key="id", config=_config(uc))
    assert r.buckets.mismatched == 0 and r.identical
    assert "VERSION AS OF 0" in uc.warehouse.sql[-1]


def test_differences_are_found_from_fetched_buckets_only(workspace) -> None:
    uc, data, root = workspace
    rows = data.to_pylist()
    dec_id = next(r["id"] for r in rows if r["small_dec"] is not None)
    ts_id = next(r["id"] for r in rows if r["ts"] is not None and r["id"] != dec_id)
    gone_id = next(r["id"] for r in rows if r["id"] not in (dec_id, ts_id))
    changed = data.set_column(
        data.schema.get_field_index("small_dec"),
        "small_dec",
        pc.if_else(pc.equal(data["id"], dec_id), pa.scalar(None, data["small_dec"].type), data["small_dec"]),
    )
    ts_idx = changed.schema.get_field_index("ts")
    shifted = pc.add(changed["ts"], pa.scalar(dt.timedelta(hours=1), pa.duration("us")))
    changed = changed.set_column(
        ts_idx, "ts", pc.if_else(pc.equal(changed["id"], ts_id), shifted, changed["ts"])
    )
    changed = changed.filter(pc.not_equal(changed["id"], gone_id))
    right = _delta(root, changed)
    expected = (1, 0, 2)

    remote = diff("dbx.main.sales.t", right, key="id", config=_config(uc))
    local = diff("dbx.main.sales.t", right, key="id", config=_config(uc, "local"))
    assert (local.only_left, local.only_right, local.changed) == expected
    assert (remote.only_left, remote.only_right, remote.changed) == expected
    assert remote.notes[1].startswith("left: fetched ") and remote.notes[1].endswith("from Databricks SQL")
    assert int(remote.notes[1].split()[2]) < ROWS / 50
    assert remote.mismatches.sort_by("id").equals(local.mismatches.sort_by("id"))
    downloads = [q for q in uc.warehouse.requests if q["path"].startswith("/files/")]
    assert downloads and all(q["auth"] is None for q in downloads)  # no token to presigned URLs


@pytest.mark.parametrize(
    ("where", "translated"),
    [
        ("region = 'eu'", True),
        ("region IS NULL", True),
        ("id BETWEEN 100 AND 400 AND d > 0 AND s IN ('café1', 'N2', 'x')", True),
        ("ts >= '2024-06-01' OR b IS NULL", True),  # a UTC literal on a timestamp column
        ("ts_ntz < '2024-06-01 12:00:00'", True),
        ("small_dec <= 100.5 AND dt < '2010-01-01'", True),
        ("lower(s) = 'café1'", False),
    ],
)
def test_where(workspace, where, translated) -> None:
    uc, data, root = workspace
    r = diff("dbx.main.sales.t", _delta(root, data), key="id", where=where, config=_config(uc))
    local = diff("dbx.main.sales.t", _delta(root, data), key="id", where=where, config=_config(uc, "local"))
    assert r.counts.left == local.counts.left > 0
    assert r.identical and r.buckets.mismatched == 0, r.summary()
    left_notes = [n for n in r.notes if n.startswith("left: ")]
    if translated:
        assert left_notes == ["left: checksums computed by Databricks SQL"]
    else:
        assert left_notes[0].startswith("left: checksums computed locally: where cannot be translated")
