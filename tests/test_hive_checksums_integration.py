"""Checksums computed by a real HiveServer2 (SPEC.md section 12), against local Delta copies.

The copies are made from lakediff's own (local) read of the Hive tables, so equal data must
give zero mismatched buckets: any mismatch on equal data is a canonical-text disagreement
between Hive and DuckDB. Start the services with tests/docker-compose.hive.yml, then:

    LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HS2_HOST=localhost \\
        pytest tests/test_hive_checksums_integration.py
"""

from __future__ import annotations

import os
import random
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import write_deltalake
from test_hiveserver2_integration import HMS_URI, HS2, HS2_HOST, _connect, _run

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.sources import open_table

pytestmark = pytest.mark.skipif(
    not (HMS_URI and HS2_HOST), reason="set LAKEDIFF_HMS_URI and LAKEDIFF_HS2_HOST to run against HiveServer2"
)

WAREHOUSE = Path(os.environ.get("LAKEDIFF_HMS_WAREHOUSE", "/tmp/lakediff-hms"))
ROWS = 1500
COLUMNS = (
    "id BIGINT, ti TINYINT, si SMALLINT, i INT, f FLOAT, d DOUBLE, small_dec DECIMAL(10,2), "
    "big_dec DECIMAL(38,10), s STRING, vc VARCHAR(20), c CHAR(6), b BOOLEAN, dt DATE, ts TIMESTAMP, "
    "bin BINARY"
)


def _literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _row(rnd: random.Random, i: int) -> list:
    def maybe(v):
        return None if rnd.random() < 0.08 else v

    special = [0.0, 1e7, 1234567.0, 0.001, 1e-5, 123456789.123, -2.5e-8, 3.0e15]
    strings = ["", "  padded ", "café", "日本語", "it's", "back\\slash", "a,b", "N", "3:abc", "line"]
    return [
        i,
        maybe(rnd.randint(-128, 127)),
        maybe(rnd.randint(-32768, 32767)),
        maybe(rnd.randint(-(2**31), 2**31 - 1)),
        maybe(round(rnd.uniform(-1000, 1000), 3)),
        maybe(rnd.choice([round(rnd.uniform(-1e6, 1e6), 2), rnd.uniform(-1, 1), rnd.choice(special)])),
        maybe(f"{rnd.uniform(-1e6, 1e6):.2f}"),
        maybe(f"{rnd.uniform(-1e9, 1e9):.10f}"),
        maybe(rnd.choice(strings) + str(rnd.randint(0, 9))),
        maybe(rnd.choice(strings)),
        maybe(rnd.choice(["ab", "abcdef", "x ", ""])),
        maybe(rnd.random() < 0.5),
        maybe(f"{rnd.randint(1990, 2030)}-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}"),
        maybe(
            f"2024-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d} {rnd.randint(0, 23):02d}:"
            f"{rnd.randint(0, 59):02d}:{rnd.randint(0, 59):02d}"
            + rnd.choice(["", ".5", ".123", ".123456", ".000001"])
        ),
        maybe(rnd.choice(["", "bytes", "\u00e9t\u00e9"])),
        rnd.choice(["eu", "us", None]),  # region partition (None: the default partition)
    ]


@pytest.fixture(scope="module")
def hive():
    conn = _connect()
    cursor = conn.cursor()
    db = f"lakediff_cs_{uuid.uuid4().hex[:8]}"
    rnd = random.Random(42)
    rows = [_row(rnd, i) for i in range(1, ROWS + 1)]
    _run(
        cursor,
        # Under the path the container shares with this machine, so the files can be read locally.
        f"CREATE DATABASE {db} LOCATION 'file:{WAREHOUSE}/{db}.db'",
        f"USE {db}",
        "SET hive.exec.dynamic.partition.mode=nonstrict",
        f"CREATE TABLE types_t ({COLUMNS}) PARTITIONED BY (region STRING) STORED AS ORC",
    )
    for start in range(0, ROWS, 500):
        values = ", ".join(
            "(" + ", ".join(_literal(v) for v in row) + ")" for row in rows[start : start + 500]
        )
        _run(cursor, f"INSERT INTO types_t PARTITION (region) VALUES {values}")
    yield cursor, db
    cursor.execute(f"DROP DATABASE {db} CASCADE")
    conn.close()


def _config(checksums: str = "hiveserver2", **hive) -> object:
    catalog = {"format": "hive", "uri": HMS_URI, "hiveserver2": HS2, "checksums": checksums, **hive}
    return parse_config({"catalogs": {"hms": catalog}})


@pytest.fixture(scope="module")
def copy(hive, tmp_path_factory) -> pa.Table:
    """The Hive table as lakediff reads it locally."""
    _, db = hive
    table = open_table(parse_table_ref(f"hms.{db}.types_t", _config("local"))).read().read_all()
    assert table.num_rows == ROWS
    return table.sort_by("id")


def _delta(tmp_path, data: pa.Table) -> str:
    path = tmp_path / f"copy_{uuid.uuid4().hex[:6]}"
    write_deltalake(str(path), data)
    return f"delta:{path}"


def test_equal_data_gives_no_mismatched_bucket(hive, copy, tmp_path) -> None:
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", config=_config())
    assert r.notes == ["left: checksums computed by HiveServer2"]
    assert r.buckets.mismatched == 0, r.summary()
    assert r.identical
    assert (r.counts.left, r.counts.right, r.counts.source) == (ROWS, ROWS, "scan")


@pytest.mark.parametrize(
    "rules",
    [
        {"trim_strings": True},
        {"null_equals_empty_string": True},
        {"timezone": "Europe/Paris"},
        {"timestamp_precision": "s"},
        {"timestamp_precision": "ms"},
        {"float_tolerance": 0.01},
    ],
)
def test_rules_give_no_mismatched_bucket(hive, copy, tmp_path, rules) -> None:
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", rules=rules, config=_config())
    assert r.notes == ["left: checksums computed by HiveServer2"]
    assert r.buckets.mismatched == 0, r.summary()


def test_composite_key_and_both_sides_remote(hive, tmp_path) -> None:
    _, db = hive
    r = diff(f"hms.{db}.types_t", f"hms.{db}.types_t", key=["region", "id"], config=_config())
    assert r.notes == ["left: checksums computed by HiveServer2", "right: checksums computed by HiveServer2"]
    assert r.buckets.mismatched == 0 and r.identical


def test_differences_are_found_from_fetched_buckets_only(hive, copy, tmp_path) -> None:
    _, db = hive
    changed = copy.set_column(
        copy.schema.get_field_index("small_dec"),
        "small_dec",
        pc.if_else(pc.equal(copy["id"], 10), pa.scalar(None, copy["small_dec"].type), copy["small_dec"]),
    )
    changed = changed.set_column(
        changed.schema.get_field_index("s"),
        "s",
        pc.if_else(pc.equal(changed["id"], 20), "changed", changed["s"]),
    )
    false_id = next(r["id"] for r in copy.to_pylist() if r["b"] is False and r["id"] not in (10, 20, 30))
    changed = changed.set_column(
        changed.schema.get_field_index("b"),
        "b",
        pc.if_else(pc.equal(changed["id"], false_id), pa.scalar(None, pa.bool_()), changed["b"]),
    )
    changed = changed.filter(pc.not_equal(changed["id"], 30))
    right = _delta(tmp_path, changed)

    remote = diff(f"hms.{db}.types_t", right, key="id", config=_config())
    local = diff(f"hms.{db}.types_t", right, key="id", config=_config("local"))
    assert (remote.only_left, remote.only_right, remote.changed) == (1, 0, 3)
    assert (local.only_left, local.only_right, local.changed) == (1, 0, 3)
    assert remote.buckets.mismatched == 4
    assert remote.notes[0] == "left: checksums computed by HiveServer2"
    assert remote.notes[1].startswith("left: fetched ") and remote.notes[1].endswith(
        "rows (4 buckets) from HiveServer2"
    )
    fetched = int(remote.notes[1].split()[2].replace(",", ""))
    assert fetched < ROWS / 50  # a few buckets, not the table
    assert remote.mismatches.sort_by("id").equals(local.mismatches.sort_by("id"))


@pytest.mark.parametrize(
    ("where", "translated"),
    [
        ("region = 'eu'", True),
        ("region IS NULL", True),  # the default partition
        ("region <> 'eu'", True),  # NULL (default partition) is not <> 'eu'
        ("id BETWEEN 100 AND 400 AND d > 0 AND s IN ('café1', 'N2', 'x')", True),
        ("ts >= '2024-06-01' OR b IS NULL", True),
        ("small_dec <= 100.5 AND dt < '2010-01-01'", True),
        ("lower(s) = 'café1'", False),
        ("f > 1", False),  # 32-bit float literals are not translated
    ],
)
def test_where(hive, copy, tmp_path, where, translated) -> None:
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", where=where, config=_config())
    local = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", where=where, config=_config("local"))
    assert r.counts.left == local.counts.left > 0
    assert r.identical and r.buckets.mismatched == 0, r.summary()
    left_notes = [n for n in r.notes if n.startswith("left: ")]
    if translated:
        assert left_notes == ["left: checksums computed by HiveServer2"]
    else:
        assert left_notes[0].startswith("left: checksums computed locally: where cannot be translated")


def test_complex_columns_fall_back_to_local(hive, tmp_path) -> None:
    cursor, db = hive
    _run(
        cursor,
        "CREATE TABLE nested (id INT, tags ARRAY<STRING>) STORED AS ORC",
        "INSERT INTO nested SELECT 1, array('a', 'b')",
    )
    data = open_table(parse_table_ref(f"hms.{db}.nested", _config("local"))).read().read_all()
    r = diff(f"hms.{db}.nested", _delta(tmp_path, data), key="id", config=_config())
    assert r.identical
    assert r.notes == ["left: checksums computed locally: column tags of type array<string>"]
    r = diff(f"hms.{db}.nested", _delta(tmp_path, data), key="id", columns=["id"], config=_config())
    assert r.notes == ["left: checksums computed by HiveServer2"]
