"""Checksums computed by a real Trino (SPEC.md section 14), on Hive and Iceberg tables.

Equal data must give zero mismatched buckets: any mismatch on equal data is a canonical-text
disagreement between Trino and DuckDB (or Hive). The Iceberg table is made by Trino from the
Hive table (CREATE TABLE AS SELECT, as a migration would), then updated once to get a second
snapshot; lakediff only reads. Start the services with tests/docker-compose.hive.yml, then:

    LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HS2_HOST=localhost \\
        LAKEDIFF_TRINO_URI=http://localhost:8085 LAKEDIFF_ICEBERG_REST_URI=http://localhost:8181 \\
        pytest tests/test_trino_integration.py
"""

from __future__ import annotations

import os
import uuid
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import write_deltalake
from test_hive_checksums_integration import HMS_URI, HS2, HS2_HOST, ROWS, copy, hive  # noqa: F401 (fixtures)
from test_hiveserver2_integration import _run

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table

TRINO_URI = os.environ.get("LAKEDIFF_TRINO_URI")
REST_URI = os.environ.get("LAKEDIFF_ICEBERG_REST_URI")

pytestmark = pytest.mark.skipif(
    not (HMS_URI and HS2_HOST and TRINO_URI and REST_URI),
    reason="set LAKEDIFF_HMS_URI, LAKEDIFF_HS2_HOST, LAKEDIFF_TRINO_URI and LAKEDIFF_ICEBERG_REST_URI",
)


def _trino(catalog: str, **extra) -> dict:
    uri = urlparse(TRINO_URI or "http://localhost:8085")
    return {"host": uri.hostname, "port": uri.port, "catalog": catalog, "user": "lakediff", **extra}


def _config(hive_checksums: str = "trino", iceberg_checksums: str = "trino", **trino_extra):
    return parse_config(
        {
            "catalogs": {
                "hms": {
                    "format": "hive",
                    "uri": HMS_URI,
                    "hiveserver2": HS2,
                    "checksums": hive_checksums,
                    "trino": _trino("hive", **trino_extra),
                },
                "ice": {
                    "format": "iceberg",
                    "type": "rest",
                    "uri": REST_URI,
                    "checksums": iceberg_checksums,
                    "trino": _trino("iceberg"),
                },
            }
        }
    )


def _query(sql: str) -> list:
    import trino

    uri = urlparse(TRINO_URI or "")
    # Without it, Trino reads Hive timestamps to the millisecond and the copy would lose digits.
    session = {"hive.timestamp_precision": "NANOSECONDS"}
    cursor = trino.dbapi.connect(
        host=uri.hostname, port=uri.port, user="lakediff", session_properties=session
    ).cursor()
    cursor.execute(sql)
    return cursor.fetchall()


@pytest.fixture(scope="module")
def iceberg(hive):  # noqa: F811
    """The Hive table migrated to Iceberg by Trino; returns (namespace, first snapshot, second)."""
    _, db = hive
    ns = f"lakediff_ice_{uuid.uuid4().hex[:8]}"
    _query(f"CREATE SCHEMA iceberg.{ns}")
    _query(
        f"CREATE TABLE iceberg.{ns}.types_t AS SELECT id, cast(ti as integer) ti, cast(si as integer) si, "
        "i, f, d, small_dec, big_dec, s, cast(vc as varchar) vc, "
        "cast(rtrim(cast(c as varchar)) as varchar) c, "
        "b, dt, with_timezone(cast(ts as timestamp(6)), 'UTC') ts, bin, region "
        f"FROM hive.{db}.types_t"
    )
    first = _query(f'SELECT snapshot_id FROM iceberg.{ns}."types_t$snapshots" ORDER BY committed_at')[-1][0]
    _query(f"UPDATE iceberg.{ns}.types_t SET s = 'changed' WHERE id = 7")  # a position delete
    second = _query(f'SELECT snapshot_id FROM iceberg.{ns}."types_t$snapshots" ORDER BY committed_at')[-1][0]
    yield ns, first, second
    _query(f"DROP TABLE iceberg.{ns}.types_t")
    _query(f"DROP SCHEMA iceberg.{ns}")


def _delta(tmp_path, data: pa.Table) -> str:
    path = tmp_path / f"copy_{uuid.uuid4().hex[:6]}"
    write_deltalake(str(path), data)
    return f"delta:{path}"


def _utc(data: pa.Table) -> pa.Table:
    """The copy with ts as UTC instants, as in the Iceberg table."""
    i = data.schema.get_field_index("ts")
    return data.set_column(
        i, pa.field("ts", pa.timestamp("us", tz="UTC")), pc.assume_timezone(data["ts"], "UTC")
    )


# --- Hive tables ----------------------------------------------------------------------------


def test_hive_equal_data_gives_no_mismatched_bucket(hive, copy, tmp_path) -> None:  # noqa: F811
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", config=_config())
    assert r.notes == ["left: checksums computed by Trino"]
    assert r.buckets.mismatched == 0, r.summary()
    assert r.identical
    assert (r.counts.left, r.counts.right) == (ROWS, ROWS)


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
def test_hive_rules_give_no_mismatched_bucket(hive, copy, tmp_path, rules) -> None:  # noqa: F811
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", rules=rules, config=_config())
    assert r.notes == ["left: checksums computed by Trino"]
    assert r.buckets.mismatched == 0, r.summary()


def test_hive_differences_are_found_from_fetched_buckets_only(hive, copy, tmp_path) -> None:  # noqa: F811
    _, db = hive
    changed = copy.set_column(
        copy.schema.get_field_index("small_dec"),
        "small_dec",
        pc.if_else(pc.equal(copy["id"], 10), pa.scalar(None, copy["small_dec"].type), copy["small_dec"]),
    )
    changed = changed.set_column(
        changed.schema.get_field_index("ts"),
        "ts",
        pc.if_else(pc.equal(changed["id"], 20), pa.scalar(None, changed["ts"].type), changed["ts"]),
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
    ts_20 = next(r["ts"] for r in copy.to_pylist() if r["id"] == 20)
    expected_changed = 3 if ts_20 is not None else 2
    assert (remote.only_left, remote.only_right, remote.changed) == (1, 0, expected_changed)
    assert (local.only_left, local.only_right, local.changed) == (1, 0, expected_changed)
    assert remote.buckets.mismatched == 1 + expected_changed
    assert remote.notes[0] == "left: checksums computed by Trino"
    assert remote.notes[1].startswith("left: fetched ") and remote.notes[1].endswith("from Trino")
    fetched = int(remote.notes[1].split()[2].replace(",", ""))
    assert fetched < ROWS / 50  # a few buckets, not the table
    assert remote.mismatches.sort_by("id").equals(local.mismatches.sort_by("id"))


@pytest.mark.parametrize(
    ("where", "translated"),
    [
        ("region = 'eu'", True),
        ("region IS NULL", True),  # the default partition
        ("region <> 'eu'", True),
        ("id BETWEEN 100 AND 400 AND d > 0 AND s IN ('café1', 'N2', 'x')", True),
        ("ts >= '2024-06-01' OR b IS NULL", True),
        ("small_dec <= 100.5 AND dt < '2010-01-01'", True),
        ("c = 'ab' OR c = ''", True),  # char columns compare without their padding
        ("lower(s) = 'café1'", False),
        ("f > 1", False),
    ],
)
def test_hive_where(hive, copy, tmp_path, where, translated) -> None:  # noqa: F811
    _, db = hive
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", where=where, config=_config())
    local = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", where=where, config=_config("local"))
    assert r.counts.left == local.counts.left > 0
    assert r.identical and r.buckets.mismatched == 0, r.summary()
    left_notes = [n for n in r.notes if n.startswith("left: ")]
    if translated:
        assert left_notes == ["left: checksums computed by Trino"]
    else:
        assert left_notes[0].startswith("left: checksums computed locally: where cannot be translated")


def test_hiveserver2_against_trino(hive) -> None:  # noqa: F811
    _, db = hive
    config = parse_config(
        {
            "catalogs": {
                "a": {"format": "hive", "uri": HMS_URI, "hiveserver2": HS2, "checksums": "hiveserver2"},
                "b": {"format": "hive", "uri": HMS_URI, "checksums": "trino", "trino": _trino("hive")},
            }
        }
    )
    r = diff(f"a.{db}.types_t", f"b.{db}.types_t", key="id", config=config)
    assert r.notes == ["left: checksums computed by HiveServer2", "right: checksums computed by Trino"]
    assert r.buckets.mismatched == 0 and r.identical, r.summary()


def test_millisecond_timestamps_fall_back_to_local(hive, copy, tmp_path) -> None:  # noqa: F811
    _, db = hive
    config = _config(session_properties={"hive.timestamp_precision": "MILLISECONDS"})
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", config=config)
    assert r.notes == [
        "left: checksums computed locally: Trino reads column ts as timestamp(3), lakediff to the us"
    ]
    assert r.identical
    r = diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", exclude=["ts"], config=config)
    assert r.notes == ["left: checksums computed by Trino"]


def test_complex_columns_fall_back_to_local(hive, tmp_path) -> None:  # noqa: F811
    cursor, db = hive
    _run(
        cursor,
        "CREATE TABLE nested (id INT, tags ARRAY<STRING>) STORED AS ORC",
        "INSERT INTO nested SELECT 1, array('a', 'b')",
    )
    data = open_table(parse_table_ref(f"hms.{db}.nested", _config("local"))).read().read_all()
    r = diff(f"hms.{db}.nested", _delta(tmp_path, data), key="id", config=_config())
    assert r.identical
    assert r.notes == ["left: checksums computed locally: column tags of type array(varchar)"]


def test_wrong_trino_catalog_is_an_error(hive, copy, tmp_path) -> None:  # noqa: F811
    _, db = hive
    config = parse_config(
        {
            "catalogs": {
                "hms": {"format": "hive", "uri": HMS_URI, "checksums": "trino", "trino": _trino("iceberg")}
            }
        }
    )
    with pytest.raises(SourceError, match="Trino: catalog 'iceberg' is not a Hive connector catalog"):
        diff(f"hms.{db}.types_t", _delta(tmp_path, copy), key="id", config=config)


# --- Iceberg tables -------------------------------------------------------------------------


def test_iceberg_pinned_snapshot_equals_the_copy(iceberg, copy, tmp_path) -> None:  # noqa: F811
    ns, first, _ = iceberg
    r = diff(f"ice.{ns}.types_t@snapshot={first}", _delta(tmp_path, _utc(copy)), key="id", config=_config())
    assert r.notes == ["left: checksums computed by Trino"]
    assert r.buckets.mismatched == 0, r.summary()
    assert r.identical


def test_iceberg_current_snapshot_has_the_update(iceberg, copy, tmp_path) -> None:  # noqa: F811
    ns, _, second = iceberg
    r = diff(f"ice.{ns}.types_t", _delta(tmp_path, _utc(copy)), key="id", config=_config())
    assert r.left.endswith(f"snapshot={second}")
    assert (r.only_left, r.only_right, r.changed) == (0, 0, 1)
    assert r.buckets.mismatched == 1
    assert r.notes[1].endswith("(1 bucket) from Trino")
    assert r.mismatches.column("id").to_pylist() == [7]


@pytest.mark.parametrize(
    "where",
    [
        "region = 'eu'",
        "ts >= '2024-06-01 00:00:00' AND small_dec > 0",
        "dt IN ('2000-01-01', '2020-05-05') OR b = true",
    ],
)
def test_iceberg_where(iceberg, copy, tmp_path, where) -> None:  # noqa: F811
    ns, first, _ = iceberg
    left = f"ice.{ns}.types_t@snapshot={first}"
    r = diff(left, _delta(tmp_path, _utc(copy)), key="id", where=where, config=_config())
    assert [n for n in r.notes if n.startswith("left: ")] == ["left: checksums computed by Trino"]
    assert r.counts.left > 0
    assert r.identical and r.buckets.mismatched == 0, r.summary()


@pytest.mark.parametrize("hive_checksums", ["hiveserver2", "trino"])
def test_hive_against_iceberg_both_remote(hive, iceberg, hive_checksums) -> None:  # noqa: F811
    """The migration case: no table leaves its engine, equal data gives no mismatched bucket."""
    _, db = hive
    ns, first, _ = iceberg
    r = diff(
        f"hms.{db}.types_t", f"ice.{ns}.types_t@snapshot={first}", key="id", config=_config(hive_checksums)
    )
    engine = "HiveServer2" if hive_checksums == "hiveserver2" else "Trino"
    assert r.notes == [f"left: checksums computed by {engine}", "right: checksums computed by Trino"]
    assert r.buckets.mismatched == 0 and r.identical, r.summary()
