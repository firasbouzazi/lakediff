"""Hive (HiveServer2 checksums) against Databricks (SQL warehouse checksums): the migration case.

Both sides compute the portable checksum remotely (SPEC.md sections 12 and 13), so equal data
must give zero mismatched buckets without either table leaving its engine. Needs the Hive
containers (tests/docker-compose.hive.yml) and pyspark + delta-spark:

    LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HS2_HOST=localhost \\
        uv run --with pyspark==4.0.1 --with delta-spark==4.0.0 pytest tests/test_cross_engine_integration.py
"""

from __future__ import annotations

import threading

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import write_deltalake
from fakewarehouse import FakeWarehouse
from test_databricks_sql_integration import spark  # noqa: F401 (fixture)
from test_hive_checksums_integration import HMS_URI, HS2, HS2_HOST, copy, hive  # noqa: F401 (fixtures)
from test_unity import FakeUnity

from lakediff import diff
from lakediff.config import parse_config

pytestmark = pytest.mark.skipif(
    not (HMS_URI and HS2_HOST), reason="set LAKEDIFF_HMS_URI and LAKEDIFF_HS2_HOST to run against HiveServer2"
)


@pytest.fixture(scope="module")
def migrated(spark, copy, tmp_path_factory):  # noqa: F811
    """The Hive table migrated to Delta as a migration would: timestamps become UTC instants."""
    root = tmp_path_factory.mktemp("migrated")
    ts = copy.schema.get_field_index("ts")
    data = copy.set_column(
        ts, pa.field("ts", pa.timestamp("us", tz="UTC")), pc.assume_timezone(copy["ts"], "UTC")
    )
    write_deltalake(str(root / "orders"), data)
    spark.sql("CREATE DATABASE IF NOT EXISTS migrated")
    spark.sql(f"CREATE TABLE IF NOT EXISTS migrated.orders USING DELTA LOCATION '{root / 'orders'}'")
    uc = FakeUnity()
    uc.warehouse = FakeWarehouse(lambda sql: spark.sql(sql.replace("`main`.", "")).toArrow(), chunk_rows=500)
    uc.add("main.migrated.orders", str(root / "orders"))
    thread = threading.Thread(target=uc.server.serve_forever, daemon=True)
    thread.start()
    yield uc
    uc.server.shutdown()


def _config(uc, hive_checksums: str = "hiveserver2", dbx_checksums: str = "databricks_sql"):
    return parse_config(
        {
            "catalogs": {
                "cdh": {"format": "hive", "uri": HMS_URI, "hiveserver2": HS2, "checksums": hive_checksums},
                "dbx": {"format": "unity", "uri": uc.uri, "checksums": dbx_checksums, "warehouse_id": "wh"},
            }
        }
    )


def test_hive_vs_databricks_both_remote(hive, migrated) -> None:  # noqa: F811
    _, db = hive
    r = diff(f"cdh.{db}.types_t", "dbx.main.migrated.orders", key="id", config=_config(migrated))
    assert r.notes == [
        "left: checksums computed by HiveServer2",
        "right: checksums computed by Databricks SQL",
    ]
    assert r.buckets.mismatched == 0, r.summary()
    assert r.identical
    statuses = {c.name: c.status for c in r.schema.columns}
    assert statuses["ts"] == "compatible"  # Hive timestamp vs Delta timestamp (UTC)
    assert statuses["c"] == statuses["vc"] == "identical"  # char / varchar read as strings


@pytest.mark.parametrize(
    "rules", [{"timestamp_precision": "s"}, {"float_tolerance": 0.01}, {"trim_strings": True}]
)
def test_hive_vs_databricks_with_rules(hive, migrated, rules) -> None:  # noqa: F811
    _, db = hive
    r = diff(f"cdh.{db}.types_t", "dbx.main.migrated.orders", key="id", rules=rules, config=_config(migrated))
    assert r.buckets.mismatched == 0, r.summary()


def test_hive_vs_databricks_where(hive, migrated) -> None:  # noqa: F811
    _, db = hive
    where = "region = 'eu' AND id > 100"
    r = diff(f"cdh.{db}.types_t", "dbx.main.migrated.orders", key="id", where=where, config=_config(migrated))
    assert r.notes == [
        "left: checksums computed by HiveServer2",
        "right: checksums computed by Databricks SQL",
    ]
    assert r.buckets.mismatched == 0 and r.counts.left == r.counts.right > 0
