"""Integration tests against a real Hive Metastore.

Run with a metastore whose container sees LAKEDIFF_HMS_WAREHOUSE at the same path, started
with tests/docker-compose.hive.yml:

    LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HMS_WAREHOUSE=/tmp/lakediff-hms \\
        pytest tests/test_hive_metastore.py
"""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
from hivehelpers import FORMATS, write_file

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table
from lakediff.sources.hive import ThriftMetastore

HMS_URI = os.environ.get("LAKEDIFF_HMS_URI")
WAREHOUSE = Path(os.environ.get("LAKEDIFF_HMS_WAREHOUSE", "/tmp/lakediff-hms"))

pytestmark = pytest.mark.skipif(not HMS_URI, reason="set LAKEDIFF_HMS_URI to run against a real metastore")


@pytest.fixture(scope="module")
def hms():
    """A raw Thrift client for setting up tables, plus a fresh database."""
    from hive_metastore.ttypes import Database

    ms = ThriftMetastore(HMS_URI)
    for _ in range(60):  # the metastore may still be initializing its schema
        try:
            ms._call("get_all_databases")
            break
        except Exception:
            time.sleep(2)
    db = f"lakediff_{uuid.uuid4().hex[:8]}"
    root = WAREHOUSE / db
    root.mkdir(parents=True)
    os.chmod(root, 0o777)
    ms._call(
        "create_database",
        Database(name=db, locationUri=f"file:{root}", managedLocationUri=f"file:{root}/managed"),
    )
    yield ms, db, root
    ms._call("drop_database", db, False, True)


def _sd(location: Path, fmt: str, columns):
    from hive_metastore.ttypes import FieldSchema, SerDeInfo, StorageDescriptor

    input_format, serde = FORMATS[fmt]
    return StorageDescriptor(
        cols=[FieldSchema(n, t) for n, t in columns],
        location=f"file:{location}",
        inputFormat=input_format,
        outputFormat=input_format.replace("Input", "Output"),
        serdeInfo=SerDeInfo(serializationLib=serde, parameters={}),
    )


def _create(ms, db, name, sd, partition_keys=(), params=None, table_type="EXTERNAL_TABLE"):
    from hive_metastore.ttypes import CreateTableRequest, FieldSchema, Table

    external = {"EXTERNAL": "TRUE"} if table_type == "EXTERNAL_TABLE" else {}
    table = Table(
        tableName=name,
        dbName=db,
        sd=sd,
        partitionKeys=[FieldSchema(n, t) for n, t in partition_keys],
        tableType=table_type,
        parameters={**external, **(params or {})},
    )
    # Hive 4 only creates ACID tables for clients that declare these capabilities.
    capabilities = [
        "HIVEFULLACIDWRITE",
        "HIVEFULLACIDREAD",
        "HIVEMANAGEDINSERTWRITE",
        "HIVEMANAGEDINSERTREAD",
    ]
    request = CreateTableRequest(
        table=table, processorCapabilities=capabilities, processorIdentifier="lakediff"
    )
    ms._call("create_table_req", request)


def _config():
    return parse_config({"catalogs": {"hms": {"format": "hive", "uri": HMS_URI}}})


ORDERS = pa.table(
    {"order_id": pa.array(range(1, 21), pa.int64()), "amount": [float(i) for i in range(1, 21)]}
)
COLUMNS = [("order_id", "bigint"), ("amount", "double")]


def test_partitioned_table_vs_delta(hms, lake):
    from hive_metastore.ttypes import Partition

    ms, db, root = hms
    loc = root / "orders"
    write_file(loc / "dt=2024-01-01", "000000_0", ORDERS.slice(0, 10), "parquet")
    custom = root / "custom_location"
    write_file(custom, "000000_0", ORDERS.slice(10, 10), "orc")
    _create(ms, db, "orders", _sd(loc, "parquet", COLUMNS), [("dt", "date")])
    for value, sd in [
        ("2024-01-01", _sd(loc / "dt=2024-01-01", "parquet", COLUMNS)),
        ("2024-01-02", _sd(custom, "orc", COLUMNS)),
    ]:
        ms._call("add_partition", Partition(values=[value], dbName=db, tableName="orders", sd=sd))

    t = open_table(parse_table_ref(f"hms.{db}.orders", _config())).read().read_all()
    assert t.num_rows == 20
    assert t.schema.field("dt").type == pa.date32()

    expected = ORDERS.append_column(
        "dt", pa.array(["2024-01-01"] * 10 + ["2024-01-02"] * 10).cast(pa.date32())
    )
    right, _ = lake.delta("orders", expected)
    assert diff(f"hms.{db}.orders", right, key="order_id", config=_config()).identical

    changed, _ = lake.delta("changed", expected.slice(0, 19))
    r = diff(f"hms.{db}.orders", changed, key="order_id", config=_config())
    assert r.only_left == 1


def test_text_table(hms):
    ms, db, root = hms
    loc = root / "text_t"
    write_file(loc, "000000_0", ORDERS, "text")
    _create(ms, db, "text_t", _sd(loc, "text", COLUMNS))
    t = open_table(parse_table_ref(f"hms.{db}.text_t", _config())).read().read_all()
    assert sorted(t["order_id"].to_pylist()) == list(range(1, 21))


@pytest.mark.parametrize(
    ("name", "params", "message"),
    [
        ("acid", {"transactional": "true"}, r"transactional \(ACID\).*configure hiveserver2"),
        (
            "insert_only",
            {"transactional": "true", "transactional_properties": "insert_only"},
            "insert-only.*configure hiveserver2",
        ),
    ],
)
def test_transactional_tables_need_hiveserver2(hms, name, params, message):
    ms, db, root = hms
    location = root / "managed" / name  # managed tables must live under the managed location
    _create(ms, db, name, _sd(location, "orc", COLUMNS), params=params, table_type="MANAGED_TABLE")
    with pytest.raises(SourceError, match=message):
        open_table(parse_table_ref(f"hms.{db}.{name}", _config()))


def test_metastore_errors_become_source_errors(hms):
    from hive_metastore.ttypes import Database

    ms, db, _ = hms
    with pytest.raises(SourceError, match="Hive Metastore error in create_database"):
        ms._call("create_database", Database(name=db))  # already exists


def test_missing_table(hms):
    _, db, _ = hms
    with pytest.raises(SourceError, match="not found"):
        open_table(parse_table_ref(f"hms.{db}.nope", _config()))
