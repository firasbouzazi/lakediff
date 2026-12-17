"""AWS Glue source against moto's Glue mock, with table data on local disk."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import boto3
import pyarrow as pa
import pytest
from deltalake import write_deltalake
from hivehelpers import FORMATS, write_file
from lakehelpers import Lake
from moto import mock_aws

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import ConfigError, SourceError
from lakediff.sources import open_table
from lakediff.sources.glue import connect_glue, table_format

ORDERS = pa.table({"order_id": pa.array([1, 2, 3, 4], pa.int64()), "amount": [10.0, 20.0, 30.0, 40.0]})


@pytest.fixture
def glue(monkeypatch: pytest.MonkeyPatch) -> Iterator:
    for var in ("AWS_PROFILE", "AWS_DEFAULT_REGION", "AWS_REGION", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        client = boto3.client("glue", region_name="eu-west-1")
        client.create_database(DatabaseInput={"Name": "sales"})
        yield client


def _config(**props) -> object:
    return parse_config(
        {
            "catalogs": {
                "aws": {"format": "glue", "region": "eu-west-1", **props},
                "ice": {"format": "iceberg", "type": "sql", "uri": "sqlite:///:memory:"},
            }
        }
    )


def _create(client, name: str, *, location: str, params: dict, columns=(), partition_keys=(), **sd) -> None:
    client.create_table(
        DatabaseName="sales",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": params,
            "PartitionKeys": [{"Name": n, "Type": t} for n, t in partition_keys],
            "StorageDescriptor": {
                "Columns": [{"Name": n, "Type": t} for n, t in columns],
                "Location": location,
                **sd,
            },
        },
    )


def _hive_sd(fmt: str) -> dict:
    input_format, serde = FORMATS[fmt]
    return {"InputFormat": input_format, "SerdeInfo": {"SerializationLibrary": serde}}


# --- Iceberg ------------------------------------------------------------------------------


def test_iceberg_table_through_glue(glue, tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    ice_ref, table = lake.iceberg("orders", ORDERS)
    _create(
        glue,
        "orders",
        location=str(lake.warehouse),
        params={"table_type": "ICEBERG", "metadata_location": table.metadata_location},
    )
    config = parse_config(
        {
            "catalogs": {
                "aws": {"format": "glue", "region": "eu-west-1"},
                "ice": {"format": "iceberg", **lake.catalog_props},
            }
        }
    )
    r = diff("aws.sales.orders", ice_ref, key="order_id", config=config)
    assert r.identical and r.counts.left == 4

    snapshot = table.current_snapshot().snapshot_id
    table.append(pa.table({"order_id": pa.array([5], pa.int64()), "amount": [50.0]}))
    # Glue still points at the old metadata file: a pin on its snapshot reads the same rows.
    opened = open_table(parse_table_ref(f"aws.sales.orders@snapshot={snapshot}", config))
    assert opened.read().read_all().num_rows == 4

    with pytest.raises(SourceError, match="@version= does not apply to this iceberg table; use @snapshot="):
        open_table(parse_table_ref("aws.sales.orders@version=1", config))


def test_iceberg_table_written_by_pyiceberg_glue_catalog(glue, tmp_path: Path) -> None:
    """The table parameters are the ones a real Glue writer (PyIceberg) sets."""
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("writer", type="glue", **{"glue.region": "eu-west-1"})
    table = catalog.create_table("sales.orders", schema=ORDERS.schema, location=f"file://{tmp_path}/orders")
    table.append(ORDERS)
    table.append(ORDERS.slice(0, 1))
    assert (
        glue.get_table(DatabaseName="sales", Name="orders")["Table"]["Parameters"]["table_type"] == "ICEBERG"
    )

    first = table.history()[0].snapshot_id
    assert open_table(parse_table_ref("aws.sales.orders", _config())).read().read_all().num_rows == 5
    pinned = open_table(parse_table_ref(f"aws.sales.orders@snapshot={first}", _config()))
    assert pinned.read().read_all().num_rows == 4


def test_iceberg_where_is_pushed_down(glue, tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    _, table = lake.iceberg("orders", ORDERS)
    _create(
        glue,
        "orders",
        location=str(lake.warehouse),
        params={"table_type": "iceberg", "metadata_location": table.metadata_location},
    )
    opened = open_table(parse_table_ref("aws.sales.orders", _config()))
    assert opened.read(where="order_id >= 3").read_all().num_rows == 2
    assert opened.scan_notes and opened.scan_notes[0].startswith("where pushed to the Iceberg scan")


def test_iceberg_without_metadata_location(glue) -> None:
    _create(glue, "orders", location="s3://b/orders", params={"table_type": "ICEBERG"})
    with pytest.raises(SourceError, match="without metadata_location"):
        open_table(parse_table_ref("aws.sales.orders", _config()))


# --- Delta --------------------------------------------------------------------------------


def test_delta_table_through_glue(glue, tmp_path: Path) -> None:
    path = tmp_path / "orders"
    write_deltalake(str(path), ORDERS)
    write_deltalake(str(path), ORDERS.slice(0, 1), mode="append")
    _create(glue, "orders", location=str(path), params={"table_type": "DELTA"})

    opened = open_table(parse_table_ref("aws.sales.orders", _config()))
    assert opened.read().read_all().num_rows == 5
    assert (
        open_table(parse_table_ref("aws.sales.orders@version=0", _config())).read().read_all().num_rows == 4
    )

    other = tmp_path / "copy"
    write_deltalake(str(other), ORDERS)
    r = diff("aws.sales.orders@version=0", f"delta:{other}", key="order_id", config=_config())
    assert r.identical

    with pytest.raises(SourceError, match="@snapshot= does not apply to this delta table; use @version="):
        open_table(parse_table_ref("aws.sales.orders@snapshot=1", _config()))


def test_spark_delta_table_uses_the_serde_path(glue, tmp_path: Path) -> None:
    """Spark registers Delta tables with a placeholder location and the real one in `path`."""
    path = tmp_path / "orders"
    write_deltalake(str(path), ORDERS)
    _create(
        glue,
        "orders",
        location="s3://bucket/orders-__PLACEHOLDER__",
        params={"spark.sql.sources.provider": "delta"},
        SerdeInfo={"Parameters": {"path": str(path)}},
    )
    assert open_table(parse_table_ref("aws.sales.orders", _config())).read().read_all().num_rows == 4


@pytest.mark.parametrize(
    ("params", "input_format", "expected"),
    [
        ({"table_type": "ICEBERG"}, "", "iceberg"),
        ({"table_type": "DELTA"}, "", "delta"),
        ({"spark.sql.sources.provider": "delta"}, "", "delta"),
        ({"classification": "delta"}, "", "delta"),
        ({"classification": "hudi"}, "", "hudi"),
        ({}, "org.apache.hudi.hadoop.HoodieParquetInputFormat", "hudi"),
        ({"classification": "parquet"}, FORMATS["parquet"][0], "hive"),
        ({}, "", "hive"),
    ],
)
def test_table_format(params: dict, input_format: str, expected: str) -> None:
    table = {"Parameters": params, "StorageDescriptor": {"InputFormat": input_format}}
    assert table_format(table) == expected


# --- Hive-format --------------------------------------------------------------------------


def _partitioned_parquet(glue, root: Path) -> None:
    columns = [("order_id", "bigint"), ("amount", "double")]
    _create(
        glue,
        "orders",
        location=f"file:{root}",
        params={"classification": "parquet"},
        columns=columns,
        partition_keys=[("region", "string")],
        **_hive_sd("parquet"),
    )
    for region, rows in (("eu", ORDERS.slice(0, 2)), ("us", ORDERS.slice(2, 2))):
        write_file(root / f"region={region}", "part-0.parquet", rows, "parquet")
        # Like Athena and crawlers often do: no storage format on the partition.
        glue.create_partition(
            DatabaseName="sales",
            TableName="orders",
            PartitionInput={
                "Values": [region],
                "StorageDescriptor": {"Location": f"file:{root}/region={region}"},
            },
        )


def test_hive_format_table_through_glue(glue, tmp_path: Path) -> None:
    _partitioned_parquet(glue, tmp_path / "orders")
    opened = open_table(parse_table_ref("aws.sales.orders", _config()))
    data = opened.read().read_all()
    assert data.num_rows == 4
    assert sorted(data.column("region").to_pylist()) == ["eu", "eu", "us", "us"]

    pruned = opened.read(where="region = 'eu'").read_all()
    assert pruned.num_rows == 2
    assert opened.scan_notes == ["read 1 of 2 partitions (where)"]

    other = tmp_path / "copy"
    write_deltalake(str(other), data)
    assert diff("aws.sales.orders", f"delta:{other}", key="order_id", config=_config()).identical


def test_text_table_through_glue(glue, tmp_path: Path) -> None:
    root = tmp_path / "orders"
    write_file(root, "000000_0", ORDERS, "text", delim=",")
    _create(
        glue,
        "orders",
        location=f"file:{root}",
        params={},
        columns=[("order_id", "bigint"), ("amount", "double")],
        InputFormat=FORMATS["text"][0],
        SerdeInfo={"SerializationLibrary": FORMATS["text"][1], "Parameters": {"field.delim": ","}},
    )
    assert open_table(parse_table_ref("aws.sales.orders", _config())).read().read_all().equals(ORDERS)


def test_hive_format_glue_table_is_not_versioned(glue, tmp_path: Path) -> None:
    _partitioned_parquet(glue, tmp_path / "orders")
    with pytest.raises(SourceError, match="this hive table; it is not versioned"):
        open_table(parse_table_ref("aws.sales.orders@ts=2024-01-01T00:00:00", _config()))


def test_unreadable_glue_tables_have_no_hiveserver2_fallback(glue, tmp_path: Path) -> None:
    _create(
        glue,
        "orders_avro",
        location=f"file:{tmp_path}",
        params={},
        columns=[("order_id", "bigint")],
        **_hive_sd("avro"),
    )
    with pytest.raises(SourceError, match="no HiveServer2 for Glue") as e:
        open_table(parse_table_ref("aws.sales.orders_avro", _config()))
    assert "avro" in str(e.value).lower()


def test_hudi_is_rejected(glue) -> None:
    _create(glue, "orders", location="s3://b/orders", params={"classification": "hudi"})
    with pytest.raises(SourceError, match="Hudi tables are not supported"):
        open_table(parse_table_ref("aws.sales.orders", _config()))


# --- connection and errors ----------------------------------------------------------------


def test_missing_table(glue) -> None:
    with pytest.raises(SourceError, match=r"Glue table sales\.nope not found"):
        open_table(parse_table_ref("aws.sales.nope", _config()))


def test_missing_database(glue) -> None:
    with pytest.raises(SourceError, match=r"Glue table other\.t not found"):
        open_table(parse_table_ref("aws.other.t", _config()))


def test_region_is_required(glue) -> None:
    config = parse_config({"catalogs": {"aws": {"format": "glue"}}})
    with pytest.raises(SourceError, match="Glue needs a region"):
        open_table(parse_table_ref("aws.sales.orders", config))


def test_unknown_profile(glue) -> None:
    with pytest.raises(SourceError, match="cannot create an AWS session"):
        open_table(parse_table_ref("aws.sales.orders", _config(profile="no-such-profile")))


def test_storage_options_come_from_the_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """Credentials resolved once from the boto3 session; storage_options win (no AWS call is made)."""
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "session-token")
    _, options = connect_glue(
        {"region": "eu-west-1", "storage_options": {"AWS_ENDPOINT_URL": "http://localhost:9000"}}
    )
    assert options == {
        "AWS_REGION": "eu-west-1",
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_SESSION_TOKEN": "session-token",
        "AWS_ENDPOINT_URL": "http://localhost:9000",
    }


def test_catalog_id_is_sent(glue) -> None:
    metastore, _ = connect_glue({"region": "eu-west-1", "catalog_id": "123456789012"})
    calls = []
    metastore.client.meta.events.register(
        "provide-client-params.glue.GetTable", lambda params, **_: calls.append(dict(params))
    )
    with pytest.raises(SourceError, match="not found"):
        metastore.get_raw_table("sales", "orders")
    assert calls == [{"DatabaseName": "sales", "Name": "orders", "CatalogId": "123456789012"}]


@pytest.mark.parametrize(
    ("props", "message"),
    [
        ({"uri": "x"}, "unknown Glue setting"),
        ({"storage_options": "x"}, "storage_options"),
        ({"storage_options": {"AWS_SECRET_ACCESS_KEY": "literal"}}, "looks like a secret"),
    ],
)
def test_config_errors(props: dict, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": {"aws": {"format": "glue", "region": "eu-west-1", **props}}})


def test_reference_needs_database_and_table() -> None:
    with pytest.raises(ConfigError, match=r"expected aws\.<database>\.<table>"):
        parse_table_ref("aws.sales.orders.extra", _config())
