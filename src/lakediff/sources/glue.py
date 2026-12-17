"""AWS Glue source: Iceberg, Delta and Hive-format tables from the Glue Data Catalog.

The table's own Glue metadata decides the reader: PyIceberg from ``metadata_location`` for
Iceberg, delta-rs at the location for Delta, and the Hive file reader (with Glue in place of the
metastore) for Parquet/ORC/text tables. One boto3 session gives the credentials for Glue and for
every data reader.
"""

from __future__ import annotations

from typing import Any

from lakediff.config import TableRef, expand_env
from lakediff.errors import SourceError
from lakediff.sources import OpenedTable
from lakediff.sources.hive import HivePartition, HiveTable, StorageFormat

_PLACEHOLDER = "__PLACEHOLDER__"


def _session(props: dict[str, Any]) -> Any:
    try:
        import boto3
    except ImportError:
        raise SourceError("Glue catalogs need boto3: pip install 'lakediff[glue]'") from None
    from botocore.exceptions import BotoCoreError

    try:
        return boto3.Session(
            profile_name=str(props["profile"]) if props.get("profile") else None,
            region_name=str(props["region"]) if props.get("region") else None,
        )
    except BotoCoreError as e:  # e.g. an unknown profile
        raise SourceError(f"cannot create an AWS session: {e}") from None


def _call(fn: Any, what: str, **kwargs: Any) -> Any:
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    try:
        return fn(**kwargs)
    except NoCredentialsError:
        raise SourceError(f"Glue {what}: no AWS credentials (set profile, or the AWS_* variables)") from None
    except ClientError as e:
        error = e.response.get("Error", {})
        code, message = error.get("Code", "?"), error.get("Message", "")
        if code == "EntityNotFoundException":
            raise SourceError(f"Glue {what} not found ({message})") from None
        if code in ("AccessDeniedException", "AccessDenied", "UnrecognizedClientException"):
            raise SourceError(f"Glue {what}: not authorized ({code}: {message})") from None
        raise SourceError(f"Glue {what}: {code}: {message}") from None
    except BotoCoreError as e:  # endpoint not reachable, no region, ...
        raise SourceError(f"Glue {what}: {e}") from None


def _storage(sd: dict[str, Any], fallback: StorageFormat | None = None) -> StorageFormat:
    serde = sd.get("SerdeInfo") or {}
    storage = StorageFormat(
        location=sd.get("Location") or "",
        input_format=sd.get("InputFormat") or "",
        serde=serde.get("SerializationLibrary") or "",
        serde_params=dict(serde.get("Parameters") or {}),
    )
    if fallback is not None and not storage.input_format and not storage.serde:
        # Partitions without a storage format use the table's, as Athena does.
        storage.input_format, storage.serde = fallback.input_format, fallback.serde
        storage.serde_params = {**fallback.serde_params, **storage.serde_params}
    return storage


class GlueMetastore:
    """The Hive Metastore interface of lakediff.sources.hive, served by Glue."""

    def __init__(self, client: Any, catalog_id: str | None = None) -> None:
        self.client = client
        self.extra = {"CatalogId": catalog_id} if catalog_id else {}
        self._tables: dict[tuple[str, str], dict[str, Any]] = {}

    def get_raw_table(self, database: str, table: str) -> dict[str, Any]:
        if (database, table) not in self._tables:
            response = _call(
                self.client.get_table,
                f"table {database}.{table}",
                DatabaseName=database,
                Name=table,
                **self.extra,
            )
            self._tables[(database, table)] = response["Table"]
        return self._tables[(database, table)]

    def get_table(self, database: str, table: str) -> HiveTable:
        t = self.get_raw_table(database, table)
        sd = t.get("StorageDescriptor") or {}
        return HiveTable(
            database=database,
            name=table,
            columns=[(c["Name"], c["Type"]) for c in sd.get("Columns") or []],
            partition_keys=[(c["Name"], c["Type"]) for c in t.get("PartitionKeys") or []],
            storage=_storage(sd),
            table_type=t.get("TableType") or "",
            parameters=dict(t.get("Parameters") or {}),
        )

    def get_partitions(self, database: str, table: str) -> list[HivePartition]:
        table_storage = self.get_table(database, table).storage
        paginator = self.client.get_paginator("get_partitions")
        pages = _call(
            lambda **kw: list(paginator.paginate(**kw)),
            f"partitions of {database}.{table}",
            DatabaseName=database,
            TableName=table,
            **self.extra,
        )
        return [
            HivePartition(
                values=list(p["Values"]), storage=_storage(p.get("StorageDescriptor") or {}, table_storage)
            )
            for page in pages
            for p in page.get("Partitions") or []
        ]


def connect_glue(props: dict[str, Any]) -> tuple[GlueMetastore, dict[str, str]]:
    """The Glue client and the storage options (credentials, region) for the data readers."""
    session = _session(props)
    if not session.region_name:
        raise SourceError("Glue needs a region: set region on the catalog, or AWS_REGION")
    client = session.client(
        "glue", endpoint_url=str(props["endpoint_url"]) if props.get("endpoint_url") else None
    )
    options = {"AWS_REGION": session.region_name}
    credentials = session.get_credentials()
    if credentials is not None:
        frozen = credentials.get_frozen_credentials()
        options.update(AWS_ACCESS_KEY_ID=frozen.access_key, AWS_SECRET_ACCESS_KEY=frozen.secret_key)
        if frozen.token:
            options["AWS_SESSION_TOKEN"] = frozen.token
    options.update({k: str(v) for k, v in (props.get("storage_options") or {}).items()})
    return GlueMetastore(client, str(props["catalog_id"]) if props.get("catalog_id") else None), options


def table_format(table: dict[str, Any]) -> str:
    """iceberg, delta, hudi or hive, from a Glue table's metadata."""
    params = {str(k).lower(): str(v).lower() for k, v in (table.get("Parameters") or {}).items()}
    sd = table.get("StorageDescriptor") or {}
    if params.get("table_type") == "iceberg":
        return "iceberg"
    if "delta" in (
        params.get("table_type"),
        params.get("spark.sql.sources.provider"),
        params.get("classification"),
    ):
        return "delta"
    input_format = str(sd.get("InputFormat") or "").lower()
    if (
        "hudi" in (params.get("spark.sql.sources.provider"), params.get("classification"))
        or "hudi" in input_format
    ):
        return "hudi"
    return "hive"


def _delta_location(table: dict[str, Any]) -> str:
    sd = table.get("StorageDescriptor") or {}
    location = str(sd.get("Location") or "")
    path = str(((sd.get("SerdeInfo") or {}).get("Parameters") or {}).get("path") or "")
    # Spark stores datasource tables with a placeholder location and the real one in `path`.
    if path and (not location or _PLACEHOLDER in location):
        return path
    return location


def _iceberg_properties(options: dict[str, str]) -> dict[str, str]:
    props = {"s3.region": options.get("AWS_REGION", "")}
    for key, prop in (
        ("AWS_ACCESS_KEY_ID", "s3.access-key-id"),
        ("AWS_SECRET_ACCESS_KEY", "s3.secret-access-key"),
        ("AWS_SESSION_TOKEN", "s3.session-token"),
        ("AWS_ENDPOINT_URL", "s3.endpoint"),
    ):
        if options.get(key):
            props[prop] = options[key]
    return {k: v for k, v in props.items() if v}


def _check_pin(ref: TableRef, fmt: str) -> None:
    if ref.pin is None:
        return
    allowed = {"iceberg": ("snapshot", "ts"), "delta": ("version", "ts")}.get(fmt, ())
    if ref.pin.kind not in allowed:
        hint = f"use {' or '.join('@' + k + '=' for k in allowed)}" if allowed else "it is not versioned"
        raise SourceError(f"{ref.raw}: @{ref.pin.kind}= does not apply to this {fmt} table; {hint}")


def open_glue(ref: TableRef) -> OpenedTable:
    props = expand_env(ref.catalog.properties)
    metastore, options = connect_glue(props)
    database, _, name = ref.identifier.partition(".")
    raw = metastore.get_raw_table(database, name)
    fmt = table_format(raw)
    _check_pin(ref, fmt)

    if fmt == "iceberg":
        from pyiceberg.table import StaticTable

        from lakediff.sources.iceberg import open_iceberg_table

        location = (raw.get("Parameters") or {}).get("metadata_location")
        if not location:
            raise SourceError(f"{ref.raw}: Glue Iceberg table without metadata_location")
        try:
            table = StaticTable.from_metadata(location, properties=_iceberg_properties(options))
        except Exception as e:
            raise SourceError(f"{ref.raw}: cannot open Iceberg metadata {location}: {e}") from e
        return open_iceberg_table(ref, table)
    if fmt == "delta":
        from lakediff.sources.delta import open_delta_location

        location = _delta_location(raw)
        if not location:
            raise SourceError(f"{ref.raw}: Glue Delta table without a location")
        return open_delta_location(ref, location, options)
    if fmt == "hudi":
        raise SourceError(f"{ref.raw}: Hudi tables are not supported")

    from lakediff.sources.hive import open_hive

    return open_hive(
        ref,
        metastore,
        storage_options=options,
        files_only="lakediff reads Glue tables from their files only (there is no HiveServer2 for Glue)",
    )
