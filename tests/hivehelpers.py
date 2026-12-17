"""Write Hive-style table files on local disk and describe them with an in-memory metastore."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.orc as paorc
import pyarrow.parquet as pq

from lakediff.errors import SourceError
from lakediff.sources.hive import HivePartition, HiveTable, StorageFormat

FORMATS = {
    "parquet": (
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
    ),
    "orc": ("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat", "org.apache.hadoop.hive.ql.io.orc.OrcSerde"),
    "text": (
        "org.apache.hadoop.mapred.TextInputFormat",
        "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
    ),
    "avro": (
        "org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat",
        "org.apache.hadoop.hive.serde2.avro.AvroSerDe",
    ),
}


def storage(location: Path | str, fmt: str, **serde_params: str) -> StorageFormat:
    input_format, serde = FORMATS[fmt]
    loc = location if isinstance(location, str) else f"file:{location}"
    return StorageFormat(location=loc, input_format=input_format, serde=serde, serde_params=serde_params)


def write_file(directory: Path, name: str, table: pa.Table, fmt: str, delim: str = "\x01") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    if fmt == "parquet":
        pq.write_table(table, path)
    elif fmt == "orc":
        paorc.write_table(table, path)
    elif fmt == "text":
        lines = []
        for row in table.to_pylist():
            lines.append(delim.join("\\N" if v is None else str(v) for v in row.values()))
        path.write_text("\n".join(lines) + "\n")
    return path


class MemoryMetastore:
    def __init__(self) -> None:
        self.tables: dict[tuple[str, str], HiveTable] = {}
        self.partitions: dict[tuple[str, str], list[HivePartition]] = {}

    def add(self, table: HiveTable, partitions: list[HivePartition] | None = None) -> None:
        self.tables[(table.database, table.name)] = table
        self.partitions[(table.database, table.name)] = partitions or []

    def get_table(self, database: str, table: str) -> HiveTable:
        if (database, table) not in self.tables:
            raise SourceError(f"Hive table {database}.{table} not found")
        return self.tables[(database, table)]

    def get_partitions(self, database: str, table: str) -> list[HivePartition]:
        return self.partitions[(database, table)]
