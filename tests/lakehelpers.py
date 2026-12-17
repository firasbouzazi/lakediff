"""Test-only helpers that build small Iceberg and Delta tables on local disk.

PyIceberg cannot write delete files and delta-rs cannot write deletion vectors, so the two
helpers below write them by hand. Both are verified against the libraries' own readers in
tests/test_sources.py.
"""

from __future__ import annotations

import json
import os
import struct
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
)
from pyiceberg.table import Table
from pyiceberg.typedef import Record

from lakediff.config import Config, parse_config


class Lake:
    """A local Iceberg SQL catalog plus a directory for Delta tables."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.warehouse = root / "warehouse"
        self.warehouse.mkdir()
        self.catalog_props = {
            "type": "sql",
            "uri": f"sqlite:///{root / 'catalog.db'}",
            "warehouse": f"file://{self.warehouse}",
        }
        self.catalog = SqlCatalog("ice", **self.catalog_props)
        self.catalog.create_namespace("sales")

    @property
    def config(self) -> Config:
        return parse_config({"catalogs": {"ice": {"format": "iceberg", **self.catalog_props}}})

    def iceberg(self, name: str, data: pa.Table) -> tuple[str, Table]:
        table = self.catalog.create_table(f"sales.{name}", schema=data.schema)
        table.append(data)
        return f"ice.sales.{name}", table

    def delta(self, name: str, data: pa.Table) -> tuple[str, Path]:
        path = self.root / "delta" / name
        write_deltalake(str(path), data)
        return f"delta:{path}", path


# --- Iceberg position deletes ----------------------------------------------------------


class _DeleteManifestWriter(ManifestWriterV2):
    def content(self) -> ManifestContent:
        return ManifestContent.DELETES

    @property
    def _meta(self) -> dict[str, str]:
        return {**super()._meta, "content": "deletes"}


def add_iceberg_position_deletes(table: Table, positions: list[int]) -> None:
    """Commit a position delete file deleting ``positions`` of the table's single data file."""
    (task,) = list(table.scan().plan_files())
    data_path = task.file.file_path
    path = f"{table.location()}/data/pos-deletes-{uuid.uuid4()}.parquet"
    local = path.removeprefix("file://")
    deletes = pa.table(
        {
            "file_path": pa.array([data_path] * len(positions), pa.string()),
            "pos": pa.array(sorted(positions), pa.int64()),
        }
    )
    pq.write_table(deletes, local)
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=deletes.num_rows,
        file_size_in_bytes=os.path.getsize(local),
    )
    delete_file.spec_id = table.spec().spec_id

    with table.transaction() as tx:
        producer = tx.update_snapshot().fast_append()
        write_data_manifests = producer._manifests

        def manifests():  # type: ignore[no-untyped-def]
            writer = _DeleteManifestWriter(
                spec=tx.table_metadata.spec(),
                schema=tx.table_metadata.schema(),
                output_file=producer.new_manifest_output(),
                snapshot_id=producer._snapshot_id,
                avro_compression="zstandard",
            )
            with writer:
                writer.add(
                    ManifestEntry.from_args(
                        status=ManifestEntryStatus.ADDED,
                        snapshot_id=producer._snapshot_id,
                        sequence_number=None,
                        file_sequence_number=None,
                        data_file=delete_file,
                    )
                )
            return [*write_data_manifests(), writer.to_manifest_file()]

        producer._manifests = manifests  # type: ignore[method-assign]
        producer.commit()


# --- Delta deletion vectors ------------------------------------------------------------

_Z85 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"


def _z85(data: bytes) -> str:
    data += b"\x00" * (-len(data) % 4)
    out = []
    for i in range(0, len(data), 4):
        (v,) = struct.unpack(">I", data[i : i + 4])
        out.append("".join(_Z85[(v // 85**k) % 85] for k in range(4, -1, -1)))
    return "".join(out)


def _portable_roaring32(values: list[int]) -> bytes:
    """Portable RoaringBitmap serialization using array containers only (< 4096 per chunk)."""
    chunks: dict[int, list[int]] = {}
    for v in sorted(set(values)):
        chunks.setdefault(v >> 16, []).append(v & 0xFFFF)
    keys = sorted(chunks)
    header = struct.pack("<II", 12346, len(keys))
    for k in keys:
        header += struct.pack("<HH", k, len(chunks[k]) - 1)
    offset = len(header) + 4 * len(keys)
    offsets, body = b"", b""
    for k in keys:
        offsets += struct.pack("<I", offset + len(body))
        body += struct.pack(f"<{len(chunks[k])}H", *chunks[k])
    return header + offsets + body


def add_delta_deletion_vector(path: Path, positions: list[int]) -> None:
    """Commit an inline deletion vector deleting ``positions`` of the table's single file."""
    dt = DeltaTable(str(path))
    version = dt.version()
    log = path / "_delta_log"
    actions = [json.loads(line) for v in range(version + 1) for line in (log / f"{v:020d}.json").open()]
    adds = {a["add"]["path"]: a["add"] for a in actions if "add" in a}
    for a in actions:
        if "remove" in a:
            adds.pop(a["remove"]["path"], None)
    (add,) = adds.values()
    metadata = next(a["metaData"] for a in reversed(actions) if "metaData" in a)
    metadata["configuration"]["delta.enableDeletionVectors"] = "true"

    # 64-bit RoaringBitmapArray: magic, number of 32-bit bitmaps, then (high key, bitmap).
    raw = struct.pack("<Iq", 1681511377, 1) + struct.pack("<I", 0) + _portable_roaring32(positions)
    dv = {
        "storageType": "i",
        "pathOrInlineDv": _z85(raw),
        "sizeInBytes": len(raw),
        "cardinality": len(set(positions)),
    }
    now = int(time.time() * 1000)
    commit = [
        {
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["deletionVectors"],
                "writerFeatures": ["deletionVectors"],
            }
        },
        {"metaData": metadata},
        {
            "remove": {
                "path": add["path"],
                "deletionTimestamp": now,
                "dataChange": True,
                "extendedFileMetadata": True,
                "partitionValues": add.get("partitionValues", {}),
                "size": add["size"],
            }
        },
        {"add": {**add, "deletionVector": dv, "modificationTime": now, "dataChange": True}},
        {"commitInfo": {"timestamp": now, "operation": "DELETE"}},
    ]
    (log / f"{version + 1:020d}.json").write_text("\n".join(json.dumps(a) for a in commit) + "\n")
