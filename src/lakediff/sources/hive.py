"""Hive source: tables registered in a Hive Metastore, read from their files or HiveServer2.

The metastore schema is authoritative. Parquet, ORC and text tables are read from their files:
each partition from its own location, with its partition values added as typed columns.
Transactional (ACID) tables, views and other formats are read through HiveServer2: the files of
an ACID table cannot be read correctly without the metastore's transaction state.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.orc as paorc
import pyarrow.parquet as pq

from lakediff.config import TableRef, expand_env
from lakediff.errors import SourceError
from lakediff.sources import OpenedTable, normalize_schema
from lakediff.sources.hiveserver2 import DEFAULT_PARTITION, partition_predicate, read_hiveserver2
from lakediff.sources.hivevalues import cast_strings
from lakediff.sources.pruning import has_partition_terms, select_partitions

_POSITIONAL_ORC = re.compile(r"^_col\d+$")


# --- Metastore model ----------------------------------------------------------------------


@dataclass
class StorageFormat:
    location: str
    input_format: str
    serde: str
    serde_params: dict[str, str] = field(default_factory=dict)


@dataclass
class HiveTable:
    database: str
    name: str
    columns: list[tuple[str, str]]  # (name, hive type) of data columns
    partition_keys: list[tuple[str, str]]
    storage: StorageFormat
    table_type: str = "EXTERNAL_TABLE"
    parameters: dict[str, str] = field(default_factory=dict)


@dataclass
class HivePartition:
    values: list[str]
    storage: StorageFormat


class Metastore(Protocol):
    def get_table(self, database: str, table: str) -> HiveTable: ...

    def get_partitions(self, database: str, table: str) -> list[HivePartition]: ...


def _storage(sd: Any) -> StorageFormat:
    serde = sd.serdeInfo
    return StorageFormat(
        location=sd.location or "",
        input_format=sd.inputFormat or "",
        serde=(serde.serializationLib if serde else "") or "",
        serde_params=dict((serde.parameters if serde else None) or {}),
    )


class _NotFoundError(SourceError):
    pass


class ThriftMetastore:
    """Minimal HMS client over Thrift; works with Hive 2.3, 3.x (Cloudera CDP) and 4."""

    def __init__(self, uri: str, kerberos: bool = False, kerberos_service_name: str = "hive") -> None:
        parts = urlparse(uri)
        if parts.scheme != "thrift" or not parts.hostname:
            raise SourceError(f"invalid metastore uri {uri!r}, expected thrift://host:port")
        self.host, self.port = parts.hostname, parts.port or 9083
        self.kerberos, self.service = kerberos, kerberos_service_name

    def _call(self, fn: str, *args: Any) -> Any:
        from hive_metastore.ThriftHiveMetastore import Client
        from hive_metastore.ttypes import NoSuchObjectException
        from thrift.protocol import TBinaryProtocol
        from thrift.Thrift import TException
        from thrift.transport import TSocket, TTransport

        socket = TSocket.TSocket(self.host, self.port)
        if self.kerberos:
            transport = TTransport.TSaslClientTransport(socket, host=self.host, service=self.service)
        else:
            transport = TTransport.TBufferedTransport(socket)
        try:
            transport.open()
        except Exception as e:
            raise SourceError(f"cannot connect to Hive Metastore {self.host}:{self.port}: {e}") from e
        try:
            return getattr(Client(TBinaryProtocol.TBinaryProtocol(transport)), fn)(*args)
        except NoSuchObjectException as e:
            raise _NotFoundError(str(e.message)) from None
        except TException as e:
            # Thrift exceptions are immutable; re-raise as our own so tracebacks work everywhere.
            raise SourceError(f"Hive Metastore error in {fn}: {getattr(e, 'message', None) or e}") from None
        finally:
            transport.close()

    def get_table(self, database: str, table: str) -> HiveTable:
        from hive_metastore.ttypes import ClientCapabilities, ClientCapability, GetTableRequest

        # Without this, Hive 3+ refuses to describe insert-only tables. lakediff never reads the
        # files of transactional tables itself: they are always read through HiveServer2.
        request = GetTableRequest(
            dbName=database,
            tblName=table,
            capabilities=ClientCapabilities(values=[ClientCapability.INSERT_ONLY_TABLES]),
        )
        try:
            t = self._call("get_table_req", request).table
        except _NotFoundError:
            raise SourceError(f"Hive table {database}.{table} not found") from None
        return HiveTable(
            database=database,
            name=table,
            columns=[(c.name, c.type) for c in t.sd.cols or []],
            partition_keys=[(c.name, c.type) for c in t.partitionKeys or []],
            storage=_storage(t.sd),
            table_type=t.tableType or "",
            parameters=dict(t.parameters or {}),
        )

    def get_partitions(self, database: str, table: str) -> list[HivePartition]:
        parts = self._call("get_partitions", database, table, -1)
        return [HivePartition(values=list(p.values), storage=_storage(p.sd)) for p in parts]


def connect_metastore(properties: dict[str, Any]) -> Metastore:
    """Create the metastore client for a catalog (tests replace this with an in-memory one)."""
    return ThriftMetastore(
        str(properties["uri"]),
        kerberos=str(properties.get("kerberos", "false")).lower() == "true",
        kerberos_service_name=str(properties.get("kerberos_service_name", "hive")),
    )


# --- Hive types -----------------------------------------------------------------------------

_PRIMITIVES = {
    "tinyint": pa.int8(),
    "smallint": pa.int16(),
    "int": pa.int32(),
    "integer": pa.int32(),
    "bigint": pa.int64(),
    "boolean": pa.bool_(),
    "float": pa.float32(),
    "double": pa.float64(),
    "double precision": pa.float64(),
    "string": pa.string(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("us"),
    "binary": pa.binary(),
}


class _TypeParser:
    def __init__(self, text: str) -> None:
        self.text, self.pos = text, 0

    def _peek(self) -> str:
        return self.text[self.pos] if self.pos < len(self.text) else ""

    def _expect(self, ch: str) -> None:
        self._skip()
        if self._peek() != ch:
            raise ValueError(f"expected {ch!r} at position {self.pos}")
        self.pos += 1

    def _skip(self) -> None:
        while self._peek().isspace():
            self.pos += 1

    def _word(self) -> str:
        self._skip()
        m = re.compile(r"[A-Za-z_][A-Za-z0-9_ ]*?(?=[<>(),:]|$)").match(self.text, self.pos)
        if not m:
            raise ValueError(f"expected a type name at position {self.pos}")
        self.pos = m.end()
        return m.group(0).strip().lower()

    def _number(self) -> int:
        self._skip()
        m = re.compile(r"\d+").match(self.text, self.pos)
        if not m:
            raise ValueError(f"expected a number at position {self.pos}")
        self.pos = m.end()
        return int(m.group(0))

    def parse(self) -> pa.DataType:
        name = self._word()
        if name == "array":
            self._expect("<")
            item = self.parse()
            self._expect(">")
            return pa.list_(item)
        if name == "map":
            self._expect("<")
            key = self.parse()
            self._expect(",")
            value = self.parse()
            self._expect(">")
            return pa.map_(key, value)
        if name == "struct":
            self._expect("<")
            fields = []
            while True:
                fname = self._word()
                self._expect(":")
                fields.append(pa.field(fname, self.parse()))
                self._skip()
                if self._peek() == ">":
                    self.pos += 1
                    return pa.struct(fields)
                self._expect(",")
        if name == "decimal":
            self._skip()
            if self._peek() != "(":
                return pa.decimal128(10, 0)  # Hive's default for a bare DECIMAL
            self._expect("(")
            precision = self._number()
            scale = 0
            self._skip()
            if self._peek() == ",":
                self.pos += 1
                scale = self._number()
            self._expect(")")
            return pa.decimal128(precision, scale)
        if name in ("varchar", "char"):
            self._expect("(")
            self._number()
            self._expect(")")
            return pa.string()
        if name in _PRIMITIVES:
            return _PRIMITIVES[name]
        raise ValueError(f"unsupported Hive type {name!r}")


def parse_hive_type(text: str) -> pa.DataType:
    """Convert a Hive type string (as stored in the metastore) to an Arrow type."""
    parser = _TypeParser(text)
    try:
        result = parser.parse()
        parser._skip()
        if parser.pos != len(text):
            raise ValueError(f"unexpected {text[parser.pos :]!r}")
    except ValueError as e:
        raise SourceError(f"cannot map Hive type {text!r}: {e}") from None
    return result


def _is_char(hive_type: str) -> bool:
    return hive_type.strip().lower().startswith("char")


# --- File access ----------------------------------------------------------------------------


def resolve_filesystem(location: str, storage_options: dict[str, str]) -> tuple[pafs.FileSystem, str]:
    """Map a Hive location (file:/x, s3a://b/k, hdfs://nn/p, ...) to a pyarrow filesystem + path."""
    parts = urlparse(location)
    scheme = parts.scheme.lower()
    if scheme in ("", "file"):
        return pafs.LocalFileSystem(), parts.path or location
    if scheme in ("s3", "s3a", "s3n"):
        endpoint = storage_options.get("AWS_ENDPOINT_URL")
        kwargs: dict[str, Any] = {"region": storage_options.get("AWS_REGION") or None}
        if storage_options.get("AWS_ACCESS_KEY_ID") and storage_options.get("AWS_SECRET_ACCESS_KEY"):
            kwargs.update(
                access_key=storage_options["AWS_ACCESS_KEY_ID"],
                secret_key=storage_options["AWS_SECRET_ACCESS_KEY"],
                session_token=storage_options.get("AWS_SESSION_TOKEN") or None,
            )
        if endpoint:
            ep = urlparse(endpoint)
            kwargs.update(endpoint_override=ep.netloc or endpoint, scheme=ep.scheme or "https")
        return pafs.S3FileSystem(**kwargs), f"{parts.netloc}{parts.path}"
    try:
        return pafs.FileSystem.from_uri(location)
    except Exception as e:
        raise SourceError(f"cannot access {location}: {e}") from e


def list_data_files(fs: pafs.FileSystem, path: str) -> list[str]:
    """Data files under a location, recursively, ignoring hidden and bookkeeping entries."""
    try:
        infos = fs.get_file_info(pafs.FileSelector(path, recursive=True, allow_not_found=True))
    except Exception as e:
        raise SourceError(f"cannot list {path}: {e}") from e
    root = path.rstrip("/")
    files = []
    for info in infos:
        if info.type != pafs.FileType.File:
            continue
        relative = info.path[len(root) :].lstrip("/")
        if any(part.startswith((".", "_")) for part in relative.split("/")):
            continue
        files.append(info.path)
    return sorted(files)


def detect_format(storage: StorageFormat) -> str:
    fmt, serde = storage.input_format.lower(), storage.serde.lower()
    if "parquet" in fmt or "parquet" in serde:
        return "parquet"
    if "orc" in fmt or "orc" in serde:
        return "orc"
    if fmt.endswith("textinputformat") and serde.endswith("lazysimpleserde"):
        return "text"
    raise SourceError(
        f"unsupported Hive storage (input format {storage.input_format or '?'}, "
        f"serde {storage.serde or '?'}); supported: Parquet, ORC, text with LazySimpleSerDe"
    )


# --- Reading --------------------------------------------------------------------------------


def _conform(table: pa.Table, schema: pa.Schema, char_columns: set[str], path: str) -> pa.Table:
    """Select ``schema``'s columns from a file's table (case-insensitive) and cast them."""
    names = table.column_names
    if names and all(_POSITIONAL_ORC.match(n) for n in names):  # old Hive ORC: _col0, _col1, ...
        by_lower = dict(zip((f.name.lower() for f in schema), names, strict=False))
    else:
        by_lower = {n.lower(): n for n in names}
    arrays = []
    for f in schema:
        source = by_lower.get(f.name.lower())
        if source is None:  # column added after this file was written
            arrays.append(pa.nulls(table.num_rows, f.type))
            continue
        column = table[source]
        try:
            column = column.cast(f.type, safe=not pa.types.is_timestamp(f.type))
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
            raise SourceError(
                f"{path}: column {f.name} ({column.type}) cannot be read as {f.type}: {e}"
            ) from e
        if f.name in char_columns:
            column = pc.utf8_rtrim(column, " ")
        arrays.append(column)
    return pa.Table.from_arrays(arrays, schema=schema)


def _read_columnar(fs: pafs.FileSystem, path: str, fmt: str) -> pa.Table:
    try:
        if fmt == "parquet":
            return pq.read_table(path, filesystem=fs, coerce_int96_timestamp_unit="us")
        with fs.open_input_file(path) as f:
            return paorc.ORCFile(f).read()
    except Exception as e:
        raise SourceError(f"cannot read {fmt} file {path}: {e}") from e


def _text_options(storage: StorageFormat) -> tuple[str, str]:
    params = storage.serde_params
    if params.get("escape.delim"):
        raise SourceError("text tables with escape.delim are not supported yet")
    delim = params.get("field.delim") or params.get("serialization.format") or "\x01"
    if delim.isdigit() and len(delim) > 1:  # some tools store the delimiter as its byte value
        delim = chr(int(delim))
    if delim == "1":
        delim = "\x01"
    null = params.get("serialization.null.format", "\\N")
    return delim, null


def _read_text(fs: pafs.FileSystem, path: str, storage: StorageFormat, data_schema: pa.Schema) -> pa.Table:
    """Hive text: split each line on the delimiter; missing fields and unparsable values are NULL."""
    if any(pa.types.is_nested(f.type) for f in data_schema):
        raise SourceError("text tables with complex types (array, map, struct) are not supported yet")
    delim, null = _text_options(storage)
    try:
        with fs.open_input_stream(path, compression="detect") as stream:
            content = stream.read().decode("utf-8", errors="replace")
    except Exception as e:
        raise SourceError(f"cannot read text file {path}: {e}") from e
    if content.endswith("\n"):
        content = content[:-1]
    if content.endswith("\r"):
        content = content[:-1]
    if not content:
        return data_schema.empty_table()

    con = duckdb.connect()
    con.register("content", pa.table({"content": pa.array([content], pa.large_string())}))
    split = "unnest(string_split(content, chr(10)))"
    con.execute(f"CREATE TABLE lines AS SELECT rtrim({split}, chr(13)) AS line FROM content").fetchall()
    literal = "'" + delim.replace("'", "''") + "'"
    null_literal = "'" + null.replace("'", "''") + "'"
    fields = [
        f"nullif(string_split(line, {literal})[{i + 1}], {null_literal}) AS c{i}"
        for i in range(len(data_schema))
    ]
    relation = con.sql(f"SELECT {', '.join(fields)} FROM lines")
    fetch = getattr(relation, "to_arrow_table", None) or relation.arrow
    strings = fetch()
    con.close()
    return cast_strings(strings, data_schema)


def _partition_value(value: str, hive_type: str, column: str) -> pa.Scalar:
    t = parse_hive_type(hive_type)
    if value == DEFAULT_PARTITION:
        return pa.scalar(None, t)
    try:
        return pa.array([value], pa.string()).cast(t)[0]
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
        raise SourceError(f"partition value {column}={value!r} is not a valid {hive_type}") from e


@dataclass
class _Unit:
    """A location to read, with its storage format and constant partition values."""

    storage: StorageFormat
    partition_values: dict[str, pa.Scalar]


def open_hive(
    ref: TableRef,
    metastore: Metastore | None = None,
    *,
    storage_options: dict[str, str] | None = None,
    files_only: str | None = None,
) -> OpenedTable:
    """Open a Hive-format table. ``files_only``: why there is no HiveServer2 route (e.g. Glue)."""
    props = expand_env(ref.catalog.properties)
    if storage_options is None:
        storage_options = {k: str(v) for k, v in (props.get("storage_options") or {}).items()}
    if files_only is not None:
        props = {**props, "read": "files"}
    database, _, name = ref.identifier.partition(".")
    if not name or "." in name:
        raise SourceError(f"{ref.raw}: expected catalog.database.table")
    metastore = metastore or connect_metastore(props)
    table = metastore.get_table(database, name)
    _check_supported(ref, table)
    mode = str(props.get("read", "auto")).lower()
    hs2 = props.get("hiveserver2")

    blocker = _files_blocker(table)
    partitions: list[HivePartition] = []
    if blocker is None and table.partition_keys and mode != "hiveserver2":
        partitions = metastore.get_partitions(database, name)
        blocker = next((r for r in (_format_blocker(p.storage, table) for p in partitions) if r), None)
    elif blocker is None and not table.partition_keys:
        blocker = _format_blocker(table.storage, table)
    if mode == "hiveserver2" or blocker:
        if files_only is not None:
            raise SourceError(f"{ref.raw}: {blocker}; {files_only}")
        if mode == "files":
            raise SourceError(
                f"{ref.raw}: {blocker}; it cannot be read with read: files, use read: auto "
                "with a hiveserver2 block"
            )
        if not hs2:
            raise SourceError(
                f"{ref.raw}: {blocker}; configure hiveserver2 on catalog {ref.catalog.name!r} "
                "to read it through HiveServer2"
            )
        opened = _open_through_hiveserver2(ref, table, hs2, metastore)
        opened.remote = _remote_checksums(props, table, schema_of(table))
        return opened

    data_columns = [(n.lower(), t) for n, t in table.columns]
    partition_columns = [(n.lower(), t) for n, t in table.partition_keys]
    schema = pa.schema([pa.field(n, parse_hive_type(t)) for n, t in data_columns + partition_columns])
    char_columns = {n for n, t in data_columns if _is_char(t)}

    if partition_columns:
        units = [
            _Unit(
                storage=p.storage,
                partition_values={
                    n: _partition_value(v, t, n)
                    for (n, t), v in zip(partition_columns, p.values, strict=True)
                },
            )
            for p in partitions
        ]
    else:
        units = [_Unit(storage=table.storage, partition_values={})]

    partition_fields = [schema.field(n) for n, _ in partition_columns]

    def read(columns: Sequence[str] | None, where: str | None = None) -> pa.RecordBatchReader:
        wanted = [schema.field(c) for c in columns] if columns else list(schema)
        out_schema = pa.schema(wanted)
        data_schema = pa.schema([f for f in schema if f.name in {n for n, _ in data_columns}])
        wanted_data = pa.schema([f for f in wanted if f.name in data_schema.names])
        selected = units
        keep = select_partitions(where, partition_fields, [u.partition_values for u in units])
        opened.scan_notes.clear()
        if keep is not None:
            selected = [units[i] for i in keep]
            opened.scan_notes.append(_pruned_note(len(selected), len(units)))

        def batches() -> Iterator[pa.RecordBatch]:
            for unit in selected:
                fmt = detect_format(unit.storage)
                fs, path = resolve_filesystem(unit.storage.location, storage_options)
                for file in list_data_files(fs, path):
                    if fmt == "text":
                        raw = _read_text(fs, file, unit.storage, data_schema)
                    else:
                        raw = _read_columnar(fs, file, fmt)
                    data = _conform(raw, wanted_data, char_columns, file)
                    arrays = [
                        pa.repeat(unit.partition_values[f.name], data.num_rows)
                        if f.name in unit.partition_values
                        else data[f.name]
                        for f in wanted
                    ]
                    yield from pa.Table.from_arrays(arrays, schema=out_schema).to_batches()

        return pa.RecordBatchReader.from_batches(out_schema, batches())

    opened = OpenedTable(
        ref=ref,
        version="unversioned",
        schema=normalize_schema(schema),
        metadata_row_count=None,  # Hive statistics can be stale: always count
        _read=read,
        remote=None if files_only is not None else _remote_checksums(props, table, schema),
    )
    return opened


def _remote_checksums(props: dict[str, Any], table: HiveTable, schema: pa.Schema) -> Any:
    """HiveServer2 or Trino checksums when the catalog asks for them (SPEC.md sections 12, 14)."""
    checksums = str(props.get("checksums", "local")).lower()
    if checksums == "trino" and props.get("trino"):
        from lakediff.sources.trino import TrinoChecksums, TrinoClient

        client = TrinoClient(props["trino"], hive=True)
        return TrinoChecksums(client, table.database, table.name, normalize_schema(schema))
    hs2 = props.get("hiveserver2")
    if checksums != "hiveserver2" or not hs2:
        return None
    from lakediff.sources.hivechecksums import HiveServer2Checksums

    return HiveServer2Checksums(
        hs2,
        table.database,
        table.name,
        {n.lower(): t for n, t in table.columns + table.partition_keys},
        {n.lower() for n, _ in table.partition_keys},
        normalize_schema(schema),
    )


def _pruned_note(read: int, total: int) -> str:
    return f"read {read:,} of {total:,} partitions (where)"


# Above this many matching partitions, HiveServer2 reads the whole table instead of a long filter.
MAX_PUSHED_PARTITIONS = 1000


def schema_of(table: HiveTable) -> pa.Schema:
    return pa.schema(
        [pa.field(n.lower(), parse_hive_type(t)) for n, t in table.columns + table.partition_keys]
    )


def _open_through_hiveserver2(
    ref: TableRef, table: HiveTable, hs2: dict[str, Any], metastore: Metastore
) -> OpenedTable:
    columns = [(n.lower(), t) for n, t in table.columns + table.partition_keys]
    schema = pa.schema([pa.field(n, parse_hive_type(t)) for n, t in columns])
    char_columns = {n for n, t in columns if _is_char(t)}
    keys = [(n.lower(), t) for n, t in table.partition_keys]
    partition_fields = [schema.field(n) for n, _ in keys]
    partitions: list[HivePartition] = []

    def read(selected: Sequence[str] | None, where: str | None = None) -> pa.RecordBatchReader:
        wanted = pa.schema([schema.field(c) for c in selected]) if selected else schema
        opened.scan_notes.clear()
        condition = None
        if where and keys and has_partition_terms(where, {n for n, _ in keys}):
            if not partitions:
                partitions.extend(metastore.get_partitions(table.database, table.name))
            values = [
                {n: _partition_value(v, t, n) for (n, t), v in zip(keys, p.values, strict=True)}
                for p in partitions
            ]
            keep = select_partitions(where, partition_fields, values)
            if keep is not None and len(keep) > MAX_PUSHED_PARTITIONS:
                opened.scan_notes.append(
                    f"{len(keep):,} of {len(partitions):,} partitions match where, more than "
                    f"{MAX_PUSHED_PARTITIONS:,}: read the whole table"
                )
            elif keep is not None:
                opened.scan_notes.append(_pruned_note(len(keep), len(partitions)))
                if not keep:
                    return pa.RecordBatchReader.from_batches(wanted, iter(()))
                if len(keep) < len(partitions):
                    condition = partition_predicate(keys, [partitions[i].values for i in keep])
        return read_hiveserver2(
            hs2, table.database, table.name, wanted, char_columns, condition, {n for n, _ in keys}
        )

    opened = OpenedTable(
        ref=ref,
        version="unversioned",
        schema=normalize_schema(schema),
        metadata_row_count=None,
        _read=read,
    )
    return opened


def _params(table: HiveTable) -> dict[str, str]:
    return {k.lower(): str(v).lower() for k, v in table.parameters.items()}


def _files_blocker(table: HiveTable) -> str | None:
    """Why the table cannot be read from its files, if it cannot."""
    params = _params(table)
    if params.get("transactional") == "true":
        kind = "insert-only " if params.get("transactional_properties") == "insert_only" else ""
        return (
            f"{kind}transactional (ACID) table, whose files cannot be read correctly without the "
            "metastore's transaction state"
        )
    if table.table_type.upper() in ("VIRTUAL_VIEW", "MATERIALIZED_VIEW"):
        return "view, which has no files"
    return None


def _format_blocker(storage: StorageFormat, table: HiveTable) -> str | None:
    """Why files in this storage format cannot be read, if they cannot."""
    try:
        fmt = detect_format(storage)
        if fmt == "text":
            _text_options(storage)
            if any(pa.types.is_nested(parse_hive_type(t)) for _, t in table.columns):
                raise SourceError("text tables with complex types (array, map, struct) are not supported")
    except SourceError as e:
        return str(e)
    return None


def _check_supported(ref: TableRef, table: HiveTable) -> None:
    """Reject tables that lakediff should read through another catalog, whatever the route."""
    params = _params(table)
    if params.get("table_type") == "iceberg":
        raise SourceError(
            f"{ref.raw}: this is an Iceberg table, use a catalog with format: iceberg, type: hive"
        )
    provider = params.get("spark.sql.sources.provider")
    if provider == "delta":
        raise SourceError(f"{ref.raw}: this is a Delta table, reference it as delta:<location>")
    if provider and [t for _, t in table.columns] == ["array<string>"]:
        raise SourceError(
            f"{ref.raw}: Spark datasource table without a Hive-compatible schema is not supported yet"
        )
