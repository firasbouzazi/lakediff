"""Hive tables read through HiveServer2, against a fake DB-API connection."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
from hivehelpers import MemoryMetastore, storage, write_file

import lakediff.sources.hive as hive
import lakediff.sources.hiveserver2 as hiveserver2
from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import ConfigError, SourceError
from lakediff.sources import open_table
from lakediff.sources.hive import HivePartition, HiveTable
from lakediff.sources.hivevalues import convert_columns

HS2 = {"host": "hs2", "user": "hive", "password": "${HS2_PASSWORD}", "session_config": {"a.b": "c"}}
ACID = {"transactional": "true"}


class FakeCursor:
    def __init__(self, server: FakeServer, configuration) -> None:
        self.server, self.configuration = server, configuration
        self.rows: list[tuple] = []

    def execute(self, sql: str) -> None:
        self.server.queries.append((sql, self.configuration))
        if self.server.error:
            raise RuntimeError(self.server.error)
        self.rows = list(self.server.rows)

    def fetchmany(self, size: int) -> list[tuple]:
        self.server.fetch_sizes.append(size)
        out, self.rows = self.rows[:size], self.rows[size:]
        return out

    def close(self) -> None:
        pass


class FakeServer:
    def __init__(self) -> None:
        self.rows: list[tuple] = []
        self.queries: list[tuple[str, dict | None]] = []
        self.fetch_sizes: list[int] = []
        self.configs: list[dict] = []
        self.error: str | None = None

    def connect(self, cfg):
        self.configs.append(cfg)
        server = self

        class Conn:
            def cursor(self, convert_types=True, configuration=None):
                assert convert_types is False
                return FakeCursor(server, configuration)

            def close(self):
                pass

        return Conn()


@pytest.fixture
def metastore(monkeypatch) -> MemoryMetastore:
    ms = MemoryMetastore()
    monkeypatch.setattr(hive, "connect_metastore", lambda props: ms)
    return ms


@pytest.fixture
def server(monkeypatch) -> FakeServer:
    s = FakeServer()
    monkeypatch.setattr(hiveserver2, "connect_hiveserver2", s.connect)
    monkeypatch.setenv("HS2_PASSWORD", "secret")
    return s


def _config(**catalog) -> object:
    return parse_config({"catalogs": {"cdh": {"format": "hive", "uri": "thrift://unused:9083", **catalog}}})


def _open(ref: str = "cdh.s.t", **catalog):
    return open_table(parse_table_ref(ref, _config(**catalog)))


def test_acid_table_is_read_through_hiveserver2(metastore, server, tmp_path):
    metastore.add(
        HiveTable(
            "s",
            "t",
            [("ID", "bigint"), ("amount", "decimal(10,2)"), ("ts", "timestamp"), ("code", "char(4)")],
            [("dt", "string")],
            storage(tmp_path, "orc"),
            "MANAGED_TABLE",
            ACID,
        )
    )
    server.rows = [
        (1, "1.50", "2024-01-01 10:00:00", "ab  ", "2024-01-01"),
        (2, "2.25", "2024-01-02 11:30:00.123456789", "cd", None),
        (3, "oops", "not a time", None, "2024-01-03"),
    ]
    t = _open(hiveserver2=HS2)
    assert t.version == "unversioned"
    assert t.metadata_row_count is None
    assert t.schema.names == ["id", "amount", "ts", "code", "dt"]
    data = t.read().read_all()
    assert data.to_pylist() == [
        {
            "id": 1,
            "amount": Decimal("1.50"),
            "ts": dt.datetime(2024, 1, 1, 10),
            "code": "ab",
            "dt": "2024-01-01",
        },
        {
            "id": 2,
            "amount": Decimal("2.25"),
            "ts": dt.datetime(2024, 1, 2, 11, 30, 0, 123456),
            "code": "cd",
            "dt": None,
        },
        {"id": 3, "amount": None, "ts": None, "code": None, "dt": "2024-01-03"},
    ]
    sql, session = server.queries[0]
    assert sql == "SELECT `id`, `amount`, `ts`, `code`, `dt` FROM `s`.`t`"
    assert session == {"a.b": "c"}
    assert server.configs[0]["password"] == "secret"  # expanded from the environment


def test_selected_columns_and_batches(metastore, server, tmp_path):
    columns = [("a", "int"), ("b", "string")]
    metastore.add(HiveTable("s", "t", columns, [], storage(tmp_path, "orc"), "MANAGED_TABLE", ACID))
    server.rows = [("x",)] * 5
    reader = _open(hiveserver2={**HS2, "batch_size": 2}).read(["b"])
    assert reader.schema.names == ["b"]
    assert reader.read_all().num_rows == 5
    assert server.queries[0][0] == "SELECT `b` FROM `s`.`t`"
    assert server.fetch_sizes == [2, 2, 2, 2]


def test_complex_types_from_json(metastore, server, tmp_path):
    columns = [
        ("tags", "array<string>"),
        ("m", "map<int,decimal(5,1)>"),
        ("s", "struct<A:int,b:timestamp,c:array<bigint>>"),
        ("raw", "binary"),
        ("ok", "boolean"),
        ("f", "float"),
    ]
    metastore.add(HiveTable("s", "v", columns, [], storage("", "parquet"), "VIRTUAL_VIEW"))
    server.rows = [
        (
            '["a","b"]',
            '{"1":2.5,"2":null}',
            '{"a":1,"b":"2024-01-01 00:00:01.5","c":[1,2]}',
            b"\x00\x01",
            True,
            1.5,
        ),
        (b'["c"]', "not json", '{"a":"x"}', None, "false", "nan?"),
        (None, None, None, None, None, None),
    ]
    data = _open("cdh.s.v", hiveserver2=HS2).read().read_all()
    assert data.schema.field("m").type == pa.map_(pa.int32(), pa.decimal128(5, 1))
    assert data.to_pylist() == [
        {
            "tags": ["a", "b"],
            "m": [(1, Decimal("2.5")), (2, None)],
            "s": {"a": 1, "b": dt.datetime(2024, 1, 1, 0, 0, 1, 500000), "c": [1, 2]},
            "raw": b"\x00\x01",
            "ok": True,
            "f": 1.5,
        },
        {
            "tags": ["c"],
            "m": None,
            "s": {"a": None, "b": None, "c": None},
            "raw": None,
            "ok": False,
            "f": None,
        },
        {"tags": None, "m": None, "s": None, "raw": None, "ok": None, "f": None},
    ]


def test_values_out_of_range_become_null():
    schema = pa.schema([("a", pa.list_(pa.int8())), ("d", pa.decimal128(3, 1)), ("i", pa.int8())])
    table = convert_columns([["[1, 1000]", "[2]"], ["99.9", "1000.5"], [127, 128]], schema)
    assert table.to_pylist() == [
        {"a": None, "d": Decimal("99.9"), "i": 127},
        {"a": [2], "d": None, "i": None},
    ]


def test_text_files_and_hiveserver2_convert_the_same_way(metastore, server, tmp_path):
    columns = [("i", "int"), ("d", "decimal(6,2)"), ("ts", "timestamp"), ("b", "boolean"), ("x", "double")]
    values = [["1", "1.239", "2024-01-01 10:00:00", "true", "1e3"], ["zz", "x", "2024-13-01", "yes", ""]]
    write_file(
        tmp_path / "t", "f", pa.table({c: [r[i] for r in values] for i, (c, _) in enumerate(columns)}), "text"
    )
    metastore.add(HiveTable("s", "text_t", columns, [], storage(tmp_path / "t", "text")))
    metastore.add(HiveTable("s", "acid_t", columns, [], storage(tmp_path, "orc"), "MANAGED_TABLE", ACID))
    server.rows = [tuple(r) for r in values]
    from_files = _open("cdh.s.text_t", hiveserver2=HS2).read().read_all()
    from_hs2 = _open("cdh.s.acid_t", hiveserver2=HS2).read().read_all()
    assert from_files.equals(from_hs2)
    assert from_files.to_pylist() == [
        {"i": 1, "d": Decimal("1.24"), "ts": dt.datetime(2024, 1, 1, 10), "b": True, "x": 1000.0},
        {"i": None, "d": None, "ts": None, "b": None, "x": None},
    ]


def test_read_mode_hiveserver2_skips_files_and_partitions(metastore, server, tmp_path):
    metastore.add(HiveTable("s", "t", [("a", "int")], [("p", "int")], storage(tmp_path, "parquet")))
    metastore.partitions[("s", "t")] = None  # would fail if listed
    server.rows = [("1", "7")]
    data = _open(read="hiveserver2", hiveserver2=HS2).read().read_all()
    assert data.to_pylist() == [{"a": 1, "p": 7}]


def test_auto_reads_files_when_it_can(metastore, server, tmp_path):
    write_file(tmp_path / "t", "f", pa.table({"a": pa.array([1], pa.int32())}), "parquet")
    metastore.add(HiveTable("s", "t", [("a", "int")], [], storage(tmp_path / "t", "parquet")))
    assert _open(hiveserver2=HS2).read().read_all().to_pylist() == [{"a": 1}]
    assert server.queries == []


def test_auto_uses_hiveserver2_when_a_partition_format_is_unsupported(metastore, server, tmp_path):
    write_file(tmp_path / "p1", "f", pa.table({"a": pa.array([1], pa.int32())}), "parquet")
    metastore.add(
        HiveTable("s", "t", [("a", "int")], [("p", "int")], storage(tmp_path, "parquet")),
        [
            HivePartition(["1"], storage(tmp_path / "p1", "parquet")),
            HivePartition(["2"], storage(tmp_path / "p2", "avro")),
        ],
    )
    server.rows = [(1, 1), (5, 2)]
    assert _open(hiveserver2=HS2).read().read_all().num_rows == 2
    assert len(server.queries) == 1
    with pytest.raises(SourceError, match=r"unsupported Hive storage.*read: files"):
        _open(read="files", hiveserver2=HS2)


def test_query_errors_become_source_errors(metastore, server, tmp_path):
    metastore.add(HiveTable("s", "t", [("a", "int")], [], storage(tmp_path, "orc"), "MANAGED_TABLE", ACID))
    server.error = "not allowed on an ACID table with a non-ACID transaction manager"
    with pytest.raises(SourceError, match=r"HiveServer2 query failed.*non-ACID transaction manager"):
        _open(hiveserver2=HS2).read().read_all()


def test_hiveserver2_vs_delta(metastore, server, tmp_path, lake):
    """An ACID table after updates and deletes, compared with its Delta copy."""
    columns = [("order_id", "bigint"), ("amount", "decimal(10,2)")]
    metastore.add(HiveTable("s", "orders", columns, [], storage(tmp_path, "orc"), "MANAGED_TABLE", ACID))
    server.rows = [(i, f"{i}.50") for i in range(1, 11) if i != 4]
    delta = pa.table(
        {
            "order_id": pa.array([i for i in range(1, 11) if i != 7], pa.int64()),
            "amount": pa.array([Decimal(f"{i}.50") for i in range(1, 11) if i != 7], pa.decimal128(10, 2)),
        }
    )
    right, _ = lake.delta("orders", delta)
    r = diff("cdh.s.orders", right, key="order_id", config=_config(hiveserver2=HS2))
    assert r.left == "cdh.s.orders@unversioned"
    assert (r.counts.left, r.counts.right) == (9, 9)
    assert (r.only_left, r.only_right, r.changed) == (1, 1, 0)


def test_unreachable_hiveserver2(metastore, monkeypatch, tmp_path):
    metastore.add(HiveTable("s", "t", [("a", "int")], [], storage(tmp_path, "orc"), "MANAGED_TABLE", ACID))
    t = _open(hiveserver2={"host": "127.0.0.1", "port": 1, "auth": "NOSASL"})
    with pytest.raises(SourceError, match=r"cannot connect to HiveServer2 127.0.0.1:1"):
        t.read().read_all()


@pytest.mark.parametrize(
    ("catalog", "message"),
    [
        ({"read": "sometimes"}, "read must be"),
        ({"read": "hiveserver2"}, "needs a hiveserver2 block"),
        ({"hiveserver2": {"port": 10000}}, "needs at least a host"),
        ({"hiveserver2": {"host": "h", "auth": "basic"}}, "auth must be one of"),
        ({"hiveserver2": {"host": "h", "password": "hunter2"}}, "looks like a secret"),
        ({"hiveserver2": {"host": "h", "session_config": ["x"]}}, "session_config must be a mapping"),
    ],
)
def test_config_errors(catalog, message):
    with pytest.raises(ConfigError, match=message):
        _config(**catalog)


def test_nested_decimals_round_half_up():
    schema = pa.schema([("d", pa.list_(pa.decimal128(4, 1))), ("top", pa.decimal128(4, 1))])
    table = convert_columns([["[0.25, 0.35, -0.25]"], ["0.25"]], schema)
    assert table.to_pylist() == [
        {"d": [Decimal("0.3"), Decimal("0.4"), Decimal("-0.3")], "top": Decimal("0.3")}
    ]


@pytest.mark.parametrize(
    ("columns", "serde_params"),
    [([("tags", "array<string>")], {}), ([("name", "string")], {"escape.delim": "\\"})],
)
def test_auto_uses_hiveserver2_for_text_files_it_cannot_parse(
    metastore, server, tmp_path, columns, serde_params
):
    (tmp_path / "f").write_text("x\n")
    metastore.add(HiveTable("s", "t", columns, [], storage(tmp_path, "text", **serde_params)))
    server.rows = [('["a"]',)] if columns[0][1] != "string" else [("a",)]
    assert _open(hiveserver2=HS2).read().read_all().num_rows == 1
    assert len(server.queries) == 1


def _partitioned_acid(metastore, tmp_path, keys, values):
    columns = [("id", "int")]
    metastore.add(
        HiveTable("s", "t", columns, keys, storage(tmp_path, "orc"), "MANAGED_TABLE", ACID),
        [HivePartition(list(v), storage(tmp_path / str(i), "orc")) for i, v in enumerate(values)],
    )


def test_where_on_partitions_is_sent_to_hiveserver2(metastore, server, tmp_path):
    days = ["2024-01-01", "2024-01-02", "2024-01-03", hive.DEFAULT_PARTITION]
    _partitioned_acid(metastore, tmp_path, [("dt", "string")], [[d] for d in days])
    server.rows = [(1, "2024-01-02"), (2, hive.DEFAULT_PARTITION)]
    t = _open(hiveserver2=HS2)
    assert t.read().read_all()["dt"].to_pylist() == ["2024-01-02", None]  # as from files
    t.read(where="(dt >= '2024-01-02' OR dt IS NULL) AND id > 0").read_all()
    assert server.queries[-1][0] == (
        "SELECT `id`, `dt` FROM `s`.`t` WHERE (`dt` IN ('2024-01-02', '2024-01-03') "
        "OR (`dt` IS NULL OR `dt` = '__HIVE_DEFAULT_PARTITION__'))"
    )
    assert t.scan_notes == ["read 3 of 4 partitions (where)"]

    t.read(where="dt = '2024-01-01'").read_all()
    assert server.queries[-1][0].endswith("WHERE `dt` IN ('2024-01-01')")
    t.read(where="dt LIKE '2024%' OR dt IS NULL").read_all()  # every partition: no filter
    assert server.queries[-1][0] == "SELECT `id`, `dt` FROM `s`.`t`"
    assert t.scan_notes == ["read 4 of 4 partitions (where)"]

    count = len(server.queries)
    assert t.read(where="dt = '1999-01-01'").read_all().num_rows == 0
    assert len(server.queries) == count  # nothing to read: no query
    assert t.scan_notes == ["read 0 of 4 partitions (where)"]


def test_multi_key_partitions_and_literals(metastore, server, tmp_path):
    keys = [("y", "int"), ("name", "string"), ("ok", "boolean")]
    values = [["2024", "it's", "true"], ["2024", "a\\b", "false"], ["2023", "x", "true"]]
    _partitioned_acid(metastore, tmp_path, keys, values)
    t = _open(hiveserver2=HS2)
    t.read(where="y = 2024").read_all()
    assert server.queries[-1][0].endswith(
        "WHERE ((`y` = 2024 AND `name` = 'it\\'s' AND `ok` = true) "
        "OR (`y` = 2024 AND `name` = 'a\\\\b' AND `ok` = false))"
    )


def test_where_without_partition_terms_does_not_list_partitions(metastore, server, tmp_path):
    _partitioned_acid(metastore, tmp_path, [("dt", "string")], [["a"]])
    metastore.partitions[("s", "t")] = None  # would fail if listed
    t = _open(hiveserver2=HS2)
    t.read(where="id > 1 OR dt = 'a'").read_all()
    assert server.queries[-1][0] == "SELECT `id`, `dt` FROM `s`.`t`"
    assert t.scan_notes == []


def test_too_many_partitions_reads_the_whole_table(metastore, server, tmp_path, monkeypatch):
    monkeypatch.setattr(hive, "MAX_PUSHED_PARTITIONS", 2)
    _partitioned_acid(metastore, tmp_path, [("p", "int")], [[str(i)] for i in range(5)])
    t = _open(hiveserver2=HS2)
    t.read(where="p < 3").read_all()
    assert server.queries[-1][0] == "SELECT `id`, `p` FROM `s`.`t`"
    assert t.scan_notes == ["3 of 5 partitions match where, more than 2: read the whole table"]
    t.read(where="p < 2").read_all()
    assert server.queries[-1][0].endswith("WHERE `p` IN (0, 1)")
