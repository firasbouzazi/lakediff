"""The portable checksum (SPEC.md section 12) without a Hive server.

Real HiveServer2 runs are in test_hive_checksums_integration.py.
"""

from __future__ import annotations

import math
import random
import struct
from collections.abc import Sequence
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from lakediff import compare, diff
from lakediff.checksum import (
    DUCKDB_MACROS,
    Unsupported,
    duckdb_bucket,
    duckdb_encode,
    duckdb_hash_part,
    duckdb_text,
    hive_text,
)
from lakediff.config import parse_config
from lakediff.errors import ConfigError
from lakediff.normalize import Rules
from lakediff.sources import ChecksumRequest, OpenedTable, open_table
from lakediff.sources.hivechecksums import HiveServer2Checksums
from lakediff.sources.pushdown import build_pushdown, to_hiveql

# --- Java's Double.toString in DuckDB -------------------------------------------------------


def java_double(x: float) -> str:
    """Reference: Java's Double.toString (JDK 19+, shortest digits)."""
    if math.isnan(x):
        return "NaN"
    if math.isinf(x):
        return "Infinity" if x > 0 else "-Infinity"
    if x == 0:
        return "-0.0" if math.copysign(1, x) < 0 else "0.0"
    t = Decimal(repr(abs(x))).as_tuple()
    digits, exp = "".join(map(str, t.digits)), int(t.exponent)
    stripped = digits.rstrip("0")
    exp += len(digits) - len(stripped)
    digits = stripped
    pp = len(digits) + exp  # value = 0.<digits> * 10^pp
    if -3 <= pp - 1 < 7:
        if pp <= 0:
            body = "0." + "0" * -pp + digits
        elif pp >= len(digits):
            body = digits + "0" * (pp - len(digits)) + ".0"
        else:
            body = digits[:pp] + "." + digits[pp:]
    else:
        body = digits[0] + "." + (digits[1:] or "0") + "E" + str(pp - 1)
    return ("-" if x < 0 else "") + body


@pytest.fixture
def con() -> duckdb.DuckDBPyConnection:
    c = duckdb.connect()
    for macro in DUCKDB_MACROS:
        c.execute(macro).fetchall()
    return c


@pytest.mark.parametrize(
    ("value", "expected"),  # as printed by Hive 4 (Java)
    [
        (1e10, "1.0E10"),
        (0.1, "0.1"),
        (0.001, "0.001"),
        (1e7, "1.0E7"),
        (1234567.0, "1234567.0"),
        (1e-5, "1.0E-5"),
        (float(struct.unpack("<f", struct.pack("<f", 0.1))[0]), "0.10000000149011612"),
        (-2.5e-8, "-2.5E-8"),
        (float("nan"), "NaN"),
        (float("-inf"), "-Infinity"),
        (-0.0, "-0.0"),
    ],
)
def test_java_double_known_values(con, value: float, expected: str) -> None:
    assert con.execute("SELECT java_double(?::DOUBLE)", [value]).fetchone()[0] == expected


def test_java_double_matches_the_reference(con) -> None:
    rnd = random.Random(7)
    values = [struct.unpack("<d", struct.pack("<Q", rnd.getrandbits(64)))[0] for _ in range(20000)]
    values += [rnd.uniform(-1e8, 1e8) for _ in range(10000)]
    values += [round(rnd.uniform(-1000, 1000), rnd.randint(0, 6)) for _ in range(10000)]
    values += [5e-324, 1.7976931348623157e308, 9999999.999, 1e-3, 0.00099999, 1e23, 2e-3, 100.0]
    con.register("v", pa.table({"x": pa.array(values, pa.float64())}))
    got = [r[0] for r in con.execute("SELECT java_double(x) FROM v").fetchall()]
    assert [(v, g) for v, g in zip(values, got, strict=True) if g != java_double(v)] == []


# --- Canonical text -------------------------------------------------------------------------


def _texts(con, duck_type: str, values: list, rules: Rules | None = None) -> list:
    rules = rules or Rules()
    expr = duckdb_text("x", duck_type, rules)
    return [
        r[0]
        for r in con.execute(f"SELECT {expr} FROM (SELECT unnest(?)::{duck_type} AS x)", [values]).fetchall()
    ]


def test_null_and_false_differ(con, monkeypatch, tmp_path) -> None:
    """Canonical text keeps NULL apart from every value (booleans once printed NULL as 'false')."""
    assert _texts(con, "BOOLEAN", [None]) == [None]
    assert hive_text("flag", "boolean", "BOOLEAN", Rules()) == (
        "if(`flag` IS NULL, NULL, if(`flag`, 'true', 'false'))"
    )
    left = pa.table({"id": [1, 2], "flag": pa.array([None, True])})
    right = pa.table({"id": [1, 2], "flag": pa.array([False, True])})
    write_deltalake(str(tmp_path / "remote"), left)
    write_deltalake(str(tmp_path / "local"), right)
    _remote_side(monkeypatch, left, FakeRemote(left))
    r = diff(f"delta:{tmp_path / 'remote'}", f"delta:{tmp_path / 'local'}", key="id")
    assert r.notes[0] == "left: checksums computed by FakeEngine"
    assert (r.buckets.mismatched, r.changed) == (1, 1)


def test_duckdb_canonical_text(con) -> None:
    assert _texts(con, "BOOLEAN", [True, False, None]) == ["true", "false", None]
    assert _texts(con, "DECIMAL(10,3)", [Decimal("1.5"), Decimal("-0.5")]) == ["1.500", "-0.500"]
    assert _texts(con, "TIMESTAMP", ["2024-01-05 10:00:00", "2024-01-05 10:00:00.5"]) == [
        "2024-01-05 10:00:00.000000000",
        "2024-01-05 10:00:00.500000000",
    ]
    assert _texts(con, "BLOB", [b"ab"]) == ["YWI="]
    assert _texts(con, "DOUBLE", [2.675, -0.004], Rules(float_tolerance=0.01)) == ["268.0", "0.0"]


def test_encoding_is_unambiguous(con) -> None:
    def key(*values: str | None) -> str:
        texts = ["NULL::VARCHAR" if v is None else "'" + v.replace("'", "''") + "'" for v in values]
        return con.execute(f"SELECT {duckdb_encode(texts)}").fetchone()[0]

    assert key("ab", "c") != key("a", "bc")
    assert key(None, "x") != key("N", "x") != key("", "x")
    assert key("1:a") != key("a", "a")
    assert key("é") == "2:é"  # byte length, as Hive's octet_length


def test_bucket_and_hash_parts(con) -> None:
    # md5('abc') = 900150983cd24fb0d6963f7d28e17f72; HiveServer2 gives the same (integration test)
    bucket = duckdb_bucket("'abc'", 1024)
    assert con.execute(f"SELECT {bucket}").fetchone()[0] == 0x90015098 % 1024
    h = "'900150983cd24fb0d6963f7d28e17f72'"
    assert con.execute(f"SELECT {duckdb_hash_part(h, 0)}, {duckdb_hash_part(h, 1)}").fetchone() == (
        0x90015098,
        0x3CD24FB0,
    )


@pytest.mark.parametrize(
    ("hive_type", "duck_type", "message"),
    [
        ("array<string>", "VARCHAR[]", "column c of type array<string>"),
        ("map<string,int>", "MAP(VARCHAR, INTEGER)", "of type map"),
        ("timestamp with local time zone", "TIMESTAMP WITH TIME ZONE", "local time zone"),
        ("boolean", "INTEGER", "boolean compared as INTEGER"),
    ],
)
def test_hive_unsupported(hive_type: str, duck_type: str, message: str) -> None:
    with pytest.raises(Unsupported, match=message):
        hive_text("c", hive_type, duck_type, Rules())


def test_hive_text_normalizes_like_duckdb() -> None:
    rules = Rules(trim_strings=True, null_equals_empty_string=True, timezone="Europe/Paris")
    assert hive_text("name", "string", "VARCHAR", rules, partition=True) == (
        "if(trim(if(`name` = '__HIVE_DEFAULT_PARTITION__', NULL, `name`)) = '', NULL, "
        "trim(if(`name` = '__HIVE_DEFAULT_PARTITION__', NULL, `name`)))"
    )
    ts = hive_text("ts", "timestamp", "TIMESTAMP", rules)
    assert "to_utc_timestamp(`ts`, 'Europe/Paris')" in ts and ts.startswith("rpad(")
    assert hive_text("code", "char(4)", "VARCHAR", Rules()) == "cast(`code` as string)"
    assert hive_text("n", "int", "DECIMAL(12,2)", Rules()) == "cast(cast(`n` as decimal(12,2)) as string)"


def test_where_to_hiveql() -> None:
    schema = pa.schema([("id", pa.int64()), ("region", pa.string()), ("amount", pa.decimal128(10, 2))])
    p = build_pushdown("id BETWEEN 1 AND 5 AND (region = 'it''s' OR region IS NULL) AND amount > 1.5", schema)
    assert p is not None and p.complete

    def column(name: str) -> str:
        return f"col({name})"

    assert to_hiveql(p, column) == (
        "((col(id) >= 1 AND col(id) <= 5)) AND ((col(region) = 'it\\'s' OR col(region) IS NULL)) "
        "AND (col(amount) > cast('1.50' as decimal(10,2)))"
    )
    partial = build_pushdown("id = 1 AND lower(region) = 'eu'", schema)
    assert partial is not None and not partial.complete


def test_hiveserver2_queries() -> None:
    schema = pa.schema([("id", pa.int64()), ("v", pa.string()), ("region", pa.string())])
    remote = HiveServer2Checksums(
        {"host": "h"}, "db", "t", {"id": "bigint", "v": "string", "region": "string"}, {"region"}, schema
    )
    remote.prepare(ChecksumRequest(["id", "v"], ["BIGINT", "VARCHAR"], [0], 1024, Rules(), "region = 'eu'"))
    sql = remote.checksum_query()
    assert sql.startswith("SELECT `__lakediff_b`, count(*), sum(cast(conv(substr(`__lakediff_h`, 1, 8)")
    assert "pmod(cast(conv(substr(md5(if(cast(`id` as string) IS NULL" in sql
    assert sql.endswith(
        "FROM `db`.`t` WHERE (if(`region` = '__HIVE_DEFAULT_PARTITION__', NULL, `region`) = 'eu')) x "
        "GROUP BY `__lakediff_b`"
    )
    assert remote.fetch_query([3, 7]).endswith("x WHERE `__lakediff_b` IN (3, 7)")
    with pytest.raises(Unsupported, match="where cannot be translated"):
        remote.prepare(ChecksumRequest(["id"], ["BIGINT"], [0], 1024, Rules(), "length(v) > 2"))


@pytest.mark.parametrize(
    ("props", "message"),
    [
        ({"checksums": "impala"}, "checksums must be 'local', 'hiveserver2' or 'trino'"),
        ({"checksums": "hiveserver2"}, "checksums: hiveserver2 needs a hiveserver2 block"),
    ],
)
def test_config_errors(props: dict, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": {"cdh": {"format": "hive", "uri": "thrift://h:9083", **props}}})


# --- Engine flow with a fake remote engine ---------------------------------------------------


class FakeRemote:
    """Computes the portable checksum of an Arrow table with DuckDB, as a remote engine would.

    ``shift`` moves every row to another bucket, as if the remote engine printed keys
    differently from DuckDB: rows must still be matched by key.
    """

    engine = "FakeEngine"

    def __init__(self, data: pa.Table, shift: int = 0) -> None:
        self.data, self.shift = data, shift
        self.fetched: list[Sequence[int] | None] = []

    def prepare(self, request: ChecksumRequest) -> None:
        if request.where:
            raise Unsupported("where cannot be translated to HiveQL exactly")
        self.request = request
        con = duckdb.connect()
        for macro in DUCKDB_MACROS:
            con.execute(macro).fetchall()
        con.register("src", self.data)
        texts = [
            duckdb_text(f"CAST({compare.q(c)} AS {t})", t, request.rules)
            for c, t in zip(request.columns, request.types, strict=True)
        ]
        bucket = f"({duckdb_bucket(duckdb_encode([texts[i] for i in request.key_idx]), request.buckets)}"
        bucket += f" + {self.shift}) % {request.buckets}"
        con.execute(
            f"CREATE TABLE h AS SELECT *, {bucket} AS __bucket, md5({duckdb_encode(texts)}) AS __h FROM src"
        ).fetchall()
        self.con = con

    def checksums(self) -> list[tuple[int, int, int, int]]:
        sql = (
            f"SELECT __bucket, count(*), sum({duckdb_hash_part('__h', 0)}), "
            f"sum({duckdb_hash_part('__h', 1)}) FROM h GROUP BY 1"
        )
        return [tuple(int(v) for v in row) for row in self.con.execute(sql).fetchall()]

    def fetch(self, buckets: Sequence[int] | None) -> pa.RecordBatchReader:
        self.fetched.append(buckets)
        cols = ", ".join(compare.q(c) for c in [*self.request.columns, "__bucket"])
        where = f" WHERE __bucket IN ({', '.join(map(str, buckets))})" if buckets is not None else ""
        table = self.con.sql(f"SELECT {cols} FROM h{where}").to_arrow_table()
        return table.to_reader()


DATA = pa.table(
    {
        "id": pa.array(range(1, 2001), pa.int64()),
        "amount": pa.array([i * 1.25 for i in range(2000)], pa.float64()),
        "name": [f"n{i % 7}" for i in range(2000)],
    }
)


def _remote_side(monkeypatch, data: pa.Table, remote: FakeRemote) -> None:
    """Delta tables under remote/ get ``remote`` as their checksum engine."""
    real = compare.open_table

    def patched(ref):
        opened: OpenedTable = real(ref)
        if ref.raw.rstrip("/").endswith("/remote"):
            opened.remote = remote
        return opened

    monkeypatch.setattr(compare, "open_table", patched)


@pytest.mark.parametrize("shift", [0, 1])
def test_engine_flow_with_a_remote_side(monkeypatch, tmp_path, shift: int) -> None:
    write_deltalake(str(tmp_path / "remote"), DATA)
    changed = DATA.set_column(
        1,
        "amount",
        pa.array([a + (1 if i in (5, 6) else 0) for i, a in enumerate(DATA["amount"].to_pylist())]),
    )
    write_deltalake(str(tmp_path / "local"), changed.slice(1))
    remote = FakeRemote(DATA, shift)
    _remote_side(monkeypatch, DATA, remote)

    r = diff(f"delta:{tmp_path / 'remote'}", f"delta:{tmp_path / 'local'}", key="id")
    assert (r.only_left, r.only_right, r.changed) == (1, 0, 2)
    assert (r.counts.left, r.counts.right) == (2000, 1999)
    assert r.notes[0] == "left: checksums computed by FakeEngine"
    assert r.notes[1].startswith("left: fetched ") and r.notes[1].endswith("from FakeEngine")
    assert remote.fetched and remote.fetched[0] is not None
    if shift == 0:
        assert r.buckets.mismatched == 3
    else:  # every row looks moved: every non-empty bucket differs, rows are still matched by key
        assert r.buckets.mismatched > 900


def test_identical_tables_fetch_nothing(monkeypatch, tmp_path) -> None:
    write_deltalake(str(tmp_path / "remote"), DATA)
    write_deltalake(str(tmp_path / "local"), DATA)
    remote = FakeRemote(DATA)
    _remote_side(monkeypatch, DATA, remote)
    r = diff(
        f"delta:{tmp_path / 'remote'}",
        f"delta:{tmp_path / 'local'}",
        key="id",
        rules={"float_tolerance": 0.1},
    )
    assert r.identical and r.buckets.mismatched == 0
    assert r.notes == ["left: checksums computed by FakeEngine"]
    assert remote.fetched == []


def test_unsupported_falls_back_to_local(monkeypatch, tmp_path) -> None:
    write_deltalake(str(tmp_path / "remote"), DATA)
    write_deltalake(str(tmp_path / "local"), DATA)
    _remote_side(monkeypatch, DATA, FakeRemote(DATA))
    r = diff(f"delta:{tmp_path / 'remote'}", f"delta:{tmp_path / 'local'}", key="id", where="id > 10")
    assert r.identical and r.counts.left == 1990
    assert "left: checksums computed locally: where cannot be translated to HiveQL exactly" in r.notes


def test_hive_catalog_gets_hiveserver2_checksums_only_when_asked(monkeypatch, tmp_path) -> None:
    from hivehelpers import MemoryMetastore, storage, write_file

    import lakediff.sources.hive as hive
    from lakediff.config import parse_table_ref
    from lakediff.sources.hive import HiveTable

    ms = MemoryMetastore()
    ms.add(HiveTable("db", "t", [("id", "bigint")], [], storage(tmp_path, "parquet")))
    write_file(tmp_path, "f.parquet", pa.table({"id": pa.array([1], pa.int64())}), "parquet")
    monkeypatch.setattr(hive, "connect_metastore", lambda props: ms)
    base = {"format": "hive", "uri": "thrift://unused:9083", "hiveserver2": {"host": "h"}}
    for props, expected in (({}, None), ({"checksums": "hiveserver2"}, HiveServer2Checksums)):
        config = parse_config({"catalogs": {"cdh": {**base, **props}}})
        opened = open_table(parse_table_ref("cdh.db.t", config))
        assert (type(opened.remote) if opened.remote else None) is expected
