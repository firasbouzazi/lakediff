"""The diff pipeline: schema -> counts -> bucketed checksums -> row diff -> column profiles."""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path

import duckdb
import pyarrow as pa

from lakediff.checksum import (
    DUCKDB_MACROS,
    Unsupported,
    duckdb_bucket,
    duckdb_encode,
    duckdb_hash_part,
    duckdb_text,
)
from lakediff.config import CheckSpec, Config, load_config, parse_table_ref
from lakediff.errors import ConfigError, LakediffError, SourceError
from lakediff.normalize import (
    INCOMPATIBLE,
    Rules,
    classify_types,
    differs_expr,
    hash_expr,
    is_numeric_type,
    is_string_type,
    is_timestamp_type,
    normalize_expr,
)
from lakediff.report import (
    BucketResult,
    ColumnComparison,
    ColumnProfile,
    CountResult,
    DiffResult,
    SchemaResult,
)
from lakediff.sources import ChecksumRequest, OpenedTable, RemoteChecksums, open_table

BUCKET_COLUMN = "__bucket"  # the bucket a remote engine gives each fetched row (see sources.hivechecksums)


def q(name: str) -> str:
    """Quote a SQL identifier for DuckDB."""
    return '"' + name.replace('"', '""') + '"'


def compare_schemas(
    left: pa.Schema,
    right: pa.Schema,
    key: Sequence[str],
    *,
    columns: Sequence[str] | None = None,
    exclude: Iterable[str] = (),
    rename: dict[str, str] | None = None,
) -> SchemaResult:
    """Match columns by name (case-insensitive, after ``rename``) and classify type changes."""
    rename = {k.lower(): v for k, v in (rename or {}).items()}
    excluded_lower = {e.lower() for e in exclude}
    wanted = {c.lower() for c in columns} | {k.lower() for k in key} if columns else None
    right_by_lower = {f.name.lower(): f for f in right}

    for k in key:
        if k.lower() in excluded_lower:
            raise ConfigError(f"key column {k!r} cannot be excluded")
        if left.get_field_index(k) == -1 and k.lower() not in {f.name.lower() for f in left}:
            raise ConfigError(f"key column {k!r} not found in left table")

    result = SchemaResult(columns=[])
    matched_right: set[str] = set()
    key_lower = {k.lower() for k in key}
    for f in left:
        lower = f.name.lower()
        if lower in excluded_lower:
            result.excluded.append(f.name)
            continue
        if wanted is not None and lower not in wanted:
            continue
        right_name = rename.get(lower, f.name)
        rf = right_by_lower.get(right_name.lower())
        if rf is None:
            if lower in key_lower:
                raise ConfigError(f"key column {f.name!r} not found in right table")
            result.only_left.append(f.name)
            continue
        matched_right.add(rf.name.lower())
        result.columns.append(
            ColumnComparison(
                name=f.name,
                right_name=rf.name,
                left_type=str(f.type),
                right_type=str(rf.type),
                status=classify_types(f.type, rf.type),
                left_nullable=f.nullable,
                right_nullable=rf.nullable,
                is_key=lower in key_lower,
            )
        )
    if wanted is None:
        for rf in right:
            lower = rf.name.lower()
            if lower not in matched_right and lower not in excluded_lower:
                result.only_right.append(rf.name)
    return result


def _key_names(schema: pa.Schema, key: Sequence[str]) -> list[str]:
    by_lower = {f.name.lower(): f.name for f in schema}
    return [by_lower[k.lower()] for k in key]


def _where_columns(where: str | None, schema: pa.Schema) -> list[str]:
    """Columns referenced by a ``where`` predicate (identifier match against the schema)."""
    if not where:
        return []
    tokens = {t.lower() for t in re.findall(r'"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*)', where) for t in t if t}
    return [f.name for f in schema if f.name.lower() in tokens]


class Engine:
    """In-process DuckDB running the checksum and row-level steps.

    Tables: ``l``/``r`` raw compared columns; ``lv``/``rv`` normalized values plus ``__bucket``
    and ``__h`` (row hash); ``mm`` mismatched buckets; ``dups`` duplicate keys and ``rowdiff``
    rows that differ, both restricted to mismatched buckets.
    """

    def __init__(self) -> None:
        self.con = duckdb.connect()
        self.run("SET TimeZone = 'UTC'")

    def run(self, query: str) -> None:
        self.con.execute(query).fetchall()

    def sql(self, query: str) -> list[tuple]:
        return self.con.execute(query).fetchall()

    def scalar(self, query: str) -> int:
        rows = self.con.execute(query).fetchall()
        return int(rows[0][0]) if rows and rows[0][0] is not None else 0

    def load(self, side: str, table: OpenedTable, columns: Sequence[str], where: str | None) -> None:
        read_cols = list(dict.fromkeys([*columns, *_where_columns(where, table.schema)]))
        reader = table.read(read_cols, where)
        failures: list[Exception] = []

        def batches() -> Iterator[pa.RecordBatch]:
            try:
                yield from reader
            except Exception as e:  # DuckDB would wrap it in its own exception: keep the original
                failures.append(e)
                raise

        src = f"{side}_src"
        self.con.register(src, pa.RecordBatchReader.from_batches(reader.schema, batches()))
        select = ", ".join(q(c) for c in columns)
        predicate = f" WHERE {where}" if where else ""
        try:
            self.run(f"CREATE OR REPLACE TABLE {side} AS SELECT {select} FROM {src}{predicate}")
        except duckdb.Error as e:
            if failures:
                if isinstance(failures[0], LakediffError):
                    raise failures[0] from None
                raise SourceError(f"{table.label}: cannot read: {failures[0]}") from failures[0]
            if not where or not isinstance(e, duckdb.ProgrammingError):  # parser, binder, catalog
                raise
            raise ConfigError(f"invalid where predicate {where!r}: {e}") from e
        finally:
            self.con.unregister(src)

    def arrow(self, query: str) -> pa.Table:
        relation = self.con.sql(query)
        # DuckDB 2.x names it to_arrow_table; 1.x relations use arrow().
        fetch = getattr(relation, "to_arrow_table", None) or relation.arrow
        return fetch()

    def count(self, side: str) -> int:
        return self.scalar(f"SELECT count(*) FROM {side}")

    def _types(self, relation: str) -> list[str]:
        return [row[1] for row in self.sql(f"DESCRIBE {relation}")]

    def load_empty(self, side: str, table: OpenedTable, columns: Sequence[str]) -> None:
        """An empty table with the compared columns' types, for a side hashed remotely."""
        schema = pa.schema([table.schema.field(c) for c in columns])
        self.con.register(f"{side}_src", schema.empty_table())
        self.run(f"CREATE OR REPLACE TABLE {side} AS SELECT * FROM {side}_src")
        self.con.unregister(f"{side}_src")

    def load_fetched(self, side: str, reader: pa.RecordBatchReader, columns: Sequence[str]) -> int:
        """Rows fetched from a remote side, with the bucket the remote engine gave each row."""
        self.con.register(f"{side}_src", reader)
        select = ", ".join(q(c) for c in columns)
        try:
            self.run(
                f"CREATE OR REPLACE TABLE {side} AS SELECT {select}, {q(BUCKET_COLUMN)} AS __rb "
                f"FROM {side}_src"
            )
        finally:
            self.con.unregister(f"{side}_src")
        return self.count(side)

    def prepare(
        self,
        cols: Sequence[ColumnComparison],
        key: Sequence[str],
        buckets: int,
        rules: Rules,
        *,
        portable: bool = False,
    ) -> None:
        """Normalize both sides, cast to common types, and add bucket and row hash columns."""
        self.common_types(cols, key, rules)
        self.buckets, self.portable = buckets, portable
        if portable:
            for macro in DUCKDB_MACROS:
                self.run(macro)
        for side in ("l", "r"):
            self.build_values(side)

    def common_types(self, cols: Sequence[ColumnComparison], key: Sequence[str], rules: Rules) -> list[str]:
        """The type both sides of each column are cast to (needs tables ``l`` and ``r``)."""
        self.names = {"l": [c.name for c in cols], "r": [c.right_name for c in cols]}
        self.source_types = {"l": self._types("l"), "r": self._types("r")}
        self.cols, self.rules = list(cols), rules
        self.key_idx = [next(i for i, c in enumerate(cols) if c.name == k) for k in key]
        for side in ("l", "r"):
            self._normalized_view(side, extra="")
        unified = self._types("(SELECT * FROM ln UNION ALL SELECT * FROM rn)")
        self.types = [
            "VARCHAR" if c.status == INCOMPATIBLE else t for c, t in zip(cols, unified, strict=True)
        ]
        return self.types

    def _normalized_view(self, side: str, extra: str) -> None:
        exprs = [
            f"{normalize_expr(q(n), t, self.rules)} AS c{i}"
            for i, (n, t) in enumerate(zip(self.names[side], self.source_types[side], strict=True))
        ]
        self.run(f"CREATE OR REPLACE VIEW {side}n AS SELECT {', '.join(exprs)}{extra} FROM {side}")

    def build_values(self, side: str, *, remote_bucket: bool = False) -> None:
        """Table ``{side}v``: normalized values, ``__bucket`` and the row hash ``__h``."""
        self._normalized_view(side, extra=", __rb" if remote_bucket else "")
        n = len(self.types)
        cast = ", ".join(f"CAST(c{i} AS {t}) AS c{i}" for i, t in enumerate(self.types))
        cs = ", ".join(f"c{i}" for i in range(n))
        rb = ", __rb" if remote_bucket else ""
        if self.portable:
            texts = ", ".join(
                f"{duckdb_text(f'c{i}', t, self.rules)} AS t{i}" for i, t in enumerate(self.types)
            )
            key_text = duckdb_encode([f"t{i}" for i in self.key_idx])
            bucket = "__rb" if remote_bucket else duckdb_bucket(key_text, self.buckets)
            row_hash = f"md5({duckdb_encode([f't{i}' for i in range(n)])})"
            self.run(
                f"CREATE OR REPLACE TABLE {side}v AS SELECT {cs}, {bucket} AS __bucket, {row_hash} AS __h "
                f"FROM (SELECT *, {texts} FROM (SELECT {cast}{rb} FROM {side}n))"
            )
            return
        key_hash = f"hash({', '.join(f'c{i}' for i in self.key_idx)})"
        row_hash = (
            "hash(" + ", ".join(hash_expr(f"c{i}", t, self.rules) for i, t in enumerate(self.types)) + ")"
        )
        self.run(
            f"CREATE OR REPLACE TABLE {side}v AS "
            f"SELECT *, {key_hash} % {self.buckets} AS __bucket, {row_hash} AS __h "
            f"FROM (SELECT {cast} FROM {side}n)"
        )

    def aggregate(self, side: str) -> None:
        """Per bucket: rows and the sums of the row hashes, from ``{side}v``."""
        if self.portable:
            s1, s2 = f"sum({duckdb_hash_part('__h', 0)})", f"sum({duckdb_hash_part('__h', 1)})"
        else:
            s1, s2 = "sum(__h::HUGEINT)", "0"
        self.run(
            f"CREATE OR REPLACE TABLE {side}agg AS "
            f"SELECT __bucket AS b, count(*) AS n, {s1} AS s1, {s2} AS s2 FROM {side}v GROUP BY 1"
        )

    def set_aggregate(self, side: str, rows: Sequence[tuple[int, int, int, int]]) -> None:
        """Bucket totals computed by a remote engine."""
        data = pa.table(
            {k: pa.array([r[i] for r in rows], pa.int64()) for i, k in enumerate(("b", "n", "s1", "s2"))}
        )
        self.con.register(f"{side}_agg_src", data)
        self.run(f"CREATE OR REPLACE TABLE {side}agg AS SELECT * FROM {side}_agg_src")
        self.con.unregister(f"{side}_agg_src")

    def aggregate_rows(self, side: str) -> int:
        return self.scalar(f"SELECT sum(n) FROM {side}agg")

    def compare_buckets(self) -> int:
        """Buckets whose row count or hash sums differ. Returns how many."""
        self.run(
            """CREATE OR REPLACE TABLE mm AS
            SELECT coalesce(a.b, z.b) AS bucket
            FROM lagg a FULL JOIN ragg z ON a.b = z.b
            WHERE a.n IS DISTINCT FROM z.n OR a.s1 IS DISTINCT FROM z.s1 OR a.s2 IS DISTINCT FROM z.s2"""
        )
        return self.count("mm")

    def mismatched_buckets(self) -> list[int]:
        return sorted(int(r[0]) for r in self.sql("SELECT bucket FROM mm"))

    def diff_rows(self) -> None:
        """Row-level diff restricted to mismatched buckets."""
        keys = [f"c{i}" for i in self.key_idx]
        key_list = ", ".join(keys)
        same_key = " AND ".join(f"a.{k} IS NOT DISTINCT FROM z.{k}" for k in keys)
        for side in ("l", "r"):
            self.run(
                f"CREATE TABLE {side}s AS SELECT * FROM {side}v WHERE __bucket IN (SELECT bucket FROM mm)"
            )
        self.run(
            f"""CREATE TABLE dups AS
            SELECT {", ".join(f"coalesce(a.{k}, z.{k}) AS {k}" for k in keys)},
                   coalesce(a.n, 0) AS left_rows, coalesce(z.n, 0) AS right_rows
            FROM (SELECT {key_list}, count(*) AS n FROM ls GROUP BY ALL) a
            FULL JOIN (SELECT {key_list}, count(*) AS n FROM rs GROUP BY ALL) z ON {same_key}
            WHERE a.n > 1 OR z.n > 1"""
        )
        not_dup = f"NOT EXISTS (SELECT 1 FROM dups z WHERE {same_key})"
        n = len(self.cols)
        differs = [
            f"CASE WHEN {differs_expr(f'l.c{i}', f'r.c{i}', t, self.rules)} THEN {i} END"
            for i, t in enumerate(self.types)
            if i not in self.key_idx
        ]
        changed = (
            f"list_filter([{', '.join(differs)}]::INTEGER[], lambda x: x IS NOT NULL)"
            if differs
            else "[]::INTEGER[]"
        )
        self.run(
            f"""CREATE TABLE rowdiff AS
            WITH l AS (SELECT * FROM ls a WHERE {not_dup}), r AS (SELECT * FROM rs a WHERE {not_dup}),
            j AS (
                SELECT {", ".join(f"coalesce(l.{k}, r.{k}) AS {k}" for k in keys)},
                       l.__h IS NOT NULL AS has_l, r.__h IS NOT NULL AS has_r,
                       CASE WHEN l.__h IS NOT NULL AND r.__h IS NOT NULL AND l.__h <> r.__h
                            THEN {changed} END AS changed_idx,
                       {", ".join(f"l.c{i} AS l{i}, r.c{i} AS r{i}" for i in range(n))}
                FROM l FULL JOIN r ON {" AND ".join(f"l.{k} IS NOT DISTINCT FROM r.{k}" for k in keys)}
                WHERE l.__h IS NULL OR r.__h IS NULL OR l.__h <> r.__h
            )
            SELECT *, CASE WHEN NOT has_r THEN 'only_left' WHEN NOT has_l THEN 'only_right'
                           ELSE 'changed' END AS kind
            FROM j WHERE NOT (has_l AND has_r) OR len(changed_idx) > 0"""
        )

    def row_counts(self) -> dict[str, int]:
        counts = {k: 0 for k in ("only_left", "only_right", "changed")}
        counts.update({kind: int(n) for kind, n in self.sql("SELECT kind, count(*) FROM rowdiff GROUP BY 1")})
        counts["duplicate_keys"] = self.count("dups")
        return counts

    def profiles(self, examples: int = 3) -> list[ColumnProfile]:
        """Per changed column: affected rows, a few examples and pattern hints."""
        out = []
        names = [c.name for c in self.cols]
        order = ", ".join(f"c{i}" for i in self.key_idx)
        for i, t in enumerate(self.types):
            if i in self.key_idx:
                continue
            where = f"FROM rowdiff WHERE kind = 'changed' AND list_contains(changed_idx, {i})"
            affected = self.scalar(f"SELECT count(*) {where}")
            if not affected:
                continue
            rows = self.sql(f"SELECT {order}, l{i}, r{i} {where} ORDER BY {order} LIMIT {examples}")
            key_names = [names[k] for k in self.key_idx]
            sample = [
                {"key": dict(zip(key_names, row[:-2], strict=True)), "left": row[-2], "right": row[-1]}
                for row in rows
            ]
            hints = [h for h in self._hints(i, t, where, affected) if h]
            out.append(ColumnProfile(column=names[i], affected=affected, examples=sample, hints=hints))
        return out

    def _hints(self, i: int, t: str, where: str, affected: int) -> list[str]:
        lv, rv = f"l{i}", f"r{i}"
        both = f"{where} AND {lv} IS NOT NULL AND {rv} IS NOT NULL"

        def share(matching: int, text: str) -> str | None:
            """Report a pattern if it explains every affected row, or at least half of them."""
            if matching == affected:
                return text
            if matching * 2 >= affected and matching:
                return f"{text} (on {matching:,} of {affected:,} rows)"
            return None

        hints: list[str | None] = []
        if is_string_type(t):
            n = self.scalar(
                f"SELECT count(*) {where} AND ({lv} IS NULL AND {rv} = '' OR {lv} = '' AND {rv} IS NULL)"
            )
            hints.append(share(n, "NULL vs empty string, see rule null_equals_empty_string"))
            n = self.scalar(f"SELECT count(*) {both} AND trim({lv}) = trim({rv})")
            hints.append(share(n, "whitespace-only differences, see rule trim_strings"))
            n = self.scalar(f"SELECT count(*) {both} AND lower({lv}) = lower({rv}) AND {lv} <> {rv}")
            hints.append(share(n, "case-only differences"))
        elif is_timestamp_type(t):
            diffs = self.sql(f"SELECT epoch({rv}) - epoch({lv}) AS d, count(*) {both} GROUP BY 1")
            whole_hours = [(d, n) for d, n in diffs if d and float(d) % 3600 == 0]
            n = sum(n for _, n in whole_hours)
            if len(whole_hours) == 1:
                hours = int(float(whole_hours[0][0]) // 3600)
                hints.append(share(n, f"shifted {hours:+d}h, likely a timezone issue"))
            elif whole_hours:
                hints.append(share(n, "shifted by whole hours, likely a timezone or DST issue"))
            n = self.scalar(
                f"SELECT count(*) {both} AND date_trunc('second', {lv}::TIMESTAMP) "
                f"= date_trunc('second', {rv}::TIMESTAMP)"
            )
            hints.append(share(n, "sub-second differences, see rule timestamp_precision"))
        elif is_numeric_type(t):
            offsets = self.sql(f"SELECT round(({rv} - {lv})::DOUBLE, 9) AS d, count(*) {both} GROUP BY 1")
            if len(offsets) == 1:
                d = float(offsets[0][0])
                hints.append(share(int(offsets[0][1]), f"constant offset {d:+g}"))
            rounding = None
            for k in range(5):
                n = self.scalar(f"SELECT count(*) {both} AND round({lv}::DOUBLE, {k}) = {rv}::DOUBLE")
                rounding = share(n, f"right is left rounded to {k} decimals")
                if rounding:
                    break
                n = self.scalar(f"SELECT count(*) {both} AND round({rv}::DOUBLE, {k}) = {lv}::DOUBLE")
                rounding = share(n, f"left is right rounded to {k} decimals")
                if rounding:
                    break
            hints.append(rounding)
        # NULL on one side only; for strings, '' vs NULL is already covered above.
        not_empty = f" AND {lv} <> ''" if is_string_type(t) else ""
        n = self.scalar(f"SELECT count(*) {where} AND {rv} IS NULL AND {lv} IS NOT NULL{not_empty}")
        hints.append(share(n, "NULL on the right only"))
        not_empty = f" AND {rv} <> ''" if is_string_type(t) else ""
        n = self.scalar(f"SELECT count(*) {where} AND {lv} IS NULL AND {rv} IS NOT NULL{not_empty}")
        hints.append(share(n, "NULL on the left only"))
        return [h for h in hints if h]

    def mismatches(self, max_rows: int) -> pa.Table:
        """Up to ``max_rows`` differing rows, keyed by the original (left) column names."""
        names = [c.name for c in self.cols]
        key_out = ", ".join(f"c{i} AS {q(names[i])}" for i in self.key_idx)
        name_list = "[" + ", ".join(_sql_str(nm) for nm in names) + "]"

        def struct(prefix: str) -> str:
            return "{" + ", ".join(f"{_sql_str(nm)}: {prefix}{i}" for i, nm in enumerate(names)) + "}"

        query = f"""
            SELECT * FROM (
                SELECT {key_out}, kind,
                       list_transform(changed_idx, lambda x: {name_list}[x + 1]) AS changed_columns,
                       has_l::INTEGER AS left_rows, has_r::INTEGER AS right_rows,
                       CASE WHEN has_l THEN {struct("l")} END AS "left",
                       CASE WHEN has_r THEN {struct("r")} END AS "right"
                FROM rowdiff
                UNION ALL BY NAME
                SELECT {key_out}, 'duplicate_key' AS kind, left_rows, right_rows FROM dups
            ) ORDER BY kind, {", ".join(q(names[i]) for i in self.key_idx)}
            LIMIT {int(max_rows)}"""
        return self.arrow(query)


def _plural(n: int, word: str) -> str:
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def diff(
    left: str,
    right: str,
    key: str | Sequence[str],
    *,
    columns: Sequence[str] | None = None,
    exclude: Iterable[str] = (),
    where: str | None = None,
    buckets: int = 1024,
    rename: dict[str, str] | None = None,
    rules: Rules | dict | None = None,
    config: Config | str | Path | None = None,
    max_rows: int = 10_000,
    name: str | None = None,
) -> DiffResult:
    """Diff two tables. ``left``/``right`` are table references, see SPEC.md section 2."""
    keys = [key] if isinstance(key, str) else list(key)
    if not keys:
        raise ConfigError("at least one key column is required")
    if buckets < 1:
        raise ConfigError("buckets must be >= 1")
    if not isinstance(config, Config):
        config = load_config(config)
    if isinstance(rules, dict):
        rules = Rules.from_dict(rules)
    rules = rules or Rules()

    lt = open_table(parse_table_ref(left, config))
    rt = open_table(parse_table_ref(right, config))

    schema = compare_schemas(lt.schema, rt.schema, keys, columns=columns, exclude=exclude, rename=rename)
    result = DiffResult(
        left=lt.label,
        right=rt.label,
        key=_key_names(lt.schema, keys),
        schema=schema,
        name=name,
    )

    if where is None and lt.metadata_row_count is not None and rt.metadata_row_count is not None:
        result.counts = CountResult(lt.metadata_row_count, rt.metadata_row_count, "metadata")

    engine = Engine()
    sides = {"l": (lt, [c.name for c in schema.columns]), "r": (rt, [c.right_name for c in schema.columns])}
    notes: dict[str, list[str]] = {"l": [], "r": []}
    remote: dict[str, RemoteChecksums] = {s: t.remote for s, (t, _) in sides.items() if t.remote is not None}
    if remote:
        for side, (t, names) in sides.items():
            engine.load_empty(side, t, names)
        types = engine.common_types(schema.columns, result.key, rules)
        for side, engine_of_side in list(remote.items()):
            request = ChecksumRequest(sides[side][1], types, engine.key_idx, buckets, rules, where)
            try:
                engine_of_side.prepare(request)
            except Unsupported as e:
                notes[side].append(f"checksums computed locally: {e}")
                del remote[side]
    for side, (t, names) in sides.items():
        if side not in remote:
            engine.load(side, t, names, where)
            notes[side][:0] = t.scan_notes

    engine.prepare(schema.columns, result.key, buckets, rules, portable=bool(remote))
    for side in sides:
        if side in remote:
            engine.set_aggregate(side, remote[side].checksums())
            notes[side].append(f"checksums computed by {remote[side].engine}")
        else:
            engine.aggregate(side)
    if result.counts is None:
        result.counts = CountResult(engine.aggregate_rows("l"), engine.aggregate_rows("r"), "scan")
    result.buckets = BucketResult(total=buckets, mismatched=engine.compare_buckets())

    if result.buckets.mismatched:
        mismatched = engine.mismatched_buckets()
        for side, engine_of_side in remote.items():
            fetched = engine.load_fetched(side, engine_of_side.fetch(mismatched), sides[side][1])
            engine.build_values(side, remote_bucket=True)
            notes[side].append(
                f"fetched {_plural(fetched, 'row')} ({_plural(len(mismatched), 'bucket')}) "
                f"from {engine_of_side.engine}"
            )
    result.notes = [f"left: {n}" for n in notes["l"]] + [f"right: {n}" for n in notes["r"]]
    if result.buckets.mismatched == 0:
        return result

    engine.diff_rows()
    counts = engine.row_counts()
    result.only_left = counts["only_left"]
    result.only_right = counts["only_right"]
    result.changed = counts["changed"]
    result.duplicate_keys = counts["duplicate_keys"]
    result.mismatches = engine.mismatches(max_rows)
    result.profiles = engine.profiles()
    return result


def diff_check(spec: CheckSpec, config: Config | str | Path | None = None) -> DiffResult:
    return diff(
        spec.left,
        spec.right,
        spec.key,
        columns=spec.columns,
        exclude=spec.exclude,
        where=spec.where,
        buckets=spec.buckets,
        rename=spec.rename,
        rules=spec.rules,
        config=config,
        name=spec.name,
    )
