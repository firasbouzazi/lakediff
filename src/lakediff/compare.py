"""The diff pipeline: schema -> counts -> bucketed checksums -> row diff -> column profiles."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from pathlib import Path

import duckdb
import pyarrow as pa

from lakediff.config import CheckSpec, Config, load_config, parse_table_ref
from lakediff.errors import ConfigError
from lakediff.normalize import Rules, classify_types
from lakediff.report import ColumnComparison, CountResult, DiffResult, SchemaResult
from lakediff.sources import OpenedTable, open_table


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
    """In-process DuckDB holding one materialized copy of each side's compared columns."""

    def __init__(self) -> None:
        self.con = duckdb.connect()

    def load(self, side: str, table: OpenedTable, columns: Sequence[str], where: str | None) -> None:
        read_cols = list(dict.fromkeys([*columns, *_where_columns(where, table.schema)]))
        reader = table.read(read_cols)
        src = f"{side}_src"
        self.con.register(src, reader)
        select = ", ".join(q(c) for c in columns)
        predicate = f" WHERE {where}" if where else ""
        try:
            self.con.execute(f"CREATE TABLE {side} AS SELECT {select} FROM {src}{predicate}")
        finally:
            self.con.unregister(src)

    def count(self, side: str) -> int:
        row = self.con.execute(f"SELECT count(*) FROM {side}").fetchone()
        return int(row[0]) if row else 0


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
    engine.load("l", lt, [c.name for c in schema.columns], where)
    engine.load("r", rt, [c.right_name for c in schema.columns], where)
    if result.counts is None:
        result.counts = CountResult(engine.count("l"), engine.count("r"), "scan")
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
