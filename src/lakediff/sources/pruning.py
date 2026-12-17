"""Partition pruning: which partitions can hold rows matching a ``where`` predicate.

``where`` is applied to the rows after reading, so pruning only has to be sound: never skip a
partition that holds a matching row. The predicate is parsed by DuckDB and split on its
top-level ``AND``. Each term that references partition columns only is constant within a
partition; evaluated on the partition's values, a term that is not TRUE filters out every row
of that partition, so the partition can be skipped. Other terms are left to the row filter.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from typing import Any

import duckdb
import pyarrow as pa

# Functions whose value can change between calls: a term using them is not constant per partition.
_VOLATILE = {"random", "setseed", "gen_random_uuid", "uuid", "uuidv4", "uuidv7", "nextval"}
_PREFIX = "SELECT * FROM __partitions WHERE "


def _nodes(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        yield node
        for v in node.values():
            yield from _nodes(v)
    elif isinstance(node, list):
        for v in node:
            yield from _nodes(v)


def _conjuncts(node: dict[str, Any]) -> list[dict[str, Any]]:
    if node.get("type") == "CONJUNCTION_AND":
        return [c for child in node["children"] for c in _conjuncts(child)]
    return [node]


def _only_partition_columns(node: dict[str, Any], partition_columns: set[str]) -> bool:
    referenced = False
    for n in _nodes(node):
        cls = str(n.get("class", ""))
        if cls == "SUBQUERY" or n.get("type") == "SUBQUERY":
            return False
        if cls == "FUNCTION" and str(n.get("function_name", "")).lower() in _VOLATILE:
            return False
        if cls == "COLUMN_REF":
            names = n.get("column_names") or []
            if not names or str(names[-1]).lower() not in partition_columns:
                return False
            referenced = True
    return referenced


def parse_where(
    con: duckdb.DuckDBPyConnection, where: str
) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
    """Parse ``where`` with DuckDB: (the parsed statement, its top-level AND terms), or None."""
    parsed = json.loads(con.execute("SELECT json_serialize_sql(?)", [_PREFIX + where]).fetchall()[0][0])
    if parsed.get("error") or len(parsed.get("statements", [])) != 1:
        return None  # the row filter reports the error
    node = parsed["statements"][0]["node"]
    if node.get("type") != "SELECT_NODE" or not node.get("where_clause"):
        return None
    return parsed, _conjuncts(node["where_clause"])


def render_terms(con: duckdb.DuckDBPyConnection, parsed: dict[str, Any], terms: list[dict[str, Any]]) -> str:
    """``SELECT * FROM __partitions WHERE <terms joined by AND>`` (DuckDB SQL)."""
    node = parsed["statements"][0]["node"]
    where_clause = node["where_clause"]
    if len(terms) == 1:
        node["where_clause"] = terms[0]
    else:
        node["where_clause"] = {**where_clause, "type": "CONJUNCTION_AND", "children": terms}
    try:
        return str(con.execute("SELECT json_deserialize_sql(?::JSON)", [json.dumps(parsed)]).fetchall()[0][0])
    finally:
        node["where_clause"] = where_clause


def predicate_text(sql: str) -> str:
    """The predicate of a query built by render_terms."""
    return sql[len(_PREFIX) :] if sql.startswith(_PREFIX) else sql.split(" WHERE ", 1)[-1]


def partition_filter(con: duckdb.DuckDBPyConnection, where: str, partition_columns: set[str]) -> str | None:
    """``SELECT * FROM __partitions WHERE <terms of where on partition columns only>``, or None."""
    result = parse_where(con, where)
    if result is None:
        return None
    parsed, conjuncts = result
    terms = [t for t in conjuncts if _only_partition_columns(t, partition_columns)]
    return render_terms(con, parsed, terms) if terms else None


def has_partition_terms(where: str, partition_columns: set[str]) -> bool:
    """Whether ``where`` has a top-level term on partition columns only (worth listing partitions)."""
    con = duckdb.connect()
    try:
        return partition_filter(con, where, {c.lower() for c in partition_columns}) is not None
    finally:
        con.close()


def select_partitions(
    where: str | None, fields: Sequence[pa.Field], values: Sequence[dict[str, pa.Scalar]]
) -> list[int] | None:
    """Indexes of the partitions that can hold rows matching ``where``; None to read them all."""
    if not where or not fields or not values:
        return None
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'").fetchall()  # as the diff engine
        query = partition_filter(con, where, {f.name.lower() for f in fields})
        if query is None:
            return None
        columns = {f.name: pa.array([v[f.name].as_py() for v in values], f.type) for f in fields}
        columns["__partition_index"] = pa.array(range(len(values)), pa.int64())
        con.register("__partitions", pa.table(columns))
        try:
            rows = con.execute(query).fetchall()
        except duckdb.Error:
            return None  # e.g. a type error: let the row filter report it
        index = list(columns).index("__partition_index")
        return sorted(r[index] for r in rows)
    finally:
        con.close()
