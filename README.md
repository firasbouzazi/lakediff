<p align="center">
  <img src="docs/logo.png" alt="lakediff" width="420">
</p>

<p align="center">
  <b>Diff any two lakehouse tables: Iceberg, Delta, Hive, any catalog, any cloud, without moving the data.</b>
</p>

<p align="center">
  <a href="https://github.com/firasbouzazi/lakediff/actions/workflows/ci.yml"><img src="https://github.com/firasbouzazi/lakediff/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License"></a>
</p>

lakediff compares two tables row by row, even when they live in different formats and catalogs,
and tells you *where* they differ and *why*: missing rows, duplicate keys, a timestamp column
shifted by one hour, amounts rounded, NULLs turned into empty strings. Built for validating
migrations (Hive to Delta, Delta to Iceberg, on-prem to cloud) and replications.

![demo](docs/demo.gif) <!-- placeholder: GIF of `make demo` -->

> Status: v0.1, early. Iceberg (PyIceberg catalogs) and Delta (by path) are supported today;
> Hive, Unity Catalog, Glue and S3 Tables are on the [roadmap](#roadmap).

## Quickstart

```bash
uv tool install git+https://github.com/firasbouzazi/lakediff
```

```bash
cat > lakediff.yml <<'EOF'
catalogs:
  prod: {format: iceberg, type: rest, uri: https://catalog.example.com, credential: "${ICEBERG_CREDENTIAL}"}
  lake: {format: delta, type: path}
EOF
```

```bash
lakediff prod.sales.orders lake:s3://lake/orders --key order_id
```

Exit code `0` means identical, `1` differences, `2` error, so it drops straight into CI or an
Airflow task.

### Try the demo (Docker)

```bash
git clone https://github.com/firasbouzazi/lakediff && cd lakediff
```

```bash
make demo    # docker compose up (SeaweedFS S3 + Iceberg REST catalog), seed, diff
```

```bash
make down
```

The seed script (`demo/seed.py`) writes `sales.orders` (100,000 rows) to Iceberg and copies it to
Delta with five planted bugs: 5 missing rows, one duplicated key, `created_at` shifted +1h on
30 rows, `amount` rounded to one decimal on 25 rows (one was already rounded, hence 24 below),
and NULL written as `''` in `coupon_code`. Output of `make demo`:

```
== 1. Raw diff: Iceberg sales.orders vs its Delta copy
demo_iceberg.sales.orders@snapshot=4432951600557947036 vs demo_delta:s3://lake/orders@version=1
PASS  schema identical (6 columns)
DIFF  100,000 vs 99,996 rows (-4, metadata)
DIFF  1,024 / 1,024 buckets differ -> 84,962 rows
      5 only in left, 84,956 changed, 1 duplicate key
WARN  `amount` differs on 24 rows  <- right is left rounded to 1 decimals
      e.g. order_id=80002: 277.78 -> 277.8
WARN  `created_at` differs on 30 rows  <- shifted +1h, likely a timezone issue
      e.g. order_id=60001: 2024-01-26 16:40:00 -> 2024-01-26 17:40:00
WARN  `coupon_code` differs on 84,945 rows  <- NULL vs empty string, see rule null_equals_empty_string
      e.g. order_id=1: NULL -> ''
DIFF  tables differ

== 2. Check file with rule null_equals_empty_string (demo/checks/orders.yml)
orders: demo_iceberg.sales.orders@snapshot=4432951600557947036 vs demo_delta:s3://lake/orders@version=1
PASS  schema identical (6 columns)
DIFF  100,000 vs 99,996 rows (-4, metadata)
DIFF  56 / 1,024 buckets differ -> 60 rows
      5 only in left, 54 changed, 1 duplicate key
WARN  `amount` differs on 24 rows  <- right is left rounded to 1 decimals
      e.g. order_id=80002: 277.78 -> 277.8
WARN  `created_at` differs on 30 rows  <- shifted +1h, likely a timezone issue
      e.g. order_id=60001: 2024-01-26 16:40:00 -> 2024-01-26 17:40:00
DIFF  tables differ

1 check: 0 identical, 1 different, 0 errors
```

The second run applies `null_equals_empty_string`: once the target's NULL convention is accepted,
only 56 of 1,024 buckets differ, and the row-level step runs on those buckets alone.

Without Docker, `uv run python demo/seed.py --local /tmp/demo` writes the same tables to a local
SQLite Iceberg catalog and a local Delta path.

## Configuration

`lakediff.yml` declares catalogs. Tables are referenced as `catalog.namespace.table` (Iceberg)
or `catalog:path` (Delta); `delta:<path>` works without any config.

```yaml
catalogs:
  prod_iceberg:
    format: iceberg
    type: rest                    # any PyIceberg catalog type; other keys are passed to PyIceberg
    uri: https://catalog.example.com
    credential: "${ICEBERG_CREDENTIAL}"
  lake:
    format: delta
    type: path
    storage_options: {AWS_REGION: eu-west-1}   # passed to delta-rs
```

Secrets come only from environment variables (`${VAR}`) or the standard AWS credential chain
(`AWS_PROFILE`, instance roles, ...). A literal value in a secret-looking key (`credential`,
`token`, `*secret*`, `*password*`, ...) is rejected.

Pin versions with `@snapshot=<id>` (Iceberg), `@version=<n>` (Delta) or `@ts=<iso8601 with offset>`
(both). The resolved version is always printed, so a report says exactly what was compared.

Check files (`lakediff run checks/`) declare one diff each:

```yaml
name: orders
left: prod_iceberg.sales.orders
right: lake:s3://lake/orders
key: [order_id]
exclude: [etl_loaded_at]
where: "created_at >= TIMESTAMP '2024-01-01'"
rename: {amount: amount_eur}          # left name -> right name
rules:
  null_equals_empty_string: true
  trim_strings: false
  float_tolerance: 0.01
  timestamp_precision: ms             # s | ms | us
  timezone: Europe/Paris              # zone of naive timestamps; everything is compared in UTC
```

The same options exist on the command line (`--exclude`, `--where`, `--rename a=b`,
`--rule float_tolerance=0.01`, `--json`).

### Python API

```python
from lakediff import diff

r = diff("prod_iceberg.sales.orders", "lake:s3://lake/orders", key="order_id", config="lakediff.yml")
r.identical  # False
print(r.summary())
r.mismatches  # pyarrow.Table: key, kind, changed_columns, left_rows, right_rows, left, right
r.to_dict()  # everything, JSON-ready
```

## How it works

1. **Read each side with its own reader.** PyIceberg for Iceberg, delta-rs (DataFusion scan) for
   Delta. Iceberg position delete files and Delta deletion vectors are applied by those readers,
   so lakediff sees the rows a query engine would see, not the raw Parquet files.
2. **Schema.** Columns are matched by name (after renames). Each type change is classified as
   widened (int to bigint), narrowed, compatible (timestamp vs timestamptz) or incompatible.
   Both sides are cast to a common type before hashing.
3. **Row counts** come from metadata when the metadata is exact (no delete files, stats on every
   file); otherwise lakediff counts the rows.
4. **Bucketed checksums.** Every row goes to `bucket = hash(key) % N` (N = 1024 by default). Per
   bucket and side, lakediff computes the row count and the sum of the normalized row hashes.
   A sum ignores row order and counts duplicates. If all buckets match, lakediff stops there.
5. **Row-level diff only inside mismatched buckets**: rows only on one side, changed rows with
   the list of changed columns, duplicate keys.
6. **Column profiles** for changed columns: affected rows, examples, and pattern hints (constant
   offset, rounding, whole-hour shifts, sub-second differences, NULL vs empty string, whitespace,
   case).

**Why not compare physical partitions or files?** Two copies of a table almost never share a
layout. Iceberg and Delta partition, compact and order data differently, and a migration usually
changes all of that. Buckets derived from the key are the same on both sides whatever the layout.

**Where the compute runs.** lakediff reads tables in place: nothing is exported, copied to a
staging area or written back (it is read-only on both sides). In v0.1 the hashing runs in an
in-process DuckDB, so the column values do stream to the machine running lakediff; run it close
to the data (same region or VPC) for large tables. Pushing the hashing step down to the engine
that already sits next to the data (Athena, Databricks SQL, Trino) is the main roadmap item: only
1024 (count, checksum) pairs per side would then leave the warehouse.

## Comparison

How lakediff relates to neighbouring tools, based on their own documentation:

| | lakediff | [reladiff](https://github.com/erezsh/reladiff) | [datadiffer](https://socket.dev/pypi/package/datadiffer) | [lakeFS diff](https://lakefs.io/blog/iceberg-data-diff/) |
|---|---|---|---|---|
| What it compares | two tables in any supported format/catalog | two tables in SQL databases | two tables (local files, some warehouses) | the same table on two lakeFS refs |
| Reads Iceberg/Delta natively, with deletes | yes (PyIceberg, delta-rs) | only through a SQL engine that can read them | not as table formats (Parquet, CSV, DuckDB) | Iceberg via a Spark extension, Delta via a server plugin |
| Across formats (Iceberg vs Delta) | yes | if one engine can query both | no | no |
| Where hashing runs | local DuckDB (pushdown on roadmap) | pushed down to each database | local or warehouse | Spark / lakeFS server |
| Algorithm | key-hash buckets, row diff in mismatched buckets | recursive segment checksums, or a join in one database | join-based diff | `EXCEPT` queries (Iceberg), table history (Delta) |
| Explains differences | pattern hints per column | no | which columns and slices changed | no |
| Maturity | v0.1 | mature fork of Datafold's data-diff | young | part of a mature product |

Choose reladiff if both tables already sit in SQL databases and you need pushdown today. Choose
lakeFS if your data is versioned in lakeFS and you are comparing branches. lakediff is aimed at
cross-format, cross-catalog lakehouse validation.

## Limitations (v0.1)

- Iceberg equality deletes cannot be read by PyIceberg: lakediff stops with exit code 2 rather
  than report wrong results. Iceberg v3 deletion vectors are not supported yet.
- Delta tables are referenced by path only (no Unity Catalog yet).
- Nested types are compared as values; type changes inside them are not classified.
- `where` is applied after reading, not pushed down to the readers.

## Roadmap

- Hive / Cloudera (Hive Metastore + ORC/Parquet), Unity Catalog, AWS Glue, S3 Tables
- Pushdown of the bucket checksums to Athena, Databricks SQL and Trino
- Predicate and column pushdown for `where`
- Airflow operator and a GitHub Action
- HTML report

## Development

```bash
make install   # uv sync
```

```bash
make lint      # ruff check + format check
```

```bash
make test      # unit tests + integration tests on local Iceberg (SQLite catalog) and Delta tables
```

See [SPEC.md](SPEC.md) for the v0.1 specification.

## License

Apache-2.0
