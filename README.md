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

> Status: early. Iceberg (PyIceberg catalogs), Delta (by path or from Unity Catalog), Hive
> (Hive Metastore, with HiveServer2 for ACID tables and views) and AWS Glue (Iceberg, Delta and
> Hive-format tables) are supported today; S3 Tables is on the [roadmap](#roadmap).

## Install

Requires Python 3.11+.

```bash
uv tool install git+https://github.com/firasbouzazi/lakediff
```

or with pip:

```bash
pip install git+https://github.com/firasbouzazi/lakediff
```

Optional extras: `glue` (AWS Glue catalogs), `trino` (checksums computed by Trino),
`hive-kerberos`, e.g. `pip install 'lakediff[trino] @ git+https://github.com/firasbouzazi/lakediff'`.

## Usage guide

### 1. Declare your catalogs

Create `lakediff.yml` in the directory you run lakediff from (or pass `--config path`):

```yaml
catalogs:
  prod_iceberg:
    format: iceberg
    type: rest                     # any PyIceberg catalog type; rest and sql are tested
    uri: https://catalog.example.com
    warehouse: s3://warehouse/
    credential: "${ICEBERG_CREDENTIAL}"
    # checksums: trino             # have Trino compute the checksums (needs a trino block)
  lake:
    format: delta
    type: path
    storage_options:               # passed to delta-rs
      AWS_REGION: eu-west-1
  cdh:
    format: hive
    uri: thrift://metastore.example.com:9083
    kerberos: true                 # uses your Kerberos ticket (kinit); needs lakediff[hive-kerberos]
    storage_options:               # for s3/s3a table locations
      AWS_REGION: eu-west-1
    hiveserver2:                   # optional: for ACID tables, views and other formats
      host: hs2.example.com
      port: 10000
      auth: GSSAPI                 # GSSAPI (Kerberos) | LDAP | PLAIN | NOSASL
      # user: ${HS2_USER}          # LDAP / PLAIN
      # password: ${HS2_PASSWORD}
      use_ssl: true
    # checksums: hiveserver2       # have HiveServer2 compute the checksums (see Hive tables)
  dbx:
    format: unity                  # Databricks or the open-source Unity Catalog server
    uri: https://dbc-1234abcd.cloud.databricks.com
    token: ${DATABRICKS_TOKEN}     # or client_id/client_secret for a service principal
    storage_options:               # merged under the temporary credentials Unity Catalog vends
      AWS_REGION: eu-west-1
    # checksums: databricks_sql    # have a SQL warehouse compute the checksums
    # warehouse_id: 1234567890abcdef
  aws:
    format: glue                   # needs lakediff[glue]
    region: eu-west-1
    # profile: analytics           # an AWS profile; default: the standard credential chain
    # catalog_id: "123456789012"   # another account's Data Catalog
```

- Keys other than `format` are passed to PyIceberg as catalog properties (`s3.endpoint`,
  `s3.region`, ...). Use `name:` if the catalog's PyIceberg name differs from its alias here.
- Secrets come only from environment variables (`${VAR}`) or the standard AWS credential chain
  (`AWS_PROFILE`, instance roles, ...). A literal value in a secret-looking key (`credential`,
  `token`, `*secret*`, `*password*`, ...) is rejected.
- Delta tables need no catalog: `delta:/path/or/s3://uri` always works.
- Unity Catalog resolves a table to its storage location and vends read-only temporary
  credentials for it. See [Unity Catalog tables](#unity-catalog-tables).
- Hive tables are read from their files (Parquet, ORC, text) when possible, with the metastore
  schema as the source of truth, and through HiveServer2 otherwise. Supported locations:
  `file:`, `s3:`/`s3a:`, `hdfs:` (needs libhdfs and a Hadoop classpath on the machine running
  lakediff) and `gs:`. See [Hive tables](#hive-tables).

### 2. Diff two tables

```bash
lakediff prod_iceberg.sales.orders lake:s3://lake/orders --key order_id
```

Tables are referenced as `catalog.namespace.table` (Iceberg), `catalog.database.table` (Hive and
Glue), `catalog.uc_catalog.schema.table` (Unity Catalog) or `catalog:path` (Delta). A Cloudera Hive to
Databricks migration check looks like:

```bash
lakediff cdh.sales.orders dbx.main.sales.orders --key order_id
```


Use several `--key` options (or `--key a,b`) for a composite key.

Example output for a Delta copy of an Iceberg table with a few planted bugs, run with
`--rule null_equals_empty_string=true` (without it, a `coupon_code` NULL vs `''` difference is also reported):

```
prod_iceberg.sales.orders@snapshot=4432951600557947036 vs lake:s3://lake/orders@version=1
PASS  schema identical (6 columns)
DIFF  100,000 vs 99,996 rows (-4, metadata)
DIFF  56 / 1,024 buckets differ -> 60 rows
      5 only in left, 54 changed, 1 duplicate key
WARN  `amount` differs on 24 rows  <- right is left rounded to 1 decimals
      e.g. order_id=80002: 277.78 -> 277.8
WARN  `created_at` differs on 30 rows  <- shifted +1h, likely a timezone issue
      e.g. order_id=60001: 2024-01-26 16:40:00 -> 2024-01-26 17:40:00
DIFF  tables differ
```

Exit codes: `0` identical, `1` differences found, `2` error (bad config, table not found,
unsupported feature).

### 3. Pin versions

```bash
lakediff prod_iceberg.sales.orders@snapshot=8421 lake:s3://lake/orders@version=12 --key order_id
```

`@snapshot=<id>` (Iceberg), `@version=<n>` (Delta), or `@ts=2024-06-01T00:00:00+00:00` for the
latest snapshot/version at that time. The resolved version is always printed, so every report
says exactly what was compared. Hive tables have no versions: they are reported as
`@unversioned`, i.e. read as they are at the time of the diff.

### 4. Tune the comparison

| Option | Effect |
|---|---|
| `--exclude col` | leave a column out (e.g. load timestamps) |
| `--columns a,b` | compare only these columns (plus the key) |
| `--where "country = 'FR'"` | SQL predicate applied to both sides |
| `--rename amount=amount_eur` | column renamed on the right side |
| `--buckets 4096` | more buckets: smaller row-level step when there are many differences |
| `--rule NAME=VALUE` | normalization rule, see below |

Normalization rules, applied identically to both sides:

| Rule | Default | Effect |
|---|---|---|
| `null_equals_empty_string` | `false` | `''` and NULL compare equal |
| `trim_strings` | `false` | ignore leading/trailing whitespace |
| `float_tolerance` | none | floats equal within this absolute tolerance |
| `timestamp_precision` | none | truncate timestamps to `s`, `ms` or `us` |
| `timezone` | `UTC` | zone in which naive timestamps are interpreted; all timestamps are compared in UTC |

The hints tell you which rule fits: `NULL vs empty string, see rule null_equals_empty_string`.
Apply a rule only once you have decided the difference is acceptable.

### 5. Save checks as files

For repeatable validation, put one check per YAML file in a directory:

```yaml
# checks/orders.yml
name: orders
left: prod_iceberg.sales.orders
right: lake:s3://lake/orders
key: [order_id]
exclude: [etl_loaded_at]
where: "created_at >= TIMESTAMP '2024-01-01'"
rename: {amount: amount_eur}
rules:
  null_equals_empty_string: true
  float_tolerance: 0.01
```

```bash
lakediff run checks/
```

`run` exits with the worst result across all checks.

### 6. Use it in CI or Airflow

Add `--json` for machine-readable output (counts, per-column profiles, and the mismatching rows,
up to `--max-rows`, default 10,000). Because of the exit codes, a failing check fails the job.
For example, as a task that gates a migration:

```python
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("validate_orders_migration", schedule=None):
    BashOperator(
        task_id="lakediff_orders",
        bash_command="lakediff run /opt/checks/ --config /opt/checks/lakediff.yml",
    )
```

### 7. Python API

```python
from lakediff import diff

r = diff("prod_iceberg.sales.orders", "lake:s3://lake/orders", key="order_id", config="lakediff.yml")
r.identical  # False
print(r.summary())
r.mismatches  # pyarrow.Table: key, kind, changed_columns, left_rows, right_rows, left, right
r.to_dict()  # everything, JSON-ready
```

`kind` is one of `only_left`, `only_right`, `changed`, `duplicate_key`.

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

**Filtering with where.** `where` is always applied by DuckDB to every row read, so whatever a
reader skips can never change the result. To read less, lakediff also hands the reader the parts
of `where` it can translate exactly: the terms joined by a top-level `AND` that compare a column
with a literal (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `BETWEEN`, `IS [NOT] NULL`, and
`OR` of those). PyIceberg and delta-rs then skip files using their column statistics and
partition values; Hive tables skip partitions (see [Hive tables](#hive-tables)). The report says
what was pushed:

```
$ lakediff ice.sales.orders delta:delta_orders --key order_id --where "order_date >= '2024-03-01'"
ice.sales.orders@snapshot=2947591838306262260 vs delta:delta_orders@version=11
PASS  schema identical (3 columns)
PASS  14,000 rows on both sides (scan)
      left: where pushed to the Iceberg scan: (order_date >= '2024-03-01')
      right: where pushed to the Delta scan: (order_date >= '2024-03-01')
PASS  all 1,024 buckets match
PASS  identical
```

A term is pushed only when the reader compares like DuckDB: integer columns take integer
literals, decimal literals must fit the column's scale, 32-bit float columns are never pushed, and
a timestamp literal for a timestamp-with-time-zone column is read as UTC (lakediff's time zone).

**Why not compare physical partitions or files?** Two copies of a table almost never share a
layout. Iceberg and Delta partition, compact and order data differently, and a migration usually
changes all of that. Buckets derived from the key are the same on both sides whatever the layout.

**Where the compute runs.** lakediff reads tables in place: nothing is exported, copied to a
staging area or written back (it is read-only on both sides). In v0.1 the hashing runs in an
in-process DuckDB, so the column values do stream to the machine running lakediff; run it close
to the data (same region or VPC) for large tables. For Hive tables, HiveServer2 can compute the
checksums itself: only the 1,024 bucket totals and the rows of the buckets that differ leave the
cluster (see [Checksums computed by HiveServer2](#checksums-computed-by-hiveserver2)); for Unity
Catalog tables, a Databricks SQL warehouse can (see
[Checksums computed by Databricks SQL](#checksums-computed-by-databricks-sql)); for Hive and
Iceberg tables, Trino can (see [Checksums computed by Trino](#checksums-computed-by-trino)).
Athena is next.

## Comparison

How lakediff relates to neighbouring tools, based on their own documentation:

| | lakediff | [reladiff](https://github.com/erezsh/reladiff) | [datadiffer](https://socket.dev/pypi/package/datadiffer) | [lakeFS diff](https://lakefs.io/blog/iceberg-data-diff/) |
|---|---|---|---|---|
| What it compares | two tables in any supported format/catalog | two tables in SQL databases | two tables (local files, some warehouses) | the same table on two lakeFS refs |
| Reads Iceberg/Delta natively, with deletes | yes (PyIceberg, delta-rs) | only through a SQL engine that can read them | not as table formats (Parquet, CSV, DuckDB) | Iceberg via a Spark extension, Delta via a server plugin |
| Reads Hive Metastore tables | yes, from their files, or HiveServer2 for ACID tables and views | through a SQL engine (Hive, Trino, ...) | not documented | no |
| Across formats (Iceberg vs Delta) | yes | if one engine can query both | no | no |
| Where hashing runs | local DuckDB, or pushed to HiveServer2, Databricks SQL or Trino | pushed down to each database | local or warehouse | Spark / lakeFS server |
| Algorithm | key-hash buckets, row diff in mismatched buckets | recursive segment checksums, or a join in one database | join-based diff | `EXCEPT` queries (Iceberg), table history (Delta) |
| Explains differences | pattern hints per column | no | which columns and slices changed | no |
| Maturity | v0.1 | mature fork of Datafold's data-diff | young | part of a mature product |

Choose reladiff if both tables already sit in SQL databases and you need pushdown today. Choose
lakeFS if your data is versioned in lakeFS and you are comparing branches. lakediff is aimed at
cross-format, cross-catalog lakehouse validation.

## Hive tables

lakediff picks a route per table, set by `read:` on the catalog:

| `read:` | Parquet, ORC, text tables | ACID tables, views, Avro and other formats |
|---|---|---|
| `auto` (default) | files | HiveServer2 |
| `files` | files | rejected |
| `hiveserver2` | HiveServer2 | HiveServer2 |

Transactional (ACID) tables, including insert-only ones, are always read through HiveServer2:
their base and delta directories cannot be read correctly without the metastore's transaction
state. lakediff runs `SELECT <columns> FROM db.table`, so updates and deletes are applied by Hive.
Without a `hiveserver2` block those tables are rejected with an explanation. Use
`read: hiveserver2` when the files are not reachable from where lakediff runs.

Reading ACID tables needs HiveServer2 to use the `DbTxnManager`, which is the default on Cloudera
CDP. If it does not, set it for lakediff's sessions with
`session_config: {hive.support.concurrency: "true", hive.txn.manager: org.apache.hadoop.hive.ql.lockmgr.DbTxnManager}`
(the server must allow these settings).

Reading from files:

- The metastore schema wins: file columns are matched by name (case-insensitive) and cast to the
  declared types; columns added after a file was written read as NULL; old ORC files with
  `_col0, _col1, ...` names are matched by position; `char(n)` values are right-trimmed.
- Each partition is read from its own location, so partitions outside the table directory and
  per-partition formats work. Partition columns get their declared types;
  `__HIVE_DEFAULT_PARTITION__` is NULL.
- Text tables (`LazySimpleSerDe`) honour `field.delim` and `serialization.null.format`; short
  rows are padded with NULL and values that do not parse become NULL, as Hive does. Gzip and
  other compressed text files are detected by extension.
- Files and directories starting with `.` or `_` (`_SUCCESS`, `.hive-staging*`) are ignored;
  subdirectories such as `HIVE_UNION_SUBDIR_1` are read.
- Row counts are always scanned: Hive statistics can be stale.

Partition pruning: with `where`, lakediff reads only the partitions that can hold matching rows,
on both routes, and the report says so (`left: read 2 of 30 partitions (where)`). The terms of
`where` joined by a top-level `AND` that use partition columns only are evaluated on each
partition's values; any other term (on data columns, or an `OR` mixing both) is left to the row
filter, so pruning never changes the result:

With partition columns `dt` and `country`:

| `where` | used to prune |
|---|---|
| `dt >= '2024-01-01' AND amount > 0` | `dt >= '2024-01-01'` |
| `dt = '2024-01-01' OR amount > 0` | nothing: every partition is read |
| `country IN ('FR', 'DE') AND dt LIKE '2024-%'` | both terms |

Through HiveServer2 the matching partitions are sent as a `WHERE` built from their values (your
predicate is not translated to HiveQL); above 1,000 partitions the whole table is read.

Reading through HiveServer2:

- Values are fetched as text (complex types as JSON) and converted to the metastore's declared
  types with the same rules as text files, so both routes give identical results. HiveServer2
  returns the default partition of a string column as `__HIVE_DEFAULT_PARTITION__`; lakediff
  reads it as NULL, as from files.
- Rows are fetched in batches of 10,000 (`batch_size:` in the `hiveserver2` block). The whole
  table goes over the HiveServer2 connection, which is slower than reading files: use it for the
  tables that need it.

### Checksums computed by HiveServer2

Reading a large Hive table means moving every row to the machine running lakediff. With
`checksums: hiveserver2` on the catalog (it needs the `hiveserver2` block), HiveServer2 computes
the bucket checksums of the catalog's tables in one query; only 1,024 bucket totals come back,
then the rows of the buckets that differ. The other side is read and hashed locally as usual.
It runs a cluster job, so it is opt-in (default `checksums: local`).

```yaml
  cdh:
    format: hive
    uri: thrift://metastore.example.com:9083
    checksums: hiveserver2
    hiveserver2:
      host: hs2.example.com
      auth: GSSAPI
```

```
$ lakediff cdh.bench.orders delta:orders_delta --key order_id
cdh.bench.orders@unversioned vs delta:orders_delta@version=0
PASS  schema identical (6 columns)
PASS  1,000,000 rows on both sides (scan)
      left: checksums computed by HiveServer2
      left: fetched 971 rows (1 bucket) from HiveServer2
DIFF  1 / 1,024 buckets differ -> 1 row
      1 changed
WARN  `amount` differs on 1 row  <- NULL on the right only
      e.g. order_id=424242: 971.83 -> NULL
DIFF  tables differ
```

How both engines agree: the checksum is defined on text that Hive and DuckDB both produce (the
value printed per type, then md5), see SPEC.md section 12. If the two engines print an equal value
differently (for example a timestamp with nanoseconds, which lakediff reads to the microsecond),
that bucket only looks different: its rows are fetched and compared locally, so the result is
never wrong. With `where`, the predicate must translate to HiveQL exactly (column-vs-literal terms
only), otherwise lakediff reads the table itself and says why
(`left: checksums computed locally: ...`); so do tables whose compared columns include arrays,
maps or structs (use `columns:` or `exclude:` to leave them out).

Measured on one machine with the Hive 4 test containers, 1,000,000 rows, one changed:

| Hive side | time | what crosses the network |
|---|---|---|
| files read directly (`read: auto`) | 1.0 s | every row, from the files |
| through HiveServer2 (`read: hiveserver2`) | 36.1 s | every row, over Thrift |
| `checksums: hiveserver2` | 14.5 s | 1,024 totals + 971 rows |

The Hive query took 10.8 s of that on a single container; on a cluster it runs in parallel next
to the data. Use it when the files are not reachable from where lakediff runs, for ACID tables
(which always go through HiveServer2), or when the table is too large to move.

### Checksums computed by Trino

With `checksums: trino` and a `trino` block, a Trino (or Starburst) cluster computes the bucket
checksums of a `hive` or `iceberg` catalog's tables, with the same definition as HiveServer2 and
Databricks SQL. `trino.catalog` names the Trino catalog that serves the same metastore or Iceberg
catalog; tables map by name (`cdh.sales.orders` is `hive.sales.orders` in Trino). Install the
extra: `pip install 'lakediff[trino]'`.

```yaml
  lake_iceberg:
    format: iceberg
    type: rest
    uri: https://catalog.example.com
    checksums: trino
    trino:
      host: trino.example.com
      port: 443
      http_scheme: https            # default http (port 8080)
      catalog: iceberg              # the Trino catalog serving these tables
      user: lakediff
      password: ${TRINO_PASSWORD}   # basic auth; or token: ${TRINO_TOKEN} (JWT); https only
      session_properties: {}        # passed as they are
```

The user needs `SELECT` on the table. Iceberg queries read exactly the snapshot lakediff
resolved (`FOR VERSION AS OF <id>`), so `@snapshot=` and `@ts=` pins hold. For Hive catalogs
lakediff sets the session property `<catalog>.timestamp_precision = 'NANOSECONDS'`: Trino's Hive
connector reads timestamps to the millisecond otherwise. If a timestamp column is still read with
fewer digits than lakediff reads (a `session_properties` value wins), that table is read locally,
with a note.

A Hive table migrated to Iceberg by Trino (`CREATE TABLE ... AS SELECT`), then one amount set to
NULL; 1,000,000 rows, both sides computed remotely:

```
$ lakediff cdh.bench.orders ice.bench.orders --key order_id
cdh.bench.orders@unversioned vs ice.bench.orders@snapshot=4982288245381957702
PASS  schema compatible (1 type compatible)
      `created_at` timestamp[us] -> timestamp[us, tz=UTC] (compatible)
PASS  1,000,000 rows on both sides (scan)
      left: checksums computed by HiveServer2
      left: fetched 971 rows (1 bucket) from HiveServer2
      right: checksums computed by Trino
      right: fetched 971 rows (1 bucket) from Trino
DIFF  1 / 1,024 buckets differ -> 1 row
      1 changed
WARN  `amount` differs on 1 row  <- NULL on the right only
      e.g. order_id=424242: 971.83 -> NULL
DIFF  tables differ
```

Measured with the test containers (Hive 4, Trino 478, one machine):

| Hive side | Iceberg side | time |
|---|---|---|
| files read directly | files read directly | 1.5 s |
| `checksums: hiveserver2` | `checksums: trino` | 20.2 s |
| `checksums: trino` | `checksums: trino` | 11.4 s |

Local reads win on one machine; the remote modes are for tables too large to move, or files
lakediff cannot reach. The checked values are the ones Trino reads. A migration through Trino
without the timestamp session property keeps only milliseconds; lakediff reports those rows as
changed. Falls back to a local read, with a note: `time`, `uuid`, `json` and nested columns, and
`where` predicates that do not translate exactly.

## Unity Catalog tables

lakediff reads Delta tables registered in Unity Catalog, on Databricks or the open-source server,
with delta-rs: deletion vectors are applied and `@version=` / `@ts=` pins work as for Delta by
path.

- **Authentication:** `token` (a personal access token or any OAuth access token), or
  `client_id` and `client_secret` for a service principal (OAuth machine-to-machine). Both come
  from `${VAR}` only. Without either, no credentials are sent (open-source server without auth).
- **Storage credentials:** by default lakediff asks Unity Catalog for read-only temporary
  credentials for the table (credential vending). AWS and Azure (SAS or Entra ID token) are
  supported. On Databricks this needs external data access enabled on the metastore and the
  `EXTERNAL USE SCHEMA` privilege on the schema; a refusal says so. Set
  `credential_vending: false` to use `storage_options` and the machine's own credentials instead.
- **Tables:** managed and external Delta tables, UniForm included. Views, materialized views,
  streaming tables and foreign tables are rejected. So are managed Iceberg tables: read those with
  an `iceberg` catalog on Unity Catalog's Iceberg REST endpoint:

  ```yaml
  dbx_iceberg:
    format: iceberg
    type: rest
    uri: https://dbc-1234abcd.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest
    warehouse: main                # the Unity Catalog catalog
    token: ${DATABRICKS_TOKEN}
  ```

### Checksums computed by Databricks SQL

With `checksums: databricks_sql` and a `warehouse_id`, a Databricks SQL warehouse computes the
bucket checksums of the catalog's tables, with the same definition as HiveServer2, so a Cloudera
Hive table and its Databricks copy can be compared without either table leaving its platform:
only 1,024 bucket totals per side cross the network, then the rows of the buckets that differ.

```yaml
  dbx:
    format: unity
    uri: https://dbc-1234abcd.cloud.databricks.com
    token: ${DATABRICKS_TOKEN}
    checksums: databricks_sql
    warehouse_id: 1234567890abcdef    # SQL warehouse ID (Compute > SQL warehouses > Connection details)
    statement_timeout: 3600           # seconds to wait for a statement (default 3600)
```

The token needs `CAN USE` on the warehouse and `SELECT` on the table. The query reads exactly the
version lakediff resolved (`VERSION AS OF <n>`), so `@version=` and `@ts=` pins hold. Statements
go through the SQL Statement Execution API; only `SELECT` statements are sent, and a statement is
cancelled if lakediff stops waiting.

Hive (checksums in HiveServer2) against Delta (checksums in a SQL warehouse), 1,000,000 rows, one
changed:

```
$ lakediff cdh.bench.orders dbx.main.sales.orders --key order_id
cdh.bench.orders@unversioned vs dbx.main.sales.orders@version=0
PASS  schema identical (6 columns)
PASS  1,000,000 rows on both sides (scan)
      left: checksums computed by HiveServer2
      left: fetched 971 rows (1 bucket) from HiveServer2
      right: checksums computed by Databricks SQL
      right: fetched 971 rows (1 bucket) from Databricks SQL
DIFF  1 / 1,024 buckets differ -> 1 row
      1 changed
WARN  `amount` differs on 1 row  <- NULL on the right only
      e.g. order_id=424242: 971.83 -> NULL
DIFF  tables differ
```

That run used the Hive 4 test containers and, on the Databricks side, open-source Spark 4.0 with
Delta behind a stand-in for the Statement Execution API (31 s on one machine). It has not been run
against a Databricks workspace: Photon is assumed to print values as Spark does, and where it
does not, buckets only look different and are settled by fetching their rows, so results stay
correct. Falls back to a local read, with a note: arrays, maps, structs, interval and variant
columns, `timestamp_ntz` columns with a `timezone` rule other than UTC, and `where` predicates
that do not translate exactly. The table is still opened with delta-rs for its version and
schema, so storage access (credential vending or `storage_options`) is still needed.

## AWS Glue tables

A `glue` catalog reads tables registered in the AWS Glue Data Catalog. Install the extra first:
`pip install 'lakediff[glue]'`. The table's Glue metadata decides how it is read:

| Glue table | Read with | Pins |
|---|---|---|
| Iceberg (`table_type=ICEBERG`) | PyIceberg, from the table's current `metadata_location` | `@snapshot=`, `@ts=` |
| Delta (`table_type=DELTA`, Spark `provider=delta` or `classification=delta`) | delta-rs, at the table location (or the SerDe `path` for Spark tables registered with a placeholder location) | `@version=`, `@ts=` |
| Parquet, ORC, text | the Hive file reader, with Glue partitions; `where` prunes partitions as for [Hive](#hive-tables) | none |

- **Credentials:** one boto3 session (`profile`, or the standard chain: environment, SSO,
  instance role, ...) is used for Glue and for reading the data files, in `region`. Set
  `storage_options` (`${VAR}` only for secrets) to override what the data readers get, e.g.
  `AWS_ENDPOINT_URL` for S3-compatible storage. Only `glue:GetTable` and `glue:GetPartitions`
  are called.
- **Partitions** without their own storage format use the table's, as Athena does.
- **Not supported:** Hudi tables, views, and formats that need a query engine (Avro, JSON, CSV
  SerDes): there is no HiveServer2 for Glue, so lakediff stops with exit code 2 and says why.

```
$ lakediff aws.sales.orders aws.sales.orders_delta --key order_id --where "region = 'eu'"
aws.sales.orders@unversioned vs aws.sales.orders_delta@version=0
PASS  schema identical (3 columns)
PASS  500 rows on both sides (scan)
      left: read 1 of 2 partitions (where)
      right: where pushed to the Delta scan: (region = 'eu')
DIFF  1 / 1,024 buckets differ -> 1 row
      1 changed
WARN  `amount` differs on 1 row  <- constant offset +0.01; right is left rounded to 1 decimals
      e.g. order_id=7: 9.59 -> 9.6
DIFF  tables differ
```

## Limitations

- Iceberg equality deletes cannot be read by PyIceberg: lakediff stops with exit code 2 rather
  than report wrong results. Iceberg v3 deletion vectors are not supported yet.
- Unity Catalog: vended GCP tokens cannot be used by delta-rs (its GCS client takes service-account
  credentials only), so tables on GCS need `credential_vending: false`. Cloudflare R2 is not
  supported yet. Vended credentials expire (typically after an hour), so a longer read fails.
- Hive ACID tables, views and formats other than Parquet, ORC and text need HiveServer2. Not
  supported from files: text tables with complex types or `escape.delim` (read them through
  HiveServer2). Not supported at all: Spark datasource tables without a Hive-compatible schema.
- Nested types are compared as values; type changes inside them are not classified.
- `where` terms are pushed to the Iceberg and Delta readers only when they compare a column with
  a literal (see [Filtering with where](#filtering-with-where)); function calls, column-to-column
  comparisons and 32-bit float columns are filtered after reading.
- AWS Glue: tables whose data access is governed by Lake Formation (no IAM access to the files)
  cannot be read yet; lakediff does not ask Lake Formation for temporary credentials. The Glue
  source is tested against moto, not a real AWS account.
- Checksums computed by HiveServer2: arrays, maps, structs and `timestamp with local time zone`
  columns, and `where` predicates with functions, make lakediff read the table itself.
- Checksums computed by Databricks SQL need a Databricks workspace (the open-source Unity Catalog
  server has no SQL endpoint) and still need storage access for the table's metadata. They are
  tested on open-source Spark 4.0, not on Databricks or Photon.
- Checksums computed by Trino: Hive and Iceberg catalogs only (not Glue yet); no Kerberos or
  OAuth 2.0 authentication to Trino yet (basic and JWT). Tested on Trino 478.
- Hive and Glue partitions are listed in full from the catalog before pruning, which can take a while
  for tables with hundreds of thousands of partitions.

## Roadmap

- WebHDFS/HttpFS access for Hive files
- S3 Tables, Lake Formation credential vending for Glue
- Bucket checksums computed by Athena, and by Trino for Glue catalogs (HiveServer2, Databricks SQL
  and Trino are done)
- Unity Catalog tables opened through the SQL warehouse only, without storage access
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
make test      # unit tests + integration tests on local Iceberg (SQLite catalog), Delta and Hive files
```

Integration tests against a real Hive Metastore and HiveServer2 run when `LAKEDIFF_HMS_URI` and
`LAKEDIFF_HS2_HOST` are set; CI starts both from `tests/docker-compose.hive.yml`:

```bash
mkdir -p /tmp/lakediff-hms && chmod 777 /tmp/lakediff-hms
docker compose -f tests/docker-compose.hive.yml up -d
LAKEDIFF_HMS_URI=thrift://localhost:9083 LAKEDIFF_HS2_HOST=localhost uv run pytest
```

Integration tests against the open-source Unity Catalog server run when `LAKEDIFF_UC_URI` is
set; CI starts it from `tests/docker-compose.unity.yml`:

```bash
mkdir -p /tmp/lakediff-uc && chmod 777 /tmp/lakediff-uc
docker compose -f tests/docker-compose.unity.yml up -d
LAKEDIFF_UC_URI=http://localhost:8080 uv run pytest tests/test_unity_integration.py
```

Glue tests run against moto's in-process Glue mock (`moto` is a dev dependency), with table
data on local disk; no AWS account is needed.

See [SPEC.md](SPEC.md) for the v0.1 specification.

## License

Apache-2.0
