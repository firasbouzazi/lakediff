# lakediff v0.1 specification

Diff any two lakehouse tables (Iceberg, Delta, Hive), across catalogs and clouds,
without copying or exporting the data, and explain *where* and *why* they differ.

Primary use case: validating a migration or a replication (e.g. Hive -> Delta, Delta -> Iceberg).

## 1. Scope

In v0.1:

| Area     | Supported                                                                 |
|----------|---------------------------------------------------------------------------|
| Iceberg  | PyIceberg catalogs (`rest`, `sql`), format v1/v2, position delete files    |
| Delta    | Tables by path (local, `s3://`, ...) via `deltalake` (delta-rs), deletion vectors |
| Hive     | v0.2, see section 9: tables from a Hive Metastore, files or HiveServer2    |
| Unity    | v0.3, see section 10: Delta tables from Unity Catalog (Databricks or OSS)   |
| Glue     | v0.3, see section 11: Iceberg, Delta and Hive-format tables from AWS Glue    |
| Engine   | DuckDB, in-process                                                        |
| Output   | Human (rich), JSON, Python API (Arrow)                                    |

Out of scope for v0.1: S3 Tables, pushdown to remote engines,
Iceberg equality deletes (PyIceberg cannot read them; lakediff fails with exit code 2
rather than return wrong results), Iceberg v3 deletion vectors.

Read-only: lakediff never writes to either side.

## 2. Table references

```
<catalog>.<namespace>.<table>[@<pin>]     # Iceberg catalog declared in lakediff.yml
<catalog>:<path>[@<pin>]                  # Delta "path" catalog declared in lakediff.yml
delta:<path>[@<pin>]                      # built-in Delta path catalog, no config needed
<catalog>.<database>.<table>              # Hive catalog (section 9), no pins
<catalog>.<uc_catalog>.<schema>.<table>[@<pin>]   # Unity Catalog (section 10)
<catalog>.<database>.<table>[@<pin>]      # AWS Glue (section 11)
```

Pins: `@snapshot=<id>` (Iceberg), `@version=<n>` (Delta), `@ts=<iso8601>` (both: latest
snapshot/version at or before that time). Without a pin the current snapshot/version is used.
The resolved snapshot id / version is always reported.

## 3. Reading

Each side is read with the format's own reader so that deletes are applied correctly:

- Iceberg: `table.scan(snapshot_id=..., selected_fields=...).to_arrow_batch_reader()`
  (applies position delete files).
- Delta: `DeltaTable(path, version=...).scan(columns=...)` (DataFusion engine, applies
  deletion vectors and column mapping). The pyarrow engine is not used: it refuses tables
  with deletion vectors.

The Arrow streams are registered in an in-process DuckDB connection. Data is read in place
(no export, no staging copy) but it does travel to the machine running lakediff; pushdown
of the hashing step to remote engines is on the roadmap.

`where:` (optional SQL predicate) is applied in DuckDB to both sides. Sources may use it to skip
data that cannot match; the predicate is still applied to every row read, so skipping never
changes the result:

- Iceberg and Delta: `where` is parsed by DuckDB and split on its top-level `AND`. Terms made of
  column-vs-literal comparisons (`= <> < <= > >=`, `IN`, `NOT IN`, `BETWEEN`, `IS [NOT] NULL`, and
  `OR`/`AND` of those) are translated to a PyIceberg `row_filter` or a delta-rs DataFusion
  `predicate`, which skip files by statistics and partition values. Literals are converted to
  the column's type, and a term is pushed only if the reader compares exactly like DuckDB:
  integer columns take integer literals only; decimal literals must fit the column's scale
  and precision (sent to DataFusion as `CAST(... AS DECIMAL(p,s))`); `float` (32-bit) columns
  are never pushed (single and double precision round differently); timestamp literals with
  an offset are not pushed, and naive ones on a timestamp-with-time-zone column mean UTC, the
  engine's time zone. Other terms (functions, column-to-column, subqueries) are not pushed. If
  a reader rejects the translated filter, the table is read without it.
- Hive: partition pruning, section 9.
- The report notes per side what was pushed (`where pushed to the Iceberg scan: ...`) or pruned.
- An error raised by a reader while DuckDB consumes it is reported as a source error (exit 2).

## 4. Checks (cheapest first)

1. **Schema.** Columns matched by name (case-insensitive, after `rename`), minus `exclude`.
   Each pair is classified:
   - `identical`
   - `widened`  (int8<int16<int32<int64, float32<float64, decimal precision up with same scale,
     date->timestamp, string->large string, timestamp unit change)
   - `compatible` (other pairs DuckDB can unify losslessly enough to compare, e.g. timestamp vs timestamptz)
   - `incompatible` (compared as VARCHAR)
   Nullability changes and columns present on one side only are reported.
   Compared columns are cast to a common type before hashing.
2. **Row counts.** From metadata when exact (Iceberg snapshot summary with no delete files,
   Delta `count()` when every file has stats; never with `where:`), otherwise `COUNT(*)`.
3. **Bucketed checksums.** `bucket = hash(key) % N` (N default 1024). Per bucket and side:
   `count(*)` and `sum(hash(normalized row))` as HUGEINT (order-independent, duplicate-aware).
   Buckets are logical, derived from the key, never from physical partitions/files, because
   the two formats lay data out differently. If every bucket matches, stop: identical.
4. **Row-level diff**, only inside mismatched buckets, joined on the key:
   - `only_left`, `only_right`
   - `changed` with the list of changed columns
   - `duplicate_key`: keys appearing more than once on either side (with counts per side);
     these keys are excluded from `changed` comparison.
5. **Column profile** for each changed column: affected row count, 3 examples
   (key, left, right), and hints:
   - constant numeric offset (`+N` on every affected row)
   - rounding (right equals left rounded to k decimals)
   - timestamp shifted by a whole number of hours (likely timezone)
   - NULL vs empty string
   - whitespace-only / case-only differences

## 5. Normalization rules

Applied identically to both sides before hashing and comparing (all configurable):

| Rule                       | Default | Effect                                                         |
|----------------------------|---------|----------------------------------------------------------------|
| `null_equals_empty_string` | false   | `''` -> NULL for strings                                       |
| `trim_strings`             | false   | `trim()` strings                                               |
| `float_tolerance`          | none    | floats/doubles: checksum on value rounded to the tolerance's decimals; row diff uses `abs(l - r) <= tol` |
| `timestamp_precision`      | none    | truncate timestamps to `s`, `ms` or `us`                       |
| `timezone`                 | `UTC`   | zone in which naive timestamps are interpreted; all timestamps compared as UTC |
| `exclude`                  | []      | columns not compared                                           |
| `rename`                   | {}      | `{left_name: right_name}`                                      |

Float tolerance note: rounding can split two values within tolerance into different
checksum buckets; the row-level step then resolves them as equal. Rounding never hides a
difference larger than the tolerance.

## 6. Configuration

`lakediff.yml` (looked up in the current directory, or `--config`):

```yaml
catalogs:
  local_iceberg: {format: iceberg, type: rest, uri: http://localhost:8181, warehouse: s3://warehouse/}
  local_delta:   {format: delta, type: path}
```

Extra keys of an Iceberg catalog are passed to PyIceberg as catalog properties; extra keys of
a Delta catalog under `storage_options` are passed to delta-rs. `${VAR}` is expanded from the
environment. A literal value for a secret-looking key (`*secret*`, `*password*`, `*token*`,
`*credential*`, `*access-key*`) is rejected: secrets come only from `${VAR}` or the standard
AWS credential chain (e.g. `AWS_PROFILE`).

Check files (`checks/*.yml`), one diff per file:

```yaml
name: orders
left: local_iceberg.sales.orders
right: local_delta:s3://lake/orders
key: [order_id]
columns: [...]          # optional allow-list
exclude: [etl_loaded_at]
where: "order_date >= '2024-01-01'"
buckets: 1024
rename: {amount: amount_eur}
rules: {null_equals_empty_string: true, float_tolerance: 0.01}
```

## 7. CLI

```
lakediff <left> <right> --key order_id [--key ...] [--buckets 1024] [--config lakediff.yml] [--json]
lakediff run checks/ [--json]
```

Exit codes: `0` identical, `1` differences found, `2` error (bad config, unreachable table,
unsupported feature). `run` exits with the worst result across checks.

## 8. Python API

```python
from lakediff import diff

r = diff("local_iceberg.sales.orders", "delta:/data/orders", key="order_id")
r.identical  # bool
r.summary()  # str, same text as the CLI
r.to_dict()  # JSON-serializable result
r.mismatches  # pyarrow.Table: key columns, kind, changed_columns, left, right
```

`r.mismatches` is capped at `max_rows` (default 10,000); all counts and hints are exact.

## 9. Hive source (v0.2)

Reads Hive tables registered in a Hive Metastore (HMS), e.g. a Cloudera cluster being migrated.

```yaml
catalogs:
  cdh:
    format: hive
    uri: thrift://metastore.example.com:9083
    kerberos: true                   # SASL/GSSAPI, uses the current Kerberos ticket (kinit)
    kerberos_service_name: hive      # default
    storage_options: {AWS_ENDPOINT_URL: ..., AWS_REGION: ...}   # for s3/s3a locations
    read: auto                       # auto | files | hiveserver2
    hiveserver2:                     # optional; needed for ACID tables, views, other formats
      host: hs2.example.com
      port: 10000
      auth: GSSAPI                   # GSSAPI | LDAP | PLAIN | NOSASL
      user: ${HS2_USER}              # LDAP/PLAIN
      password: ${HS2_PASSWORD}
      use_ssl: true
      http_path: cliservice          # set to use the HTTP transport (e.g. through Knox)
      session_config: {hive.txn.manager: org.apache.hadoop.hive.ql.lockmgr.DbTxnManager}
```

Reference: `<catalog>.<database>.<table>`. Hive tables are not versioned: pins are rejected and
the version is reported as `unversioned`, i.e. the data as of read time.

- Metadata: `get_table_req` (Hive 2.3, 3.x and 4) and `get_partitions` over Thrift, using the
  HMS bindings shipped with PyIceberg (`pyiceberg[hive]`).
- The HMS schema is authoritative: columns are read by name and cast to the declared types;
  columns missing from a file (added later) are NULL; ORC files written by old Hive versions with
  `_col0, _col1, ...` names are mapped by position.
- Partitions are read from each partition's own location (not inferred from the directory
  layout); partition columns are added with their declared types, and
  `__HIVE_DEFAULT_PARTITION__` becomes NULL.
- Files are listed recursively under each location; names starting with `.` or `_` are ignored.
- Formats: Parquet, ORC, and text (`LazySimpleSerDe`: `field.delim`/`serialization.format`,
  default `\x01`, `\N` as NULL, values that do not parse become NULL as in Hive). Text tables
  with complex types and other formats (Avro, SequenceFile, RCFile, custom SerDes) are read
  through HiveServer2.
- Hive types: tinyint..bigint, boolean, float, double, decimal(p,s), string, varchar(n), char(n)
  (trailing spaces trimmed), date, timestamp (naive), binary, array, map, struct.
- Filesystems: `file:`, `s3:`/`s3a:`/`s3n:` (via pyarrow S3), `hdfs:` (pyarrow, needs libhdfs
  and a Hadoop classpath on the machine), `gs:`.
- **Reading through HiveServer2.** Transactional (ACID) tables, including insert-only ones,
  cannot be read correctly from their files without the metastore's transaction state, so they
  are read with `SELECT <columns> FROM db.table` through HiveServer2 (impyla), which applies
  updates and deletes. `read: auto` reads files when the table is non-ACID and its format is
  supported, and uses HiveServer2 otherwise (ACID tables, views, Avro/SequenceFile/custom
  SerDes); without a `hiveserver2` block those tables are rejected with an explanation.
  `read: hiveserver2` uses it for every table (e.g. when the files are not reachable);
  `read: files` never does.
- Values from HiveServer2 are fetched as strings (complex types as JSON) and converted to the
  metastore's declared types, the same way for every route. Rows are fetched in batches.
- Row counts are always scanned: Hive statistics can be stale, especially for external tables.
- **Partition pruning.** `where` is parsed by DuckDB (`json_serialize_sql`) and split on its
  top-level `AND`. Terms that reference partition columns only (no subqueries, no volatile
  functions such as `random()`) are constant within a partition: they are evaluated in DuckDB on
  each partition's typed values (time zone UTC, as the engine), and a partition where they are
  not TRUE is skipped, since the row filter would drop all its rows. Other terms are left to the
  row filter. If the terms cannot be evaluated (e.g. a type error), nothing is pruned and the row
  filter reports the error. Files: only the matching partitions are listed and read.
  HiveServer2: the matching partitions are sent as `WHERE` built from their metastore values
  (`IN (...)` for one key, `OR` of `AND`s for several; a default partition as
  `col IS NULL OR col = '__HIVE_DEFAULT_PARTITION__'`); none matching means no query; more than
  1,000 means no filter. Partitions are only listed for HiveServer2 when `where` has such terms.
  The report notes per side `read N of M partitions (where)`.
- HiveServer2 returns the default partition of a string partition column as the
  `__HIVE_DEFAULT_PARTITION__` marker; it is read as NULL, as from files.

Tests: unit tests against an in-memory metastore over local files, and integration tests against
a real HMS and HiveServer2 (`apache/hive:4.0.1`, ACID tables created, updated and deleted
through HiveServer2; run when `LAKEDIFF_HMS_URI` / `LAKEDIFF_HS2_HOST` are set; CI starts them).

## 10. Unity Catalog source (v0.3)

Reads Delta tables registered in Unity Catalog: Databricks, or the open-source server
(unitycatalog.io), which share the same REST API (`/api/2.1/unity-catalog`).

```yaml
catalogs:
  dbx:
    format: unity
    uri: https://dbc-1234abcd.cloud.databricks.com   # or http://localhost:8080 (OSS server)
    token: ${DATABRICKS_TOKEN}            # personal access token or any OAuth access token
    # client_id: ${DATABRICKS_CLIENT_ID}  # or OAuth machine-to-machine (service principal)
    # client_secret: ${DATABRICKS_CLIENT_SECRET}
    credential_vending: true              # default
    storage_options: {AWS_REGION: eu-west-1}
```

Reference: `<catalog>.<uc_catalog>.<schema>.<table>`, e.g. `dbx.main.sales.orders`. Pins as for
Delta: `@version=<n>`, `@ts=<iso8601>`.

- Metadata: `GET /tables/{full_name}` gives `table_type`, `data_source_format`, `table_id` and
  `storage_location`. Accepted: `MANAGED` and `EXTERNAL` tables with `data_source_format: DELTA`
  (UniForm tables included: they are Delta tables). Rejected with an explanation: views,
  materialized views, streaming tables, foreign tables, non-Delta formats. Managed Iceberg
  tables are read through Unity Catalog's Iceberg REST endpoint with an `iceberg` catalog
  (`type: rest`, `uri: <workspace>/api/2.1/unity-catalog/iceberg-rest`, `warehouse: <catalog>`,
  `token`): the error message says so.
- Data: delta-rs reads `storage_location`, so deletion vectors and pins work as for Delta by
  path (section 3); the version is reported as `version=<n>`.
- Credentials: with `credential_vending: true`, lakediff asks for read-only temporary
  credentials (`POST /temporary-table-credentials`, `operation: READ`) and passes them to
  delta-rs: AWS session credentials, Azure SAS tokens or Entra ID (AAD) tokens. On Databricks this needs external data
  access enabled on the metastore and the `EXTERNAL USE SCHEMA` privilege; a refusal is
  reported with that hint. Vended GCP OAuth tokens cannot be used: delta-rs' GCS client only
  takes service-account credentials, so GCS tables need `credential_vending: false` and the
  machine's own Google credentials. Cloudflare R2 credentials are not supported yet. With
  `credential_vending: false`, or for `file:` locations, `storage_options` and the standard
  environment are used. `storage_options` are always merged under the vended credentials
  (e.g. `AWS_REGION`, which vending does not return).
- Authentication: `token` (sent as a bearer token), or `client_id` and `client_secret` for OAuth
  machine-to-machine (`POST <uri>/oidc/v1/token`, `grant_type=client_credentials`,
  `scope=all-apis`). Neither: no `Authorization` header (OSS server without auth). Both are
  secrets: only `${VAR}` values are accepted.
- Errors: HTTP 404 means table not found, 401/403 means not authorized (with Unity Catalog's
  message), and a connection failure reports the URI. All of these are source errors (exit 2).
- Vended credentials expire (typically after an hour); a diff that reads for longer fails with
  a storage error.

Tests: unit tests against a fake Unity Catalog HTTP server (authentication, vending to
storage options, errors), and integration tests against the OSS server
(`unitycatalog/unitycatalog:v0.8.0`) with Delta tables written to a directory mounted at the
same path in the container (run when `LAKEDIFF_UC_URI` is set; CI starts it).

## 11. AWS Glue source (v0.3)

Reads tables registered in the AWS Glue Data Catalog. The table's own metadata decides how it is
read, so one `glue` catalog covers a whole lake:

```yaml
catalogs:
  aws:
    format: glue
    region: eu-west-1
    profile: prod                 # optional AWS profile; default: the standard credential chain
    catalog_id: "123456789012"    # optional: another account's catalog
    endpoint_url: ...             # optional: VPC endpoint or a local mock
    storage_options: {...}        # optional, passed to the readers (override what lakediff derives)
```

Requires the `glue` extra (`pip install lakediff[glue]`, boto3). Reference:
`<catalog>.<database>.<table>[@<pin>]`.

- Metadata: `GetTable` (and `GetPartitions`, paginated, for Hive-format tables), with
  `CatalogId` when `catalog_id` is set.
- Iceberg (`table_type=ICEBERG`, as written by Athena, Glue, Spark, PyIceberg): read with
  PyIceberg from the table's `metadata_location` (`StaticTable`), exactly as an Iceberg catalog
  (section 3): position deletes, `@snapshot=`/`@ts=` pins, pushdown.
- Delta (`table_type=DELTA`, `spark.sql.sources.provider=delta` or `classification=delta`):
  read with delta-rs at the table location (the SerDe `path` parameter when Spark stored a
  placeholder location), as Delta by path: deletion vectors, `@version=`/`@ts=` pins, pushdown.
- Hive-format (Parquet, ORC, text with `LazySimpleSerDe`): read from files as in section 9,
  Glue taking the place of the metastore: partitions from their own locations, metastore
  schema authoritative, partition pruning. A partition whose storage format is empty inherits
  the table's (as Athena does). No pins. There is no HiveServer2 route: views, Hudi tables and
  other SerDes (OpenCSVSerde, JSON, Avro) are rejected with an explanation.
- Credentials: one boto3 session (`profile`, `region`, standard chain) for Glue and for the data:
  its credentials, frozen at open time, and `AWS_REGION` are given to PyIceberg, delta-rs and
  pyarrow's S3 filesystem, so every reader uses the same identity. `storage_options` keys
  override them. Lake Formation credential vending is not used.
- Errors: table or database not found, access denied, no credentials and unreachable endpoints
  are source errors (exit 2); a pin that does not fit the table's format is a source error too
  (the format is known only from Glue).

Tests: Glue is mocked in-process with moto; table data lives on local disk (`file:` locations),
Iceberg tables are created with PyIceberg's Glue catalog against the mock, so the real
`GetTable` / `GetPartitions` / Iceberg metadata paths run. No test runs against AWS itself.

## 12. Non-goals for v0.1

Distributed execution, sampling, schema migration suggestions, writing results back to a table.
