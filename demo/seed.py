"""Seed the demo: sales.orders in Iceberg, and a Delta copy with deliberate bugs.

Bugs planted in the Delta copy (all found by `make demo`):
  1. 5 rows missing
  2. order_id 4242 duplicated
  3. created_at shifted +1h on 30 rows (a batch loaded with the wrong timezone)
  4. amount rounded to 1 decimal on 25 rows
  5. coupon_code NULL written as '' (empty string) everywhere

Usage:
  python demo/seed.py                # S3 (SeaweedFS) + Iceberg REST catalog from docker-compose.yml
  python demo/seed.py --local DIR    # no Docker: SQLite Iceberg catalog + local files in DIR
"""

from __future__ import annotations

import argparse
import os
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import write_deltalake
from pyiceberg.catalog import Catalog, load_catalog

ROWS = 100_000
MISSING = [17, 23_456, 50_000, 77_777, 99_999]
DUPLICATED = 4242
SHIFTED = range(60_001, 60_031)  # 30 rows
ROUNDED = range(80_001, 80_026)  # 25 rows

SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.int64(), nullable=False),
        pa.field("customer_id", pa.int32()),
        pa.field("status", pa.string()),
        pa.field("amount", pa.float64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("coupon_code", pa.string()),
    ]
)


def make_orders() -> pa.Table:
    rng = random.Random(42)
    start = datetime(2024, 1, 1, tzinfo=UTC)
    statuses = ["placed", "paid", "shipped", "delivered", "returned"]
    return pa.table(
        {
            "order_id": range(1, ROWS + 1),
            "customer_id": [rng.randint(1, 5_000) for _ in range(ROWS)],
            "status": [rng.choice(statuses) for _ in range(ROWS)],
            "amount": [round(rng.uniform(5, 500), 2) for _ in range(ROWS)],
            "created_at": [start + timedelta(seconds=37 * i) for i in range(ROWS)],
            "coupon_code": [
                f"SAVE{rng.randint(5, 30)}" if rng.random() < 0.15 else None for _ in range(ROWS)
            ],
        },
        schema=SCHEMA,
    )


def add_bugs(orders: pa.Table) -> pa.Table:
    ids = orders["order_id"].to_pylist()

    def patch(column: str, rows: range, fn) -> pa.Array:  # type: ignore[no-untyped-def]
        wanted = set(rows)
        values = [fn(v) if i in wanted else v for i, v in zip(ids, orders[column].to_pylist(), strict=True)]
        return pa.array(values, SCHEMA.field(column).type)

    bugged = orders.set_column(
        4, SCHEMA.field("created_at"), patch("created_at", SHIFTED, lambda v: v + timedelta(hours=1))
    )
    bugged = bugged.set_column(3, SCHEMA.field("amount"), patch("amount", ROUNDED, lambda v: round(v, 1)))
    bugged = bugged.set_column(5, SCHEMA.field("coupon_code"), pc.fill_null(bugged["coupon_code"], ""))
    bugged = bugged.filter(pc.invert(pc.is_in(bugged["order_id"], pa.array(MISSING, pa.int64()))))
    duplicate = bugged.filter(pc.equal(bugged["order_id"], DUPLICATED))
    return pa.concat_tables([bugged, duplicate])


def seed(catalog: Catalog, delta_uri: str, storage_options: dict[str, str] | None) -> None:
    orders = make_orders()
    catalog.create_namespace_if_not_exists("sales")
    if catalog.table_exists("sales.orders"):
        catalog.drop_table("sales.orders")
    table = catalog.create_table("sales.orders", schema=SCHEMA)
    table.append(orders)
    print(f"iceberg sales.orders: {orders.num_rows:,} rows, snapshot {table.current_snapshot().snapshot_id}")

    bugged = add_bugs(orders)
    write_deltalake(delta_uri, bugged, mode="overwrite", storage_options=storage_options)
    print(f"delta {delta_uri}: {bugged.num_rows:,} rows")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--local", type=Path, help="seed into a local directory instead of S3")
    args = parser.parse_args()

    if args.local:
        root = args.local.resolve()
        (root / "warehouse").mkdir(parents=True, exist_ok=True)
        catalog = load_catalog(
            "demo",
            type="sql",
            uri=f"sqlite:///{root / 'catalog.db'}",
            warehouse=f"file://{root / 'warehouse'}",
        )
        seed(catalog, str(root / "lake" / "orders"), None)
        return

    from pyarrow import fs

    endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:9000")
    s3 = fs.S3FileSystem(endpoint_override=endpoint, region="us-east-1", allow_bucket_creation=True)
    for bucket in ("warehouse", "lake"):
        s3.create_dir(bucket)
    catalog = load_catalog("demo", type="rest", uri="http://localhost:8181", **{"s3.endpoint": endpoint})
    seed(catalog, "s3://lake/orders", {"AWS_ENDPOINT_URL": endpoint, "AWS_ALLOW_HTTP": "true"})


if __name__ == "__main__":
    main()
