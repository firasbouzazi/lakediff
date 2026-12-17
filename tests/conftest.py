from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest
from lakehelpers import Lake

ORDERS_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.int64(), nullable=False),
        pa.field("customer", pa.string()),
        pa.field("amount", pa.float64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("note", pa.string()),
    ]
)


def make_orders(n: int = 100) -> pa.Table:
    start = datetime(2024, 1, 1, tzinfo=UTC)
    return pa.table(
        {
            "order_id": list(range(1, n + 1)),
            "customer": [f"c{i % 7}" for i in range(n)],
            "amount": [round(10 + i * 1.237, 3) for i in range(n)],
            "created_at": [start + timedelta(minutes=17 * i) for i in range(n)],
            "note": [None if i % 5 == 0 else f"n{i}" for i in range(n)],
        },
        schema=ORDERS_SCHEMA,
    )


@pytest.fixture
def lake(tmp_path) -> Lake:
    return Lake(tmp_path)


@pytest.fixture
def orders() -> pa.Table:
    return make_orders()
