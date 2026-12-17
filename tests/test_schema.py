from __future__ import annotations

import pyarrow as pa
import pytest

from lakediff.compare import compare_schemas
from lakediff.errors import ConfigError

LEFT = pa.schema(
    [
        pa.field("id", pa.int32(), nullable=False),
        pa.field("Amount", pa.float64()),
        pa.field("name", pa.string()),
        pa.field("legacy", pa.string()),
        pa.field("etl_ts", pa.timestamp("us")),
    ]
)
RIGHT = pa.schema(
    [
        pa.field("ID", pa.int64(), nullable=True),
        pa.field("amount_eur", pa.float64()),
        pa.field("name", pa.large_string()),
        pa.field("code", pa.int64()),
        pa.field("etl_ts", pa.timestamp("us")),
    ]
)


def test_compare_schemas():
    s = compare_schemas(LEFT, RIGHT, ["id"], exclude=["etl_ts"], rename={"amount": "amount_eur"})
    by_name = {c.name: c for c in s.columns}
    assert set(by_name) == {"id", "Amount", "name"}
    assert by_name["id"].status == "widened"
    assert by_name["id"].right_name == "ID"
    assert by_name["id"].is_key
    assert by_name["Amount"].right_name == "amount_eur"
    assert by_name["name"].status == "identical"
    assert s.only_left == ["legacy"]
    assert s.only_right == ["code"]
    assert s.excluded == ["etl_ts"]
    assert [c.name for c in s.nullability_changes] == ["id"]
    assert s.has_differences


def test_columns_allow_list_ignores_extra_columns():
    s = compare_schemas(LEFT, RIGHT, ["id"], columns=["name"])
    assert [c.name for c in s.columns] == ["id", "name"]
    assert s.only_left == [] and s.only_right == []
    assert not s.has_differences


def test_incompatible_type_is_a_difference():
    s = compare_schemas(
        pa.schema([("id", pa.int64()), ("v", pa.int64())]),
        pa.schema([("id", pa.int64()), ("v", pa.string())]),
        ["id"],
    )
    assert [c.name for c in s.incompatible] == ["v"]
    assert s.has_differences


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"key": ["missing"]}, "not found in left"),
        ({"key": ["legacy"]}, "not found in right"),
        ({"key": ["id"], "exclude": ["id"]}, "cannot be excluded"),
    ],
)
def test_key_errors(kwargs, message):
    with pytest.raises(ConfigError, match=message):
        compare_schemas(LEFT, RIGHT, **kwargs)
