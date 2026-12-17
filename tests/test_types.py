from __future__ import annotations

import pyarrow as pa
import pytest

from lakediff.normalize import (
    COMPATIBLE,
    IDENTICAL,
    INCOMPATIBLE,
    NARROWED,
    WIDENED,
    classify_types,
)


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        (pa.int64(), pa.int64(), IDENTICAL),
        (pa.string(), pa.large_string(), IDENTICAL),
        (pa.string(), pa.string_view(), IDENTICAL),
        (pa.binary(), pa.large_binary(), IDENTICAL),
        (pa.date32(), pa.date64(), IDENTICAL),
        (pa.int32(), pa.int64(), WIDENED),
        (pa.int8(), pa.int16(), WIDENED),
        (pa.int64(), pa.int32(), NARROWED),
        (pa.int32(), pa.uint32(), COMPATIBLE),
        (pa.float32(), pa.float64(), WIDENED),
        (pa.float64(), pa.float32(), NARROWED),
        (pa.decimal128(10, 2), pa.decimal128(18, 2), WIDENED),
        (pa.decimal128(18, 2), pa.decimal128(10, 2), NARROWED),
        (pa.decimal128(10, 2), pa.decimal128(10, 4), COMPATIBLE),
        (pa.int64(), pa.decimal128(20, 0), COMPATIBLE),
        (pa.decimal128(10, 2), pa.float64(), COMPATIBLE),
        (pa.date32(), pa.timestamp("us"), WIDENED),
        (pa.timestamp("us"), pa.date32(), NARROWED),
        (pa.timestamp("us"), pa.timestamp("us", tz="UTC"), COMPATIBLE),
        (pa.timestamp("ns"), pa.timestamp("us"), COMPATIBLE),
        (pa.int64(), pa.string(), INCOMPATIBLE),
        (pa.bool_(), pa.date32(), INCOMPATIBLE),
        (pa.list_(pa.int32()), pa.large_list(pa.int32()), IDENTICAL),
    ],
)
def test_classify_types(left, right, expected):
    assert classify_types(left, right) == expected
