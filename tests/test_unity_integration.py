"""Integration tests against the open-source Unity Catalog server (unitycatalog/unitycatalog).

Delta tables are written to LAKEDIFF_UC_DIR, which the server container sees at the same path,
and registered as external tables through the REST API. Start the server with
tests/docker-compose.unity.yml, then:

    LAKEDIFF_UC_URI=http://localhost:8080 pytest tests/test_unity_integration.py
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import write_deltalake
from lakehelpers import add_delta_deletion_vector

from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import SourceError
from lakediff.sources import open_table

UC_URI = os.environ.get("LAKEDIFF_UC_URI")
UC_DIR = Path(os.environ.get("LAKEDIFF_UC_DIR", "/tmp/lakediff-uc"))
API = "/api/2.1/unity-catalog"

pytestmark = pytest.mark.skipif(
    not UC_URI, reason="set LAKEDIFF_UC_URI to run against a Unity Catalog server"
)


def _api(method: str, path: str, body: dict | None = None) -> dict:
    request = urllib.request.Request(
        f"{UC_URI}{API}{path}",
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        data = response.read()
        is_json = response.headers.get_content_type() == "application/json"
        return json.loads(data) if is_json and data else {}  # DELETE answers with plain text


@pytest.fixture(scope="module")
def schema():
    """A fresh schema in the server's built-in `unity` catalog, and a directory for its tables."""
    for _ in range(60):  # the server takes a few seconds to start
        try:
            _api("GET", "/catalogs")
            break
        except Exception:
            time.sleep(2)
    name = f"lakediff_{uuid.uuid4().hex[:8]}"
    _api("POST", "/schemas", {"name": name, "catalog_name": "unity"})
    root = UC_DIR / name
    root.mkdir(parents=True)
    yield name, root
    _api("DELETE", f"/schemas/unity.{name}?force=true")


def _register(schema: str, name: str, location: Path) -> None:
    _api(
        "POST",
        "/tables",
        {
            "name": name,
            "catalog_name": "unity",
            "schema_name": schema,
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": f"file://{location}",
            "columns": [],
        },
    )


def _config():
    return parse_config({"catalogs": {"uc": {"format": "unity", "uri": UC_URI}}})


def _orders(ids) -> pa.Table:
    ids = list(ids)
    return pa.table({"order_id": pa.array(ids, pa.int64()), "amount": [i * 1.5 for i in ids]})


def test_registered_delta_table_with_versions_and_deletion_vectors(schema, lake):
    name, root = schema
    location = root / "orders"
    write_deltalake(str(location), _orders(range(10)))
    add_delta_deletion_vector(location, [3])  # version 1: order 3 deleted
    _register(name, "orders", location)

    t = open_table(parse_table_ref(f"uc.unity.{name}.orders", _config()))
    assert t.label == f"uc.unity.{name}.orders@version=1"
    assert sorted(t.read().read_all()["order_id"].to_pylist()) == [i for i in range(10) if i != 3]

    expected, _ = lake.delta("expected", _orders(i for i in range(10) if i != 3))
    assert diff(f"uc.unity.{name}.orders", expected, key="order_id", config=_config()).identical
    r = diff(f"uc.unity.{name}.orders@version=0", expected, key="order_id", config=_config())
    assert (r.only_left, r.only_right) == (1, 0)


def test_two_unity_tables(schema):
    name, root = schema
    for table, ids in (("a", range(5)), ("b", range(6))):
        write_deltalake(str(root / table), _orders(ids))
        _register(name, table, root / table)
    r = diff(f"uc.unity.{name}.a", f"uc.unity.{name}.b", key="order_id", config=_config())
    assert (r.counts.left, r.counts.right, r.only_right) == (5, 6, 1)


def test_missing_table(schema):
    name, _ = schema
    with pytest.raises(SourceError, match=rf"table unity.{name}.nope not found \(TABLE_NOT_FOUND"):
        open_table(parse_table_ref(f"uc.unity.{name}.nope", _config()))
