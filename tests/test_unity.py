"""Unity Catalog source against a fake Unity Catalog HTTP server and local Delta tables."""

from __future__ import annotations

import base64
import json
import threading
import urllib.parse
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pyarrow as pa
import pytest
from deltalake import write_deltalake

import lakediff.sources.unity as unity
from lakediff import diff
from lakediff.config import parse_config, parse_table_ref
from lakediff.errors import ConfigError, SourceError
from lakediff.sources import open_table

API = "/api/2.1/unity-catalog"


class FakeUnity:
    """Serves tables from ``self.tables``; records every request."""

    def __init__(self) -> None:
        self.tables: dict[str, dict] = {}
        self.credentials: dict = {}
        self.errors: dict[str, tuple[int, dict]] = {}  # path prefix -> (status, body)
        self.requests: list[dict] = []
        self.oauth_token = "m2m-token"
        self.warehouse = None  # a fakewarehouse.FakeWarehouse serving the SQL Statement API
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args) -> None:
                pass

            def _reply(self, status: int, body: dict) -> None:
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _handle(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length).decode() if length else ""
                fake.requests.append(
                    {
                        "method": method,
                        "path": self.path,
                        "auth": self.headers.get("Authorization"),
                        "body": body,
                    }
                )
                for prefix, (status, error) in fake.errors.items():
                    if self.path.startswith(prefix):
                        return self._reply(status, error)
                if self.path == "/oidc/v1/token":
                    return self._reply(200, {"access_token": fake.oauth_token, "token_type": "Bearer"})
                if self.path.startswith(f"{API}/tables/"):
                    name = urllib.parse.unquote(self.path[len(f"{API}/tables/") :])
                    if name in fake.tables:
                        return self._reply(200, fake.tables[name])
                    return self._reply(
                        404, {"error_code": "TABLE_NOT_FOUND", "message": f"Table not found: {name}"}
                    )
                if self.path == f"{API}/temporary-table-credentials":
                    return self._reply(200, fake.credentials)
                if fake.warehouse is not None and self.path.startswith(("/api/2.0/sql/", "/files/")):
                    status, content_type, data = fake.warehouse.handle(
                        method, self.path, body, dict(self.headers), fake.uri
                    )
                    self.send_response(status)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return None
                return self._reply(400, {"error_code": "INVALID_ARGUMENT", "message": self.path})

            def do_GET(self) -> None:
                self._handle("GET")

            def do_POST(self) -> None:
                self._handle("POST")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.uri = f"http://127.0.0.1:{self.server.server_address[1]}"

    def add(self, name: str, location: str, table_type: str = "EXTERNAL", fmt: str = "DELTA") -> None:
        self.tables[name] = {
            "name": name.split(".")[-1],
            "table_type": table_type,
            "data_source_format": fmt,
            "storage_location": location,
            "table_id": f"id-{name}",
        }


@pytest.fixture
def uc() -> Iterator[FakeUnity]:
    fake = FakeUnity()
    thread = threading.Thread(target=fake.server.serve_forever, daemon=True)
    thread.start()
    yield fake
    fake.server.shutdown()


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("UC_TOKEN", "pat-123")
    monkeypatch.setenv("UC_CLIENT_ID", "sp-id")
    monkeypatch.setenv("UC_CLIENT_SECRET", "sp-secret")


def _config(uri: str, **props):
    return parse_config({"catalogs": {"dbx": {"format": "unity", "uri": uri, **props}}})


def _orders(n: int) -> pa.Table:
    return pa.table({"order_id": pa.array(range(n), pa.int64()), "amount": [float(i) for i in range(n)]})


def test_read_a_delta_table_through_unity_catalog(uc, env, lake):
    _, path = lake.delta("orders", _orders(10))
    write_deltalake(str(path), _orders(12), mode="overwrite")  # version 1
    uc.add("main.sales.orders", f"file://{path}")
    config = _config(uc.uri, token="${UC_TOKEN}")

    t = open_table(parse_table_ref("dbx.main.sales.orders", config))
    assert t.label == "dbx.main.sales.orders@version=1"
    assert t.metadata_row_count == 12
    assert t.read().read_all().num_rows == 12
    pinned = open_table(parse_table_ref("dbx.main.sales.orders@version=0", config))
    assert pinned.label == "dbx.main.sales.orders@version=0"
    assert pinned.read().read_all().num_rows == 10

    assert uc.requests[0]["path"] == f"{API}/tables/main.sales.orders"
    assert uc.requests[0]["auth"] == "Bearer pat-123"
    assert all("temporary-table-credentials" not in r["path"] for r in uc.requests)  # file: location


def test_diff_unity_vs_delta(uc, env, lake):
    _, path = lake.delta("orders", _orders(20))
    other, _ = lake.delta("copy", _orders(19))
    uc.add("main.sales.orders", str(path))
    r = diff("dbx.main.sales.orders", other, key="order_id", config=_config(uc.uri))
    assert (r.counts.left, r.counts.right, r.only_left) == (20, 19, 1)
    assert uc.requests[0]["auth"] is None  # no credentials configured: OSS server without auth


def test_oauth_machine_to_machine(uc, env, lake):
    _, path = lake.delta("orders", _orders(3))
    uc.add("main.sales.orders", str(path))
    config = _config(uc.uri, client_id="${UC_CLIENT_ID}", client_secret="${UC_CLIENT_SECRET}")
    open_table(parse_table_ref("dbx.main.sales.orders", config))
    token_request, table_request = uc.requests
    assert token_request["path"] == "/oidc/v1/token"
    assert token_request["auth"] == "Basic " + base64.b64encode(b"sp-id:sp-secret").decode()
    assert urllib.parse.parse_qs(token_request["body"]) == {
        "grant_type": ["client_credentials"],
        "scope": ["all-apis"],
    }
    assert table_request["auth"] == "Bearer m2m-token"


@pytest.mark.parametrize(
    ("credentials", "expected"),
    [
        (
            {
                "aws_temp_credentials": {
                    "access_key_id": "AK",
                    "secret_access_key": "SK",
                    "session_token": "ST",
                }
            },
            {
                "AWS_ACCESS_KEY_ID": "AK",
                "AWS_SECRET_ACCESS_KEY": "SK",
                "AWS_SESSION_TOKEN": "ST",
                "AWS_REGION": "eu-west-1",
            },
        ),
        (
            {"azure_user_delegation_sas": {"sas_token": "sv=1&sig=x"}},
            {"azure_storage_sas_token": "sv=1&sig=x", "AWS_REGION": "eu-west-1"},
        ),
        ({"azure_aad": {"aad_token": "aad"}}, {"azure_storage_token": "aad", "AWS_REGION": "eu-west-1"}),
        (
            {"aws_temp_credentials": None, "url": "s3://b/t"},
            {"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "mine"},
        ),
    ],
)
def test_vended_credentials_become_storage_options(uc, env, monkeypatch, credentials, expected):
    monkeypatch.setenv("MY_KEY", "mine")
    opened = {}
    monkeypatch.setattr(
        unity,
        "open_delta_location",
        lambda ref, location, options: opened.update(location=location, options=options),
    )
    uc.add("main.sales.orders", "s3://bucket/orders")
    uc.credentials = credentials
    storage = {"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "${MY_KEY}"}
    open_table(parse_table_ref("dbx.main.sales.orders", _config(uc.uri, storage_options=storage)))
    storage["AWS_ACCESS_KEY_ID"] = "mine"
    assert opened["location"] == "s3://bucket/orders"
    if "AWS_ACCESS_KEY_ID" in expected and expected["AWS_ACCESS_KEY_ID"] == "AK":
        assert opened["options"] == expected  # vended credentials win over storage_options
    else:
        assert opened["options"] == {**storage, **expected}
    request = uc.requests[-1]
    assert request["path"] == f"{API}/temporary-table-credentials"
    assert json.loads(request["body"]) == {"table_id": "id-main.sales.orders", "operation": "READ"}


def test_credential_vending_can_be_turned_off(uc, env, monkeypatch):
    opened = {}
    monkeypatch.setattr(
        unity, "open_delta_location", lambda ref, location, options: opened.update(options=options)
    )
    uc.add("main.sales.orders", "gs://bucket/orders")
    open_table(
        parse_table_ref(
            "dbx.main.sales.orders", _config(uc.uri, credential_vending=False, storage_options={"x": "1"})
        )
    )
    assert opened["options"] == {"x": "1"}
    assert len(uc.requests) == 1


@pytest.mark.parametrize(
    ("credentials", "message"),
    [
        ({"gcp_oauth_token": {"oauth_token": "ya29"}}, "GCP OAuth token, which delta-rs cannot use"),
        ({"r2_temp_credentials": {"access_key_id": "a"}}, "R2 credentials"),
    ],
)
def test_unusable_vended_credentials(uc, env, credentials, message):
    uc.add("main.sales.orders", "gs://bucket/orders")
    uc.credentials = credentials
    with pytest.raises(SourceError, match=message):
        open_table(parse_table_ref("dbx.main.sales.orders", _config(uc.uri)))


@pytest.mark.parametrize(
    ("table_type", "fmt", "message"),
    [
        ("VIEW", "DELTA", "views are not supported"),
        ("MATERIALIZED_VIEW", "DELTA", "materialized views are managed by Databricks pipelines"),
        ("STREAMING_TABLE", "DELTA", "streaming tables are managed"),
        ("FOREIGN", "MYSQL", "foreign tables"),
        ("MANAGED", "ICEBERG", "iceberg-rest"),
        ("EXTERNAL", "PARQUET", "only Delta tables are supported from Unity Catalog, got PARQUET"),
    ],
)
def test_unsupported_tables(uc, env, table_type, fmt, message):
    uc.add("main.sales.t", "s3://bucket/t", table_type, fmt)
    with pytest.raises(SourceError, match=message):
        open_table(parse_table_ref("dbx.main.sales.t", _config(uc.uri)))
    assert len(uc.requests) == 1  # rejected before asking for credentials


def test_http_errors(uc, env):
    config = _config(uc.uri, token="${UC_TOKEN}")
    with pytest.raises(SourceError, match=r"table main.sales.nope not found \(TABLE_NOT_FOUND"):
        open_table(parse_table_ref("dbx.main.sales.nope", config))

    uc.add("main.sales.orders", "s3://bucket/orders")
    uc.errors[f"{API}/temporary-table-credentials"] = (
        403,
        {"error_code": "PERMISSION_DENIED", "message": "external use schema missing"},
    )
    with pytest.raises(SourceError, match=r"not authorized.*PERMISSION_DENIED.*EXTERNAL USE SCHEMA"):
        open_table(parse_table_ref("dbx.main.sales.orders", config))

    uc.errors[f"{API}/tables/"] = (401, {"error_code": "UNAUTHENTICATED", "message": "bad token"})
    with pytest.raises(SourceError, match=r"not authorized \(HTTP 401, UNAUTHENTICATED: bad token\)"):
        open_table(parse_table_ref("dbx.main.sales.orders", config))

    uc.errors[f"{API}/tables/"] = (500, {})
    with pytest.raises(SourceError, match="HTTP 500"):
        open_table(parse_table_ref("dbx.main.sales.orders", config))


def test_unreachable_server():
    config = _config("http://127.0.0.1:1")
    with pytest.raises(SourceError, match=r"cannot reach Unity Catalog at http://127.0.0.1:1"):
        open_table(parse_table_ref("dbx.main.sales.orders", config))


@pytest.mark.parametrize(
    ("props", "message"),
    [
        ({"uri": "thrift://x"}, "needs uri: https://"),
        (
            {"uri": "https://x", "token": "${A}", "client_id": "${B}", "client_secret": "${C}"},
            "either token or",
        ),
        ({"uri": "https://x", "client_id": "${B}"}, "both client_id and client_secret"),
        ({"uri": "https://x", "token": "dapi123"}, "looks like a secret"),
        ({"uri": "https://x", "client_id": "id", "client_secret": "s3cret"}, "looks like a secret"),
        ({"uri": "https://x", "credential_vending": "yes"}, "credential_vending must be true or false"),
    ],
)
def test_config_errors(props, message):
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": {"dbx": {"format": "unity", **props}}})


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("dbx.sales.orders", r"expected dbx.<uc_catalog>.<schema>.<table>"),
        ("dbx.a.b.c.d", r"expected dbx.<uc_catalog>.<schema>.<table>"),
        ("dbx.main.sales.orders@snapshot=1", "not valid for unity tables"),
    ],
)
def test_reference_errors(ref, message):
    with pytest.raises(ConfigError, match=message):
        parse_table_ref(ref, _config("https://x"))
