"""Unity Catalog source: Delta tables registered in Unity Catalog (Databricks or OSS server).

Unity Catalog resolves the table to its storage location and, with credential vending, gives
read-only temporary credentials for it; delta-rs then reads the table as a Delta table by path.
"""

from __future__ import annotations

import base64
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from lakediff.config import TableRef, expand_env
from lakediff.errors import SourceError
from lakediff.sources import OpenedTable
from lakediff.sources.delta import open_delta_location

API = "/api/2.1/unity-catalog"
TIMEOUT_SECONDS = 30


class UnityClient:
    """Minimal Unity Catalog REST client (only the read calls lakediff needs)."""

    def __init__(
        self,
        uri: str,
        token: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> None:
        self.uri = uri.rstrip("/")
        self.token = token
        self.client_id, self.client_secret = client_id, client_secret

    def _send(self, request: urllib.request.Request, what: str) -> dict[str, Any]:
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as e:
            raise _http_error(e, what) from None
        except (urllib.error.URLError, OSError) as e:
            reason = getattr(e, "reason", e)
            raise SourceError(f"cannot reach Unity Catalog at {self.uri}: {reason}") from None
        except ValueError as e:
            raise SourceError(f"Unity Catalog {what}: invalid JSON response: {e}") from None

    def _bearer(self) -> str | None:
        if self.token is None and self.client_id and self.client_secret:
            basic = base64.b64encode(f"{self.client_id}:{self.client_secret}".encode()).decode()
            body = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": "all-apis"}).encode()
            request = urllib.request.Request(
                f"{self.uri}/oidc/v1/token",
                data=body,
                method="POST",
                headers={
                    "Authorization": f"Basic {basic}",
                    "Content-Type": "application/x-www-form-urlencoded",
                },
            )
            token = self._send(request, "OAuth token request").get("access_token")
            if not token:
                raise SourceError("Unity Catalog OAuth token request: no access_token in the response")
            self.token = str(token)
        return self.token

    def _call(self, method: str, path: str, what: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        bearer = self._bearer()
        if bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(f"{self.uri}{API}{path}", data=data, method=method, headers=headers)
        return self._send(request, what)

    def get_table(self, full_name: str) -> dict[str, Any]:
        return self._call("GET", f"/tables/{urllib.parse.quote(full_name, safe='')}", f"table {full_name}")

    def temporary_table_credentials(self, table_id: str, full_name: str) -> dict[str, Any]:
        return self._call(
            "POST",
            "/temporary-table-credentials",
            f"temporary credentials for {full_name}",
            {"table_id": table_id, "operation": "READ"},
        )


def _http_error(e: urllib.error.HTTPError, what: str) -> SourceError:
    try:
        payload = json.loads(e.read() or b"{}")
    except ValueError:
        payload = {}
    code = payload.get("error_code") or e.reason
    message = payload.get("message") or ""
    detail = f"{code}: {message}" if message else str(code)
    if e.code == 404:
        return SourceError(f"Unity Catalog {what} not found ({detail})")
    if e.code in (401, 403):
        hint = ""
        if what.startswith("temporary credentials"):
            hint = (
                "; credential vending needs external data access enabled on the metastore and the "
                "EXTERNAL USE SCHEMA privilege, or set credential_vending: false and give storage_options"
            )
        return SourceError(f"Unity Catalog {what}: not authorized (HTTP {e.code}, {detail}){hint}")
    return SourceError(f"Unity Catalog {what}: HTTP {e.code} ({detail})")


def connect_unity(properties: dict[str, Any]) -> UnityClient:
    """Create the client for a catalog (tests replace this or point it at a fake server)."""
    return UnityClient(
        str(properties["uri"]),
        token=str(properties["token"]) if properties.get("token") else None,
        client_id=str(properties["client_id"]) if properties.get("client_id") else None,
        client_secret=str(properties["client_secret"]) if properties.get("client_secret") else None,
    )


def vended_storage_options(credentials: dict[str, Any], full_name: str) -> dict[str, str]:
    """Map a temporary-table-credentials response to delta-rs storage options."""
    aws = credentials.get("aws_temp_credentials")
    if aws:
        options = {
            "AWS_ACCESS_KEY_ID": aws["access_key_id"],
            "AWS_SECRET_ACCESS_KEY": aws["secret_access_key"],
        }
        if aws.get("session_token"):
            options["AWS_SESSION_TOKEN"] = aws["session_token"]
        return {k: str(v) for k, v in options.items()}
    sas = credentials.get("azure_user_delegation_sas")
    if sas:
        return {"azure_storage_sas_token": str(sas["sas_token"])}
    aad = credentials.get("azure_aad")
    if aad:
        return {"azure_storage_token": str(aad["aad_token"])}
    if credentials.get("gcp_oauth_token"):
        raise SourceError(
            f"{full_name}: Unity Catalog vended a GCP OAuth token, which delta-rs cannot use (its GCS "
            "client takes service-account credentials only); set credential_vending: false and use "
            "the machine's Google credentials (GOOGLE_APPLICATION_CREDENTIALS or storage_options)"
        )
    if credentials.get("r2_temp_credentials"):
        raise SourceError(
            f"{full_name}: Cloudflare R2 credentials from Unity Catalog are not supported yet; set "
            "credential_vending: false and give storage_options"
        )
    return {}


_ICEBERG_HINT = (
    "read managed Iceberg tables with an iceberg catalog on Unity Catalog's Iceberg REST endpoint "
    "(type: rest, uri: <workspace>/api/2.1/unity-catalog/iceberg-rest, warehouse: <catalog>, token)"
)


def _check_supported(raw: str, table: dict[str, Any]) -> None:
    table_type = str(table.get("table_type") or "").upper()
    fmt = str(table.get("data_source_format") or "").upper()
    if table_type == "VIEW":
        raise SourceError(f"{raw}: Unity Catalog views are not supported, diff the underlying tables")
    if table_type in ("MATERIALIZED_VIEW", "STREAMING_TABLE"):
        raise SourceError(
            f"{raw}: {table_type.lower().replace('_', ' ')}s are managed by Databricks pipelines and "
            "cannot be read from storage"
        )
    if table_type == "FOREIGN":
        raise SourceError(
            f"{raw}: foreign tables (Lakehouse Federation) are not supported, diff the source table"
        )
    if table_type not in ("MANAGED", "EXTERNAL"):
        raise SourceError(f"{raw}: unsupported Unity Catalog table type {table_type or '?'}")
    if fmt == "ICEBERG":
        raise SourceError(f"{raw}: this is an Iceberg table; {_ICEBERG_HINT}")
    if fmt != "DELTA":
        raise SourceError(f"{raw}: only Delta tables are supported from Unity Catalog, got {fmt or '?'}")
    if not table.get("storage_location"):
        raise SourceError(f"{raw}: Unity Catalog returned no storage location")


def open_unity(ref: TableRef) -> OpenedTable:
    props = expand_env(ref.catalog.properties)
    client = connect_unity(props)
    full_name = ref.identifier
    table = client.get_table(full_name)
    raw = ref.raw.split("@", 1)[0]
    _check_supported(raw, table)
    location = str(table["storage_location"])

    options = {k: str(v) for k, v in (props.get("storage_options") or {}).items()}
    scheme = urllib.parse.urlparse(location).scheme.lower()
    if props.get("credential_vending", True) and scheme not in ("", "file"):
        if not table.get("table_id"):
            raise SourceError(f"{raw}: Unity Catalog returned no table_id, cannot request credentials")
        credentials = client.temporary_table_credentials(str(table["table_id"]), full_name)
        options.update(vended_storage_options(credentials, raw))
    opened = open_delta_location(ref, location, options)
    if str(props.get("checksums", "local")).lower() == "databricks_sql":
        from lakediff.sources.databricks_sql import (
            DEFAULT_STATEMENT_TIMEOUT,
            DatabricksChecksums,
            StatementClient,
        )

        timeout = float(props.get("statement_timeout", DEFAULT_STATEMENT_TIMEOUT))
        statements = StatementClient(client, str(props["warehouse_id"]), timeout)
        version = int(opened.version.removeprefix("version="))
        opened.remote = DatabricksChecksums(statements, full_name, version, opened.schema)
    return opened
