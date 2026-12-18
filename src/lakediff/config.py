"""Configuration: catalogs (lakediff.yml), table references and check files."""

from __future__ import annotations

import fnmatch
import os
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from lakediff.errors import ConfigError
from lakediff.normalize import Rules

DEFAULT_CONFIG_FILE = "lakediff.yml"
BUILTIN_DELTA_CATALOG = "delta"

_SECRET_KEY_PATTERNS = ("*secret*", "*password*", "*token*", "*credential*", "*access-key*", "*access_key*")
_NOT_SECRET_KEYS = {"credential_vending"}  # match a secret pattern but hold no secret
_ENV_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_PIN = re.compile(r"^(?P<base>.+)@(?P<kind>snapshot|version|ts)=(?P<value>[^@]+)$")


@dataclass(frozen=True)
class CatalogConfig:
    name: str
    format: str  # "iceberg" | "delta" | "hive" | "unity" | "glue"
    properties: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Config:
    catalogs: dict[str, CatalogConfig] = field(default_factory=dict)

    def catalog(self, name: str) -> CatalogConfig:
        if name in self.catalogs:
            return self.catalogs[name]
        if name == BUILTIN_DELTA_CATALOG:
            return CatalogConfig(name=name, format="delta", properties={"type": "path"})
        known = ", ".join(sorted(self.catalogs)) or "none"
        raise ConfigError(f"unknown catalog {name!r} (declared catalogs: {known})")


@dataclass(frozen=True)
class Pin:
    kind: str  # "snapshot" | "version" | "ts"
    value: str

    def as_int(self) -> int:
        try:
            return int(self.value)
        except ValueError:
            raise ConfigError(f"@{self.kind}= expects an integer, got {self.value!r}") from None

    def as_datetime(self) -> datetime:
        try:
            ts = datetime.fromisoformat(self.value)
        except ValueError:
            raise ConfigError(f"@ts= expects an ISO-8601 timestamp, got {self.value!r}") from None
        if ts.tzinfo is None:
            raise ConfigError(f"@ts= needs an explicit UTC offset, e.g. {self.value}+00:00")
        return ts


@dataclass(frozen=True)
class TableRef:
    raw: str
    catalog: CatalogConfig
    identifier: str  # "namespace.table" (Iceberg), "database.table" (Hive), a path/URI (Delta)
    pin: Pin | None = None

    @property
    def format(self) -> str:
        return self.catalog.format


@dataclass
class CheckSpec:
    name: str
    left: str
    right: str
    key: list[str]
    columns: list[str] | None = None
    exclude: list[str] = field(default_factory=list)
    where: str | None = None
    buckets: int = 1024
    rename: dict[str, str] = field(default_factory=dict)
    rules: Rules = field(default_factory=Rules)


def expand_env(value: Any) -> Any:
    """Expand ``${VAR}`` references recursively. Missing variables are an error."""
    if isinstance(value, str):

        def repl(m: re.Match[str]) -> str:
            var = m.group(1)
            if var not in os.environ:
                raise ConfigError(f"environment variable {var} is not set")
            return os.environ[var]

        return _ENV_VAR.sub(repl, value)
    if isinstance(value, dict):
        return {k: expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v) for v in value]
    return value


def _check_no_literal_secrets(where: str, value: Any) -> None:
    if isinstance(value, dict):
        for k, v in value.items():
            key = str(k).lower()
            is_secret = key not in _NOT_SECRET_KEYS and any(
                fnmatch.fnmatch(key, p) for p in _SECRET_KEY_PATTERNS
            )
            if is_secret and isinstance(v, str) and not _ENV_VAR.fullmatch(v.strip()):
                raise ConfigError(
                    f"{where}.{k} looks like a secret: use ${{ENV_VAR}} instead of a literal value"
                )
            _check_no_literal_secrets(f"{where}.{k}", v)


_HS2_AUTH = ("GSSAPI", "LDAP", "PLAIN", "NOSASL")


def _check_hive_read(name: str, props: dict[str, Any]) -> None:
    read = str(props.get("read", "auto")).lower()
    if read not in ("auto", "files", "hiveserver2"):
        raise ConfigError(f"catalog {name!r}: read must be 'auto', 'files' or 'hiveserver2', got {read!r}")
    checksums = str(props.get("checksums", "local")).lower()
    if checksums not in ("local", "hiveserver2", "trino"):
        raise ConfigError(
            f"catalog {name!r}: checksums must be 'local', 'hiveserver2' or 'trino', got {checksums!r}"
        )
    _check_trino(name, props)
    hs2 = props.get("hiveserver2")
    if hs2 is None:
        if read == "hiveserver2":
            raise ConfigError(f"catalog {name!r}: read: hiveserver2 needs a hiveserver2 block")
        if checksums == "hiveserver2":
            raise ConfigError(f"catalog {name!r}: checksums: hiveserver2 needs a hiveserver2 block")
        return
    if not isinstance(hs2, dict) or not hs2.get("host"):
        raise ConfigError(f"catalog {name!r}: hiveserver2 needs at least a host")
    auth = str(hs2.get("auth", "PLAIN")).upper()
    if auth not in _HS2_AUTH:
        raise ConfigError(
            f"catalog {name!r}: hiveserver2.auth must be one of {', '.join(_HS2_AUTH)}, got {auth!r}"
        )
    if not isinstance(hs2.get("session_config") or {}, dict):
        raise ConfigError(f"catalog {name!r}: hiveserver2.session_config must be a mapping")


def _check_trino(name: str, props: dict[str, Any]) -> None:
    """The ``trino`` block, required by ``checksums: trino`` (SPEC.md section 14)."""
    trino = props.get("trino")
    if trino is None:
        if str(props.get("checksums", "local")).lower() == "trino":
            raise ConfigError(f"catalog {name!r}: checksums: trino needs a trino block")
        return
    if not isinstance(trino, dict) or not trino.get("host") or not trino.get("catalog"):
        raise ConfigError(
            f"catalog {name!r}: trino needs at least host and catalog "
            "(the Trino catalog serving these tables)"
        )
    scheme = str(trino.get("http_scheme", "http")).lower()
    if scheme not in ("http", "https"):
        raise ConfigError(f"catalog {name!r}: trino.http_scheme must be 'http' or 'https', got {scheme!r}")
    if trino.get("password") and trino.get("token"):
        raise ConfigError(f"catalog {name!r}: trino: use either password or token, not both")
    if (trino.get("password") or trino.get("token")) and scheme != "https":
        raise ConfigError(f"catalog {name!r}: trino: password and token need http_scheme: https")
    port = trino.get("port", 1)
    if isinstance(port, bool) or not isinstance(port, int) or port <= 0:
        raise ConfigError(f"catalog {name!r}: trino.port must be a port number")
    if not isinstance(trino.get("session_properties") or {}, dict):
        raise ConfigError(f"catalog {name!r}: trino.session_properties must be a mapping")


def _check_iceberg(name: str, props: dict[str, Any]) -> None:
    checksums = str(props.get("checksums", "local")).lower()
    if checksums not in ("local", "trino"):
        raise ConfigError(f"catalog {name!r}: checksums must be 'local' or 'trino', got {checksums!r}")
    _check_trino(name, props)


def _check_unity(name: str, props: dict[str, Any]) -> None:
    uri = str(props.get("uri", ""))
    if not uri.startswith(("http://", "https://")):
        raise ConfigError(
            f"catalog {name!r}: Unity Catalog needs uri: https://<workspace> (or http://host:port)"
        )
    if props.get("token") and (props.get("client_id") or props.get("client_secret")):
        raise ConfigError(f"catalog {name!r}: use either token or client_id/client_secret, not both")
    if bool(props.get("client_id")) != bool(props.get("client_secret")):
        raise ConfigError(f"catalog {name!r}: OAuth needs both client_id and client_secret")
    checksums = str(props.get("checksums", "local")).lower()
    if checksums not in ("local", "databricks_sql"):
        raise ConfigError(
            f"catalog {name!r}: checksums must be 'local' or 'databricks_sql', got {checksums!r}"
        )
    if checksums == "databricks_sql" and not props.get("warehouse_id"):
        raise ConfigError(f"catalog {name!r}: checksums: databricks_sql needs warehouse_id (a SQL warehouse)")
    timeout = props.get("statement_timeout", 1)
    if isinstance(timeout, bool) or not isinstance(timeout, int | float) or timeout <= 0:
        raise ConfigError(f"catalog {name!r}: statement_timeout must be a number of seconds > 0")
    if not isinstance(props.get("credential_vending", True), bool):
        raise ConfigError(f"catalog {name!r}: credential_vending must be true or false")
    if not isinstance(props.get("storage_options") or {}, dict):
        raise ConfigError(f"catalog {name!r}: storage_options must be a mapping")


_GLUE_KEYS = {"region", "profile", "catalog_id", "endpoint_url", "storage_options"}


def _check_glue(name: str, props: dict[str, Any]) -> None:
    unknown = sorted(set(props) - _GLUE_KEYS)
    if unknown:
        raise ConfigError(
            f"catalog {name!r}: unknown Glue setting(s) {', '.join(unknown)}; "
            f"expected {', '.join(sorted(_GLUE_KEYS))}"
        )
    if not isinstance(props.get("storage_options") or {}, dict):
        raise ConfigError(f"catalog {name!r}: storage_options must be a mapping")


def parse_config(data: dict[str, Any] | None) -> Config:
    data = data or {}
    catalogs: dict[str, CatalogConfig] = {}
    raw_catalogs = data.get("catalogs") or {}
    if not isinstance(raw_catalogs, dict):
        raise ConfigError("'catalogs' must be a mapping")
    for name, raw in raw_catalogs.items():
        if not isinstance(raw, dict):
            raise ConfigError(f"catalog {name!r} must be a mapping")
        _check_no_literal_secrets(f"catalogs.{name}", raw)
        props = dict(raw)
        fmt = props.pop("format", None)
        if fmt not in ("iceberg", "delta", "hive", "unity", "glue"):
            raise ConfigError(
                f"catalog {name!r}: format must be 'iceberg', 'delta', 'hive', 'unity' or 'glue', got {fmt!r}"
            )
        if fmt == "hive" and not str(props.get("uri", "")).startswith("thrift://"):
            raise ConfigError(f"catalog {name!r}: Hive catalogs need uri: thrift://host:port")
        if fmt == "hive":
            _check_hive_read(name, props)
        if fmt == "iceberg":
            _check_iceberg(name, props)
        if fmt == "unity":
            _check_unity(name, props)
        if fmt == "glue":
            _check_glue(name, props)
        if fmt == "delta" and props.get("type", "path") != "path":
            raise ConfigError(f"catalog {name!r}: only type 'path' is supported for Delta in v0.1")
        catalogs[name] = CatalogConfig(name=name, format=fmt, properties=props)
    return Config(catalogs=catalogs)


def load_config(path: str | os.PathLike[str] | None = None) -> Config:
    """Load ``lakediff.yml``. Without a path, use ./lakediff.yml if it exists."""
    if path is None:
        if not Path(DEFAULT_CONFIG_FILE).exists():
            return Config()
        path = DEFAULT_CONFIG_FILE
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"config file not found: {p}")
    try:
        data = yaml.safe_load(p.read_text())
    except yaml.YAMLError as e:
        raise ConfigError(f"invalid YAML in {p}: {e}") from e
    return parse_config(data)


def parse_table_ref(raw: str, config: Config) -> TableRef:
    """Parse ``catalog.namespace.table[@pin]`` or ``catalog:path[@pin]``."""
    base, pin = raw, None
    m = _PIN.match(raw)
    if m:
        base, pin = m.group("base"), Pin(m.group("kind"), m.group("value"))

    colon = base.find(":")
    dot = base.find(".")
    if colon > 0 and (dot == -1 or colon < dot):
        catalog_name, identifier = base[:colon], base[colon + 1 :]
        catalog = config.catalog(catalog_name)
        if catalog.format != "delta":
            raise ConfigError(f"{raw!r}: 'catalog:path' references are for Delta catalogs only")
    else:
        catalog_name, _, identifier = base.partition(".")
        catalog = config.catalog(catalog_name)
        if catalog.format == "delta":
            raise ConfigError(f"{raw!r}: use 'catalog:path' for Delta catalog {catalog_name!r}")
        if "." not in identifier:
            raise ConfigError(f"{raw!r}: expected catalog.namespace.table")
        if catalog.format in ("glue", "hive") and identifier.count(".") != 1:
            raise ConfigError(f"{raw!r}: expected {catalog_name}.<database>.<table>")
        if catalog.format == "unity" and identifier.count(".") != 2:
            raise ConfigError(f"{raw!r}: expected {catalog_name}.<uc_catalog>.<schema>.<table>")
    if not identifier:
        raise ConfigError(f"{raw!r}: empty table identifier")

    if pin is not None:
        allowed = {
            "iceberg": ("snapshot", "ts"),
            "delta": ("version", "ts"),
            "unity": ("version", "ts"),
            "glue": ("snapshot", "version", "ts"),  # checked against the table's format when opened
            "hive": (),
        }[catalog.format]
        if catalog.format == "hive":
            raise ConfigError(f"{raw!r}: Hive tables are not versioned, @{pin.kind}= cannot be used")
        if pin.kind not in allowed:
            raise ConfigError(f"{raw!r}: @{pin.kind}= is not valid for {catalog.format} tables")
    return TableRef(raw=raw, catalog=catalog, identifier=identifier, pin=pin)


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    return [str(v) for v in value]


def parse_check(data: dict[str, Any], default_name: str) -> CheckSpec:
    missing = [k for k in ("left", "right", "key") if not data.get(k)]
    if missing:
        raise ConfigError(f"check {default_name!r}: missing {', '.join(missing)}")
    known = {"name", "left", "right", "key", "columns", "exclude", "where", "buckets", "rename", "rules"}
    unknown = set(data) - known
    if unknown:
        raise ConfigError(f"check {default_name!r}: unknown keys {sorted(unknown)}")
    return CheckSpec(
        name=str(data.get("name") or default_name),
        left=str(data["left"]),
        right=str(data["right"]),
        key=_as_list(data["key"]),
        columns=_as_list(data["columns"]) if data.get("columns") else None,
        exclude=_as_list(data.get("exclude")),
        where=data.get("where"),
        buckets=int(data.get("buckets", 1024)),
        rename=dict(data.get("rename") or {}),
        rules=Rules.from_dict(data.get("rules") or {}),
    )


def load_checks(path: str | os.PathLike[str]) -> list[CheckSpec]:
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"no check files: {p} does not exist")
    files = sorted([*p.glob("*.yml"), *p.glob("*.yaml")]) if p.is_dir() else [p]
    if not files:
        raise ConfigError(f"no check files (*.yml) found in {p}")
    checks = []
    for f in files:
        try:
            data = yaml.safe_load(f.read_text()) or {}
        except yaml.YAMLError as e:
            raise ConfigError(f"invalid YAML in {f}: {e}") from e
        checks.append(parse_check(data, default_name=f.stem))
    return checks
