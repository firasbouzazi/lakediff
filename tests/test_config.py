from __future__ import annotations

import pytest

from lakediff.config import (
    Config,
    expand_env,
    load_checks,
    load_config,
    parse_config,
    parse_table_ref,
)
from lakediff.errors import ConfigError

CONFIG = parse_config(
    {
        "catalogs": {
            "ice": {"format": "iceberg", "type": "rest", "uri": "http://localhost:8181"},
            "lake": {"format": "delta", "type": "path"},
            "cdh": {"format": "hive", "uri": "thrift://hms:9083"},
        }
    }
)


@pytest.mark.parametrize(
    ("raw", "fmt", "identifier", "pin"),
    [
        ("ice.sales.orders", "iceberg", "sales.orders", None),
        ("ice.sales.orders@snapshot=8421", "iceberg", "sales.orders", ("snapshot", "8421")),
        ("ice.sales.orders@ts=2024-01-01T00:00:00+00:00", "iceberg", "sales.orders", ("ts", None)),
        ("lake:s3://bucket/orders", "delta", "s3://bucket/orders", None),
        ("lake:/data/orders@version=12", "delta", "/data/orders", ("version", "12")),
        ("delta:/tmp/x.y/orders", "delta", "/tmp/x.y/orders", None),
        ("cdh.sales.orders", "hive", "sales.orders", None),
    ],
)
def test_parse_table_ref(raw, fmt, identifier, pin):
    ref = parse_table_ref(raw, CONFIG)
    assert ref.format == fmt
    assert ref.identifier == identifier
    if pin is None:
        assert ref.pin is None
    else:
        assert ref.pin.kind == pin[0]
        if pin[1]:
            assert ref.pin.value == pin[1]


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ("nope.sales.orders", "unknown catalog"),
        ("ice.orders", "catalog.namespace.table"),
        ("ice:/path", "Delta catalogs only"),
        ("lake.sales.orders", "use 'catalog:path'"),
        ("ice.sales.orders@version=3", "not valid for iceberg"),
        ("lake:/p@snapshot=3", "not valid for delta"),
        ("cdh.sales.orders@snapshot=3", "not versioned"),
        ("cdh:/path", "Delta catalogs only"),
    ],
)
def test_parse_table_ref_errors(raw, message):
    with pytest.raises(ConfigError, match=message):
        parse_table_ref(raw, CONFIG)


def test_ts_pin_requires_offset():
    ref = parse_table_ref("lake:/p@ts=2024-01-01T00:00:00", CONFIG)
    with pytest.raises(ConfigError, match="UTC offset"):
        ref.pin.as_datetime()


def test_expand_env(monkeypatch):
    monkeypatch.setenv("TOKEN", "abc")
    assert expand_env({"a": ["x-${TOKEN}"], "b": 1}) == {"a": ["x-abc"], "b": 1}
    monkeypatch.delenv("TOKEN")
    with pytest.raises(ConfigError, match="TOKEN is not set"):
        expand_env("${TOKEN}")


@pytest.mark.parametrize(
    "props",
    [
        {"credential": "id:secret"},
        {"token": "abc"},
        {"storage_options": {"AWS_SECRET_ACCESS_KEY": "abc"}},
        {"s3.secret-access-key": "abc"},
    ],
)
def test_literal_secrets_rejected(props):
    with pytest.raises(ConfigError, match="looks like a secret"):
        parse_config({"catalogs": {"c": {"format": "iceberg", "type": "rest", **props}}})


def test_secrets_from_env_accepted():
    cfg = parse_config(
        {"catalogs": {"c": {"format": "iceberg", "type": "rest", "credential": "${ICEBERG_CREDENTIAL}"}}}
    )
    assert cfg.catalogs["c"].properties["credential"] == "${ICEBERG_CREDENTIAL}"


@pytest.mark.parametrize(
    ("catalogs", "message"),
    [
        ({"c": {"format": "hudi"}}, "format must be"),
        ({"c": {"format": "hive", "uri": "http://hms:9083"}}, "thrift://"),
        ({"c": {"format": "delta", "type": "unity"}}, "only type 'path'"),
        ({"c": "x"}, "must be a mapping"),
    ],
)
def test_invalid_catalogs(catalogs, message):
    with pytest.raises(ConfigError, match=message):
        parse_config({"catalogs": catalogs})


def test_load_config_default_missing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert load_config() == Config()
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "missing.yml")


def test_load_checks(tmp_path):
    (tmp_path / "orders.yml").write_text(
        "left: ice.sales.orders\n"
        "right: lake:/data/orders\n"
        "key: order_id\n"
        "exclude: [etl_ts]\n"
        "buckets: 64\n"
        "rename: {amount: amount_eur}\n"
        "rules: {null_equals_empty_string: true, float_tolerance: 0.01}\n"
    )
    (tmp_path / "bad.yaml").write_text("left: a\n")
    with pytest.raises(ConfigError, match="missing right, key"):
        load_checks(tmp_path)
    (tmp_path / "bad.yaml").unlink()
    (check,) = load_checks(tmp_path)
    assert check.name == "orders"
    assert check.key == ["order_id"]
    assert check.buckets == 64
    assert check.rename == {"amount": "amount_eur"}
    assert check.rules.null_equals_empty_string is True
    assert check.rules.float_tolerance == 0.01


def test_unknown_rule_rejected(tmp_path):
    (tmp_path / "c.yml").write_text("left: a\nright: b\nkey: k\nrules: {nul_is_empty: true}\n")
    with pytest.raises(ConfigError, match="unknown rules"):
        load_checks(tmp_path)
