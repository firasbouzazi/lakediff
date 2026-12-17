from __future__ import annotations

import json

import pytest
import yaml

from lakediff import __version__
from lakediff.cli import main
from lakediff.report import render_text


def _write_config(lake, tmp_path):
    path = tmp_path / "lakediff.yml"
    path.write_text(yaml.safe_dump({"catalogs": {"ice": {"format": "iceberg", **lake.catalog_props}}}))
    return str(path)


@pytest.fixture
def tables(lake, orders, tmp_path):
    """Iceberg orders vs a Delta copy with one missing row, one changed row; plus an exact copy."""
    left, _ = lake.iceberg("orders", orders)
    same, _ = lake.delta("same", orders)
    changed = orders.slice(1).set_column(
        2,
        orders.schema.field("amount"),
        [[v + 100 if i == 5 else v for i, v in enumerate(orders["amount"].to_pylist()[1:])]],
    )
    other, _ = lake.delta("other", changed)
    return {"left": left, "same": same, "other": other, "config": _write_config(lake, tmp_path)}


def test_version(capsys):
    assert main(["--version"]) == 0
    assert __version__ in capsys.readouterr().out


def test_identical_exit_0(tables, capsys):
    code = main([tables["left"], tables["same"], "--key", "order_id", "--config", tables["config"]])
    out = capsys.readouterr().out
    assert code == 0, out
    assert "PASS  schema identical (5 columns)" in out
    assert "PASS  100 rows on both sides (metadata)" in out
    assert "PASS  all 1,024 buckets match" in out
    assert "PASS  identical" in out


def test_differences_exit_1(tables, capsys):
    code = main(
        [tables["left"], tables["other"], "-k", "order_id", "-c", tables["config"], "--buckets", "64"]
    )
    out = capsys.readouterr().out
    assert code == 1, out
    assert "DIFF  100 vs 99 rows (-1, metadata)" in out
    assert "DIFF  2 / 64 buckets differ -> 2 rows" in out
    assert "1 only in left, 1 changed" in out
    assert "WARN  `amount` differs on 1 row  <- constant offset +100" in out
    assert "e.g. order_id=7:" in out
    assert "DIFF  tables differ" in out


def test_json_output(tables, capsys):
    code = main([tables["left"], tables["other"], "--key", "order_id", "-c", tables["config"], "--json"])
    data = json.loads(capsys.readouterr().out)
    assert code == 1
    assert data["identical"] is False
    assert data["rows"] == {"only_left": 1, "only_right": 0, "changed": 1, "duplicate_keys": 0}
    assert data["counts"] == {"left": 100, "right": 99, "source": "metadata"}
    assert data["left"].startswith("ice.sales.orders@snapshot=")
    assert data["right"].endswith("@version=0")
    (profile,) = data["profiles"]
    assert profile["column"] == "amount"
    assert profile["hints"] == ["constant offset +100"]
    kinds = sorted(m["kind"] for m in data["mismatches"])
    assert kinds == ["changed", "only_left"]
    changed = next(m for m in data["mismatches"] if m["kind"] == "changed")
    assert changed["left"]["created_at"].startswith("2024-01-01T")  # datetimes serialized


def test_rules_excludes_and_where_options(tables, capsys):
    args = [tables["left"], tables["other"], "-k", "order_id", "-c", tables["config"]]
    assert main([*args, "--where", "order_id > 1", "--exclude", "amount"]) == 0
    assert main([*args, "--where", "order_id > 1", "--rule", "float_tolerance=200"]) == 0
    capsys.readouterr()


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["ice.sales.nope", "delta:/x", "-k", "id"], "Iceberg table not found"),
        (["nocat.sales.orders", "delta:/x", "-k", "id"], "unknown catalog"),
        (["{left}", "{same}", "-k", "missing"], "key column 'missing' not found"),
        (["{left}", "{same}", "-k", "order_id", "--rule", "bogus=1"], "unknown rules"),
        (["{left}", "{same}", "-k", "order_id", "--rename", "nope"], "NAME=VALUE"),
        (["{left}", "{same}", "-k", "order_id", "--where", "order_id >>> 1"], "invalid where"),
    ],
)
def test_errors_exit_2(tables, capsys, args, message):
    args = [a.format(**tables) for a in args]
    assert main([*args, "-c", tables["config"]]) == 2
    assert message in capsys.readouterr().err


def test_usage_error_exit_2(capsys):
    assert main(["only-one-arg"]) == 2
    assert "required" in capsys.readouterr().err


def test_json_error(tables, capsys):
    assert main(["ice.sales.nope", "delta:/x", "-k", "id", "-c", tables["config"], "--json"]) == 2
    assert "not found" in json.loads(capsys.readouterr().out)["error"]


def _check(path, name, left, right, **extra):
    (path / f"{name}.yml").write_text(
        yaml.safe_dump({"left": left, "right": right, "key": "order_id", **extra})
    )


def test_run_checks(tables, tmp_path, capsys):
    checks = tmp_path / "checks"
    checks.mkdir()
    _check(checks, "a_same", tables["left"], tables["same"])
    assert main(["run", str(checks), "-c", tables["config"]]) == 0
    assert "1 checks: 1 identical, 0 different, 0 errors" in capsys.readouterr().out

    _check(checks, "b_other", tables["left"], tables["other"], rules={"float_tolerance": 0.01})
    assert main(["run", str(checks), "-c", tables["config"]]) == 1
    out = capsys.readouterr().out
    assert "b_other: ice.sales.orders@snapshot=" in out
    assert "2 checks: 1 identical, 1 different, 0 errors" in out

    _check(checks, "c_broken", "ice.sales.nope", tables["same"])
    assert main(["run", str(checks), "-c", tables["config"], "--json"]) == 2
    data = json.loads(capsys.readouterr().out)
    assert data["identical"] is False
    assert [c.get("identical") for c in data["checks"]] == [True, False, None]
    assert "not found" in data["checks"][2]["error"]


def test_run_missing_directory(tmp_path, capsys):
    assert main(["run", str(tmp_path / "none")]) == 2
    assert "no check files" in capsys.readouterr().err


def test_summary_matches_cli_lines(lake, orders):
    from lakediff import diff

    left, _ = lake.iceberg("orders", orders)
    right, _ = lake.delta("orders", orders.slice(0, 99))
    text = render_text(diff(left, right, key="order_id", config=lake.config))
    assert text.splitlines()[0].startswith("ice.sales.orders@snapshot=")
    assert "DIFF  100 vs 99 rows (-1, metadata)" in text
    assert text.splitlines()[-1] == "DIFF  tables differ"
