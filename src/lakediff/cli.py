"""Command-line interface.

    lakediff <left> <right> --key order_id [--buckets 1024] [--config lakediff.yml] [--json]
    lakediff run checks/ [--config lakediff.yml] [--json]

Exit codes: 0 identical, 1 differences found, 2 error.
"""

from __future__ import annotations

import argparse
import json
import sys
import traceback
from collections.abc import Callable
from typing import Any

import yaml
from rich.console import Console
from rich.markup import escape

from lakediff import __version__
from lakediff.compare import diff, diff_check
from lakediff.config import load_checks, load_config
from lakediff.errors import ConfigError, LakediffError
from lakediff.normalize import Rules
from lakediff.report import DIFF, PASS, WARN, DiffResult, build_report

EXIT_IDENTICAL, EXIT_DIFFERENT, EXIT_ERROR = 0, 1, 2

_STYLES = {PASS: "bold green", WARN: "bold yellow", DIFF: "bold red"}


def _split(values: list[str] | None) -> list[str]:
    """Accept both ``--key a --key b`` and ``--key a,b``."""
    return [v.strip() for value in values or [] for v in value.split(",") if v.strip()]


def _pairs(values: list[str] | None, option: str) -> dict[str, str]:
    out = {}
    for value in values or []:
        name, sep, val = value.partition("=")
        if not sep or not name.strip():
            raise ConfigError(f"{option} expects NAME=VALUE, got {value!r}")
        out[name.strip()] = val.strip()
    return out


def _common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--config", "-c", help="config file (default: ./lakediff.yml if present)")
    p.add_argument("--json", action="store_true", help="print the result as JSON")
    p.add_argument("--max-rows", type=int, default=10_000, help="max mismatching rows kept (default 10000)")
    p.add_argument("--version", action="version", version=f"lakediff {__version__}")


def _diff_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="lakediff",
        description="Diff two lakehouse tables. Use 'lakediff run <checks>' to run check files.",
        epilog="Exit codes: 0 identical, 1 differences found, 2 error.",
    )
    p.add_argument("left", help="left table, e.g. my_catalog.sales.orders or delta:/path@version=3")
    p.add_argument("right", help="right table")
    p.add_argument(
        "--key", "-k", action="append", required=True, help="key column(s), repeat or comma-separate"
    )
    p.add_argument("--buckets", type=int, default=1024, help="number of checksum buckets (default 1024)")
    p.add_argument("--columns", action="append", help="only compare these columns (plus the key)")
    p.add_argument("--exclude", "-x", action="append", help="columns to leave out")
    p.add_argument("--where", help="SQL predicate applied to both sides")
    p.add_argument("--rename", action="append", metavar="LEFT=RIGHT", help="column renamed on the right")
    p.add_argument("--rule", action="append", metavar="NAME=VALUE", help="e.g. float_tolerance=0.01")
    _common(p)
    return p


def _run_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="lakediff run", description="Run check files (*.yml).")
    p.add_argument("checks", help="a check file or a directory of check files")
    _common(p)
    return p


def _guard(err: Console, fn: Callable[[], Any]) -> tuple[Any, str | None]:
    """Run ``fn``. Expected errors become a message; unexpected ones also print a traceback."""
    try:
        return fn(), None
    except LakediffError as e:
        return None, str(e)
    except Exception as e:
        err.print(escape(traceback.format_exc()), style="dim")
        return None, f"{type(e).__name__}: {e}"


def _print_report(console: Console, result: DiffResult) -> None:
    lines = build_report(result)
    console.print(f"[bold]{escape(lines[0].text)}[/bold]")
    for line in lines[1:]:
        if line.status:
            console.print(f"[{_STYLES[line.status]}]{line.status:<5}[/] {escape(line.text)}")
        else:
            console.print(f"      [dim]{escape(line.text)}[/dim]")


def _cmd_diff(argv: list[str], out: Console, err: Console) -> int:
    args = _diff_parser().parse_args(argv)

    def run() -> DiffResult:
        rules = {k: yaml.safe_load(v) for k, v in _pairs(args.rule, "--rule").items()}
        return diff(
            args.left,
            args.right,
            _split(args.key),
            columns=_split(args.columns) or None,
            exclude=_split(args.exclude),
            where=args.where,
            buckets=args.buckets,
            rename=_pairs(args.rename, "--rename"),
            rules=Rules.from_dict(rules),
            config=load_config(args.config),
            max_rows=args.max_rows,
        )

    result, error = _guard(err, run)
    if error is not None:
        if args.json:
            print(json.dumps({"error": error}, indent=2))
        err.print(f"[bold red]error:[/] {escape(error)}")
        return EXIT_ERROR
    if args.json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        _print_report(out, result)
    return EXIT_IDENTICAL if result.identical else EXIT_DIFFERENT


def _cmd_run(argv: list[str], out: Console, err: Console) -> int:
    args = _run_parser().parse_args(argv)
    loaded, error = _guard(err, lambda: (load_config(args.config), load_checks(args.checks)))
    if error is not None:
        if args.json:
            print(json.dumps({"error": error}, indent=2))
        err.print(f"[bold red]error:[/] {escape(error)}")
        return EXIT_ERROR
    config, checks = loaded

    outcomes: list[dict[str, Any]] = []
    for i, check in enumerate(checks):
        result, error = _guard(err, lambda check=check: diff_check(check, config))
        outcomes.append({"name": check.name, "error": error} if error else result.to_dict())
        if args.json:
            continue
        if i:
            out.print()
        if error:
            out.print(f"[bold]{escape(check.name)}[/bold]")
            out.print(f"[bold red]ERROR[/] {escape(error)}")
        else:
            _print_report(out, result)

    errors = sum("error" in o for o in outcomes)
    identical = sum(bool(o.get("identical")) for o in outcomes)
    exit_code = EXIT_ERROR if errors else EXIT_IDENTICAL if identical == len(outcomes) else EXIT_DIFFERENT
    if args.json:
        print(json.dumps({"identical": exit_code == EXIT_IDENTICAL, "checks": outcomes}, indent=2))
    else:
        out.print()
        different = len(outcomes) - identical - errors
        noun = "check" if len(outcomes) == 1 else "checks"
        out.print(
            f"[bold]{len(outcomes)} {noun}:[/] {identical} identical, {different} different, {errors} errors"
        )
    return exit_code


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    out = Console(highlight=False)
    err = Console(stderr=True, highlight=False)
    if args in (["--version"], ["-V"]):
        print(f"lakediff {__version__}")
        return EXIT_IDENTICAL
    try:
        if args and args[0] == "run":
            return _cmd_run(args[1:], out, err)
        return _cmd_diff(args, out, err)
    except SystemExit as e:  # argparse: --help exits 0, usage errors exit 2
        return EXIT_IDENTICAL if e.code in (0, None) else EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
