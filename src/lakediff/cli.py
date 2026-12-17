"""Command-line entry point."""

from __future__ import annotations

import sys

from lakediff import __version__


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args in (["--version"], ["-V"]):
        print(f"lakediff {__version__}")
        return 0
    print("lakediff: not implemented yet", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
