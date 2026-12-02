"""Bounded S13 pilot. Deliberately no history range, build or publish option."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa

from ame_stocks_api.artifacts import ArtifactError
from ame_stocks_api.silver.incremental_contract import IncrementalContractError
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75CompletionRuntimeError
from ame_stocks_api.silver.s11_day_bars import S11DayBarError
from ame_stocks_api.silver.s13_minute_bars import run_minute_pilot


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ame-silver-minute-bars")
    pilot = parser.add_subparsers(dest="action", required=True).add_parser("pilot")
    pilot.add_argument("--data-root", required=True, type=Path)
    pilot.add_argument("--session", required=True, type=date.fromisoformat)
    args = parser.parse_args(argv)
    try:
        result = run_minute_pilot(args.data_root, args.session)
    except (
        ValueError,
        OSError,
        EOFError,
        ArtifactError,
        S11DayBarError,
        S75CompletionRuntimeError,
        IncrementalContractError,
        pa.ArrowException,
        pl.exceptions.PolarsError,
    ) as exc:
        parser.exit(2, f"ame-silver-minute-bars: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
