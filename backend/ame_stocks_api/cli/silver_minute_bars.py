"""Single-day S13 pilot or checkpointed split-volume Full. Neither action publishes."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa

from ame_stocks_api.artifacts import ArtifactError
from ame_stocks_api.silver.incremental_contract import IncrementalContractError
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75CompletionRuntimeError
from ame_stocks_api.silver.s11_day_bars import S11DayBarError
from ame_stocks_api.silver.s13_full import Stores, build_full, full_status
from ame_stocks_api.silver.s13_minute_bars import run_minute_pilot


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ame-silver-minute-bars")
    commands = parser.add_subparsers(dest="action", required=True)
    pilot = commands.add_parser("pilot")
    pilot.add_argument("--data-root", required=True, type=Path)
    pilot.add_argument("--session", required=True, type=date.fromisoformat)
    build = commands.add_parser("build", help="start or resume the frozen 2,513-session Full")
    build.add_argument("--data-root", required=True, type=Path)
    build.add_argument("--system-root", required=True, type=Path)
    build.add_argument("--probe", action="store_true", help="verify just the two split-side days")
    commands.add_parser("status", help="read-only checkpoint").add_argument(
        "--data-root", required=True, type=Path
    )
    args = parser.parse_args(argv)
    try:
        if args.action == "pilot":
            result = run_minute_pilot(args.data_root, args.session)
        elif args.action == "status":
            result = full_status(args.data_root)
        else:
            result = build_full(
                Stores(args.data_root, args.system_root),
                probe=args.probe,
                progress=lambda msg: print(
                    json.dumps(msg, sort_keys=True), file=sys.stderr, flush=True
                ),
            )
    except (
        ValueError,
        OSError,
        EOFError,
        sqlite3.Error,
        ArtifactError,
        S11DayBarError,
        S75CompletionRuntimeError,
        IncrementalContractError,
        pa.ArrowException,
        pl.exceptions.PolarsError,
    ) as exc:
        parser.exit(2, f"ame-silver-minute-bars: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    return 75 if args.action == "build" and result["state"] == "paused_space" else 0


if __name__ == "__main__":
    raise SystemExit(main())
