"""Single operational entry point for S11 unadjusted Day Flat File bars."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ame_stocks_api.silver.s11_day_bars import (
    S11DayBarError,
    build_s11_day_bars,
    verify_s11_day_bars,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ame-silver-day-bars",
        description="Build or deeply verify the partitioned S11 unadjusted daily-bar release.",
    )
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("build", "verify"):
        command = commands.add_parser(action)
        command.add_argument("--data-root", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        result = (
            build_s11_day_bars(arguments.data_root)
            if arguments.action == "build"
            else verify_s11_day_bars(arguments.data_root)
        )
    except (S11DayBarError, OSError, TypeError, ValueError) as exc:
        parser.exit(2, f"ame-silver-day-bars: {exc}\n")
    partitions = result.partitions
    print(
        json.dumps(
            {
                "build_id": result.build_id,
                "first_partition": partitions[0].release_dict(),
                "input_set_id": result.input_set_id,
                "last_partition": partitions[-1].release_dict(),
                "marker_artifact": result.marker_artifact.to_dict(),
                "partition_count": len(partitions),
                "release_artifact": result.release_artifact.to_dict(),
                "release_id": result.release_id,
                "reused": result.reused,
                "reused_partition_count": sum(item.reused for item in partitions),
                "state": "factor_ready_for_s12",
                "summary": result.summary,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
