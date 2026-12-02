"""Single operational entry point for S11 unadjusted Day Flat File bars."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import pyarrow as pa

from ame_stocks_api.artifacts import ArtifactError
from ame_stocks_api.silver.contracts import SilverContractError
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75CompletionRuntimeError
from ame_stocks_api.silver.s11_daily_release import (
    build_s11_day_bars,
    verify_s11_day_bars,
)
from ame_stocks_api.silver.s11_day_bars import S11DayBarError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ame-silver-day-bars",
        description="Build or deeply verify the partitioned S11 unadjusted daily-bar release.",
    )
    commands = parser.add_subparsers(dest="action", required=True)
    build = commands.add_parser("build")
    build.add_argument("--data-root", type=Path, required=True)
    build.add_argument("--through", type=date.fromisoformat, help="Expected last XNYS session.")
    build.add_argument("--workers", type=int, default=1, help="Workers for changed sessions.")
    verify = commands.add_parser("verify")
    verify.add_argument("--data-root", type=Path, required=True)
    verify.add_argument("--release-id")
    verify.add_argument("--session", type=date.fromisoformat, action="append")
    verify.add_argument("--structure-only", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        result = (
            build_s11_day_bars(
                arguments.data_root,
                through=arguments.through,
                workers=arguments.workers,
            )
            if arguments.action == "build"
            else verify_s11_day_bars(
                arguments.data_root,
                release_id=arguments.release_id,
                sessions=frozenset(arguments.session) if arguments.session else None,
                deep=not arguments.structure_only,
            )
        )
    except (
        ArtifactError,
        KeyError,
        OSError,
        pa.ArrowException,
        S11DayBarError,
        S75CompletionRuntimeError,
        SilverContractError,
        TypeError,
        ValueError,
    ) as exc:
        parser.exit(2, f"ame-silver-day-bars: {exc}\n")
    partitions = result.partitions
    print(
        json.dumps(
            {
                "build_id": result.build_id,
                "first_partition": partitions[0].release_dict(),
                "input_set_id": result.input_set_id,
                "last_partition": partitions[-1].release_dict(),
                "raw_through": result.raw_through.isoformat(),
                "identity_ready_from": (
                    result.identity_ready_from.isoformat() if result.identity_ready_from else None
                ),
                "identity_ready_through": (
                    result.identity_ready_through.isoformat()
                    if result.identity_ready_through
                    else None
                ),
                "marker_artifact": result.marker_artifact.to_dict()
                if result.marker_artifact
                else None,
                "partition_count": len(partitions),
                "release_artifact": result.release_artifact.to_dict(),
                "release_id": result.release_id,
                "reused": result.reused,
                "reused_partition_count": sum(item.reused for item in partitions),
                "state": result.state,
                "summary": result.summary,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
