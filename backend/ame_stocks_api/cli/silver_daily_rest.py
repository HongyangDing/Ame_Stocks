"""Operational entry point for the S12 REST Daily Market Summary."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import pyarrow as pa

from ame_stocks_api.artifacts import ArtifactError
from ame_stocks_api.silver.incremental_contract import IncrementalContractError
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75CompletionRuntimeError
from ame_stocks_api.silver.s11_day_bars import S11DayBarError
from ame_stocks_api.silver.s12_daily_release import build_s12_daily_rest, verify_s12_daily_rest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ame-silver-daily-rest")
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("build", "verify"):
        command = commands.add_parser(name)
        command.add_argument("--data-root", type=Path, required=True)
        command.add_argument("--workers", type=int, default=1)
        if name == "build":
            command.add_argument("--through", type=date.fromisoformat)
        else:
            command.add_argument("--release-id")
            command.add_argument("--session", type=date.fromisoformat, action="append")
            command.add_argument("--structure-only", action="store_true")
    args = parser.parse_args(argv)
    extra = {}
    try:
        if args.action == "build":
            result = build_s12_daily_rest(
                args.data_root, through=args.through, workers=args.workers
            )
            release = result.release
            extra = {
                "reused_partitions": result.reused_partitions,
                "compared_again": result.compared_again,
                "reused_release": result.reused_release,
            }
        else:
            release = verify_s12_daily_rest(
                args.data_root,
                release_id=args.release_id,
                sessions=frozenset(args.session) if args.session else None,
                deep=not args.structure_only,
                workers=args.workers,
            )
    except (
        ArtifactError,
        IncrementalContractError,
        S11DayBarError,
        S75CompletionRuntimeError,
        OSError,
        KeyError,
        TypeError,
        ValueError,
        pa.ArrowException,
    ) as exc:
        parser.exit(2, f"ame-silver-daily-rest: {exc}\n")
    print(
        json.dumps(
            {
                **release.summary,
                **extra,
                "release_id": release.release_id,
                "release_artifact": release.artifact.to_dict(),
                "release_available_session": release.available_session.isoformat(),
                "flat_comparison_release": release.flat_release.to_dict(),
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
