"""Single operational entry point for the small S8 IPO event release."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ame_stocks_api.silver.s8_ipos import S8IpoError, build_s8_ipos, verify_s8_ipos


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ame-silver-ipos",
        description="Build or verify the bounded S8 asset_listing_event release.",
    )
    subparsers = parser.add_subparsers(dest="action", required=True)
    for action in ("build", "verify"):
        command = subparsers.add_parser(action)
        command.add_argument("--data-root", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        result = (
            build_s8_ipos(arguments.data_root)
            if arguments.action == "build"
            else verify_s8_ipos(arguments.data_root)
        )
    except (OSError, S8IpoError, TypeError, ValueError) as exc:
        parser.exit(2, f"ame-silver-ipos: {exc}\n")
    print(
        json.dumps(
            {
                "build_id": result.build_id,
                "input_set_id": result.input_set_id,
                "lineage_artifact": result.lineage_artifact.to_dict(),
                "marker_artifact": result.marker_artifact.to_dict(),
                "output_artifact": result.output_artifact.to_dict(),
                "release_artifact": result.release_artifact.to_dict(),
                "release_id": result.release_id,
                "reused": result.reused,
                "state": "factor_ready",
                "summary": result.summary,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
