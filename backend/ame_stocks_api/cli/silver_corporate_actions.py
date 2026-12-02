"""Single operational entry point for the combined S9/S10 event release."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ame_stocks_api.silver.contracts import SilverContractError
from ame_stocks_api.silver.s8_s10_event_release import EventReleaseError
from ame_stocks_api.silver.s9_s10_corporate_actions import (
    CorporateActionError,
    build_s9_s10_corporate_actions,
    verify_s9_s10_corporate_actions,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ame-silver-corporate-actions",
        description="Build or verify the combined S9 split and S10 dividend event release.",
    )
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("build", "verify"):
        command = commands.add_parser(action)
        command.add_argument("--data-root", type=Path, required=True)
        if action == "verify":
            command.add_argument("--release-id")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        result = (
            build_s9_s10_corporate_actions(arguments.data_root)
            if arguments.action == "build"
            else verify_s9_s10_corporate_actions(
                arguments.data_root, release_id=arguments.release_id
            )
        )
    except (
        CorporateActionError,
        EventReleaseError,
        KeyError,
        OSError,
        SilverContractError,
        TypeError,
        ValueError,
    ) as exc:
        parser.exit(2, f"ame-silver-corporate-actions: {exc}\n")
    print(
        json.dumps(
            {
                "build_id": result.build_id,
                "dividend_output_artifact": result.dividend_output_artifact.to_dict(),
                "input_set_id": result.input_set_id,
                "marker_artifact": result.marker_artifact.to_dict()
                if result.marker_artifact
                else None,
                "release_artifact": result.release_artifact.to_dict(),
                "release_id": result.release_id,
                "release_available_session": (
                    result.release_available_session.isoformat()
                    if result.release_available_session
                    else None
                ),
                "reused": result.reused,
                "split_output_artifact": result.split_output_artifact.to_dict(),
                "state": "factor_ready_for_s11",
                "summary": result.summary,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
