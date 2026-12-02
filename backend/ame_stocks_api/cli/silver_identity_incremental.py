"""Single local-only CLI for S7.5 I3 production staging and verification."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from ame_stocks_api.artifacts import safe_relative_path
from ame_stocks_api.downloads.plan import market_session_dates
from ame_stocks_api.silver.asset_incremental import (
    load_s4_asset_session_run_spec,
    load_s4_session_receipt_plan,
    parent_frontier_from_session_receipt,
    prepare_s4_asset_session_run_spec,
    run_s4_asset_session_incremental,
    verify_s4_incremental_git_checkout,
)
from ame_stocks_api.silver.asset_incremental_contract import S4SessionRunReceipt
from ame_stocks_api.silver.asset_source import canonical_asset_session_manifest_paths
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.calendar_artifact import (
    XNYSCalendarArtifact,
    build_xnys_calendar_artifact,
    load_xnys_calendar_artifact,
    require_xnys_calendar_extension,
    write_xnys_calendar_artifact,
)
from ame_stocks_api.silver.external_figi_resolution import (
    ExternalFigiBackfillResult,
    capture_external_figi_resolution,
)
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_i3_delta_io import (
    I3ProductionDeltaRunConfig,
    PreparedI3ProductionDeltaRunSpec,
    prepare_i3_production_delta_run_spec,
    production_i2_receipt_path,
    store_i3_production_delta_config,
)
from ame_stocks_api.silver.incremental_i3_migration_io import (
    load_compact_base_materializer,
)
from ame_stocks_api.silver.incremental_i3_production import (
    I3ProductionStageError,
    I3ProductionStageResult,
    stage_i3_production_base,
    stage_i3_production_delta,
    verify_i3_production_deep_attestation,
)
from ame_stocks_api.silver.incremental_i3_production_contract import (
    I3ProductionResourceCaps,
    I3ProductionRunKind,
    LoadedI3ProductionStaging,
    load_i3_production_run_spec_exact,
)
from ame_stocks_api.silver.incremental_i3_production_inputs import (
    I3ProductionBaseRunConfig,
    PreparedI3ProductionBaseRunSpec,
    prepare_i3_production_base_run_spec,
    store_i3_production_base_config,
)
from ame_stocks_api.silver.incremental_s75_completion_runtime import (
    S75_CURRENT_MARKER_PATH,
    S75CompletionConfig,
    S75CompletionResult,
    prepare_s75_completion,
    stage_s75_completion,
    verify_s75_completion,
)


class I3ProductionCliError(RuntimeError):
    """Raised for an unavailable or malformed production CLI binding."""


class _AwaitingBronze(RuntimeError):
    def __init__(self, session: date) -> None:
        self.session = session
        super().__init__(f"next Bronze assets pair is not complete for {session.isoformat()}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ame-silver-identity-incremental",
        description=(
            "Stage or exact-verify S7.5 I3 native-v2 candidates. "
            "Every command is local-only and grants no publish authority."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True)
    prepare_base = commands.add_parser("prepare-base")
    _add_data_root(prepare_base)
    _add_pin(prepare_base, "config", required=False)
    for label in ("s7-release-set", "s4-release-set", "i2-base-frontier"):
        _add_pin(prepare_base, label, required=False)
    prepare_base.add_argument("--run-available-session")
    for field in (
        "rss-bytes-hard-cap",
        "disk-free-bytes-hard-floor",
        "temporary-bytes-hard-cap",
        "output-bytes-hard-cap",
        "output-rows-hard-cap",
    ):
        prepare_base.add_argument(f"--{field}", type=int)
    prepare_delta = commands.add_parser("prepare-delta")
    _add_delta_inputs(prepare_delta)
    run_delta = commands.add_parser(
        "run-delta",
        help="append one S4/S7.5 session from the current marker and completed Bronze inputs",
    )
    _add_delta_inputs(run_delta)
    backfill_figi = commands.add_parser(
        "backfill-missing-figi",
        help=("capture OpenFIGI/Nasdaq evidence and attach a bounded external identity overlay"),
    )
    _add_data_root(backfill_figi)
    backfill_figi.add_argument(
        "--refresh-unresolved",
        action="store_true",
        help="retry previously attempted unresolved keys; resolved keys remain immutable",
    )
    for name in ("stage-base", "stage-delta"):
        command = commands.add_parser(name)
        _add_data_root(command)
        _add_pin(command, "run-spec")
    for name in ("verify-base", "verify-delta"):
        command = commands.add_parser(name)
        _add_data_root(command)
        _add_pin(command, "completion")
        _add_pin(command, "deep-attestation")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        root = Path(args.data_root).expanduser().resolve()
        if args.command == "prepare-base":
            prepared = _prepare_base(root, args)
            payload = {
                "command": args.command,
                "config": prepared.config_artifact.to_dict(),
                "identity_policy_bundle": (prepared.identity_policy_bundle_artifact.to_dict()),
                "publish_authorized": False,
                "run_kind": "base",
                "run_spec": prepared.run_spec_artifact.to_dict(),
                "run_spec_id": prepared.run_spec.run_spec_id,
                "state": "prepared",
            }
        elif args.command == "prepare-delta":
            prepared = _prepare_delta(root, args)
            payload = {
                "command": args.command,
                "config": prepared.config_artifact.to_dict(),
                "publish_authorized": False,
                "run_kind": "delta",
                "run_spec": prepared.run_spec_artifact.to_dict(),
                "run_spec_id": prepared.run_spec.run_spec_id,
                "state": "prepared",
            }
        elif args.command == "run-delta":
            prior = _load_current_s75(root, required=False)
            prepared = _prepare_delta(root, args, current=prior, prepare_s4=True)
            carried_external = None
            ready_available = prepared.run_spec.run_available_session
            if prior is not None:
                if (
                    prepared.run_spec.parent_shadow_completion_artifact
                    != prior.config.delta_completion_artifact
                    or prepared.run_spec.parent_deep_attestation_artifact
                    != prior.config.delta_deep_attestation_artifact
                ):
                    raise I3ProductionCliError(
                        "run-delta parent differs from the current S7.5 marker"
                    )
                carried_external = prior.config.external_figi_resolution_artifact
                ready_available = max(
                    ready_available,
                    prior.config.completion_available_session,
                )
            staged = _stage_delta(root, prepared.run_spec_artifact)
            ready_available = max(ready_available, first_xnys_open_after(datetime.now(UTC))[0])
            ready_config = S75CompletionConfig(
                delta_completion_artifact=staged.completion_pin,
                delta_deep_attestation_artifact=staged.deep_attestation_pin,
                completion_available_session=ready_available,
                external_figi_resolution_artifact=carried_external,
            )
            _, ready_config_pin = prepare_s75_completion(root, ready_config)
            ready = stage_s75_completion(
                root,
                ready_config_pin,
                expected_current=prior.sentinel_artifact if prior is not None else None,
            )
            payload = {
                **_stage_payload(args.command, staged),
                "factor_summary": ready.summary.to_dict(),
                "s7_5_completion": ready.sentinel_artifact.to_dict(),
                "s7_5_state": "factor_ready_for_s8",
                "s8_started": False,
            }
        elif args.command == "backfill-missing-figi":
            backfill, ready = _backfill_missing_figi(
                root,
                refresh_unresolved=args.refresh_unresolved,
            )
            payload = {
                "command": args.command,
                "external_figi_release": backfill.release_artifact.to_dict(),
                "external_figi_release_id": backfill.release.release_id,
                "external_figi_summary": backfill.application_summary.to_dict(),
                "publish_authorized": False,
                "reused": backfill.reused,
                "s7_5_completion": ready.sentinel_artifact.to_dict(),
                "s7_5_state": "factor_ready_for_s8",
                "s8_started": False,
                "state": "completed",
            }
        elif args.command == "stage-base":
            result = _stage_base(root, _pin_from_args(args, "run_spec"))
            payload = _stage_payload(args.command, result)
        elif args.command == "stage-delta":
            result = _stage_delta(root, _pin_from_args(args, "run_spec"))
            payload = _stage_payload(args.command, result)
        else:
            kind = (
                I3ProductionRunKind.BASE
                if args.command == "verify-base"
                else I3ProductionRunKind.DELTA
            )
            completion = _pin_from_args(args, "completion")
            deep = _pin_from_args(args, "deep_attestation")
            loaded = verify_i3_production_deep_attestation(
                root,
                completion,
                deep,
                expected_kind=kind,
            )
            payload = _loaded_payload(
                args.command,
                loaded,
                completion_pin=completion,
                deep_attestation_pin=deep,
                reused=True,
            )
    except _AwaitingBronze as exc:
        payload = {
            "command": args.command,
            "state": "awaiting_source",
            "next_session": exc.session.isoformat(),
            "reason": str(exc),
            "publish_authorized": False,
        }
    except Exception as exc:
        failure: dict[str, object] = {
            "command": args.command,
            "error": str(exc),
            "state": "failed",
        }
        if isinstance(exc, I3ProductionStageError) and exc.failed_receipt_pin is not None:
            failure["failed_receipt"] = exc.failed_receipt_pin.to_dict()
        print(json.dumps(failure, allow_nan=False, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(payload, allow_nan=False, sort_keys=True))
    return 0


def _stage_base(root: Path, run_spec_pin: ArtifactPin) -> I3ProductionStageResult:
    run_spec = _load_run_spec(root, run_spec_pin)
    if run_spec.run_kind is not I3ProductionRunKind.BASE:
        raise I3ProductionCliError("stage-base requires an exact base RunSpec")
    materializer = load_compact_base_materializer(data_root=root, run_spec=run_spec)
    return stage_i3_production_base(root, run_spec_pin, materializer=materializer)


def _prepare_base(
    root: Path,
    args: argparse.Namespace,
) -> PreparedI3ProductionBaseRunSpec:
    config_pin = _optional_pin_from_args(args, "config")
    direct_prefixes = ("s7_release_set", "s4_release_set", "i2_base_frontier")
    direct_pins = tuple(_optional_pin_from_args(args, item) for item in direct_prefixes)
    cap_fields = (
        "rss_bytes_hard_cap",
        "disk_free_bytes_hard_floor",
        "temporary_bytes_hard_cap",
        "output_bytes_hard_cap",
        "output_rows_hard_cap",
    )
    direct_scalars = (args.run_available_session, *(getattr(args, item) for item in cap_fields))
    if config_pin is not None:
        if any(item is not None for item in (*direct_pins, *direct_scalars)):
            raise I3ProductionCliError(
                "prepare-base accepts either one exact config pin or direct exact inputs"
            )
    else:
        if any(item is None for item in (*direct_pins, *direct_scalars)):
            raise I3ProductionCliError(
                "direct prepare-base requires three exact pins, run availability, and all caps"
            )
        try:
            available = date.fromisoformat(args.run_available_session)
        except ValueError as exc:
            raise I3ProductionCliError(
                "run availability must be a canonical ISO session date"
            ) from exc
        if available.isoformat() != args.run_available_session:
            raise I3ProductionCliError("run availability must be a canonical ISO session date")
        config = I3ProductionBaseRunConfig(
            s7_release_set_artifact=direct_pins[0],
            s4_release_set_artifact=direct_pins[1],
            i2_base_frontier_artifact=direct_pins[2],
            run_available_session=available,
            resource_caps=I3ProductionResourceCaps(
                **{field: getattr(args, field) for field in cap_fields}
            ),
        )
        config_pin = store_i3_production_base_config(root, config)
    return prepare_i3_production_base_run_spec(root, config_pin)


def _stage_delta(root: Path, run_spec_pin: ArtifactPin) -> I3ProductionStageResult:
    run_spec = _load_run_spec(root, run_spec_pin)
    if run_spec.run_kind is not I3ProductionRunKind.DELTA:
        raise I3ProductionCliError("stage-delta requires an exact delta RunSpec")
    try:
        from ame_stocks_api.silver.incremental_i3_delta_io import (
            load_production_delta_materializer,
        )
    except ModuleNotFoundError as exc:
        if exc.name != "ame_stocks_api.silver.incremental_i3_delta_io":
            raise
        raise I3ProductionCliError(
            "stage-delta is fail-closed: no production delta IO adapter is installed"
        ) from exc
    materializer = load_production_delta_materializer(
        data_root=root,
        run_spec=run_spec,
    )
    return stage_i3_production_delta(root, run_spec_pin, materializer=materializer)


def _prepare_delta(
    root: Path,
    args: argparse.Namespace,
    *,
    current: S75CompletionResult | None = None,
    prepare_s4: bool = False,
) -> PreparedI3ProductionDeltaRunSpec:
    config_pin = _optional_pin_from_args(args, "config")
    direct_prefixes = (
        "parent_completion",
        "parent_deep_attestation",
        "i2_receipt",
    )
    direct_pins = tuple(_optional_pin_from_args(args, item) for item in direct_prefixes)
    cap_fields = (
        "rss_bytes_hard_cap",
        "disk_free_bytes_hard_floor",
        "temporary_bytes_hard_cap",
        "output_bytes_hard_cap",
        "output_rows_hard_cap",
    )
    direct_scalars = (args.run_available_session, *(getattr(args, item) for item in cap_fields))
    no_direct_values = all(item is None for item in (*direct_pins, *direct_scalars))
    if config_pin is not None:
        if any(item is not None for item in (*direct_pins, *direct_scalars)):
            raise I3ProductionCliError(
                "prepare-delta accepts either one exact config pin or direct exact inputs"
            )
    elif no_direct_values:
        config_pin = store_i3_production_delta_config(
            root, _automatic_delta_config(root, current=current, prepare_s4=prepare_s4)
        )
    else:
        if any(item is None for item in (*direct_pins, *direct_scalars)):
            raise I3ProductionCliError(
                "direct prepare-delta requires parent completion/deep, one I2 receipt, "
                "run availability, and all caps"
            )
        try:
            available = date.fromisoformat(args.run_available_session)
        except ValueError as exc:
            raise I3ProductionCliError(
                "run availability must be a canonical ISO session date"
            ) from exc
        if available.isoformat() != args.run_available_session:
            raise I3ProductionCliError("run availability must be a canonical ISO session date")
        config = I3ProductionDeltaRunConfig(
            parent_completion_artifact=direct_pins[0],
            parent_deep_attestation_artifact=direct_pins[1],
            i2_receipt_artifact=direct_pins[2],
            run_available_session=available,
            resource_caps=I3ProductionResourceCaps(
                **{field: getattr(args, field) for field in cap_fields}
            ),
        )
        config_pin = store_i3_production_delta_config(root, config)
    return prepare_i3_production_delta_run_spec(root, config_pin)


def _automatic_delta_config(
    root: Path, *, current: S75CompletionResult | None = None, prepare_s4: bool = False
) -> I3ProductionDeltaRunConfig:
    if current is None:
        current = _load_current_s75(root, required=True)
    assert current is not None
    calendar = load_xnys_calendar_artifact(
        root,
        calendar_artifact_id=current.run_spec.calendar.calendar_artifact_id,
        expected_sha256=current.run_spec.calendar.artifact.sha256,
    )
    sessions = tuple(item.session_date for item in calendar.sessions)
    try:
        parent_index = sessions.index(current.run_spec.terminal_session)
    except ValueError as exc:
        raise I3ProductionCliError("current terminal session is absent from XNYS calendar") from exc
    if parent_index + 1 < len(sessions):
        target = sessions[parent_index + 1]
    else:
        terminal = sessions[parent_index]
        target = market_session_dates(terminal + timedelta(days=1), terminal + timedelta(days=14))[
            0
        ]
    receipt_relative = production_i2_receipt_path(target)
    receipt_path = safe_relative_path(root, receipt_relative)
    if not receipt_path.exists() and prepare_s4:
        _prepare_next_s4(root, current, calendar, target)
    if not receipt_path.is_file() or receipt_path.is_symlink():
        raise I3ProductionCliError(f"next S4/I2 session is not ready: {target.isoformat()}")
    receipt_content = receipt_path.read_bytes()
    try:
        receipt = S4SessionRunReceipt.from_dict(json.loads(receipt_content))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise I3ProductionCliError("next S4/I2 receipt is invalid") from exc
    if receipt.session_date != target:
        raise I3ProductionCliError("next S4/I2 receipt names another session")
    receipt_pin = ArtifactPin(
        path=receipt_relative,
        sha256=hashlib.sha256(receipt_content).hexdigest(),
        bytes=len(receipt_content),
    )
    return I3ProductionDeltaRunConfig(
        parent_completion_artifact=current.config.delta_completion_artifact,
        parent_deep_attestation_artifact=current.config.delta_deep_attestation_artifact,
        i2_receipt_artifact=receipt_pin,
        run_available_session=max(
            current.run_spec.run_available_session,
            receipt.receipt_available_session,
        ),
        resource_caps=current.run_spec.resource_caps,
    )


def _prepare_next_s4(
    root: Path, current: S75CompletionResult, calendar: XNYSCalendarArtifact, target: date
) -> None:
    resumed = load_s4_asset_session_run_spec(root, target)
    if resumed is None:
        for relative in canonical_asset_session_manifest_paths(target):
            manifest = safe_relative_path(root, relative)
            if not manifest.exists():
                raise _AwaitingBronze(target)
            if not manifest.is_file() or manifest.is_symlink():
                raise I3ProductionCliError("next Bronze asset manifest is not a regular file")
            status = json.loads(manifest.read_bytes()).get("status")
            if status in {"in_progress", "failed"}:
                raise _AwaitingBronze(target)
            if status != "complete":
                raise I3ProductionCliError("next Bronze asset manifest has an invalid status")

    (prior_pin,) = current.run_spec.i2_receipts
    receipt, prior_spec = load_s4_session_receipt_plan(root, prior_pin.artifact)
    if (
        receipt.receipt_id != prior_pin.receipt_id
        or receipt.session_date != current.run_spec.terminal_session
    ):
        raise I3ProductionCliError("current S7.5 marker does not bind the completed S4 frontier")
    frontier = parent_frontier_from_session_receipt(receipt, prior_pin.artifact)
    if resumed is not None:
        if resumed.parent_frontier != frontier:
            raise I3ProductionCliError("interrupted S4 session belongs to a different frontier")
        run_s4_asset_session_incremental(root, resumed)
        return

    repo_root = Path(__file__).resolve().parents[3]
    writer = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repo_root, text=True, timeout=10
    ).strip()
    verify_s4_incremental_git_checkout(repo_root, writer)
    available = max(first_xnys_open_after(datetime.now(UTC))[0], receipt.receipt_available_session)
    required_end = max(target, available)
    if required_end > calendar.end_session:
        extended_end = market_session_dates(required_end, required_end + timedelta(days=90))[-1]
        extended = build_xnys_calendar_artifact(calendar.start_session, extended_end)
        require_xnys_calendar_extension(calendar, extended)
        write_xnys_calendar_artifact(root, extended)
        calendar = extended
    spec = prepare_s4_asset_session_run_spec(
        root,
        session_date=target,
        parent_frontier=frontier,
        calendar_artifact_id=calendar.calendar_artifact_id,
        calendar_artifact_sha256=calendar.sha256,
        reference_binding=prior_spec.reference_binding,
        receipt_available_session=available,
        writer_git_commit=writer,
    )
    run_s4_asset_session_incremental(root, spec)


def _backfill_missing_figi(
    root: Path,
    *,
    refresh_unresolved: bool,
) -> tuple[ExternalFigiBackfillResult, object]:
    current = _load_current_s75(root, required=True)
    assert current is not None
    calendar = load_xnys_calendar_artifact(
        root,
        calendar_artifact_id=current.run_spec.calendar.calendar_artifact_id,
        expected_sha256=current.run_spec.calendar.artifact.sha256,
    )
    backfill = capture_external_figi_resolution(
        root,
        target_artifact=current.summary.target_partition,
        target_row_count=current.summary.universe_row_count,
        target_session=current.summary.terminal_session,
        calendar=calendar,
        existing_release_artifact=current.config.external_figi_resolution_artifact,
        api_key=os.environ.get("OPENFIGI_API_KEY"),
        refresh_unresolved=refresh_unresolved,
    )
    if backfill.reused:
        return backfill, current
    ready_config = S75CompletionConfig(
        delta_completion_artifact=current.config.delta_completion_artifact,
        delta_deep_attestation_artifact=current.config.delta_deep_attestation_artifact,
        completion_available_session=max(
            current.config.completion_available_session,
            backfill.release.release_available_session,
        ),
        external_figi_resolution_artifact=backfill.release_artifact,
    )
    _, ready_config_pin = prepare_s75_completion(root, ready_config)
    ready = stage_s75_completion(root, ready_config_pin, expected_current=current.sentinel_artifact)
    if ready.external_figi_resolution != backfill.release:
        raise I3ProductionCliError("S7.5 marker external FIGI release differs")
    return backfill, ready


def _load_current_s75(root: Path, *, required: bool) -> S75CompletionResult | None:
    marker_path = safe_relative_path(root, S75_CURRENT_MARKER_PATH)
    if not marker_path.is_file() or marker_path.is_symlink():
        if required:
            raise I3ProductionCliError("current S7.5 factor-ready marker is missing")
        return None
    marker_content = marker_path.read_bytes()
    return verify_s75_completion(
        root,
        ArtifactPin(
            path=S75_CURRENT_MARKER_PATH,
            sha256=hashlib.sha256(marker_content).hexdigest(),
            bytes=len(marker_content),
        ),
    )


def _load_run_spec(root: Path, pin: ArtifactPin):
    return load_i3_production_run_spec_exact(
        pin,
        lambda relative: _read_exact_local(root, relative),
    )


def _read_exact_local(root: Path, relative: str) -> bytes:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise I3ProductionCliError(f"exact local artifact is missing: {relative}")
    return path.read_bytes()


def _stage_payload(command: str, result: I3ProductionStageResult) -> dict[str, object]:
    return _loaded_payload(
        command,
        result.loaded,
        completion_pin=result.completion_pin,
        deep_attestation_pin=result.deep_attestation_pin,
        reused=result.reused,
    )


def _loaded_payload(
    command: str,
    loaded: LoadedI3ProductionStaging,
    *,
    completion_pin: ArtifactPin,
    deep_attestation_pin: ArtifactPin,
    reused: bool,
) -> dict[str, object]:
    return {
        "checkpoint_id": loaded.checkpoint.checkpoint_id,
        "command": command,
        "completion": completion_pin.to_dict(),
        "deep_attestation": deep_attestation_pin.to_dict(),
        "gate_a_release_id": loaded.gate_a_manifest.release_id,
        "native_v2_envelope_id": loaded.manifest.release_id,
        "publish_authorized": False,
        "reused": reused,
        "run_kind": loaded.run_spec.run_kind.value,
        "run_spec_id": loaded.run_spec.run_spec_id,
        "state": "awaiting_review",
    }


def _add_data_root(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--data-root", required=True)


def _add_delta_inputs(parser: argparse.ArgumentParser) -> None:
    _add_data_root(parser)
    _add_pin(parser, "config", required=False)
    for label in ("parent-completion", "parent-deep-attestation", "i2-receipt"):
        _add_pin(parser, label, required=False)
    parser.add_argument("--run-available-session")
    for field in (
        "rss-bytes-hard-cap",
        "disk-free-bytes-hard-floor",
        "temporary-bytes-hard-cap",
        "output-bytes-hard-cap",
        "output-rows-hard-cap",
    ):
        parser.add_argument(f"--{field}", type=int)


def _add_pin(
    parser: argparse.ArgumentParser,
    label: str,
    *,
    required: bool = True,
) -> None:
    option = label.replace("-", "_")
    parser.add_argument(f"--{label}-path", required=required, dest=f"{option}_path")
    parser.add_argument(f"--{label}-sha256", required=required, dest=f"{option}_sha256")
    parser.add_argument(
        f"--{label}-bytes",
        required=required,
        type=int,
        dest=f"{option}_bytes",
    )


def _pin_from_args(args: argparse.Namespace, prefix: str) -> ArtifactPin:
    return ArtifactPin(
        path=getattr(args, f"{prefix}_path"),
        sha256=getattr(args, f"{prefix}_sha256"),
        bytes=getattr(args, f"{prefix}_bytes"),
    )


def _optional_pin_from_args(
    args: argparse.Namespace,
    prefix: str,
) -> ArtifactPin | None:
    values = (
        getattr(args, f"{prefix}_path"),
        getattr(args, f"{prefix}_sha256"),
        getattr(args, f"{prefix}_bytes"),
    )
    if all(value is None for value in values):
        return None
    if any(value is None for value in values):
        raise I3ProductionCliError(f"{prefix.replace('_', '-')} pin is incomplete")
    return ArtifactPin(path=values[0], sha256=values[1], bytes=values[2])


__all__ = ["I3ProductionCliError", "build_parser", "main"]


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
