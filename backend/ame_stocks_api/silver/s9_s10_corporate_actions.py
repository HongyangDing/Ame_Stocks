"""Lightweight, exact S9/S10 split and dividend event materialization.

The release keeps provider events at event grain.  It never expands adjustment
factors into a daily table and never uses Massive's historical cumulative
factor as an event ratio.  S15 will consume the independently calculated split
ratio and the selected USD dividend candidates.
"""

from __future__ import annotations

import gc
import gzip
import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from itertools import groupby
from pathlib import Path
from typing import Final

import pyarrow as pa
import pyarrow.parquet as pq

from ame_stocks_api.artifacts import (
    safe_relative_path,
    sha256_file,
    stable_digest,
    write_bytes_immutable,
    write_json_atomic,
)
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin, IncrementalContractError
from ame_stocks_api.silver.s8_s10_event_contracts import (
    DAILY_DIVIDEND_CONTRACT,
    DAILY_SPLIT_CONTRACT,
)
from ame_stocks_api.silver.s9_s10_contract import (
    DIVIDEND_EVENT_CONTRACT,
    SPLIT_EVENT_CONTRACT,
)
from ame_stocks_api.silver.s9_s10_economic_events import ADJUSTMENT_READY, group_adjustments
from ame_stocks_api.silver.s75_event_identity import EventDayBindings
from ame_stocks_api.silver.s75_identity_snapshot import (
    AliasIdentityInterval,
    S75IdentitySnapshot,
    S75IdentitySnapshotError,
    load_s75_identity_snapshot,
)
from ame_stocks_core import PROVIDER_CONTRACT_VERSION, ProviderDataset, ProviderRequest

S9_S10_RULE_VERSION: Final = "s9_s10_corporate_actions_release_v1"
S9_S10_SOURCE_RULE_VERSION: Final = "s9_s10_massive_exact_source_v1"
S9_S10_TRANSFORM_RULE_VERSION: Final = "s9_s10_event_transform_v1"
_PROVIDER_FACTOR_TOLERANCE: Final = 1e-6
S9_S10_ALGORITHM_DIGEST: Final = stable_digest(
    {
        "dividend_candidate": "selected_exact_identity_usd_only",
        "identity_binding": "exact_event_date_terminal_s7_5_alias_interval_only",
        "provider_revisions": "unique_latest_capture_or_no_selection",
        "source_duplicates": "collapse_exact_payload_occurrences",
        "split_price_factor": "split_from_divided_by_split_to",
        "split_ratio_new_per_old": "split_to_divided_by_split_from",
        "provider_factor_tolerance": _PROVIDER_FACTOR_TOLERANCE,
        "transform_rule_version": S9_S10_TRANSFORM_RULE_VERSION,
    }
)

S9_S10_CURRENT_MARKER_PATH: Final = "manifests/silver/s9_s10/corporate_actions/S9_S10_COMPLETE.json"
_RELEASE_ROOT: Final = "manifests/silver/s9_s10/corporate_actions/releases"
_SPLIT_DATA_ROOT: Final = "silver/schema=v1/corporate_actions/split_event"
_DIVIDEND_DATA_ROOT: Final = "silver/schema=v1/corporate_actions/dividend_event"
_IDENTITY_REQUIRED_FIELDS: Final = (
    "asset_id",
    "canonical_composite_figi",
    "alias_segment_id",
    "alias_resolution_version_id",
)
_KNOWN_SPLIT_TYPES: Final = frozenset({"forward_split", "reverse_split", "stock_dividend"})


class CorporateActionError(RuntimeError):
    """Raised when S9/S10 inputs or outputs do not reproduce exactly."""


@dataclass(frozen=True, slots=True)
class CorporateActionSourceOccurrence:
    dataset: str
    provider_event_id: str
    event_version_id: str
    event_date: date
    normalized: Mapping[str, object]
    source_payload_sha256: str
    source_capture_at_utc: datetime
    source_available_session: date
    source_request_id: str
    source_manifest_path: str
    source_manifest_sha256: str
    source_artifact_path: str
    source_artifact_sha256: str
    source_page_sequence: int
    source_row_ordinal: int

    def lineage_payload(self) -> dict[str, object]:
        return {
            "event_version_id": self.event_version_id,
            "source_artifact_path": self.source_artifact_path,
            "source_artifact_sha256": self.source_artifact_sha256,
            "source_capture_at_utc": self.source_capture_at_utc.isoformat(),
            "source_manifest_path": self.source_manifest_path,
            "source_manifest_sha256": self.source_manifest_sha256,
            "source_page_sequence": self.source_page_sequence,
            "source_request_id": self.source_request_id,
            "source_row_ordinal": self.source_row_ordinal,
        }


@dataclass(frozen=True, slots=True)
class CorporateActionSourceInventory:
    dataset: str
    manifests: tuple[Mapping[str, object], ...]
    occurrences: tuple[CorporateActionSourceOccurrence, ...]

    @property
    def inventory_id(self) -> str:
        return stable_digest(self.logical_payload())

    @property
    def row_count(self) -> int:
        return len(self.occurrences)

    def logical_payload(self) -> dict[str, object]:
        return {
            "artifact_type": "s9_s10_corporate_action_source_inventory",
            "dataset": self.dataset,
            "manifests": list(self.manifests),
            "rule_version": S9_S10_SOURCE_RULE_VERSION,
        }

    def to_dict(self) -> dict[str, object]:
        dates = [item.event_date for item in self.occurrences]
        return {
            "event_date_max": max(dates).isoformat(),
            "event_date_min": min(dates).isoformat(),
            "inventory_id": self.inventory_id,
            "manifest_count": len(self.manifests),
            "row_count": self.row_count,
            **self.logical_payload(),
        }


@dataclass(frozen=True, slots=True)
class S9S10BuildResult:
    input_set_id: str
    build_id: str
    release_id: str
    release_artifact: ArtifactPin
    marker_artifact: ArtifactPin | None
    split_output_artifact: ArtifactPin
    dividend_output_artifact: ArtifactPin
    summary: Mapping[str, object]
    reused: bool
    release_available_session: date | None = None


def load_corporate_action_source_inventory(
    data_root: Path,
    dataset: str,
    *,
    manifest_paths: Iterable[str] | None = None,
) -> CorporateActionSourceInventory:
    """Authenticate every selected Bronze manifest and response page for one dataset."""

    if dataset not in {ProviderDataset.SPLITS.value, ProviderDataset.DIVIDENDS.value}:
        raise CorporateActionError("corporate-action dataset must be splits or dividends")
    root = data_root.expanduser().resolve()
    manifest_root = f"manifests/massive/{dataset}"
    if manifest_paths is None:
        directory = safe_relative_path(root, manifest_root)
        if not directory.is_dir() or directory.is_symlink():
            raise CorporateActionError(f"Bronze {dataset} manifest directory is missing or unsafe")
        selected = tuple(
            sorted(path.relative_to(root).as_posix() for path in directory.glob("*.json"))
        )
    else:
        selected = tuple(sorted(manifest_paths))
    if not selected or len(selected) != len(set(selected)):
        raise CorporateActionError(f"{dataset} requires a nonempty unique manifest set")

    manifests: list[Mapping[str, object]] = []
    occurrences: list[CorporateActionSourceOccurrence] = []
    for relative in selected:
        manifest, manifest_occurrences = _read_manifest(root, dataset, relative)
        manifests.append(manifest)
        occurrences.extend(manifest_occurrences)
    request_ids = [str(item["request_id"]) for item in manifests]
    if len(request_ids) != len(set(request_ids)):
        raise CorporateActionError(f"{dataset} source inventory repeats a request ID")
    page_paths = [
        str(page["artifact"]["path"]) for manifest in manifests for page in manifest["pages"]
    ]
    if len(page_paths) != len(set(page_paths)):
        raise CorporateActionError(f"{dataset} source inventory binds one page more than once")
    return CorporateActionSourceInventory(dataset, tuple(manifests), tuple(occurrences))


def _read_manifest(
    root: Path,
    dataset: str,
    relative: str,
) -> tuple[Mapping[str, object], tuple[CorporateActionSourceOccurrence, ...]]:
    prefix = f"manifests/massive/{dataset}/"
    if (
        not relative.startswith(prefix)
        or "/" in relative[len(prefix) :]
        or not relative.endswith(".json")
    ):
        raise CorporateActionError(f"{dataset} manifest path is outside its namespace")
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise CorporateActionError(f"{dataset} manifest is missing or unsafe: {relative}")
    content = path.read_bytes()
    manifest_pin = ArtifactPin(relative, hashlib.sha256(content).hexdigest(), len(content))
    document = _strict_json(content, label=f"{dataset} manifest")
    if not isinstance(document, dict):
        raise CorporateActionError(f"{dataset} manifest root must be an object")
    if (
        document.get("manifest_schema_version") != 1
        or document.get("provider") != "massive"
        or document.get("dataset") != dataset
        or document.get("status") != "complete"
        or document.get("provider_contract_version") != PROVIDER_CONTRACT_VERSION
        or document.get("checkpoint") is not None
    ):
        raise CorporateActionError(
            f"{dataset} manifest identity, schema, or terminal state is invalid"
        )
    request_value = _mapping(document.get("request"), f"{dataset} request")
    provider_dataset = ProviderDataset(dataset)
    try:
        request = ProviderRequest(
            dataset=provider_dataset,
            start=_iso_date(request_value.get("start"), f"{dataset} request start"),
            end=_iso_date(request_value.get("end"), f"{dataset} request end"),
            asset_ids=tuple(_array(request_value.get("asset_ids"), f"{dataset} request asset_ids")),
            adjusted=request_value.get("adjusted"),
            parameters=tuple(
                sorted(
                    (str(key), str(value))
                    for key, value in _mapping(
                        request_value.get("parameters"), f"{dataset} request parameters"
                    ).items()
                )
            ),
        )
    except (TypeError, ValueError) as exc:
        raise CorporateActionError(f"{dataset} manifest request is invalid") from exc
    request_id = _digest(document.get("request_id"), f"{dataset} request ID")
    if request.canonical_dict() != request_value:
        raise CorporateActionError(f"{dataset} request scope is noncanonical")
    if request.request_id != request_id or path.name != f"{request_id}.json":
        raise CorporateActionError(f"{dataset} request ID or filename does not reproduce")
    capture_at = _utc_datetime(document.get("completed_at"), f"{dataset} completed_at")
    created_at = _utc_datetime(document.get("created_at"), f"{dataset} created_at")
    updated_at = _utc_datetime(document.get("updated_at"), f"{dataset} updated_at")
    if not created_at <= capture_at <= updated_at:
        raise CorporateActionError(f"{dataset} manifest timestamps are not ordered")
    available_session = first_xnys_open_after(capture_at)[0]
    provider_version = document.get("provider_version")
    if not isinstance(provider_version, str) or not provider_version:
        raise CorporateActionError(f"{dataset} provider version is missing")

    artifacts = _array(document.get("artifacts"), f"{dataset} artifacts")
    if not artifacts:
        raise CorporateActionError(f"complete {dataset} manifest has no response pages")
    page_projections: list[Mapping[str, object]] = []
    occurrences: list[CorporateActionSourceOccurrence] = []
    for expected_sequence, value in enumerate(artifacts):
        artifact = _mapping(value, f"{dataset} artifact")
        sequence = _native_int(
            artifact.get("sequence"), f"{dataset} page sequence", nonnegative=True
        )
        if sequence != expected_sequence:
            raise CorporateActionError(f"{dataset} page sequences are not contiguous")
        artifact_path = str(artifact.get("path"))
        candidate = Path(artifact_path)
        expected_parent = f"bronze/massive/{dataset}/request_id={request_id}"
        if (
            candidate.is_absolute()
            or candidate.parent.as_posix() != expected_parent
            or candidate.name != f"page-{sequence:05d}.json.gz"
        ):
            raise CorporateActionError(f"{dataset} page path is noncanonical")
        if artifact.get("content_type") != "application/json":
            raise CorporateActionError(f"{dataset} page is not declared as JSON")
        is_last = sequence == len(artifacts) - 1
        continuation = artifact.get("next_continuation")
        if artifact.get("is_last") is not is_last or (
            (is_last and continuation is not None)
            or (not is_last and (not isinstance(continuation, str) or not continuation))
        ):
            raise CorporateActionError(f"{dataset} page terminal metadata is invalid")
        page_path = safe_relative_path(root, artifact_path)
        if not page_path.is_file() or page_path.is_symlink():
            raise CorporateActionError(f"{dataset} response page is missing: {artifact_path}")
        compressed = page_path.read_bytes()
        stored_sha = _digest(artifact.get("stored_sha256"), f"{dataset} stored SHA-256")
        if (
            len(compressed)
            != _native_int(artifact.get("compressed_bytes"), "compressed_bytes", nonnegative=True)
            or hashlib.sha256(compressed).hexdigest() != stored_sha
        ):
            raise CorporateActionError(f"{dataset} compressed page differs from its pin")
        try:
            raw = gzip.decompress(compressed)
        except (gzip.BadGzipFile, OSError, EOFError) as exc:
            raise CorporateActionError(f"{dataset} response page is not valid gzip") from exc
        raw_sha = _digest(artifact.get("raw_sha256"), f"{dataset} raw SHA-256")
        if (
            len(raw) != _native_int(artifact.get("raw_bytes"), "raw_bytes", nonnegative=True)
            or hashlib.sha256(raw).hexdigest() != raw_sha
        ):
            raise CorporateActionError(f"{dataset} raw page differs from its pin")
        envelope = _strict_json(raw, label=f"{dataset} response")
        if (
            not isinstance(envelope, dict)
            or envelope.get("status") != "OK"
            or not isinstance(envelope.get("request_id"), str)
            or not envelope["request_id"]
        ):
            raise CorporateActionError(f"{dataset} response envelope is invalid")
        rows = _array(envelope.get("results"), f"{dataset} results")
        record_count = _native_int(
            artifact.get("record_count"), f"{dataset} record_count", nonnegative=True
        )
        if len(rows) != record_count:
            raise CorporateActionError(f"{dataset} row count differs from its manifest")
        page_projections.append(
            {
                "artifact": ArtifactPin(artifact_path, stored_sha, len(compressed)).to_dict(),
                "raw_bytes": len(raw),
                "raw_sha256": raw_sha,
                "record_count": record_count,
                "sequence": sequence,
            }
        )
        for ordinal, row_value in enumerate(rows):
            row = _mapping(row_value, f"{dataset} source row")
            normalized, event_date, payload_sha = _normalize_row(dataset, row)
            if not request.start <= event_date <= request.end:
                raise CorporateActionError(f"{dataset} event date falls outside request window")
            version_id = stable_digest(
                {
                    "dataset": dataset,
                    "provider": "massive",
                    "source_payload": dict(row),
                    "version_rule": S9_S10_TRANSFORM_RULE_VERSION,
                }
            )
            occurrences.append(
                CorporateActionSourceOccurrence(
                    dataset=dataset,
                    provider_event_id=str(normalized["provider_event_id"]),
                    event_version_id=version_id,
                    event_date=event_date,
                    normalized=normalized,
                    source_payload_sha256=payload_sha,
                    source_capture_at_utc=capture_at,
                    source_available_session=available_session,
                    source_request_id=request_id,
                    source_manifest_path=relative,
                    source_manifest_sha256=manifest_pin.sha256,
                    source_artifact_path=artifact_path,
                    source_artifact_sha256=stored_sha,
                    source_page_sequence=sequence,
                    source_row_ordinal=ordinal,
                )
            )
    projection = {
        "capture_at_utc": capture_at.isoformat(),
        "manifest_artifact": manifest_pin.to_dict(),
        "pages": page_projections,
        "provider_version": provider_version,
        "request": request.canonical_dict(),
        "request_id": request_id,
    }
    return projection, tuple(occurrences)


def _normalize_row(
    dataset: str,
    row: Mapping[str, object],
) -> tuple[Mapping[str, object], date, str]:
    canonical = _canonical_json(dict(row), newline=False)
    payload_sha = hashlib.sha256(canonical).hexdigest()
    if dataset == ProviderDataset.SPLITS.value:
        required = {
            "adjustment_type",
            "execution_date",
            "id",
            "split_from",
            "split_to",
            "ticker",
        }
        missing = sorted(required.difference(row))
        if missing:
            raise CorporateActionError(f"split source row is missing fields: {missing}")
        execution_date = _iso_date(row.get("execution_date"), "split execution_date")
        normalized = {
            "provider_event_id": _key_text(row.get("id"), "split id"),
            "ticker": _key_text(row.get("ticker"), "split ticker"),
            "execution_date": execution_date,
            "adjustment_type": _key_text(row.get("adjustment_type"), "split adjustment_type"),
            "split_from": _positive_float(row.get("split_from"), "split_from"),
            "split_to": _positive_float(row.get("split_to"), "split_to"),
            "provider_historical_adjustment_factor": _optional_nonnegative_float(
                row.get("historical_adjustment_factor"),
                "split historical_adjustment_factor",
            ),
        }
        return normalized, execution_date, payload_sha

    required = {
        "cash_amount",
        "distribution_type",
        "ex_dividend_date",
        "frequency",
        "id",
        "ticker",
    }
    missing = sorted(required.difference(row))
    if missing:
        raise CorporateActionError(f"dividend source row is missing fields: {missing}")
    ex_date = _iso_date(row.get("ex_dividend_date"), "dividend ex_dividend_date")
    normalized = {
        "provider_event_id": _key_text(row.get("id"), "dividend id"),
        "ticker": _key_text(row.get("ticker"), "dividend ticker"),
        "declaration_date": _optional_date(
            row.get("declaration_date"), "dividend declaration_date"
        ),
        "ex_dividend_date": ex_date,
        "record_date": _optional_date(row.get("record_date"), "dividend record_date"),
        "pay_date": _optional_date(row.get("pay_date"), "dividend pay_date"),
        "cash_amount": _positive_float(row.get("cash_amount"), "dividend cash_amount"),
        "split_adjusted_cash_amount": _optional_positive_float(
            row.get("split_adjusted_cash_amount"), "dividend split_adjusted_cash_amount"
        ),
        "currency": _optional_key_text(row.get("currency"), "dividend currency"),
        "frequency": _native_int(row.get("frequency"), "dividend frequency", nonnegative=True),
        "distribution_type": _key_text(row.get("distribution_type"), "dividend distribution_type"),
        "provider_historical_adjustment_factor": _optional_nonnegative_float(
            row.get("historical_adjustment_factor"),
            "dividend historical_adjustment_factor",
        ),
    }
    return normalized, ex_date, payload_sha


def build_s9_s10_corporate_actions(
    data_root: Path,
    *,
    now: datetime | None = None,
) -> S9S10BuildResult:
    """Publish day-bound corporate actions without rewriting a previous release."""

    from ame_stocks_api.silver.s8_s10_event_release import build_day_events

    return _day_event_result(build_day_events(data_root, "s9_s10", now=now))


def _day_event_result(release) -> S9S10BuildResult:
    doc = release.document
    return S9S10BuildResult(
        doc["input_set_id"],
        doc["build_id"],
        doc["release_id"],
        release.release_artifact,
        release.marker_artifact,
        release.output("split_event"),
        release.output("dividend_event"),
        doc["qa_summary"],
        release.reused,
        date.fromisoformat(doc["release_available_session"]),
    )


def _build_s9_s10_v1(
    data_root: Path,
    *,
    now: datetime | None = None,
) -> S9S10BuildResult:
    """Build or reuse one atomic S9/S10 release and update its current marker."""

    root = data_root.expanduser().resolve()
    splits = load_corporate_action_source_inventory(root, ProviderDataset.SPLITS.value)
    dividends = load_corporate_action_source_inventory(root, ProviderDataset.DIVIDENDS.value)
    identity = _load_identity_snapshot(root)
    input_set_id = _input_set_id(splits, dividends, identity)

    current = _current_release_header(root)
    if current is not None and current["input_set_id"] == input_set_id:
        return _with_reused(
            verify_s9_s10_corporate_actions(root, _pin_file(root, S9_S10_CURRENT_MARKER_PATH)), True
        )

    timestamp = now or datetime.now(UTC)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise CorporateActionError("S9/S10 build timestamp must be timezone-aware")
    built_at = timestamp.astimezone(UTC)
    release_available_session = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        *(item.source_available_session for item in splits.occurrences),
        *(item.source_available_session for item in dividends.occurrences),
    )
    build_id = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": release_available_session.isoformat(),
            "rule_version": S9_S10_RULE_VERSION,
        }
    )
    release_id = stable_digest(
        {
            "artifact_type": "s9_s10_corporate_actions_release",
            "build_id": build_id,
            "rule_version": S9_S10_RULE_VERSION,
        }
    )
    release_relative = f"{_RELEASE_ROOT}/release_id={release_id}/manifest.json"
    release_path = safe_relative_path(root, release_relative)
    if release_path.exists():
        replay = verify_s9_s10_corporate_action_release(root, _pin_file(root, release_relative))
        marker = _write_current_marker(root, replay)
        return _with_marker(_with_reused(replay, True), marker)

    split_table, split_summary = _materialize_inventory(splits, identity)
    dividend_table, dividend_summary = _materialize_inventory(dividends, identity)
    split_relative = f"{_SPLIT_DATA_ROOT}/build_id={build_id}/part-000.parquet"
    dividend_relative = f"{_DIVIDEND_DATA_ROOT}/build_id={build_id}/part-000.parquet"
    split_pin = _write_parquet(root, split_relative, split_table, SPLIT_EVENT_CONTRACT.arrow_schema)
    dividend_pin = _write_parquet(
        root, dividend_relative, dividend_table, DIVIDEND_EVENT_CONTRACT.arrow_schema
    )
    summary = {"dividends": dividend_summary, "splits": split_summary}
    split_inventory_document = splits.to_dict()
    dividend_inventory_document = dividends.to_dict()
    identity_document = identity.to_dict()
    release_document = {
        "algorithm_digest": S9_S10_ALGORITHM_DIGEST,
        "artifact_type": "s9_s10_corporate_actions_release",
        "build_id": build_id,
        "built_at_utc": built_at.isoformat(),
        "contracts": {
            "dividend_event": {
                "contract_id": DIVIDEND_EVENT_CONTRACT.contract_id,
                "schema_digest": DIVIDEND_EVENT_CONTRACT.schema_digest,
            },
            "split_event": {
                "contract_id": SPLIT_EVENT_CONTRACT.contract_id,
                "schema_digest": SPLIT_EVENT_CONTRACT.schema_digest,
            },
        },
        "input_set_id": input_set_id,
        "outputs": {
            "dividend_event": {
                "artifact": dividend_pin.to_dict(),
                "row_count": dividend_table.num_rows,
            },
            "split_event": {
                "artifact": split_pin.to_dict(),
                "row_count": split_table.num_rows,
            },
        },
        "qa_summary": summary,
        "release_available_session": release_available_session.isoformat(),
        "release_id": release_id,
        "rule_version": S9_S10_RULE_VERSION,
        "s7_5_identity_input": identity_document,
        "source_inventories": {
            "dividends": dividend_inventory_document,
            "splits": split_inventory_document,
        },
    }
    release_artifact = _write_immutable_json(root, release_relative, release_document)

    # Exact replay intentionally starts from clean source/table objects so the
    # 710k-row dividend table never has two materialization copies retained.
    del split_table, dividend_table, splits, dividends, identity
    gc.collect()
    verified = verify_s9_s10_corporate_action_release(root, release_artifact)
    if (
        verified.summary != summary
        or verified.split_output_artifact != split_pin
        or verified.dividend_output_artifact != dividend_pin
    ):
        raise CorporateActionError("new S9/S10 release failed its own exact replay")
    created = _with_reused(verified, False)
    marker = _write_current_marker(root, created)
    return _with_marker(created, marker)


def verify_s9_s10_corporate_actions(
    data_root: Path,
    marker_artifact: ArtifactPin | None = None,
    *,
    release_id: str | None = None,
) -> S9S10BuildResult:
    """Verify the current S9/S10 marker and replay its immutable release."""

    from ame_stocks_api.silver.s8_s10_event_release import (
        find_day_event_release,
        marker_path,
        verify_day_events,
    )

    root = data_root.expanduser().resolve()
    if release_id is not None:
        if marker_artifact is not None:
            raise CorporateActionError("select S9/S10 by release ID or marker, not both")
        release_id = _digest(release_id, "S9/S10 release ID")
        pin = find_day_event_release(root, "s9_s10", release_id)
        return verify_s9_s10_corporate_action_release(
            root,
            pin or _pin_file(root, f"{_RELEASE_ROOT}/release_id={release_id}/manifest.json"),
        )
    daily_marker = marker_path("s9_s10")
    if (marker_artifact is not None and marker_artifact.path == daily_marker) or (
        marker_artifact is None and safe_relative_path(root, daily_marker).exists()
    ):
        return _day_event_result(verify_day_events(root, "s9_s10", marker_artifact=marker_artifact))
    marker_pin = marker_artifact or _pin_file(root, S9_S10_CURRENT_MARKER_PATH)
    marker = _read_exact_json(root, marker_pin, label="S9/S10 current marker", canonical=False)
    required = {
        "artifact_type",
        "build_id",
        "input_set_id",
        "marker_id",
        "release_artifact",
        "release_id",
        "rule_version",
        "s11_started",
        "state",
        "summary",
    }
    if set(marker) != required:
        raise CorporateActionError("S9/S10 current marker fields differ")
    logical = {key: value for key, value in marker.items() if key != "marker_id"}
    if (
        marker["artifact_type"] != "s9_s10_corporate_actions_completion"
        or marker["rule_version"] != S9_S10_RULE_VERSION
        or marker["state"] != "factor_ready_for_s11"
        or marker["s11_started"] is not False
        or marker["marker_id"] != stable_digest(logical)
    ):
        raise CorporateActionError("S9/S10 current marker does not reproduce")
    release = verify_s9_s10_corporate_action_release(root, _artifact(marker["release_artifact"]))
    if (
        marker["build_id"] != release.build_id
        or marker["input_set_id"] != release.input_set_id
        or marker["release_id"] != release.release_id
        or marker["summary"] != release.summary
    ):
        raise CorporateActionError("S9/S10 marker and release differ")
    return _with_marker(_with_reused(release, True), marker_pin)


def verify_s9_s10_corporate_action_release(
    data_root: Path,
    release_artifact: ArtifactPin,
) -> S9S10BuildResult:
    """Replay one immutable combined release from its exact old source pins."""

    from ame_stocks_api.silver.s8_s10_event_release import (
        is_day_event_release,
        verify_day_events,
    )

    root = data_root.expanduser().resolve()
    if is_day_event_release("s9_s10", release_artifact):
        return _day_event_result(verify_day_events(root, "s9_s10", release_artifact))
    release = _read_exact_json(root, release_artifact, label="S9/S10 release", canonical=True)
    required = {
        "algorithm_digest",
        "artifact_type",
        "build_id",
        "built_at_utc",
        "contracts",
        "input_set_id",
        "outputs",
        "qa_summary",
        "release_available_session",
        "release_id",
        "rule_version",
        "s7_5_identity_input",
        "source_inventories",
    }
    if set(release) != required:
        raise CorporateActionError("S9/S10 release fields differ")
    if (
        release["artifact_type"] != "s9_s10_corporate_actions_release"
        or release["rule_version"] != S9_S10_RULE_VERSION
        or release["algorithm_digest"] != S9_S10_ALGORITHM_DIGEST
    ):
        raise CorporateActionError("S9/S10 release algorithm differs")
    expected_contracts = {
        "dividend_event": {
            "contract_id": DIVIDEND_EVENT_CONTRACT.contract_id,
            "schema_digest": DIVIDEND_EVENT_CONTRACT.schema_digest,
        },
        "split_event": {
            "contract_id": SPLIT_EVENT_CONTRACT.contract_id,
            "schema_digest": SPLIT_EVENT_CONTRACT.schema_digest,
        },
    }
    if release["contracts"] != expected_contracts:
        raise CorporateActionError("S9/S10 release contracts differ")

    inventory_documents = _mapping(release["source_inventories"], "source inventories")
    if set(inventory_documents) != {"dividends", "splits"}:
        raise CorporateActionError("S9/S10 source inventory set differs")
    split_document = _mapping(inventory_documents["splits"], "split inventory")
    dividend_document = _mapping(inventory_documents["dividends"], "dividend inventory")
    splits = load_corporate_action_source_inventory(
        root,
        ProviderDataset.SPLITS.value,
        manifest_paths=_manifest_paths(split_document),
    )
    dividends = load_corporate_action_source_inventory(
        root,
        ProviderDataset.DIVIDENDS.value,
        manifest_paths=_manifest_paths(dividend_document),
    )
    if splits.to_dict() != split_document or dividends.to_dict() != dividend_document:
        raise CorporateActionError("S9/S10 source inventories do not reproduce")

    identity_document = _mapping(release["s7_5_identity_input"], "S7.5 identity input")
    identity = _load_identity_snapshot(
        root, marker_artifact=_artifact(identity_document.get("marker_artifact"))
    )
    if identity.to_dict() != identity_document:
        raise CorporateActionError("S9/S10 S7.5 identity input does not reproduce")
    input_set_id = _input_set_id(splits, dividends, identity)
    if release["input_set_id"] != input_set_id:
        raise CorporateActionError("S9/S10 input-set ID does not reproduce")

    built_at = _utc_datetime(release["built_at_utc"], "S9/S10 built_at_utc")
    available = _iso_date(release["release_available_session"], "S9/S10 release availability")
    expected_available = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        *(item.source_available_session for item in splits.occurrences),
        *(item.source_available_session for item in dividends.occurrences),
    )
    if available != expected_available:
        raise CorporateActionError("S9/S10 release availability does not reproduce")
    expected_build = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": available.isoformat(),
            "rule_version": S9_S10_RULE_VERSION,
        }
    )
    expected_release = stable_digest(
        {
            "artifact_type": "s9_s10_corporate_actions_release",
            "build_id": expected_build,
            "rule_version": S9_S10_RULE_VERSION,
        }
    )
    if release["build_id"] != expected_build or release["release_id"] != expected_release:
        raise CorporateActionError("S9/S10 build or release ID does not reproduce")

    split_table, split_summary = _materialize_inventory(splits, identity)
    dividend_table, dividend_summary = _materialize_inventory(dividends, identity)
    expected_summary = {"dividends": dividend_summary, "splits": split_summary}
    if release["qa_summary"] != expected_summary:
        raise CorporateActionError("S9/S10 QA summary does not reproduce")
    outputs = _mapping(release["outputs"], "S9/S10 outputs")
    if set(outputs) != {"dividend_event", "split_event"}:
        raise CorporateActionError("S9/S10 output set differs")
    split_pin = _verify_output(
        root,
        outputs["split_event"],
        SPLIT_EVENT_CONTRACT.arrow_schema,
        split_table,
        "split_event",
    )
    dividend_pin = _verify_output(
        root,
        outputs["dividend_event"],
        DIVIDEND_EVENT_CONTRACT.arrow_schema,
        dividend_table,
        "dividend_event",
    )
    placeholder = ArtifactPin(S9_S10_CURRENT_MARKER_PATH, "0" * 64, 1)
    return S9S10BuildResult(
        input_set_id=input_set_id,
        build_id=expected_build,
        release_id=expected_release,
        release_artifact=release_artifact,
        marker_artifact=placeholder,
        split_output_artifact=split_pin,
        dividend_output_artifact=dividend_pin,
        summary=expected_summary,
        reused=True,
    )


def _materialize_inventory(
    inventory: CorporateActionSourceInventory,
    identity: S75IdentitySnapshot | EventDayBindings,
    *,
    check_rows: Callable[[list[dict[str, object]], pa.Schema], None] | None = None,
) -> tuple[pa.Table | None, dict[str, object]]:
    daily = isinstance(identity, EventDayBindings)
    aliases_by_ticker: defaultdict[str, list[AliasIdentityInterval]] = defaultdict(list)
    if not daily:
        for alias in identity.aliases:
            aliases_by_ticker[alias.ticker].append(alias)
    ordered = sorted(
        inventory.occurrences,
        key=lambda item: (
            item.provider_event_id,
            item.event_version_id,
            item.source_capture_at_utc,
            item.source_manifest_path,
            item.source_page_sequence,
            item.source_row_ordinal,
        ),
    )
    rows: list[dict[str, object]] = []
    for provider_event_id, provider_group_iterator in groupby(
        ordered, key=lambda item: item.provider_event_id
    ):
        provider_group = list(provider_group_iterator)
        versions: list[tuple[str, list[CorporateActionSourceOccurrence]]] = []
        for version_id, version_iterator in groupby(
            provider_group, key=lambda item: item.event_version_id
        ):
            versions.append((version_id, list(version_iterator)))
        latest_capture = max(items[-1].source_capture_at_utc for _, items in versions)
        latest_version_ids = {
            version_id
            for version_id, items in versions
            if items[-1].source_capture_at_utc == latest_capture
        }
        if len(latest_version_ids) == 1:
            provider_status = "unique" if len(versions) == 1 else "revised"
            selected_version_id = next(iter(latest_version_ids))
        else:
            provider_status = "ambiguous_latest_capture"
            selected_version_id = None
        for version_id, occurrences in versions:
            first = occurrences[0]
            if any(
                item.normalized != first.normalized
                or item.source_payload_sha256 != first.source_payload_sha256
                or item.event_date != first.event_date
                for item in occurrences
            ):
                raise CorporateActionError(
                    f"one {inventory.dataset} version ID maps to different payloads"
                )
            selected = version_id == selected_version_id
            ticker = str(first.normalized["ticker"])
            if daily:
                binding_status, alias = identity.bind(first.event_date, ticker)
            else:
                binding_status, alias = _bind_identity(
                    identity, aliases_by_ticker, ticker=ticker, event_date=first.event_date
                )
            occurrence_payloads = [item.lineage_payload() for item in occurrences]
            common: dict[str, object] = {
                "provider_event_id": provider_event_id,
                "event_version_id": version_id,
                "provider_revision_count": len(versions),
                "provider_version_status": provider_status,
                "selected_for_adjustment": selected,
                **first.normalized,
                "identity_binding_status": binding_status,
                "asset_id": alias.asset_id if alias else None,
                "canonical_composite_figi": alias.canonical_composite_figi if alias else None,
                "share_class_id": alias.share_class_id if alias else None,
                "canonical_share_class_figi": (alias.canonical_share_class_figi if alias else None),
                "issuer_id": alias.issuer_id if alias else None,
                "alias_segment_id": alias.alias_segment_id if alias else None,
                "alias_resolution_version_id": (
                    alias.alias_resolution_version_id if alias else None
                ),
                "identity_evidence_available_session": (
                    alias.identity_evidence_available_session if alias else None
                ),
                "research_identity_eligible": alias is not None,
                "source_payload_sha256": first.source_payload_sha256,
                "source_first_capture_at_utc": first.source_capture_at_utc,
                "source_latest_capture_at_utc": occurrences[-1].source_capture_at_utc,
                "source_available_session": first.source_available_session,
                "source_observation_count": len(occurrences),
                "source_observation_set_digest": stable_digest(
                    {
                        "occurrences": occurrence_payloads,
                        "rule_version": S9_S10_SOURCE_RULE_VERSION,
                    }
                ),
                "source_request_id": first.source_request_id,
                "source_manifest_path": first.source_manifest_path,
                "source_manifest_sha256": first.source_manifest_sha256,
                "source_artifact_path": first.source_artifact_path,
                "source_artifact_sha256": first.source_artifact_sha256,
                "source_page_sequence": first.source_page_sequence,
                "source_row_ordinal": first.source_row_ordinal,
            }
            if daily:
                common["identity_available_session"] = (
                    alias.identity_available_session if alias else None
                )
            if inventory.dataset == ProviderDataset.SPLITS.value:
                split_from = float(first.normalized["split_from"])
                split_to = float(first.normalized["split_to"])
                ratio = split_to / split_from
                price_factor = split_from / split_to
                provider_factor = first.normalized["provider_historical_adjustment_factor"]
                common.update(
                    {
                        "split_ratio_new_per_old": ratio,
                        "price_factor_old_to_new": price_factor,
                        "volume_factor_old_to_new": ratio,
                        "provider_factor_matches_event_price_factor": (
                            None
                            if provider_factor is None
                            else math.isclose(
                                float(provider_factor),
                                price_factor,
                                rel_tol=_PROVIDER_FACTOR_TOLERANCE,
                                abs_tol=_PROVIDER_FACTOR_TOLERANCE,
                            )
                        ),
                        "same_ticker_execution_date_event_count": 0,
                        "split_adjustment_candidate": selected and alias is not None,
                    }
                )
            else:
                common.update(
                    {
                        "cash_basis_status": (
                            "provider_split_adjusted_available"
                            if first.normalized["split_adjusted_cash_amount"] is not None
                            else "raw_cash_only"
                        ),
                        "same_ticker_ex_date_event_count": 0,
                        "total_return_adjustment_candidate": (
                            selected and alias is not None and first.normalized["currency"] == "USD"
                        ),
                        "announcement_signal_eligible": False,
                    }
                )
            rows.append(common)

    is_split = inventory.dataset == ProviderDataset.SPLITS.value
    if daily:
        group_adjustments(rows, split=is_split)
    if is_split:
        same_day = Counter(
            (row["ticker"], row["execution_date"]) for row in rows if row["selected_for_adjustment"]
        )
        for row in rows:
            row["same_ticker_execution_date_event_count"] = same_day[
                (row["ticker"], row["execution_date"])
            ]
        rows.sort(
            key=lambda row: (
                row["execution_date"],
                row["ticker"],
                row["provider_event_id"],
                row["event_version_id"],
            )
        )
        contract = DAILY_SPLIT_CONTRACT if daily else SPLIT_EVENT_CONTRACT
        summary = _split_qa_summary(rows, inventory, contract=contract)
    else:
        same_day = Counter(
            (row["ticker"], row["ex_dividend_date"])
            for row in rows
            if row["selected_for_adjustment"]
        )
        for row in rows:
            row["same_ticker_ex_date_event_count"] = same_day[
                (row["ticker"], row["ex_dividend_date"])
            ]
        rows.sort(
            key=lambda row: (
                row["ex_dividend_date"],
                row["ticker"],
                row["provider_event_id"],
                row["event_version_id"],
            )
        )
        contract = DAILY_DIVIDEND_CONTRACT if daily else DIVIDEND_EVENT_CONTRACT
        summary = _dividend_qa_summary(rows, inventory, contract=contract)
    if daily:
        summary["adjustment_binding_counts"] = dict(
            sorted(Counter(row["adjustment_binding_status"] for row in rows).items())
        )
    failed = [
        check_id for check_id, result in summary["checks"].items() if result["status"] == "failed"
    ]
    if failed:
        raise CorporateActionError(f"{inventory.dataset} critical QA failed: {failed}")
    if check_rows is not None:
        check_rows(rows, contract.arrow_schema)
        return None, summary
    try:
        table = pa.Table.from_pylist(rows, schema=contract.arrow_schema)
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise CorporateActionError(
            f"{inventory.dataset} rows do not conform to {contract.table} schema"
        ) from exc
    return table, summary


def _split_qa_summary(
    rows: list[dict[str, object]],
    inventory: CorporateActionSourceInventory,
    *,
    contract=SPLIT_EVENT_CONTRACT,
) -> dict[str, object]:
    keys = [(row["provider_event_id"], row["event_version_id"]) for row in rows]
    selected_counts = Counter(
        str(row["provider_event_id"]) for row in rows if row["selected_for_adjustment"]
    )
    invalid_factors = sum(
        not all(
            math.isfinite(float(row[field])) and float(row[field]) > 0
            for field in (
                "split_from",
                "split_to",
                "split_ratio_new_per_old",
                "price_factor_old_to_new",
                "volume_factor_old_to_new",
            )
        )
        or not math.isclose(
            float(row["split_ratio_new_per_old"]) * float(row["price_factor_old_to_new"]),
            1.0,
            rel_tol=1e-12,
            abs_tol=1e-12,
        )
        or not math.isclose(
            float(row["split_ratio_new_per_old"]),
            float(row["volume_factor_old_to_new"]),
            rel_tol=0.0,
            abs_tol=0.0,
        )
        for row in rows
    )
    numerators = {
        "duplicate_split_event_version_rows": len(keys) - len(set(keys)),
        "multiple_selected_provider_version_groups": sum(
            count > 1 for count in selected_counts.values()
        ),
        "invalid_split_factor_rows": invalid_factors,
        "eligible_missing_identity_rows": _eligible_missing_identity(rows),
        "split_candidate_semantics_violation_rows": sum(
            bool(row["split_adjustment_candidate"])
            != (
                bool(row["selected_for_adjustment"])
                and bool(row["research_identity_eligible"])
                and _economic_candidate_allowed(row, daily=contract is DAILY_SPLIT_CONTRACT)
            )
            for row in rows
        ),
        "unresolved_identity_rows": sum(
            not bool(row["research_identity_eligible"]) for row in rows
        ),
        "unselected_provider_revision_groups": len(
            {
                row["provider_event_id"]
                for row in rows
                if row["provider_version_status"] == "ambiguous_latest_capture"
            }
        ),
        "provider_factor_mismatch_rows": sum(
            row["provider_factor_matches_event_price_factor"] is False for row in rows
        ),
        "same_day_multi_event_groups": len(
            {
                (row["ticker"], row["execution_date"])
                for row in rows
                if row["selected_for_adjustment"]
                and int(row["same_ticker_execution_date_event_count"]) > 1
            }
        ),
        "weekend_execution_rows": sum(row["execution_date"].weekday() >= 5 for row in rows),
        "unknown_adjustment_type_rows": sum(
            row["adjustment_type"] not in _KNOWN_SPLIT_TYPES for row in rows
        ),
    }
    return {
        "adjustment_type_counts": dict(
            sorted(Counter(str(row["adjustment_type"]) for row in rows).items())
        ),
        "checks": _evaluate_checks(contract, numerators, len(rows)),
        "event_date_max": max(row["execution_date"] for row in rows).isoformat(),
        "event_date_min": min(row["execution_date"] for row in rows).isoformat(),
        "identity_binding_counts": _binding_counts(rows),
        "provider_event_count": len({row["provider_event_id"] for row in rows}),
        "row_count": len(rows),
        "selected_adjustment_candidate_count": sum(
            bool(row["split_adjustment_candidate"]) for row in rows
        ),
        "source_manifest_count": len(inventory.manifests),
        "source_observation_count": inventory.row_count,
    }


def _dividend_qa_summary(
    rows: list[dict[str, object]],
    inventory: CorporateActionSourceInventory,
    *,
    contract=DIVIDEND_EVENT_CONTRACT,
) -> dict[str, object]:
    keys = [(row["provider_event_id"], row["event_version_id"]) for row in rows]
    selected_counts = Counter(
        str(row["provider_event_id"]) for row in rows if row["selected_for_adjustment"]
    )
    invalid_amounts = sum(
        not math.isfinite(float(row["cash_amount"]))
        or float(row["cash_amount"]) <= 0
        or (
            row["split_adjusted_cash_amount"] is not None
            and (
                not math.isfinite(float(row["split_adjusted_cash_amount"]))
                or float(row["split_adjusted_cash_amount"]) <= 0
            )
        )
        for row in rows
    )
    date_anomaly_rows = sum(
        (row["declaration_date"] is not None and row["declaration_date"] > row["ex_dividend_date"])
        or (row["record_date"] is not None and row["record_date"] < row["ex_dividend_date"])
        or (row["pay_date"] is not None and row["pay_date"] < row["ex_dividend_date"])
        or (
            row["declaration_date"] is not None
            and row["pay_date"] is not None
            and row["declaration_date"] > row["pay_date"]
        )
        for row in rows
    )
    numerators = {
        "duplicate_dividend_event_version_rows": len(keys) - len(set(keys)),
        "multiple_selected_provider_version_groups": sum(
            count > 1 for count in selected_counts.values()
        ),
        "invalid_dividend_amount_rows": invalid_amounts,
        "eligible_missing_identity_rows": _eligible_missing_identity(rows),
        "total_return_candidate_semantics_violation_rows": sum(
            bool(row["total_return_adjustment_candidate"])
            != (
                bool(row["selected_for_adjustment"])
                and bool(row["research_identity_eligible"])
                and row["currency"] == "USD"
                and _economic_candidate_allowed(row, daily=contract is DAILY_DIVIDEND_CONTRACT)
            )
            for row in rows
        ),
        "announcement_signal_eligible_rows": sum(
            bool(row["announcement_signal_eligible"]) for row in rows
        ),
        "unresolved_identity_rows": sum(
            not bool(row["research_identity_eligible"]) for row in rows
        ),
        "unselected_provider_revision_groups": len(
            {
                row["provider_event_id"]
                for row in rows
                if row["provider_version_status"] == "ambiguous_latest_capture"
            }
        ),
        "non_usd_selected_rows": sum(
            bool(row["selected_for_adjustment"]) and row["currency"] not in {None, "USD"}
            for row in rows
        ),
        "missing_currency_rows": sum(row["currency"] is None for row in rows),
        "date_order_anomaly_rows": date_anomaly_rows,
        "same_day_multi_event_groups": len(
            {
                (row["ticker"], row["ex_dividend_date"])
                for row in rows
                if row["selected_for_adjustment"]
                and int(row["same_ticker_ex_date_event_count"]) > 1
            }
        ),
        "weekend_ex_date_rows": sum(row["ex_dividend_date"].weekday() >= 5 for row in rows),
    }
    return {
        "cash_basis_counts": dict(
            sorted(Counter(str(row["cash_basis_status"]) for row in rows).items())
        ),
        "checks": _evaluate_checks(contract, numerators, len(rows)),
        "currency_counts": dict(sorted(Counter(str(row["currency"]) for row in rows).items())),
        "distribution_type_counts": dict(
            sorted(Counter(str(row["distribution_type"]) for row in rows).items())
        ),
        "event_date_max": max(row["ex_dividend_date"] for row in rows).isoformat(),
        "event_date_min": min(row["ex_dividend_date"] for row in rows).isoformat(),
        "identity_binding_counts": _binding_counts(rows),
        "provider_event_count": len({row["provider_event_id"] for row in rows}),
        "row_count": len(rows),
        "total_return_candidate_count": sum(
            bool(row["total_return_adjustment_candidate"]) for row in rows
        ),
        "source_manifest_count": len(inventory.manifests),
        "source_observation_count": inventory.row_count,
    }


def _economic_candidate_allowed(row: Mapping[str, object], *, daily: bool) -> bool:
    return not daily or (
        row["adjustment_binding_status"] in ADJUSTMENT_READY
        and row["economic_event_id"] is not None
        and row["identity_available_session"] is not None
    )


def _evaluate_checks(contract, numerators: Mapping[str, int], denominator: int):
    rules = {item.check_id: item for item in contract.qa_rules}
    if set(numerators) != set(rules):
        raise CorporateActionError(f"{contract.table} QA implementation differs from contract")
    return {
        check_id: {
            "denominator": denominator,
            "numerator": int(numerators[check_id]),
            "severity": rules[check_id].severity.value,
            "status": rules[check_id]
            .expected_status(numerator=int(numerators[check_id]), rate=None)
            .value,
        }
        for check_id in contract.required_qa_checks
    }


def _eligible_missing_identity(rows: list[dict[str, object]]) -> int:
    return sum(
        bool(row["research_identity_eligible"])
        and any(row[field] is None for field in _IDENTITY_REQUIRED_FIELDS)
        for row in rows
    )


def _binding_counts(rows: list[dict[str, object]]) -> dict[str, int]:
    return dict(sorted(Counter(str(row["identity_binding_status"]) for row in rows).items()))


def _bind_identity(
    identity: S75IdentitySnapshot,
    aliases_by_ticker: Mapping[str, list[AliasIdentityInterval]],
    *,
    ticker: str,
    event_date: date,
) -> tuple[str, AliasIdentityInterval | None]:
    matched = [
        alias
        for alias in aliases_by_ticker.get(ticker, [])
        if alias.valid_from_session <= event_date <= alias.valid_through_session
    ]
    if event_date < identity.coverage_start_session:
        return "before_s7_coverage", None
    if event_date > identity.terminal_session:
        return "after_s7_cutoff", None
    if not matched:
        return "unresolved_in_s7", None
    if len(matched) != 1:
        return "ambiguous_s7_alias", None
    if not matched[0].backtest_identity_eligible:
        return "ineligible_s7_alias", None
    return "matched_s7_alias", matched[0]


def _input_set_id(
    splits: CorporateActionSourceInventory,
    dividends: CorporateActionSourceInventory,
    identity: S75IdentitySnapshot,
) -> str:
    return stable_digest(
        {
            "algorithm_digest": S9_S10_ALGORITHM_DIGEST,
            "contracts": {
                "dividend_event": {
                    "contract_id": DIVIDEND_EVENT_CONTRACT.contract_id,
                    "schema_digest": DIVIDEND_EVENT_CONTRACT.schema_digest,
                },
                "split_event": {
                    "contract_id": SPLIT_EVENT_CONTRACT.contract_id,
                    "schema_digest": SPLIT_EVENT_CONTRACT.schema_digest,
                },
            },
            "dividend_source_inventory_id": dividends.inventory_id,
            "s7_5_identity_input": identity.to_dict(),
            "split_source_inventory_id": splits.inventory_id,
        }
    )


def _load_identity_snapshot(
    root: Path,
    marker_artifact: ArtifactPin | None = None,
) -> S75IdentitySnapshot:
    try:
        return load_s75_identity_snapshot(root, marker_artifact=marker_artifact)
    except S75IdentitySnapshotError as exc:
        raise CorporateActionError(f"S7.5 identity input is invalid: {exc}") from exc


def _manifest_paths(document: Mapping[str, object]) -> tuple[str, ...]:
    manifests = _array(document.get("manifests"), "source manifests")
    return tuple(
        str(_mapping(item, "source manifest")["manifest_artifact"]["path"]) for item in manifests
    )


def _write_parquet(
    root: Path,
    relative: str,
    table: pa.Table,
    schema: pa.Schema,
) -> ArtifactPin:
    sink = pa.BufferOutputStream()
    pq.write_table(
        table,
        sink,
        compression="zstd",
        compression_level=6,
        use_dictionary=True,
        write_statistics=True,
        version="2.6",
    )
    output = write_bytes_immutable(
        root,
        safe_relative_path(root, relative),
        sink.getvalue().to_pybytes(),
    )
    pin = _artifact(output)
    _read_output_table(root, pin, table.num_rows, schema)
    return pin


def _verify_output(
    root: Path,
    value: object,
    schema: pa.Schema,
    expected: pa.Table,
    table_name: str,
) -> ArtifactPin:
    document = _mapping(value, f"{table_name} output")
    if set(document) != {"artifact", "row_count"}:
        raise CorporateActionError(f"{table_name} output fields differ")
    row_count = _native_int(document["row_count"], f"{table_name} row_count", nonnegative=True)
    pin = _artifact(document["artifact"])
    actual = _read_output_table(root, pin, row_count, schema)
    if not actual.combine_chunks().equals(expected.combine_chunks()):
        raise CorporateActionError(
            f"{table_name} Parquet content does not reproduce from exact inputs"
        )
    return pin


def _read_output_table(
    root: Path,
    pin: ArtifactPin,
    row_count: int,
    schema: pa.Schema,
) -> pa.Table:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise CorporateActionError(f"output is missing or unsafe: {pin.path}")
    if path.stat().st_size != pin.bytes or sha256_file(path) != pin.sha256:
        raise CorporateActionError(f"exact artifact differs from pin: {pin.path}")
    try:
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != row_count or not parquet.schema_arrow.equals(schema):
            raise CorporateActionError("corporate-action output schema or row count differs")
        return parquet.read().cast(schema, safe=True)
    except CorporateActionError:
        raise
    except (OSError, pa.ArrowException) as exc:
        raise CorporateActionError("cannot read corporate-action Parquet output") from exc


def _write_immutable_json(root: Path, relative: str, document: dict[str, object]) -> ArtifactPin:
    output = write_bytes_immutable(
        root,
        safe_relative_path(root, relative),
        _canonical_json(document),
    )
    return _artifact(output)


def _write_current_marker(root: Path, result: S9S10BuildResult) -> ArtifactPin:
    logical = {
        "artifact_type": "s9_s10_corporate_actions_completion",
        "build_id": result.build_id,
        "input_set_id": result.input_set_id,
        "release_artifact": result.release_artifact.to_dict(),
        "release_id": result.release_id,
        "rule_version": S9_S10_RULE_VERSION,
        "s11_started": False,
        "state": "factor_ready_for_s11",
        "summary": dict(result.summary),
    }
    document = {**logical, "marker_id": stable_digest(logical)}
    path = safe_relative_path(root, S9_S10_CURRENT_MARKER_PATH)
    if path.is_symlink():
        raise CorporateActionError("refusing S9/S10 current marker symlink")
    write_json_atomic(path, document)
    return _pin_file(root, S9_S10_CURRENT_MARKER_PATH)


def _current_release_header(root: Path) -> Mapping[str, object] | None:
    path = safe_relative_path(root, S9_S10_CURRENT_MARKER_PATH)
    if not path.exists():
        return None
    marker = _read_exact_json(
        root,
        _pin_file(root, S9_S10_CURRENT_MARKER_PATH),
        label="S9/S10 current marker",
        canonical=False,
    )
    if not isinstance(marker.get("input_set_id"), str):
        raise CorporateActionError("existing S9/S10 marker has no input-set ID")
    return marker


def _with_marker(result: S9S10BuildResult, marker: ArtifactPin) -> S9S10BuildResult:
    return S9S10BuildResult(
        input_set_id=result.input_set_id,
        build_id=result.build_id,
        release_id=result.release_id,
        release_artifact=result.release_artifact,
        marker_artifact=marker,
        split_output_artifact=result.split_output_artifact,
        dividend_output_artifact=result.dividend_output_artifact,
        summary=result.summary,
        reused=result.reused,
    )


def _with_reused(result: S9S10BuildResult, reused: bool) -> S9S10BuildResult:
    return S9S10BuildResult(
        input_set_id=result.input_set_id,
        build_id=result.build_id,
        release_id=result.release_id,
        release_artifact=result.release_artifact,
        marker_artifact=result.marker_artifact,
        split_output_artifact=result.split_output_artifact,
        dividend_output_artifact=result.dividend_output_artifact,
        summary=result.summary,
        reused=reused,
    )


def _pin_file(root: Path, relative: str) -> ArtifactPin:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise CorporateActionError(f"exact artifact is missing or unsafe: {relative}")
    size = path.stat().st_size
    if size <= 0:
        raise CorporateActionError(f"exact artifact is empty: {relative}")
    return ArtifactPin(relative, sha256_file(path), size)


def _read_exact_json(
    root: Path,
    pin: ArtifactPin,
    *,
    label: str,
    canonical: bool,
) -> dict[str, object]:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise CorporateActionError(f"{label} is missing or unsafe")
    content = path.read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise CorporateActionError(f"{label} differs from pin")
    value = _strict_json(content, label=label)
    if not isinstance(value, dict):
        raise CorporateActionError(f"{label} root must be an object")
    if canonical and content != _canonical_json(value):
        raise CorporateActionError(f"{label} is not canonical JSON")
    return value


def _canonical_json(value: object, *, newline: bool = True) -> bytes:
    content = json.dumps(
        value,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return content + (b"\n" if newline else b"")


def _strict_json(content: bytes, *, label: str) -> object:
    def pairs(values: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in values:
            if key in result:
                raise CorporateActionError(f"{label} repeats JSON key {key!r}")
            result[key] = value
        return result

    def constant(value: str) -> object:
        raise CorporateActionError(f"{label} contains non-finite JSON number {value}")

    try:
        return json.loads(content, object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CorporateActionError(f"{label} is not strict JSON") from exc


def _mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise CorporateActionError(f"{label} must be an object")
    return value


def _array(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise CorporateActionError(f"{label} must be an array")
    return value


def _artifact(value: object) -> ArtifactPin:
    document = _mapping(value, "artifact pin")
    if set(document) != {"bytes", "path", "sha256"}:
        raise CorporateActionError("artifact pin fields differ")
    try:
        return ArtifactPin(
            path=str(document["path"]),
            sha256=str(document["sha256"]),
            bytes=_native_int(document["bytes"], "artifact bytes"),
        )
    except (IncrementalContractError, TypeError, ValueError) as exc:
        raise CorporateActionError("artifact pin is invalid") from exc


def _digest(value: object, label: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise CorporateActionError(f"{label} is not a lowercase SHA-256")
    return value


def _iso_date(value: object, label: str) -> date:
    if not isinstance(value, str):
        raise CorporateActionError(f"{label} must be an ISO date")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise CorporateActionError(f"{label} must be an ISO date") from exc
    if parsed.isoformat() != value:
        raise CorporateActionError(f"{label} must be a canonical ISO date")
    return parsed


def _optional_date(value: object, label: str) -> date | None:
    return None if value is None else _iso_date(value, label)


def _utc_datetime(value: object, label: str) -> datetime:
    if not isinstance(value, str):
        raise CorporateActionError(f"{label} must be an ISO timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CorporateActionError(f"{label} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CorporateActionError(f"{label} must be timezone-aware")
    return parsed.astimezone(UTC)


def _key_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise CorporateActionError(f"{label} is missing, blank, or padded")
    return value


def _optional_key_text(value: object, label: str) -> str | None:
    return None if value is None else _key_text(value, label)


def _positive_float(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CorporateActionError(f"{label} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise CorporateActionError(f"{label} must be finite and positive")
    return result


def _optional_positive_float(value: object, label: str) -> float | None:
    return None if value is None else _positive_float(value, label)


def _optional_nonnegative_float(value: object, label: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CorporateActionError(f"{label} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise CorporateActionError(f"{label} must be finite and nonnegative")
    return result


def _native_int(value: object, label: str, *, nonnegative: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CorporateActionError(f"{label} must be an integer")
    if nonnegative and value < 0:
        raise CorporateActionError(f"{label} must be nonnegative")
    return value


__all__ = [
    "S9_S10_ALGORITHM_DIGEST",
    "S9_S10_CURRENT_MARKER_PATH",
    "S9_S10_RULE_VERSION",
    "CorporateActionError",
    "CorporateActionSourceInventory",
    "CorporateActionSourceOccurrence",
    "S9S10BuildResult",
    "build_s9_s10_corporate_actions",
    "load_corporate_action_source_inventory",
    "verify_s9_s10_corporate_action_release",
    "verify_s9_s10_corporate_actions",
]
