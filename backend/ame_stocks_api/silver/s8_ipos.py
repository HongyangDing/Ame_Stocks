"""Small, reproducible S8 IPO/listing-event materialization.

S8 deliberately does not expand listing data into ``universe_daily``.  It
authenticates the complete Bronze IPO snapshots, binds only exact S7.5 alias
intervals, and writes one small version table.  Listing age is derived by a
factor reader from ``listing_date``; offer terms remain retrospective evidence.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from io import BytesIO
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
from ame_stocks_api.silver import incremental_s75_completion_runtime as s75_runtime
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_i3_contract import I3_V2_CONTRACTS
from ame_stocks_api.silver.incremental_i3_production_contract import (
    I3ProductionOutputStorage,
    load_i3_production_run_receipt_exact,
)
from ame_stocks_api.silver.s8_ipo_contract import ASSET_LISTING_EVENT_CONTRACT
from ame_stocks_api.silver.s8_s10_event_contracts import DAILY_LISTING_CONTRACT
from ame_stocks_api.silver.s75_event_identity import EventDayBindings
from ame_stocks_core import PROVIDER_CONTRACT_VERSION, ProviderDataset, ProviderRequest

S8_IPO_RULE_VERSION: Final = "s8_asset_listing_event_release_v1"
S8_IPO_SOURCE_RULE_VERSION: Final = "s8_massive_ipo_exact_source_v1"
S8_IPO_TRANSFORM_RULE_VERSION: Final = "s8_asset_listing_event_transform_v1"
S8_IPO_ALGORITHM_DIGEST: Final = stable_digest(
    {
        "identity_binding": "exact_terminal_s7_5_alias_interval_only",
        "listing_age": "derived_at_reader_from_listing_date",
        "offer_terms": "retrospective_evidence_never_factor_eligible",
        "source_versions": "complete_payload_hash_with_exact_occurrence_collapse",
        "transform_rule_version": S8_IPO_TRANSFORM_RULE_VERSION,
        "variants": "one_representative_only_for_unique_or_exchange_only_groups",
    }
)
S8_IPO_CURRENT_MARKER_PATH: Final = "manifests/silver/s8/ipos/S8_IPOS_COMPLETE.json"
_S8_RELEASE_ROOT: Final = "manifests/silver/s8/ipos/releases"
_S8_BUILD_ROOT: Final = "manifests/silver/s8/ipos/builds"
_S8_DATA_ROOT: Final = "silver/schema=v1/identity/asset_listing_event"
_IPO_MANIFEST_ROOT: Final = "manifests/massive/ipos"
_LISTING_SCOPE: Final = "retrospective_provider_listing_snapshot_not_historical_vintage_v1"
_OFFER_SCOPE: Final = "retrospective_offer_terms_snapshot_not_point_in_time_v1"

_REQUIRED_ROW_FIELDS: Final = frozenset(
    {
        "ipo_status",
        "issuer_name",
        "last_updated",
        "listing_date",
        "primary_exchange",
        "security_description",
        "security_type",
        "ticker",
    }
)
_OPTIONAL_TEXT_FIELDS: Final = (
    "currency_code",
    "isin",
    "us_code",
)
_OPTIONAL_FLOAT_FIELDS: Final = (
    "final_issue_price",
    "highest_offer_price",
    "lowest_offer_price",
    "total_offer_size",
)
_OPTIONAL_INT_FIELDS: Final = (
    "lot_size",
    "min_shares_offered",
    "max_shares_offered",
    "shares_outstanding",
)
_IDENTITY_FIELDS: Final = (
    "asset_id",
    "canonical_composite_figi",
    "alias_segment_id",
    "alias_resolution_version_id",
)
_ALIAS_PROJECTION: Final = (
    "ticker",
    "valid_from_session",
    "valid_through_session",
    "asset_id",
    "canonical_composite_figi",
    "share_class_id",
    "canonical_share_class_figi",
    "issuer_id",
    "alias_segment_id",
    "alias_resolution_version_id",
    "predecessor_alias_resolution_version_id",
    "identity_evidence_available_session",
    "backtest_identity_eligible",
    "alias_is_tombstone",
)


class S8IpoError(RuntimeError):
    """Raised when S8 inputs or outputs cannot be reproduced exactly."""


@dataclass(frozen=True, slots=True)
class IpoSourceOccurrence:
    listing_event_id: str
    listing_event_version_id: str
    normalized: Mapping[str, object]
    source_payload_json: str
    source_capture_at_utc: datetime
    source_available_session: date
    source_request_id: str
    source_manifest_path: str
    source_manifest_sha256: str
    source_artifact_path: str
    source_artifact_sha256: str
    source_page_sequence: int
    source_row_ordinal: int

    @property
    def occurrence_id(self) -> str:
        return stable_digest(self.lineage_payload())

    def lineage_payload(self) -> dict[str, object]:
        return {
            "listing_event_version_id": self.listing_event_version_id,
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
class IpoSourceInventory:
    manifests: tuple[Mapping[str, object], ...]
    occurrences: tuple[IpoSourceOccurrence, ...]

    @property
    def inventory_id(self) -> str:
        return stable_digest(self.logical_payload())

    @property
    def row_count(self) -> int:
        return len(self.occurrences)

    @property
    def manifest_paths(self) -> tuple[str, ...]:
        return tuple(str(item["manifest_artifact"]["path"]) for item in self.manifests)

    def logical_payload(self) -> dict[str, object]:
        return {
            "artifact_type": "s8_ipo_source_inventory",
            "manifests": list(self.manifests),
            "rule_version": S8_IPO_SOURCE_RULE_VERSION,
        }

    def to_dict(self) -> dict[str, object]:
        listing_dates = [item.normalized["listing_date"] for item in self.occurrences]
        return {
            "inventory_id": self.inventory_id,
            "listing_date_max": max(listing_dates).isoformat(),
            "listing_date_min": min(listing_dates).isoformat(),
            "manifest_count": len(self.manifests),
            "row_count": self.row_count,
            **self.logical_payload(),
        }


@dataclass(frozen=True, slots=True)
class AliasIdentityInterval:
    ticker: str
    valid_from_session: date
    valid_through_session: date
    asset_id: str
    canonical_composite_figi: str
    share_class_id: str | None
    canonical_share_class_figi: str | None
    issuer_id: str | None
    alias_segment_id: str
    alias_resolution_version_id: str
    identity_evidence_available_session: date
    backtest_identity_eligible: bool


@dataclass(frozen=True, slots=True)
class S75IdentitySnapshot:
    marker_artifact: ArtifactPin
    marker_id: str
    terminal_session: date
    coverage_start_session: date
    completion_available_session: date
    native_release_id: str
    external_figi_resolution_id: str | None
    alias_segment_artifacts: tuple[ArtifactPin, ...]
    aliases: tuple[AliasIdentityInterval, ...]

    @property
    def alias_source_set_digest(self) -> str:
        return stable_digest([item.to_dict() for item in self.alias_segment_artifacts])

    def to_dict(self) -> dict[str, object]:
        return {
            "alias_segment_artifacts": [item.to_dict() for item in self.alias_segment_artifacts],
            "alias_source_set_digest": self.alias_source_set_digest,
            "completion_available_session": self.completion_available_session.isoformat(),
            "coverage_start_session": self.coverage_start_session.isoformat(),
            "external_figi_resolution_id": self.external_figi_resolution_id,
            "marker_artifact": self.marker_artifact.to_dict(),
            "marker_id": self.marker_id,
            "native_release_id": self.native_release_id,
            "terminal_session": self.terminal_session.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class S8IpoBuildResult:
    input_set_id: str
    build_id: str
    release_id: str
    release_artifact: ArtifactPin
    marker_artifact: ArtifactPin | None
    output_artifact: ArtifactPin
    lineage_artifact: ArtifactPin
    summary: Mapping[str, object]
    reused: bool
    release_available_session: date | None = None


def load_ipo_source_inventory(
    data_root: Path,
    *,
    manifest_paths: Iterable[str] | None = None,
) -> IpoSourceInventory:
    """Authenticate the exact selected Bronze IPO manifests and response pages."""

    root = data_root.expanduser().resolve()
    if manifest_paths is None:
        directory = safe_relative_path(root, _IPO_MANIFEST_ROOT)
        if not directory.is_dir() or directory.is_symlink():
            raise S8IpoError("Bronze IPO manifest directory is missing or unsafe")
        selected = tuple(
            sorted(path.relative_to(root).as_posix() for path in directory.glob("*.json"))
        )
    else:
        selected = tuple(sorted(manifest_paths))
    if not selected or len(selected) != len(set(selected)):
        raise S8IpoError("S8 requires a nonempty unique IPO manifest set")

    manifests: list[Mapping[str, object]] = []
    occurrences: list[IpoSourceOccurrence] = []
    for relative in selected:
        manifest, manifest_occurrences = _read_ipo_manifest(root, relative)
        manifests.append(manifest)
        occurrences.extend(manifest_occurrences)
    request_ids = [str(item["request_id"]) for item in manifests]
    if len(request_ids) != len(set(request_ids)):
        raise S8IpoError("IPO source inventory repeats a request ID")
    page_paths = [
        str(page["artifact"]["path"]) for manifest in manifests for page in manifest["pages"]
    ]
    if len(page_paths) != len(set(page_paths)):
        raise S8IpoError("IPO source inventory binds one page more than once")
    return IpoSourceInventory(tuple(manifests), tuple(occurrences))


def build_s8_ipos(
    data_root: Path,
    *,
    now: datetime | None = None,
) -> S8IpoBuildResult:
    """Publish the day-bound release. The original v1 release remains readable."""

    from ame_stocks_api.silver.s8_s10_event_release import build_day_events

    return _day_event_result(build_day_events(data_root, "s8", now=now))


def _day_event_result(release) -> S8IpoBuildResult:
    doc = release.document
    return S8IpoBuildResult(
        doc["input_set_id"],
        doc["build_id"],
        doc["release_id"],
        release.release_artifact,
        release.marker_artifact,
        release.output("asset_listing_event"),
        _artifact(doc["lineage_artifact"]),
        doc["qa_summary"],
        release.reused,
        date.fromisoformat(doc["release_available_session"]),
    )


def _build_s8_ipos_v1(
    data_root: Path,
    *,
    now: datetime | None = None,
) -> S8IpoBuildResult:
    """Build or reuse one complete small S8 release and update its current marker."""

    root = data_root.expanduser().resolve()
    inventory = load_ipo_source_inventory(root)
    identity = _load_s75_identity_snapshot(root)
    input_set_id = _input_set_id(inventory, identity)

    current_header = _current_release_header(root)
    if current_header is not None and current_header["input_set_id"] == input_set_id:
        replay = verify_s8_ipos(root, _pin_file(root, S8_IPO_CURRENT_MARKER_PATH))
        return _with_reused(replay, True)

    built_at = (now or datetime.now(UTC)).astimezone(UTC)
    if built_at.tzinfo is None or built_at.utcoffset() is None:
        raise S8IpoError("S8 build timestamp must be timezone-aware")
    source_floor = max(occurrence.source_available_session for occurrence in inventory.occurrences)
    release_available_session = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        source_floor,
    )
    build_id = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": release_available_session.isoformat(),
            "rule_version": S8_IPO_RULE_VERSION,
        }
    )
    release_id = stable_digest(
        {
            "artifact_type": "s8_ipo_release",
            "build_id": build_id,
            "rule_version": S8_IPO_RULE_VERSION,
        }
    )
    release_relative = f"{_S8_RELEASE_ROOT}/release_id={release_id}/manifest.json"
    release_path = safe_relative_path(root, release_relative)
    if release_path.exists():
        release_pin = _pin_file(root, release_relative)
        replay = verify_s8_ipo_release(root, release_pin)
        marker = _write_current_marker(root, replay)
        return _with_marker(_with_reused(replay, True), marker)

    table, _rows, summary = _materialize_listing_events(
        inventory,
        identity,
        event_available_session=release_available_session,
    )
    output_relative = f"{_S8_DATA_ROOT}/build_id={build_id}/part-000.parquet"
    output_artifact = _write_parquet(root, output_relative, table)

    lineage_document = _lineage_document(build_id, inventory)
    lineage_relative = f"{_S8_BUILD_ROOT}/build_id={build_id}/source-observations.json"
    lineage_artifact = _write_immutable_json(root, lineage_relative, lineage_document)
    release_document = {
        "algorithm_digest": S8_IPO_ALGORITHM_DIGEST,
        "artifact_type": "s8_ipo_release",
        "build_id": build_id,
        "built_at_utc": built_at.isoformat(),
        "contract_id": ASSET_LISTING_EVENT_CONTRACT.contract_id,
        "input_set_id": input_set_id,
        "lineage_artifact": lineage_artifact.to_dict(),
        "output": {
            "artifact": output_artifact.to_dict(),
            "row_count": table.num_rows,
        },
        "qa_summary": summary,
        "release_available_session": release_available_session.isoformat(),
        "release_id": release_id,
        "rule_version": S8_IPO_RULE_VERSION,
        "s7_5_identity_input": identity.to_dict(),
        "schema_digest": ASSET_LISTING_EVENT_CONTRACT.schema_digest,
        "source_inventory": inventory.to_dict(),
        "table": ASSET_LISTING_EVENT_CONTRACT.table,
    }
    release_artifact = _write_immutable_json(root, release_relative, release_document)
    verified = verify_s8_ipo_release(root, release_artifact)
    if verified.summary != summary or verified.output_artifact != output_artifact:
        raise S8IpoError("new S8 release failed its own exact replay")
    created = _with_reused(verified, False)
    marker = _write_current_marker(root, created)
    return _with_marker(created, marker)


def verify_s8_ipos(
    data_root: Path,
    marker_artifact: ArtifactPin | None = None,
    *,
    release_id: str | None = None,
) -> S8IpoBuildResult:
    """Verify the current or explicitly pinned immutable release."""

    from ame_stocks_api.silver.s8_s10_event_release import (
        find_day_event_release,
        marker_path,
        verify_day_events,
    )

    root = data_root.expanduser().resolve()
    if release_id is not None:
        if marker_artifact is not None:
            raise S8IpoError("select S8 by release ID or marker, not both")
        release_id = _digest(release_id, "S8 release ID")
        pin = find_day_event_release(root, "s8", release_id)
        return verify_s8_ipo_release(
            root,
            pin or _pin_file(root, f"{_S8_RELEASE_ROOT}/release_id={release_id}/manifest.json"),
        )
    daily_marker = marker_path("s8")
    if (marker_artifact is not None and marker_artifact.path == daily_marker) or (
        marker_artifact is None and safe_relative_path(root, daily_marker).exists()
    ):
        return _day_event_result(verify_day_events(root, "s8", marker_artifact=marker_artifact))
    marker_pin = marker_artifact or _pin_file(root, S8_IPO_CURRENT_MARKER_PATH)
    marker = _read_exact_json(root, marker_pin, label="S8 current marker", canonical=False)
    required = {
        "artifact_type",
        "build_id",
        "input_set_id",
        "marker_id",
        "release_artifact",
        "release_id",
        "rule_version",
        "s9_started",
        "state",
        "summary",
    }
    if set(marker) != required:
        raise S8IpoError("S8 current marker fields differ")
    logical = {key: value for key, value in marker.items() if key != "marker_id"}
    if (
        marker["artifact_type"] != "s8_ipo_completion"
        or marker["rule_version"] != S8_IPO_RULE_VERSION
        or marker["state"] != "factor_ready"
        or marker["s9_started"] is not False
        or marker["marker_id"] != stable_digest(logical)
    ):
        raise S8IpoError("S8 current marker does not reproduce")
    release_pin = _artifact(marker["release_artifact"])
    release = verify_s8_ipo_release(root, release_pin)
    if (
        marker["build_id"] != release.build_id
        or marker["input_set_id"] != release.input_set_id
        or marker["release_id"] != release.release_id
        or marker["summary"] != release.summary
    ):
        raise S8IpoError("S8 marker and release differ")
    return _with_marker(_with_reused(release, True), marker_pin)


def verify_s8_ipo_release(data_root: Path, release_artifact: ArtifactPin) -> S8IpoBuildResult:
    """Replay one immutable S8 release from its exact old source and S7.5 pins."""

    from ame_stocks_api.silver.s8_s10_event_release import (
        is_day_event_release,
        verify_day_events,
    )

    root = data_root.expanduser().resolve()
    if is_day_event_release("s8", release_artifact):
        return _day_event_result(verify_day_events(root, "s8", release_artifact))
    release = _read_exact_json(root, release_artifact, label="S8 release", canonical=True)
    required = {
        "algorithm_digest",
        "artifact_type",
        "build_id",
        "built_at_utc",
        "contract_id",
        "input_set_id",
        "lineage_artifact",
        "output",
        "qa_summary",
        "release_available_session",
        "release_id",
        "rule_version",
        "s7_5_identity_input",
        "schema_digest",
        "source_inventory",
        "table",
    }
    if set(release) != required:
        raise S8IpoError("S8 release fields differ")
    if (
        release["artifact_type"] != "s8_ipo_release"
        or release["rule_version"] != S8_IPO_RULE_VERSION
        or release["algorithm_digest"] != S8_IPO_ALGORITHM_DIGEST
        or release["contract_id"] != ASSET_LISTING_EVENT_CONTRACT.contract_id
        or release["schema_digest"] != ASSET_LISTING_EVENT_CONTRACT.schema_digest
        or release["table"] != ASSET_LISTING_EVENT_CONTRACT.table
    ):
        raise S8IpoError("S8 release contract or algorithm differs")

    inventory_value = _mapping(release["source_inventory"], "source inventory")
    manifest_values = _array(inventory_value.get("manifests"), "source manifests")
    manifest_paths = tuple(
        str(_mapping(item, "source manifest")["manifest_artifact"]["path"])
        for item in manifest_values
    )
    inventory = load_ipo_source_inventory(root, manifest_paths=manifest_paths)
    if inventory.to_dict() != inventory_value:
        raise S8IpoError("S8 source inventory does not reproduce")

    identity_value = _mapping(release["s7_5_identity_input"], "S7.5 identity input")
    identity = _load_s75_identity_snapshot(
        root,
        marker_artifact=_artifact(identity_value.get("marker_artifact")),
    )
    if identity.to_dict() != identity_value:
        raise S8IpoError("S8 S7.5 identity input does not reproduce")
    input_set_id = _input_set_id(inventory, identity)
    if release["input_set_id"] != input_set_id:
        raise S8IpoError("S8 input-set ID does not reproduce")

    built_at = _utc_datetime(release["built_at_utc"], "S8 built_at_utc")
    available = _iso_date(release["release_available_session"], "S8 availability")
    expected_available = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        *(item.source_available_session for item in inventory.occurrences),
    )
    if available != expected_available:
        raise S8IpoError("S8 release availability does not reproduce")
    expected_build = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": available.isoformat(),
            "rule_version": S8_IPO_RULE_VERSION,
        }
    )
    expected_release = stable_digest(
        {
            "artifact_type": "s8_ipo_release",
            "build_id": expected_build,
            "rule_version": S8_IPO_RULE_VERSION,
        }
    )
    if release["build_id"] != expected_build or release["release_id"] != expected_release:
        raise S8IpoError("S8 build or release ID does not reproduce")

    expected_table, _rows, summary = _materialize_listing_events(
        inventory,
        identity,
        event_available_session=available,
    )
    output_value = _mapping(release["output"], "S8 output")
    if set(output_value) != {"artifact", "row_count"}:
        raise S8IpoError("S8 output fields differ")
    output_pin = _artifact(output_value["artifact"])
    actual_table = _read_output_table(root, output_pin, int(output_value["row_count"]))
    if not actual_table.equals(expected_table):
        raise S8IpoError("S8 Parquet content does not reproduce from exact inputs")
    if release["qa_summary"] != summary:
        raise S8IpoError("S8 QA summary does not reproduce")

    lineage_pin = _artifact(release["lineage_artifact"])
    lineage = _read_exact_json(root, lineage_pin, label="S8 lineage", canonical=True)
    if lineage != _lineage_document(expected_build, inventory):
        raise S8IpoError("S8 source-observation lineage does not reproduce")
    placeholder = ArtifactPin(path=S8_IPO_CURRENT_MARKER_PATH, sha256="0" * 64, bytes=1)
    return S8IpoBuildResult(
        input_set_id=input_set_id,
        build_id=expected_build,
        release_id=expected_release,
        release_artifact=release_artifact,
        marker_artifact=placeholder,
        output_artifact=output_pin,
        lineage_artifact=lineage_pin,
        summary=summary,
        reused=True,
    )


def _read_ipo_manifest(
    root: Path,
    relative: str,
) -> tuple[Mapping[str, object], tuple[IpoSourceOccurrence, ...]]:
    prefix = f"{_IPO_MANIFEST_ROOT}/"
    if (
        not relative.startswith(prefix)
        or "/" in relative[len(prefix) :]
        or not relative.endswith(".json")
    ):
        raise S8IpoError("IPO manifest path is outside its canonical namespace")
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise S8IpoError(f"IPO manifest is missing or unsafe: {relative}")
    content = path.read_bytes()
    manifest_pin = ArtifactPin(relative, hashlib.sha256(content).hexdigest(), len(content))
    document = _strict_json(content, label="IPO manifest")
    if not isinstance(document, dict):
        raise S8IpoError("IPO manifest root must be an object")
    if (
        document.get("manifest_schema_version") != 1
        or document.get("provider") != "massive"
        or document.get("dataset") != "ipos"
        or document.get("status") != "complete"
        or document.get("provider_contract_version") != PROVIDER_CONTRACT_VERSION
        or document.get("checkpoint") is not None
    ):
        raise S8IpoError("IPO manifest identity, schema, or terminal state is invalid")
    request_value = _mapping(document.get("request"), "IPO request")
    try:
        request = ProviderRequest(
            dataset=ProviderDataset.IPOS,
            start=_iso_date(request_value.get("start"), "IPO request start"),
            end=_iso_date(request_value.get("end"), "IPO request end"),
            asset_ids=tuple(_array(request_value.get("asset_ids"), "IPO request asset_ids")),
            adjusted=request_value.get("adjusted"),
            parameters=tuple(
                sorted(
                    (str(key), str(value))
                    for key, value in _mapping(
                        request_value.get("parameters"), "IPO request parameters"
                    ).items()
                )
            ),
        )
    except (TypeError, ValueError) as exc:
        raise S8IpoError("IPO manifest request is invalid") from exc
    request_id = _digest(document.get("request_id"), "IPO request ID")
    if request.dataset is not ProviderDataset.IPOS or request.canonical_dict() != request_value:
        raise S8IpoError("IPO request scope is noncanonical")
    if request.request_id != request_id or path.name != f"{request_id}.json":
        raise S8IpoError("IPO request ID or manifest filename does not reproduce")
    capture_at = _utc_datetime(document.get("completed_at"), "IPO completed_at")
    created_at = _utc_datetime(document.get("created_at"), "IPO created_at")
    updated_at = _utc_datetime(document.get("updated_at"), "IPO updated_at")
    if not created_at <= capture_at <= updated_at:
        raise S8IpoError("IPO manifest timestamps are not ordered")
    available_session = first_xnys_open_after(capture_at)[0]
    provider_version = document.get("provider_version")
    if not isinstance(provider_version, str) or not provider_version:
        raise S8IpoError("IPO provider version is missing")

    artifacts = _array(document.get("artifacts"), "IPO artifacts")
    if not artifacts:
        raise S8IpoError("complete IPO manifest has no response pages")
    page_projections: list[Mapping[str, object]] = []
    occurrences: list[IpoSourceOccurrence] = []
    for expected_sequence, value in enumerate(artifacts):
        artifact = _mapping(value, "IPO artifact")
        sequence = _native_int(artifact.get("sequence"), "IPO page sequence", nonnegative=True)
        if sequence != expected_sequence:
            raise S8IpoError("IPO page sequences are not contiguous")
        artifact_path = str(artifact.get("path"))
        expected_parent = f"bronze/massive/ipos/request_id={request_id}"
        candidate = Path(artifact_path)
        if (
            candidate.is_absolute()
            or candidate.parent.as_posix() != expected_parent
            or candidate.name != f"page-{sequence:05d}.json.gz"
        ):
            raise S8IpoError("IPO page path does not match its request and sequence")
        if artifact.get("content_type") != "application/json":
            raise S8IpoError("IPO response page is not declared as JSON")
        is_last = sequence == len(artifacts) - 1
        if artifact.get("is_last") is not is_last:
            raise S8IpoError("IPO page terminal flag is invalid")
        continuation = artifact.get("next_continuation")
        if (is_last and continuation is not None) or (
            not is_last and (not isinstance(continuation, str) or not continuation)
        ):
            raise S8IpoError("IPO page continuation is invalid")
        page_path = safe_relative_path(root, artifact_path)
        if not page_path.is_file() or page_path.is_symlink():
            raise S8IpoError(f"IPO response page is missing or unsafe: {artifact_path}")
        compressed = page_path.read_bytes()
        stored_sha = _digest(artifact.get("stored_sha256"), "IPO stored SHA-256")
        if (
            len(compressed)
            != _native_int(artifact.get("compressed_bytes"), "compressed_bytes", nonnegative=True)
            or hashlib.sha256(compressed).hexdigest() != stored_sha
        ):
            raise S8IpoError("IPO compressed page differs from its manifest pin")
        try:
            raw = gzip.decompress(compressed)
        except (gzip.BadGzipFile, OSError, EOFError) as exc:
            raise S8IpoError("IPO response page is not valid gzip") from exc
        raw_sha = _digest(artifact.get("raw_sha256"), "IPO raw SHA-256")
        if (
            len(raw) != _native_int(artifact.get("raw_bytes"), "raw_bytes", nonnegative=True)
            or hashlib.sha256(raw).hexdigest() != raw_sha
        ):
            raise S8IpoError("IPO raw response differs from its manifest pin")
        envelope = _strict_json(raw, label="IPO response")
        if not isinstance(envelope, dict) or envelope.get("status") != "OK":
            raise S8IpoError("IPO response envelope status is invalid")
        rows = _array(envelope.get("results"), "IPO response results")
        record_count = _native_int(
            artifact.get("record_count"), "IPO record_count", nonnegative=True
        )
        if len(rows) != record_count:
            raise S8IpoError("IPO response row count differs from its manifest")
        page_pin = ArtifactPin(artifact_path, stored_sha, len(compressed))
        page_projections.append(
            {
                "artifact": page_pin.to_dict(),
                "raw_bytes": len(raw),
                "raw_sha256": raw_sha,
                "record_count": record_count,
                "sequence": sequence,
            }
        )
        for ordinal, row_value in enumerate(rows):
            row = _mapping(row_value, "IPO source row")
            normalized, payload_json = _normalize_ipo_row(row)
            if not request.start <= normalized["listing_date"] <= request.end:
                raise S8IpoError("IPO listing date falls outside its request window")
            event_id = stable_digest(
                {
                    "listing_date": normalized["listing_date"].isoformat(),
                    "provider": "massive",
                    "ticker": normalized["ticker"],
                }
            )
            version_id = stable_digest(
                {
                    "provider": "massive",
                    "source_payload": json.loads(payload_json),
                    "version_rule": S8_IPO_TRANSFORM_RULE_VERSION,
                }
            )
            occurrences.append(
                IpoSourceOccurrence(
                    listing_event_id=event_id,
                    listing_event_version_id=version_id,
                    normalized=normalized,
                    source_payload_json=payload_json,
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


def _normalize_ipo_row(row: Mapping[str, object]) -> tuple[Mapping[str, object], str]:
    missing = sorted(_REQUIRED_ROW_FIELDS.difference(row))
    if missing:
        raise S8IpoError(f"IPO source row is missing required fields: {missing}")
    payload_json = _canonical_json(dict(row)).decode("utf-8").rstrip("\n")
    normalized: dict[str, object] = {
        "ticker": _key_text(row.get("ticker"), "ticker"),
        "issuer_name": _provider_text(row.get("issuer_name"), "issuer_name"),
        "announced_date": _optional_date(row.get("announced_date"), "announced_date"),
        "listing_date": _iso_date(row.get("listing_date"), "listing_date"),
        "last_updated": _iso_date(row.get("last_updated"), "last_updated"),
        "ipo_status": _key_text(row.get("ipo_status"), "ipo_status"),
        "primary_exchange": _key_text(row.get("primary_exchange"), "primary_exchange"),
        "security_type": _key_text(row.get("security_type"), "security_type"),
        "security_description": _provider_text(
            row.get("security_description"), "security_description"
        ),
    }
    for field in _OPTIONAL_TEXT_FIELDS:
        normalized[field] = _optional_text(row.get(field), field)
    for field in _OPTIONAL_FLOAT_FIELDS:
        normalized[field] = _optional_float(row.get(field), field)
    for field in _OPTIONAL_INT_FIELDS:
        normalized[field] = _optional_int(row.get(field), field)
    return normalized, payload_json


def _load_s75_identity_snapshot(
    root: Path,
    marker_artifact: ArtifactPin | None = None,
) -> S75IdentitySnapshot:
    if marker_artifact is None:
        current = _pin_file(root, s75_runtime.S75_CURRENT_MARKER_PATH)
        verified = s75_runtime.verify_s75_completion(root, current)
        current_marker = _read_exact_json(
            root,
            current,
            label="S7.5 current marker",
            canonical=True,
        )
        immutable_relative = (
            "manifests/silver/incremental/s7_5/factor-ready/completions/"
            f"session_date={verified.summary.terminal_session.isoformat()}/"
            f"marker_id={current_marker['marker_id']}/manifest.json"
        )
        immutable = _pin_file(root, immutable_relative)
        if _read_exact_bytes(root, immutable) != _read_exact_bytes(root, current):
            raise S8IpoError("S7.5 current and immutable markers differ")
        marker_pin = immutable
        marker = current_marker
    else:
        marker_pin = marker_artifact
        verified, marker = _verify_immutable_s75_marker(root, marker_pin)

    receipt = load_i3_production_run_receipt_exact(
        verified.completion.receipt_artifact,
        lambda relative: _read_path_bytes(root, relative),
    )
    output_set = receipt.output_set
    if output_set is None:
        raise S8IpoError("S7.5 completion has no output set")
    alias_output = next(
        (item for item in output_set.table_outputs if item.table_name == "ticker_alias"), None
    )
    universe_output = next(
        (item for item in output_set.table_outputs if item.table_name == "universe_daily"), None
    )
    if (
        alias_output is None
        or alias_output.storage is not I3ProductionOutputStorage.ROWSET_INDEX
        or alias_output.rowset_index is None
        or universe_output is None
        or universe_output.dataset_index is None
        or not universe_output.dataset_index.partitions
    ):
        raise S8IpoError("S7.5 ticker-alias or universe index is incomplete")

    alias_rows: list[dict[str, object]] = []
    segment_pins: list[ArtifactPin] = []
    for segment in alias_output.rowset_index.segments:
        table = _read_alias_projection_exact(root, segment.artifact, segment.row_count)
        alias_rows.extend(table.to_pylist())
        segment_pins.append(segment.artifact)
    if len(alias_rows) != alias_output.rowset_index.row_count:
        raise S8IpoError("S7.5 ticker-alias rowset count changed")
    by_version: dict[str, dict[str, object]] = {}
    predecessors: set[str] = set()
    for row in alias_rows:
        version_id = str(row["alias_resolution_version_id"])
        if version_id in by_version:
            raise S8IpoError("S7.5 alias row-version ID is duplicated")
        by_version[version_id] = row
        predecessor = row["predecessor_alias_resolution_version_id"]
        if predecessor is not None:
            predecessors.add(str(predecessor))
    missing_predecessors = predecessors.difference(by_version)
    if missing_predecessors:
        raise S8IpoError("S7.5 alias rowset omits a predecessor version")
    terminal_rows = [row for key, row in by_version.items() if key not in predecessors]
    terminal_segments: set[str] = set()
    aliases: list[AliasIdentityInterval] = []
    for row in terminal_rows:
        segment_id = str(row["alias_segment_id"])
        if segment_id in terminal_segments:
            raise S8IpoError("S7.5 alias segment has multiple terminal versions")
        terminal_segments.add(segment_id)
        if bool(row["alias_is_tombstone"]):
            continue
        aliases.append(
            AliasIdentityInterval(
                ticker=str(row["ticker"]),
                valid_from_session=row["valid_from_session"],
                valid_through_session=row["valid_through_session"],
                asset_id=str(row["asset_id"]),
                canonical_composite_figi=str(row["canonical_composite_figi"]),
                share_class_id=_optional_text(row["share_class_id"], "share_class_id"),
                canonical_share_class_figi=_optional_text(
                    row["canonical_share_class_figi"], "canonical_share_class_figi"
                ),
                issuer_id=_optional_text(row["issuer_id"], "issuer_id"),
                alias_segment_id=segment_id,
                alias_resolution_version_id=str(row["alias_resolution_version_id"]),
                identity_evidence_available_session=row["identity_evidence_available_session"],
                backtest_identity_eligible=bool(row["backtest_identity_eligible"]),
            )
        )
    aliases.sort(
        key=lambda item: (
            item.ticker,
            item.valid_from_session,
            item.alias_segment_id,
            item.alias_resolution_version_id,
        )
    )
    marker_id = _digest(marker.get("marker_id"), "S7.5 marker ID")
    return S75IdentitySnapshot(
        marker_artifact=marker_pin,
        marker_id=marker_id,
        terminal_session=verified.summary.terminal_session,
        coverage_start_session=universe_output.dataset_index.partitions[0].session_date,
        completion_available_session=verified.config.completion_available_session,
        native_release_id=output_set.release_id,
        external_figi_resolution_id=marker.get("external_figi_resolution_id"),
        alias_segment_artifacts=tuple(segment_pins),
        aliases=tuple(aliases),
    )


def _verify_immutable_s75_marker(root: Path, pin: ArtifactPin):
    marker = s75_runtime._read_canonical(root, pin, "immutable S7.5 completion marker")
    if not isinstance(marker, dict):
        raise S8IpoError("immutable S7.5 marker root is not an object")
    config_artifact = _artifact(marker.get("config_artifact"))
    config = s75_runtime._load_config(root, config_artifact)
    authority = s75_runtime._load_delta_authority(root, config)
    external_release, external_summary = s75_runtime._load_external_figi_overlay(
        root, config, authority
    )
    summary = s75_runtime._factor_summary(
        root,
        authority,
        external_release=external_release,
        external_summary=external_summary,
    )
    expected = s75_runtime._marker_document(
        config_artifact,
        config,
        authority,
        summary,
    )
    if marker != expected:
        raise S8IpoError("immutable S7.5 marker does not reproduce")
    result = s75_runtime.S75CompletionResult(
        config=config,
        config_artifact=config_artifact,
        completion=authority.completion,
        run_spec=authority.run_spec,
        summary=summary,
        sentinel_artifact=pin,
        reused=True,
        external_figi_resolution=external_release,
    )
    return result, marker


def _materialize_listing_events(
    inventory: IpoSourceInventory,
    identity: S75IdentitySnapshot | EventDayBindings,
    *,
    event_available_session: date,
) -> tuple[pa.Table, list[dict[str, object]], dict[str, object]]:
    by_version: defaultdict[str, list[IpoSourceOccurrence]] = defaultdict(list)
    versions_by_event: defaultdict[str, set[str]] = defaultdict(set)
    for occurrence in inventory.occurrences:
        by_version[occurrence.listing_event_version_id].append(occurrence)
        versions_by_event[occurrence.listing_event_id].add(occurrence.listing_event_version_id)
    variant_status: dict[str, str] = {}
    representative: dict[str, str | None] = {}
    for event_id, version_ids in versions_by_event.items():
        ordered = sorted(version_ids)
        if len(ordered) == 1:
            status = "unique"
        else:
            without_exchange = set()
            for version_id in ordered:
                payload = json.loads(by_version[version_id][0].source_payload_json)
                payload.pop("primary_exchange", None)
                without_exchange.add(_canonical_json(payload))
            status = (
                "primary_exchange_only_variant"
                if len(without_exchange) == 1
                else "multiple_provider_versions"
            )
        variant_status[event_id] = status
        representative[event_id] = (
            ordered[0] if status in {"unique", "primary_exchange_only_variant"} else None
        )

    daily = isinstance(identity, EventDayBindings)
    aliases_by_ticker: defaultdict[str, list[AliasIdentityInterval]] = defaultdict(list)
    if not daily:
        for alias in identity.aliases:
            aliases_by_ticker[alias.ticker].append(alias)
    rows: list[dict[str, object]] = []
    for version_id, occurrences in by_version.items():
        occurrences.sort(
            key=lambda item: (
                item.source_capture_at_utc,
                item.source_manifest_path,
                item.source_page_sequence,
                item.source_row_ordinal,
            )
        )
        first = occurrences[0]
        if any(
            item.source_payload_json != first.source_payload_json
            or item.listing_event_id != first.listing_event_id
            for item in occurrences
        ):
            raise S8IpoError("one IPO version ID maps to different provider payloads")
        listing_date = first.normalized["listing_date"]
        ticker = first.normalized["ticker"]
        if daily:
            binding_status, alias = identity.bind(listing_date, ticker)
        else:
            binding_status, alias = _bind_listing_alias(
                identity, aliases_by_ticker, listing_date, ticker
            )
        occurrence_payloads = [item.lineage_payload() for item in occurrences]
        occurrence_set_digest = stable_digest(
            {
                "occurrences": occurrence_payloads,
                "rule_version": S8_IPO_SOURCE_RULE_VERSION,
            }
        )
        row: dict[str, object] = {
            "listing_event_id": first.listing_event_id,
            "listing_event_version_id": version_id,
            "provider_variant_count": len(versions_by_event[first.listing_event_id]),
            "provider_variant_status": variant_status[first.listing_event_id],
            "listing_age_representative": (representative[first.listing_event_id] == version_id),
            **first.normalized,
            "source_payload_json": first.source_payload_json,
            "identity_binding_status": binding_status,
            "asset_id": alias.asset_id if alias else None,
            "canonical_composite_figi": (alias.canonical_composite_figi if alias else None),
            "share_class_id": alias.share_class_id if alias else None,
            "canonical_share_class_figi": (alias.canonical_share_class_figi if alias else None),
            "issuer_id": alias.issuer_id if alias else None,
            "alias_segment_id": alias.alias_segment_id if alias else None,
            "alias_resolution_version_id": (alias.alias_resolution_version_id if alias else None),
            "identity_evidence_available_session": (
                alias.identity_evidence_available_session if alias else None
            ),
            "research_identity_eligible": alias is not None,
            "listing_event_time_scope": _LISTING_SCOPE,
            "offer_terms_time_scope": _OFFER_SCOPE,
            "offer_terms_factor_eligible": False,
            "source_first_capture_at_utc": first.source_capture_at_utc,
            "source_latest_capture_at_utc": occurrences[-1].source_capture_at_utc,
            "source_available_session": first.source_available_session,
            "event_available_session": max(
                event_available_session,
                first.source_available_session,
                *(() if alias is None else (alias.identity_evidence_available_session,)),
            ),
            "source_observation_count": len(occurrences),
            "source_observation_set_digest": occurrence_set_digest,
            "source_request_id": first.source_request_id,
            "source_manifest_path": first.source_manifest_path,
            "source_manifest_sha256": first.source_manifest_sha256,
            "source_artifact_path": first.source_artifact_path,
            "source_artifact_sha256": first.source_artifact_sha256,
            "source_page_sequence": first.source_page_sequence,
            "source_row_ordinal": first.source_row_ordinal,
        }
        if daily:
            row["identity_available_session"] = alias.identity_available_session if alias else None
        rows.append(row)
    ambiguity = _select_asset_listing_representatives(rows) if daily else None
    rows.sort(
        key=lambda row: (
            row["listing_date"],
            row["ticker"],
            row["listing_event_id"],
            row["listing_event_version_id"],
        )
    )
    contract = DAILY_LISTING_CONTRACT if daily else ASSET_LISTING_EVENT_CONTRACT
    try:
        table = pa.Table.from_pylist(rows, schema=contract.arrow_schema)
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise S8IpoError("S8 rows do not conform to asset_listing_event schema") from exc
    summary = _qa_summary(rows, inventory, contract=contract)
    if ambiguity is not None:
        summary["assets_with_ambiguous_listing_dates"] = ambiguity
    failed = [
        check_id for check_id, result in summary["checks"].items() if result["status"] == "failed"
    ]
    if failed:
        raise S8IpoError(f"S8 critical QA failed: {failed}")
    return table, rows, summary


def _bind_listing_alias(identity, aliases_by_ticker, listing_date, ticker):
    if listing_date < identity.coverage_start_session:
        return "before_s7_coverage", None
    if listing_date > identity.terminal_session:
        return "after_s7_cutoff", None
    matched = [
        alias
        for alias in aliases_by_ticker[ticker]
        if alias.valid_from_session <= listing_date <= alias.valid_through_session
    ]
    if not matched:
        return "unresolved_in_s7", None
    if len(matched) != 1:
        return "ambiguous_s7_alias", None
    if not matched[0].backtest_identity_eligible:
        return "ineligible_s7_alias", None
    return "matched_s7_alias", matched[0]


def _select_asset_listing_representatives(rows: list[dict[str, object]]) -> int:
    by_asset = defaultdict(list)
    for row in rows:
        if row["research_identity_eligible"]:
            by_asset[row["asset_id"]].append(row)
        elif row["listing_age_representative"]:
            row["listing_age_representative"] = False
    ambiguous = 0
    for group in by_asset.values():
        candidates = [row for row in group if row["listing_age_representative"]]
        for row in candidates:
            row["listing_age_representative"] = False
        if len({row["listing_date"] for row in group}) > 1:
            ambiguous += 1
        elif candidates:
            representative = min(candidates, key=lambda row: row["listing_event_version_id"])
            representative["listing_age_representative"] = True
    return ambiguous


def _qa_summary(
    rows: list[dict[str, object]],
    inventory: IpoSourceInventory,
    *,
    contract=ASSET_LISTING_EVENT_CONTRACT,
) -> dict[str, object]:
    keys = [(row["listing_event_id"], row["listing_event_version_id"]) for row in rows]
    duplicate_rows = len(keys) - len(set(keys))
    eligible_missing = sum(
        bool(row["research_identity_eligible"])
        and any(row[field] is None for field in _IDENTITY_FIELDS)
        for row in rows
    )
    representatives = Counter(
        row["listing_event_id"] for row in rows if row["listing_age_representative"]
    )
    multiple_representatives = sum(value > 1 for value in representatives.values())
    if contract is DAILY_LISTING_CONTRACT:
        per_asset = Counter(row["asset_id"] for row in rows if row["listing_age_representative"])
        multiple_representatives += sum(value > 1 for value in per_asset.values())
    availability_violations = sum(
        row["event_available_session"] < row["source_available_session"]
        or (
            row["identity_evidence_available_session"] is not None
            and row["event_available_session"] < row["identity_evidence_available_session"]
        )
        or (
            row.get("identity_available_session") is not None
            and row["event_available_session"] < row["identity_available_session"]
        )
        for row in rows
    )
    offer_price_anomalies = sum(
        row["lowest_offer_price"] is not None
        and row["final_issue_price"] is not None
        and row["highest_offer_price"] is not None
        and not (
            row["lowest_offer_price"] <= row["final_issue_price"] <= row["highest_offer_price"]
        )
        for row in rows
    )
    numerators = {
        "availability_order_violation_rows": availability_violations,
        "duplicate_listing_event_version_rows": duplicate_rows,
        "eligible_missing_identity_rows": eligible_missing,
        "multiple_listing_age_representative_rows": multiple_representatives,
        "offer_price_order_anomaly_rows": offer_price_anomalies,
        "offer_terms_factor_eligible_rows": sum(
            bool(row["offer_terms_factor_eligible"]) for row in rows
        ),
        "provider_variant_group_rows": len(
            {row["listing_event_id"] for row in rows if row["provider_variant_count"] > 1}
        ),
        "unresolved_identity_rows": sum(
            not bool(row["research_identity_eligible"]) for row in rows
        ),
    }
    contract_rules = {item.check_id: item for item in contract.qa_rules}
    checks: dict[str, object] = {}
    for check_id in contract.required_qa_checks:
        rule = contract_rules[check_id]
        numerator = int(numerators[check_id])
        checks[check_id] = {
            "denominator": len(rows),
            "numerator": numerator,
            "severity": rule.severity.value,
            "status": rule.expected_status(numerator=numerator, rate=None).value,
        }
    binding_counts = Counter(str(row["identity_binding_status"]) for row in rows)
    return {
        "checks": checks,
        "distinct_event_count": len({row["listing_event_id"] for row in rows}),
        "identity_binding_counts": dict(sorted(binding_counts.items())),
        "listing_age_candidate_count": sum(
            bool(row["research_identity_eligible"]) and bool(row["listing_age_representative"])
            for row in rows
        ),
        "provider_exchange_counts": dict(
            sorted(Counter(str(row["primary_exchange"]) for row in rows).items())
        ),
        "provider_status_counts": dict(
            sorted(Counter(str(row["ipo_status"]) for row in rows).items())
        ),
        "row_count": len(rows),
        "security_type_counts": dict(
            sorted(Counter(str(row["security_type"]) for row in rows).items())
        ),
        "source_manifest_count": len(inventory.manifests),
        "source_observation_count": inventory.row_count,
    }


def _lineage_document(build_id: str, inventory: IpoSourceInventory) -> dict[str, object]:
    observations = []
    for item in sorted(
        inventory.occurrences,
        key=lambda value: (
            value.listing_event_version_id,
            value.source_capture_at_utc,
            value.source_manifest_path,
            value.source_page_sequence,
            value.source_row_ordinal,
        ),
    ):
        payload = item.lineage_payload()
        observations.append({"occurrence_id": item.occurrence_id, **payload})
    return {
        "artifact_type": "s8_ipo_source_observation_lineage",
        "build_id": build_id,
        "observation_count": len(observations),
        "observations": observations,
        "rule_version": S8_IPO_SOURCE_RULE_VERSION,
        "source_observation_lineage_digest": stable_digest(observations),
    }


def _input_set_id(inventory: IpoSourceInventory, identity: S75IdentitySnapshot) -> str:
    return stable_digest(
        {
            "algorithm_digest": S8_IPO_ALGORITHM_DIGEST,
            "contract_id": ASSET_LISTING_EVENT_CONTRACT.contract_id,
            "s7_5_identity_input": identity.to_dict(),
            "schema_digest": ASSET_LISTING_EVENT_CONTRACT.schema_digest,
            "source_inventory_id": inventory.inventory_id,
        }
    )


def _write_parquet(root: Path, relative: str, table: pa.Table) -> ArtifactPin:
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
    content = sink.getvalue().to_pybytes()
    output = write_bytes_immutable(root, safe_relative_path(root, relative), content)
    pin = _artifact(output)
    _read_output_table(root, pin, table.num_rows)
    return pin


def _read_output_table(root: Path, pin: ArtifactPin, row_count: int) -> pa.Table:
    content = _read_exact_bytes(root, pin)
    try:
        parquet = pq.ParquetFile(BytesIO(content))
        if parquet.metadata.num_rows != row_count or not parquet.schema_arrow.equals(
            ASSET_LISTING_EVENT_CONTRACT.arrow_schema
        ):
            raise S8IpoError("S8 output schema or row count differs")
        return parquet.read().cast(ASSET_LISTING_EVENT_CONTRACT.arrow_schema, safe=True)
    except S8IpoError:
        raise
    except (OSError, pa.ArrowException) as exc:
        raise S8IpoError("cannot read S8 Parquet output") from exc


def _read_alias_projection_exact(root: Path, pin: ArtifactPin, row_count: int) -> pa.Table:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise S8IpoError(f"S7.5 alias segment is missing or unsafe: {pin.path}")
    if path.stat().st_size != pin.bytes or sha256_file(path) != pin.sha256:
        raise S8IpoError(f"S7.5 alias segment differs from pin: {pin.path}")
    try:
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != row_count or not parquet.schema_arrow.equals(
            I3_V2_CONTRACTS["ticker_alias"].arrow_schema
        ):
            raise S8IpoError("S7.5 alias segment schema or row count differs")
        return parquet.read(columns=list(_ALIAS_PROJECTION))
    except S8IpoError:
        raise
    except (OSError, pa.ArrowException) as exc:
        raise S8IpoError("cannot read S7.5 alias segment") from exc


def _write_immutable_json(root: Path, relative: str, document: dict[str, object]) -> ArtifactPin:
    output = write_bytes_immutable(
        root,
        safe_relative_path(root, relative),
        _canonical_json(document),
    )
    return _artifact(output)


def _write_current_marker(root: Path, result: S8IpoBuildResult) -> ArtifactPin:
    logical = {
        "artifact_type": "s8_ipo_completion",
        "build_id": result.build_id,
        "input_set_id": result.input_set_id,
        "release_artifact": result.release_artifact.to_dict(),
        "release_id": result.release_id,
        "rule_version": S8_IPO_RULE_VERSION,
        "s9_started": False,
        "state": "factor_ready",
        "summary": dict(result.summary),
    }
    document = {**logical, "marker_id": stable_digest(logical)}
    path = safe_relative_path(root, S8_IPO_CURRENT_MARKER_PATH)
    if path.is_symlink():
        raise S8IpoError("refusing S8 current marker symlink")
    write_json_atomic(path, document)
    return _pin_file(root, S8_IPO_CURRENT_MARKER_PATH)


def _current_release_header(root: Path) -> Mapping[str, object] | None:
    path = safe_relative_path(root, S8_IPO_CURRENT_MARKER_PATH)
    if not path.exists():
        return None
    marker = _read_exact_json(
        root,
        _pin_file(root, S8_IPO_CURRENT_MARKER_PATH),
        label="S8 current marker",
        canonical=False,
    )
    if not isinstance(marker.get("input_set_id"), str):
        raise S8IpoError("existing S8 current marker has no input-set ID")
    return marker


def _with_marker(result: S8IpoBuildResult, marker: ArtifactPin) -> S8IpoBuildResult:
    return S8IpoBuildResult(
        input_set_id=result.input_set_id,
        build_id=result.build_id,
        release_id=result.release_id,
        release_artifact=result.release_artifact,
        marker_artifact=marker,
        output_artifact=result.output_artifact,
        lineage_artifact=result.lineage_artifact,
        summary=result.summary,
        reused=result.reused,
    )


def _with_reused(result: S8IpoBuildResult, reused: bool) -> S8IpoBuildResult:
    return S8IpoBuildResult(
        input_set_id=result.input_set_id,
        build_id=result.build_id,
        release_id=result.release_id,
        release_artifact=result.release_artifact,
        marker_artifact=result.marker_artifact,
        output_artifact=result.output_artifact,
        lineage_artifact=result.lineage_artifact,
        summary=result.summary,
        reused=reused,
    )


def _pin_file(root: Path, relative: str) -> ArtifactPin:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise S8IpoError(f"exact artifact is missing or unsafe: {relative}")
    size = path.stat().st_size
    if size <= 0:
        raise S8IpoError(f"exact artifact is empty: {relative}")
    return ArtifactPin(path=relative, sha256=sha256_file(path), bytes=size)


def _read_exact_bytes(root: Path, pin: ArtifactPin) -> bytes:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise S8IpoError(f"exact artifact is missing or unsafe: {pin.path}")
    content = path.read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise S8IpoError(f"exact artifact differs from pin: {pin.path}")
    return content


def _read_path_bytes(root: Path, relative: str) -> bytes:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise S8IpoError(f"exact S7.5 artifact is missing or unsafe: {relative}")
    return path.read_bytes()


def _read_exact_json(
    root: Path,
    pin: ArtifactPin,
    *,
    label: str,
    canonical: bool,
) -> dict[str, object]:
    content = _read_exact_bytes(root, pin)
    value = _strict_json(content, label=label)
    if not isinstance(value, dict):
        raise S8IpoError(f"{label} root must be an object")
    if canonical and _canonical_json(value) != content:
        raise S8IpoError(f"{label} bytes are not canonical JSON")
    return value


def _canonical_json(value: object) -> bytes:
    try:
        return (
            json.dumps(
                value,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
            + "\n"
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise S8IpoError("value cannot be serialized as canonical JSON") from exc


def _strict_json(content: bytes, *, label: str) -> object:
    def pairs(values: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in values:
            if key in result:
                raise S8IpoError(f"{label} repeats JSON key {key}")
            result[key] = value
        return result

    def constant(value: str) -> object:
        raise S8IpoError(f"{label} contains non-finite JSON value {value}")

    try:
        return json.loads(content, object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise S8IpoError(f"{label} is not valid JSON") from exc


def _mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise S8IpoError(f"{label} must be an object")
    return value


def _array(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise S8IpoError(f"{label} must be an array")
    return value


def _artifact(value: object) -> ArtifactPin:
    item = _mapping(value, "artifact pin")
    if set(item) != {"bytes", "path", "sha256"}:
        raise S8IpoError("artifact pin fields differ")
    try:
        return ArtifactPin(
            path=str(item["path"]),
            sha256=str(item["sha256"]),
            bytes=int(item["bytes"]),
        )
    except (TypeError, ValueError) as exc:
        raise S8IpoError("artifact pin is invalid") from exc


def _digest(value: object, label: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise S8IpoError(f"{label} is not a lowercase SHA-256")
    return value


def _iso_date(value: object, label: str) -> date:
    if not isinstance(value, str):
        raise S8IpoError(f"{label} must be an ISO date")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise S8IpoError(f"{label} must be an ISO date") from exc
    if parsed.isoformat() != value:
        raise S8IpoError(f"{label} must be a canonical ISO date")
    return parsed


def _optional_date(value: object, label: str) -> date | None:
    return None if value is None else _iso_date(value, label)


def _utc_datetime(value: object, label: str) -> datetime:
    if not isinstance(value, str):
        raise S8IpoError(f"{label} must be an ISO timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise S8IpoError(f"{label} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise S8IpoError(f"{label} must be timezone-aware")
    return parsed.astimezone(UTC)


def _key_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise S8IpoError(f"IPO {label} is missing, blank, or padded")
    return value


def _provider_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise S8IpoError(f"IPO {label} is missing or blank")
    return value


def _optional_text(value: object, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise S8IpoError(f"IPO {label} must be text when present")
    return value


def _optional_float(value: object, label: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise S8IpoError(f"IPO {label} must be numeric")
    result = float(value)
    if not math.isfinite(result):
        raise S8IpoError(f"IPO {label} must be finite")
    return result


def _optional_int(value: object, label: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise S8IpoError(f"IPO {label} must be an integer")
    return value


def _native_int(value: object, label: str, *, nonnegative: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise S8IpoError(f"{label} must be an integer")
    if nonnegative and value < 0:
        raise S8IpoError(f"{label} must be nonnegative")
    return value


__all__ = [
    "S8_IPO_ALGORITHM_DIGEST",
    "S8_IPO_CURRENT_MARKER_PATH",
    "S8_IPO_RULE_VERSION",
    "AliasIdentityInterval",
    "IpoSourceInventory",
    "IpoSourceOccurrence",
    "S8IpoBuildResult",
    "S8IpoError",
    "S75IdentitySnapshot",
    "build_s8_ipos",
    "load_ipo_source_inventory",
    "verify_s8_ipo_release",
    "verify_s8_ipos",
]
