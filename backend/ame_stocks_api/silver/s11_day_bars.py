"""S11 unadjusted Day Flat File materialization.

The stage is deliberately partitioned at the provider session boundary.  It
retains every authenticated source row, but only rows that pass source quality,
exact S7.5 identity, and same-session asset uniqueness are exposed as research
bar candidates.  This necessary condition is not final tradability.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Final
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from ame_stocks_api.artifacts import (
    safe_relative_path,
    sha256_file,
    stable_digest,
    write_bytes_immutable,
    write_json_atomic,
)
from ame_stocks_api.downloads import market_session_dates
from ame_stocks_api.flatfiles.plan import FlatFileDataset, FlatFileObject
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s11_day_bar_contract import (
    PROVIDER_DAY_FLAT_CONTRACT,
    PROVIDER_DAY_FLAT_DAILY_CONTRACT,
)
from ame_stocks_api.silver.s75_daily_identity import DailyIdentity
from ame_stocks_api.silver.s75_identity_snapshot import (
    AliasIdentityInterval,
    S75IdentitySnapshot,
    S75IdentitySnapshotError,
    load_s75_identity_snapshot,
)

S11_DAY_BAR_RULE_VERSION: Final = "s11_provider_day_flat_release_v1"
S11_DAY_BAR_TRANSFORM_VERSION: Final = "s11_provider_day_flat_transform_v1"
S11_DAY_BAR_ALGORITHM_DIGEST: Final = stable_digest(
    {
        "asset_collision": "all_members_retained_but_ineligible",
        "identity": "exact_case_sensitive_s7_5_interval_only",
        "partition_cache": "source_and_relevant_identity_content_addressed",
        "primary_output": "all_source_rows_with_conditional_research_asset_key",
        "timestamp": "preserve_raw_ns_decode_utc_and_et_never_correct",
        "tradability": "s11_eligibility_is_necessary_not_final",
        "transform_version": S11_DAY_BAR_TRANSFORM_VERSION,
    }
)
S11_DAY_BAR_CURRENT_MARKER_PATH: Final = (
    "manifests/silver/s11/provider_day_flat/S11_DAY_BARS_COMPLETE.json"
)
_RELEASE_ROOT: Final = "manifests/silver/s11/provider_day_flat/releases"
_DATA_ROOT: Final = "silver/schema=v1/market/provider_day_flat"
_MANIFEST_ROOT: Final = "manifests/massive/flatfiles/day_aggregates"
_PROVIDER: Final = "massive"
_NEW_YORK: Final = ZoneInfo("America/New_York")
_CSV_COLUMNS: Final = (
    "ticker",
    "volume",
    "open",
    "close",
    "high",
    "low",
    "window_start",
    "transactions",
)
_IDENTITY_FIELDS: Final = (
    "asset_id",
    "canonical_composite_figi",
    "alias_segment_id",
    "alias_resolution_version_id",
)


class S11DayBarError(RuntimeError):
    """Raised when S11 inputs or outputs cannot be reproduced exactly."""


@dataclass(frozen=True, slots=True)
class FlatDaySource:
    session_date: date
    object_id: str
    object_key: str
    manifest_artifact: ArtifactPin
    source_artifact: ArtifactPin
    completed_at_utc: datetime
    source_available_session: date
    remote_etag: str
    remote_last_modified_utc: datetime

    def to_dict(self) -> dict[str, object]:
        return {
            "completed_at_utc": self.completed_at_utc.isoformat(),
            "manifest_artifact": self.manifest_artifact.to_dict(),
            "object_id": self.object_id,
            "object_key": self.object_key,
            "remote_etag": self.remote_etag,
            "remote_last_modified_utc": self.remote_last_modified_utc.isoformat(),
            "session_date": self.session_date.isoformat(),
            "source_artifact": self.source_artifact.to_dict(),
            "source_available_session": self.source_available_session.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class FlatDaySourceInventory:
    sources: tuple[FlatDaySource, ...]
    missing_sessions: tuple[date, ...]

    @property
    def inventory_id(self) -> str:
        return stable_digest(self.logical_payload())

    @property
    def compressed_bytes(self) -> int:
        return sum(item.source_artifact.bytes for item in self.sources)

    def logical_payload(self) -> dict[str, object]:
        return {
            "artifact_type": "s11_flat_day_source_inventory",
            "missing_sessions": [item.isoformat() for item in self.missing_sessions],
            "rule_version": S11_DAY_BAR_RULE_VERSION,
            "sources": [item.to_dict() for item in self.sources],
        }

    def to_dict(self) -> dict[str, object]:
        return {
            "compressed_bytes": self.compressed_bytes,
            "inventory_id": self.inventory_id,
            "session_date_max": self.sources[-1].session_date.isoformat(),
            "session_date_min": self.sources[0].session_date.isoformat(),
            "source_count": len(self.sources),
            **self.logical_payload(),
        }


@dataclass(frozen=True, slots=True)
class S11DayPartition:
    session_date: date
    partition_id: str
    identity_slice_digest: str
    artifact: ArtifactPin
    row_count: int
    summary: Mapping[str, int]
    reused: bool

    def release_dict(self) -> dict[str, object]:
        return {
            "artifact": self.artifact.to_dict(),
            "identity_slice_digest": self.identity_slice_digest,
            "partition_id": self.partition_id,
            "row_count": self.row_count,
            "session_date": self.session_date.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class S11DayBarBuildResult:
    input_set_id: str
    build_id: str
    release_id: str
    release_artifact: ArtifactPin
    marker_artifact: ArtifactPin | None
    partitions: tuple[S11DayPartition, ...]
    summary: Mapping[str, object]
    reused: bool
    identity_ready_from: date | None = None
    identity_ready_through: date | None = None
    state: str = "legacy_coverage_unverified"

    @property
    def raw_through(self) -> date:
        return self.partitions[-1].session_date


def load_flat_day_source_inventory(
    data_root: Path,
    *,
    manifest_paths: Iterable[str] | None = None,
) -> FlatDaySourceInventory:
    """Authenticate the exact selected Day Flat File manifests and gzip objects."""

    root = data_root.expanduser().resolve()
    if manifest_paths is None:
        directory = safe_relative_path(root, _MANIFEST_ROOT)
        if not directory.is_dir() or directory.is_symlink():
            raise S11DayBarError("Day Flat File manifest directory is missing or unsafe")
        selected = tuple(
            sorted(path.relative_to(root).as_posix() for path in directory.glob("*.json"))
        )
    else:
        selected = tuple(sorted(manifest_paths))
    if not selected or len(selected) != len(set(selected)):
        raise S11DayBarError("S11 requires a nonempty unique Day Flat File manifest set")
    sources = tuple(_read_flat_day_manifest(root, relative) for relative in selected)
    dates = tuple(item.session_date for item in sources)
    if dates != tuple(sorted(set(dates))):
        raise S11DayBarError("Day Flat File source sessions are duplicated or unordered")
    expected = set(market_session_dates(dates[0], dates[-1]))
    missing = tuple(sorted(expected.difference(dates)))
    return FlatDaySourceInventory(sources=sources, missing_sessions=missing)


def _read_flat_day_manifest(
    root: Path, relative: str, *, check_source_content: bool = True
) -> FlatDaySource:
    return read_sip_aggregate_manifest(
        root, relative, FlatFileDataset.DAY_AGGREGATES, check_source_content=check_source_content
    )


def read_sip_aggregate_manifest(
    root: Path, relative: str, dataset: FlatFileDataset, *, check_source_content: bool = True
) -> FlatDaySource:
    """Pin one daily SIP gzip object; Day and Minute share a format, not a namespace."""
    prefix = f"manifests/massive/flatfiles/{dataset.value}/"
    label = f"{dataset.value} Flat File"
    if (
        not relative.startswith(prefix)
        or "/" in relative[len(prefix) :]
        or not relative.endswith(".json")
    ):
        raise S11DayBarError(f"{label} manifest path is outside its namespace")
    path = safe_relative_path(root, relative)
    manifest_pin = _pin_file(root, relative, label=f"{label} manifest")
    document = _read_exact_json(root, manifest_pin, label=f"{label} manifest")
    required = {
        "bucket",
        "completed_at",
        "created_at",
        "dataset",
        "endpoint",
        "flat_file_manifest_schema_version",
        "object_id",
        "object_key",
        "output",
        "partial_bytes",
        "remote",
        "session_date",
        "status",
        "updated_at",
    }
    if set(document) != required:
        raise S11DayBarError(f"{label} manifest fields differ: {relative}")
    session = _iso_date(document["session_date"], f"{label} session_date")
    if path.stem != session.isoformat():
        raise S11DayBarError(f"{label} manifest filename and session differ")
    item = FlatFileObject(dataset, session)
    if (
        document["flat_file_manifest_schema_version"] != 1
        or document["dataset"] != dataset.value
        or document["bucket"] != "flatfiles"
        or document["endpoint"] != "https://files.massive.com"
        or document["status"] != "complete"
        or document["partial_bytes"] != 0
        or document["object_id"] != item.object_id
        or document["object_key"] != item.object_key
    ):
        raise S11DayBarError(f"{label} manifest identity or terminal state is invalid")
    output = _mapping(document["output"], f"{label} output")
    if set(output) != {"bytes", "csv_header", "path", "sha256"}:
        raise S11DayBarError(f"{label} output fields differ")
    expected_source = f"bronze/massive/flatfiles/{item.object_key}"
    if output["path"] != expected_source or output["csv_header"] != list(_CSV_COLUMNS):
        raise S11DayBarError(f"{label} output path or CSV header differs")
    source_path = safe_relative_path(root, output["path"])
    if not source_path.is_file() or source_path.is_symlink():
        raise S11DayBarError(f"{label} source object is missing or unsafe")
    source_bytes = _positive_int(output["bytes"], f"{label} output bytes")
    source_sha = _sha256(output["sha256"], f"{label} output SHA-256")
    if source_path.stat().st_size != source_bytes or (
        check_source_content and sha256_file(source_path) != source_sha
    ):
        raise S11DayBarError(f"{label} source differs from manifest: {session}")
    remote = _mapping(document["remote"], f"{label} remote metadata")
    if set(remote) != {"content_length", "etag", "last_modified"}:
        raise S11DayBarError(f"{label} remote metadata fields differ")
    if _positive_int(remote["content_length"], "remote content_length") != source_bytes:
        raise S11DayBarError(f"{label} remote and local byte counts differ")
    completed = _utc_datetime(document["completed_at"], f"{label} completed_at")
    created = _utc_datetime(document["created_at"], f"{label} created_at")
    updated = _utc_datetime(document["updated_at"], f"{label} updated_at")
    if created > completed or updated < completed:
        raise S11DayBarError(f"{label} manifest lifecycle timestamps are inconsistent")
    available, _ = first_xnys_open_after(completed)
    return FlatDaySource(
        session_date=session,
        object_id=item.object_id,
        object_key=item.object_key,
        manifest_artifact=manifest_pin,
        source_artifact=ArtifactPin(output["path"], source_sha, source_bytes),
        completed_at_utc=completed,
        source_available_session=available,
        remote_etag=_nonempty_text(remote["etag"], "remote etag"),
        remote_last_modified_utc=_utc_datetime(
            remote["last_modified"], "remote last_modified"
        ),
    )


def build_s11_day_bars(
    data_root: Path,
    *,
    now: datetime | None = None,
) -> S11DayBarBuildResult:
    """Build or reuse one complete S11 release and update its current marker."""

    root = data_root.expanduser().resolve()
    inventory = load_flat_day_source_inventory(root)
    identity = _load_identity_snapshot(root)
    input_set_id = _input_set_id(inventory, identity)
    current = _current_release_header(root)
    if current is not None and current.get("input_set_id") == input_set_id:
        return replace(_verify_current(root, deep=False), reused=True)

    timestamp = now or datetime.now(UTC)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise S11DayBarError("S11 build timestamp must be timezone-aware")
    built_at = timestamp.astimezone(UTC)
    release_available_session = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        *(item.source_available_session for item in inventory.sources),
    )
    build_id = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": release_available_session.isoformat(),
            "rule_version": S11_DAY_BAR_RULE_VERSION,
        }
    )
    release_id = stable_digest(
        {
            "artifact_type": "s11_provider_day_flat_release",
            "build_id": build_id,
            "rule_version": S11_DAY_BAR_RULE_VERSION,
        }
    )
    release_relative = f"{_RELEASE_ROOT}/release_id={release_id}/manifest.json"
    release_path = safe_relative_path(root, release_relative)
    if release_path.exists():
        result = _verify_release(root, _pin_file(root, release_relative), deep=False)
        marker = _write_current_marker(root, result)
        return replace(result, marker_artifact=marker, reused=True)

    partitions: list[S11DayPartition] = []
    for source in inventory.sources:
        raw_rows = _read_source_rows(root, source)
        identity_slice_digest, aliases = _identity_slice(raw_rows, source.session_date, identity)
        partition_id = _partition_id(source, identity_slice_digest)
        relative = _partition_relative(source.session_date, partition_id)
        path = safe_relative_path(root, relative)
        if path.exists():
            pin = _pin_file(root, relative, label="S11 partition")
            partition = _read_partition(
                root,
                pin,
                source=source,
                partition_id=partition_id,
                identity_slice_digest=identity_slice_digest,
            )
            partitions.append(replace(partition, reused=True))
            continue
        table, summary = _materialize_partition(raw_rows, source, identity, aliases)
        partition = _write_partition(
            root,
            relative,
            table,
            source=source,
            partition_id=partition_id,
            identity_slice_digest=identity_slice_digest,
            summary=summary,
        )
        partitions.append(partition)

    summary = _release_summary(inventory, partitions)
    _require_no_failed_checks(summary)
    release_document = {
        "algorithm_digest": S11_DAY_BAR_ALGORITHM_DIGEST,
        "artifact_type": "s11_provider_day_flat_release",
        "build_id": build_id,
        "built_at_utc": built_at.isoformat(),
        "contract": {
            "contract_id": PROVIDER_DAY_FLAT_CONTRACT.contract_id,
            "schema_digest": PROVIDER_DAY_FLAT_CONTRACT.schema_digest,
        },
        "input_set_id": input_set_id,
        "partitions": [item.release_dict() for item in partitions],
        "qa_summary": summary,
        "release_available_session": release_available_session.isoformat(),
        "release_id": release_id,
        "rule_version": S11_DAY_BAR_RULE_VERSION,
        "s7_5_identity_input": identity.to_dict(),
        "source_inventory": inventory.to_dict(),
    }
    release_artifact = _write_immutable_json(root, release_relative, release_document)
    result = S11DayBarBuildResult(
        input_set_id=input_set_id,
        build_id=build_id,
        release_id=release_id,
        release_artifact=release_artifact,
        marker_artifact=ArtifactPin(S11_DAY_BAR_CURRENT_MARKER_PATH, "0" * 64, 1),
        partitions=tuple(partitions),
        summary=summary,
        reused=False,
    )
    # A cheap same-process structural check catches incomplete publication.  The
    # explicit verify command performs the independent row-for-row replay.
    checked = _verify_release(root, release_artifact, deep=False)
    if checked.summary != summary or len(checked.partitions) != len(partitions):
        raise S11DayBarError("new S11 release failed its structural self-check")
    marker = _write_current_marker(root, result)
    return replace(result, marker_artifact=marker)


def verify_s11_day_bars(
    data_root: Path,
    marker_artifact: ArtifactPin | None = None,
) -> S11DayBarBuildResult:
    """Deeply replay the current S11 release one source partition at a time."""

    root = data_root.expanduser().resolve()
    if marker_artifact is None:
        return _verify_current(root, deep=True)
    marker = _read_exact_json(root, marker_artifact, label="S11 completion marker")
    return _verify_marker_document(root, marker_artifact, marker, deep=True)


def _verify_current(root: Path, *, deep: bool) -> S11DayBarBuildResult:
    marker_pin = _pin_file(root, S11_DAY_BAR_CURRENT_MARKER_PATH, label="S11 marker")
    marker = _read_exact_json(root, marker_pin, label="S11 completion marker")
    return _verify_marker_document(root, marker_pin, marker, deep=deep)


def _verify_marker_document(
    root: Path,
    marker_pin: ArtifactPin,
    marker: Mapping[str, object],
    *,
    deep: bool,
) -> S11DayBarBuildResult:
    required = {
        "artifact_type",
        "build_id",
        "input_set_id",
        "marker_id",
        "release_artifact",
        "release_id",
        "rule_version",
        "s12_started",
        "state",
        "summary",
    }
    if set(marker) != required:
        raise S11DayBarError("S11 completion marker fields differ")
    logical = {key: value for key, value in marker.items() if key != "marker_id"}
    if (
        marker["artifact_type"] != "s11_provider_day_flat_completion"
        or marker["rule_version"] != S11_DAY_BAR_RULE_VERSION
        or marker["state"] != "factor_ready_for_s12"
        or marker["s12_started"] is not False
        or marker["marker_id"] != stable_digest(logical)
    ):
        raise S11DayBarError("S11 completion marker does not reproduce")
    release = _verify_release(root, _artifact(marker["release_artifact"]), deep=deep)
    if (
        marker["build_id"] != release.build_id
        or marker["input_set_id"] != release.input_set_id
        or marker["release_id"] != release.release_id
        or marker["summary"] != release.summary
    ):
        raise S11DayBarError("S11 marker and release differ")
    return replace(release, marker_artifact=marker_pin, reused=True)


def _verify_release(
    root: Path,
    release_artifact: ArtifactPin,
    *,
    deep: bool,
    sessions: frozenset[date] | None = None,
) -> S11DayBarBuildResult:
    release = _read_exact_json(root, release_artifact, label="S11 release", canonical=True)
    required = {
        "algorithm_digest",
        "artifact_type",
        "build_id",
        "built_at_utc",
        "contract",
        "input_set_id",
        "partitions",
        "qa_summary",
        "release_available_session",
        "release_id",
        "rule_version",
        "s7_5_identity_input",
        "source_inventory",
    }
    if set(release) != required:
        raise S11DayBarError("S11 release fields differ")
    if (
        release["artifact_type"] != "s11_provider_day_flat_release"
        or release["rule_version"] != S11_DAY_BAR_RULE_VERSION
        or release["algorithm_digest"] != S11_DAY_BAR_ALGORITHM_DIGEST
        or release["contract"]
        != {
            "contract_id": PROVIDER_DAY_FLAT_CONTRACT.contract_id,
            "schema_digest": PROVIDER_DAY_FLAT_CONTRACT.schema_digest,
        }
    ):
        raise S11DayBarError("S11 release algorithm or contract differs")

    inventory_document = _mapping(release["source_inventory"], "S11 source inventory")
    inventory = load_flat_day_source_inventory(
        root, manifest_paths=_inventory_manifest_paths(inventory_document)
    )
    if inventory.to_dict() != inventory_document:
        raise S11DayBarError("S11 source inventory does not reproduce")
    if sessions is not None and not sessions.issubset(
        item.session_date for item in inventory.sources
    ):
        raise S11DayBarError("requested date is outside the S11 release")
    identity_document = _mapping(release["s7_5_identity_input"], "S11 identity input")
    identity = _load_identity_snapshot(
        root, marker_artifact=_artifact(identity_document.get("marker_artifact"))
    )
    if identity.to_dict() != identity_document:
        raise S11DayBarError("S11 identity input does not reproduce")
    input_set_id = _input_set_id(inventory, identity)
    if release["input_set_id"] != input_set_id:
        raise S11DayBarError("S11 input-set ID does not reproduce")
    built_at = _utc_datetime(release["built_at_utc"], "S11 built_at_utc")
    available = _iso_date(release["release_available_session"], "S11 availability")
    expected_available = max(
        first_xnys_open_after(built_at)[0],
        identity.completion_available_session,
        *(item.source_available_session for item in inventory.sources),
    )
    if available != expected_available:
        raise S11DayBarError("S11 release availability does not reproduce")
    build_id = stable_digest(
        {
            "input_set_id": input_set_id,
            "release_available_session": available.isoformat(),
            "rule_version": S11_DAY_BAR_RULE_VERSION,
        }
    )
    release_id = stable_digest(
        {
            "artifact_type": "s11_provider_day_flat_release",
            "build_id": build_id,
            "rule_version": S11_DAY_BAR_RULE_VERSION,
        }
    )
    if release["build_id"] != build_id or release["release_id"] != release_id:
        raise S11DayBarError("S11 build or release ID does not reproduce")

    partition_documents = _array(release["partitions"], "S11 partitions")
    if len(partition_documents) != len(inventory.sources):
        raise S11DayBarError("S11 release partition count differs from its source inventory")
    partitions: list[S11DayPartition] = []
    for source, value in zip(inventory.sources, partition_documents, strict=True):
        document = _mapping(value, "S11 partition")
        if set(document) != {
            "artifact",
            "identity_slice_digest",
            "partition_id",
            "row_count",
            "session_date",
        }:
            raise S11DayBarError("S11 partition fields differ")
        if _iso_date(document["session_date"], "partition session") != source.session_date:
            raise S11DayBarError("S11 partition and source sessions differ")
        identity_slice_digest = _sha256(
            document["identity_slice_digest"], "identity slice digest"
        )
        partition_id = _sha256(document["partition_id"], "S11 partition ID")
        if partition_id != _partition_id(source, identity_slice_digest):
            raise S11DayBarError("S11 partition ID does not reproduce")
        pin = _artifact(document["artifact"])
        if pin.path != _partition_relative(source.session_date, partition_id):
            raise S11DayBarError("S11 partition path is noncanonical")
        partition = _read_partition(
            root,
            pin,
            source=source,
            partition_id=partition_id,
            identity_slice_digest=identity_slice_digest,
        )
        if partition.row_count != _nonnegative_int(document["row_count"], "partition rows"):
            raise S11DayBarError("S11 partition row count differs")
        if deep and (sessions is None or source.session_date in sessions):
            raw_rows = _read_source_rows(root, source)
            observed_digest, aliases = _identity_slice(raw_rows, source.session_date, identity)
            if observed_digest != identity_slice_digest:
                raise S11DayBarError("S11 partition identity slice does not replay")
            expected, expected_summary = _materialize_partition(
                raw_rows, source, identity, aliases
            )
            actual = _read_partition_table(root, pin)
            if (
                partition.summary != expected_summary
                or not actual.combine_chunks().equals(expected.combine_chunks())
            ):
                raise S11DayBarError(
                    f"S11 partition content does not replay: {source.session_date}"
                )
        partitions.append(partition)
    summary = _release_summary(inventory, partitions)
    if release["qa_summary"] != summary:
        raise S11DayBarError("S11 QA summary does not reproduce")
    _require_no_failed_checks(summary)
    return S11DayBarBuildResult(
        input_set_id=input_set_id,
        build_id=build_id,
        release_id=release_id,
        release_artifact=release_artifact,
        marker_artifact=ArtifactPin(S11_DAY_BAR_CURRENT_MARKER_PATH, "0" * 64, 1),
        partitions=tuple(partitions),
        summary=summary,
        reused=True,
    )


def _read_source_rows(
    root: Path, source: FlatDaySource, *, quarantine_invalid: bool = False
) -> list[dict[str, object]]:
    path = safe_relative_path(root, source.source_artifact.path)
    rows: list[dict[str, object]] = []
    try:
        with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != _CSV_COLUMNS:
                raise S11DayBarError("Day Flat File actual CSV header differs")
            for ordinal, raw in enumerate(reader):
                if set(raw) != set(_CSV_COLUMNS) or raw.get(None) is not None:
                    raise S11DayBarError(
                        f"malformed Day Flat File row at {source.session_date}:{ordinal}"
                    )
                if quarantine_invalid:
                    rows.append(_parse_daily_source_row(raw, ordinal))
                    continue
                try:
                    row = {
                        "source_row_ordinal": ordinal,
                        "ticker": _optional_source_text(raw["ticker"]),
                        "volume": _optional_float_literal(raw["volume"]),
                        "open": _optional_float_literal(raw["open"]),
                        "close": _optional_float_literal(raw["close"]),
                        "high": _optional_float_literal(raw["high"]),
                        "low": _optional_float_literal(raw["low"]),
                        "window_start": _optional_int_literal(raw["window_start"]),
                        "transactions": _optional_int_literal(raw["transactions"]),
                    }
                except ValueError as exc:
                    raise S11DayBarError(
                        f"invalid numeric literal at {source.session_date}:{ordinal}"
                    ) from exc
                rows.append(row)
    except S11DayBarError:
        raise
    except (OSError, UnicodeError, csv.Error, gzip.BadGzipFile) as exc:
        raise S11DayBarError(f"cannot parse Day Flat File: {source.session_date}") from exc
    return rows


def _parse_daily_source_row(raw: Mapping[str, str | None], ordinal: int) -> dict[str, object]:
    parsed: dict[str, object] = {"source_row_ordinal": ordinal, "ticker": raw["ticker"]}
    flags: set[str] = set()
    for name in ("volume", "open", "close", "high", "low", "window_start", "transactions"):
        try:
            if name in ("window_start", "transactions"):
                value = _optional_int_literal(raw[name])
                if value is not None and not -(2**63) <= value < 2**63:
                    raise ValueError("outside signed int64 range")
            else:
                value = _optional_float_literal(raw[name])
                if value is not None and not math.isfinite(value):
                    flags.add("nonfinite_value")
                    value = None
        except (ValueError, OverflowError):
            flags.add("invalid_numeric_literal")
            value = None
        parsed[name] = value
    parsed["parse_flags"] = sorted(flags)
    return parsed


def _identity_slice(
    rows: list[dict[str, object]],
    session: date,
    identity: S75IdentitySnapshot,
) -> tuple[str, dict[str, tuple[AliasIdentityInterval, ...]]]:
    tickers = sorted({str(row["ticker"]) for row in rows if row["ticker"] is not None})
    aliases_by_ticker: defaultdict[str, list[AliasIdentityInterval]] = defaultdict(list)
    if identity.coverage_start_session <= session <= identity.terminal_session:
        ticker_set = set(tickers)
        for alias in identity.aliases:
            if (
                alias.ticker in ticker_set
                and alias.valid_from_session <= session <= alias.valid_through_session
            ):
                aliases_by_ticker[alias.ticker].append(alias)
    frozen = {
        ticker: tuple(
            sorted(
                aliases_by_ticker.get(ticker, ()),
                key=lambda item: (
                    item.alias_segment_id,
                    item.alias_resolution_version_id,
                ),
            )
        )
        for ticker in tickers
    }
    payload = [
        {
            "matches": [_alias_projection(item) for item in frozen[ticker]],
            "ticker": ticker,
        }
        for ticker in tickers
    ]
    return stable_digest(payload), frozen


def _alias_projection(alias: AliasIdentityInterval) -> dict[str, object]:
    return {
        "alias_resolution_version_id": alias.alias_resolution_version_id,
        "alias_segment_id": alias.alias_segment_id,
        "asset_id": alias.asset_id,
        "backtest_identity_eligible": alias.backtest_identity_eligible,
        "canonical_composite_figi": alias.canonical_composite_figi,
        "identity_evidence_available_session": (
            alias.identity_evidence_available_session.isoformat()
        ),
        "ticker": alias.ticker,
        "valid_from_session": alias.valid_from_session.isoformat(),
        "valid_through_session": alias.valid_through_session.isoformat(),
    }


def _materialize_partition(
    rows: list[dict[str, object]],
    source: FlatDaySource,
    identity: S75IdentitySnapshot,
    aliases_by_ticker: Mapping[str, tuple[AliasIdentityInterval, ...]],
) -> tuple[pa.Table, dict[str, int]]:
    if source.session_date < identity.coverage_start_session:
        missing_status = "before_s7_5_coverage"
    elif source.session_date > identity.terminal_session:
        missing_status = "after_s7_5_cutoff"
    else:
        missing_status = "no_s7_5_alias"
    identities = {}
    if missing_status == "no_s7_5_alias":
        for ticker, matches in aliases_by_ticker.items():
            if len(matches) > 1:
                identities[ticker] = DailyIdentity("ambiguous_s7_5_alias")
            elif matches and not matches[0].backtest_identity_eligible:
                identities[ticker] = DailyIdentity("ineligible_s7_5_alias")
            elif matches:
                alias = matches[0]
                identities[ticker] = DailyIdentity(
                    "matched_s7_5_alias",
                    asset_id=alias.asset_id,
                    composite_figi=alias.canonical_composite_figi,
                    alias_segment_id=alias.alias_segment_id,
                    alias_version_id=alias.alias_resolution_version_id,
                    evidence_available_session=alias.identity_evidence_available_session,
                )
    return _materialize_rows(rows, source, identities, missing_status)


def _materialize_rows(
    rows: list[dict[str, object]],
    source: FlatDaySource,
    identities: Mapping[str, DailyIdentity],
    missing_status: str,
    *,
    daily: bool = False,
) -> tuple[pa.Table, dict[str, int]]:
    expected_ns = _session_midnight_ns(source.session_date)
    ticker_counts = Counter(row["ticker"] for row in rows)
    prepared: list[dict[str, object]] = []
    missing = DailyIdentity(missing_status)
    for raw in rows:
        ticker = raw["ticker"]
        source_key_unique = ticker is not None and ticker_counts[ticker] == 1
        market_valid, market_flags = _market_value_quality(raw)
        window_start = raw["window_start"]
        if window_start is None:
            observed_date = None
            observed_time = None
            timestamp_status = "missing_timestamp"
            timestamp_valid = False
        else:
            observed_date, observed_time = _decode_timestamp(window_start)
            timestamp_valid = window_start == expected_ns
            timestamp_status = (
                "canonical_midnight_et"
                if timestamp_valid
                else "noncanonical_provider_timestamp"
            )

        match = identities.get(ticker, missing)
        parse_flags = raw.get("parse_flags", ())
        prepared.append(
            {
                "source_record_id": (
                    f"{source.session_date.isoformat()}:{source.source_artifact.sha256}:"
                    f"{raw['source_row_ordinal']}"
                ),
                "source_row_ordinal": raw["source_row_ordinal"],
                "session_date": source.session_date,
                "ticker_at_source": ticker,
                "source_window_start_ns": window_start,
                "bar_start_utc": window_start if window_start is not None else None,
                "observed_session_date_et": observed_date,
                "observed_start_time_et": observed_time,
                "timestamp_status": timestamp_status,
                "open": raw["open"],
                "high": raw["high"],
                "low": raw["low"],
                "close": raw["close"],
                "volume": raw["volume"],
                "transactions": raw["transactions"],
                "market_values_valid": market_valid and not parse_flags,
                "source_ticker_key_unique": source_key_unique,
                "identity_link_status": match.status,
                "asset_id": match.asset_id,
                "canonical_composite_figi": match.composite_figi,
                "alias_segment_id": match.alias_segment_id,
                "alias_resolution_version_id": match.alias_version_id,
                "identity_evidence_available_session": match.evidence_available_session,
                "research_identity_eligible": match.asset_id is not None,
                "asset_session_key_unique": None,
                "s11_research_bar_eligible": False,
                "row_disposition": "identity_unresolved",
                "qa_flags": [*market_flags, *parse_flags],
                "source_capture_at_utc": source.completed_at_utc,
                "source_archive_available_session": source.source_available_session,
                "_timestamp_valid": timestamp_valid,
            }
        )
        if daily:
            prepared[-1].update(
                identity_available_session=match.available_session,
                external_figi_attempt_id=match.external_figi_attempt_id,
                active_cs_membership=match.active_common_stock,
            )

    asset_counts = Counter(
        row["asset_id"] for row in prepared if row["asset_id"] is not None
    )
    for row in prepared:
        asset_id = row["asset_id"]
        asset_unique = None if asset_id is None else asset_counts[asset_id] == 1
        row["asset_session_key_unique"] = asset_unique
        source_quality = bool(
            row["_timestamp_valid"]
            and row["market_values_valid"]
            and row["source_ticker_key_unique"]
        )
        eligible = bool(
            source_quality and row["research_identity_eligible"] and asset_unique is True
        )
        row["s11_research_bar_eligible"] = eligible
        flags = row["qa_flags"]
        if not row["_timestamp_valid"]:
            flags.append("noncanonical_timestamp")
        if not row["source_ticker_key_unique"]:
            flags.append("duplicate_source_ticker")
        identity_status = row["identity_link_status"]
        identity_collision = identity_status in ("ambiguous_s7_5_alias", "s7_5_registry_collision")
        if identity_collision:
            flags.append("ambiguous_identity")
        elif not row["research_identity_eligible"]:
            flags.append("unresolved_identity")
        if asset_unique is False:
            flags.append("same_session_asset_collision")
        if not source_quality:
            row["row_disposition"] = "source_quality_quarantine"
        elif identity_collision or asset_unique is False:
            row["row_disposition"] = "identity_collision"
        elif not row["research_identity_eligible"]:
            row["row_disposition"] = "identity_unresolved"
        else:
            row["row_disposition"] = "research_bar"
        del row["_timestamp_valid"]

    contract = PROVIDER_DAY_FLAT_DAILY_CONTRACT if daily else PROVIDER_DAY_FLAT_CONTRACT
    table = pa.Table.from_pylist(prepared, schema=contract.arrow_schema)
    summary = _partition_summary(table, daily=daily)
    if daily:
        summary["source_row_count"] = len(rows)
    return table, summary


def _market_value_quality(row: Mapping[str, object]) -> tuple[bool, tuple[str, ...]]:
    flags: list[str] = []
    ticker = row["ticker"]
    prices = [row[name] for name in ("open", "high", "low", "close")]
    volume = row["volume"]
    transactions = row["transactions"]
    if (
        ticker is None
        or row["window_start"] is None
        or any(value is None for value in prices)
        or volume is None
        or transactions is None
    ):
        flags.append("missing_required_value")
    numeric = [value for value in (*prices, volume) if value is not None]
    if any(not math.isfinite(float(value)) for value in numeric):
        flags.append("nonfinite_value")
    if any(value is not None and float(value) <= 0 for value in prices):
        flags.append("nonpositive_price")
    if volume is not None and float(volume) < 0:
        flags.append("negative_volume")
    if transactions is not None and int(transactions) < 0:
        flags.append("negative_transactions")
    if all(value is not None and math.isfinite(float(value)) for value in prices):
        open_value, high, low, close = (float(value) for value in prices)
        if high < max(open_value, close, low) or low > min(open_value, close, high):
            flags.append("ohlc_invariant_failure")
    else:
        flags.append("ohlc_invariant_failure")
    if ticker is not None and (not ticker or ticker != ticker.strip()):
        flags.append("invalid_ticker")
    return not flags, tuple(flags)


def _decode_timestamp(value: int) -> tuple[date, str]:
    seconds, remainder_ns = divmod(value, 1_000_000_000)
    instant = datetime.fromtimestamp(seconds, UTC) + timedelta(
        microseconds=remainder_ns // 1_000
    )
    local = instant.astimezone(_NEW_YORK)
    return local.date(), local.strftime("%H:%M:%S")


def _session_midnight_ns(value: date) -> int:
    instant = datetime(value.year, value.month, value.day, tzinfo=_NEW_YORK)
    return int(instant.timestamp()) * 1_000_000_000


def _partition_summary(table: pa.Table, *, daily: bool = False) -> dict[str, int]:
    rows = table.to_pylist()
    asset_collisions = sum(row["asset_session_key_unique"] is False for row in rows)
    collision_groups = len(
        {
            row["asset_id"]
            for row in rows
            if row["asset_id"] is not None and row["asset_session_key_unique"] is False
        }
    )
    summary = {
        "ambiguous_identity_rows": sum(
            row["identity_link_status"] == "ambiguous_s7_5_alias" for row in rows
        ),
        "asset_collision_group_count": collision_groups,
        "duplicate_source_record_id_rows": len(rows)
        - len({row["source_record_id"] for row in rows}),
        "duplicate_source_ticker_rows": sum(
            not row["source_ticker_key_unique"] for row in rows
        ),
        "eligible_asset_collision_rows": sum(
            row["s11_research_bar_eligible"]
            and row["asset_session_key_unique"] is not True
            for row in rows
        ),
        "eligible_missing_identity_rows": sum(
            row["s11_research_bar_eligible"]
            and not _complete_identity(row, daily=daily)
            for row in rows
        ),
        "eligible_source_quality_failure_rows": sum(
            row["s11_research_bar_eligible"]
            and (
                row["timestamp_status"] != "canonical_midnight_et"
                or not row["market_values_valid"]
                or not row["source_ticker_key_unique"]
            )
            for row in rows
        ),
        "exact_identity_rows": sum(row["research_identity_eligible"] for row in rows),
        "invalid_market_value_rows": sum(not row["market_values_valid"] for row in rows),
        "noncanonical_timestamp_rows": sum(
            row["timestamp_status"] != "canonical_midnight_et" for row in rows
        ),
        "raw_asset_collision_rows": asset_collisions,
        "research_bar_rows": sum(row["s11_research_bar_eligible"] for row in rows),
        "source_row_count": len(rows),
        "unresolved_identity_rows": sum(
            not row["research_identity_eligible"] for row in rows
        ),
    }
    if daily:
        summary.update(
            active_cs_source_bar_rows=sum(row["active_cs_membership"] for row in rows),
            active_cs_research_bar_rows=sum(
                row["active_cs_membership"] and row["s11_research_bar_eligible"] for row in rows
            ),
            external_figi_identity_rows=sum(
                row["external_figi_attempt_id"] is not None for row in rows
            ),
        )
    return summary


def _complete_identity(row: Mapping[str, object], *, daily: bool) -> bool:
    if not daily:
        return all(row[field] is not None for field in _IDENTITY_FIELDS)
    if any(
        row[field] is None
        for field in ("asset_id", "canonical_composite_figi", "identity_available_session")
    ):
        return False
    if row["identity_link_status"] == "matched_external_figi":
        return (
            row["external_figi_attempt_id"] is not None
            and row["alias_segment_id"] is None
            and row["alias_resolution_version_id"] is None
        )
    return (
        row["identity_link_status"] == "matched_s7_5_daily"
        and row["external_figi_attempt_id"] is None
        and row["alias_segment_id"] is not None
        and row["alias_resolution_version_id"] is not None
    )


def _release_summary(
    inventory: FlatDaySourceInventory,
    partitions: Iterable[S11DayPartition],
) -> dict[str, object]:
    values = tuple(partitions)
    return _summarize_partitions(
        values,
        dates=(inventory.sources[0].session_date, inventory.sources[-1].session_date),
        compressed_source_bytes=inventory.compressed_bytes,
        missing_partition_count=len(inventory.missing_sessions) + abs(
            len(inventory.sources) - len(values)
        ),
    )


def _summarize_partitions(
    values: tuple[S11DayPartition, ...],
    *,
    dates: tuple[date, date],
    compressed_source_bytes: int,
    missing_partition_count: int = 0,
) -> dict[str, object]:
    metrics = Counter()
    for partition in values:
        metrics.update(partition.summary)
    source_rows = int(metrics["source_row_count"])
    output_rows = sum(item.row_count for item in values)
    metrics["output_source_row_count_mismatch"] = abs(source_rows - output_rows)
    metrics["missing_session_partition_rows"] = missing_partition_count
    checks: dict[str, object] = {}
    for rule in PROVIDER_DAY_FLAT_CONTRACT.qa_rules:
        numerator = int(metrics[rule.check_id])
        denominator = source_rows
        rate = numerator / denominator if denominator else None
        status = rule.expected_status(numerator=numerator, rate=rate)
        checks[rule.check_id] = {
            "denominator": denominator,
            "numerator": numerator,
            "rate": rate,
            "severity": rule.severity.value,
            "status": status.value,
            "threshold": rule.threshold_expression,
        }
    warning_count = sum(item["status"] == "warning" for item in checks.values())
    failed_count = sum(item["status"] == "failed" for item in checks.values())
    return {
        "checks": checks,
        "compressed_source_bytes": compressed_source_bytes,
        "date_max": dates[1].isoformat(),
        "date_min": dates[0].isoformat(),
        "failed_check_count": failed_count,
        "identity_coverage_rate": (
            int(metrics["exact_identity_rows"]) / source_rows if source_rows else None
        ),
        "metrics": dict(sorted(metrics.items())),
        "partition_count": len(values),
        "source_row_count": source_rows,
        "status": "failed" if failed_count else ("warning" if warning_count else "passed"),
        "warning_check_count": warning_count,
    }


def _require_no_failed_checks(summary: Mapping[str, object]) -> None:
    if summary.get("failed_check_count") != 0:
        raise S11DayBarError("S11 critical QA failed; release was not published")


def _partition_id(source: FlatDaySource, identity_slice_digest: str) -> str:
    return stable_digest(
        {
            "algorithm_digest": S11_DAY_BAR_ALGORITHM_DIGEST,
            "contract_id": PROVIDER_DAY_FLAT_CONTRACT.contract_id,
            "identity_slice_digest": identity_slice_digest,
            "manifest_artifact": source.manifest_artifact.to_dict(),
            "session_date": source.session_date.isoformat(),
            "source_artifact": source.source_artifact.to_dict(),
        }
    )


def _partition_relative(session: date, partition_id: str) -> str:
    return (
        f"{_DATA_ROOT}/session_date={session.isoformat()}/"
        f"partition_id={partition_id}/bars.parquet"
    )


def _write_partition(
    root: Path,
    relative: str,
    table: pa.Table,
    *,
    source: FlatDaySource,
    partition_id: str,
    identity_slice_digest: str,
    summary: Mapping[str, int],
) -> S11DayPartition:
    metadata_document = {
        "algorithm_digest": S11_DAY_BAR_ALGORITHM_DIGEST,
        "artifact_type": "s11_provider_day_flat_partition",
        "contract_id": PROVIDER_DAY_FLAT_CONTRACT.contract_id,
        "identity_slice_digest": identity_slice_digest,
        "partition_id": partition_id,
        "session_date": source.session_date.isoformat(),
        "source_artifact": source.source_artifact.to_dict(),
        "source_manifest_artifact": source.manifest_artifact.to_dict(),
        "summary": dict(summary),
    }
    schema = PROVIDER_DAY_FLAT_CONTRACT.arrow_schema.with_metadata(
        {b"ame_s11_partition": _canonical_json(metadata_document, newline=False)}
    )
    output_table = table.cast(PROVIDER_DAY_FLAT_CONTRACT.arrow_schema).replace_schema_metadata(
        schema.metadata
    )
    sink = pa.BufferOutputStream()
    pq.write_table(
        output_table,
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
    partition = _read_partition(
        root,
        pin,
        source=source,
        partition_id=partition_id,
        identity_slice_digest=identity_slice_digest,
    )
    if partition.summary != summary or partition.row_count != table.num_rows:
        raise S11DayBarError("new S11 partition failed its structural self-check")
    return replace(partition, reused=False)


def _read_partition(
    root: Path,
    pin: ArtifactPin,
    *,
    source: FlatDaySource,
    partition_id: str,
    identity_slice_digest: str,
) -> S11DayPartition:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise S11DayBarError(f"S11 partition is missing or unsafe: {pin.path}")
    if path.stat().st_size != pin.bytes or sha256_file(path) != pin.sha256:
        raise S11DayBarError(f"S11 partition differs from pin: {pin.path}")
    try:
        parquet = pq.ParquetFile(path)
        schema = parquet.schema_arrow
        if not schema.remove_metadata().equals(PROVIDER_DAY_FLAT_CONTRACT.arrow_schema):
            raise S11DayBarError("S11 partition schema differs from its contract")
        metadata = schema.metadata or {}
        raw_metadata = metadata.get(b"ame_s11_partition")
        if raw_metadata is None:
            raise S11DayBarError("S11 partition metadata is missing")
        document = _strict_json(raw_metadata, label="S11 partition metadata")
    except S11DayBarError:
        raise
    except (OSError, pa.ArrowException) as exc:
        raise S11DayBarError("cannot read S11 partition metadata") from exc
    if not isinstance(document, dict):
        raise S11DayBarError("S11 partition metadata root must be an object")
    expected_keys = {
        "algorithm_digest",
        "artifact_type",
        "contract_id",
        "identity_slice_digest",
        "partition_id",
        "session_date",
        "source_artifact",
        "source_manifest_artifact",
        "summary",
    }
    if set(document) != expected_keys:
        raise S11DayBarError("S11 partition metadata fields differ")
    if (
        document["algorithm_digest"] != S11_DAY_BAR_ALGORITHM_DIGEST
        or document["artifact_type"] != "s11_provider_day_flat_partition"
        or document["contract_id"] != PROVIDER_DAY_FLAT_CONTRACT.contract_id
        or document["identity_slice_digest"] != identity_slice_digest
        or document["partition_id"] != partition_id
        or document["session_date"] != source.session_date.isoformat()
        or _artifact(document["source_artifact"]) != source.source_artifact
        or _artifact(document["source_manifest_artifact"]) != source.manifest_artifact
    ):
        raise S11DayBarError("S11 partition metadata does not reproduce")
    summary_document = _mapping(document["summary"], "S11 partition summary")
    summary = {
        key: _nonnegative_int(value, f"partition summary {key}")
        for key, value in summary_document.items()
    }
    row_count = int(parquet.metadata.num_rows)
    if summary.get("source_row_count") != row_count:
        raise S11DayBarError("S11 partition metadata row count differs")
    return S11DayPartition(
        session_date=source.session_date,
        partition_id=partition_id,
        identity_slice_digest=identity_slice_digest,
        artifact=pin,
        row_count=row_count,
        summary=summary,
        reused=True,
    )


def _read_partition_table(root: Path, pin: ArtifactPin) -> pa.Table:
    path = safe_relative_path(root, pin.path)
    table = pq.ParquetFile(path).read()
    return table.replace_schema_metadata(None).cast(PROVIDER_DAY_FLAT_CONTRACT.arrow_schema)


def _input_set_id(
    inventory: FlatDaySourceInventory,
    identity: S75IdentitySnapshot,
) -> str:
    return stable_digest(
        {
            "algorithm_digest": S11_DAY_BAR_ALGORITHM_DIGEST,
            "contract_id": PROVIDER_DAY_FLAT_CONTRACT.contract_id,
            "identity_input": identity.to_dict(),
            "source_inventory_id": inventory.inventory_id,
        }
    )


def _inventory_manifest_paths(document: Mapping[str, object]) -> tuple[str, ...]:
    sources = _array(document.get("sources"), "source inventory sources")
    return tuple(
        str(_mapping(item, "source inventory item")["manifest_artifact"]["path"])
        for item in sources
    )


def _load_identity_snapshot(
    root: Path,
    marker_artifact: ArtifactPin | None = None,
) -> S75IdentitySnapshot:
    try:
        return load_s75_identity_snapshot(root, marker_artifact=marker_artifact)
    except S75IdentitySnapshotError as exc:
        raise S11DayBarError(f"S7.5 identity input is invalid: {exc}") from exc


def _write_current_marker(root: Path, result: S11DayBarBuildResult) -> ArtifactPin:
    logical = {
        "artifact_type": "s11_provider_day_flat_completion",
        "build_id": result.build_id,
        "input_set_id": result.input_set_id,
        "release_artifact": result.release_artifact.to_dict(),
        "release_id": result.release_id,
        "rule_version": S11_DAY_BAR_RULE_VERSION,
        "s12_started": False,
        "state": "factor_ready_for_s12",
        "summary": dict(result.summary),
    }
    document = {**logical, "marker_id": stable_digest(logical)}
    path = safe_relative_path(root, S11_DAY_BAR_CURRENT_MARKER_PATH)
    if path.is_symlink():
        raise S11DayBarError("refusing S11 current marker symlink")
    write_json_atomic(path, document)
    return _pin_file(root, S11_DAY_BAR_CURRENT_MARKER_PATH, label="S11 marker")


def _current_release_header(root: Path) -> Mapping[str, object] | None:
    path = safe_relative_path(root, S11_DAY_BAR_CURRENT_MARKER_PATH)
    if not path.exists():
        return None
    marker = _read_exact_json(
        root,
        _pin_file(root, S11_DAY_BAR_CURRENT_MARKER_PATH, label="S11 marker"),
        label="S11 completion marker",
    )
    if not isinstance(marker.get("input_set_id"), str):
        raise S11DayBarError("existing S11 marker has no input-set ID")
    return marker


def _write_immutable_json(root: Path, relative: str, document: object) -> ArtifactPin:
    output = write_bytes_immutable(
        root,
        safe_relative_path(root, relative),
        _canonical_json(document),
    )
    return _artifact(output)


def _pin_file(root: Path, relative: str, *, label: str = "artifact") -> ArtifactPin:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise S11DayBarError(f"{label} is missing or unsafe: {relative}")
    size = path.stat().st_size
    if size <= 0:
        raise S11DayBarError(f"{label} is empty: {relative}")
    return ArtifactPin(relative, sha256_file(path), size)


def _read_exact_json(
    root: Path,
    pin: ArtifactPin,
    *,
    label: str,
    canonical: bool = False,
) -> dict[str, object]:
    path = safe_relative_path(root, pin.path)
    if not path.is_file() or path.is_symlink():
        raise S11DayBarError(f"{label} is missing or unsafe")
    content = path.read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise S11DayBarError(f"{label} differs from pin")
    value = _strict_json(content, label=label)
    if not isinstance(value, dict):
        raise S11DayBarError(f"{label} root must be an object")
    if canonical and content != _canonical_json(value):
        raise S11DayBarError(f"{label} is not canonical JSON")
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
                raise S11DayBarError(f"{label} repeats JSON key {key!r}")
            result[key] = value
        return result

    def constant(value: str) -> object:
        raise S11DayBarError(f"{label} contains non-finite JSON number {value}")

    try:
        return json.loads(content, object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise S11DayBarError(f"{label} is not strict JSON") from exc


def _artifact(value: object) -> ArtifactPin:
    document = _mapping(value, "artifact pin")
    if set(document) != {"bytes", "path", "sha256"}:
        raise S11DayBarError("artifact pin fields differ")
    path = _nonempty_text(document["path"], "artifact path")
    return ArtifactPin(
        path=path,
        sha256=_sha256(document["sha256"], "artifact SHA-256"),
        bytes=_positive_int(document["bytes"], "artifact bytes"),
    )


def _mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise S11DayBarError(f"{label} must be an object")
    return value


def _array(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise S11DayBarError(f"{label} must be an array")
    return value


def _iso_date(value: object, label: str) -> date:
    if not isinstance(value, str):
        raise S11DayBarError(f"{label} must be an ISO date")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise S11DayBarError(f"{label} must be an ISO date") from exc
    if parsed.isoformat() != value:
        raise S11DayBarError(f"{label} is noncanonical")
    return parsed


def _utc_datetime(value: object, label: str) -> datetime:
    if not isinstance(value, str):
        raise S11DayBarError(f"{label} must be an ISO datetime")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise S11DayBarError(f"{label} must be an ISO datetime") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise S11DayBarError(f"{label} must be timezone-aware")
    return parsed.astimezone(UTC)


def _nonempty_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise S11DayBarError(f"{label} must be nonempty trimmed text")
    return value


def _sha256(value: object, label: str) -> str:
    text = _nonempty_text(value, label)
    if len(text) != 64 or any(char not in "0123456789abcdef" for char in text):
        raise S11DayBarError(f"{label} must be lowercase SHA-256")
    return text


def _nonnegative_int(value: object, label: str) -> int:
    if type(value) is not int or value < 0:
        raise S11DayBarError(f"{label} must be a nonnegative native integer")
    return value


def _positive_int(value: object, label: str) -> int:
    result = _nonnegative_int(value, label)
    if result == 0:
        raise S11DayBarError(f"{label} must be positive")
    return result


def _optional_source_text(value: str | None) -> str | None:
    return value


def _optional_float_literal(value: str | None) -> float | None:
    if value is None or value in {"", "null"}:
        return None
    return float(value)


def _optional_int_literal(value: str | None) -> int | None:
    if value is None or value in {"", "null"}:
        return None
    return int(value)


__all__ = [
    "S11_DAY_BAR_ALGORITHM_DIGEST",
    "S11_DAY_BAR_CURRENT_MARKER_PATH",
    "FlatDaySource",
    "FlatDaySourceInventory",
    "S11DayBarBuildResult",
    "S11DayBarError",
    "build_s11_day_bars",
    "load_flat_day_source_inventory",
    "verify_s11_day_bars",
]
