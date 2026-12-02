"""Exact same-session S7.5 identity for Silver listing and corporate-action events."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from ame_stocks_api.artifacts import safe_relative_path, stable_digest
from ame_stocks_api.downloads import market_session_dates
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75_CURRENT_MARKER_PATH
from ame_stocks_api.silver.s75_daily_identity import (
    DailyIdentityBinding,
    DailyIdentitySnapshot,
    load_daily_identity_snapshot,
)


@dataclass(frozen=True, slots=True)
class EventIdentityLink:
    asset_id: str
    canonical_composite_figi: str
    share_class_id: str | None
    canonical_share_class_figi: str | None
    issuer_id: str | None
    alias_segment_id: str
    alias_resolution_version_id: str
    identity_evidence_available_session: date
    identity_available_session: date


@dataclass(frozen=True, slots=True)
class EventDayBindings:
    marker_artifact: ArtifactPin
    completion_available_session: date
    slice_set_digest: str
    _status_by_date: Mapping[date, str]
    _matches: Mapping[tuple[date, str], tuple[str, EventIdentityLink | None]]

    def bind(self, session: date, ticker: str) -> tuple[str, EventIdentityLink | None]:
        return self._matches.get((session, ticker), (self._status_by_date[session], None))

    def to_dict(self) -> dict[str, object]:
        return {
            "marker_artifact": self.marker_artifact.to_dict(),
            "completion_available_session": self.completion_available_session.isoformat(),
            "slice_set_digest": self.slice_set_digest,
            "event_dates": [day.isoformat() for day in self._status_by_date],
        }

    @property
    def availability_floor(self) -> date:
        return max(
            self.completion_available_session,
            max(
                (link.identity_available_session for _, link in self._matches.values() if link),
                default=self.completion_available_session,
            ),
        )


def load_event_day_bindings(
    root: Path,
    requests: Iterable[tuple[date, str]],
    *,
    marker_artifact: ArtifactPin | None = None,
    snapshot: DailyIdentitySnapshot | None = None,
) -> EventDayBindings:
    if snapshot is None:
        snapshot = load_daily_identity_snapshot(root, marker_artifact)
    by_date = defaultdict(set)
    for session, ticker in requests:
        by_date[session].add(ticker)
    statuses, bindings, digest = _plan_days(snapshot, by_date)
    matches = {}
    for session, binding in bindings.items():
        for ticker, link in binding.resolve(root, by_date[session]).items():
            status = link.status
            native = None
            if status == "matched_s7_5_daily":
                native = EventIdentityLink(
                    link.asset_id,
                    link.composite_figi,
                    link.share_class_id,
                    link.share_class_figi,
                    link.issuer_id,
                    link.alias_segment_id,
                    link.alias_version_id,
                    link.evidence_available_session,
                    link.available_session,
                )
            elif status == "matched_external_figi":
                status = "external_figi_without_native_alias"
            matches[session, ticker] = status, native
    return EventDayBindings(
        snapshot.marker,
        snapshot.completion_available_session,
        digest,
        statuses,
        matches,
    )


def _plan_days(
    snapshot: DailyIdentitySnapshot, dates: Iterable[date]
) -> tuple[dict[date, str], dict[date, DailyIdentityBinding], str]:
    first, last = min(snapshot.partitions), max(snapshot.partitions)
    valid_sessions = frozenset(market_session_dates(first, last))
    statuses = {}
    bindings = {}
    for session in sorted(set(dates)):
        if session < first:
            statuses[session] = "before_s7_5_coverage"
        elif session > last:
            statuses[session] = "after_s7_5_cutoff"
        elif session not in valid_sessions:
            statuses[session] = "non_xnys_event_date"
        else:
            binding = snapshot.bind(session)
            statuses[session] = binding.missing_status
            bindings[session] = binding
    digest = stable_digest(
        {
            session.isoformat(): bindings[session].digest if session in bindings else status
            for session, status in statuses.items()
        }
    )
    return statuses, bindings, digest


def current_event_slices(
    root: Path, previous_identity: Mapping[str, object]
) -> tuple[DailyIdentitySnapshot, bool]:
    """Compare only pins for dates where the already-frozen sources have events."""

    snapshot = load_daily_identity_snapshot(root)
    dates = (date.fromisoformat(value) for value in previous_identity["event_dates"])
    _, _, digest = _plan_days(snapshot, dates)
    return snapshot, digest == previous_identity["slice_set_digest"]


def manifest_paths(root: Path, dataset: str) -> tuple[str, ...]:
    directory = safe_relative_path(root, f"manifests/massive/{dataset}")
    return tuple(sorted(path.relative_to(root).as_posix() for path in directory.glob("*.json")))


def _matches_pin(root: Path, relative: str, pin: ArtifactPin) -> bool:
    file = safe_relative_path(root, relative)
    if not file.is_file() or file.is_symlink():
        return False
    content = file.read_bytes()
    return len(content) == pin.bytes and hashlib.sha256(content).hexdigest() == pin.sha256


def unchanged_identity_marker(root: Path, pin: ArtifactPin) -> bool:
    return _matches_pin(root, S75_CURRENT_MARKER_PATH, pin)


def unchanged_event_sources(root: Path, source_sets: Mapping[str, tuple[ArtifactPin, ...]]) -> bool:
    """Only compare Bronze manifests. Explicit replay still checks every source page."""
    return all(
        manifest_paths(root, dataset) == tuple(pin.path for pin in pins)
        and all(_matches_pin(root, pin.path, pin) for pin in pins)
        for dataset, pins in source_sets.items()
    )
