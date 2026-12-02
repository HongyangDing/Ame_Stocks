"""Date-local identity reader for market data bound to a verified S7.5 release."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Set
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ame_stocks_api.artifacts import safe_relative_path, stable_digest
from ame_stocks_api.silver.external_figi_resolution import (
    ExternalFigiResolutionAttempt,
    _is_missing_figi_active_cs,
)
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_i3_contract import I3_V2_CONTRACTS
from ame_stocks_api.silver.incremental_i3_production_contract import I3ProductionPartitionPin
from ame_stocks_api.silver.incremental_s75_completion_runtime import (
    S75_CURRENT_MARKER_PATH,
    S75CompletionRuntimeError,
    s75_immutable_marker_path,
    verify_s75_completion,
)

_MEMBERSHIP_COLUMNS = (
    "session_date",
    "ticker",
    "type_code",
    "active_on_date",
    "backtest_identity_eligible",
    "composite_registry_collision",
    "asset_id",
    "canonical_composite_figi",
    "canonical_share_class_figi",
    "share_class_id",
    "issuer_id",
    "alias_segment_id",
    "alias_resolution_version_id",
    "asset_master_version_id",
    "identity_evidence_available_session",
    "row_available_session",
    "observed_composite_figi",
    "observed_share_class_figi",
    "observed_cik_normalized",
    "primary_exchange_mic",
    "selected_source_record_id",
)


@dataclass(frozen=True, slots=True)
class DailyIdentity:
    status: str
    asset_id: str | None = None
    composite_figi: str | None = None
    alias_segment_id: str | None = None
    alias_version_id: str | None = None
    evidence_available_session: date | None = None
    available_session: date | None = None
    external_figi_attempt_id: str | None = None
    active_common_stock: bool = False
    share_class_id: str | None = None
    share_class_figi: str | None = None
    issuer_id: str | None = None


@dataclass(frozen=True, slots=True)
class DailyIdentityBinding:
    session: date
    partition: I3ProductionPartitionPin | None
    missing_status: str
    external_available_session: date | None = None
    attempts: tuple[tuple[str, ExternalFigiResolutionAttempt], ...] = ()

    @property
    def digest(self) -> str:
        return stable_digest(
            {
                "session": self.session.isoformat(),
                "partition": self.partition.to_dict() if self.partition else None,
                "missing_status": self.missing_status,
                "external_attempt_ids": [attempt_id for attempt_id, _ in self.attempts],
                "external_available_session": (
                    self.external_available_session.isoformat()
                    if self.external_available_session
                    else None
                ),
            }
        )

    def resolve(self, root: Path, tickers: Set[str]) -> dict[str, DailyIdentity]:
        if self.partition is None:
            return {}
        table = _read_memberships(root, self.partition)
        expected = pc.is_in(table["ticker"], value_set=pa.array(sorted(tickers), type=pa.string()))
        attempts = {
            (attempt.ticker, attempt.primary_exchange_mic, attempt.observed_cik_normalized): (
                attempt_id,
                attempt,
            )
            for attempt_id, attempt in self.attempts
        }
        matches: dict[str, DailyIdentity] = {}
        for row in table.filter(expected).to_pylist():
            ticker = row["ticker"]
            if ticker in matches:
                raise S75CompletionRuntimeError(f"duplicate daily membership for {ticker}")
            key = (ticker, row["primary_exchange_mic"], row["observed_cik_normalized"])
            matches[ticker] = self._resolve_row(row, attempts.get(key))
        return matches

    def _resolve_row(
        self,
        row: Mapping[str, object],
        external: tuple[str, ExternalFigiResolutionAttempt] | None,
    ) -> DailyIdentity:
        active_cs = row["active_on_date"] is True and row["type_code"] == "CS"
        if row["composite_registry_collision"] is True:
            return DailyIdentity("s7_5_registry_collision", active_common_stock=active_cs)
        if row["backtest_identity_eligible"] is True:
            fields = (
                "asset_id",
                "canonical_composite_figi",
                "alias_segment_id",
                "alias_resolution_version_id",
                "asset_master_version_id",
            )
            if any(not isinstance(row[name], str) or not row[name] for name in fields):
                raise S75CompletionRuntimeError("eligible daily membership lacks identity linkage")
            evidence = _date(row["identity_evidence_available_session"])
            return DailyIdentity(
                "matched_s7_5_daily",
                asset_id=row["asset_id"],
                composite_figi=row["canonical_composite_figi"],
                alias_segment_id=row["alias_segment_id"],
                alias_version_id=row["alias_resolution_version_id"],
                evidence_available_session=evidence,
                available_session=self._available(row, evidence),
                active_common_stock=active_cs,
                share_class_id=row["share_class_id"],
                share_class_figi=row["canonical_share_class_figi"],
                issuer_id=row["issuer_id"],
            )
        if external and _is_missing_figi_active_cs(row):
            attempt_id, attempt = external
            if self.session > attempt.source_session or (
                self.session == attempt.source_session
                and self.partition.artifact == attempt.source_partition
                and row["selected_source_record_id"] == attempt.source_record_id
            ):
                evidence = attempt.evidence_available_session
                return DailyIdentity(
                    "matched_external_figi",
                    asset_id=attempt.canonical_asset_id,
                    composite_figi=attempt.canonical_composite_figi,
                    evidence_available_session=evidence,
                    available_session=self._available(
                        row, evidence, _date(self.external_available_session)
                    ),
                    external_figi_attempt_id=attempt_id,
                    active_common_stock=active_cs,
                )
        return DailyIdentity("ineligible_s7_5_membership", active_common_stock=active_cs)

    def _available(self, row: Mapping[str, object], *dates: date) -> date:
        return max(
            *dates,
            _date(row["row_available_session"]),
            self.partition.availability_session,
        )


@dataclass(frozen=True, slots=True)
class DailyIdentitySnapshot:
    marker: ArtifactPin
    completion_available_session: date
    partitions: Mapping[date, I3ProductionPartitionPin]
    external_available_session: date | None = None
    attempts: tuple[tuple[str, ExternalFigiResolutionAttempt], ...] = ()

    def bind(self, session: date) -> DailyIdentityBinding:
        partition = self.partitions.get(session)
        if partition is None:
            if session < min(self.partitions):
                return DailyIdentityBinding(session, None, "before_s7_5_coverage")
            if session > max(self.partitions):
                return DailyIdentityBinding(session, None, "after_s7_5_cutoff")
            raise S75CompletionRuntimeError(f"missing daily S7.5 partition for {session}")
        attempts = tuple(item for item in self.attempts if item[1].source_session <= session)
        return DailyIdentityBinding(
            session,
            partition,
            "no_s7_5_membership",
            self.external_available_session if attempts else None,
            attempts,
        )


def load_daily_identity_snapshot(
    root: Path, marker: ArtifactPin | None = None
) -> DailyIdentitySnapshot:
    current = marker is None
    if current:
        relative = S75_CURRENT_MARKER_PATH
        content = safe_relative_path(root, relative).read_bytes()
        marker = ArtifactPin(relative, hashlib.sha256(content).hexdigest(), len(content))
    verified = verify_s75_completion(root, marker)
    if current:
        relative = s75_immutable_marker_path(
            verified.summary.terminal_session, json.loads(content)["marker_id"]
        )
        if safe_relative_path(root, relative).read_bytes() != content:
            raise S75CompletionRuntimeError("current and immutable S7.5 markers differ")
        marker = replace(marker, path=relative)
    if not verified.universe_index or not verified.universe_index.partitions:
        raise S75CompletionRuntimeError("S7.5 completion has no daily universe index")
    overlay = verified.external_figi_resolution
    return DailyIdentitySnapshot(
        marker=marker,
        completion_available_session=verified.config.completion_available_session,
        partitions={part.session_date: part for part in verified.universe_index.partitions},
        external_available_session=overlay.release_available_session if overlay else None,
        attempts=tuple(
            (attempt.attempt_id, attempt)
            for attempt in (overlay.attempts if overlay else ())
            if attempt.canonical_asset_id is not None
        ),
    )


def _read_memberships(root: Path, partition: I3ProductionPartitionPin) -> pa.Table:
    pin = partition.artifact
    content = safe_relative_path(root, pin.path).read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise S75CompletionRuntimeError("daily S7.5 partition differs from its pin")
    parquet = pq.ParquetFile(pa.BufferReader(content))
    schema = I3_V2_CONTRACTS["universe_daily"].arrow_schema
    if parquet.metadata.num_rows != partition.row_count or not parquet.schema_arrow.equals(schema):
        raise S75CompletionRuntimeError("daily S7.5 partition schema or row count differs")
    table = parquet.read(columns=_MEMBERSHIP_COLUMNS)
    if pc.unique(table["session_date"]).to_pylist() != [partition.session_date]:
        raise S75CompletionRuntimeError("daily S7.5 partition contains another session")
    return table


def _date(value: object) -> date:
    if type(value) is not date:
        raise S75CompletionRuntimeError("daily identity availability must be a date")
    return value
