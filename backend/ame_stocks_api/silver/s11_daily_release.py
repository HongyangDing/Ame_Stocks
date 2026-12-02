"""S11 day-bound releases and incremental updates."""

from __future__ import annotations

import fcntl
import hashlib
import os
from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future, ProcessPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from multiprocessing import get_context
from pathlib import Path
from stat import S_ISREG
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
from ame_stocks_api.silver import s11_day_bars as legacy
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s11_day_bar_contract import PROVIDER_DAY_FLAT_DAILY_CONTRACT
from ame_stocks_api.silver.s11_day_bars import (
    FlatDaySource,
    S11DayBarBuildResult,
    S11DayBarError,
    S11DayPartition,
)
from ame_stocks_api.silver.s75_daily_identity import (
    DailyIdentityBinding,
    DailyIdentitySnapshot,
    load_daily_identity_snapshot,
)

_ROOT = "manifests/silver/s11/provider_day_flat_v2"
_DAY_ROOT = "silver/schema=v2/market/provider_day_flat"
_RULE = "s11_provider_day_flat_daily_v2"
_NEW_YORK = ZoneInfo("America/New_York")
CURRENT_MARKER_PATH = f"{_ROOT}/S11_DAY_BARS_COMPLETE.json"
_SCHEMA = PROVIDER_DAY_FLAT_DAILY_CONTRACT.arrow_schema
_CONTRACT = {
    "contract_id": PROVIDER_DAY_FLAT_DAILY_CONTRACT.contract_id,
    "schema_digest": PROVIDER_DAY_FLAT_DAILY_CONTRACT.schema_digest,
}


@dataclass(frozen=True, slots=True)
class _Day:
    source_manifest: ArtifactPin
    source_artifact: ArtifactPin
    source_available_session: date
    manifest_stamp: tuple[int, ...]
    source_stamp: tuple[int, ...]
    partition_stamp: tuple[int, ...]
    partition: S11DayPartition

    def to_dict(self) -> dict[str, object]:
        return {
            **self.partition.release_dict(),
            "source_manifest": self.source_manifest.to_dict(),
            "source_artifact": self.source_artifact.to_dict(),
            "source_available_session": self.source_available_session.isoformat(),
            "manifest_stamp": list(self.manifest_stamp),
            "source_stamp": list(self.source_stamp),
            "partition_stamp": list(self.partition_stamp),
            "summary": dict(self.partition.summary),
        }

    @classmethod
    def from_dict(cls, value: object) -> _Day:
        item = legacy._mapping(value, "S11 daily partition")
        session = legacy._iso_date(item["session_date"], "S11 daily partition session")
        row_count = legacy._positive_int(item["row_count"], "S11 daily output rows")
        summary = {
            name: legacy._nonnegative_int(count, name)
            for name, count in legacy._mapping(item["summary"], "S11 daily summary").items()
        }
        manifest = legacy._artifact(item["source_manifest"])
        source = legacy._artifact(item["source_artifact"])
        identity = legacy._sha256(item["identity_slice_digest"], "daily identity digest")
        partition_id = _partition_id(manifest, source, identity)
        pin = legacy._artifact(item["artifact"])
        if item["partition_id"] != partition_id or pin.path != _partition_path(
            session, partition_id
        ):
            raise S11DayBarError("S11 daily partition ID or path differs")
        return cls(
            manifest,
            source,
            legacy._iso_date(item["source_available_session"], "source availability"),
            _decode_stamp(item["manifest_stamp"]),
            _decode_stamp(item["source_stamp"]),
            _decode_stamp(item["partition_stamp"]),
            S11DayPartition(session, partition_id, identity, pin, row_count, summary, True),
        )


@dataclass(frozen=True, slots=True)
class _Release:
    release_id: str
    artifact: ArtifactPin
    identity_marker: ArtifactPin
    identity_available: date
    available: date
    days: tuple[_Day, ...]
    marker: ArtifactPin | None = None

    @property
    def identity_bounds(self) -> tuple[date | None, date | None]:
        return _identity_bounds(self.days)

    @property
    def input_set_id(self) -> str:
        return stable_digest(
            {
                "contract": _CONTRACT,
                "identity_marker": self.identity_marker.to_dict(),
                "partitions": [day.partition.partition_id for day in self.days],
                "rule": _RULE,
            }
        )

    def result(self, *, reused: bool) -> S11DayBarBuildResult:
        first, last = self.identity_bounds
        return S11DayBarBuildResult(
            self.input_set_id,
            self.release_id,
            self.release_id,
            self.artifact,
            self.marker,
            tuple(day.partition for day in self.days),
            _summary(self.days),
            reused,
            identity_ready_from=first,
            identity_ready_through=last,
            state=_readiness(self.days, first, last),
        )


def _decode_stamp(value: object) -> tuple[int, ...]:
    entries = legacy._array(value, "S11 file status")
    if len(entries) != 4 or any(type(item) is not int for item in entries):
        raise S11DayBarError("invalid S11 file status")
    return tuple(entries)


def _check_file(
    root: Path, pin: ArtifactPin, previous_stamp: tuple[int, ...] | None = None
) -> tuple[int, ...]:
    path = safe_relative_path(root, pin.path)
    stat = path.stat()
    if not S_ISREG(stat.st_mode) or stat.st_size != pin.bytes:
        raise S11DayBarError(f"S11 artifact differs from published pin: {pin.path}")
    stamp = _stamp(stat)
    if stamp != previous_stamp and sha256_file(path) != pin.sha256:
        raise S11DayBarError(f"S11 artifact differs from published pin: {pin.path}")
    return stamp


def _stamp(stat: os.stat_result) -> tuple[int, ...]:
    return stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns


def _partition_id(manifest: ArtifactPin, source: ArtifactPin, identity_digest: str) -> str:
    return stable_digest(
        {
            "manifest": manifest.to_dict(),
            "source": source.to_dict(),
            "identity": identity_digest,
            "contract": _CONTRACT,
            "rule": _RULE,
        }
    )


def _partition_path(session: date, partition_id: str) -> str:
    return f"{_DAY_ROOT}/session_date={session}/partition_id={partition_id}/bars.parquet"


def _release_path(release_id: str) -> str:
    return f"{_ROOT}/releases/release_id={release_id}/manifest.json"


def _summary(days: tuple[_Day, ...]) -> dict[str, object]:
    return legacy._summarize_partitions(
        tuple(day.partition for day in days),
        dates=(days[0].partition.session_date, days[-1].partition.session_date),
        compressed_source_bytes=sum(day.source_artifact.bytes for day in days),
    )


def _identity_bounds(days: tuple[_Day, ...]) -> tuple[date | None, date | None]:
    """Use the stored day bindings, including in releases written before readiness fields."""

    ready: list[date] = []
    for day in days:
        session = day.partition.session_date
        digest = day.partition.identity_slice_digest
        if digest not in (
            DailyIdentityBinding(session, None, "before_s7_5_coverage").digest,
            DailyIdentityBinding(session, None, "after_s7_5_cutoff").digest,
        ):
            ready.append(session)
    if not ready:
        return None, None
    if tuple(ready) != market_session_dates(ready[0], ready[-1]):
        raise S11DayBarError("S11 identity-ready coverage has an interior session gap")
    return ready[0], ready[-1]


def _readiness(days: tuple[_Day, ...], first: date | None, last: date | None) -> str:
    if first == days[0].partition.session_date and last == days[-1].partition.session_date:
        return "factor_ready_for_s12"
    return "identity_pending"


def _coverage_document(
    days: tuple[_Day, ...], first: date | None, last: date | None
) -> dict[str, object]:
    return {
        "raw_through": days[-1].partition.session_date.isoformat(),
        "identity_ready_from": first.isoformat() if first else None,
        "identity_ready_through": last.isoformat() if last else None,
    }


def _available_session(
    published_at: datetime, identity_available: date, days: tuple[_Day, ...]
) -> date:
    next_date = days[-1].partition.session_date + timedelta(days=1)
    next_midnight = datetime.combine(next_date, time.min, tzinfo=_NEW_YORK)
    return max(
        first_xnys_open_after(published_at)[0],
        identity_available,
        *(day.source_available_session for day in days),
        first_xnys_open_after(next_midnight)[0],
    )


def _read_v2(root: Path, pin: ArtifactPin, marker: ArtifactPin | None = None) -> _Release:
    document = legacy._read_exact_json(root, pin, label="S11 daily release", canonical=True)
    release_id = legacy._sha256(document["release_id"], "S11 daily release ID")
    if (
        stable_digest({k: v for k, v in document.items() if k != "release_id"}) != release_id
        or pin.path != _release_path(release_id)
        or document["rule_version"] != _RULE
        or document["contract"] != _CONTRACT
    ):
        raise S11DayBarError("S11 daily release ID, contract or format differs")
    days = tuple(_Day.from_dict(item) for item in document["partitions"])
    sessions = tuple(day.partition.session_date for day in days)
    if not sessions or sessions != market_session_dates(sessions[0], sessions[-1]):
        raise S11DayBarError("S11 daily release does not cover its exact session interval")
    identity_available = legacy._iso_date(document["identity_available"], "identity availability")
    published_at = legacy._utc_datetime(document["published_at_utc"], "S11 publication timestamp")
    available = _available_session(published_at, identity_available, days)
    if available.isoformat() != document["release_available_session"]:
        raise S11DayBarError("S11 daily release availability differs")
    summary = _summary(days)
    if document["qa_summary"] != summary:
        raise S11DayBarError("S11 daily release QA summary differs")
    legacy._require_no_failed_checks(summary)
    if "coverage" in document:
        first, last = _identity_bounds(days)
        if document["coverage"] != _coverage_document(days, first, last):
            raise S11DayBarError("S11 daily release identity coverage differs")
        if marker:
            current = legacy._read_exact_json(root, marker, label="S11 completion marker")
            if current.get("coverage") != document["coverage"] or current.get(
                "state"
            ) != _readiness(days, first, last):
                raise S11DayBarError("S11 marker identity coverage differs from the release")
    return _Release(
        release_id,
        pin,
        legacy._artifact(document["identity_marker"]),
        identity_available,
        available,
        days,
        marker,
    )


def _current_pin(root: Path, path: str) -> tuple[ArtifactPin, ArtifactPin] | None:
    if not safe_relative_path(root, path).exists():
        return None
    marker = legacy._pin_file(root, path, label="S11 completion marker")
    doc = legacy._read_exact_json(root, marker, label="S11 completion marker")
    if (
        doc["state"] not in ("factor_ready_for_s12", "identity_pending")
        or doc["s12_started"] is not False
    ):
        raise S11DayBarError("unexpected S11 completion marker state")
    pin = legacy._artifact(doc["release_artifact"])
    release_id = legacy._sha256(doc["release_id"], "S11 current release ID")
    release_path = (
        _release_path(release_id)
        if path == CURRENT_MARKER_PATH
        else f"{legacy._RELEASE_ROOT}/release_id={release_id}/manifest.json"
    )
    if pin.path != release_path:
        raise S11DayBarError("S11 completion marker names a different release")
    return pin, marker


def _select_release(root: Path, release_id: str | None) -> tuple[ArtifactPin, ArtifactPin | None]:
    if release_id is None:
        current = _current_pin(root, CURRENT_MARKER_PATH) or _current_pin(
            root,
            legacy.S11_DAY_BAR_CURRENT_MARKER_PATH,
        )
        if current:
            return current
        raise S11DayBarError("S11 has no completed release")
    release_id = legacy._sha256(release_id, "S11 release ID")
    relative = _release_path(release_id)
    if not safe_relative_path(root, relative).exists():
        relative = f"{legacy._RELEASE_ROOT}/release_id={release_id}/manifest.json"
    return legacy._pin_file(root, relative, label="S11 release"), None


def _manifest_sessions(
    root: Path, prior_range: tuple[date, date] | None, through: date | None
) -> tuple[tuple[date, str], ...]:
    directory = safe_relative_path(root, legacy._MANIFEST_ROOT)
    available = {
        legacy._iso_date(item.stem, "Day Flat File manifest date"): item.name
        for item in directory.glob("*.json")
    }
    if not available:
        raise S11DayBarError("S11 requires a nonempty Day Flat File source")
    first, last = min(available), max(available)
    if prior_range:
        first, last = min(first, prior_range[0]), max(last, prior_range[1])
        if through is not None and through < prior_range[1]:
            raise S11DayBarError("S11 update cannot truncate the prior release")
    if through is not None:
        last = through
    expected = market_session_dates(first, last)
    dates = set(expected)
    missing, extra = (
        sorted(dates.difference(available)),
        sorted(session for session in available if session <= last and session not in dates),
    )
    if missing or extra:
        raise S11DayBarError(
            f"S11 session coverage differs. Missing={missing[:5]}, extra={extra[:5]}"
        )
    if expected[-1] != last:
        raise S11DayBarError("S11 end date must be an XNYS session")
    return tuple((session, f"{legacy._MANIFEST_ROOT}/{available[session]}") for session in expected)


def _prior_range(root: Path, previous: _Release | None) -> tuple[date, date] | None:
    if previous:
        return previous.days[0].partition.session_date, previous.days[-1].partition.session_date
    current = _current_pin(root, legacy.S11_DAY_BAR_CURRENT_MARKER_PATH)
    if current is None:
        return None
    document = legacy._read_exact_json(root, current[0], label="legacy S11 release", canonical=True)
    summary = document["qa_summary"]
    return (
        legacy._iso_date(summary["date_min"], "legacy S11 start"),
        legacy._iso_date(summary["date_max"], "legacy S11 end"),
    )


@contextmanager
def _writer(root: Path) -> Iterator[None]:
    path = safe_relative_path(root, _ROOT)
    path.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise S11DayBarError("an S11 daily build is already running") from exc
        yield
    finally:
        os.close(descriptor)


def build_s11_day_bars(
    data_root: Path,
    *,
    through: date | None = None,
    now: datetime | None = None,
    workers: int = 1,
) -> S11DayBarBuildResult:
    """Append or correct the changed days without reading unchanged price data."""
    if type(workers) is not int or workers < 1:
        raise S11DayBarError("S11 worker count must be a positive integer")
    root = data_root.expanduser().resolve()
    with _writer(root):
        current = _current_pin(root, CURRENT_MARKER_PATH)
        previous = _read_v2(root, *current) if current else None
        return _build(root, previous, through=through, now=now, workers=workers)


def _build(
    root: Path,
    previous: _Release | None,
    *,
    through: date | None,
    now: datetime | None,
    workers: int,
) -> S11DayBarBuildResult:
    sessions = _manifest_sessions(root, _prior_range(root, previous), through)
    snapshot = load_daily_identity_snapshot(root)
    prior = {item.partition.session_date: item for item in previous.days} if previous else {}
    executor = (
        ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn"))
        if workers > 1
        else nullcontext()
    )
    with executor as pool:
        records = tuple(_build_days(root, sessions, snapshot, prior, pool, workers))
    if previous and snapshot.marker == previous.identity_marker and records == previous.days:
        return previous.result(reused=True)
    return _publish(root, records, snapshot.marker, snapshot.completion_available_session, now)


def _build_days(
    root: Path,
    sessions: tuple[tuple[date, str], ...],
    snapshot: DailyIdentitySnapshot,
    prior: dict[date, _Day],
    pool: ProcessPoolExecutor | None,
    workers: int,
) -> Iterator[_Day]:
    pending: deque[Future[_Day] | _Day] = deque()
    for session, manifest_path in sessions:
        binding = snapshot.bind(session)
        old = prior.get(session)
        manifest_path_on_disk = safe_relative_path(root, manifest_path)
        manifest_stat = manifest_path_on_disk.stat()
        manifest_stamp = _stamp(manifest_stat)
        identity = binding.digest
        if (
            old
            and old.source_manifest.path == manifest_path
            and old.manifest_stamp == manifest_stamp
            and old.source_manifest.bytes == manifest_stat.st_size
            and old.partition.identity_slice_digest == identity
        ):
            item = _reuse_day(root, old, manifest_stamp)
        else:
            args = (root, manifest_path, manifest_stamp, binding, identity, old)
            item = pool.submit(_build_day, *args) if pool else _build_day(*args)
        pending.append(item)
        if len(pending) >= workers:
            entry = pending.popleft()
            yield entry.result() if isinstance(entry, Future) else entry
    for entry in pending:
        yield entry.result() if isinstance(entry, Future) else entry


def _build_day(
    root: Path,
    manifest_path: str,
    manifest_stamp: tuple[int, ...],
    binding: DailyIdentityBinding,
    identity: str,
    old: _Day | None,
) -> _Day:
    source = legacy._read_flat_day_manifest(root, manifest_path, check_source_content=False)
    partition_id = _partition_id(source.manifest_artifact, source.source_artifact, identity)
    if old and old.partition.partition_id == partition_id:
        return _reuse_day(root, old, manifest_stamp)
    source_stamp = _check_file(
        root,
        source.source_artifact,
        old.source_stamp if old and old.source_artifact == source.source_artifact else None,
    )
    table, summary = materialize_daily_partition(root, source, binding)
    relative = _partition_path(source.session_date, partition_id)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", compression_level=6, version="2.6")
    content = sink.getvalue().to_pybytes()
    parquet = pq.ParquetFile(pa.BufferReader(content))
    if parquet.metadata.num_rows != summary["source_row_count"] or parquet.schema_arrow != _SCHEMA:
        raise S11DayBarError("S11 daily Parquet does not preserve source count or schema")
    pin = legacy._artifact(write_bytes_immutable(root, safe_relative_path(root, relative), content))
    stamp = _check_file(root, pin)
    if (
        _check_file(root, source.source_artifact, source_stamp) != source_stamp
        or _stamp(safe_relative_path(root, manifest_path).stat()) != manifest_stamp
    ):
        raise S11DayBarError(f"S11 source changed while building {source.session_date}")
    partition = S11DayPartition(
        source.session_date,
        partition_id,
        identity,
        pin,
        parquet.metadata.num_rows,
        summary,
        False,
    )
    return _Day(
        source.manifest_artifact,
        source.source_artifact,
        source.source_available_session,
        manifest_stamp,
        source_stamp,
        stamp,
        partition,
    )


def _reuse_day(root: Path, day: _Day, manifest_stamp: tuple[int, ...]) -> _Day:
    return replace(
        day,
        manifest_stamp=manifest_stamp,
        source_stamp=_check_file(root, day.source_artifact, day.source_stamp),
        partition_stamp=_check_file(root, day.partition.artifact, day.partition_stamp),
    )


def materialize_daily_partition(
    root: Path, source: FlatDaySource, binding: DailyIdentityBinding
) -> tuple[pa.Table, dict[str, int]]:
    rows = legacy._read_source_rows(root, source, quarantine_invalid=True)
    if not rows:
        raise S11DayBarError(f"empty S11 source for {source.session_date}")
    tickers = {row["ticker"] for row in rows if isinstance(row["ticker"], str)}
    identities = binding.resolve(root, tickers)
    table, summary = legacy._materialize_rows(
        rows,
        source,
        identities,
        binding.missing_status,
        daily=True,
    )
    if table.num_rows != len(rows):
        raise S11DayBarError(f"S11 output row count differs for {source.session_date}")
    return table, summary


def _publish(
    root: Path,
    days: tuple[_Day, ...],
    identity_marker: ArtifactPin,
    identity_available: date,
    now: datetime | None,
) -> S11DayBarBuildResult:
    summary = _summary(days)
    legacy._require_no_failed_checks(summary)
    # The publication clock is sampled after the last partition and its verification.
    timestamp = now if now is not None else datetime.now(UTC)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise S11DayBarError("S11 publication timestamp must be timezone-aware")
    timestamp = timestamp.astimezone(UTC)
    available = _available_session(timestamp, identity_available, days)
    first, last = _identity_bounds(days)
    coverage = _coverage_document(days, first, last)
    document = {
        "rule_version": _RULE,
        "contract": _CONTRACT,
        "partitions": [day.to_dict() for day in days],
        "identity_marker": identity_marker.to_dict(),
        "identity_available": identity_available.isoformat(),
        "published_at_utc": timestamp.isoformat(),
        "release_available_session": available.isoformat(),
        "coverage": coverage,
        "qa_summary": summary,
    }
    release_id = stable_digest(document)
    pin = legacy._write_immutable_json(
        root,
        _release_path(release_id),
        {**document, "release_id": release_id},
    )
    # If a clock boundary was crossed during the write, publish with the later session.
    if now is None and first_xnys_open_after(datetime.now(UTC))[0] > available:
        return _publish(root, days, identity_marker, identity_available, now)
    marker_path = safe_relative_path(root, CURRENT_MARKER_PATH)
    write_json_atomic(
        marker_path,
        {
            "release_id": release_id,
            "release_artifact": pin.to_dict(),
            "state": _readiness(days, first, last),
            "coverage": coverage,
            "s12_started": False,
        },
    )
    marker = legacy._pin_file(root, CURRENT_MARKER_PATH, label="S11 daily marker")
    return _Release(
        release_id, pin, identity_marker, identity_available, available, days, marker
    ).result(
        reused=False,
    )


def _read_partition(root: Path, pin: ArtifactPin, schema: pa.Schema) -> pa.Table:
    content = safe_relative_path(root, pin.path).read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise S11DayBarError(f"S11 artifact differs from published pin: {pin.path}")
    parquet = pq.ParquetFile(pa.BufferReader(content))
    if parquet.schema_arrow.remove_metadata() != schema:
        raise S11DayBarError(f"S11 partition schema differs: {pin.path}")
    return parquet.read().replace_schema_metadata(None).cast(schema)


@dataclass(frozen=True, slots=True)
class S11DayBarReader:
    root: Path
    release_artifact: ArtifactPin
    schema: pa.Schema
    _partitions: dict[date, tuple[ArtifactPin, int]]
    identity_ready_from: date | None = None
    identity_ready_through: date | None = None
    release_available_session: date | None = None

    @property
    def sessions(self) -> tuple[date, ...]:
        return tuple(self._partitions)

    def partition_pin(self, session: date) -> tuple[ArtifactPin, int] | None:
        """Expose a date-local artifact and its declared row count for downstream QA."""

        return self._partitions.get(session)

    def read(self, session: date, *, require_identity: bool = False) -> pa.Table:
        if require_identity and (
            self.identity_ready_from is None
            or self.identity_ready_through is None
            or not self.identity_ready_from <= session <= self.identity_ready_through
        ):
            raise S11DayBarError(f"S11 identity is not ready for {session}")
        try:
            pin, rows = self._partitions[session]
        except KeyError as exc:
            raise S11DayBarError(f"{session} is outside the selected S11 release") from exc
        table = _read_partition(self.root, pin, self.schema)
        if table.num_rows != rows:
            raise S11DayBarError("S11 partition row count differs from the release")
        return table


def open_s11_day_bars(
    data_root: Path,
    *,
    release_id: str | None = None,
    release_artifact: ArtifactPin | None = None,
    as_of_session: date | None = None,
) -> S11DayBarReader:
    """Open one immutable manifest for subsequent date-local reads."""
    if release_id is not None and release_artifact is not None:
        raise S11DayBarError("select S11 by either release ID or exact manifest pin")
    root = data_root.expanduser().resolve()
    pin = release_artifact if release_artifact is not None else _select_release(root, release_id)[0]
    if pin.path.startswith(f"{_ROOT}/"):
        selected = _read_v2(root, pin)
        if as_of_session is not None and as_of_session < selected.available:
            raise S11DayBarError("S11 release is not available by the requested session")
        partitions = {
            day.partition.session_date: (day.partition.artifact, day.partition.row_count)
            for day in selected.days
        }
        return S11DayBarReader(
            root, pin, _SCHEMA, partitions, *selected.identity_bounds, selected.available
        )
    else:
        if as_of_session is not None:
            raise S11DayBarError("legacy S11 has no publication-time guarantee")
        document = legacy._read_exact_json(root, pin, label="legacy S11 release", canonical=True)
        if (
            document["rule_version"] != legacy.S11_DAY_BAR_RULE_VERSION
            or pin.path
            != f"{legacy._RELEASE_ROOT}/release_id={document['release_id']}/manifest.json"
        ):
            raise S11DayBarError("unexpected legacy S11 release")
        partitions = {
            legacy._iso_date(item["session_date"], "S11 session"): (
                legacy._artifact(item["artifact"]),
                legacy._nonnegative_int(item["row_count"], "S11 partition rows"),
            )
            for item in document["partitions"]
        }
        return S11DayBarReader(
            root,
            pin,
            legacy.PROVIDER_DAY_FLAT_CONTRACT.arrow_schema,
            partitions,
        )


def read_s11_day_partition(
    data_root: Path,
    session: date,
    *,
    release_id: str | None = None,
    release_artifact: ArtifactPin | None = None,
    as_of_session: date | None = None,
    require_identity: bool = False,
) -> pa.Table:
    return open_s11_day_bars(
        data_root,
        release_id=release_id,
        release_artifact=release_artifact,
        as_of_session=as_of_session,
    ).read(session, require_identity=require_identity)


def verify_s11_day_bars(
    data_root: Path,
    *,
    release_id: str | None = None,
    sessions: frozenset[date] | None = None,
    deep: bool = True,
) -> S11DayBarBuildResult:
    root = data_root.expanduser().resolve()
    pin, marker = _select_release(root, release_id)
    if not pin.path.startswith(f"{_ROOT}/"):
        result = legacy._verify_release(root, pin, deep=deep, sessions=sessions)
        return replace(result, marker_artifact=marker)
    selected = _read_v2(root, pin, marker)
    snapshot = load_daily_identity_snapshot(root, selected.identity_marker)
    if snapshot.completion_available_session != selected.identity_available:
        raise S11DayBarError("S11 identity release availability differs")
    dates = {day.partition.session_date for day in selected.days}
    if sessions is not None and not sessions.issubset(dates):
        raise S11DayBarError("requested date is outside the selected S11 release")
    for day in selected.days:
        partition = day.partition
        session = partition.session_date
        if sessions is not None and session not in sessions:
            continue
        source = legacy._read_flat_day_manifest(root, day.source_manifest.path)
        if (
            source.manifest_artifact != day.source_manifest
            or source.source_artifact != day.source_artifact
            or source.source_available_session != day.source_available_session
        ):
            raise S11DayBarError(f"S11 source differs from the release for {session}")
        binding = snapshot.bind(session)
        if binding.digest != partition.identity_slice_digest:
            raise S11DayBarError(f"S11 daily identity does not reproduce for {session}")
        if deep:
            expected, summary = materialize_daily_partition(root, source, binding)
            actual = _read_partition(root, partition.artifact, _SCHEMA)
            if summary != partition.summary or not actual.combine_chunks().equals(
                expected.combine_chunks()
            ):
                raise S11DayBarError(f"S11 daily partition content does not replay for {session}")
        else:
            _check_file(root, partition.artifact)
            parquet = pq.ParquetFile(safe_relative_path(root, partition.artifact.path))
            if parquet.metadata.num_rows != partition.row_count or parquet.schema_arrow != _SCHEMA:
                raise S11DayBarError(f"S11 daily partition structure differs for {session}")
    return selected.result(reused=True)
