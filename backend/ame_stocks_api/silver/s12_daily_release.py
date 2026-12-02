"""Build, read and verify immutable, incrementally reused S12 REST days."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
from collections import Counter, deque
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from multiprocessing import get_context
from pathlib import Path
from stat import S_ISREG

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
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75_CURRENT_MARKER_PATH
from ame_stocks_api.silver.s11_daily_release import S11DayBarReader, open_s11_day_bars
from ame_stocks_api.silver.s11_day_bar_contract import PROVIDER_DAY_FLAT_DAILY_CONTRACT
from ame_stocks_api.silver.s12_daily_rest_contract import COMPARISON_COLUMNS, DAILY_REST_CONTRACT
from ame_stocks_api.silver.s12_rest_market import (
    COMPARISON_TOLERANCE,
    DAILY_BARS_AVAILABLE_FROM,
    NEW_YORK,
    DailyRestError,
    compare_to_flat,
    materialize,
    read_source,
    source_path,
    utc_timestamp,
)
from ame_stocks_api.silver.s75_daily_identity import (
    DailyIdentityBinding,
    load_daily_identity_snapshot,
)

_ROOT = "manifests/silver/s12/provider_daily_rest"
_BARS = "silver/schema=v1/market/provider_daily_rest"
_RULE = "s12_source_and_day_identity_v1"
_SCHEMA = DAILY_REST_CONTRACT.arrow_schema
_CONTRACT = {
    "contract_id": DAILY_REST_CONTRACT.contract_id,
    "schema_digest": DAILY_REST_CONTRACT.schema_digest,
}
_COMPARISON = {"rule": "same_raw_unique_ticker_day_v1", "tolerance": asdict(COMPARISON_TOLERANCE)}
CURRENT_MARKER_PATH = f"{_ROOT}/CURRENT.json"
Stamp = tuple[int, int, int, int]
FlatDay = tuple[ArtifactPin, int]


@dataclass(frozen=True, slots=True)
class RestDay:
    session: date
    source_manifest: ArtifactPin
    source_page: ArtifactPin
    source_available: date
    identity_digest: str
    identity_ready: bool
    artifact: ArtifactPin
    row_count: int
    qa: dict[str, int]
    flat: ArtifactPin | None
    comparison: dict[str, int]
    stamps: tuple[Stamp, Stamp, Stamp, Stamp | None]

    def to_dict(self) -> dict[str, object]:
        return {
            "session_date": self.session.isoformat(),
            "source_manifest": self.source_manifest.to_dict(),
            "source_page": self.source_page.to_dict(),
            "source_available": self.source_available.isoformat(),
            "identity_digest": self.identity_digest,
            "identity_ready": self.identity_ready,
            "artifact": self.artifact.to_dict(),
            "row_count": self.row_count,
            "qa": self.qa,
            "flat": self.flat.to_dict() if self.flat else None,
            "comparison": self.comparison,
            "stamps": [list(item) if item is not None else None for item in self.stamps],
        }

    @classmethod
    def from_dict(cls, value: dict[str, object]) -> RestDay:
        day = cls(
            date.fromisoformat(value["session_date"]),
            _pin(value["source_manifest"]),
            _pin(value["source_page"]),
            date.fromisoformat(value["source_available"]),
            value["identity_digest"],
            value["identity_ready"],
            _pin(value["artifact"]),
            value["row_count"],
            value["qa"],
            _pin(value["flat"]) if value["flat"] is not None else None,
            value["comparison"],
            tuple(tuple(item) if item is not None else None for item in value["stamps"]),
        )
        if (
            day.source_manifest.path != source_path(day.session)
            or day.artifact.path
            != _bars_path(day.session, day.source_manifest, day.identity_digest)
            or type(day.identity_ready) is not bool
            or type(day.row_count) is not int
            or day.row_count < 1
            or day.source_available <= day.session
            or day.qa.get("source_row_count") != day.row_count
            or day.qa.get("source_row_loss") != 0
            or day.qa.get("invalid_eligible_rows") != 0
            or (day.flat is None) != (not day.comparison)
            or len(day.stamps) != 4
            or any(not _valid_stamp(stamp) for stamp in day.stamps[:3])
            or (day.flat is None) != (day.stamps[3] is None)
        ):
            raise DailyRestError(f"S12 partition metadata differs for {day.session}")
        return day


@dataclass(frozen=True, slots=True)
class DailyRestRelease:
    root: Path
    release_id: str
    artifact: ArtifactPin
    identity_marker: ArtifactPin
    identity_available_session: date
    flat_release: ArtifactPin
    flat_available_session: date
    available_session: date
    days: dict[date, RestDay]

    @property
    def sessions(self) -> tuple[date, ...]:
        return tuple(self.days)

    @property
    def summary(self) -> dict[str, object]:
        return _summarize(tuple(self.days.values()))

    def read(self, session: date, *, require_identity: bool = False) -> pa.Table:
        if session not in self.days:
            raise DailyRestError(f"{session} is outside the selected S12 release")
        day = self.days[session]
        if require_identity and not day.identity_ready:
            raise DailyRestError(f"S12 identity is not ready for {session}")
        return _read_table(self.root, day.artifact, day.row_count, _SCHEMA)


@dataclass(frozen=True, slots=True)
class DailyRestBuild:
    release: DailyRestRelease
    reused_partitions: int
    compared_again: int
    reused_release: bool


def build_s12_daily_rest(
    data_root: Path, *, through: date | None = None, workers: int = 1, now: datetime | None = None
) -> DailyRestBuild:
    """Append or rebuild affected dates while preserving all previous release pins."""

    _validate_workers(workers)
    if now is not None:
        now = utc_timestamp(now.isoformat())
    root = data_root.expanduser().resolve()
    path = safe_relative_path(root, _ROOT)
    path.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise DailyRestError("an S12 build is already running") from exc
        return _build(root, through, workers, now)
    finally:
        os.close(descriptor)


def _build(root: Path, through: date | None, workers: int, now: datetime | None) -> DailyRestBuild:
    current = _current(root)
    previous = _open_release(root, current) if current else None
    sessions = _sessions(root, through, previous, now or datetime.now(UTC))
    flat = _open_flat(root)
    if (
        previous
        and sessions == previous.sessions
        and flat.release_artifact == previous.flat_release
        and _matches_pin(root, S75_CURRENT_MARKER_PATH, previous.identity_marker)
        and _unchanged_files(previous)
    ):
        return DailyRestBuild(previous, len(sessions), 0, True)

    identity = load_daily_identity_snapshot(root)
    old = previous.days if previous else {}
    work = ((root, identity.bind(day), flat.partition_pin(day), old.get(day)) for day in sessions)
    results = tuple(_ordered(_build_day, work, workers))
    days = tuple(result[0] for result in results)
    reused = sum(result[1] for result in results)
    compared = sum(result[2] for result in results)
    # New upstream releases may only cover dates beyond this REST archive. The older pins
    # still authorize exactly the same day records and their original publication time.
    if previous and days == tuple(previous.days.values()):
        return DailyRestBuild(previous, reused, compared, True)
    summary = _summarize(days)
    floor = max(
        identity.completion_available_session,
        flat.release_available_session,
        max(day.source_available for day in days),
    )
    logical = {
        "rule": _RULE,
        "contract": _CONTRACT,
        "comparison_policy": _COMPARISON,
        "identity_marker": identity.marker.to_dict(),
        "identity_available_session": identity.completion_available_session.isoformat(),
        "flat_release": flat.release_artifact.to_dict(),
        "flat_available_session": flat.release_available_session.isoformat(),
        "days": [day.to_dict() for day in days],
        "summary": summary,
    }
    while True:
        published_at = now or datetime.now(UTC)
        available = max(floor, first_xnys_open_after(published_at)[0])
        document = {
            **logical,
            "published_at_utc": published_at.isoformat(),
            "release_available_session": available.isoformat(),
        }
        release_id = stable_digest(document)
        relative = _release_path(release_id)
        content = _json_bytes({**document, "release_id": release_id})
        pin = _pin(write_bytes_immutable(root, safe_relative_path(root, relative), content))
        release = _open_release(root, pin)
        if now is not None or first_xnys_open_after(datetime.now(UTC))[0] <= available:
            break
    write_json_atomic(
        safe_relative_path(root, CURRENT_MARKER_PATH),
        {"release_id": release_id, "release_artifact": pin.to_dict()},
    )
    return DailyRestBuild(release, reused, compared, False)


def _sessions(
    root: Path, through: date | None, previous: DailyRestRelease | None, now: datetime
) -> tuple[date, ...]:
    end = through or now.astimezone(NEW_YORK).date()
    if end < DAILY_BARS_AVAILABLE_FROM:
        raise DailyRestError(f"S12 REST archive starts on {DAILY_BARS_AVAILABLE_FROM}")
    expected = market_session_dates(DAILY_BARS_AVAILABLE_FROM, end)
    if through is not None and expected[-1] != through:
        raise DailyRestError("S12 through date is not an XNYS session")
    present = [safe_relative_path(root, source_path(day)).is_file() for day in expected]
    if through is None:
        # Ignore an absent or downloading tail. A missing day with any later complete input
        # is a real gap and must never silently shorten the build.
        last = len(expected)
        while last:
            day = expected[last - 1]
            if present[last - 1]:
                doc = json.loads(safe_relative_path(root, source_path(day)).read_bytes())
                if doc.get("status") not in ("in_progress", "failed"):
                    break
            last -= 1
        expected, present = expected[:last], present[:last]
    if not expected:
        raise DailyRestError("S12 has no complete REST source days")
    if previous and expected[-1] < previous.sessions[-1]:
        raise DailyRestError("S12 cannot shorten the current release")
    absent = [str(day) for day, found in zip(expected, present, strict=True) if not found]
    if absent:
        raise DailyRestError(
            f"S12 Bronze is missing {len(absent)} expected session(s): {absent[:5]}"
        )
    return expected


def _build_day(
    root: Path, identity: DailyIdentityBinding, flat: FlatDay | None, old: RestDay | None
) -> tuple[RestDay, bool, bool]:
    session = identity.session
    manifest_path = source_path(session)
    manifest_stamp = _stat(root, manifest_path)[0]
    digest = identity.digest
    table = None
    reused = bool(old and old.stamps[0] == manifest_stamp and old.identity_digest == digest)
    if reused:
        assert old is not None
        day = old
        page_stamp = _check(root, day.source_page, day.stamps[1])
        out_stamp = _check(root, day.artifact, day.stamps[2])
    else:
        source = read_source(root, session)
        relative = _bars_path(session, source.manifest, digest)
        page_stamp = _stat(root, source.page.path)[0]
        table, qa = materialize(root, source, identity)
        sink = pa.BufferOutputStream()
        pq.write_table(table, sink, compression="zstd", compression_level=4, version="2.6")
        content = sink.getvalue()
        parquet = pq.ParquetFile(pa.BufferReader(content))
        if parquet.metadata.num_rows != source.row_count or parquet.schema_arrow != _SCHEMA:
            raise DailyRestError(f"S12 output schema or row count differs for {session}")
        artifact = _pin(
            write_bytes_immutable(root, safe_relative_path(root, relative), content.to_pybytes())
        )
        out_stamp = _stat(root, artifact.path)[0]
        day = RestDay(
            session,
            source.manifest,
            source.page,
            source.available,
            digest,
            identity.partition is not None,
            artifact,
            table.num_rows,
            qa,
            None,
            {},
            (manifest_stamp, page_stamp, out_stamp, None),
        )
    flat_pin = flat[0] if flat is not None else None
    reused_qa = reused and day.flat == flat_pin
    flat_stamp = None
    if flat is None:
        comparison = {}
    elif reused_qa:
        flat_stamp = _check(root, flat_pin, day.stamps[3])
        comparison = day.comparison
    else:
        flat_stamp = _stat(root, flat_pin.path)[0]
        flat_table = _read_table(
            root,
            flat_pin,
            flat[1],
            PROVIDER_DAY_FLAT_DAILY_CONTRACT.arrow_schema,
            columns=COMPARISON_COLUMNS,
        )
        if table is None:
            table = _read_table(
                root, day.artifact, day.row_count, _SCHEMA, columns=COMPARISON_COLUMNS
            )
        comparison = compare_to_flat(table, flat_table)
        if _stat(root, flat_pin.path)[0] != flat_stamp:
            raise DailyRestError(f"S12 comparison source changed while reading {session}")
    if (
        _stat(root, manifest_path)[0] != manifest_stamp
        or _stat(root, day.source_page.path)[0] != page_stamp
    ):
        raise DailyRestError(f"S12 Bronze changed while reading {session}")
    return (
        replace(
            day,
            flat=flat_pin,
            comparison=comparison,
            stamps=(manifest_stamp, page_stamp, out_stamp, flat_stamp),
        ),
        reused,
        flat is not None and not reused_qa,
    )


def open_s12_daily_rest(
    data_root: Path,
    *,
    release_id: str | None = None,
    release_artifact: ArtifactPin | None = None,
    as_of_session: date | None = None,
) -> DailyRestRelease:
    """Pin the manifest once; subsequent reads open only the selected day."""

    if release_id is not None and release_artifact is not None:
        raise DailyRestError("select S12 by either release ID or exact manifest pin")
    root = data_root.expanduser().resolve()
    if release_id is not None:
        if len(release_id) != 64 or any(ch not in "0123456789abcdef" for ch in release_id):
            raise DailyRestError("invalid S12 release ID")
        release_artifact = _file_pin(root, _release_path(release_id))
    pin = release_artifact or _current(root)
    if pin is None:
        raise DailyRestError("S12 has no completed release")
    release = _open_release(root, pin)
    if as_of_session is not None and as_of_session < release.available_session:
        raise DailyRestError("S12 release is not available by the requested session")
    return release


def verify_s12_daily_rest(
    data_root: Path,
    *,
    release_id: str | None = None,
    sessions: frozenset[date] | None = None,
    deep: bool = True,
    workers: int = 1,
) -> DailyRestRelease:
    """Verify exact pins, and optionally replay every source value and paired Flat comparison."""

    _validate_workers(workers)
    release = open_s12_daily_rest(data_root, release_id=release_id)
    root = release.root
    flat = _open_flat(root, release.flat_release)
    identity = load_daily_identity_snapshot(root, release.identity_marker)
    if (
        identity.completion_available_session != release.identity_available_session
        or flat.release_available_session != release.flat_available_session
    ):
        raise DailyRestError("S12 input availability differs")
    if sessions is not None and not sessions.issubset(release.days):
        raise DailyRestError("requested verification date is outside S12 release")
    tasks = (
        (root, day, identity.bind(day.session), flat.partition_pin(day.session), deep)
        for day in release.days.values()
        if sessions is None or day.session in sessions
    )
    for _ in _ordered(_verify_day, tasks, workers):
        pass
    return release


def _verify_day(
    root: Path, day: RestDay, identity: DailyIdentityBinding, flat: FlatDay | None, deep: bool
) -> None:
    source = read_source(root, day.session)
    if (
        source.manifest != day.source_manifest
        or source.page != day.source_page
        or source.available != day.source_available
        or source.row_count != day.row_count
        or identity.digest != day.identity_digest
        or (identity.partition is not None) != day.identity_ready
        or (flat[0] if flat else None) != day.flat
    ):
        raise DailyRestError(f"S12 input pins do not reproduce for {day.session}")
    if not deep:
        _check(root, source.page)
        _check(root, day.artifact)
        parquet = pq.ParquetFile(safe_relative_path(root, day.artifact.path))
        if parquet.metadata.num_rows != day.row_count or parquet.schema_arrow != _SCHEMA:
            raise DailyRestError(f"S12 output structure differs for {day.session}")
        if flat is not None:
            _check(root, flat[0])
        return
    expected, qa = materialize(root, source, identity)
    actual = _read_table(root, day.artifact, day.row_count, _SCHEMA)
    if qa != day.qa or not actual.equals(expected):
        raise DailyRestError(f"S12 REST rows or QA do not reproduce for {day.session}")
    if flat is not None:
        paired = _read_table(
            root,
            flat[0],
            flat[1],
            PROVIDER_DAY_FLAT_DAILY_CONTRACT.arrow_schema,
            columns=COMPARISON_COLUMNS,
        )
        if compare_to_flat(actual, paired) != day.comparison:
            raise DailyRestError(f"S12 product differences do not reproduce for {day.session}")


def _summarize(days: tuple[RestDay, ...]) -> dict[str, object]:
    rows: Counter[str] = Counter()
    difference: Counter[str] = Counter()
    covered = [day.session for day in days if day.identity_ready]
    if covered and tuple(covered) != market_session_dates(covered[0], covered[-1]):
        raise DailyRestError("S12 identity-ready dates contain an interior gap")
    for day in days:
        rows.update(day.qa)
        difference.update(day.comparison)
    return {
        "state": "ready" if len(covered) == len(days) else "identity_pending",
        "date_min": days[0].session.isoformat(),
        "raw_through": days[-1].session.isoformat(),
        "identity_ready_from": covered[0].isoformat() if covered else None,
        "identity_ready_through": covered[-1].isoformat() if covered else None,
        "partition_count": len(days),
        "source_row_count": sum(day.row_count for day in days),
        "qa": dict(rows),
        "flat_comparison_sessions": sum(day.flat is not None for day in days),
        "flat_comparison": dict(difference),
    }


def _open_release(root: Path, pin: ArtifactPin) -> DailyRestRelease:
    content = _exact_bytes(root, pin)
    doc = json.loads(content)
    release_id = doc.pop("release_id")
    if (
        release_id != stable_digest(doc)
        or pin.path != _release_path(release_id)
        or doc["rule"] != _RULE
        or doc["contract"] != _CONTRACT
        or doc["comparison_policy"] != _COMPARISON
    ):
        raise DailyRestError("S12 release ID, path or contract differs")
    days = tuple(RestDay.from_dict(item) for item in doc["days"])
    if (
        not days
        or days[0].session != DAILY_BARS_AVAILABLE_FROM
        or tuple(day.session for day in days)
        != market_session_dates(days[0].session, days[-1].session)
        or doc["summary"] != _summarize(days)
    ):
        raise DailyRestError("S12 session coverage or QA summary differs")
    identity_available = date.fromisoformat(doc["identity_available_session"])
    flat_available = date.fromisoformat(doc["flat_available_session"])
    available = date.fromisoformat(doc["release_available_session"])
    if available != max(
        first_xnys_open_after(utc_timestamp(doc["published_at_utc"]))[0],
        identity_available,
        flat_available,
        max(day.source_available for day in days),
    ):
        raise DailyRestError("S12 release availability differs")
    return DailyRestRelease(
        root,
        release_id,
        pin,
        _pin(doc["identity_marker"]),
        identity_available,
        _pin(doc["flat_release"]),
        flat_available,
        available,
        {day.session: day for day in days},
    )


def _open_flat(root: Path, pin: ArtifactPin | None = None) -> S11DayBarReader:
    reader = open_s11_day_bars(root, release_artifact=pin)
    if reader.release_available_session is None:
        raise DailyRestError("S12 comparison requires an S11 v2 manifest")
    return reader


def _current(root: Path) -> ArtifactPin | None:
    path = safe_relative_path(root, CURRENT_MARKER_PATH)
    if not path.exists():
        return None
    doc = json.loads(path.read_bytes())
    pin = _pin(doc["release_artifact"])
    if pin.path != _release_path(doc["release_id"]):
        raise DailyRestError("S12 current pointer differs from its release ID")
    return pin


def _unchanged_files(previous: DailyRestRelease) -> bool:
    root = previous.root
    for day in previous.days.values():
        stamp, size = _stat(root, day.source_manifest.path)
        if stamp != day.stamps[0] or size != day.source_manifest.bytes:
            return False
        _check(root, day.source_page, day.stamps[1])
        _check(root, day.artifact, day.stamps[2])
        if day.flat is not None:
            _check(root, day.flat, day.stamps[3])
    return True


def _bars_path(session: date, manifest: ArtifactPin, identity: str) -> str:
    partition_id = stable_digest(
        {"rule": _RULE, "contract": _CONTRACT, "source": manifest.to_dict(), "identity": identity}
    )
    return f"{_BARS}/session_date={session}/partition_id={partition_id}/bars.parquet"


def _release_path(release_id: str) -> str:
    return f"{_ROOT}/releases/release_id={release_id}/manifest.json"


def _read_table(
    root: Path,
    pin: ArtifactPin,
    rows: int,
    schema: pa.Schema,
    *,
    columns: tuple[str, ...] | None = None,
) -> pa.Table:
    parquet = pq.ParquetFile(pa.BufferReader(_exact_bytes(root, pin)))
    if parquet.metadata.num_rows != rows or not parquet.schema_arrow.equals(schema):
        raise DailyRestError(f"S12 Parquet schema or row count differs: {pin.path}")
    return parquet.read(columns=columns, use_threads=False)


def _exact_bytes(root: Path, pin: ArtifactPin) -> bytes:
    content = safe_relative_path(root, pin.path).read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise DailyRestError(f"S12 artifact differs from its pin: {pin.path}")
    return content


def _matches_pin(root: Path, path: str, pin: ArtifactPin) -> bool:
    content = safe_relative_path(root, path).read_bytes()
    return len(content) == pin.bytes and hashlib.sha256(content).hexdigest() == pin.sha256


def _file_pin(root: Path, path: str) -> ArtifactPin:
    content = safe_relative_path(root, path).read_bytes()
    return ArtifactPin(path, hashlib.sha256(content).hexdigest(), len(content))


def _stat(root: Path, path: str) -> tuple[Stamp, int]:
    info = safe_relative_path(root, path).stat()
    if not S_ISREG(info.st_mode):
        raise DailyRestError(f"S12 expected a regular file: {path}")
    return (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns), info.st_size


def _check(root: Path, pin: ArtifactPin, old_stamp: Stamp | None = None) -> Stamp:
    stamp, size = _stat(root, pin.path)
    if size != pin.bytes or (
        stamp != old_stamp and sha256_file(safe_relative_path(root, pin.path)) != pin.sha256
    ):
        raise DailyRestError(f"S12 artifact differs from its pin: {pin.path}")
    return stamp


def _valid_stamp(value: object) -> bool:
    return isinstance(value, tuple) and len(value) == 4 and all(type(x) is int for x in value)


def _pin(value: dict[str, object]) -> ArtifactPin:
    return ArtifactPin(**value)


def _json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    )


def _validate_workers(workers: int) -> None:
    if type(workers) is not int or not 1 <= workers <= 8:
        raise DailyRestError("S12 worker count must be between 1 and 8")


def _ordered[T](run: Callable[..., T], tasks: Iterable[tuple], workers: int) -> Iterator[T]:
    if workers == 1:
        for args in tasks:
            yield run(*args)
        return
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        pending = deque()
        for args in tasks:
            pending.append(pool.submit(run, *args))
            if len(pending) >= 2 * workers:
                yield pending.popleft().result()
        while pending:
            yield pending.popleft().result()
