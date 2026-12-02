"""Frozen S13 Full: single worker, physically split stores, one transactional day checkpoint.

The only terminal artifact is FULL_READY.json, not a publication or a CURRENT pointer.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import math
import os
import shutil
import sqlite3
import stat
from collections import Counter
from collections.abc import Callable, Mapping
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import BinaryIO

import pyarrow.parquet as pq

from ame_stocks_api.artifacts import (
    _fsync_directory,
    safe_relative_path,
    sha256_file,
    stable_digest,
    write_bytes_immutable,
)
from ame_stocks_api.downloads.plan import market_session_dates
from ame_stocks_api.flatfiles.plan import FlatFileDataset, FlatFileObject
from ame_stocks_api.silver import s13_minute_bars as minute
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s11_day_bars import read_sip_aggregate_manifest
from ame_stocks_api.silver.s75_daily_identity import load_daily_identity_snapshot

START, SPLIT, END = date(2016, 7, 11), date(2022, 2, 28), date(2026, 7, 9)
FLOORS = {"system": 20 * 1024**3, "data": 40 * 1024**3}
MARGIN = 16 * 1024**2  # Directory blocks, checkpoint transactions, final manifest and races.
AUDIT = "manifests/audits/market_crosscheck/full-2026-07-12-v5.json"
AUDIT_SHA = "d5a2e03a2c04f9f3fc4157b5499ed14c4f7ed61ca9ad65662b0918613243009d"
CONTROL = "manifests/silver/s13/minute_unadjusted/full-20160711-20260709-v1"
PRODUCT = "silver/schema=v1/market/minute_unadjusted"
VERSION = "s13_minute_split_full_v1"


class SpacePause(Exception):
    """Admission or a write would exhaust the configured headroom on either volume."""


@dataclass(frozen=True)
class Day:
    session: date
    manifest_sha: str
    source: ArtifactPin
    rows: int
    tickers: int
    duplicate_keys: int
    conflicting_keys: int

    @property
    def store(self) -> str:
        return "system" if self.session <= SPLIT else "data"

    @property
    def forecast(self) -> int:
        # Conservative of both sample-based estimates for this day; not a file-size limit.
        return math.ceil(
            max(self.rows * 33091219 / 1796905, self.source.bytes * 14983937 / 11296486)
        )


def _inventory(root: Path) -> tuple[Day, ...]:
    content = safe_relative_path(root, AUDIT).read_bytes()
    if hashlib.sha256(content).hexdigest() != AUDIT_SHA:
        raise ValueError("authoritative minute inventory differs from its approved SHA")
    days = []
    for record in json.loads(content)["sessions"]:
        session = date.fromisoformat(record["session_date"])
        item = FlatFileObject(FlatFileDataset.MINUTE_AGGREGATES, session)
        src, counts = record["sources"]["minute"], record["datasets"]["minute"]
        if src["observed_sha256"] != src["artifact_sha256"] or (
            src["artifact_path"] != f"bronze/massive/flatfiles/{item.object_key}"
            or src["manifest_path"] != _source_manifest(session)
        ):
            raise ValueError(f"invalid audited minute source: {session}")
        days.append(
            Day(
                session,
                src["manifest_sha256"],
                ArtifactPin(src["artifact_path"], src["artifact_sha256"], src["artifact_bytes"]),
                counts["rows"],
                counts["tickers"],
                counts["duplicate_keys"],
                counts["conflicting_duplicate_keys"],
            )
        )
    days.sort(key=lambda d: d.session)
    if tuple(d.session for d in days) != market_session_dates(START, END) or (
        len(days),
        sum(d.rows for d in days),
        sum(d.source.bytes for d in days),
    ) != (2513, 3689316811, 45506071374):
        raise ValueError("frozen minute sessions/rows/bytes do not reconcile")
    return tuple(days)


def _source_manifest(session: date) -> str:
    return f"manifests/massive/flatfiles/minute_aggregates/{session}.json"


def _device(path: Path) -> int:
    return path.stat().st_dev


@dataclass(frozen=True)
class Stores:
    data: Path
    system: Path

    def validate(self) -> None:
        for path in (self.system, self.data):
            if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_dir():
                raise ValueError(
                    f"store must be an existing absolute non-symlink directory: {path}"
                )
        if _device(self.system) != _device(Path("/")) or _device(self.data) == _device(self.system):
            raise ValueError(
                "S13 requires the system filesystem and a distinct mounted data volume"
            )

    @property
    def control(self) -> Path:
        return safe_relative_path(self.data, CONTROL)

    def root(self, label: str) -> Path:
        if label not in FLOORS:
            raise ValueError("unknown S13 volume")
        return self.data if label == "data" else self.system

    def guard(self, charges: Mapping[str, int] | None = None) -> None:
        if _device(self.system) != _device(Path("/")) or _device(self.data) == _device(self.system):
            raise ValueError("S13 mount layout changed during the build")
        for label, floor in FLOORS.items():
            free = shutil.disk_usage(self.root(label)).free
            need = (charges or {}).get(label, 0)
            if free < floor + MARGIN + need:
                raise SpacePause(
                    f"{label}: free={free}, floor={floor}, planned_bytes={need}, margin={MARGIN}"
                )


def _json(obj: object) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


@contextmanager
def _locked(control: Path):
    control.mkdir(parents=True, exist_ok=True)
    path = safe_relative_path(control, "build.lock")
    with path.open("a+b") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("another S13 worker holds the checkpoint") from exc
        yield


def _plan(stores: Stores, sessions: int):
    path = safe_relative_path(stores.control, "plan.json")
    old = json.loads(path.read_bytes()) if path.exists() else None
    marker = ArtifactPin(**old["identity_marker"]) if old is not None else None
    snapshot = load_daily_identity_snapshot(stores.data, marker)
    plan = {
        "version": VERSION,
        "source_audit_sha256": AUDIT_SHA,
        "pilot_rules": minute.RULE_VERSION,
        "identity_marker": snapshot.marker.to_dict(),
        "identity_available_session": snapshot.completion_available_session.isoformat(),
        "data_root": str(stores.data),
        "system_root": str(stores.system),
        "start": START.isoformat(),
        "system_through": SPLIT.isoformat(),
        "through": END.isoformat(),
        "floor_bytes": FLOORS,
        "planned_sessions": sessions,
    }
    if old is not None and old != plan:
        raise ValueError("S13 plan or storage layout changed; refusing to resume")
    write_bytes_immutable(stores.data, path, _json(plan))
    return plan, snapshot


@contextmanager
def _checkpoint(stores: Stores, plan_id: str):
    path = safe_relative_path(stores.control, "checkpoint.sqlite3")
    if not path.exists() and safe_relative_path(stores.control, "FULL_READY.json").exists():
        raise ValueError("S13 Full manifest exists without its checkpoint; refusing to replace it")
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA synchronous=FULL")
        with db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS job (id INTEGER PRIMARY KEY CHECK (id=1), "
                "plan TEXT NOT NULL, state TEXT NOT NULL, detail TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS days (session TEXT PRIMARY KEY, "
                "receipt BLOB NOT NULL, sha TEXT NOT NULL)"
            )
            db.execute("INSERT OR IGNORE INTO job VALUES (1,?, 'started','')", (plan_id,))
        if db.execute("SELECT plan FROM job WHERE id=1").fetchone() != (plan_id,):
            raise ValueError("S13 checkpoint belongs to another input plan")
        yield db


def _relative(day: Day, binding_digest: str) -> str:
    key = stable_digest(
        {
            "version": VERSION,
            "session": day.session.isoformat(),
            "source": day.source.to_dict(),
            "manifest_sha": day.manifest_sha,
            "daily_identity": binding_digest,
        }
    )
    return f"{PRODUCT}/session_date={day.session}/partition_id={key}/bars.parquet"


def _schema(day, binding, source, window):
    # The global identity release is pinned once in the Full plan. Per-day bytes depend only on
    # that day's source, identity and semantics, not on subsequent CURRENT advances.
    lineage = {
        "version": VERSION,
        "rule_version": minute.RULE_VERSION,
        "price_source": "massive_minute_flat_unadjusted",
        "session": day.session.isoformat(),
        "source": source.to_dict(),
        "binding_digest": binding.digest,
        "daily_identity": binding.partition.artifact.to_dict(),
        "window_ns": [window.pre_open, window.core_open, window.core_close, window.post_close],
        "qa_bits": minute.FLAGS,
    }
    return minute._SCHEMA.with_metadata({"s13_full": _json(lineage)})


def _discard_partial(stores, day, binding):
    root = stores.root(day.store)
    tmp = safe_relative_path(root, _relative(day, binding.digest) + ".s13-partial")
    if tmp.exists():  # Exact reserved filename only, under the single-worker lock.
        if not stat.S_ISREG(tmp.lstat().st_mode) or _device(tmp) != _device(root):
            raise ValueError("unrecognized S13 partial file")
        tmp.unlink()
        _fsync_directory(tmp.parent)


class _BudgetedSink:
    """Check actual space on both devices *before* each unbuffered Parquet write."""

    def __init__(self, file: BinaryIO, stores: Stores, label: str):
        self.file, self.stores, self.label = file, stores, label

    @property
    def closed(self):
        return self.file.closed

    def tell(self):
        return self.file.tell()

    def write(self, chunk):
        self.stores.guard({self.label: len(chunk)})
        wrote = self.file.write(chunk)
        if wrote != len(chunk):
            raise OSError(errno.ENOSPC, "short S13 Parquet write")
        return wrote


def _build_day(stores: Stores, day: Day, binding) -> dict:
    if binding.session != day.session or binding.partition is None:
        raise ValueError(f"missing exact daily identity: {day.session}")
    source = read_sip_aggregate_manifest(
        stores.data,
        _source_manifest(day.session),
        FlatFileDataset.MINUTE_AGGREGATES,
        check_source_content=False,
    )
    if source.source_artifact != day.source or source.manifest_artifact.sha256 != day.manifest_sha:
        raise ValueError(f"minute source changed from the frozen audit: {day.session}")
    window = minute.SessionWindow.for_session(day.session)
    if source.completed_at_utc.timestamp() * 1e9 < window.post_close:
        raise ValueError("minute source captured before the end of the reference window")
    relative = _relative(day, binding.digest)
    root = stores.root(day.store)
    path = safe_relative_path(root, relative)
    tmp = safe_relative_path(root, relative + ".s13-partial")
    path.parent.mkdir(parents=True, exist_ok=True)
    if _device(path.parent) != _device(root):
        raise ValueError("minute output path mounted on the wrong volume")
    _discard_partial(stores, day, binding)
    raw, _ = minute._read_minute_source(stores.data, day.source)
    ids = binding.resolve(stores.data, set(raw["ticker"].drop_nulls().unique().to_list()))
    bars = minute._materialize(raw, day.session, window, ids, binding.missing_status)
    summary = minute._summary(bars)
    if (
        summary["rows"],
        summary["tickers"],
        summary["source_duplicate_groups"],
        summary["conflicting_source_duplicate_groups"],
    ) != (day.rows, day.tickers, day.duplicate_keys, day.conflicting_keys):
        raise ValueError(
            f"S13 source counts/duplicate keys differ from independent audit: {day.session}"
        )
    schema = _schema(day, binding, source, window)
    if path.exists():
        # Crash after the final link but before the SQLite commit: authenticate, never overwrite.
        minute._verify_candidate(path, schema, raw, bars)
    else:
        try:
            with tmp.open("xb", buffering=0) as fh:
                minute._write_candidate(_BudgetedSink(fh, stores, day.store), bars, schema)
                os.fchmod(fh.fileno(), 0o444)
                os.fsync(fh.fileno())
            minute._verify_candidate(tmp, schema, raw, bars)
            stores.guard()
            os.link(tmp, path)  # No replace, no cross-filesystem copy.
            _fsync_directory(path.parent)
        finally:
            tmp.unlink(missing_ok=True)
    return {
        "session": day.session.isoformat(),
        "store": day.store,
        "path": relative,
        "sha256": sha256_file(path),
        "bytes": path.stat().st_size,
        "summary": summary,
        "binding_digest": binding.digest,
        "source_sha256": day.source.sha256,
        "source_manifest_sha256": day.manifest_sha,
    }


def _completed(stores: Stores, db, calendar: Mapping[str, Day], snapshot) -> dict:
    receipts = {}
    for session, blob, digest in db.execute(
        "SELECT session,receipt,sha FROM days ORDER BY session"
    ):
        if session not in calendar or hashlib.sha256(blob).hexdigest() != digest:
            raise ValueError("invalid S13 checkpoint session or receipt checksum")
        day, record = calendar[session], json.loads(blob)
        binding = snapshot.bind(day.session)
        rel = _relative(day, binding.digest)
        if (
            record["session"],
            record["store"],
            record["path"],
            record["binding_digest"],
            record["source_sha256"],
            record["source_manifest_sha256"],
            record["summary"]["rows"],
        ) != (
            session,
            day.store,
            rel,
            binding.digest,
            day.source.sha256,
            day.manifest_sha,
            day.rows,
        ):
            raise ValueError(f"wrong checkpoint identity or routing: {session}")
        root = stores.root(day.store)
        path = safe_relative_path(root, rel)
        if (
            not path.is_file()
            or _device(path) != _device(root)
            or (path.stat().st_size != record["bytes"] or sha256_file(path) != record["sha256"])
        ):
            raise ValueError(f"checkpoint output missing or changed: {session}")
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != day.rows or not parquet.schema_arrow.equals(minute._SCHEMA):
            raise ValueError(f"checkpoint Parquet row count or schema differs: {session}")
        receipts[session] = record
    return receipts


def _state(db, state, detail=""):
    with db:
        db.execute("UPDATE job SET state=?,detail=? WHERE id=1", (state, detail))


def _save(db, receipt):
    blob = _json(receipt)
    with db:
        db.execute(
            "INSERT INTO days VALUES (?,?,?)",
            (receipt["session"], blob, hashlib.sha256(blob).hexdigest()),
        )


def _result(state, receipts, count, **more):
    return {
        "state": state,
        "completed_sessions": len(receipts),
        "planned_sessions": count,
        "rows": sum(r["summary"]["rows"] for r in receipts.values()),
        "bytes_by_store": {
            v: sum(r["bytes"] for r in receipts.values() if r["store"] == v) for v in FLOORS
        },
        **more,
    }


def _out_of_space(exc: Exception) -> bool:
    return (
        isinstance(exc, SpacePause)
        or (isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT))
        or (
            isinstance(exc, sqlite3.Error)
            and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL
        )
    )


def build_full(stores: Stores, *, probe: bool = False, progress: Callable | None = None) -> dict:
    stores.validate()
    days = _inventory(stores.data)
    calendar = {d.session.isoformat(): d for d in days}
    receipts = {}
    try:
        if not stores.control.exists():
            stores.guard()
        with _locked(stores.control):
            if not safe_relative_path(stores.control, "checkpoint.sqlite3").exists():
                stores.guard()
            plan, snapshot = _plan(stores, len(days))
            with _checkpoint(stores, stable_digest(plan)) as db:
                probe_dates = {
                    max(d.session for d in days if d.store == "system"),
                    min(d.session for d in days if d.store == "data"),
                }
                try:
                    previous_state, detail = db.execute(
                        "SELECT state,detail FROM job WHERE id=1"
                    ).fetchone()
                    if previous_state == "running" and detail in calendar:
                        day = calendar[detail]
                        _discard_partial(stores, day, snapshot.bind(day.session))
                    receipts = _completed(stores, db, calendar, snapshot)
                    remaining = [d for d in days if d.session.isoformat() not in receipts]
                    estimates = Counter()
                    for d in remaining:
                        estimates[d.store] += d.forecast
                    if remaining:
                        stores.guard(estimates)
                    new = 0
                    for day in remaining:
                        if probe and day.session not in probe_dates:
                            continue
                        stores.guard({day.store: day.forecast})
                        _state(db, "running", day.session.isoformat())
                        receipt = _build_day(stores, day, snapshot.bind(day.session))
                        stores.guard()
                        _save(db, receipt)
                        receipts[receipt["session"]] = receipt
                        new += 1
                        if progress and (new == 1 or new % 25 == 0):
                            progress(
                                _result(
                                    "running", receipts, len(days), last_session=receipt["session"]
                                )
                            )
                    if len(receipts) != len(days):
                        if not probe:
                            raise ValueError("S13 Full did not reconcile all source sessions")
                        _state(db, "probe_verified")
                        return _result("probe_verified", receipts, len(days), new_sessions=new)
                    result = _result("full_ready", receipts, len(days))
                    document = {
                        "plan": plan,
                        **result,
                        "partitions": [receipts[s] for s in sorted(receipts)],
                    }
                    content = _json(document)
                    target = safe_relative_path(stores.control, "FULL_READY.json")
                    if not target.exists():
                        stores.guard({"data": len(content)})
                    pin = write_bytes_immutable(stores.data, target, content)
                    if previous_state != "full_ready":
                        stores.guard()
                        _state(db, "full_ready")
                    return {**result, "manifest": pin, "new_sessions": new}
                except Exception as exc:
                    # A diagnostic must not consume the reserve or obscure the actual error.
                    if shutil.disk_usage(stores.data).free > FLOORS["data"] + 1024**2:
                        with suppress(OSError, sqlite3.Error):
                            _state(db, "paused_space" if _out_of_space(exc) else "failed", str(exc))
                    raise
    except (SpacePause, OSError, sqlite3.Error) as exc:
        if not _out_of_space(exc):
            raise
        saved = full_status(stores.data)
        return {
            **_result("paused_space", receipts, len(days)),
            **saved,
            "state": "paused_space",
            "reason": str(exc),
            "planned_sessions": len(days),
        }


def full_status(data_root: Path) -> dict:
    path = safe_relative_path(data_root, f"{CONTROL}/checkpoint.sqlite3")
    if not path.exists():
        return {"state": "not_started", "completed_sessions": 0}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        state, detail = db.execute("SELECT state,detail FROM job WHERE id=1").fetchone()
        receipts = {
            s: json.loads(blob) for s, blob in db.execute("SELECT session,receipt FROM days")
        }
    plan = json.loads(safe_relative_path(data_root, f"{CONTROL}/plan.json").read_bytes())
    # If the data disk was too full to persist a pause note, report the live gate without writing.
    if state in ("running", "started", "probe_verified"):
        stores = Stores(data_root, Path(plan["system_root"]))
        try:
            stores.guard()
        except SpacePause as exc:
            state, detail = "paused_space", str(exc)
    return _result(state, receipts, plan["planned_sessions"], detail=detail)
