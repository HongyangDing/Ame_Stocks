from __future__ import annotations

import json
from contextlib import closing
from datetime import date
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from test_silver_s11_day_bars import _daily_member, _daily_snapshot, _write_membership
from test_silver_s13_minute_bars import line, write_minute

from ame_stocks_api.artifacts import sha256_file
from ame_stocks_api.cli import silver_minute_bars as cli
from ame_stocks_api.silver import s13_full as full
from ame_stocks_api.silver.s11_day_bars import S11DayBarError


@pytest.fixture
def setup(tmp_path, monkeypatch):
    stores = full.Stores(tmp_path / "data", tmp_path / "system")
    stores.data.mkdir()
    stores.system.mkdir()
    days, identities = [], []
    for session in (date(2022, 2, 25), full.SPLIT, date(2022, 3, 1), date(2022, 3, 2)):
        ns = full.minute.SessionWindow.for_session(session).core_open
        manifest, pin, _ = write_minute(stores.data, session, [line("X", ns), line("Y", ns)])
        days.append(full.Day(session, sha256_file(manifest), pin, 2, 2, 0, 0))
        identities.append(
            _write_membership(stores.data, session, _daily_member("X", asset_id=str(session)))
        )
    original = _daily_snapshot(*identities)
    current = [original]
    holds = {s: 100 * 1024**3 for s in full.FLOORS}
    calls = []

    def read(root, pin, **kwargs):
        calls.append(pin.path)
        return parse(root, pin, **kwargs)

    def space(path):
        return SimpleNamespace(free=holds["data" if path.is_relative_to(stores.data) else "system"])

    parse = full.minute._read_minute_source
    monkeypatch.setattr(full.minute, "_read_minute_source", read)
    monkeypatch.setattr(full.shutil, "disk_usage", space)
    monkeypatch.setattr(full, "_device", lambda p: 2 if p.is_relative_to(stores.data) else 1)
    monkeypatch.setattr(full, "_inventory", lambda _: tuple(days))
    monkeypatch.setattr(
        full,
        "load_daily_identity_snapshot",
        lambda _, pin: current[0] if pin is None else {original.marker: original}[pin],
    )
    marker = stores.data / "manifests/silver/existing/CURRENT.json"
    marker.parent.mkdir(parents=True)
    marker.write_bytes(b"do not change")
    return SimpleNamespace(
        stores=stores,
        days=days,
        holds=holds,
        calls=calls,
        original=original,
        current=current,
        marker=marker,
    )


def test_split_probe_restart_idempotence_lineage_and_no_publish(setup):
    a = setup
    stores = a.stores
    assert full.full_status(stores.data)["state"] == "not_started"
    assert not stores.control.exists()
    first = full.build_full(stores, probe=True)
    assert (first["state"], first["completed_sessions"], first["new_sessions"]) == (
        "probe_verified",
        2,
        2,
    )
    assert a.calls == [d.source.path for d in a.days[1:3]]
    a.current[0] = _daily_snapshot(label="advanced-elsewhere")
    assert full.build_full(stores, probe=True)["new_sessions"] == 0
    assert len(a.calls) == 2
    assert not (stores.control / "FULL_READY.json").exists()
    completed = full.build_full(stores)
    assert (completed["state"], completed["completed_sessions"], completed["rows"]) == (
        "full_ready",
        4,
        8,
    )
    assert a.calls[2:] == [a.days[0].source.path, a.days[-1].source.path]
    path = stores.data / completed["manifest"]["path"]
    prod = json.loads(path.read_bytes())
    assert prod["plan"]["identity_marker"] == a.original.marker.to_dict()
    for rec, day in zip(prod["partitions"], a.days, strict=True):
        p = stores.root(day.store) / rec["path"]
        assert rec["store"] == day.store and sha256_file(p) == rec["sha256"]
        assert not (
            stores.root("data" if day.store == "system" else "system") / rec["path"]
        ).exists()
        table = pq.ParquetFile(p).read()
        assert table["asset_id"].to_pylist() == [str(day.session), None]
        assert table["s13_research_bar_eligible"].to_pylist() == [True, False]
        assert rec["summary"]["segments"] == {"rth": 2}
        assert (
            dict(json.loads(table.schema.metadata[b"s13_full"])["source"]["source_artifact"])
            == day.source.to_dict()
        )
    before = (path.read_bytes(), path.stat().st_mtime_ns)
    a.holds["system"] = full.FLOORS["system"]
    assert full.build_full(stores)["new_sessions"] == 0 and len(a.calls) == 4
    assert full.full_status(stores.data)["state"] == "full_ready"
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before
    assert list(stores.data.rglob("CURRENT.json")) == [a.marker]
    assert a.marker.read_bytes() == b"do not change"


@pytest.mark.parametrize("label", ["system", "data"])
def test_each_real_floor_pauses_before_input_and_resumes_without_losing_days(setup, label, capsys):
    a = setup
    a.holds[label] = full.FLOORS[label]
    cmd = ["build", "--data-root", str(a.stores.data), "--system-root", str(a.stores.system)]
    assert cli.main(cmd) == 75
    assert json.loads(capsys.readouterr().out)["state"] == "paused_space"
    assert not a.calls and not a.stores.control.exists()
    a.holds[label] += 1024**3
    assert full.build_full(a.stores, probe=True)["completed_sessions"] == 2
    a.holds[label] = full.FLOORS[label]
    assert full.build_full(a.stores)["completed_sessions"] == 2 and len(a.calls) == 2
    assert full.full_status(a.stores.data)["state"] == "paused_space"
    a.holds[label] += 1024**3
    assert full.build_full(a.stores)["new_sessions"] == 2


def test_projection_fails_before_gzip_and_layout_requires_distinct_devices(setup, monkeypatch):
    a = setup
    a.holds["system"] = full.FLOORS["system"] + full.MARGIN + a.days[0].forecast
    assert full.build_full(a.stores)["state"] == "paused_space" and not a.calls
    monkeypatch.setattr(full, "_device", lambda _: 1)
    with pytest.raises(ValueError, match="distinct"):
        full.build_full(a.stores)


def test_other_volume_fills_during_real_parquet_write(setup, monkeypatch):
    a = setup
    original = full._BudgetedSink.write
    counts = []

    def on_write(self, chunk):
        counts.append(len(chunk))
        if len(counts) == 2:
            assert self.label == "system"
            a.holds["data"] = full.FLOORS["data"] + 1024**2 + 1
        return original(self, chunk)

    monkeypatch.setattr(full._BudgetedSink, "write", on_write)
    result = full.build_full(a.stores)
    assert result["state"] == "paused_space" and result["completed_sessions"] == 0
    assert "data" in result["reason"] and len(counts) >= 2
    assert full.full_status(a.stores.data)["state"] == "paused_space"
    assert not list(a.stores.system.rglob("bars.parquet*"))
    a.holds["data"] += 1024**3
    assert full.build_full(a.stores)["state"] == "full_ready"


def test_crash_after_final_link_rechecks_orphan_without_replacing_it(setup, monkeypatch):
    a = setup
    save = full._save

    def interrupt(*_):
        raise RuntimeError("simulated interruption after link")

    monkeypatch.setattr(full, "_save", interrupt)
    with pytest.raises(RuntimeError, match="after link"):
        full.build_full(a.stores)
    (p,) = a.stores.system.rglob("bars.parquet")
    stamp = p.stat().st_ino, p.stat().st_mtime_ns, sha256_file(p)
    assert full.full_status(a.stores.data)["state"] == "failed"
    assert full.full_status(a.stores.data)["completed_sessions"] == 0
    monkeypatch.setattr(full, "_save", save)
    assert full.build_full(a.stores)["new_sessions"] == 4
    assert (p.stat().st_ino, p.stat().st_mtime_ns, sha256_file(p)) == stamp


def test_abrupt_process_exit_recovers_only_exact_pending_scratch(setup):
    a = setup
    full.build_full(a.stores, probe=True)
    day = a.days[0]
    relative = full._relative(day, a.original.bind(day.session).digest)
    p = a.stores.system / (relative + ".s13-partial")
    p.parent.mkdir(parents=True)
    p.write_bytes(b"interrupted")
    neighbor = p.parent / "other.s13-partial"
    neighbor.write_bytes(b"untouched")
    with closing(full.sqlite3.connect(a.stores.control / "checkpoint.sqlite3")) as db:
        full._state(db, "running", day.session.isoformat())
    a.holds["system"] = full.FLOORS["system"]
    assert full.build_full(a.stores)["state"] == "paused_space"
    assert not p.exists() and neighbor.read_bytes() == b"untouched"
    a.holds["system"] += 1024**3
    assert full.build_full(a.stores)["new_sessions"] == 2


def test_bad_old_partition_cannot_complete(setup):
    a = setup
    full.build_full(a.stores, probe=True)
    (p,) = a.stores.system.rglob("bars.parquet")
    p.chmod(0o600)
    p.write_bytes(b"changed")
    with pytest.raises(ValueError, match="missing or changed"):
        full.build_full(a.stores)
    assert p.read_bytes() == b"changed"
    assert len(a.calls) == 2 and not (a.stores.control / "FULL_READY.json").exists()


def test_changed_source_stops_before_checkpoint(setup):
    a = setup
    pin = a.days[0].source
    with (a.stores.data / pin.path).open("ab") as fh:
        fh.write(b"wrong")
    with pytest.raises(S11DayBarError, match="source differs from manifest"):
        full.build_full(a.stores)
    assert full.full_status(a.stores.data)["completed_sessions"] == 0
    assert not list(a.stores.system.rglob("bars.parquet*"))


def test_second_worker_cannot_claim_the_same_days(setup):
    a = setup
    with full._locked(a.stores.control), pytest.raises(ValueError, match="another S13 worker"):
        full.build_full(a.stores)
    assert not a.calls
