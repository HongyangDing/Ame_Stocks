from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from types import SimpleNamespace

import polars as pl
import pyarrow as pa
import pytest
from test_silver_s11_day_bars import _daily_member, _daily_snapshot, _write_membership

from ame_stocks_api.cli import silver_minute_bars as cli
from ame_stocks_api.flatfiles.plan import FlatFileDataset, FlatFileObject
from ame_stocks_api.silver import s13_minute_bars as minute
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s11_day_bars import S11DayBarError, read_sip_aggregate_manifest
from ame_stocks_api.silver.s75_daily_identity import DailyIdentity

HALF = date(2024, 11, 29)
NORMAL = date(2026, 7, 9)
HEADER = "ticker,volume,open,close,high,low,window_start,transactions"
ONE_MINUTE = 60 * 10**9
KNOWN = DailyIdentity("matched_s7_5_daily", asset_id="asset", available_session=date(2026, 8, 21))


@pytest.fixture(autouse=True)
def enough_scratch_space(monkeypatch):
    monkeypatch.setattr(minute.shutil, "disk_usage", lambda _: SimpleNamespace(free=80 * 1024**3))


def write_minute(root, session, lines, *, header=HEADER):
    item = FlatFileObject(FlatFileDataset.MINUTE_AGGREGATES, session)
    payload = (header + "\n" + "\n".join(lines) + "\n").encode()
    content = gzip.compress(payload, mtime=0)
    path = f"bronze/massive/flatfiles/{item.object_key}"
    pin = ArtifactPin(path, hashlib.sha256(content).hexdigest(), len(content))
    raw = root / path
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(content)
    manifest = root / f"manifests/massive/flatfiles/minute_aggregates/{session}.json"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    when = "2026-08-21T21:30:00+00:00"
    manifest.write_text(
        json.dumps(
            {
                "bucket": "flatfiles",
                "completed_at": when,
                "created_at": when,
                "updated_at": when,
                "dataset": "minute_aggregates",
                "endpoint": "https://files.massive.com",
                "object_id": item.object_id,
                "object_key": item.object_key,
                "session_date": session.isoformat(),
                "status": "complete",
                "partial_bytes": 0,
                "flat_file_manifest_schema_version": 1,
                "remote": {"content_length": len(content), "etag": "test", "last_modified": when},
                "output": {"csv_header": HEADER.split(","), **pin.to_dict()},
            }
        )
    )
    return manifest, pin, len(payload)


def line(ticker, ns, volume="12.5", close="10.25", transactions="7"):
    return f"{ticker},{volume},10,{close},11,9,{ns},{transactions}"


def frames(tmp_path, lines, ids=None, session=HALF):
    _, pin, size = write_minute(tmp_path, session, lines)
    raw, csv_bytes = minute._read_minute_source(tmp_path, pin, block_size=128)
    assert csv_bytes == size
    bars = minute._materialize(
        raw,
        session,
        minute.SessionWindow.for_session(session),
        ids if ids is not None else {"AAA": KNOWN},
        "no_s7_5_membership",
    )
    return raw, bars


@pytest.mark.parametrize(
    ("session", "open_hour", "close_hour", "minutes"), [(NORMAL, 13, 20, 390), (HALF, 14, 18, 210)]
)
def test_calendar_boundaries_sparse_rth_indices_and_exact_utc(
    tmp_path, session, open_hour, close_hour, minutes
):
    window = minute.SessionWindow.for_session(session)
    for hour, minute_, ns in [
        (open_hour, 30, window.core_open),
        (close_hour, 0, window.core_close),
    ]:
        assert datetime.fromtimestamp(ns // 10**9, UTC) == datetime(
            session.year, session.month, session.day, hour, minute_, tzinfo=UTC
        )
    times = [
        window.pre_open - ONE_MINUTE,
        window.pre_open,
        window.core_open - ONE_MINUTE,
        window.core_open,
        window.core_close - ONE_MINUTE,
        window.core_close,
        window.post_close - ONE_MINUTE,
        window.post_close,
        window.next_day,
        window.core_open + 1,
        "",
    ]
    _, bars = frames(tmp_path, [line("AAA", t) for t in times], session=session)
    ordered = bars.sort("source_row_ordinal")
    assert ordered["session_segment"].to_list() == [
        "outside",
        "pre",
        "pre",
        "rth",
        "rth",
        "post",
        "post",
        "outside",
        "outside",
        "rth",
        "outside",
    ]
    assert ordered["minute_index"].to_list() == [
        None,
        None,
        None,
        0,
        minutes - 1,
        None,
        None,
        None,
        None,
        None,
        None,
    ]
    assert bars["is_half_day"].unique().to_list() == [session == HALF]
    assert ordered["s13_research_bar_eligible"].to_list() == [
        False,
        True,
        True,
        True,
        True,
        True,
        True,
        False,
        False,
        False,
        False,
    ]
    assert ordered["bar_start_utc"].cast(pl.Int64).to_list() == [*times[:-1], None]
    assert minute._summary(bars)["observed_rth_minute_indices"] == 2


def test_keys_across_batches_case_sort_and_null_not_zero(tmp_path, monkeypatch):
    n = minute.SessionWindow.for_session(HALF).core_open
    ids = {
        "AAA": KNOWN,
        "BBB": KNOWN,
        "aaa": replace(KNOWN, asset_id="earlier"),
        "ZZZ": replace(KNOWN, asset_id="aaa"),
    }
    lines = [
        line("AAA", n),
        line("aaa", n, volume="0"),
        line("NA", n),
        line("ZZZ", n + ONE_MINUTE),
        line("BBB", n),
        line("AAA", n, close="10.33"),
        line("AAA", n + ONE_MINUTE, volume=""),
        line("AAA", n + 3 * ONE_MINUTE),
        line("BBB", n + 4 * ONE_MINUTE),
        line("BBB", n + 4 * ONE_MINUTE),
        line("AAA", n + 5 * ONE_MINUTE, close="NaN"),
        line("AAA", n + 6 * ONE_MINUTE, transactions="-1"),
        line("AAA", n + 7 * ONE_MINUTE, close="99"),
    ]
    raw, bars = frames(tmp_path, lines, ids)
    assert bars["source_row_ordinal"].to_list() == [3, 0, 5, 4, 6, 7, 8, 9, 10, 11, 12, 1, 2]
    by_source = bars.sort("source_row_ordinal")
    assert by_source["s13_research_bar_eligible"].to_list() == [
        False,
        True,
        False,
        True,
        False,
        False,
        False,
        True,
        False,
        False,
        False,
        False,
        False,
    ]
    assert by_source["volume"].to_list()[6] is None
    assert by_source.row(1, named=True)["volume"] == 0.0
    assert by_source.row(2, named=True)["ticker_at_source"] == "NA"
    assert by_source.row(2, named=True)["identity_link_status"] == "no_s7_5_membership"
    assert by_source.row(0, named=True)["identity_available_session"] == date(2026, 8, 21)
    summary = minute._summary(bars)
    assert summary["source_duplicate_groups"] == 2
    assert summary["conflicting_source_duplicate_groups"] == 1
    assert summary["qa_rows"] == {
        "bad_market_value": 4,
        "duplicate_asset_minute": 5,
        "duplicate_source_minute": 4,
        "invalid_timestamp": 0,
        "outside_reference_window": 0,
        "unresolved_identity": 1,
    }
    monkeypatch.setattr(minute, "_ROW_GROUP", 2)
    path = tmp_path / "candidate.parquet"
    minute._write_candidate(path, bars, minute._SCHEMA)
    minute._verify_candidate(path, minute._SCHEMA, raw, bars)


@pytest.mark.parametrize(
    ("field", "message"),
    [("close", "market data"), ("minute_index", "derived"), ("source_row_ordinal", "ordinals")],
)
def test_round_trip_rejects_lost_values_modified_index_or_repeated_ordinals(
    tmp_path, field, message
):
    n = minute.SessionWindow.for_session(HALF).core_open
    raw, bars = frames(tmp_path, [line("AAA", n), line("AAA", n)])
    changed = bars.with_columns(pl.lit(0).cast(bars.schema[field]).alias(field))
    path = tmp_path / "candidate.parquet"
    if field == "minute_index":
        changed = changed.with_columns(pl.lit(1, dtype=pl.Int16).alias(field))
    minute._write_candidate(path, changed, minute._SCHEMA)
    with pytest.raises(ValueError, match=message):
        minute._verify_candidate(
            path, minute._SCHEMA, raw, changed if field == "source_row_ordinal" else bars
        )


def test_pilot_pins_exact_date_and_cleans_scratch_even_on_error(tmp_path, monkeypatch, capsys):
    m1 = _daily_member("AAA")
    m2 = _daily_member("AAA", asset_id="reused-different-asset")
    first = _write_membership(tmp_path, HALF, m1)
    later = _write_membership(tmp_path, NORMAL, m2)
    current = _daily_snapshot(first, later)
    monkeypatch.setattr(minute, "load_daily_identity_snapshot", lambda _: current)
    expected = {}
    for s, member, part in ((HALF, m1, first), (NORMAL, m2, later)):
        _, pin, size = write_minute(
            tmp_path, s, [line("AAA", minute.SessionWindow.for_session(s).core_open)]
        )
        expected[s] = (member["asset_id"], part.artifact, pin, size)
    seen = []
    original = minute._verify_candidate

    def verify(path, schema, raw, bars):
        seen.append(bars["asset_id"].item())
        original(path, schema, raw, bars)

    monkeypatch.setattr(minute, "_verify_candidate", verify)
    (tmp_path / "staging/silver").mkdir(parents=True)
    before = sorted(tmp_path.rglob("*"))
    for day in (HALF, NORMAL, HALF):
        assert cli.main(["pilot", "--data-root", str(tmp_path), "--session", day.isoformat()]) == 0
        result = json.loads(capsys.readouterr().out)
        asset, identity_pin, source_pin, csv_size = expected[day]
        assert seen[-1] == asset
        assert result["lineage"]["daily_identity"] == identity_pin.to_dict()
        assert result["lineage"]["source"]["source_artifact"] == source_pin.to_dict()
        assert result["csv_bytes"] == csv_size
        assert result["temporary_peak_file_bytes"] == result["parquet_bytes"] > 0
        assert result["summary"]["research_bar_rows"] == 1
        assert result["state"] == "pilot_verified_not_published"
        assert sorted(tmp_path.rglob("*")) == before

    def fail(*_):
        raise ValueError("simulated verification failure")

    monkeypatch.setattr(minute, "_verify_candidate", fail)
    with pytest.raises(ValueError, match="verification failure"):
        minute.run_minute_pilot(tmp_path, NORMAL)
    assert sorted(tmp_path.rglob("*")) == before


def test_source_integrity_and_no_substitution(tmp_path, monkeypatch):
    ns = minute.SessionWindow.for_session(HALF).core_open
    file, pin, _ = write_minute(tmp_path, HALF, [line("AAA", ns)])
    with pytest.raises(S11DayBarError, match="namespace"):
        read_sip_aggregate_manifest(
            tmp_path, file.relative_to(tmp_path).as_posix(), FlatFileDataset.DAY_AGGREGATES
        )
    with pytest.raises(ValueError, match="differ from the manifest"):
        minute._read_minute_source(tmp_path, replace(pin, sha256="0" * 64))
    _, wrong_header, _ = write_minute(
        tmp_path, HALF, [line("AAA", ns)], header=HEADER.replace("open,close", "close,open")
    )
    with pytest.raises(ValueError, match="header"):
        minute._read_minute_source(tmp_path, wrong_header)
    _, invalid, _ = write_minute(tmp_path, HALF, [line("AAA", ns, transactions="not-a-number")])
    with pytest.raises(pa.ArrowInvalid):
        minute._read_minute_source(tmp_path, invalid)
    monkeypatch.setattr(
        minute,
        "load_daily_identity_snapshot",
        lambda _: _daily_snapshot(_write_membership(tmp_path, NORMAL, _daily_member("AAA"))),
    )
    with pytest.raises(ValueError, match="no same-session"):
        minute.run_minute_pilot(tmp_path, HALF)
    with pytest.raises(ValueError, match="not an XNYS session"):
        minute.run_minute_pilot(tmp_path, date(2024, 11, 28))
    with pytest.raises(SystemExit):
        cli.main(["build", "--data-root", str(tmp_path)])


def test_empty_ticker_numeric_null_and_low_disk_do_not_create_fake_bars(tmp_path, monkeypatch):
    ns = minute.SessionWindow.for_session(HALF).core_open
    raw, bars = frames(tmp_path, [line("", ns), line("null", ns, volume="null")], {})
    assert raw["ticker"].to_list() == [None, "null"]
    assert minute._summary(bars)["research_bar_rows"] == 0
    assert minute._summary(bars)["tickers"] == 1
    assert minute._summary(bars)["finite_volume_per_ticker_min_median_max"] == [None, None, None]
    monkeypatch.setattr(minute.shutil, "disk_usage", lambda _: SimpleNamespace(free=40 * 1024**3))
    monkeypatch.setattr(minute, "_read_minute_source", lambda *_: pytest.fail("opened gzip"))
    with pytest.raises(ValueError, match="40 GiB"):
        minute.run_minute_pilot(tmp_path, HALF)
    assert not list((tmp_path / "staging/silver").iterdir())
