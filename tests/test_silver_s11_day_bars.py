from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ame_stocks_api.cli import silver_day_bars as cli
from ame_stocks_api.flatfiles.plan import FlatFileDataset, FlatFileObject
from ame_stocks_api.silver import external_figi_resolution as figi
from ame_stocks_api.silver import s11_daily_release as daily
from ame_stocks_api.silver import s11_day_bars as day_bars
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_i3_contract import I3_V2_CONTRACTS
from ame_stocks_api.silver.incremental_i3_production_contract import I3ProductionPartitionPin
from ame_stocks_api.silver.s8_ipos import AliasIdentityInterval, S75IdentitySnapshot
from ame_stocks_api.silver.s11_day_bar_contract import PROVIDER_DAY_FLAT_CONTRACT
from ame_stocks_api.silver.s11_day_bars import (
    S11DayBarError,
    build_s11_day_bars,
    load_flat_day_source_inventory,
    verify_s11_day_bars,
)
from ame_stocks_api.silver.s75_daily_identity import DailyIdentitySnapshot

CAPTURE = datetime(2026, 8, 20, 18, 0, tzinfo=UTC)
NEW_YORK = ZoneInfo("America/New_York")


def _pin(path: str, salt: str) -> ArtifactPin:
    return ArtifactPin(path, hashlib.sha256(salt.encode()).hexdigest(), 10)


def _alias(
    ticker: str,
    *,
    asset_token: str | None = None,
    version_token: str | None = None,
    eligible: bool = True,
) -> AliasIdentityInterval:
    asset = asset_token or ticker
    version = version_token or ticker
    return AliasIdentityInterval(
        ticker=ticker,
        valid_from_session=date(2016, 7, 11),
        valid_through_session=date(2026, 7, 10),
        asset_id=hashlib.sha256(f"asset:{asset}".encode()).hexdigest(),
        canonical_composite_figi=f"BBG{hashlib.sha256(asset.encode()).hexdigest()[:9].upper()}",
        share_class_id=hashlib.sha256(f"share:{asset}".encode()).hexdigest(),
        canonical_share_class_figi=None,
        issuer_id=None,
        alias_segment_id=hashlib.sha256(f"segment:{version}".encode()).hexdigest(),
        alias_resolution_version_id=hashlib.sha256(f"version:{version}".encode()).hexdigest(),
        identity_evidence_available_session=date(2026, 8, 21),
        backtest_identity_eligible=eligible,
    )


def _snapshot(*aliases: AliasIdentityInterval, marker: str = "marker") -> S75IdentitySnapshot:
    return S75IdentitySnapshot(
        marker_artifact=_pin("controls/s75.json", marker),
        marker_id=hashlib.sha256(f"marker-id:{marker}".encode()).hexdigest(),
        terminal_session=date(2026, 7, 10),
        coverage_start_session=date(2016, 7, 11),
        completion_available_session=date(2026, 8, 21),
        native_release_id=hashlib.sha256(b"native").hexdigest(),
        external_figi_resolution_id=None,
        alias_segment_artifacts=(_pin("silver/ticker-alias.parquet", marker),),
        aliases=tuple(aliases),
    )


def _patch_snapshot(
    monkeypatch: pytest.MonkeyPatch,
    snapshot: S75IdentitySnapshot,
) -> None:
    monkeypatch.setattr(day_bars, "_load_identity_snapshot", lambda *_args, **_kwargs: snapshot)


def _midnight_ns(value: date) -> int:
    return int(datetime(value.year, value.month, value.day, tzinfo=NEW_YORK).timestamp()) * 10**9


def _row(
    ticker: str,
    session: date,
    *,
    window_start: int | None = None,
    open_: float = 10.0,
    high: float = 11.0,
    low: float = 9.0,
    close: float = 10.5,
    volume: float = 100.0,
    transactions: int = 5,
) -> dict[str, object]:
    return {
        "ticker": ticker,
        "volume": volume,
        "open": open_,
        "close": close,
        "high": high,
        "low": low,
        "window_start": _midnight_ns(session) if window_start is None else window_start,
        "transactions": transactions,
    }


def _write_flat_day(
    root: Path,
    session: date,
    rows: list[dict[str, object]],
    *,
    capture: datetime = CAPTURE,
) -> tuple[Path, Path]:
    columns = (
        "ticker",
        "volume",
        "open",
        "close",
        "high",
        "low",
        "window_start",
        "transactions",
    )
    lines = [",".join(columns) + "\n"]
    for row in rows:
        lines.append(",".join(str(row[column]) for column in columns) + "\n")
    compressed = gzip.compress("".join(lines).encode(), compresslevel=9, mtime=0)
    item = FlatFileObject(FlatFileDataset.DAY_AGGREGATES, session)
    relative = (
        f"bronze/massive/flatfiles/us_stocks_sip/day_aggs_v1/"
        f"{session.year:04d}/{session.month:02d}/{session.isoformat()}.csv.gz"
    )
    source = root / relative
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(compressed)
    checksum = hashlib.sha256(compressed).hexdigest()
    manifest = {
        "bucket": "flatfiles",
        "completed_at": capture.isoformat(),
        "created_at": (capture - timedelta(seconds=1)).isoformat(),
        "dataset": "day_aggregates",
        "endpoint": "https://files.massive.com",
        "flat_file_manifest_schema_version": 1,
        "object_id": item.object_id,
        "object_key": item.object_key,
        "output": {
            "bytes": len(compressed),
            "csv_header": list(columns),
            "path": relative,
            "sha256": checksum,
        },
        "partial_bytes": 0,
        "remote": {
            "content_length": len(compressed),
            "etag": "fixture-etag",
            "last_modified": (capture - timedelta(days=1)).isoformat(),
        },
        "session_date": session.isoformat(),
        "status": "complete",
        "updated_at": (capture + timedelta(seconds=1)).isoformat(),
    }
    manifest_path = root / "manifests/massive/flatfiles/day_aggregates" / f"{session}.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return manifest_path, source


def _output_rows(root: Path, result) -> list[dict[str, object]]:
    return pq.ParquetFile(root / result.partitions[0].artifact.path).read().to_pylist()


def test_contract_is_packaged_and_reproducible() -> None:
    assert PROVIDER_DAY_FLAT_CONTRACT.contract_id == (
        "d7f7b0b6f0e968f14d16ea24380324e4a34ab5dcb84137f0b2efb566fc801475"
    )
    assert len(PROVIDER_DAY_FLAT_CONTRACT.columns) == 30
    assert PROVIDER_DAY_FLAT_CONTRACT.primary_key == ("source_record_id",)


def test_build_retains_every_row_and_only_exposes_unique_valid_assets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2024, 6, 14)
    next_midnight = _midnight_ns(date(2024, 6, 17))
    _write_flat_day(
        tmp_path,
        session,
        [
            _row("AAA", session),
            _row("BBB", session),
            _row("CCC", session),
            _row("ETF", session),
            _row("BAD", session, window_start=next_midnight),
        ],
    )
    _patch_snapshot(
        monkeypatch,
        _snapshot(
            _alias("AAA", asset_token="COLLISION"),
            _alias("BBB", asset_token="COLLISION"),
            _alias("CCC"),
            _alias("BAD"),
        ),
    )

    result = build_s11_day_bars(tmp_path, now=datetime(2026, 9, 1, 4, tzinfo=UTC))
    rows = {row["ticker_at_source"]: row for row in _output_rows(tmp_path, result)}

    assert len(rows) == 5
    assert rows["CCC"]["s11_research_bar_eligible"] is True
    assert rows["CCC"]["row_disposition"] == "research_bar"
    assert rows["AAA"]["asset_session_key_unique"] is False
    assert rows["BBB"]["row_disposition"] == "identity_collision"
    assert rows["ETF"]["identity_link_status"] == "no_s7_5_alias"
    assert rows["ETF"]["asset_id"] is None
    assert rows["BAD"]["timestamp_status"] == "noncanonical_provider_timestamp"
    assert rows["BAD"]["observed_session_date_et"] == date(2024, 6, 17)
    assert rows["BAD"]["source_window_start_ns"] == next_midnight
    assert rows["BAD"]["row_disposition"] == "source_quality_quarantine"
    metrics = result.summary["metrics"]
    assert metrics["raw_asset_collision_rows"] == 2
    assert metrics["noncanonical_timestamp_rows"] == 1
    assert metrics["unresolved_identity_rows"] == 1
    assert metrics["research_bar_rows"] == 1
    assert result.summary["failed_check_count"] == 0
    assert result.summary["status"] == "warning"


def test_known_provider_timestamp_anomaly_is_flagged_without_correction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2019, 8, 12)
    wrong = _midnight_ns(date(2019, 8, 13))
    tickers = [f"T{index:02d}" for index in range(29)]
    _write_flat_day(
        tmp_path,
        session,
        [_row(ticker, session, window_start=wrong) for ticker in tickers],
    )
    _patch_snapshot(monkeypatch, _snapshot(*(_alias(ticker) for ticker in tickers)))

    result = build_s11_day_bars(tmp_path)
    rows = _output_rows(tmp_path, result)

    assert result.summary["metrics"]["noncanonical_timestamp_rows"] == 29
    assert not any(row["s11_research_bar_eligible"] for row in rows)
    assert {row["source_window_start_ns"] for row in rows} == {wrong}
    assert {row["row_disposition"] for row in rows} == {"source_quality_quarantine"}


def test_ambiguous_ineligible_duplicate_and_invalid_rows_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2024, 6, 14)
    _write_flat_day(
        tmp_path,
        session,
        [
            _row("AMB", session),
            _row("DUP", session),
            _row("DUP", session, close=10.7),
            _row("INV", session, high=8.0, low=9.0),
            _row("NOPE", session),
            _row("", session),
        ],
    )
    _patch_snapshot(
        monkeypatch,
        _snapshot(
            _alias("AMB", version_token="one"),
            _alias("AMB", version_token="two"),
            _alias("DUP"),
            _alias("INV"),
            _alias("NOPE", eligible=False),
        ),
    )

    result = build_s11_day_bars(tmp_path)
    rows = _output_rows(tmp_path, result)

    ambiguous = next(row for row in rows if row["ticker_at_source"] == "AMB")
    assert ambiguous["identity_link_status"] == "ambiguous_s7_5_alias"
    assert ambiguous["asset_id"] is None
    duplicate_rows = [row for row in rows if row["ticker_at_source"] == "DUP"]
    assert all(not row["source_ticker_key_unique"] for row in duplicate_rows)
    invalid = next(row for row in rows if row["ticker_at_source"] == "INV")
    assert invalid["market_values_valid"] is False
    assert "ohlc_invariant_failure" in invalid["qa_flags"]
    ineligible = next(row for row in rows if row["ticker_at_source"] == "NOPE")
    assert ineligible["identity_link_status"] == "ineligible_s7_5_alias"
    assert ineligible["asset_id"] is None
    empty_ticker = next(row for row in rows if row["ticker_at_source"] == "")
    assert "invalid_ticker" in empty_ticker["qa_flags"]
    assert empty_ticker["row_disposition"] == "source_quality_quarantine"
    assert not any(row["s11_research_bar_eligible"] for row in rows)


def test_build_is_idempotent_and_new_session_reuses_old_partition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_session = date(2024, 6, 14)
    second_session = date(2024, 6, 17)
    _write_flat_day(tmp_path, first_session, [_row("AAA", first_session)])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA"), _alias("BBB")))

    first = build_s11_day_bars(tmp_path, now=datetime(2026, 9, 1, 4, tzinfo=UTC))
    first_bytes = (tmp_path / first.partitions[0].artifact.path).read_bytes()
    reused = build_s11_day_bars(tmp_path)
    assert reused.reused is True
    assert reused.release_id == first.release_id

    _write_flat_day(tmp_path, second_session, [_row("BBB", second_session)])
    second = build_s11_day_bars(tmp_path, now=datetime(2026, 9, 2, 4, tzinfo=UTC))
    assert second.release_id != first.release_id
    assert second.partitions[0].partition_id == first.partitions[0].partition_id
    assert second.partitions[0].reused is True
    assert second.partitions[1].reused is False
    assert (tmp_path / first.partitions[0].artifact.path).read_bytes() == first_bytes


def test_unrelated_identity_snapshot_change_reuses_historical_partition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2024, 6, 14)
    _write_flat_day(tmp_path, session, [_row("AAA", session)])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA"), marker="first"))
    first = build_s11_day_bars(tmp_path, now=datetime(2026, 9, 1, 4, tzinfo=UTC))

    _patch_snapshot(
        monkeypatch,
        _snapshot(_alias("AAA"), _alias("UNRELATED"), marker="second"),
    )
    second = build_s11_day_bars(tmp_path, now=datetime(2026, 9, 2, 4, tzinfo=UTC))

    assert second.input_set_id != first.input_set_id
    assert second.release_id != first.release_id
    assert second.partitions[0].partition_id == first.partitions[0].partition_id
    assert second.partitions[0].artifact == first.partitions[0].artifact
    assert second.partitions[0].reused is True


def test_deep_verify_and_source_or_output_tampering_are_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2024, 6, 14)
    _manifest, source = _write_flat_day(tmp_path, session, [_row("AAA", session)])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))
    result = build_s11_day_bars(tmp_path)

    verified = verify_s11_day_bars(tmp_path)
    assert verified.release_id == result.release_id

    output = tmp_path / result.partitions[0].artifact.path
    original = output.read_bytes()
    output.chmod(0o644)
    damaged = bytearray(original)
    damaged[-1] ^= 1
    output.write_bytes(damaged)
    with pytest.raises(S11DayBarError, match="differs from pin"):
        verify_s11_day_bars(tmp_path)
    output.write_bytes(original)

    source_bytes = bytearray(source.read_bytes())
    source_bytes[-1] ^= 1
    source.write_bytes(source_bytes)
    with pytest.raises(S11DayBarError, match="differs from manifest"):
        load_flat_day_source_inventory(tmp_path)


def test_cli_build_and_verify_emit_compact_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    session = date(2024, 6, 14)
    _write_flat_day(tmp_path, session, [_row("AAA", session)])
    snapshot = _daily_snapshot(_write_membership(tmp_path, session, _daily_member("AAA")))
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_args: snapshot)

    assert cli.main(["build", "--data-root", str(tmp_path)]) == 0
    built = json.loads(capsys.readouterr().out)
    assert built["state"] == "factor_ready_for_s12"
    assert built["partition_count"] == 1
    assert built["summary"]["metrics"]["research_bar_rows"] == 1
    assert cli.main(["verify", "--data-root", str(tmp_path)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["release_id"] == built["release_id"]


def _daily_member(
    ticker: str, *, version: str = "original", eligible: bool = True, **changes
) -> dict[str, object]:
    alias = _alias(ticker, version_token=version)
    return {
        "ticker": ticker,
        "type_code": "CS",
        "active_on_date": True,
        "backtest_identity_eligible": eligible,
        "asset_id": alias.asset_id if eligible else None,
        "canonical_composite_figi": alias.canonical_composite_figi if eligible else None,
        "canonical_share_class_figi": None,
        "share_class_id": None,
        "alias_segment_id": alias.alias_segment_id if eligible else None,
        "alias_resolution_version_id": alias.alias_resolution_version_id if eligible else None,
        "asset_master_version_id": (
            hashlib.sha256(ticker.encode()).hexdigest() if eligible else None
        ),
        "identity_evidence_available_session": date(2026, 8, 20),
        "row_available_session": date(2026, 8, 21),
        "observed_composite_figi": None,
        "observed_share_class_figi": None,
        "observed_cik_normalized": "0000000001",
        "primary_exchange_mic": "XNAS",
        "selected_source_record_id": hashlib.sha256(f"source:{ticker}".encode()).hexdigest(),
        **changes,
    }


def _write_membership(
    root: Path, session: date, *rows: dict[str, object], label: str = "native"
) -> I3ProductionPartitionPin:
    contract = I3_V2_CONTRACTS["universe_daily"]
    schema = contract.arrow_schema
    defaults = {
        "string": "fixture",
        "bool": False,
        "date32[day]": session,
        "int64": 0,
        "double": 0.0,
    }
    base = {
        field.name: ([] if pa.types.is_list(field.type) else defaults[str(field.type)])
        for field in schema
        if not field.nullable
    }
    table = pa.Table.from_pylist(
        [{**base, **row, "session_date": session} for row in rows], schema=schema
    )
    relative = f"fixture/s7_5/{session}-{label}.parquet"
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    content = path.read_bytes()
    return I3ProductionPartitionPin(
        session,
        hashlib.sha256(relative.encode()).hexdigest(),
        ArtifactPin(relative, hashlib.sha256(content).hexdigest(), len(content)),
        len(rows),
        contract.contract_id,
        contract.schema_digest,
        date(2026, 8, 21),
    )


def _daily_snapshot(*parts: I3ProductionPartitionPin, label: str = "base") -> DailyIdentitySnapshot:
    return DailyIdentitySnapshot(
        _pin(f"controls/{label}.json", label),
        date(2026, 8, 21),
        {part.session_date: part for part in parts},
    )


def test_daily_revision_only_rebuilds_its_date_and_old_releases_remain_readable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_date, next_date = date(2024, 6, 14), date(2024, 6, 17)
    first_manifest, first_gzip = _write_flat_day(tmp_path, first_date, [_row("AAA", first_date)])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA", version_token="terminal")))
    old = build_s11_day_bars(tmp_path)
    legacy_marker = tmp_path / old.marker_artifact.path
    old_bytes = legacy_marker.read_bytes()
    first_identity = _daily_member("AAA", version="same-day")
    first_pin = _write_membership(tmp_path, first_date, first_identity)
    base = _daily_snapshot(first_pin)
    current = base
    snapshots = {base.marker: base}

    def load(_root, marker=None):
        return snapshots[marker] if marker is not None else current

    monkeypatch.setattr(daily, "load_daily_identity_snapshot", load)
    initial = daily.build_s11_day_bars(tmp_path, workers=2)
    data = daily.read_s11_day_partition(tmp_path, first_date).to_pylist()[0]
    assert data["alias_resolution_version_id"] == first_identity["alias_resolution_version_id"]
    assert data["identity_link_status"] == "matched_s7_5_daily"
    assert data["identity_available_session"] == date(2026, 8, 21)
    path = tmp_path / initial.partitions[0].artifact.path
    previous_sha = initial.partitions[0].artifact.sha256
    _write_flat_day(tmp_path, next_date, [_row("AAA", next_date)])
    second = _write_membership(tmp_path, next_date, _daily_member("AAA", version="successor"))
    current = _daily_snapshot(first_pin, second, label="append")
    snapshots[current.marker] = current
    original_open = Path.open
    original_parse = day_bars._read_source_rows
    historical_paths = {first_manifest, first_gzip, path, tmp_path / first_pin.artifact.path}

    def guard(path_arg, *_args, **_kwargs):
        assert path_arg not in historical_paths
        return original_open(path_arg, *_args, **_kwargs)

    def read_source(root, source, **kwargs):
        assert source.session_date == next_date
        return original_parse(root, source, **kwargs)

    with monkeypatch.context() as context:
        context.setattr(Path, "open", guard)
        context.setattr(day_bars, "_read_source_rows", read_source)
        appended = daily.build_s11_day_bars(tmp_path)
        repeated = daily.build_s11_day_bars(tmp_path)
    assert appended.partitions[0].artifact.sha256 == previous_sha
    assert [part.reused for part in appended.partitions] == [True, False]
    assert repeated.reused and repeated.release_id == appended.release_id
    opened = daily.open_s11_day_bars(tmp_path, release_artifact=appended.release_artifact)

    corrected = _write_membership(
        tmp_path,
        next_date,
        _daily_member("AAA", version="corrected"),
        label="correction",
    )
    current = _daily_snapshot(first_pin, corrected, label="correction")
    snapshots[current.marker] = current
    with monkeypatch.context() as context:
        context.setattr(Path, "open", guard)
        context.setattr(day_bars, "_read_source_rows", read_source)
        revised = daily.build_s11_day_bars(tmp_path)
    assert [part.reused for part in revised.partitions] == [True, False]
    assert revised.partitions[1].artifact != appended.partitions[1].artifact
    assert (
        opened.read(next_date)["alias_resolution_version_id"][0].as_py()
        == (_daily_member("AAA", version="successor")["alias_resolution_version_id"])
    )
    assert daily.verify_s11_day_bars(tmp_path).release_id == revised.release_id
    assert daily.verify_s11_day_bars(tmp_path, release_id=appended.release_id).release_id == (
        appended.release_id
    )
    historical = daily.read_s11_day_partition(tmp_path, first_date, release_id=old.release_id)
    assert historical.num_rows == 1
    assert legacy_marker.read_bytes() == old_bytes


def test_raw_tail_is_retained_but_only_identity_covered_dates_can_feed_research(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, tail = date(2024, 6, 14), date(2024, 6, 17)
    for session in (first, tail):
        _write_flat_day(tmp_path, session, [_row("AAA", session)])
    before = _write_membership(tmp_path, first, _daily_member("AAA"))
    snapshot = _daily_snapshot(before)
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_: snapshot)

    pending = daily.build_s11_day_bars(tmp_path)
    assert (pending.state, pending.raw_through, pending.identity_ready_through) == (
        "identity_pending",
        tail,
        first,
    )
    opened = daily.open_s11_day_bars(tmp_path, release_id=pending.release_id)
    assert opened.read(first, require_identity=True).num_rows == 1
    assert opened.read(tail)["identity_link_status"].to_pylist() == ["after_s7_5_cutoff"]
    with pytest.raises(S11DayBarError, match="identity is not ready"):
        opened.read(tail, require_identity=True)
    assert daily.verify_s11_day_bars(tmp_path).state == "identity_pending"

    after = _write_membership(tmp_path, tail, _daily_member("AAA", version="current"))
    snapshot = _daily_snapshot(before, after, label="catchup")
    ready = daily.build_s11_day_bars(tmp_path)
    assert ready.state == "factor_ready_for_s12"
    assert ready.identity_ready_through == tail
    assert ready.partitions[0].artifact == pending.partitions[0].artifact
    assert ready.partitions[1].artifact != pending.partitions[1].artifact
    assert daily.read_s11_day_partition(tmp_path, tail, require_identity=True).num_rows == 1
    assert opened.read(tail)["identity_link_status"].to_pylist() == ["after_s7_5_cutoff"]


@pytest.mark.parametrize("modified", ["bronze", "parquet"])
def test_daily_append_refuses_same_size_change_to_reused_artifact(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    modified: str,
) -> None:
    session, next_session = date(2024, 6, 14), date(2024, 6, 17)
    _, source = _write_flat_day(tmp_path, session, [_row("AAA", session)])
    first = _write_membership(tmp_path, session, _daily_member("AAA"))
    second = _write_membership(tmp_path, next_session, _daily_member("AAA"))
    snapshot = _daily_snapshot(first, second)
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_args: snapshot)
    initial = daily.build_s11_day_bars(tmp_path)
    path = source if modified == "bronze" else tmp_path / initial.partitions[0].artifact.path
    content = bytearray(path.read_bytes())
    content[len(content) // 2] ^= 1
    path.chmod(0o644)
    path.write_bytes(content)
    _write_flat_day(tmp_path, next_session, [_row("AAA", next_session)])
    with pytest.raises(S11DayBarError, match="differs from published pin"):
        daily.build_s11_day_bars(tmp_path)
    current, _ = daily._select_release(tmp_path, None)
    assert current == initial.release_artifact


def test_external_figi_requires_binding_date_exact_membership_and_availability(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a, b, c = date(2024, 6, 14), date(2024, 6, 17), date(2024, 6, 18)
    member = _daily_member("AAA", eligible=False)
    base = _write_membership(tmp_path, a, member)
    target = _write_membership(tmp_path, b, member)
    recycled = _write_membership(tmp_path, c, {**member, "observed_cik_normalized": "0000000002"})
    attempt = figi.ExternalFigiResolutionAttempt(
        resolution_key_id=figi.external_figi_resolution_key(
            ticker="AAA",
            primary_exchange_mic="XNAS",
            observed_cik_normalized="0000000001",
        ),
        source_partition=target.artifact,
        source_partition_row_count=1,
        source_session=b,
        source_record_id=member["selected_source_record_id"],
        ticker="AAA",
        primary_exchange_mic="XNAS",
        observed_cik_normalized="0000000001",
        evidence_artifact=_pin("fixture/openfigi.json", "openfigi"),
        evidence_id="a" * 64,
        batch_index=0,
        job_index=0,
        disposition="resolved_unique_corroborated",
        canonical_composite_figi="BBG000000001",
        canonical_share_class_figi="BBG000000002",
        canonical_asset_id=figi.canonical_asset_id("BBG000000001"),
        canonical_share_class_id=figi.canonical_share_class_id("BBG000000002"),
        evidence_available_session=date(2026, 8, 20),
    )
    native = _daily_snapshot(base, target, recycled)
    snapshot = replace(
        native,
        completion_available_session=date(2026, 8, 24),
        external_available_session=date(2026, 8, 24),
        attempts=((attempt.attempt_id, attempt),),
    )
    assert native.bind(a).digest == snapshot.bind(a).digest
    for session in (a, b, c):
        _write_flat_day(tmp_path, session, [_row("AAA", session)])
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_args: snapshot)
    result = daily.build_s11_day_bars(tmp_path)
    rows = [daily.read_s11_day_partition(tmp_path, day).to_pylist()[0] for day in (a, b, c)]
    assert [row["s11_research_bar_eligible"] for row in rows] == [False, True, False]
    assert rows[1]["external_figi_attempt_id"] == attempt.attempt_id
    assert rows[1]["alias_resolution_version_id"] is None
    assert rows[1]["identity_available_session"] == date(2026, 8, 24)
    assert result.summary["metrics"]["external_figi_identity_rows"] == 1
    assert result.summary["metrics"]["active_cs_source_bar_rows"] == 3
    assert result.summary["metrics"]["active_cs_research_bar_rows"] == 1
    assert daily.verify_s11_day_bars(tmp_path).release_id == result.release_id


@pytest.mark.parametrize(
    ("kind", "message"),
    [("weekend", "coverage differs"), ("empty", "empty S11 source"), ("tail", "coverage differs")],
)
def test_daily_build_rejects_non_session_empty_and_missing_tail(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    message: str,
) -> None:
    session = date(2024, 6, 14)
    _write_flat_day(tmp_path, session, [] if kind == "empty" else [_row("AAA", session)])
    if kind == "weekend":
        _write_flat_day(tmp_path, date(2024, 6, 15), [])
    snapshot = _daily_snapshot(_write_membership(tmp_path, session, _daily_member("AAA")))
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_args: snapshot)
    through = date(2024, 6, 17) if kind == "tail" else None
    with pytest.raises(S11DayBarError, match=message):
        daily.build_s11_day_bars(tmp_path, through=through)
    assert not (tmp_path / daily.CURRENT_MARKER_PATH).exists()


def test_publication_clock_is_read_after_materialization_and_bad_numbers_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = date(2024, 6, 14)
    _write_flat_day(
        tmp_path,
        session,
        [
            {**_row("AAA", session), "close": "NaN"},
            {**_row("BBB", session), "transactions": "not-an-integer"},
        ],
    )
    snapshot = _daily_snapshot(
        _write_membership(tmp_path, session, _daily_member("AAA"), _daily_member("BBB")),
    )
    monkeypatch.setattr(daily, "load_daily_identity_snapshot", lambda *_args: snapshot)
    instant = datetime(2026, 9, 1, 13, 20, tzinfo=UTC)
    after_open = datetime(2026, 9, 1, 13, 40, tzinfo=UTC)
    materialize = daily.materialize_daily_partition

    class Clock(datetime):
        @classmethod
        def now(cls, _tz=None):
            return instant

    def delayed(*args):
        nonlocal instant
        table = materialize(*args)
        instant = after_open
        return table

    monkeypatch.setattr(daily, "datetime", Clock)
    monkeypatch.setattr(daily, "materialize_daily_partition", delayed)
    result = daily.build_s11_day_bars(tmp_path)
    release = json.loads((tmp_path / result.release_artifact.path).read_text())
    assert release["published_at_utc"] == after_open.isoformat()
    assert release["release_available_session"] == "2026-09-02"
    with pytest.raises(S11DayBarError, match="not available"):
        daily.read_s11_day_partition(tmp_path, session, as_of_session=date(2026, 9, 1))
    replay = daily.read_s11_day_partition(tmp_path, session, as_of_session=date(2026, 9, 2))
    rows = replay.to_pylist()
    assert rows[0]["close"] is None and "nonfinite_value" in rows[0]["qa_flags"]
    assert rows[1]["transactions"] is None and "invalid_numeric_literal" in rows[1]["qa_flags"]
    assert all(row["row_disposition"] == "source_quality_quarantine" for row in rows)
    assert daily.verify_s11_day_bars(tmp_path).release_id == result.release_id
