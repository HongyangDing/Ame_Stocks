from __future__ import annotations

import gzip
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq
import pytest

from ame_stocks_api.cli import silver_day_bars as cli
from ame_stocks_api.flatfiles.plan import FlatFileDataset, FlatFileObject
from ame_stocks_api.silver import s11_day_bars as day_bars
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s8_ipos import AliasIdentityInterval, S75IdentitySnapshot
from ame_stocks_api.silver.s11_day_bar_contract import PROVIDER_DAY_FLAT_CONTRACT
from ame_stocks_api.silver.s11_day_bars import (
    S11DayBarError,
    build_s11_day_bars,
    load_flat_day_source_inventory,
    verify_s11_day_bars,
)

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
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    assert cli.main(["build", "--data-root", str(tmp_path)]) == 0
    built = json.loads(capsys.readouterr().out)
    assert built["state"] == "factor_ready_for_s12"
    assert built["partition_count"] == 1
    assert built["summary"]["metrics"]["research_bar_rows"] == 1
    assert cli.main(["verify", "--data-root", str(tmp_path)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["release_id"] == built["release_id"]
