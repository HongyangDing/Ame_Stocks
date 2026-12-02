from __future__ import annotations

import gzip
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ame_stocks_api.cli import silver_corporate_actions as cli
from ame_stocks_api.silver import s9_s10_corporate_actions as corporate
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s8_ipos import AliasIdentityInterval, S75IdentitySnapshot
from ame_stocks_api.silver.s9_s10_contract import (
    DIVIDEND_EVENT_CONTRACT,
    SPLIT_EVENT_CONTRACT,
)
from ame_stocks_api.silver.s9_s10_corporate_actions import (
    CorporateActionError,
    load_corporate_action_source_inventory,
    verify_s9_s10_corporate_actions,
)
from ame_stocks_api.silver.s9_s10_corporate_actions import (
    _build_s9_s10_v1 as build_s9_s10_corporate_actions,
)
from ame_stocks_core import PROVIDER_CONTRACT_VERSION, ProviderDataset, ProviderRequest

CAPTURE = datetime(2026, 8, 20, 18, 0, tzinfo=UTC)


def _split(
    event_id: str,
    ticker: str,
    execution_date: str,
    split_from: float,
    split_to: float,
    *,
    adjustment_type: str = "forward_split",
    provider_factor: float | None = None,
) -> dict[str, object]:
    row: dict[str, object] = {
        "adjustment_type": adjustment_type,
        "execution_date": execution_date,
        "id": event_id,
        "split_from": split_from,
        "split_to": split_to,
        "ticker": ticker,
    }
    if provider_factor is not None:
        row["historical_adjustment_factor"] = provider_factor
    return row


def _dividend(
    event_id: str,
    ticker: str,
    ex_date: str,
    *,
    cash: float = 0.5,
    currency: str | None = "USD",
    distribution_type: str = "recurring",
    split_adjusted: float | None = 0.5,
) -> dict[str, object]:
    row: dict[str, object] = {
        "cash_amount": cash,
        "declaration_date": "2024-05-01",
        "distribution_type": distribution_type,
        "ex_dividend_date": ex_date,
        "frequency": 4,
        "id": event_id,
        "pay_date": "2024-07-01",
        "record_date": "2024-06-17",
        "ticker": ticker,
    }
    if currency is not None:
        row["currency"] = currency
    if split_adjusted is not None:
        row["split_adjusted_cash_amount"] = split_adjusted
        row["historical_adjustment_factor"] = 0.99
    return row


def _write_manifest(
    root: Path,
    dataset: ProviderDataset,
    rows: list[dict[str, object]],
    *,
    start: date = date(2024, 1, 1),
    end: date = date(2024, 12, 31),
    capture: datetime = CAPTURE,
) -> tuple[Path, Path]:
    request = ProviderRequest(dataset=dataset, start=start, end=end, adjusted=False)
    raw = json.dumps(
        {
            "request_id": f"provider-{request.request_id[:10]}",
            "results": rows,
            "status": "OK",
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    compressed = gzip.compress(raw, compresslevel=9, mtime=0)
    page_relative = (
        f"bronze/massive/{dataset.value}/request_id={request.request_id}/page-00000.json.gz"
    )
    page_path = root / page_relative
    page_path.parent.mkdir(parents=True, exist_ok=True)
    page_path.write_bytes(compressed)
    manifest = {
        "artifacts": [
            {
                "compressed_bytes": len(compressed),
                "content_type": "application/json",
                "is_last": True,
                "next_continuation": None,
                "path": page_relative,
                "raw_bytes": len(raw),
                "raw_sha256": hashlib.sha256(raw).hexdigest(),
                "record_count": len(rows),
                "sequence": 0,
                "stored_sha256": hashlib.sha256(compressed).hexdigest(),
            }
        ],
        "checkpoint": None,
        "completed_at": capture.isoformat(),
        "created_at": (capture - timedelta(seconds=2)).isoformat(),
        "dataset": dataset.value,
        "manifest_schema_version": 1,
        "provider": "massive",
        "provider_contract_version": PROVIDER_CONTRACT_VERSION,
        "provider_version": "1.2.0",
        "request": request.canonical_dict(),
        "request_id": request.request_id,
        "status": "complete",
        "updated_at": (capture + timedelta(seconds=1)).isoformat(),
    }
    manifest_path = root / "manifests" / "massive" / dataset.value / f"{request.request_id}.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return manifest_path, page_path


def _pin(path: str, salt: str) -> ArtifactPin:
    return ArtifactPin(path=path, sha256=hashlib.sha256(salt.encode()).hexdigest(), bytes=10)


def _alias(
    ticker: str,
    *,
    token: str | None = None,
    eligible: bool = True,
) -> AliasIdentityInterval:
    value = token or ticker
    return AliasIdentityInterval(
        ticker=ticker,
        valid_from_session=date(2024, 1, 1),
        valid_through_session=date(2026, 7, 10),
        asset_id=hashlib.sha256(f"asset:{value}".encode()).hexdigest(),
        canonical_composite_figi="BBG000000001",
        share_class_id=hashlib.sha256(f"share:{value}".encode()).hexdigest(),
        canonical_share_class_figi="BBG000000002",
        issuer_id=hashlib.sha256(f"issuer:{value}".encode()).hexdigest(),
        alias_segment_id=hashlib.sha256(f"segment:{value}".encode()).hexdigest(),
        alias_resolution_version_id=hashlib.sha256(f"version:{value}".encode()).hexdigest(),
        identity_evidence_available_session=date(2026, 8, 21),
        backtest_identity_eligible=eligible,
    )


def _snapshot(*aliases: AliasIdentityInterval) -> S75IdentitySnapshot:
    return S75IdentitySnapshot(
        marker_artifact=_pin("controls/s75-immutable.json", "marker"),
        marker_id=hashlib.sha256(b"marker-id").hexdigest(),
        terminal_session=date(2026, 7, 10),
        coverage_start_session=date(2024, 1, 1),
        completion_available_session=date(2026, 8, 21),
        native_release_id=hashlib.sha256(b"native-release").hexdigest(),
        external_figi_resolution_id=hashlib.sha256(b"external-overlay").hexdigest(),
        alias_segment_artifacts=(_pin("silver/ticker-alias.parquet", "alias"),),
        aliases=tuple(aliases),
    )


def _patch_snapshot(
    monkeypatch: pytest.MonkeyPatch,
    snapshot: S75IdentitySnapshot,
) -> None:
    monkeypatch.setattr(corporate, "_load_identity_snapshot", lambda *_args, **_kw: snapshot)


def _write_minimum_sources(root: Path) -> None:
    _write_manifest(
        root,
        ProviderDataset.SPLITS,
        [_split("S1", "AAA", "2024-06-14", 1.0, 2.0, provider_factor=0.5)],
    )
    _write_manifest(root, ProviderDataset.DIVIDENDS, [_dividend("D1", "AAA", "2024-06-14")])


def _rows(root: Path, path: str) -> list[dict[str, object]]:
    return pq.read_table(root / path).to_pylist()


def test_contracts_are_packaged_and_reproducible() -> None:
    assert SPLIT_EVENT_CONTRACT.contract_id == (
        "ec2e38d9438e62979d5d24802113790588feaeeb01fbe1d1c45d2c76d5b7b115"
    )
    assert DIVIDEND_EVENT_CONTRACT.contract_id == (
        "6a1fceeb41243e94229f20c7801853a73182800607a77c52dd35f529c7d9044f"
    )
    assert len(SPLIT_EVENT_CONTRACT.columns) == 40
    assert len(DIVIDEND_EVENT_CONTRACT.columns) == 43


def test_build_calculates_event_factors_and_keeps_unresolved_and_non_usd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [
            _split("S1", "AAA", "2024-06-14", 1.0, 2.0, provider_factor=0.5),
            _split(
                "S2",
                "AAA",
                "2024-06-14",
                1.0,
                1.1,
                adjustment_type="stock_dividend",
                provider_factor=0.3,
            ),
            _split(
                "S3",
                "MISS",
                "2024-06-17",
                10.0,
                1.0,
                adjustment_type="reverse_split",
                provider_factor=10.0,
            ),
        ],
    )
    _write_manifest(
        tmp_path,
        ProviderDataset.DIVIDENDS,
        [
            _dividend("D1", "AAA", "2024-06-14"),
            _dividend("D2", "AAA", "2024-06-14", currency="EUR"),
            _dividend("D3", "MISS", "2024-06-17"),
            _dividend("D4", "AAA", "2024-06-18", currency=None, split_adjusted=None),
        ],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    result = build_s9_s10_corporate_actions(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    splits = _rows(tmp_path, result.split_output_artifact.path)
    dividends = _rows(tmp_path, result.dividend_output_artifact.path)

    forward = next(row for row in splits if row["provider_event_id"] == "S1")
    assert forward["split_ratio_new_per_old"] == 2.0
    assert forward["price_factor_old_to_new"] == 0.5
    assert forward["volume_factor_old_to_new"] == 2.0
    assert forward["provider_factor_matches_event_price_factor"] is True
    assert forward["split_adjustment_candidate"] is True
    assert forward["same_ticker_execution_date_event_count"] == 2
    stock_dividend = next(row for row in splits if row["provider_event_id"] == "S2")
    assert stock_dividend["provider_factor_matches_event_price_factor"] is False
    unresolved_split = next(row for row in splits if row["provider_event_id"] == "S3")
    assert unresolved_split["identity_binding_status"] == "unresolved_in_s7"
    assert unresolved_split["split_adjustment_candidate"] is False

    usd = next(row for row in dividends if row["provider_event_id"] == "D1")
    eur = next(row for row in dividends if row["provider_event_id"] == "D2")
    missing_currency = next(row for row in dividends if row["provider_event_id"] == "D4")
    assert usd["total_return_adjustment_candidate"] is True
    assert eur["total_return_adjustment_candidate"] is False
    assert usd["same_ticker_ex_date_event_count"] == 2
    assert missing_currency["cash_basis_status"] == "raw_cash_only"
    assert missing_currency["total_return_adjustment_candidate"] is False
    assert all(row["announcement_signal_eligible"] is False for row in dividends)
    assert (
        result.summary["splits"]["checks"]["provider_factor_mismatch_rows"]["status"] == "warning"
    )
    assert result.summary["dividends"]["checks"]["non_usd_selected_rows"]["status"] == "warning"


def test_newer_provider_revision_wins_and_exact_duplicate_capture_collapses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_minimum_sources(tmp_path)
    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [_split("S1", "AAA", "2024-06-14", 1.0, 3.0, provider_factor=1 / 3)],
        start=date(2024, 2, 1),
        capture=CAPTURE + timedelta(days=1),
    )
    _write_manifest(
        tmp_path,
        ProviderDataset.DIVIDENDS,
        [_dividend("D1", "AAA", "2024-06-14")],
        start=date(2024, 2, 1),
        capture=CAPTURE + timedelta(days=1),
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    result = build_s9_s10_corporate_actions(tmp_path)
    splits = _rows(tmp_path, result.split_output_artifact.path)
    dividends = _rows(tmp_path, result.dividend_output_artifact.path)

    assert len(splits) == 2
    selected = next(row for row in splits if row["selected_for_adjustment"])
    assert selected["split_ratio_new_per_old"] == 3.0
    assert all(row["provider_version_status"] == "revised" for row in splits)
    assert len(dividends) == 1
    assert dividends[0]["source_observation_count"] == 2


def test_equal_capture_conflict_is_preserved_without_automatic_winner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_minimum_sources(tmp_path)
    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [_split("S1", "AAA", "2024-06-14", 1.0, 3.0, provider_factor=1 / 3)],
        start=date(2024, 2, 1),
        capture=CAPTURE,
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    result = build_s9_s10_corporate_actions(tmp_path)
    splits = _rows(tmp_path, result.split_output_artifact.path)
    assert len(splits) == 2
    assert all(row["provider_version_status"] == "ambiguous_latest_capture" for row in splits)
    assert not any(row["selected_for_adjustment"] for row in splits)
    assert not any(row["split_adjustment_candidate"] for row in splits)
    check = result.summary["splits"]["checks"]["unselected_provider_revision_groups"]
    assert check["numerator"] == 1
    assert check["status"] == "warning"


def test_zero_provider_historical_factors_are_retained_as_qa_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [_split("S1", "AAA", "2024-06-14", 1.0, 2.0, provider_factor=0.0)],
    )
    dividend = _dividend("D1", "AAA", "2024-06-14")
    dividend["historical_adjustment_factor"] = 0.0
    _write_manifest(tmp_path, ProviderDataset.DIVIDENDS, [dividend])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    result = build_s9_s10_corporate_actions(tmp_path)
    split_row = _rows(tmp_path, result.split_output_artifact.path)[0]
    dividend_row = _rows(tmp_path, result.dividend_output_artifact.path)[0]
    assert split_row["provider_historical_adjustment_factor"] == 0.0
    assert split_row["provider_factor_matches_event_price_factor"] is False
    assert split_row["split_adjustment_candidate"] is True
    assert dividend_row["provider_historical_adjustment_factor"] == 0.0
    assert dividend_row["total_return_adjustment_candidate"] is True


def test_build_is_idempotent_and_new_manifest_keeps_old_release_immutable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_minimum_sources(tmp_path)
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA"), _alias("BBB")))
    first = build_s9_s10_corporate_actions(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    first_bytes = (tmp_path / first.split_output_artifact.path).read_bytes()
    reused = build_s9_s10_corporate_actions(tmp_path)
    verified = verify_s9_s10_corporate_actions(tmp_path)
    assert reused.reused is True
    assert reused.release_id == first.release_id == verified.release_id

    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [_split("S2", "BBB", "2025-06-16", 1.0, 2.0)],
        start=date(2025, 1, 1),
        end=date(2025, 12, 31),
        capture=CAPTURE + timedelta(days=2),
    )
    second = build_s9_s10_corporate_actions(tmp_path, now=datetime(2026, 9, 2, 4, 0, tzinfo=UTC))
    assert second.release_id != first.release_id
    assert (tmp_path / first.split_output_artifact.path).read_bytes() == first_bytes


def test_tampered_output_and_bronze_are_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _split_manifest, split_page = _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [_split("S1", "AAA", "2024-06-14", 1.0, 2.0)],
    )
    _write_manifest(tmp_path, ProviderDataset.DIVIDENDS, [_dividend("D1", "AAA", "2024-06-14")])
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))
    result = build_s9_s10_corporate_actions(tmp_path)

    output = tmp_path / result.split_output_artifact.path
    original = output.read_bytes()
    output.chmod(0o644)
    damaged = bytearray(original)
    damaged[-1] ^= 1
    output.write_bytes(damaged)
    with pytest.raises(CorporateActionError, match="differs from pin"):
        verify_s9_s10_corporate_actions(tmp_path)
    output.write_bytes(original)

    page_bytes = bytearray(split_page.read_bytes())
    page_bytes[-1] ^= 1
    split_page.write_bytes(page_bytes)
    with pytest.raises(CorporateActionError, match="compressed page differs"):
        load_corporate_action_source_inventory(tmp_path, "splits")


def test_cli_build_and_verify_emit_one_compact_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_minimum_sources(tmp_path)
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))
    monkeypatch.setattr(cli, "build_s9_s10_corporate_actions", build_s9_s10_corporate_actions)

    assert cli.main(["build", "--data-root", str(tmp_path)]) == 0
    built = json.loads(capsys.readouterr().out)
    assert built["state"] == "factor_ready_for_s11"
    assert built["summary"]["splits"]["row_count"] == 1
    assert built["summary"]["dividends"]["row_count"] == 1
    assert cli.main(["verify", "--data-root", str(tmp_path)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["release_id"] == built["release_id"]
