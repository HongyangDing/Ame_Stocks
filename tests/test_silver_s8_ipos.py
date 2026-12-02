from __future__ import annotations

import gzip
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ame_stocks_api.cli import silver_ipos as cli
from ame_stocks_api.silver import s8_ipos
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s8_ipo_contract import ASSET_LISTING_EVENT_CONTRACT
from ame_stocks_api.silver.s8_ipos import (
    AliasIdentityInterval,
    S8IpoError,
    S75IdentitySnapshot,
    load_ipo_source_inventory,
    verify_s8_ipos,
)
from ame_stocks_api.silver.s8_ipos import (
    _build_s8_ipos_v1 as build_s8_ipos,
)
from ame_stocks_core import PROVIDER_CONTRACT_VERSION, ProviderDataset, ProviderRequest

CAPTURE = datetime(2026, 8, 20, 18, 0, tzinfo=UTC)


def _row(
    ticker: str,
    listing_date: str,
    *,
    exchange: str = "XNAS",
    price: float = 10.0,
) -> dict[str, object]:
    return {
        "announced_date": listing_date,
        "currency_code": "USD",
        "final_issue_price": price,
        "highest_offer_price": price + 1.0,
        "ipo_status": "history",
        "isin": f"US{ticker:0<10}"[:12],
        "issuer_name": f"{ticker} Holdings Inc",
        "last_updated": "2026-08-20",
        "listing_date": listing_date,
        "lot_size": 100,
        "lowest_offer_price": price - 1.0,
        "max_shares_offered": 2_000_000,
        "min_shares_offered": 1_000_000,
        "new_provider_field": "preserved",
        "primary_exchange": exchange,
        "security_description": "Common Stock",
        "security_type": "CS",
        "shares_outstanding": 10_000_000,
        "ticker": ticker,
        "total_offer_size": 20_000_000,
        "us_code": f"{ticker:0<9}"[:9],
    }


def _write_manifest(
    root: Path,
    *,
    start: date,
    end: date,
    rows: list[dict[str, object]],
    capture: datetime = CAPTURE,
) -> tuple[Path, Path]:
    request = ProviderRequest(
        dataset=ProviderDataset.IPOS,
        start=start,
        end=end,
        adjusted=False,
    )
    raw = json.dumps(
        {"request_id": f"provider-{request.request_id[:10]}", "results": rows, "status": "OK"},
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    compressed = gzip.compress(raw, compresslevel=9, mtime=0)
    page_relative = f"bronze/massive/ipos/request_id={request.request_id}/page-00000.json.gz"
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
        "dataset": "ipos",
        "manifest_schema_version": 1,
        "provider": "massive",
        "provider_contract_version": PROVIDER_CONTRACT_VERSION,
        "provider_version": "1.2.0",
        "request": request.canonical_dict(),
        "request_id": request.request_id,
        "status": "complete",
        "updated_at": (capture + timedelta(seconds=1)).isoformat(),
    }
    manifest_path = root / "manifests" / "massive" / "ipos" / f"{request.request_id}.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return manifest_path, page_path


def _pin(path: str, salt: str) -> ArtifactPin:
    return ArtifactPin(path=path, sha256=hashlib.sha256(salt.encode()).hexdigest(), bytes=10)


def _alias(
    ticker: str,
    *,
    segment: str | None = None,
    asset: str | None = None,
    eligible: bool = True,
) -> AliasIdentityInterval:
    token = segment or ticker
    return AliasIdentityInterval(
        ticker=ticker,
        valid_from_session=date(2024, 1, 1),
        valid_through_session=date(2026, 7, 10),
        asset_id=asset or hashlib.sha256(f"asset:{token}".encode()).hexdigest(),
        canonical_composite_figi="BBG000000001",
        share_class_id=hashlib.sha256(f"share:{token}".encode()).hexdigest(),
        canonical_share_class_figi="BBG000000002",
        issuer_id=hashlib.sha256(f"issuer:{token}".encode()).hexdigest(),
        alias_segment_id=hashlib.sha256(f"segment:{token}".encode()).hexdigest(),
        alias_resolution_version_id=hashlib.sha256(f"version:{token}".encode()).hexdigest(),
        identity_evidence_available_session=date(2026, 8, 21),
        backtest_identity_eligible=eligible,
    )


def _snapshot(*aliases: AliasIdentityInterval) -> S75IdentitySnapshot:
    return S75IdentitySnapshot(
        marker_artifact=_pin("controls/s75-immutable.json", "marker"),
        marker_id=hashlib.sha256(b"marker-id").hexdigest(),
        terminal_session=date(2026, 7, 10),
        coverage_start_session=date(2016, 7, 11),
        completion_available_session=date(2026, 8, 21),
        native_release_id=hashlib.sha256(b"native-release").hexdigest(),
        external_figi_resolution_id=hashlib.sha256(b"989-overlay").hexdigest(),
        alias_segment_artifacts=(_pin("silver/ticker-alias.parquet", "alias"),),
        aliases=tuple(aliases),
    )


def _patch_snapshot(
    monkeypatch: pytest.MonkeyPatch,
    snapshot: S75IdentitySnapshot,
) -> None:
    monkeypatch.setattr(s8_ipos, "_load_s75_identity_snapshot", lambda *_args, **_kw: snapshot)


def _read_output(root: Path, result) -> list[dict[str, object]]:
    return pq.read_table(root / result.output_artifact.path).to_pylist()


def test_contract_is_packaged_and_reproducible() -> None:
    assert ASSET_LISTING_EVENT_CONTRACT.table == "asset_listing_event"
    assert ASSET_LISTING_EVENT_CONTRACT.contract_id == (
        "129dc7d06a872e5c023b548f2a6aa92648758ab83d65715da7cf32dbb9fd02d8"
    )
    assert len(ASSET_LISTING_EVENT_CONTRACT.columns) == 52


def test_build_real_provider_shape_preserves_variants_and_unresolved_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aaa = _row("AAA", "2024-02-01")
    aaa["issuer_name"] = "AAA Holdings Inc "
    aaa["security_description"] = "Common Stock "
    aaa_variant = dict(aaa, primary_exchange="OTCM")
    missing = _row("MISS", "2024-03-01")
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[aaa, aaa_variant, missing, missing],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    result = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    rows = _read_output(tmp_path, result)

    assert result.reused is False
    assert result.summary["source_observation_count"] == 4
    assert result.summary["row_count"] == 3
    assert result.summary["distinct_event_count"] == 2
    assert result.summary["listing_age_candidate_count"] == 1
    aaa_rows = [row for row in rows if row["ticker"] == "AAA"]
    assert len(aaa_rows) == 2
    assert {row["provider_variant_status"] for row in aaa_rows} == {"primary_exchange_only_variant"}
    assert sum(row["listing_age_representative"] for row in aaa_rows) == 1
    assert all(row["research_identity_eligible"] for row in aaa_rows)
    assert {row["issuer_name"] for row in aaa_rows} == {"AAA Holdings Inc "}
    assert {row["security_description"] for row in aaa_rows} == {"Common Stock "}
    miss = next(row for row in rows if row["ticker"] == "MISS")
    assert miss["source_observation_count"] == 2
    assert miss["identity_binding_status"] == "unresolved_in_s7"
    assert miss["research_identity_eligible"] is False
    assert miss["asset_id"] is None
    assert json.loads(miss["source_payload_json"])["new_provider_field"] == "preserved"
    assert all(row["offer_terms_factor_eligible"] is False for row in rows)


def test_build_is_idempotent_and_exact_replay_passes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("AAA", "2024-02-01")],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))

    first = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    second = build_s8_ipos(tmp_path, now=datetime(2026, 9, 10, 4, 0, tzinfo=UTC))
    verified = verify_s8_ipos(tmp_path)

    assert second.reused is True
    assert second.build_id == first.build_id == verified.build_id
    assert second.release_artifact == first.release_artifact
    assert second.output_artifact == first.output_artifact


def test_new_manifest_creates_new_small_release_without_rewriting_old_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("AAA", "2024-02-01")],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA"), _alias("BBB")))
    first = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    first_bytes = (tmp_path / first.output_artifact.path).read_bytes()

    _write_manifest(
        tmp_path,
        start=date(2025, 1, 1),
        end=date(2025, 12, 31),
        rows=[_row("BBB", "2025-02-03")],
        capture=CAPTURE + timedelta(days=1),
    )
    second = build_s8_ipos(tmp_path, now=datetime(2026, 9, 2, 4, 0, tzinfo=UTC))

    assert second.build_id != first.build_id
    assert second.summary["row_count"] == 2
    assert (tmp_path / first.output_artifact.path).read_bytes() == first_bytes
    assert (tmp_path / first.release_artifact.path).is_file()


def test_external_989_overlay_never_ticker_guesses_an_unresolved_event(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("ONE119", "2024-06-03")],
    )
    snapshot = _snapshot()
    assert snapshot.external_figi_resolution_id is not None
    _patch_snapshot(monkeypatch, snapshot)

    result = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    row = _read_output(tmp_path, result)[0]
    assert row["identity_binding_status"] == "unresolved_in_s7"
    assert row["research_identity_eligible"] is False
    assert row["asset_id"] is None


def test_ambiguous_aliases_remain_ineligible(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("AMB", "2024-04-01")],
    )
    _patch_snapshot(
        monkeypatch,
        _snapshot(
            _alias("AMB", segment="one", asset="a" * 64),
            _alias("AMB", segment="two", asset="b" * 64),
        ),
    )
    result = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))
    row = _read_output(tmp_path, result)[0]
    assert row["identity_binding_status"] == "ambiguous_s7_alias"
    assert row["research_identity_eligible"] is False


def test_tampered_bronze_and_output_bytes_are_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _manifest, page = _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("AAA", "2024-02-01")],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))
    result = build_s8_ipos(tmp_path, now=datetime(2026, 9, 1, 4, 0, tzinfo=UTC))

    output = tmp_path / result.output_artifact.path
    output.chmod(0o644)
    damaged = bytearray(output.read_bytes())
    damaged[-1] ^= 1
    output.write_bytes(damaged)
    with pytest.raises(S8IpoError, match="differs from pin"):
        verify_s8_ipos(tmp_path)

    output.write_bytes((tmp_path / result.release_artifact.path).read_bytes())
    page_bytes = bytearray(page.read_bytes())
    page_bytes[-1] ^= 1
    page.write_bytes(page_bytes)
    with pytest.raises(S8IpoError, match="compressed page differs"):
        load_ipo_source_inventory(tmp_path)


def test_cli_build_and_verify_emit_compact_operational_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_manifest(
        tmp_path,
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        rows=[_row("AAA", "2024-02-01")],
    )
    _patch_snapshot(monkeypatch, _snapshot(_alias("AAA")))
    monkeypatch.setattr(cli, "build_s8_ipos", build_s8_ipos)

    assert cli.main(["build", "--data-root", str(tmp_path)]) == 0
    built = json.loads(capsys.readouterr().out)
    assert built["state"] == "factor_ready"
    assert built["summary"]["row_count"] == 1
    assert cli.main(["verify", "--data-root", str(tmp_path)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["release_id"] == built["release_id"]
