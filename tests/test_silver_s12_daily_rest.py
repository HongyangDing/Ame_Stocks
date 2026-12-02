from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime, time
from pathlib import Path

import pytest
from test_silver_s11_day_bars import (
    _daily_member,
    _daily_snapshot,
    _write_flat_day,
    _write_membership,
)
from test_silver_s11_day_bars import _row as _flat_row

from ame_stocks_api.cli import silver_daily_rest as cli
from ame_stocks_api.silver import s11_daily_release as s11
from ame_stocks_api.silver import s12_daily_release as s12
from ame_stocks_api.silver import s12_rest_market as rest
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75_CURRENT_MARKER_PATH
from ame_stocks_api.silver.s75_daily_identity import DailyIdentityBinding
from ame_stocks_core import PROVIDER_CONTRACT_VERSION

WEDNESDAY = date(2024, 11, 27)
HALF_DAY = date(2024, 11, 29)
MONDAY = date(2024, 12, 2)
NOW = datetime(2026, 9, 1, 13, 31, tzinfo=UTC)


def rest_row(ticker: str, session: date) -> dict[str, object]:
    stamp = datetime.combine(session, time(16), rest.NEW_YORK)
    return {
        "T": ticker,
        "o": 10.0,
        "h": 13.0,
        "l": 9.0,
        "c": 11.0,
        "v": 300.25,
        "t": int(stamp.timestamp()) * 1000,
    }


def write_rest(root: Path, session: date, rows: list[object], **changes) -> tuple[Path, Path]:
    request = rest.request_for(session)
    results = {
        "adjusted": False,
        "queryCount": len(rows),
        "resultsCount": len(rows),
        "results": rows,
        "status": "OK",
        "request_id": f"provider-{session}",
    }
    raw = json.dumps({**results, **changes}).encode()
    compressed = gzip.compress(raw, mtime=0)
    relative = f"bronze/massive/daily_bars/request_id={request.request_id}/page-00000.json.gz"
    page = root / relative
    page.parent.mkdir(parents=True, exist_ok=True)
    page.write_bytes(compressed)
    manifest = root / rest.source_path(session)
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(
        json.dumps(
            {
                "manifest_schema_version": 1,
                "provider": "massive",
                "provider_version": "test",
                "provider_contract_version": PROVIDER_CONTRACT_VERSION,
                "dataset": "daily_bars",
                "request": request.canonical_dict(),
                "request_id": request.request_id,
                "status": "complete",
                "checkpoint": None,
                "completed_at": "2026-08-20T12:00:00+00:00",
                "artifacts": [
                    {
                        "sequence": 0,
                        "path": relative,
                        "is_last": True,
                        "next_continuation": None,
                        "content_type": "application/json",
                        "record_count": len(rows),
                        "raw_bytes": len(raw),
                        "raw_sha256": hashlib.sha256(raw).hexdigest(),
                        "compressed_bytes": len(compressed),
                        "stored_sha256": hashlib.sha256(compressed).hexdigest(),
                    }
                ],
            }
        )
    )
    return manifest, page


@pytest.fixture
def daily_inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(s12, "DAILY_BARS_AVAILABLE_FROM", WEDNESDAY)
    snapshots = {}

    def publish_identity(*parts, label="initial"):
        snapshot = _daily_snapshot(*parts, label=label)
        payload = f"frozen snapshot {label}".encode()
        relative = f"controls/{label}.json"
        for name in (relative, S75_CURRENT_MARKER_PATH):
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
        snapshot = replace(
            snapshot,
            marker=ArtifactPin(
                relative,
                hashlib.sha256(payload).hexdigest(),
                len(payload),
            ),
        )
        snapshots[None] = snapshots[snapshot.marker] = snapshot
        return snapshot

    def load(_root, marker=None):
        return snapshots[marker]

    monkeypatch.setattr(s11, "load_daily_identity_snapshot", load)
    monkeypatch.setattr(s12, "load_daily_identity_snapshot", load)
    return publish_identity


def test_rest_half_day_keeps_both_clocks_and_optional_fields(
    tmp_path: Path,
    daily_inputs,
) -> None:
    part = _write_membership(tmp_path, HALF_DAY, _daily_member("AAA", version="day"))
    identity = daily_inputs(part)
    rows = [rest_row("AAA", HALF_DAY), {**rest_row("BBB", HALF_DAY), "n": 55, "vw": 10.25}]
    write_rest(tmp_path, HALF_DAY, rows)
    table, qa = rest.materialize(
        tmp_path,
        rest.read_source(tmp_path, HALF_DAY),
        identity.bind(HALF_DAY),
    )
    first, second = table.to_pylist()
    assert first["session_date"] == first["requested_session_date"] == HALF_DAY
    assert first["price_source"] == "provider_daily_rest"
    assert first["provider_window_end_utc"] == datetime(2024, 11, 29, 21, tzinfo=UTC)
    assert first["exchange_close_utc"] == datetime(2024, 11, 29, 18, tzinfo=UTC)
    assert first["is_half_day"] and first["s12_research_bar_eligible"]
    assert first["transactions"] is None and first["transactions_missing"]
    assert first["vwap"] is None and first["vwap_missing"]
    assert first["volume"] == 300.25
    assert first["otc"] is False and first["otc_flag_missing"]
    assert first["source_archive_available_session"] == date(2026, 8, 20)
    assert second["transactions"] == 55 and second["vwap"] == 10.25
    assert not second["s12_research_bar_eligible"]
    assert qa["source_row_count"] == 2 and qa["vwap_missing_rows"] == 1


def test_quarantines_bad_values_occluded_identity_and_duplicate_keys(
    tmp_path: Path,
    daily_inputs,
) -> None:
    date_ = WEDNESDAY
    member = _daily_member("AAA")
    # A second source ticker can bind to the same asset; neither is allowed to win.
    members = (
        member,
        _daily_member("BBB", asset_id=member["asset_id"]),
        _daily_member("CCC"),
        _daily_member("DDD"),
    )
    identity = daily_inputs(_write_membership(tmp_path, date_, *members))
    rows = [
        rest_row("AAA", date_),
        rest_row("BBB", date_),
        rest_row("CCC", date_),
        rest_row("CCC", date_),
        {
            **rest_row("DDD", date_),
            "otc": True,
            "nw": "ignored",
            "vw": "broken",
            "n": True,
            "t": 0,
            "h": -5.0,
        },
        "unexpected value",
    ]
    write_rest(tmp_path, date_, rows)
    table, qa = rest.materialize(tmp_path, rest.read_source(tmp_path, date_), identity.bind(date_))
    assert table.num_rows == len(rows)
    assert qa["asset_collision_rows"] == 4 and qa["duplicate_source_ticker_rows"] == 2
    assert qa["unexpected_otc_rows"] == qa["noncanonical_timestamp_rows"] - 1 == 1
    assert qa["research_bar_rows"] == 0
    result = table.to_pylist()
    assert [row["source_row_ordinal"] for row in result] == list(range(len(rows)))
    assert all(not row["s12_research_bar_eligible"] for row in result)
    assert set(result[4]["qa_flags"]) >= {
        "invalid_transactions",
        "invalid_vwap",
        "unexpected_otc",
        "noncanonical_timestamp",
        "invalid_ohlcv",
    }
    assert result[4]["vwap"] is None and not result[4]["vwap_missing"]


@pytest.mark.parametrize("changes", [{"adjusted": True}, {"resultsCount": 4}, {"results": None}])
def test_envelope_failures_are_not_valid_trading_days(tmp_path: Path, changes: dict) -> None:
    write_rest(tmp_path, WEDNESDAY, [rest_row("AAA", WEDNESDAY)], **changes)
    source = rest.read_source(tmp_path, WEDNESDAY)
    with pytest.raises(
        rest.DailyRestError, match=r"response envelope|counts differ|no REST result"
    ):
        rest.read_rows(tmp_path, source)


def test_early_capture_is_not_a_final_session_bar(tmp_path: Path) -> None:
    manifest, _ = write_rest(tmp_path, HALF_DAY, [rest_row("AAA", HALF_DAY)])
    doc = json.loads(manifest.read_bytes())
    doc["completed_at"] = "2024-11-29T17:59:59+00:00"
    manifest.write_text(json.dumps(doc))
    with pytest.raises(rest.DailyRestError, match="before exchange close"):
        rest.read_source(tmp_path, HALF_DAY)


def test_comparison_keeps_ticker_coverage_but_does_not_choose_duplicate_winners(
    tmp_path: Path,
) -> None:
    date_ = WEDNESDAY
    binding = DailyIdentityBinding(date_, None, "after_s7_5_cutoff")
    write_rest(
        tmp_path,
        date_,
        [
            rest_row("AAA", date_),
            {**rest_row("AAA", date_), "v": 1.0},
            rest_row("BBB", date_),
        ],
    )
    first, _ = rest.materialize(tmp_path, rest.read_source(tmp_path, date_), binding)
    write_rest(tmp_path, date_, [rest_row("AAA", date_), rest_row("BBB", date_)])
    second, _ = rest.materialize(tmp_path, rest.read_source(tmp_path, date_), binding)
    delta = rest.compare_to_flat(first, second)
    assert delta["common_tickers"] == 2
    assert delta["duplicate_common_tickers"] == 1
    assert delta["volume_compared"] == 1 and delta["volume_mismatch"] == 0
    assert delta["transactions_compared"] == 0


def test_missing_entitlement_and_interior_gap_are_not_filled(tmp_path: Path, daily_inputs) -> None:
    with pytest.raises(rest.DailyRestError, match="entitlement"):
        rest.read_source(tmp_path, date(2016, 7, 12))
    for date_ in (WEDNESDAY, MONDAY):
        write_rest(tmp_path, date_, [rest_row("AAA", date_)])
    with pytest.raises(rest.DailyRestError, match="missing 1 expected session"):
        s12.build_s12_daily_rest(tmp_path, through=MONDAY, now=NOW)
    assert not (tmp_path / s12.CURRENT_MARKER_PATH).exists()


def test_incremental_reuses_existing_price_parts_and_repairs_only_changed_dates(
    tmp_path: Path,
    daily_inputs,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_identity = _daily_member("AAA", version="wednesday")
    wed = _write_membership(tmp_path, WEDNESDAY, first_identity)
    daily_inputs(wed)
    _write_flat_day(
        tmp_path,
        WEDNESDAY,
        [
            {**_flat_row("AAA", WEDNESDAY), "volume": "100"},
            _flat_row("FLATONLY", WEDNESDAY),
        ],
    )
    flat_initial = s11.build_s11_day_bars(tmp_path, now=NOW)
    _, old_page = write_rest(
        tmp_path,
        WEDNESDAY,
        [
            {**rest_row("AAA", WEDNESDAY), "n": 11},
            rest_row("RESTONLY", WEDNESDAY),
        ],
    )
    initial = s12.build_s12_daily_rest(tmp_path, through=WEDNESDAY, now=NOW).release
    initial_bytes = (tmp_path / initial.artifact.path).read_bytes()
    assert initial.summary["flat_comparison"]["common_tickers"] == 1
    assert initial.summary["flat_comparison"]["rest_only_tickers"] == 1
    assert initial.summary["flat_comparison"]["flat_only_tickers"] == 1
    assert initial.summary["flat_comparison"]["volume_mismatch"] == 1
    assert initial.read(WEDNESDAY, require_identity=True)["volume"].to_pylist() == [300.25, 300.25]
    assert initial.available_session == date(2026, 9, 2)
    with pytest.raises(rest.DailyRestError, match="not available"):
        s12.open_s12_daily_rest(tmp_path, as_of_session=date(2026, 9, 1))
    with monkeypatch.context() as context:
        context.setattr(
            s12, "load_daily_identity_snapshot", lambda *_: pytest.fail("reopened S7.5")
        )
        assert s12.build_s12_daily_rest(tmp_path, now=NOW).reused_release

    write_rest(tmp_path, HALF_DAY, [rest_row("AAA", HALF_DAY)])
    old_files = {
        old_page,
        tmp_path / wed.artifact.path,
        tmp_path / flat_initial.partitions[0].artifact.path,
        tmp_path / initial.days[WEDNESDAY].artifact.path,
    }
    old_open = Path.open

    def guard(file, *_args, **_kwargs):
        assert file not in old_files
        return old_open(file, *_args, **_kwargs)

    with monkeypatch.context() as context:
        context.setattr(Path, "open", guard)
        appended = s12.build_s12_daily_rest(tmp_path, now=NOW)
    assert appended.reused_partitions == 1
    assert appended.release.summary["state"] == "identity_pending"
    assert appended.release.summary["raw_through"] == HALF_DAY.isoformat()
    assert appended.release.summary["identity_ready_through"] == WEDNESDAY.isoformat()
    assert appended.release.summary["flat_comparison_sessions"] == 1
    with pytest.raises(rest.DailyRestError, match="identity is not ready"):
        appended.release.read(HALF_DAY, require_identity=True)
    with pytest.raises(rest.DailyRestError, match="cannot shorten"):
        s12.build_s12_daily_rest(tmp_path, through=WEDNESDAY, now=NOW)

    friday_identity = _daily_member("AAA", version="friday")
    fri = _write_membership(tmp_path, HALF_DAY, friday_identity)
    daily_inputs(wed, fri, label="followup")
    _write_flat_day(tmp_path, HALF_DAY, [_flat_row("AAA", HALF_DAY)])
    s11.build_s11_day_bars(tmp_path, now=NOW)
    caught_up = s12.build_s12_daily_rest(tmp_path, now=NOW, workers=2)
    assert caught_up.reused_partitions == caught_up.compared_again == 1
    assert caught_up.release.days[WEDNESDAY].artifact == initial.days[WEDNESDAY].artifact
    assert caught_up.release.days[HALF_DAY].artifact != appended.release.days[HALF_DAY].artifact
    assert caught_up.release.read(HALF_DAY)["alias_resolution_version_id"].to_pylist() == [
        friday_identity["alias_resolution_version_id"],
    ]
    assert s12.verify_s12_daily_rest(tmp_path, workers=2).release_id == caught_up.release.release_id
    assert (
        s12.verify_s12_daily_rest(tmp_path, release_id=initial.release_id).artifact
        == initial.artifact
    )
    assert (tmp_path / initial.artifact.path).read_bytes() == initial_bytes

    # A correction on the other product revises comparison QA without rewriting REST bars.
    _write_flat_day(tmp_path, HALF_DAY, [{**_flat_row("AAA", HALF_DAY), "volume": "300.25"}])
    s11.build_s11_day_bars(tmp_path, now=NOW)
    revised = s12.build_s12_daily_rest(tmp_path, now=NOW)
    assert revised.reused_partitions == 2 and revised.compared_again == 1
    assert revised.release.days[HALF_DAY].artifact == caught_up.release.days[HALF_DAY].artifact
    assert revised.release.days[HALF_DAY].comparison["volume_mismatch"] == 0
    monday_member = _write_membership(tmp_path, MONDAY, _daily_member("AAA"))
    daily_inputs(wed, fri, monday_member, label="beyond-rest")
    _write_flat_day(tmp_path, MONDAY, [_flat_row("AAA", MONDAY)])
    s11.build_s11_day_bars(tmp_path, now=NOW)
    unaffected = s12.build_s12_daily_rest(tmp_path, now=NOW)
    assert unaffected.reused_release and unaffected.reused_partitions == 2
    assert unaffected.release.release_id == revised.release.release_id


def test_replay_rejects_same_size_tampering_and_cli_supports_selected_dates(
    tmp_path: Path,
    daily_inputs,
    capsys: pytest.CaptureFixture[str],
) -> None:
    daily_inputs(_write_membership(tmp_path, WEDNESDAY, _daily_member("AAA")))
    _write_flat_day(tmp_path, WEDNESDAY, [_flat_row("AAA", WEDNESDAY)])
    s11.build_s11_day_bars(tmp_path, now=NOW)
    write_rest(tmp_path, WEDNESDAY, [rest_row("AAA", WEDNESDAY)])
    assert cli.main(["build", "--data-root", str(tmp_path)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["raw_through"] == WEDNESDAY.isoformat()
    assert (
        cli.main(
            [
                "verify",
                "--data-root",
                str(tmp_path),
                "--release-id",
                output["release_id"],
                "--session",
                WEDNESDAY.isoformat(),
            ]
        )
        == 0
    )
    published = s12.open_s12_daily_rest(tmp_path)
    path = tmp_path / published.days[WEDNESDAY].artifact.path
    raw = path.read_bytes()
    path.chmod(0o644)
    path.write_bytes(bytes([raw[0] ^ 0xFF]) + raw[1:])
    with pytest.raises(rest.DailyRestError, match="differs from its pin"):
        s12.build_s12_daily_rest(tmp_path)
    with pytest.raises(rest.DailyRestError, match="differs from its pin"):
        s12.verify_s12_daily_rest(tmp_path)


def test_session_mismatch_cannot_bind_a_ticker_across_dates(tmp_path: Path) -> None:
    write_rest(tmp_path, WEDNESDAY, [rest_row("AAA", WEDNESDAY)])
    with pytest.raises(rest.DailyRestError, match="same session"):
        rest.materialize(
            tmp_path,
            rest.read_source(tmp_path, WEDNESDAY),
            DailyIdentityBinding(HALF_DAY, None, "after_s7_5_cutoff"),
        )
