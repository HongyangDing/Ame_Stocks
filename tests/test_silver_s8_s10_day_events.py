from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_silver_s8_ipos import _row as _listing
from test_silver_s8_ipos import _write_manifest as _write_ipos
from test_silver_s9_s10_corporate_actions import _dividend, _split, _write_manifest
from test_silver_s11_day_bars import _daily_member, _daily_snapshot, _write_membership

from ame_stocks_api.silver import s8_s10_event_release as releases
from ame_stocks_api.silver import s75_event_identity as identity
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.incremental_s75_completion_runtime import S75_CURRENT_MARKER_PATH
from ame_stocks_api.silver.s8_ipos import build_s8_ipos, verify_s8_ipos
from ame_stocks_api.silver.s9_s10_corporate_actions import (
    build_s9_s10_corporate_actions,
    verify_s9_s10_corporate_actions,
)
from ame_stocks_api.silver.s9_s10_economic_events import _REVIEWED_SPLITS
from ame_stocks_core import ProviderDataset


def _snapshot(root: Path, monkeypatch: pytest.MonkeyPatch, *partitions):
    original = _daily_snapshot(*partitions)
    content = b'{"fixture":true}'
    pin = ArtifactPin(
        "controls/s75-history.json", hashlib.sha256(content).hexdigest(), len(content)
    )
    snapshot = replace(original, marker=pin)
    for relative in (pin.path, S75_CURRENT_MARKER_PATH):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    def read(_root, marker=None):
        assert marker in (None, pin)
        return snapshot

    monkeypatch.setattr(identity, "load_daily_identity_snapshot", read)


def test_ipo_uses_day_local_version_and_quarantines_ambiguous_listing_age(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    friday, monday = date(2024, 6, 14), date(2024, 6, 17)
    _write_ipos(
        tmp_path,
        start=friday,
        end=monday,
        rows=[
            _listing("AAA", friday.isoformat()),
            _listing("AAA", monday.isoformat()),
            _listing("BBB", monday.isoformat()),
        ],
    )
    first = _daily_member("AAA", version="first")
    monday_aaa = _daily_member("AAA", version="later", asset_id=first["asset_id"])
    monday_bbb = _daily_member("BBB", version="later")
    _snapshot(
        tmp_path,
        monkeypatch,
        _write_membership(tmp_path, friday, first),
        _write_membership(tmp_path, monday, monday_aaa, monday_bbb),
    )
    # Cross an opening only after output staging so availability must move forward.
    before_open = datetime(2026, 9, 1, 13, 29, tzinfo=UTC)
    after_open = datetime(2026, 9, 1, 13, 31, tzinfo=UTC)
    moments = iter((before_open, after_open, after_open, after_open))
    monkeypatch.setattr(
        releases,
        "datetime",
        SimpleNamespace(
            now=lambda _tz: next(moments),
            fromisoformat=datetime.fromisoformat,
        ),
    )
    result = build_s8_ipos(tmp_path)
    rows = pq.read_table(tmp_path / result.output_artifact.path).to_pylist()
    assert result.release_available_session == date(2026, 9, 2)
    assert {row["event_available_session"] for row in rows} == {date(2026, 9, 2)}
    assert [row["alias_resolution_version_id"] for row in rows] == [
        first["alias_resolution_version_id"],
        monday_aaa["alias_resolution_version_id"],
        monday_bbb["alias_resolution_version_id"],
    ]
    assert [row["listing_age_representative"] for row in rows] == [False, False, True]
    assert result.summary["assets_with_ambiguous_listing_dates"] == 1
    assert (
        verify_s8_ipos(tmp_path, release_id=result.release_id).output_artifact
        == result.output_artifact
    )
    with monkeypatch.context() as guard:
        guard.setattr(
            releases, "_load_inputs", lambda *_args, **_kwargs: pytest.fail("no-op reread data")
        )
        replay = build_s8_ipos(tmp_path)
    assert replay.reused and replay.release_id == result.release_id

    prior = identity.load_daily_identity_snapshot(tmp_path)
    new_session = date(2024, 6, 18)
    new_part = _write_membership(tmp_path, new_session, _daily_member("AAA"))
    advanced = replace(prior, partitions={**prior.partitions, new_session: new_part})
    (tmp_path / S75_CURRENT_MARKER_PATH).write_bytes(b'{"advanced":true}')
    monkeypatch.setattr(identity, "load_daily_identity_snapshot", lambda *_args: advanced)
    with monkeypatch.context() as guard:
        guard.setattr(
            releases,
            "_load_inputs",
            lambda *_args, **_kwargs: pytest.fail("irrelevant-day rebuild"),
        )
        replay = build_s8_ipos(tmp_path)
    assert replay.reused and replay.release_id == result.release_id


def test_actions_bind_the_event_session_and_prevent_a_duplicate_adjustment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session_text, units, new_ticker, old_ticker, new_id, old_id, url = _REVIEWED_SPLITS[0]
    session = date.fromisoformat(session_text)
    friday = date(2023, 9, 8)
    member = _daily_member(new_ticker, version="action_day")
    old_member = _daily_member(old_ticker, version="old", asset_id=member["asset_id"])
    _snapshot(
        tmp_path,
        monkeypatch,
        _write_membership(tmp_path, friday, _daily_member(new_ticker, version="unrelated")),
        _write_membership(tmp_path, session, member, old_member, _daily_member("AAA")),
    )
    _write_manifest(
        tmp_path,
        ProviderDataset.SPLITS,
        [
            _split(new_id, new_ticker, session_text, units, 1, adjustment_type="reverse_split"),
            _split(old_id, old_ticker, session_text, units, 1, adjustment_type="reverse_split"),
            _split("unreviewed-1", "AAA", session_text, 1, 2),
            _split("unreviewed-2", "AAA", session_text, 2, 4),
            _split("distinct", "AAA", session_text, 1, 3),
        ],
        start=friday,
        end=session,
    )
    _write_manifest(
        tmp_path,
        ProviderDataset.DIVIDENDS,
        [_dividend("D1", new_ticker, session_text), _dividend("W", new_ticker, "2023-09-09")],
        start=friday,
        end=session,
    )
    result = build_s9_s10_corporate_actions(tmp_path, now=datetime(2026, 9, 1, 13, 31, tzinfo=UTC))
    splits = {
        row["provider_event_id"]: row
        for row in pq.read_table(tmp_path / result.split_output_artifact.path).to_pylist()
    }
    assert splits[new_id]["split_adjustment_candidate"]
    assert splits[new_id]["alias_resolution_version_id"] == member["alias_resolution_version_id"]
    assert (
        splits[old_id]["selected_for_adjustment"]
        and not splits[old_id]["split_adjustment_candidate"]
    )
    assert splits[new_id]["economic_event_id"] == splits[old_id]["economic_event_id"]
    assert splits[old_id]["reviewed_evidence_url"] == url
    assert not splits["unreviewed-1"]["split_adjustment_candidate"]
    assert splits["unreviewed-2"]["adjustment_binding_status"] == "ambiguous_economic_overlap"
    assert splits["distinct"]["split_adjustment_candidate"]
    assert splits[new_id]["price_factor_old_to_new"] == units
    dividends = {
        row["provider_event_id"]: row
        for row in pq.read_table(tmp_path / result.dividend_output_artifact.path).to_pylist()
    }
    assert dividends["D1"]["total_return_adjustment_candidate"]
    assert dividends["W"]["identity_binding_status"] == "non_xnys_event_date"
    assert not dividends["W"]["total_return_adjustment_candidate"]
    assert result.release_available_session == date(2026, 9, 2)
    assert verify_s9_s10_corporate_actions(tmp_path).release_id == result.release_id
    assert build_s9_s10_corporate_actions(tmp_path).release_id == result.release_id
    release = json.loads((tmp_path / result.release_artifact.path).read_text())
    assert release["release_available_session"] == "2026-09-02"


def test_value_replay_streams_both_sides_and_checks_each_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([("value", pa.int64())])
    rows = [{"value": i} for i in range(5)]
    path = tmp_path / "batches.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    monkeypatch.setattr(releases, "_REPLAY_BATCH_ROWS", 2)
    monkeypatch.setattr(
        pq.ParquetFile, "read", lambda *_args: pytest.fail("replay read an entire Parquet table")
    )
    releases._verify_row_batches(pq.ParquetFile(path), "events", rows, schema)
    changed = [*rows[:2], {"value": 100}, *rows[3:]]
    with pytest.raises(releases.EventReleaseError, match="starting 2"):
        releases._verify_row_batches(pq.ParquetFile(path), "events", changed, schema)
