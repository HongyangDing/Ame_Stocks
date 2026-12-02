"""Source, session and cross-product semantics for S12 REST bars."""

from __future__ import annotations

import gzip
import hashlib
import json
import math
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import polars as pl
import pyarrow as pa

from ame_stocks_api.artifacts import ArtifactError, safe_relative_path
from ame_stocks_api.audit.daily_products import DAILY_BARS_AVAILABLE_FROM
from ame_stocks_api.audit.market import MarketAuditTolerance
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s12_daily_rest_contract import (
    COMPARISON_COLUMNS,
    DAILY_REST_CONTRACT,
    PRICE_SOURCE,
)
from ame_stocks_api.silver.s75_daily_identity import DailyIdentity, DailyIdentityBinding
from ame_stocks_core import PROVIDER_CONTRACT_VERSION, ProviderDataset, ProviderRequest

NEW_YORK = ZoneInfo("America/New_York")
COMPARISON_TOLERANCE = MarketAuditTolerance()
_MAX_INT = (1 << 63) - 1


class DailyRestError(ArtifactError):
    """The staged S12 input or release could not be verified."""


@dataclass(frozen=True, slots=True)
class RestSource:
    session: date
    manifest: ArtifactPin
    page: ArtifactPin
    raw_sha256: str
    raw_bytes: int
    row_count: int
    captured_at: datetime
    available: date
    exchange_close: datetime


def request_for(session: date) -> ProviderRequest:
    return ProviderRequest(ProviderDataset.DAILY_BARS, session, session, adjusted=False)


def source_path(session: date) -> str:
    return f"manifests/massive/daily_bars/{request_for(session).request_id}.json"


def read_source(root: Path, session: date) -> RestSource:
    if session < DAILY_BARS_AVAILABLE_FROM:
        raise DailyRestError("S12 REST source is outside the archived entitlement window")
    request = request_for(session)
    manifest_path = source_path(session)
    manifest_bytes = safe_relative_path(root, manifest_path).read_bytes()
    manifest = json.loads(manifest_bytes)
    if not isinstance(manifest, dict) or (
        manifest.get("status") != "complete"
        or manifest.get("manifest_schema_version") != 1
        or manifest.get("provider") != "massive"
        or manifest.get("provider_contract_version") != PROVIDER_CONTRACT_VERSION
        or manifest.get("dataset") != "daily_bars"
        or manifest.get("request") != request.canonical_dict()
        or manifest.get("request_id") != request.request_id
        or manifest.get("checkpoint") is not None
    ):
        raise DailyRestError(f"S12 request, scope or completion differs for {session}")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or len(artifacts) != 1:
        raise DailyRestError(f"S12 requires one grouped REST page for {session}")
    item = artifacts[0]
    expected_path = f"bronze/massive/daily_bars/request_id={request.request_id}/page-00000.json.gz"
    if not isinstance(item, dict) or (
        item.get("path") != expected_path
        or type(item.get("sequence")) is not int
        or item["sequence"] != 0
        or item.get("is_last") is not True
        or item.get("next_continuation") not in (None, "")
        or item.get("content_type") != "application/json"
    ):
        raise DailyRestError(f"S12 page metadata differs for {session}")
    rows = _count(item.get("record_count"), "record_count")
    if rows == 0:
        raise DailyRestError(f"S12 REST response is empty for trading date {session}; no publish")
    captured = utc_timestamp(manifest["completed_at"])
    close = xcals.get_calendar("XNYS").session_close(session.isoformat()).to_pydatetime()
    if captured < close:
        raise DailyRestError(f"S12 REST response was captured before exchange close for {session}")
    compressed = ArtifactPin(expected_path, item["stored_sha256"], item["compressed_bytes"])
    raw = ArtifactPin(expected_path, item["raw_sha256"], item["raw_bytes"])
    return RestSource(
        session,
        ArtifactPin(manifest_path, hashlib.sha256(manifest_bytes).hexdigest(), len(manifest_bytes)),
        compressed,
        raw.sha256,
        raw.bytes,
        rows,
        captured,
        first_xnys_open_after(captured)[0],
        close,
    )


def utc_timestamp(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None or stamp.utcoffset() is None:
        raise DailyRestError("S12 requires a timezone-aware timestamp")
    return stamp.astimezone(UTC)


def read_rows(root: Path, source: RestSource) -> list[object]:
    content = safe_relative_path(root, source.page.path).read_bytes()
    if (
        len(content) != source.page.bytes
        or hashlib.sha256(content).hexdigest() != source.page.sha256
    ):
        raise DailyRestError(f"S12 compressed REST page differs for {source.session}")
    raw = gzip.decompress(content)
    if len(raw) != source.raw_bytes or hashlib.sha256(raw).hexdigest() != source.raw_sha256:
        raise DailyRestError(f"S12 raw REST page differs for {source.session}")
    page = json.loads(raw)
    if not isinstance(page, dict) or (
        page.get("status") != "OK"
        or page.get("adjusted") is not False
        or not isinstance(page.get("request_id"), str)
        or not page["request_id"].strip()
        or page.get("next_url") not in (None, "")
    ):
        raise DailyRestError(f"S12 unadjusted response envelope differs for {source.session}")
    result = page.get("results")
    # The official results array may be omitted when empty. There is no eligible empty session.
    if not isinstance(result, list) or not result:
        raise DailyRestError(f"S12 has no REST result rows for {source.session}")
    fields = (
        ("queryCount", "resultsCount", "count")
        if "count" in page
        else ("queryCount", "resultsCount")
    )
    if source.row_count != len(result) or any(
        _count(page.get(name), name) != len(result) for name in fields
    ):
        raise DailyRestError(f"S12 REST result counts differ for {source.session}")
    return result


def materialize(
    root: Path, source: RestSource, identity: DailyIdentityBinding
) -> tuple[pa.Table, dict[str, int]]:
    if source.session != identity.session:
        raise DailyRestError("S12 source and identity must be bound to the same session")
    raw_rows = read_rows(root, source)
    tickers = Counter(
        row["T"] for row in raw_rows if isinstance(row, dict) and _ticker(row.get("T"))
    )
    matches = identity.resolve(root, set(tickers))
    missing = DailyIdentity(identity.missing_status)
    session = source.session
    nominal = datetime.combine(session, time(16), NEW_YORK)
    nominal_ms = int(nominal.timestamp()) * 1000
    common = {
        "session_date": session,
        "requested_session_date": session,
        "exchange_close_utc": source.exchange_close,
        "is_half_day": source.exchange_close.astimezone(NEW_YORK).time() < time(16),
        "source_capture_at_utc": source.captured_at,
        "source_archive_available_session": source.available,
        "price_source": PRICE_SOURCE,
    }
    prefix = f"{session.isoformat()}:{source.page.sha256}:"
    prepared = []
    for ordinal, value in enumerate(raw_rows):
        raw = value if isinstance(value, dict) else {}
        row = _market_row(raw, nominal_ms)
        ticker = row["ticker_at_source"]
        match = matches.get(ticker, missing)
        row.update(
            common,
            source_record_id=f"{prefix}{ordinal}",
            source_row_ordinal=ordinal,
            source_ticker_key_unique=tickers[ticker] == 1,
            identity_link_status=match.status,
            asset_id=match.asset_id,
            canonical_composite_figi=match.composite_figi,
            alias_segment_id=match.alias_segment_id,
            alias_resolution_version_id=match.alias_version_id,
            external_figi_attempt_id=match.external_figi_attempt_id,
            identity_evidence_available_session=match.evidence_available_session,
            identity_available_session=match.available_session,
            active_cs_membership=match.active_common_stock,
            research_identity_eligible=_complete_link(match),
        )
        if not isinstance(value, dict):
            row["qa_flags"].append("invalid_source_row")
        prepared.append(row)

    asset_counts = Counter(row["asset_id"] for row in prepared if row["asset_id"] is not None)
    summary: Counter[str] = Counter()
    for row in prepared:
        asset = row["asset_id"]
        unique = None if asset is None else asset_counts[asset] == 1
        row["asset_session_key_unique"] = unique
        flags = row["qa_flags"]
        if not row["source_ticker_key_unique"] and row["ticker_at_source"] is not None:
            flags.append("duplicate_source_ticker")
        if unique is False:
            flags.append("same_session_asset_collision")
        if not row["research_identity_eligible"]:
            flags.append("unresolved_identity")
        eligible = (
            row["market_values_valid"]
            and row["timestamp_status"] == "nominal_window_end_et"
            and row["otc"] is False
            and row["source_ticker_key_unique"]
            and row["research_identity_eligible"]
            and unique is True
        )
        row["s12_research_bar_eligible"] = eligible
        summary["research_bar_rows"] += eligible
        summary["invalid_market_value_rows"] += not row["market_values_valid"]
        summary["noncanonical_timestamp_rows"] += row["timestamp_status"] != "nominal_window_end_et"
        summary["unexpected_otc_rows"] += row["otc"] is True
        summary["duplicate_source_ticker_rows"] += "duplicate_source_ticker" in flags
        summary["asset_collision_rows"] += unique is False
        summary["exact_identity_rows"] += row["research_identity_eligible"]
        summary["external_figi_identity_rows"] += row["external_figi_attempt_id"] is not None
        summary["vwap_missing_rows"] += row["vwap_missing"]
        summary["transactions_missing_rows"] += row["transactions_missing"]
        summary["otc_flag_missing_rows"] += row["otc_flag_missing"]
        summary["invalid_eligible_rows"] += eligible and bool(flags)

    table = pa.Table.from_pylist(prepared, schema=DAILY_REST_CONTRACT.arrow_schema)
    summary["source_row_count"] = source.row_count
    summary["source_row_loss"] = abs(table.num_rows - source.row_count)
    if summary["source_row_loss"] or summary["invalid_eligible_rows"]:
        raise DailyRestError(f"S12 failed row preservation or eligibility QA for {session}")
    return table, dict(summary)


def _market_row(raw: dict[str, object], nominal_ms: int) -> dict[str, object]:
    ticker = raw.get("T")
    raw_timestamp = _integer(raw.get("t"))
    timestamp = (
        raw_timestamp * 1_000_000
        if raw_timestamp is not None and 0 <= raw_timestamp <= _MAX_INT // 1_000_000
        else None
    )
    prices = [_number(raw.get(name)) for name in ("o", "h", "l", "c")]
    open_, high, low, close = prices
    volume = _number(raw.get("v"))
    n = _integer(raw.get("n"))
    vw = _number(raw.get("vw"))
    vwap_missing = raw.get("vw") is None
    transactions_missing = raw.get("n") is None
    otc_raw = raw.get("otc")
    flags: list[str] = []
    if not _ticker(ticker):
        flags.append("invalid_ticker")
    if (
        any(price is None or price <= 0 for price in prices)
        or not low <= min(open_, close) <= max(open_, close) <= high
        or volume is None
        or volume < 0
    ):
        flags.append("invalid_ohlcv")
    if not transactions_missing and (n is None or n < 0):
        flags.append("invalid_transactions")
    if not vwap_missing and (vw is None or vw < 0):
        flags.append("invalid_vwap")
    if otc_raw is not None and type(otc_raw) is not bool:
        flags.append("invalid_otc_flag")
    valid = not flags
    if otc_raw is True:
        flags.append("unexpected_otc")
    if raw_timestamp != nominal_ms:
        flags.append("noncanonical_timestamp")
    return {
        "ticker_at_source": ticker if isinstance(ticker, str) else None,
        "source_window_end_ms": raw_timestamp,
        "provider_window_end_utc": timestamp,
        "timestamp_status": (
            "nominal_window_end_et"
            if raw_timestamp == nominal_ms
            else "invalid_timestamp"
            if timestamp is None
            else "noncanonical_window_end_et"
        ),
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
        "transactions": n,
        "transactions_missing": transactions_missing,
        "vwap": vw,
        "vwap_missing": vwap_missing,
        "otc": False if otc_raw is None else otc_raw if type(otc_raw) is bool else None,
        "otc_flag_missing": otc_raw is None,
        "market_values_valid": valid,
        "qa_flags": flags,
    }


def _complete_link(match: DailyIdentity) -> bool:
    return bool(
        match.asset_id
        and match.composite_figi
        and match.available_session
        and match.evidence_available_session
        and (match.external_figi_attempt_id or (match.alias_segment_id and match.alias_version_id))
    )


def _ticker(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value.strip() == value


def _number(value: object) -> float | None:
    if type(value) not in (int, float):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def _integer(value: object) -> int | None:
    return value if type(value) is int and -_MAX_INT - 1 <= value <= _MAX_INT else None


def _count(value: object, name: str) -> int:
    if type(value) is not int or value < 0:
        raise DailyRestError(f"S12 {name} is not a nonnegative integer")
    return value


def compare_to_flat(rest: pa.Table, flat: pa.Table) -> dict[str, int]:
    """Compare unique raw tickers, independently of identity and research eligibility."""

    key = "ticker_at_source"
    fields = COMPARISON_COLUMNS[1:]

    def project(table: pa.Table, name: str) -> pl.DataFrame:
        return (
            pl.from_arrow(table.select(COMPARISON_COLUMNS), rechunk=False)
            .filter(
                pl.col(key).is_not_null()
                & (pl.col(key).str.len_chars() > 0)
                & (pl.col(key).str.strip_chars() == pl.col(key))
            )
            .with_columns(pl.len().over(key).alias(f"{name}_count"))
            .unique(key, keep="any")
            .rename({field: f"{name}_{field}" for field in fields})
        )

    r, f = pl.col("rest_count"), pl.col("flat_count")
    common = r.is_not_null() & f.is_not_null()
    unique = (r == 1) & (f == 1)
    expressions = [
        common.sum().alias("common_tickers"),
        (r.is_not_null() & f.is_null()).sum().alias("rest_only_tickers"),
        (r.is_null() & f.is_not_null()).sum().alias("flat_only_tickers"),
        (common & ~unique).sum().alias("duplicate_common_tickers"),
    ]
    for field in fields:
        rv, fv = pl.col(f"rest_{field}"), pl.col(f"flat_{field}")
        comparable = unique & rv.is_not_null() & fv.is_not_null()
        if field == "transactions":
            different = rv != fv
        else:
            tolerance = COMPARISON_TOLERANCE
            absolute = tolerance.volume_absolute if field == "volume" else tolerance.price_absolute
            relative = tolerance.volume_relative if field == "volume" else tolerance.price_relative
            comparable &= rv.is_finite() & fv.is_finite()
            limit = pl.max_horizontal(
                pl.lit(absolute), pl.max_horizontal(rv.abs(), fv.abs()) * relative
            )
            different = (rv - fv).abs() > limit
        expressions.extend(
            (
                comparable.sum().alias(f"{field}_compared"),
                (comparable & different).sum().alias(f"{field}_mismatch"),
            )
        )
    return (
        project(rest, "rest")
        .join(project(flat, "flat"), on=key, how="full", coalesce=True)
        .select(expressions)
        .row(0, named=True)
    )
