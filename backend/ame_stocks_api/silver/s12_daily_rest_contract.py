"""Silver contract for the independent, unadjusted REST daily market summary."""

from ame_stocks_api.silver.contracts import (
    ArrowType as A,
)
from ame_stocks_api.silver.contracts import (
    ColumnSpec,
    QAMetric,
    QAOperator,
    QARule,
    QASeverity,
    QAStatus,
    TableContract,
)

PRICE_SOURCE = "provider_daily_rest"
PRICE_FIELDS = ("open", "high", "low", "close")
COMPARISON_COLUMNS = ("ticker_at_source", *PRICE_FIELDS, "volume", "transactions")

DAILY_REST_CONTRACT = TableContract(
    domain="market",
    table=PRICE_SOURCE,
    schema_version=1,
    description=(
        "Unadjusted, exchange-listed REST daily observations with same-session identity. "
        "The vendor aggregate window end, exchange close and project availability are distinct."
    ),
    grain="One exact Bronze response row in one requested XNYS trading date.",
    primary_key=("source_record_id",),
    partition_by=("session_date",),
    sort_by=("source_row_ordinal",),
    source_datasets=("daily_bars", "universe_daily", "external_figi_resolution"),
    columns=(
        ColumnSpec("source_record_id", A.STRING, False, "Date, gzip SHA-256 and row ordinal."),
        ColumnSpec("source_row_ordinal", A.INT64, False, "Zero-based position in results."),
        ColumnSpec("session_date", A.DATE32, False, "XNYS partition date from the request."),
        ColumnSpec("requested_session_date", A.DATE32, False, "Exact Bronze request date."),
        ColumnSpec("price_source", A.STRING, False, "Always provider_daily_rest."),
        ColumnSpec("ticker_at_source", A.STRING, True, "Exact case-sensitive provider ticker."),
        ColumnSpec("source_window_end_ms", A.INT64, True, "Raw provider t in Unix milliseconds."),
        ColumnSpec("provider_window_end_utc", A.TIMESTAMP_NS_UTC, True, "Decoded provider t."),
        ColumnSpec("timestamp_status", A.STRING, False, "Whether t is the nominal 16:00 ET end."),
        ColumnSpec("exchange_close_utc", A.TIMESTAMP_NS_UTC, False, "Actual scheduled XNYS close."),
        ColumnSpec("is_half_day", A.BOOLEAN, False, "Scheduled XNYS early close."),
        *(
            ColumnSpec(name, A.FLOAT64, True, f"Unadjusted REST daily {name}.")
            for name in PRICE_FIELDS
        ),
        ColumnSpec("volume", A.FLOAT64, True, "Provider volume, including fractional shares."),
        ColumnSpec("vwap", A.FLOAT64, True, "Optional provider aggregate-window VWAP."),
        ColumnSpec("vwap_missing", A.BOOLEAN, False, "REST vw was absent or explicitly null."),
        ColumnSpec("transactions", A.INT64, True, "Optional provider transaction count."),
        ColumnSpec("transactions_missing", A.BOOLEAN, False, "REST n was absent or null."),
        ColumnSpec("otc", A.BOOLEAN, True, "REST OTC flag, with absence interpreted as false."),
        ColumnSpec("otc_flag_missing", A.BOOLEAN, False, "REST otc was absent or null."),
        ColumnSpec("market_values_valid", A.BOOLEAN, False, "Source OHLCV/optional values valid."),
        ColumnSpec("source_ticker_key_unique", A.BOOLEAN, False, "Source ticker occurs once."),
        ColumnSpec("identity_link_status", A.STRING, False, "Same-session S7.5 lookup outcome."),
        ColumnSpec("asset_id", A.STRING, True, "Canonical asset of a complete daily identity."),
        ColumnSpec("canonical_composite_figi", A.STRING, True, "Daily canonical Composite FIGI."),
        ColumnSpec("alias_segment_id", A.STRING, True, "Exact same-session native alias segment."),
        ColumnSpec("alias_resolution_version_id", A.STRING, True, "Native alias version on date."),
        ColumnSpec("external_figi_attempt_id", A.STRING, True, "Scoped FIGI evidence alternative."),
        ColumnSpec(
            "identity_evidence_available_session", A.DATE32, True, "Identity evidence date."
        ),
        ColumnSpec("identity_available_session", A.DATE32, True, "Usable daily identity date."),
        ColumnSpec("active_cs_membership", A.BOOLEAN, False, "Exact daily active CS membership."),
        ColumnSpec("research_identity_eligible", A.BOOLEAN, False, "Complete identity linkage."),
        ColumnSpec("asset_session_key_unique", A.BOOLEAN, True, "One row for the linked asset."),
        ColumnSpec(
            "s12_research_bar_eligible", A.BOOLEAN, False, "Valid non-OTC bar and unique identity."
        ),
        ColumnSpec(
            "qa_flags", A.LIST_STRING, False, "Row issues, never filled from another product."
        ),
        ColumnSpec(
            "source_capture_at_utc", A.TIMESTAMP_NS_UTC, False, "Bronze completion instant."
        ),
        ColumnSpec(
            "source_archive_available_session", A.DATE32, False, "First open after capture."
        ),
    ),
    qa_rules=(
        QARule(
            "source_row_loss",
            QASeverity.CRITICAL,
            QAMetric.NUMERATOR,
            QAOperator.EQUAL,
            0.0,
            QAStatus.FAILED,
            "Every Bronze row is retained exactly once with its original ordinal.",
        ),
        QARule(
            "invalid_eligible_rows",
            QASeverity.CRITICAL,
            QAMetric.NUMERATOR,
            QAOperator.EQUAL,
            0.0,
            QAStatus.FAILED,
            "No source, identity, or duplicate-key issue enters the eligible subset.",
        ),
    ),
)
