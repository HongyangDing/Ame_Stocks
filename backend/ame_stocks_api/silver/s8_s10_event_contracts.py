"""Day-bound event contracts. Published v1 schemas remain byte-for-byte frozen."""

from dataclasses import replace

from ame_stocks_api.silver.contracts import ArrowType, ColumnSpec, TableContract
from ame_stocks_api.silver.s8_ipo_contract import ASSET_LISTING_EVENT_CONTRACT
from ame_stocks_api.silver.s9_s10_contract import DIVIDEND_EVENT_CONTRACT, SPLIT_EVENT_CONTRACT

_IDENTITY_AVAILABLE = ColumnSpec(
    "identity_available_session",
    ArrowType.DATE32,
    True,
    "Maximum of same-session membership, partition and identity evidence availability.",
)
_ADJUSTMENT_FIELDS = (
    ColumnSpec("economic_event_id", ArrowType.STRING, True, "Canonical adjustment event key."),
    ColumnSpec(
        "adjustment_binding_status",
        ArrowType.STRING,
        False,
        "Event is usable once, superseded by reviewed evidence, or unresolved.",
    ),
)


def _daily_contract(
    v1: TableContract,
    *,
    column_descriptions: dict[str, str],
    check_descriptions: dict[str, str],
    extra_columns: tuple[ColumnSpec, ...] = (),
) -> TableContract:
    column_descriptions = {
        "asset_id": "Canonical asset from exact eligible S7.5 membership on the event session.",
        "alias_resolution_version_id": "Exact alias version carried by that daily membership.",
        "identity_binding_status": "Exact ticker lookup outcome in the event session membership.",
        **column_descriptions,
    }
    return replace(
        v1,
        schema_version=2,
        description=(
            f"Provider {v1.table} versions with exact event-session identity and "
            "independent project availability. Retrospective captures are not historical vintages."
        ),
        columns=(
            *(
                replace(column, description=column_descriptions[column.name])
                if column.name in column_descriptions
                else column
                for column in v1.columns
            ),
            _IDENTITY_AVAILABLE,
            *extra_columns,
        ),
        qa_rules=tuple(
            replace(rule, description=check_descriptions[rule.check_id])
            if rule.check_id in check_descriptions
            else rule
            for rule in v1.qa_rules
        ),
    )


DAILY_LISTING_CONTRACT = _daily_contract(
    ASSET_LISTING_EVENT_CONTRACT,
    column_descriptions={
        "listing_age_representative": (
            "At most one eligible representative per asset, only when the listing date is unique."
        ),
    },
    check_descriptions={
        "multiple_listing_age_representative_rows": "At most one candidate per asset or event.",
    },
)
DAILY_SPLIT_CONTRACT = _daily_contract(
    SPLIT_EVENT_CONTRACT,
    column_descriptions={
        "split_adjustment_candidate": (
            "One selected, day-bound version per resolved economic split; apply once."
        ),
    },
    check_descriptions={
        "split_candidate_semantics_violation_rows": (
            "Only uniquely resolved economic splits with selected native identity may apply."
        ),
    },
    extra_columns=(
        *_ADJUSTMENT_FIELDS,
        ColumnSpec(
            "reviewed_evidence_url",
            ArrowType.STRING,
            True,
            "Issuer filing for a reviewed provider duplicate on a symbol-change date.",
        ),
    ),
)
DAILY_DIVIDEND_CONTRACT = _daily_contract(
    DIVIDEND_EVENT_CONTRACT,
    column_descriptions={
        "total_return_adjustment_candidate": (
            "Selected native day-bound USD distribution with no unresolved economic overlap."
        ),
    },
    check_descriptions={
        "total_return_candidate_semantics_violation_rows": (
            "Only a selected, uniquely resolved economic USD distribution may apply."
        ),
    },
    extra_columns=_ADJUSTMENT_FIELDS,
)
