"""Packaged contract for S11 unadjusted provider Day Flat File observations."""

from __future__ import annotations

import json
from dataclasses import replace
from importlib.resources import files

from ame_stocks_api.silver.contracts import ArrowType, ColumnSpec, TableContract

PROVIDER_DAY_FLAT_CONTRACT_ID = "d7f7b0b6f0e968f14d16ea24380324e4a34ab5dcb84137f0b2efb566fc801475"


def _load() -> TableContract:
    resource = files("ame_stocks_api.silver").joinpath(
        "schema_resources/provider_day_flat.schema-v1.json"
    )
    contract = TableContract.from_dict(json.loads(resource.read_text(encoding="utf-8")))
    if contract.contract_id != PROVIDER_DAY_FLAT_CONTRACT_ID:  # pragma: no cover
        raise RuntimeError("packaged provider_day_flat contract changed unexpectedly")
    return contract


PROVIDER_DAY_FLAT_CONTRACT = _load()

_DAILY_DESCRIPTIONS = {
    "source_record_id": "Session, exact compressed source SHA-256, and zero-based row ordinal.",
    "identity_link_status": "Exact same-session S7.5 membership or scoped external FIGI status.",
    "asset_id": "Canonical asset from a complete daily membership link or verified external FIGI.",
    "canonical_composite_figi": "Canonical Composite FIGI of the date-local identity.",
    "alias_segment_id": "Native alias segment from that session's eligible S7.5 membership.",
    "alias_resolution_version_id": "Native alias version from that session's eligible membership.",
    "identity_evidence_available_session": "Availability of native or external identity evidence.",
    "research_identity_eligible": "True for a complete native or scoped external identity link.",
}

PROVIDER_DAY_FLAT_DAILY_CONTRACT = replace(
    PROVIDER_DAY_FLAT_CONTRACT,
    schema_version=2,
    description="Unadjusted Day Flat File observations bound to exact daily identity.",
    source_datasets=("day_aggregates", "universe_daily", "external_figi_resolution"),
    columns=(
        *(
            replace(column, description=_DAILY_DESCRIPTIONS[column.name])
            if column.name in _DAILY_DESCRIPTIONS
            else column
            for column in PROVIDER_DAY_FLAT_CONTRACT.columns
        ),
        ColumnSpec(
            "identity_available_session",
            ArrowType.DATE32,
            True,
            "First usable session of the daily membership link and any external resolution.",
        ),
        ColumnSpec(
            "external_figi_attempt_id",
            ArrowType.STRING,
            True,
            "Exact accepted external FIGI attempt. Native alias keys are null for this link.",
        ),
        ColumnSpec(
            "active_cs_membership",
            ArrowType.BOOLEAN,
            False,
            "The exact daily reference has active Common Stock membership.",
        ),
    ),
)

__all__ = [
    "PROVIDER_DAY_FLAT_CONTRACT",
    "PROVIDER_DAY_FLAT_CONTRACT_ID",
    "PROVIDER_DAY_FLAT_DAILY_CONTRACT",
]
