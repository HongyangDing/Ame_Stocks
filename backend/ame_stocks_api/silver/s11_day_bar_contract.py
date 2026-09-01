"""Packaged contract for S11 unadjusted provider Day Flat File observations."""

from __future__ import annotations

import json
from importlib.resources import files

from ame_stocks_api.silver.contracts import TableContract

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

__all__ = ["PROVIDER_DAY_FLAT_CONTRACT", "PROVIDER_DAY_FLAT_CONTRACT_ID"]
