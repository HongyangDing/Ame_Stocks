"""Packaged contract for the S8 asset listing-event table."""

from __future__ import annotations

import json
from importlib.resources import files

from ame_stocks_api.silver.contracts import TableContract

ASSET_LISTING_EVENT_CONTRACT_ID = "129dc7d06a872e5c023b548f2a6aa92648758ab83d65715da7cf32dbb9fd02d8"
_RESOURCE = "schema_resources/asset_listing_event.schema-v1.json"


def _load_contract() -> TableContract:
    resource = files("ame_stocks_api.silver").joinpath(_RESOURCE)
    contract = TableContract.from_dict(json.loads(resource.read_text(encoding="utf-8")))
    if contract.contract_id != ASSET_LISTING_EVENT_CONTRACT_ID:  # pragma: no cover
        raise RuntimeError("packaged asset_listing_event contract changed unexpectedly")
    return contract


ASSET_LISTING_EVENT_CONTRACT = _load_contract()

__all__ = ["ASSET_LISTING_EVENT_CONTRACT", "ASSET_LISTING_EVENT_CONTRACT_ID"]
