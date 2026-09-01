"""Packaged contracts for the S9/S10 corporate-action event tables."""

from __future__ import annotations

import json
from importlib.resources import files

from ame_stocks_api.silver.contracts import TableContract

SPLIT_EVENT_CONTRACT_ID = "ec2e38d9438e62979d5d24802113790588feaeeb01fbe1d1c45d2c76d5b7b115"
DIVIDEND_EVENT_CONTRACT_ID = "6a1fceeb41243e94229f20c7801853a73182800607a77c52dd35f529c7d9044f"


def _load(resource_name: str, expected_id: str) -> TableContract:
    resource = files("ame_stocks_api.silver").joinpath(f"schema_resources/{resource_name}")
    contract = TableContract.from_dict(json.loads(resource.read_text(encoding="utf-8")))
    if contract.contract_id != expected_id:  # pragma: no cover
        raise RuntimeError(f"packaged {contract.table} contract changed unexpectedly")
    return contract


SPLIT_EVENT_CONTRACT = _load("split_event.schema-v1.json", SPLIT_EVENT_CONTRACT_ID)
DIVIDEND_EVENT_CONTRACT = _load("dividend_event.schema-v1.json", DIVIDEND_EVENT_CONTRACT_ID)

__all__ = [
    "DIVIDEND_EVENT_CONTRACT",
    "DIVIDEND_EVENT_CONTRACT_ID",
    "SPLIT_EVENT_CONTRACT",
    "SPLIT_EVENT_CONTRACT_ID",
]
