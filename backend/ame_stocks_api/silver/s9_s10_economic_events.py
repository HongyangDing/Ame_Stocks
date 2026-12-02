"""Reduce selected provider versions to safe economic adjustment candidates."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from fractions import Fraction

from ame_stocks_api.artifacts import stable_digest

# The two provider IDs, exact date, ticker and ratio must match the reviewed filing.
# Preferred ticker is the first trade under the post-action symbol; no identity is copied.
_REVIEWED_SPLITS = (
    (
        "2023-09-11",
        20,
        "SLE",
        "SLGG",
        "P254f75ada41cb24d3bc3e329670dbb3dd780a081984d029d9fd9fddf681461e2",
        "E2650771d174a8e462b71e8a8756a85d15b74f3ca912593e7fee2ddd4112ec13f",
        "https://www.sec.gov/Archives/edgar/data/1621672/000143774923025504/slgg20230908_8k.htm",
    ),
    (
        "2024-03-13",
        100,
        "XTIA",
        "INPX",
        "P69c172e62fcf1c91ed1c9dbfe62a071d64c0db1ae831280db6b6917783654c2b",
        "E5876c10d7ea11fb75c2f55713166e950b681842dd6dc7fd9ef17a99a13b5b5e5",
        "https://www.sec.gov/Archives/edgar/data/1529113/000162828024016449/inpx-20231231.htm",
    ),
    (
        "2024-03-22",
        7,
        "LENZ",
        "GRPH",
        "P4afd76437ea2823c84bfa8299a3b259a25b7e13c6f55831b28444943c9fbb0e8",
        "Ee6005230d90f8c97731c862caa4cc74a2993a827bbdfe8d012e970b16f4098be",
        "https://www.sec.gov/Archives/edgar/data/1815776/000119312524071353/d780027d8k.htm",
    ),
)
ECONOMIC_EVENT_RULE_DIGEST = stable_digest(
    {"rule": "one_resolved_economic_adjustment_v2", "reviewed_splits": _REVIEWED_SPLITS}
)
ADJUSTMENT_READY = frozenset({"unique_economic_event", "reviewed_primary_split"})


def group_adjustments(rows: list[dict[str, object]], *, split: bool) -> None:
    candidate = "split_adjustment_candidate" if split else "total_return_adjustment_candidate"
    overlap: defaultdict[tuple[object, ...], list[dict[str, object]]] = defaultdict(list)
    reviewed = _review_index() if split else {}
    for row in rows:
        row["economic_event_id"] = None
        row["adjustment_binding_status"] = "not_an_adjustment_candidate"
        if split:
            row["reviewed_evidence_url"] = None
            ratio = _ratio(row)
            exact = (
                row["provider_event_id"],
                row["ticker"],
                row["execution_date"].isoformat(),
                ratio,
            )
            if exact in reviewed:
                event_id, url, primary = reviewed[exact]
                row["economic_event_id"] = event_id
                row["reviewed_evidence_url"] = url
                if not primary:
                    row["adjustment_binding_status"] = "reviewed_superseded_split"
                    row[candidate] = False
                elif row[candidate]:
                    row["adjustment_binding_status"] = "reviewed_primary_split"
        if not row[candidate]:
            continue
        key = (
            (row["asset_id"], row["execution_date"].isoformat(), str(ratio))
            if split
            else _distribution_key(row)
        )
        if row["economic_event_id"] is None:
            row["economic_event_id"] = stable_digest(
                {"kind": "split" if split else "dividend", "terms": key}
            )
            row["adjustment_binding_status"] = "unique_economic_event"
        overlap[key].append(row)

    for group in overlap.values():
        if len(group) > 1:
            for row in group:
                row["adjustment_binding_status"] = "ambiguous_economic_overlap"
                row[candidate] = False

    chosen = [row["economic_event_id"] for row in rows if row[candidate]]
    if len(set(chosen)) != len(chosen):
        raise ValueError("a canonical economic event must be applied at most once")


def _distribution_key(row: Mapping[str, object]) -> tuple[object, ...]:
    return (
        row["asset_id"],
        row["ex_dividend_date"].isoformat(),
        row["cash_amount"],
        row["currency"],
        row["distribution_type"],
        str(row["record_date"]),
        str(row["pay_date"]),
    )


def _ratio(row: Mapping[str, object]) -> Fraction:
    return Fraction(str(row["split_to"])) / Fraction(str(row["split_from"]))


def _review_index() -> dict[tuple[str, str, str, Fraction], tuple[str, str, bool]]:
    result = {}
    for session, old_units, new_ticker, old_ticker, new_id, old_id, url in _REVIEWED_SPLITS:
        ratio = Fraction(1, old_units)
        economic_id = stable_digest(
            {"reviewed_split": new_id, "date": session, "ratio": str(ratio)}
        )
        result[new_id, new_ticker, session, ratio] = (economic_id, url, True)
        result[old_id, old_ticker, session, ratio] = (economic_id, url, False)
    return result
