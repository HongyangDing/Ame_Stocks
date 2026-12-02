"""One release path for day-bound S8 listing and S9/S10 adjustment data."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pyarrow.parquet as pq

from ame_stocks_api.artifacts import (
    safe_relative_path,
    sha256_file,
    stable_digest,
    write_bytes_immutable,
    write_json_atomic,
)
from ame_stocks_api.silver import s8_ipos as ipo
from ame_stocks_api.silver import s9_s10_corporate_actions as action
from ame_stocks_api.silver.availability import first_xnys_open_after
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s8_s10_event_contracts import (
    DAILY_DIVIDEND_CONTRACT,
    DAILY_LISTING_CONTRACT,
    DAILY_SPLIT_CONTRACT,
)
from ame_stocks_api.silver.s9_s10_economic_events import ECONOMIC_EVENT_RULE_DIGEST
from ame_stocks_api.silver.s75_daily_identity import DailyIdentitySnapshot
from ame_stocks_api.silver.s75_event_identity import (
    EventDayBindings,
    current_event_slices,
    load_event_day_bindings,
    unchanged_event_sources,
    unchanged_identity_marker,
)

Stage = Literal["s8", "s9_s10"]
_ROOTS = {
    "s8": "manifests/silver/s8/ipos/daily_v2",
    "s9_s10": "manifests/silver/s9_s10/corporate_actions/daily_v2",
}
_CONTRACTS = {
    "s8": {"asset_listing_event": DAILY_LISTING_CONTRACT},
    "s9_s10": {"split_event": DAILY_SPLIT_CONTRACT, "dividend_event": DAILY_DIVIDEND_CONTRACT},
}
_DATASETS = {"s8": ("ipos",), "s9_s10": ("splits", "dividends")}
_RULE = {
    "s8": "s8_day_bound_listing_v2",
    "s9_s10": "s9_s10_day_bound_adjustments_v2",
}
_REPLAY_BATCH_ROWS = 8192


class EventReleaseError(RuntimeError):
    """Raised when a daily event release fails to reconcile."""


@dataclass(frozen=True, slots=True)
class DayEventRelease:
    release_artifact: ArtifactPin
    marker_artifact: ArtifactPin | None
    document: Mapping[str, object]
    reused: bool

    def output(self, table: str) -> ArtifactPin:
        return _pin(self.document["outputs"][table]["artifact"])


@dataclass(frozen=True, slots=True)
class _Inputs:
    inventory: dict[str, ipo.IpoSourceInventory | action.CorporateActionSourceInventory]
    identity: EventDayBindings

    def document(self) -> dict[str, object]:
        return {
            "source_inventories": {kind: inv.to_dict() for kind, inv in self.inventory.items()},
            "s7_5_identity_input": self.identity.to_dict(),
        }

    @property
    def floor(self) -> date:
        return max(
            self.identity.availability_floor,
            *(
                max(row.source_available_session for row in inv.occurrences)
                for inv in self.inventory.values()
            ),
        )


def marker_path(stage: Stage) -> str:
    return f"{_ROOTS[stage]}/CURRENT.json"


def is_day_event_release(stage: Stage, pin: ArtifactPin) -> bool:
    return pin.path.startswith(f"{_ROOTS[stage]}/releases/")


def find_day_event_release(root: Path, stage: Stage, release_id: str) -> ArtifactPin | None:
    path = _release_path(stage, release_id)
    return _file_pin(root, path) if safe_relative_path(root, path).exists() else None


def build_day_events(root: Path, stage: Stage, *, now: datetime | None = None) -> DayEventRelease:
    root = root.expanduser().resolve()
    directory = safe_relative_path(root, _ROOTS[stage])
    directory.mkdir(parents=True, exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        return _build(root, stage, now)
    finally:
        os.close(fd)


def _build(root: Path, stage: Stage, now: datetime | None) -> DayEventRelease:
    if now is not None and (now.tzinfo is None or now.utcoffset() is None):
        raise EventReleaseError("event publication timestamp must be timezone-aware")
    snapshot = None
    if safe_relative_path(root, marker_path(stage)).exists():
        release, marker = _current(root, stage)
        doc = _load_release(root, stage, release)
        if unchanged_event_sources(root, _source_pins(doc)):
            previous = doc["s7_5_identity_input"]
            unchanged = unchanged_identity_marker(root, _pin(previous["marker_artifact"]))
            if not unchanged:
                snapshot, unchanged = current_event_slices(root, previous)
            if unchanged:
                _check_outputs(root, stage, doc)
                return DayEventRelease(release, marker, doc, True)
    inputs = _load_inputs(root, stage, snapshot=snapshot)
    input_document = inputs.document()
    input_id = _input_set_id(stage, input_document)
    floor = inputs.floor
    tables, summary = _materialize(stage, inputs, floor)

    def clock() -> datetime:
        return (now or datetime.now(UTC)).astimezone(UTC)

    while True:
        available = max(floor, first_xnys_open_after(clock())[0])
        build_id = _build_id(input_id, available)
        if stage == "s8":
            table = tables["asset_listing_event"]
            field = table.schema.field("event_available_session")
            tables["asset_listing_event"] = table.set_column(
                table.schema.get_field_index(field.name),
                field,
                pa.repeat(pa.scalar(available, type=field.type), table.num_rows),
            )
        outputs = {
            name: {
                "artifact": _write_table(root, stage, name, build_id, table).to_dict(),
                "row_count": table.num_rows,
            }
            for name, table in tables.items()
        }
        lineage = None
        if stage == "s8":
            path = f"{_ROOTS[stage]}/builds/build_id={build_id}/source-observations.json"
            lineage = _write_json(
                root, path, ipo._lineage_document(build_id, inputs.inventory["ipos"])
            ).to_dict()
        _check_outputs(
            root,
            stage,
            {
                "build_id": build_id,
                "outputs": outputs,
                "lineage_artifact": lineage,
            },
        )
        published = clock()
        if max(floor, first_xnys_open_after(published)[0]) == available:
            break

    document = {
        **input_document,
        "rule_version": _RULE[stage],
        "contracts": _contract_pins(stage),
        "input_set_id": input_id,
        "build_id": build_id,
        "outputs": outputs,
        "lineage_artifact": lineage,
        "qa_summary": summary,
        "availability_floor": floor.isoformat(),
        "published_at_utc": published.isoformat(),
        "release_available_session": available.isoformat(),
    }
    release_id = stable_digest(document)
    document["release_id"] = release_id
    release = _write_json(root, _release_path(stage, release_id), document)
    relative = marker_path(stage)
    write_json_atomic(
        safe_relative_path(root, relative),
        {"release_id": release_id, "release_artifact": release.to_dict()},
    )
    return DayEventRelease(release, _file_pin(root, relative), document, False)


def verify_day_events(
    root: Path,
    stage: Stage,
    release: ArtifactPin | None = None,
    *,
    marker_artifact: ArtifactPin | None = None,
    deep: bool = True,
) -> DayEventRelease:
    root = root.expanduser().resolve()
    marker = None
    if release is None:
        release, marker = _current(root, stage, marker_artifact)
    document = _load_release(root, stage, release)
    parquet = _check_outputs(root, stage, document)
    if deep:
        inputs = _load_inputs(root, stage, document)
        if any(document[field] != value for field, value in inputs.document().items()):
            raise EventReleaseError("event inputs do not reproduce")
        if inputs.floor.isoformat() != document["availability_floor"]:
            raise EventReleaseError("event dependency availability differs")
        available = date.fromisoformat(document["release_available_session"])
        if stage == "s8":
            _, rows, summary = ipo._materialize_listing_events(
                inputs.inventory["ipos"], inputs.identity, event_available_session=available
            )
            _verify_row_batches(
                parquet["asset_listing_event"],
                "asset_listing_event",
                rows,
                DAILY_LISTING_CONTRACT.arrow_schema,
            )
            if _read_json(root, _pin(document["lineage_artifact"])) != ipo._lineage_document(
                document["build_id"], inputs.inventory["ipos"]
            ):
                raise EventReleaseError("S8 source lineage does not reproduce")
        else:
            summary = {}
            for kind, name in (("splits", "split_event"), ("dividends", "dividend_event")):
                _, summary[kind] = action._materialize_inventory(
                    inputs.inventory[kind],
                    inputs.identity,
                    check_rows=partial(_verify_row_batches, parquet[name], name),
                )
        if summary != document["qa_summary"]:
            raise EventReleaseError("event QA summary does not reproduce")
    return DayEventRelease(release, marker, document, True)


def _verify_row_batches(
    parquet: pq.ParquetFile,
    name: str,
    rows: list[dict[str, object]],
    schema: pa.Schema,
) -> None:
    offset = 0
    for actual in parquet.iter_batches(batch_size=_REPLAY_BATCH_ROWS, use_threads=False):
        end = offset + actual.num_rows
        expected = pa.RecordBatch.from_pylist(rows[offset:end], schema=schema)
        if not actual.equals(expected):
            raise EventReleaseError(f"{name} rows do not reproduce at batch starting {offset}")
        offset = end
    if offset != len(rows):
        raise EventReleaseError(f"{name} row count does not reproduce")


def _load_inputs(
    root: Path,
    stage: Stage,
    old: Mapping[str, object] | None = None,
    *,
    snapshot: DailyIdentitySnapshot | None = None,
) -> _Inputs:
    sources = _source_pins(old) if old is not None else {}
    inventory = {}
    for kind in _DATASETS[stage]:
        paths = tuple(pin.path for pin in sources[kind]) if kind in sources else None
        if kind == "ipos":
            inventory[kind] = ipo.load_ipo_source_inventory(root, manifest_paths=paths)
        else:
            inventory[kind] = action.load_corporate_action_source_inventory(
                root, kind, manifest_paths=paths
            )
    identity = load_event_day_bindings(
        root,
        (
            (
                row.normalized["listing_date"] if kind == "ipos" else row.event_date,
                row.normalized["ticker"],
            )
            for kind, inv in inventory.items()
            for row in inv.occurrences
        ),
        marker_artifact=_pin(old["s7_5_identity_input"]["marker_artifact"]) if old else None,
        snapshot=snapshot,
    )
    return _Inputs(inventory, identity)


def _materialize(
    stage: Stage, inputs: _Inputs, available: date
) -> tuple[dict[str, pa.Table], dict[str, object]]:
    if stage == "s8":
        table, _, summary = ipo._materialize_listing_events(
            inputs.inventory["ipos"], inputs.identity, event_available_session=available
        )
        return {"asset_listing_event": table}, summary
    splits, split_summary = action._materialize_inventory(
        inputs.inventory["splits"], inputs.identity
    )
    dividends, dividend_summary = action._materialize_inventory(
        inputs.inventory["dividends"], inputs.identity
    )
    return {"split_event": splits, "dividend_event": dividends}, {
        "splits": split_summary,
        "dividends": dividend_summary,
    }


def _input_set_id(stage: Stage, document: Mapping[str, object]) -> str:
    return stable_digest(
        {
            "rule": _RULE[stage],
            "contracts": _contract_pins(stage),
            "economic_rules": ECONOMIC_EVENT_RULE_DIGEST if stage == "s9_s10" else None,
            "sources": {
                kind: inv["inventory_id"] for kind, inv in document["source_inventories"].items()
            },
            "identity": document["s7_5_identity_input"],
        }
    )


def _source_pins(document: Mapping[str, object]) -> dict[str, tuple[ArtifactPin, ...]]:
    return {
        kind: tuple(_pin(record["manifest_artifact"]) for record in inv["manifests"])
        for kind, inv in document["source_inventories"].items()
    }


def _contract_pins(stage: Stage) -> dict[str, object]:
    return {
        name: {"contract_id": contract.contract_id, "schema_digest": contract.schema_digest}
        for name, contract in _CONTRACTS[stage].items()
    }


def _build_id(input_set: str, available: date) -> str:
    return stable_digest(
        {"input_set_id": input_set, "release_available_session": available.isoformat()}
    )


def _load_release(root: Path, stage: Stage, pin: ArtifactPin) -> dict[str, object]:
    doc = _read_json(root, pin)
    release_id = doc["release_id"]
    available = date.fromisoformat(doc["release_available_session"])
    expected = max(
        date.fromisoformat(doc["availability_floor"]),
        first_xnys_open_after(datetime.fromisoformat(doc["published_at_utc"]))[0],
    )
    if (
        pin.path != _release_path(stage, release_id)
        or stable_digest({key: value for key, value in doc.items() if key != "release_id"})
        != release_id
        or doc["rule_version"] != _RULE[stage]
        or doc["contracts"] != _contract_pins(stage)
        or set(doc["source_inventories"]) != set(_DATASETS[stage])
        or doc["input_set_id"] != _input_set_id(stage, doc)
        or doc["build_id"] != _build_id(doc["input_set_id"], available)
        or available != expected
    ):
        raise EventReleaseError("event release ID, rules or availability differ")
    return doc


def _current(
    root: Path, stage: Stage, exact_marker: ArtifactPin | None = None
) -> tuple[ArtifactPin, ArtifactPin]:
    marker = _file_pin(root, marker_path(stage))
    if exact_marker is not None and marker != exact_marker:
        raise EventReleaseError("current event marker differs from its pin")
    doc = _read_json(root, marker)
    release = _pin(doc["release_artifact"])
    if release.path != _release_path(stage, doc["release_id"]):
        raise EventReleaseError("current event marker names a different release")
    return release, marker


def _check_outputs(root, stage, doc) -> dict[str, pq.ParquetFile]:
    outputs = doc["outputs"]
    if set(outputs) != set(_CONTRACTS[stage]):
        raise EventReleaseError("event output set differs")
    parquet = {}
    for name, item in outputs.items():
        pin = _pin(item["artifact"])
        if (
            pin.path != _table_path(stage, name, doc["build_id"])
            or _file_pin(root, pin.path) != pin
        ):
            raise EventReleaseError(f"{name} bytes differ from the release")
        reader = pq.ParquetFile(safe_relative_path(root, pin.path))
        if reader.metadata.num_rows != item["row_count"] or not reader.schema_arrow.equals(
            _CONTRACTS[stage][name].arrow_schema
        ):
            raise EventReleaseError(f"{name} schema or row count differs")
        parquet[name] = reader
    if stage == "s8":
        lineage = _pin(doc["lineage_artifact"])
        if _file_pin(root, lineage.path) != lineage:
            raise EventReleaseError("S8 lineage bytes differ from the release")
    elif doc["lineage_artifact"] is not None:
        raise EventReleaseError("unexpected corporate action lineage artifact")
    return parquet


def _table_path(stage: Stage, name: str, build_id: str) -> str:
    domain = _CONTRACTS[stage][name].domain
    return f"silver/schema=v2/{domain}/{name}/build_id={build_id}/part-000.parquet"


def _release_path(stage: Stage, release_id: str) -> str:
    return f"{_ROOTS[stage]}/releases/release_id={release_id}/manifest.json"


def _write_table(root, stage, name, build_id, table) -> ArtifactPin:
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", compression_level=6, version="2.6")
    path = safe_relative_path(root, _table_path(stage, name, build_id))
    return _pin(write_bytes_immutable(root, path, sink.getvalue().to_pybytes()))


def _write_json(root: Path, relative: str, value: Mapping[str, object]) -> ArtifactPin:
    content = (
        json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True).encode() + b"\n"
    )
    return _pin(write_bytes_immutable(root, safe_relative_path(root, relative), content))


def _read_json(root: Path, pin: ArtifactPin) -> dict[str, object]:
    content = safe_relative_path(root, pin.path).read_bytes()
    if len(content) != pin.bytes or hashlib.sha256(content).hexdigest() != pin.sha256:
        raise EventReleaseError(f"event manifest differs from its pin: {pin.path}")
    value = json.loads(content)
    if not isinstance(value, dict):
        raise EventReleaseError("event manifest must be a JSON object")
    return value


def _pin(value: Mapping[str, object]) -> ArtifactPin:
    return ArtifactPin(path=value["path"], sha256=value["sha256"], bytes=value["bytes"])


def _file_pin(root: Path, relative: str) -> ArtifactPin:
    path = safe_relative_path(root, relative)
    if not path.is_file() or path.is_symlink():
        raise EventReleaseError(f"missing or unsafe event artifact: {relative}")
    return ArtifactPin(path=relative, sha256=sha256_file(path), bytes=path.stat().st_size)
