"""One-session S13 candidate. A pilot never publishes or retains its scratch file."""

from __future__ import annotations

import gzip
import hashlib
import json
import resource
import shutil
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import BinaryIO
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

from ame_stocks_api.artifacts import safe_relative_path, sha256_file
from ame_stocks_api.flatfiles.convert import DEFAULT_MINIMUM_FREE_BYTES
from ame_stocks_api.flatfiles.plan import FlatFileDataset
from ame_stocks_api.silver.incremental_contract import ArtifactPin
from ame_stocks_api.silver.s11_day_bars import read_sip_aggregate_manifest
from ame_stocks_api.silver.s75_daily_identity import DailyIdentity, load_daily_identity_snapshot

RULE_VERSION = "s13_minute_pilot_v1"
_NY = ZoneInfo("America/New_York")
_MINUTE = 60_000_000_000
_ROW_GROUP = 65_536
_PRICES = ("open", "close", "high", "low")
_VALUES = ("volume", *_PRICES, "transactions")
_CSV_TYPES = {
    "ticker": pa.string(),
    "volume": pa.float64(),
    **dict.fromkeys(_PRICES, pa.float64()),
    "window_start": pa.int64(),
    "transactions": pa.int64(),
}
FLAGS = {
    "bad_market_value": 1,
    "invalid_timestamp": 2,
    "outside_reference_window": 4,
    "duplicate_source_minute": 8,
    "duplicate_asset_minute": 16,
    "unresolved_identity": 32,
}
_SCHEMA = pa.schema(
    [
        pa.field("session_date", pa.date32(), nullable=False),
        pa.field("asset_id", pa.string()),
        pa.field("bar_start_utc", pa.timestamp("ns", tz="UTC")),
        pa.field("ticker_at_source", pa.string()),
        pa.field("source_row_ordinal", pa.uint32(), nullable=False),
        pa.field("session_segment", pa.string(), nullable=False),
        pa.field("is_half_day", pa.bool_(), nullable=False),
        pa.field("minute_index", pa.int16()),
        *(
            pa.field(name, _CSV_TYPES[name])
            for name in ("open", "high", "low", "close", "volume", "transactions")
        ),
        pa.field("identity_link_status", pa.string(), nullable=False),
        pa.field("identity_available_session", pa.date32()),
        pa.field("qa_flags", pa.uint8(), nullable=False),
        pa.field("s13_research_bar_eligible", pa.bool_(), nullable=False),
    ]
)


@dataclass(frozen=True)
class SessionWindow:
    day_start: int
    pre_open: int
    core_open: int
    core_close: int
    post_close: int
    next_day: int

    @property
    def core_minutes(self) -> int:
        return (self.core_close - self.core_open) // _MINUTE

    @classmethod
    def for_session(cls, session: date) -> SessionWindow:
        calendar = xcals.get_calendar("XNYS")
        label = session.isoformat()
        if not calendar.is_session(label):
            raise ValueError(f"not an XNYS session: {session}")
        opening = int(calendar.session_open(label).value)
        closing = int(calendar.session_close(label).value)

        def local_ns(day: date, hour: int) -> int:
            return int(datetime.combine(day, time(hour), _NY).timestamp()) * 10**9

        # A consolidated reference window, not proof that every venue was open.
        if opening != local_ns(session, 9) + 30 * _MINUTE or closing not in (
            local_ns(session, 13),
            local_ns(session, 16),
        ):
            raise ValueError(f"unsupported core schedule; extended window needs review: {session}")
        return cls(
            local_ns(session, 0),
            local_ns(session, 4),
            opening,
            closing,
            closing + 240 * _MINUTE,
            local_ns(session + timedelta(days=1), 0),
        )


class _HashedInput:
    """Bind the compressed bytes actually consumed by the sequential gzip reader."""

    def __init__(self, handle: BinaryIO):
        self.handle = handle
        self.digest = hashlib.sha256()
        self.size = 0

    def read(self, size: int = -1) -> bytes:
        data = self.handle.read(size)
        self.digest.update(data)
        self.size += len(data)
        return data


def _read_minute_source(
    root: Path, pin: ArtifactPin, *, block_size: int = 2**21
) -> tuple[pl.DataFrame, int]:
    batches = []
    with safe_relative_path(root, pin.path).open("rb") as handle:
        hashed = _HashedInput(handle)
        with gzip.GzipFile(fileobj=hashed, mode="rb") as stream:
            reader = csv.open_csv(
                stream,
                read_options=csv.ReadOptions(block_size=block_size, use_threads=False),
                parse_options=csv.ParseOptions(ignore_empty_lines=False),
                convert_options=csv.ConvertOptions(
                    column_types=_CSV_TYPES, null_values=["", "null"], strings_can_be_null=False
                ),
            )
            if reader.schema.names != list(_CSV_TYPES):
                raise ValueError("minute Flat File actual CSV header differs")
            for batch in reader:
                batches.append(
                    pl.from_arrow(batch).with_columns(
                        pl.col("ticker").replace("", None).cast(pl.Categorical)
                    )
                )
            csv_bytes = stream.tell()
    if hashed.size != pin.bytes or hashed.digest.hexdigest() != pin.sha256:
        raise ValueError("minute Flat File bytes differ from the manifest")
    if not batches or not sum(b.height for b in batches):
        raise ValueError("empty minute Flat File")
    # CSV is batched; global collision detection and sort deliberately buffer one compact day.
    return pl.concat(batches, rechunk=True), csv_bytes


def _materialize(
    raw: pl.DataFrame,
    session: date,
    window: SessionWindow,
    identities: Mapping[str, DailyIdentity],
    missing_status: str,
) -> pl.DataFrame:
    lookup = pl.DataFrame(
        [
            (ticker, item.asset_id, item.status, item.available_session)
            for ticker, item in identities.items()
        ],
        schema={
            "ticker": pl.Categorical,
            "asset_id": pl.Categorical,
            "identity_link_status": pl.Categorical,
            "identity_available_session": pl.Date,
        },
        orient="row",
    )
    data = raw.with_row_index("source_row_ordinal").join(
        lookup, on="ticker", how="left", validate="m:1"
    )
    c = pl.col
    ns = c("window_start")
    ticker = c("ticker").cast(pl.String)
    good_market = pl.all_horizontal(
        ticker.str.len_bytes() > 0,
        ticker == ticker.str.strip_chars(),
        *(c(p).is_finite() & (c(p) > 0) for p in _PRICES),
        c("high") >= pl.max_horizontal("open", "close", "low"),
        c("low") <= pl.min_horizontal("open", "close", "high"),
        c("volume").is_finite() & (c("volume") >= 0),
        c("transactions") >= 0,
    ).fill_null(False)
    good_time = (
        (ns % _MINUTE == 0) & ns.is_between(window.day_start, window.next_day, closed="left")
    ).fill_null(False)
    segment = (
        pl.when(ns.is_between(window.pre_open, window.core_open, closed="left"))
        .then(pl.lit("pre"))
        .when(ns.is_between(window.core_open, window.core_close, closed="left"))
        .then(pl.lit("rth"))
        .when(ns.is_between(window.core_close, window.post_close, closed="left"))
        .then(pl.lit("post"))
        .otherwise(pl.lit("outside"))
    )
    rth = ns.is_between(window.core_open, window.core_close, closed="left") & good_time
    data = data.with_columns(
        segment.cast(pl.Categorical).alias("session_segment"),
        ((pl.when(rth).then(ns) - window.core_open) // _MINUTE)
        .cast(pl.Int16)
        .alias("minute_index"),
        c("identity_link_status").fill_null(missing_status),
        pl.lit(session).alias("session_date"),
        pl.lit(window.core_minutes < 390).alias("is_half_day"),
        ns.cast(pl.Datetime("ns", "UTC")).alias("bar_start_utc"),
    )
    checks = {
        "bad_market_value": ~good_market,
        "invalid_timestamp": ~good_time,
        "outside_reference_window": c("session_segment") == "outside",
        "duplicate_source_minute": c("ticker").is_not_null()
        & ns.is_not_null()
        & pl.struct("ticker", "window_start").is_duplicated(),
        "duplicate_asset_minute": c("asset_id").is_not_null()
        & ns.is_not_null()
        & pl.struct("asset_id", "window_start").is_duplicated(),
        "unresolved_identity": c("asset_id").is_null(),
    }
    return (
        data.with_columns(
            pl.sum_horizontal(*(expr.cast(pl.UInt8) * FLAGS[name] for name, expr in checks.items()))
            .cast(pl.UInt8)
            .alias("qa_flags")
        )
        .with_columns((c("qa_flags") == 0).alias("s13_research_bar_eligible"))
        .rename({"ticker": "ticker_at_source"})
        .select(_SCHEMA.names)
        .sort(
            "asset_id", "bar_start_utc", "ticker_at_source", "source_row_ordinal", nulls_last=True
        )
    )


def _summary(bars: pl.DataFrame) -> dict[str, object]:
    c = pl.col
    mask = c("qa_flags")
    dup = bars.filter(mask & FLAGS["duplicate_source_minute"] != 0)
    groups = dup.group_by("ticker_at_source", "bar_start_utc").agg(
        pl.struct(*_VALUES).n_unique().alias("variants")
    )
    volumes = c("volume").filter(c("volume").is_finite())
    grouped = (
        bars.filter(c("ticker_at_source").is_not_null())
        .group_by("ticker_at_source")
        .agg(pl.len().alias("n"), pl.when(volumes.count() > 0).then(volumes.sum()).alias("volume"))
    )

    def counts(name: str) -> dict[str, int]:
        return dict(bars.group_by(name).len().sort(name).iter_rows())

    return {
        "rows": bars.height,
        "tickers": grouped.height,
        "matched_identity_rows": bars.height - bars["asset_id"].null_count(),
        "research_bar_rows": int(bars["s13_research_bar_eligible"].sum()),
        "segments": counts("session_segment"),
        "identity_statuses": counts("identity_link_status"),
        "qa_rows": bars.select(
            *(((mask & bit) != 0).sum().alias(name) for name, bit in FLAGS.items())
        ).row(0, named=True),
        "source_duplicate_groups": groups.height,
        "conflicting_source_duplicate_groups": int((groups["variants"] > 1).sum()),
        "bars_per_ticker_min_median_max": [
            grouped["n"].min(),
            grouped["n"].median(),
            grouped["n"].max(),
        ],
        "sum_finite_volume": bars.filter(c("volume").is_finite())["volume"].sum(),
        "finite_volume_per_ticker_min_median_max": [
            grouped["volume"].min(),
            grouped["volume"].median(),
            grouped["volume"].max(),
        ],
        "observed_rth_minute_indices": bars["minute_index"].drop_nulls().n_unique(),
    }


def _write_candidate(path: Path | BinaryIO, bars: pl.DataFrame, schema: pa.Schema) -> None:
    with pq.ParquetWriter(
        path,
        schema,
        compression="zstd",
        compression_level=6,
        use_dictionary=[
            "asset_id",
            "ticker_at_source",
            "bar_start_utc",
            "session_segment",
            "identity_link_status",
            "minute_index",
            "transactions",
            *_PRICES,
        ],
        column_encoding={
            "source_row_ordinal": "DELTA_BINARY_PACKED",
            "volume": "BYTE_STREAM_SPLIT",
        },
    ) as writer:
        for chunk in bars.iter_slices(_ROW_GROUP):
            writer.write_table(chunk.to_arrow().cast(schema), row_group_size=_ROW_GROUP)


def _verify_candidate(
    path: Path, schema: pa.Schema, raw: pl.DataFrame, expected: pl.DataFrame
) -> None:
    """Read actual Parquet groups; invert the sort by ordinal and compare all eight raw fields."""
    parquet = pq.ParquetFile(path)
    if not parquet.schema_arrow.equals(schema, check_metadata=True) or (
        parquet.metadata.num_rows != raw.height or raw.height != expected.height
    ):
        raise ValueError("candidate schema, lineage or row count differs")
    seen = np.zeros(raw.height, dtype=bool)
    offset = 0
    for i in range(parquet.num_row_groups):
        actual = pl.from_arrow(parquet.read_row_group(i))
        ordinal = actual["source_row_ordinal"]
        if ordinal.max() >= raw.height:
            raise ValueError("candidate source ordinal is outside the file")
        seen[ordinal.to_numpy()] = True
        back = (
            actual.rename({"ticker_at_source": "ticker", "bar_start_utc": "window_start"})
            .select(list(_CSV_TYPES))
            .with_columns(
                pl.col("window_start").cast(pl.Int64), pl.col("ticker").cast(pl.Categorical)
            )
        )
        if not raw[ordinal].equals(back):
            raise ValueError("candidate market data differs from the source at its ordinal")
        if not actual.equals(expected.slice(offset, actual.height).cast(actual.schema)):
            raise ValueError("candidate derived fields or sort order differ")
        offset += actual.height
    if not seen.all():
        raise ValueError("candidate ordinals do not cover every source row once")


def run_minute_pilot(data_root: Path, session: date) -> dict[str, object]:
    """Read one dated Bronze/identity pair, measure and verify, then discard the candidate."""
    root = data_root.expanduser().resolve(strict=True)
    started = perf_counter()
    disk_free = shutil.disk_usage(root).free
    window = SessionWindow.for_session(session)
    dataset = FlatFileDataset.MINUTE_AGGREGATES
    relative = f"manifests/massive/flatfiles/{dataset.value}/{session.isoformat()}.json"
    source = read_sip_aggregate_manifest(root, relative, dataset, check_source_content=False)
    if source.completed_at_utc.timestamp() * 1e9 < window.post_close:
        raise ValueError("archive capture precedes the end of the session window")
    staging = safe_relative_path(root, "staging/silver")
    staging.mkdir(parents=True, exist_ok=True)
    if (
        shutil.disk_usage(staging).free - 4 * source.source_artifact.bytes
        < DEFAULT_MINIMUM_FREE_BYTES
    ):
        raise ValueError("pilot scratch estimate would cross the 40 GiB free-space floor")
    snapshot = load_daily_identity_snapshot(root)
    binding = snapshot.bind(session)
    if binding.partition is None:
        raise ValueError(f"no same-session S7.5 coverage for {session}")
    bound = perf_counter()
    raw, csv_bytes = _read_minute_source(root, source.source_artifact)
    parsed = perf_counter()
    ids = binding.resolve(root, set(raw["ticker"].drop_nulls().unique().to_list()))
    bars = _materialize(raw, session, window, ids, binding.missing_status)
    summary = _summary(bars)
    transformed = perf_counter()
    lineage = {
        "rule_version": RULE_VERSION,
        "price_source": "massive_minute_flat_unadjusted",
        "source": source.to_dict(),
        "s75_marker": snapshot.marker.to_dict(),
        "s75_completion_available_session": snapshot.completion_available_session.isoformat(),
        "daily_identity": binding.partition.artifact.to_dict(),
        "binding_digest": binding.digest,
        "session_window_ns": {
            "pre_open": window.pre_open,
            "open": window.core_open,
            "close": window.core_close,
            "post_close": window.post_close,
        },
        "qa_bits": FLAGS,
    }
    schema = _SCHEMA.with_metadata({"s13": json.dumps(lineage, sort_keys=True)})
    # One append-only file; its final length is the exact logical scratch high-water mark.
    with TemporaryDirectory(prefix=".s13-pilot-", dir=staging) as directory:
        path = Path(directory) / "bars.parquet"
        _write_candidate(path, bars, schema)
        written = perf_counter()
        stat = path.stat()
        _verify_candidate(path, schema, raw, bars)
        checksum = sha256_file(path)
    finished = perf_counter()
    return {
        "state": "pilot_verified_not_published",
        "session_date": session.isoformat(),
        "lineage": lineage,
        "summary": summary,
        "core_minutes": window.core_minutes,
        "csv_bytes": csv_bytes,
        "parquet_bytes": stat.st_size,
        "parquet_sha256": checksum,
        "temporary_peak_file_bytes": stat.st_size,
        "temporary_allocated_bytes": stat.st_blocks * 512,
        "data_volume_free_before_bytes": disk_free,
        "data_volume_below_60_gib_warning": disk_free < 60 * 1024**3,
        "peak_process_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        * (1 if sys.platform == "darwin" else 1024),
        "phase_seconds": {
            "bind_inputs": bound - started,
            "parse": parsed - bound,
            "join_sort_qa": transformed - parsed,
            "write": written - transformed,
            "verify_and_cleanup": finished - written,
            "total": finished - started,
        },
    }
