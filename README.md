# Ame Stocks

A resume-grade U.S. equity factor research and backtesting platform. The project is built in
explicit, reviewable stages so every transition from immutable vendor data to research features
can be inspected and reproduced.

## Current milestone

The project has passed the **Bronze data checkpoint** for the catalog frozen on 2026-07-12 and is
now at **Silver Phase 4 with S1–S12 complete, two independent unadjusted daily price sources,
and S13 minute bars in the split-volume Full stage**:

- ten years of full-market minute/day aggregate Flat Files and 29 required REST research
  datasets (31 dataset families in total) are stored immutably on the remote data volume;
- the REST catalog now includes one unadjusted full-market Daily Market Summary per session from
  2016-07-13 and an isolated legacy/deprecated combined-financials fallback from 2009-03-29;
- those legacy financial rows are only point-in-time candidates: they are not approved PIT factor
  inputs until Silver applies filing/acceptance-time rules, EDGAR cross-checks, and quarantines;
- every saved file is manifest-bound, checksummed, resumable, and covered by the full Bronze audit;
- the Silver S0 control plane is implemented: frozen schemas/QA rules, source inventories, immutable
  review workflows, approval-bound releases, and a release-only reader are covered by synthetic tests;
- S1 exchanges, S2 ticker types, and the paired S3 condition-code tables are published through the
  immutable release-only reader with exact schema, QA, and zero-quarantine evidence;
- S4 processed all 5,026 active/inactive Assets manifests, 72,038 pages, and 69,381,182 rows. Its
  three full-scope tables were published as one atomic evidence release set and were subsequently
  consumed by S7 identity resolution;
- S5 binds a 15,173-identifier request inventory and 11,471 successful Bronze responses through one
  coverage receipt v2. It publishes 15,173 request-status rows and 12,895 valid ticker-change rows;
  the other 193 raw events are empty-target High quarantine records, not silently dropped rows;
- S5 releases `afc63db6850fb50295daa8e6e499c52fe1c16b8290b7932b08aea67531ff98eb`
  and `18a7eb3dd6805b94151f5b6ce0167c19dbeb328f45bec7c2f806dac42b8a6350`
  passed release-only trust-chain and artifact verification. They are evidence only and also remain
  `backtest_identity_eligible=false`;
- S6 published 30,570 retrospective Overview evidence rows plus 169 pending High quarantine rows;
  they were later consumed as evidence by S7 rather than promoted directly into a historical factor
  universe;
- S7 completed the immutable four-table identity materialization and the exact-scope registries for
  cross-market Composite contamination, provider-stale Composite mappings, Share Class corrections,
  and genuine asset transitions. In particular, SOR, XZO, and ANABV retain their observed lineage
  while resolving to the reviewed canonical identities;
- S7.5 freezes the historical native-v2 BASE through 2026-07-09 and appends the real 2026-07-10
  DELTA without rewriting old partitions. The authoritative marker is
  `/mnt/HC_Volume_106309665/american_stocks/manifests/silver/incremental/s7_5/S7_5_COMPLETE.json`;
  it is `factor_ready_for_s8`, has `s8_started=false` because S7.5 never self-launches a downstream
  stage, and binds run spec
  `0260a08f441f07b045305c606b255f47ecab7c95dee69441f5921a60028b0f11`;
- the 2026-07-10 target partition contains 36,162 membership rows: 14,539 are identity-eligible and
  21,623 remain fail-closed. Among 12,991 active rows, 10,444 are eligible. Its original main coverage
  gap was 1,108 active provider-typed common-stock rows for which both S4 Assets and S6 Overview omit
  Composite and Share Class FIGIs. The bounded `backfill-missing-figi` run completed on 2026-08-21:
  immutable release `2de5f9145e815a2958ba6d05c07d7bfd87d196a0cfda2217e0a564603574f315`
  resolves 989 with one OpenFIGI Common Stock pair plus matching Nasdaq listing/MIC evidence. The other
  119 remain fail-closed: 104 had no OpenFIGI result, 6 had no matching Common Stock result, 3 failed
  listing/MIC corroboration, 1 was ambiguous, and 5 lacked CIK. The overlay does not rewrite provider
  observations or the four native-v2 tables;
- S7.5 is a downstream bedrock, not a best-effort hint: eligible rows must have one canonical asset,
  Share Class, alias segment, and versioned asset master; unresolved or colliding rows cannot open new
  positions; identity uncertainty cannot alter active/inactive state or trigger liquidation; and exact
  target-partition bytes, schema, row count, and session must reproduce before the factor-ready marker
  is accepted.
- S8 formally materialized 5,492 Massive IPO/listing payload versions in 5,490 event groups without
  expanding the daily universe. Exact listing-date alias binding yields 1,296 listing-age research
  candidates; 1,632 pre-S7.5 events and 2,564 in-window unresolved events remain visible but
  research-ineligible. All Critical QA checks are zero, the exact replay and idempotent rerun passed,
  and release `34060b09bfdb3712f4676bb223a359c89dbbadf0fe494ddf028391ccd937159b`
  is exposed by the independent `S8_IPOS_COMPLETE.json` marker.
- S9/S10 jointly published 26,337 split events and 710,559 dividend events as two event-grain
  Parquet tables. Independent split ratios yield 2,985 exact-identity adjustment candidates; USD
  cash events yield 239,164 total-return candidates. All Critical QA checks are zero, known provider
  date/currency/identity findings remain nonblocking diagnostics, and independent exact replay passed.
  Atomic release `f3f6df50d6234759da08c8851be755d2fca2ab503734b5476abc286bbc1bdd4a`
  is exposed by `S9_S10_COMPLETE.json` with state `factor_ready_for_s11`.
- The S11 v1 release preserved all 24,468,470 Day Flat File source rows in 2,513 daily
  partitions from 2016-07-11 through 2026-07-09. Exact S7.5 aliases identify 18,073,620 rows and
  18,073,154 pass the conditional research-bar key. All Critical QA checks are zero; 6,394,850
  unresolved rows, 29 known provider timestamp anomalies, and 452 rows in 226 raw asset-collision
  groups remain visible but fail closed. Release
  `508611223c68282f68a8eea08a4266588dd85e4228a87f114289e8d09b802e81` is exposed by
  `S11_DAY_BARS_COMPLETE.json` with state `factor_ready_for_s12` and `s12_started=false`.
- S11 v2 published the same 2,513 sessions with same-session S7.5 identity and 18,073,154
  research-eligible bars. Release
  `09b697840c5318d3a355d0eee4f54f11175f127aaadf89a9fbb40be042fcc6f7` is the date-bound
  baseline for subsequent market data stages. Its completion marker is under
  `manifests/silver/s11/provider_day_flat_v2/`.
- S12 release `ada30bba4737351b7e31ed42d2aa01ad7a7a891e1f596706476f4941c079a509`
  preserves all 24,460,838 archived REST Daily Market Summary rows across 2,511 sessions.
  Its independently verified comparison with S11 is diagnostic; neither product fills or overrides
  the other.
- [S13 minute bars](docs/silver-s13-minute-pilot.md) replayed a normal and a half session
  byte-for-byte (2,684,739 rows). The resumable Full builds 2,513 audited trading days across
  two physical disks: through 2022-02-28 on the system disk and later days on the data disk.
  It preserves 20 / 40 GiB respectively and checkpoints only after a source-to-Parquet readback.
  Full readiness is not publication; the build does not update release pointers or start S14.

The final strict full audit is
`/mnt/HC_Volume_106309665/american_stocks/manifests/audits/bronze/full-2026-07-12-v9.json`
(SHA-256 `a23fdd2aa4c613274dfe0dcca611e8ed1bd62153146f787ecd415c345c1a15d6`). It verified
238,814 files and 230,783,074 REST records with `authoritative_plan=passed` and
`physical_integrity=passed`. Its overall status is `failed` only because known provider-content
findings intentionally keep `semantic_consistency=failed`; no hash, gzip/parse, byte-count, or
record-count damage was found.

Two public Python contracts remain stable across these stages:

- `DataProvider`: an asynchronous, resumable source adapter that returns immutable raw payload batches.
- `FactorSpec`: a Git-managed Polars factor plugin that emits `signal_date`, `asset_id`, and `raw_value`.

`MockProvider` remains deterministic for contract tests. The Massive downloader contacts external
services only through explicit download commands; audit and materialization commands are offline.

## Repository layout

```text
backend/                 FastAPI service
frontend/                Next.js application
infra/                   local and remote deployment notes/configuration
packages/ame_stocks_core shared provider and factor contracts
research/factors/        Git-managed factor plugins
tests/                   Python contract and service tests
worker/                  Celery worker service
```

Formal Silver control-plane code lives in `backend/ame_stocks_api/silver/`. Its contract is
documented in [docs/silver-s0-contracts.md](docs/silver-s0-contracts.md), while the dataset-by-dataset
sequence and hard approval stops remain in
[docs/silver-processing-plan.md](docs/silver-processing-plan.md). S0 does not read Bronze or run a
transformation. S1 `exchanges` through S6 `ticker_overview_safe` are fully published.
S2's approved contract, bounded 24-row preview, review-bound full build, and immutable release
evidence are documented in
[docs/silver-s2-ticker-types-schema-review.md](docs/silver-s2-ticker-types-schema-review.md). The
approved packaged schema is
[ticker_type_dim.schema-v1.json](backend/ame_stocks_api/silver/schema_resources/ticker_type_dim.schema-v1.json),
loaded by [ticker_type_contract.py](backend/ame_stocks_api/silver/ticker_type_contract.py); the
manifest-bound reader and pure transform live in
[ticker_type_source.py](backend/ame_stocks_api/silver/ticker_type_source.py) and
[ticker_types.py](backend/ame_stocks_api/silver/ticker_types.py). The bounded runner in
[ticker_type_preview.py](backend/ame_stocks_api/silver/ticker_type_preview.py) processed only the
exact approved 24-row source; after separate explicit authorization, the review-bound runner in
[ticker_type_release.py](backend/ame_stocks_api/silver/ticker_type_release.py) published that exact
reviewed result. S3's paired contracts, source profile, runtime IDs, QA results, and replay evidence
are documented in
[docs/silver-s3-condition-codes-schema-review.md](docs/silver-s3-condition-codes-schema-review.md).
S3 is finished. S4's full source profile, reconstructed-membership caveat, duplicate selection rule,
approved contracts, full-scope release-set IDs, and evidence-only boundary are documented in
[docs/silver-s4-assets-schema-review.md](docs/silver-s4-assets-schema-review.md). S5's dual source
inventories, exact date-quality decisions, QA/quarantine results, and two published releases are
documented in
[docs/silver-s5-ticker-events-schema-review.md](docs/silver-s5-ticker-events-schema-review.md). The
published S6 evidence contract, lifecycle coverage, QA/quarantine results, and release are documented
in [docs/silver-s6-ticker-overview-schema-review.md](docs/silver-s6-ticker-overview-schema-review.md).
S7 and S7.5 are the identity bedrock for every later Silver and factor stage. The current operational
boundary and the deliberately reduced set of factor-relevant hard gates are documented in
[docs/silver-s7-5-factor-first-reset.md](docs/silver-s7-5-factor-first-reset.md). Normal daily identity
updates use the single `ame-silver-identity-incremental run-delta` entry point. It reuses or builds the
next S4 session from completed Bronze assets, and advances S7.5 by one session. It will
preserve unresolved membership, automatically carry the verified external-FIGI overlay, and never
silently rewrite historical partitions. Missing source FIGIs can be refreshed independently with
`ame-silver-identity-incremental backfill-missing-figi --data-root <data-root>`; accepted rows require
one exact Common Stock FIGI pair plus matching official Nasdaq listing/MIC evidence, while ambiguous,
missing-CIK, and nonmatching rows remain unresolved. The observed versus
canonical identity split and the exact SOR/XZO/ANABV relation registries are documented in
[docs/silver-s7-identity-relation-registry-design.md](docs/silver-s7-identity-relation-registry-design.md).
`backtest_identity_eligible` remains only the identity-layer prerequisite for opening a position;
security type, price/liquidity, entitlement/corporate-action, and strategy policy still determine
final tradability. S8 `ipos` now has a small, single-command `asset_listing_event` implementation
documented in [docs/silver-s8-ipos.md](docs/silver-s8-ipos.md). It binds listing-day S7.5 identity
and exposes at most one unambiguous listing date per asset. Do not use unresolved listing events
as factor inputs. S9/S10 use the same day-local identity through
`ame-silver-corporate-actions build` entry point documented in
[docs/silver-s9-s10-corporate-actions.md](docs/silver-s9-s10-corporate-actions.md). The combined
release preserves provider revisions, applies each reviewed economic split once, and exposes only
eligible on-session USD distributions as total-return candidates. Both commands reuse an unchanged
release without replaying Bronze and support exact verification by release ID.
S11 uses the single `ame-silver-day-bars build` entry point documented in
[docs/silver-s11-day-bars.md](docs/silver-s11-day-bars.md). The v2 builder uses same-session S7.5
memberships and scoped external FIGI evidence, fixes availability at publication, and reads data
only for new or affected sessions during an update. It publishes under a separate v2 pointer and
reports the raw and identity-ready dates separately.
Both versions can be read or verified by release ID. Strategy eligibility also applies security,
liquidity, and entitlement rules.
S12 uses `ame-silver-daily-rest build` for independent unadjusted REST daily bars. It keeps the
provider window end, scheduled exchange close, and project availability separate. S11 is a pinned
comparison only. Updates and verification are documented in
[docs/silver-s12-daily-rest.md](docs/silver-s12-daily-rest.md).
For S4, the approved schemas are loaded by
[asset_contract.py](backend/ame_stocks_api/silver/asset_contract.py); the manifest-bound reader and
session-bounded pure transform live in
[asset_source.py](backend/ame_stocks_api/silver/asset_source.py) and
[assets.py](backend/ame_stocks_api/silver/assets.py).

## Python setup

Python 3.12 or 3.13 is supported.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/pytest
.venv/bin/ruff check .
```

Run the API:

```bash
.venv/bin/uvicorn ame_stocks_api.main:app --reload --host 127.0.0.1 --port 8000
```

The service exposes:

- `GET /healthz`
- `GET /api/v1/contracts`

Read-only S0 inspection commands are available after installation:

```bash
.venv/bin/ame-silver fixed-cases
.venv/bin/ame-silver validate-contract --contract /path/to/contract.json
.venv/bin/ame-silver status --data-root /path/to/data --workflow-id <sha256>
.venv/bin/ame-silver inspect-release --data-root /path/to/data --release-id <sha256>
```

Inspect any Parquet file without truncating columns. The viewer prints complete rows in five-row
pages by default:

```bash
.venv/bin/python -m ame_stocks_api.cli.parquet_view /path/to/file.parquet --page 1 --schema
.venv/bin/python -m ame_stocks_api.cli.parquet_view /path/to/file.parquet --page 2
```

There is intentionally no S0 CLI command that downloads Bronze, runs a dataset transform, approves
a review, selects a “latest” build, or exposes unpublished data.

## Frontend setup

Node.js 20.9 or newer is required.

```bash
cd frontend
npm ci
npm run dev
```

The frontend runs at `http://127.0.0.1:3000` and checks the API at `http://127.0.0.1:8000` by default.

## Worker skeleton

The Celery application can be imported without a broker. Running a worker will require Redis, which is added to the local Compose stack in a later step.

```bash
.venv/bin/celery -A ame_stocks_worker.celery_app:celery_app worker --loglevel=INFO
```

## Configuration and secrets

Copy `.env.example` only when local overrides are needed. Planning requires no
credentials. REST downloads use an untracked `MASSIVE_API_KEY`; Flat Files use the
separate S3 access key and secret supplied in the Massive dashboard.

The active remote data root is:

```text
/mnt/HC_Volume_106309665/american_stocks
```

Runtime data and credentials remain outside Git. Deployment and progress synchronization do not
touch Caddy, domains, or the legacy Mogikabu application.

## Automatic progress synchronization

This checkout uses a versioned `post-commit` hook. After every focused commit on `main`, it:

1. refuses to proceed if task files remain uncommitted;
2. pushes `main` to `git@github.com:HongyangDing/Ame_Stocks.git`;
3. runs `git pull --ff-only origin main` in `/opt/american_stocks` on the remote server;
4. verifies that local, GitHub, and remote commit IDs are identical.

Enable the hook once per clone:

```bash
scripts/install_hooks.sh
```

If a network failure interrupts synchronization, the commit remains local. Fix the connection
and rerun `scripts/sync_progress.sh`; the script never force-pushes or resets either checkout.

## Massive Advanced hybrid downloader

Full-market minute and day backfills use Advanced Flat Files. This offline plan reads no
credentials and contacts no network service:

```bash
.venv/bin/ame-flatfiles plan \
  --dataset minute_aggregates \
  --end 2026-06-30
```

When `--start` is omitted, every market-data CLI derives a ten-calendar-year window
from `--end` (the example starts on 2016-06-30). An explicit `--start` remains available
for the required one-day and short pilot reviews.

The live S3 command is intentionally distinct and requires an explicit storage root:

```bash
.venv/bin/ame-flatfiles download \
  --dataset minute_aggregates \
  --end 2026-06-30 \
  --data-root /mnt/HC_Volume_106309665/american_stocks
```

Daily survivorship-safe exchange-listed membership is downloaded separately through REST using
both `active=true` and `active=false` with `locale=us, market=stocks`; OTC is a separate optional
universe. Flat Files retain historical activity from companies
that later delist, but their rows are never treated as listing status. See
[docs/massive-downloader.md](docs/massive-downloader.md) for the evidence, storage
layout, credential separation, and resume behavior. The versioned
[research-data catalog](docs/massive-research-catalog.md) records which non-trade datasets
are queued, excluded as reconstructible, unavailable on the account, or latest-only.
The Chinese [data dictionary](DATA_README.md) inventories every downloaded dataset and
documents its observed field structure, candidate keys, timing semantics, and backtest risks.
The bounded [2026-07-12 Bronze audit](docs/bronze-audit-2026-07-12.md) records the full-file
hash/gzip/row verification, authoritative-plan reconciliation, market cross-check, semantic
differences, and the exact remaining blockers for a classic Barra implementation.

The independent schema-v4 daily-product audit is stored remotely at
`/mnt/HC_Volume_106309665/american_stocks/manifests/audits/daily_product_crosscheck/full-2026-07-12-v4.json`
(SHA-256 `f0588ca0b1ac54dcd2d4883c010725cafe723d0931977200f5c8b0486d34c7fe`). It
compares REST Daily Market Summary with Day Flat Files across 2,511 sessions and 24,452,482
common ticker rows. REST `t` is checked against the exchange close used by the provider's daily
window end at 16:00 ET on every session, including exchange half days whose actual close is
13:00 ET. Flat
`window_start` is checked against midnight ET. The report status is `failed` solely because 29
Flat rows on 2019-08-12 have noncanonical timestamps; a separate provider re-download reproduced
the same bytes, so this is not local disk corruption. REST `vw` is the full-session VWAP, not the
required next-day 09:30–10:00 execution VWAP. Exact provider VWAP for that interval requires a
targeted REST Custom Bars request; any price derived from minute OHLCV must be labelled a non-exact
proxy.

After reviewed downloads, `ame-materialize universe` builds one active/inactive security
master per date. `ame-materialize ticker-overview-lifecycles` creates one historical detail
request per deduplicated ticker/identity lifecycle, and `ame-materialize ticker-overview-safe`
builds the allowlisted identity/SIC/list-date table while keeping market-cap and share-count
fields in Bronze only. `ame-flatfiles convert` preserves each daily unadjusted CSV as Parquet,
and `ame-flatfiles coverage` reconciles bars with reference status. Materialization commands
are offline and never read credentials.
