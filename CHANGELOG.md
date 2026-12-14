# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.2.0] - 2026-12-14

### Changed
- The GSFC → S6 handoff in the NASA-SSH reference line moves from 2026-01-01 to
  2025-12-21, so both sides have full self-crossover and OER windows on every
  published day. A Source can now declare `published_start`/`published_end` inside
  its `start_date`/`end_date`. Dates outside that range are staging-only: they run
  through OER and are never finalized or published. Published NASA-SSH along-track
  files for 2025-12-21 to 2025-12-31 change from GSFC to S6. Redeliver them to
  PO.DAAC and regenerate the gridded and ENSO products over that window
  ([ADR 0015](docs/adr/0015-published-range-and-staging-only-dates.md)).

### Added
- Five `high_latitude` sources from AVISO L2P. Each ships **disabled**
  (`enabled: false`, `cron: TBD`) until it goes to production. Measurements and known
  issues are in each source's YAML.
  - CryoSat-2 (`C2.yaml`), 2010-07-16 to 2026-07-12, `intermission_bias` 0.0199 m.
  - Envisat (`ENVI.yaml`), 2002-05-14 to 2012-04-08, 0.0238 m.
  - SARAL/AltiKa (`AL.yaml`), 2013-03-14 to 2026-10-05, 0.0153 m. Its sampling
    exceeds the 2% filter-width check by 0.33%, accepted (under 1 mm effect).
  - ERS-2 (`ERS2.yaml`), 1995-05-15 to 2003-06-22, 0.0200 m. The record ends at the
    tape-recorder failure. A latitude residual of up to 13 mm remains in 1998-2000
    after OER, a known issue.
  - Sentinel-3A (`S3A.yaml`), 2016-06-28 to 2026-07-18, 0.0210 m.
- `tools/local_daily_files.py` builds P1 daily files for a THREDDS Source on local
  disk, so high-latitude onboarding pass 1 needs no deploy.
- `tools/compute_sampling_drift.py` checks that the smoother's gap fill holds for a
  source's sampling ([ADR 0013](docs/adr/0013-sampling-drift-checks-the-smoother.md)).
  `daily_files` smoothing exposes `local_periods` and `ambiguous_gaps` for it;
  `ssha_smoothed` is unchanged.

### Fixed
- A `daily_file` item that fails on a connection error or timeout to the data host is
  retried twice by the Map as a new Lambda invocation. Failure notifications still
  report the underlying `requests` error (#77).
- Reference crossovers now bracket across the GSFC → S6 handoff. Every high-latitude
  Source had none on 2025-12-31 and 2026-01-01, and fewer from 2025-12-24 to
  2026-01-09. Reference crossovers, OER, bad-pass and finalized outputs over that
  range change once reprocessed
  ([ADR 0014](docs/adr/0014-reference-brackets-span-contributors.md)).
- On dates with bad passes, the finalizer NaN'd `ssha_smoothed` at every P1-flagged
  point, not only the bad passes. P3 `ssha_smoothed` changes on those dates once
  reprocessed; `ssha` is unchanged.
- The finalizer matched bad passes on cycle and pass separately, so bad passes in two
  cycles also flagged the cross pairs. P3 `nasa_flag` and `ssha_smoothed` change on
  those dates once reprocessed.
- `bad_pass` now writes `bad_passes/{source}/{date}.json` for every date, empty when
  none are found, so a reprocess clears an earlier result. A date has bad passes when
  its list is non-empty, not when its file exists.

### Security
- The `simple_grids` image no longer installs `gcc`/`gcc-c++`, which pulled in
  `kernel6.18-headers` (critical, CVE-2026-99362). Nothing in it is compiled.

## [3.1.0] - 2026-11-17

### Changed
- Lambda images build on `public.ecr.aws/lambda/python:3.12` (Amazon Linux 2023)
  instead of `python:3.11` (Amazon Linux 2). Python 3.11 is no longer supported.
- The S6 orbit swap runs in numpy instead of the `interpPosGoaToNetCDFtimes.e` C
  executable, and agrees with it to a few nm
  ([ADR 0012](docs/adr/0012-orbit-swap-in-numpy.md)).
- S6 offset recomputed against GSFC V6.1 with S6 on `ssha_nr`: 0.0291 → 0.0313 m.

### Fixed
- The S6 orbit swap corrected `ku/ssha` and stored it as `ssha_nr`. It now corrects
  `ku/ssha_nr`. S6 P1 `ssha` moves by a median 0.8 mm on good samples.
- A failed S6 orbit swap now fails the job with `OrbitSwapError` instead of keeping
  the unswapped pass.
- The JPL orbit download retries connection errors, timeouts, 429/5xx and truncated
  gzips.
- A date the `daily_file` Map tolerated as failed no longer crashes the finalizer. The
  finalizer and publisher report it as `skipped`, and `run_summary` lists it under a
  new `failures` key and in the notification subject.

### Security
- `pillow` unpinned from 11.3.0; resolves to 13.0.0.

## [3.0.1] - 2026-11-03

### Changed
- `s3fs` pinned to 2026.6.0 (on aiobotocore, adding `aiohttp` to every image), and
  `boto3` unpinned in the `pipeline_init`, `publisher`, `run_summary` and `start_run`
  extras.
- Images no longer install the `dev` dependency group.

### Security
- `certifi` 2026.6.17 → 2026.10.23, `boto3` 1.28.84 → 1.43.123.
- Images no longer carry `uv.lock` or `requirements.txt`, which made ECR scanning flag
  every locked package on every image. Builds now need BuildKit.

## [3.0.0] - 2026-10-26

### Added
- High-latitude support against the NASA-SSH reference mission, selected by
  `product_type: high_latitude` and `crossover_type: reference`:
  - `xover` crosses a high-latitude source with the published NASA-SSH P3, with its own
    output schema and a `crossover_type` attribute (ADR 0006).
  - `oer` and `bad_pass` fit and flag against the reference, after subtracting the
    source's `intermission_bias`.
  - The finalizer subtracts `intermission_bias` from `ssha`/`ssha_smoothed`
    (idempotent via `intermission_bias_applied`).
  - `simple_grids` runs on high-latitude sources as `simple_grid_high_latitude`.
  - Self crossovers for GSFC/S6 are unchanged, bit for bit.
- `common.intermission_bias` and `common.sample_period` (default `1.0`) in source
  configs, with `tools/compute_intermission_bias.py`.
- `start_run` Lambda, which opens a product-keyed run and raises when the product has
  no enabled contributor.
- `utilities/schedules.yaml`, with a test pairing schedules against enabled sources.
- The shared AVISO session retries connect/read errors and 429/5xx.

### Changed
- **Runs are triggered by published product, not source** (ADR 0010). The trigger
  input changes from `{source: "S6"}` to `{published_product: "NASA-SSH"}`. **Update
  the EventBridge schedules by hand.** A source tier maps over enabled contributors; a
  product tier (grids, ENSO, indicators) runs once per line, and high-latitude lines
  have none. One contributor's failure now fails the whole run.
- **Released artifacts move under `products/{published_product}/`** (ADR 0008).
  Filenames are unchanged, so moving history is a prefix copy. **Copy
  `indicators/NASA-SSH/` to `products/NASA-SSH/indicators/` before the first run**, or
  indicators recompute from scratch and drop the 1993 normalization.
- **`unifier` becomes `publisher`** (ADR 0009) and `rewrite_manifest` becomes
  `merge_manifests`, which fails when two contributors claim a date. **Delete the old
  `${stage}-unifier`, `unifier-sm` and `${stage}-rewrite_manifest` by hand.**
- `common.enabled` (default `false`) alone decides whether a source is in production.
  `common.unify` and `utilities/sources/NASA-SSH.yaml` are deleted; publication is
  derived from `product_type`.
- Each tier has its own run path under one shared `run_id`, and the Run summary is per
  published product (`schema_version` 2).
- The gridded tier, `simple_grids`, `enso` and `indicators` take `published_product`
  and `contributors`/`publish_as` instead of `source`.
- `xover`'s `reference_source`/`reference_version` become `reference_product`.
- `products.yaml` gains `published_filename_template`.
- `scripts/smoke.sh --source` becomes `--product` (`SMOKE_PRODUCT`).
- The `xover` crossover code is split into modules dispatched on `crossover_type`.
- S3B `start_date` moves to 2018-11-24.

### Removed
- `tools/manifest_generation/unifier_manifest.py`, which could not run.

### Fixed
- Smoothing no longer assumes 1 Hz whole-second timestamps, which raised `KeyError` for
  most AVISO L2P sources. Filter taps are `ground_speed × sample_period` apart; 1 Hz
  output is unchanged (ADR 0011).
- High-latitude files no longer carry the NASA-SSH reference product's identity
  attributes. Per-product values live in `utilities/products.yaml`.
- `pass_flag_notes` describes the source's own crossover type.
- `set_sg_jobs` resolved "today" at import, so warm containers planned behind.
- Dates with no upstream granules produce empty along-track files again.
- S3B's DTU21 MSS grid was on the T/P ellipsoid, a ~0.68 m offset; rebuilt on WGS84
  (ADR 0002).
- AVISO L2P granule downloads retry transient errors and fail closed (#41).
- AVISO `inv_bar_cor` is written as fill instead of `0.0`.
- The AVISO L2P `ssha` comment no longer says the inter-mission bias is unapplied.

## [2.4.0] - 2026-09-21

### Added
- Bad-pass counts in the `run_summary` notification.
- `common.ground_speed`, shared by OER and smoothing, with
  `tools/compute_ground_speed.py`.
- Handler tests for `oer`, `bad_pass`, `daily_files`, `indicators` and `run_summary`.

### Changed
- The `daily_file` Map tolerates 5% failed items.
- `simple_grids` basin connection table corrected and versioned
  (`basin_connection_table_v2.txt`).
- GSFC `dac`/`inv_bar_cor` flavors renamed `GSFC_6.1_IB_APPLIED` and
  `GSFC_6.1_NO_ATMOS`.

### Fixed
- OER skips a date with no p1 instead of failing the map.
- `key_exists()` could miss a file that had landed, through s3fs's listing cache.
- GSFC ingest no longer silently emits corrupt corrections.

## [2.3.0] - 2026-07-15

### Added
- `scripts/prod/verify.sh` checks the live Lambdas after a release; state-machine
  deploys verify the live definition.
- `scripts/smoke.sh`, a non-mutating end-to-end smoke test.
- `scripts/state_machines/rollback.sh` redeploys a released version's state machines,
  and deploys stamp a `version` tag.
- `scripts/test.sh` runs pytest once per stage.
- `ruff` lint gate in CI.

### Changed
- Dependencies consolidated into `pyproject.toml` and `uv.lock`, replacing `setup.py`
  and the per-stage `requirements.txt` files. CI runs one job.
- Release and dev pipelines deploy the state machines with the Lambdas.
- `scripts/dev/pipeline.sh --smoke` runs the smoke test after a dev deploy.

### Fixed
- `daily_files` declares `requests`; `simple_grids` drops a conflicting pin.
- Container Lambda deploys wait for the update to settle.
- Prod releases no longer try to deploy a nonexistent `prod-podaac_auth`.
- The `enso` image builds again (`pillow` pinned to 11.3.0).
- Stray stage-root `__init__.py` files that broke test collection are removed.

## [2.2.0] - 2026-06-24

### Added
- Job outcomes and the `run_summary` Lambda, which writes `summary.json` and the
  success notification (ADR 0005, #34).
- Runs with nothing to process skip straight to `run_summary` (#34).
- SNS failure notifications (ADR 0003, #29).
- Target registry for build and deploy (ADR 0004, #32).
- AVISO L2P processor (#27).
- PR-time CI (#26).

### Changed
- `pipeline_runtime` base image and source/discovery/layout refactors (#25).
- `failure_handling` is failure-only (#34).

### Fixed
- `set_sg_jobs` no longer crashes on runs with no new files (#34).
- Deploy scripts no longer block on the AWS CLI pager (#34).
- Bucket name resolution under the scheduler.
- Daily-file filename pattern.

## Prior releases

Releases before 2.2.0 predate this changelog; see the git tags for their contents:
[v2.1.0], [v2.0.0], [v1.1.0].

[Unreleased]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.2.0...HEAD
[3.2.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.1.0...v3.2.0
[3.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.0.1...v3.1.0
[3.0.1]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.0.0...v3.0.1
[3.0.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.4.0...v3.0.0
[2.4.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.3.0...v2.4.0
[2.3.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.2.0...v2.3.0
[2.2.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.1.0...v2.2.0
[v2.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v2.1.0
[v2.0.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v2.0.0
[v1.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v1.1.0
