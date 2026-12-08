# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- The GSFC → S6 handoff in the NASA-SSH reference line moves from 2026-01-01 to
  2025-12-21, so that both sides have full self-crossover and OER windows on every
  published day. Before, up to 48% of self crossovers were lost on 2025-12-31 and
  2026-01-01. A Source may now declare a published range (`published_start`,
  `published_end`) inside its `start_date`/`end_date`:
  - GSFC publishes through 2025-12-20 and is staged through 2025-12-31.
  - S6 is staged from 2025-12-10 and publishes from 2025-12-21.

  Dates outside the published range are staging-only. They run daily_file, xover
  and OER, and they are never finalized or published.
  - `pipeline_init` writes a sibling `published_jobs.json`.
  - bad_pass, the finalizer, the along-track publisher, `merge_manifests` and the
    Run summary read it.
  - The finalizer refuses a staging-only date.

  The published NASA-SSH along-track files for 2025-12-21 through 2025-12-31 change
  from GSFC to S6. They need to be redelivered to PO.DAAC, and the gridded and ENSO
  products over that window need regenerating
  ([ADR 0015](docs/adr/0015-published-range-and-staging-only-dates.md)).

### Added
- `tools/local_daily_files.py` builds P1 daily files for a THREDDS Source on local disk,
  using the same discovery (`ThreddsEnumerator`) and processing (`DailyFileJob`) as the
  Lambdas, so high-latitude onboarding pass 1 needs no deploy or AWS run. Its output
  feeds `compute_ground_speed.py --daily-dir`.
- `tools/compute_sampling_drift.py` checks, from a source's P1 daily files on S3 or
  local disk, that the smoother's count-based gap fill holds for its sampling: the
  local sample period stays within 2% of the configured one, and few samples have
  an ambiguous gap count in their window. It also reports per-pass median step,
  IQR, and correlation with position along the pass, and their drift across passes
  and cycles. The checks replace the uniform-grid threshold issue #56 proposed
  ([ADR 0013](docs/adr/0013-sampling-drift-checks-the-smoother.md)).
- `daily_files` smoothing exposes its gap measurement as `local_periods` and
  `ambiguous_gaps` for the tool; `ssha_smoothed` is unchanged.
- CryoSat-2 as a `high_latitude` source (`utilities/sources/C2.yaml`), 2010-07-16
  through 2026-07-12 from the AVISO `dataset-l2p-uncross-calibrated-ntc-sla-c2`
  collection, both orbit phases (cycles 7-133 and, after the 2020 orbit raise,
  200-286) as one date range. Its constants are measured: `sample_period` 0.943437 s,
  `ground_speed` 6.7592 km/s, and `intermission_bias` 0.0199 m over 5,679,227
  reference crossovers (0.0199 and 0.0198 m per phase). The inherited pass-flag
  thresholds flag one of 164,102 passes. It is **disabled** (`enabled: false`,
  schedule staged with `cron: TBD`) until it goes to production.
- Envisat as a `high_latitude` source (`utilities/sources/ENVI.yaml`), 2002-05-14
  through 2012-04-08 from the AVISO `dataset-l2p-uncross-calibrated-ntc-sla-en`
  collection, both orbit phases (cycles 6-94 and, after the 2010 orbit lowering,
  95-113) as one date range. Its constants are measured: `sample_period` 1.114000 s,
  `ground_speed` 6.7399 km/s, and `intermission_bias` 0.0238 m over 3,901,773
  reference crossovers (0.0238 m in each phase). The inherited pass-flag thresholds
  flag one of 96,711 passes. It is **disabled** (`enabled: false`, schedule staged
  with `cron: TBD`) until it goes to production.
- SARAL/AltiKa as a `high_latitude` source (`utilities/sources/AL.yaml`), 2013-03-14
  through 2026-10-05 from the AVISO `dataset-l2p-uncross-calibrated-ntc-sla-al`
  collection, both orbit phases (the 35-day repeat orbit, cycles 1-35, and the
  drifting orbit from 2016-07-04, cycles 100-206) as one date range. Its constants are
  measured: `sample_period` 1.044381 s, `ground_speed` 6.7189 km/s, and
  `intermission_bias` 0.0153 m over 5,514,970 reference crossovers (0.0162 and
  0.0149 m per phase). AltiKa's sample steps fall in two clusters about 1.3% apart,
  so the local period exceeds the 2% filter-width check by 0.33%; re-smoothing at
  the worst case moves `ssha_smoothed` by under 1 mm at the 99th percentile, and it
  is accepted. The crossover level falls about 8 mm from 2024, which the reference
  OER removes. The inherited pass-flag thresholds flag three of 135,984 passes. It is
  **disabled** (`enabled: false`, schedule staged with `cron: TBD`) until it goes to
  production.
- ERS-2 as a `high_latitude` source (`utilities/sources/ERS2.yaml`), 1995-05-15
  through 2003-06-22 from the AVISO `dataset-l2p-uncross-calibrated-ntc-sla-e2`
  collection, one orbit phase (the 35-day repeat, cycles 1-86). The record ends at
  the 2003-06-22 tape-recorder failure: later granules are regional, and from
  2003-07-16 every point is rejected upstream. Its constants are measured:
  `sample_period` 0.980468 s, `ground_speed` 6.7275 km/s, and `intermission_bias`
  0.0200 m over 3,062,973 reference crossovers. Before OER the crossover
  difference develops a north-south tilt from 1998 (north about 30 mm below south
  by 2001); the reference OER removes it. A latitude residual of up to 13 mm
  remains in 1998-2000, larger than for the other high-latitude sources, and is
  recorded as a known issue. The inherited pass-flag thresholds flag 16 of 78,655
  passes. It is **disabled** (`enabled: false`, schedule staged with `cron: TBD`)
  until it goes to production.
- Sentinel-3A as a `high_latitude` source (`utilities/sources/S3A.yaml`), 2016-06-28
  through 2026-07-18 from the AVISO `dataset-l2p-uncross-calibrated-ntc-sla-s3a-1hz`
  collection, one orbit phase (the 27-day repeat, cycles 6-141; cycles 1-5 are
  published only in `version_03_00`). Its constants are measured: `sample_period`
  1.0 s, `ground_speed` 6.6940 km/s, and `intermission_bias` 0.0210 m over 4,320,426
  reference crossovers, the same against GSFC (to 2025-12-31) and S6 to 0.1 mm.
  AVISO's own `inter_mission_bias` steps by 8 mm at cycle 135 (2026-01-10) with no
  matching step in the crossovers. The reference OER reduces the latitude structure
  of the crossover difference from 12.7 to 4.8 mm. The inherited pass-flag thresholds
  flag none of 103,922 passes. It is **disabled** (`enabled: false`, schedule staged
  with `cron: TBD`) until it goes to production.
### Fixed

- A `daily_file` item that fails on a connection error or timeout to the data host
  is retried twice by the Map, as a new Lambda invocation, before it counts as
  failed. On the Envisat pass 3 run three items failed on `ConnectTimeout` to AVISO
  back to back from one container. The handler raises `UpstreamUnavailable` (a
  `PipelineError` subclass) for these, and the failure notification still reports
  the underlying `requests` error (#77).
- Reference crossovers bracket across the GSFC to S6 handoff in the reference line.
  The search split each reference pass number's crossings wherever the cycle number
  jumped, so it dropped every bracket with GSFC (cycle 1226) before and S6 (cycle
  189) after, even though the two share pass numbers and ground tracks. Every
  high-latitude Source had 0 reference crossovers on 2025-12-31 and 2026-01-01 and
  fewer from 2025-12-24 to 2026-01-09. Local C2 data now gives 1,128-1,181 per day
  over 2025-12-30 to 2026-01-02. Reference crossover files and the OER, bad-pass and
  finalized outputs downstream of them change over that range once reprocessed
  ([ADR 0014](docs/adr/0014-reference-brackets-span-contributors.md)).
- The `simple_grids` image no longer installs `gcc`/`gcc-c++`. They pulled in
  `kernel6.18-headers`, flagged critical for CVE-2026-99362 (nfsd), and every
  `simple_grids` dependency ships a prebuilt wheel, so nothing is compiled.
- On a date with bad passes, the finalizer NaN'd `ssha_smoothed` wherever
  `nasa_flag == 1`, which included every P1-flagged point, not only the bad
  passes. It now NaNs the bad-pass points only. P1's `nasa_flag` is applied to
  the smoother's input, so `ssha_smoothed` keeps its gap-filled values at
  P1-flagged points on every date, as it already did on dates without bad
  passes. P3 `ssha_smoothed` changes on dates with bad passes once they are
  reprocessed; `ssha` is unchanged.
- The finalizer matched bad passes on cycle and pass number separately, so with
  bad passes in two cycles (A/p and B/q) it also flagged A/q and B/p. It now
  matches (cycle, pass) pairs. On dates whose bad passes span two cycles, P3
  `nasa_flag` and `ssha_smoothed` change once reprocessed: points on passes that
  were never flagged are no longer flagged or removed.
- `bad_pass` wrote `bad_passes/{source}/{date}.json` only when it found bad
  passes, so a reprocess that found none left the earlier file in place and the
  finalizer kept applying it. It now writes the file for every date, with an
  empty `bad_passes` list when none are found. `bad_passes/` therefore holds a
  file per processed date; a date has bad passes when its list is non-empty, not
  when its file exists.

## [3.1.0] - 2026-11-17

### Changed
- Every Lambda image is built on `public.ecr.aws/lambda/python:3.12` (Amazon
  Linux 2023, glibc 2.34) instead of `python:3.11` (Amazon Linux 2). Python 3.11
  is no longer supported: `requires-python` is `>=3.12` and CI runs 3.12.
- The S6 orbit swap runs in numpy (`daily_files/ingestion/orbit_swap.py`) instead
  of the `interpPosGoaToNetCDFtimes.e` C executable, so the `daily_files` image no
  longer compiles netCDF-C or bundles shared libraries on `LD_LIBRARY_PATH`. The
  port agrees with the C to a few nm
  ([ADR 0012](docs/adr/0012-orbit-swap-in-numpy.md)).
- S6 offset recomputed against GSFC V6.1 with S6 on `ssha_nr`, it goes from 0.0291
  to 0.0313 m, from 27 weekly grids, Jun–Dec 2025.

### Fixed
- The S6 orbit swap applied its correction to `ku/ssha` (ocean retracker) and
  stored the result as `ssha_nr`. It now applies it to `ku/ssha_nr`, so S6 P1
  `ssha` follows the numerical retracker's values and fill pattern. On
  2026-09-05, `ssha` on good samples moved by a median of 0.8 mm (5–95%: −2.7
  to +3.9 mm), 1,811 samples gained a valid value, 91 lost one, and `nasa_flag`
  changed on 140.
- An S6 orbit swap that fails (orbit file not downloadable or not spanning the
  pass, length mismatch, any exception) now fails the `daily_files` job with
  `OrbitSwapError`. It previously kept that pass's unswapped `ssha_nr` and logged
  a warning, so a daily file could mix orbits unnoticed.
- The JPL orbit download retries connection errors, read timeouts, and 429/5xx
  with exponential backoff (up to five attempts), and re-fetches a truncated
  gzip. It previously made one attempt with a 60 s timeout.
- A date the `daily_file` Map tolerated as failed no longer fails the run at the
  finalizer, which logged the missing P2 and then crashed on an unbound local.
  The finalizer and the along-track publisher now return a `skipped` Job outcome
  for it. `run_summary` reads `daily_file`'s `FAILED_*.json` and reports each
  dropped date with its error, in the `missing` list, a new top-level `failures`
  key, and the notification, whose subject reads `Pipeline success, N failed`.

### Security
- `pillow` unpinned from 11.3.0, which was the last release with wheels for the
  AL2 glibc; it now resolves to 13.0.0.

## [3.0.1] - 2026-11-03

### Changed
- `s3fs` pinned to 2026.6.0, and `boto3` unpinned in the `pipeline_init`, `publisher`, 
  `run_summary`, and `start_run` extras. s3fs now runs on aiobotocore (botocore 
  1.43.117), which adds `aiohttp` to every image.
- Images no longer install the `dev` dependency group. `uv export` includes it by
  default, so every Lambda image shipped `pytest`, `pytest-cov`, and `coverage`;
  the export now passes `--no-dev`.

### Security
- Bumped `certifi` 2026.6.17 → 2026.10.23 and `boto3` pin 1.28.84 → 1.43.123.
- Images no longer carry `uv.lock` or the exported `requirements.txt`. The lockfile
  is bind-mounted for the export step instead of copied into `/var/task`. ECR
  scanning reported every package it lists against every image, so `pillow` (an
  `enso`-only dependency) was flagged on all of them. Image builds now need
  BuildKit (`docker buildx build`), which the build scripts already use.

## [3.0.0] - 2026-10-26

### Added
- `common.sample_period`, the seconds between a Source's along-track samples,
  defaulting to `1.0` and declared explicitly as `1.0` for GSFC, S6, S6B, and S3B.
  It sets the smoothing filter's tap spacing (see Fixed). Like `ground_speed`, a
  populated value takes a redeploy to reach any stage.
- **`start_run`**, the Lambda that opens a product-keyed run. Resolves the published
  product's `enabled` contributors, mints the one `run_id` both tiers share, computes
  the product tier's manifest address, decides whether the line has a product tier at
  all, and records the run's invocation parameters. Containerized rather than a zip
  infra Lambda: it exists to read the source registry, which a self-contained zip
  target does not ship.

  **It raises on an empty fan-out**, with distinct messages for a published product no
  registered source resolves to (a typo) and one whose sources are all disabled (an
  `enabled` flag). A run over zero contributors would otherwise succeed having
  produced nothing — indistinguishable downstream from a week with no new upstream
  data.
- `utilities/schedules.yaml` and a paired test: every schedule names a resolvable
  published product with an enabled contributor, and every enabled source's line has
  a schedule. The two failure modes between `enabled` and a schedule are silent in
  opposite directions — an enabled source with no schedule never runs, an enabled
  schedule with no enabled contributor runs and does nothing.
- Reference-mission crossovers: `high_latitude` sources (e.g. S3B) are now crossed
  against the finalized NASA-SSH P3 reference mission instead of themselves, selected by
  `crossover_type: reference` in a source's `xover` config. The reference SSH is
  time-interpolated to each high-lat crossover time, and the output carries a distinct
  schema (high-lat side + interpolated reference `ssh2` + before/after bracket) and a
  `crossover_type` global attribute. Existing `self` crossovers (S6/GSFC) are unchanged.
  See ADR-0006.
- Reference-crossover OER path: the `oer` stage now reduces orbit error for
  `high_latitude` sources against the reference mission, dispatched from `product_type`.
  It fits a single unstacked `dssh = ssh1 - ssh2` keyed by the high-lat trackid (the
  reference side is fixed truth, not a second observation, so no sign-flipped stacking),
  subtracts a per-source `intermission_bias` before the fit, disables the 0.3 m
  `ssh_max_error` gate, and uses a centered crossover-fetch window. Self-crossover
  output (S6/GSFC) is unchanged.
- Reference-crossover support in the `bad_pass` stage: dispatches self vs reference from
  `product_type` and adds a reference load path (unstacked `dssh = ssh1 - ssh2`, centered
  window) so `high_latitude` sources no longer error. Self-crossover flagging is unchanged.
- Intermission-bias absolute correction in the `finalizer`: for `high_latitude` sources it
  subtracts the per-source `intermission_bias` from `ssha`/`ssha_smoothed`, tying the level
  to the reference datum (idempotent via `intermission_bias_applied`). Adds the S3B
  `finalizer` config. No-op for reference sources.
- High-latitude simple grids: registers the `simple_grid_high_latitude` product so the
  `simple_grids` stage runs on `high_latitude` sources (output `_alt_hilat_simple_grid_`).
- Per-source `intermission_bias` in the `common` section of source configs, consumed by
  the high-latitude OER bias removal and the finalizer datum correction.
- `tools/compute_intermission_bias.py` derives the per-source `intermission_bias`
  constant from a source's L2 files.
- Retry/backoff on the shared AVISO session (`utilities.aviso_auth`): an `HTTPAdapter`
  with exponential backoff + jitter (5 attempts, `backoff_max=60`) retries transient
  connect/read errors and 429/5xx responses, since AVISO's THREDDS server intermittently
  drops connections.

### Changed
- **Pipeline runs are triggered by published product, not by source.** The trigger
  input changes from `{source: "S6"}` to `{published_product: "NASA-SSH"}`, and
  `pipeline.asl.json` composes two independently optional tiers over it: a *source
  tier* Mapped across the line's `enabled` contributors (planning, the along-track
  chain, publication) and a *product tier* run once over the line (simple grids,
  their promotion, ENSO, indicators).

  **Existing EventBridge schedules must be updated to the new input shape**; nothing
  in the repo deploys them. They are now mirrored in `utilities/schedules.yaml` so
  the trigger shape is reviewable, with a test pairing them against the source
  registry in both directions.

  A high-latitude satellite's line has no product tier, so ENSO and indicators are
  unreachable from a per-satellite trigger rather than fatal — which is what makes
  `enabled: true` safe to set on a high-latitude source. `product_type` drives the
  fan-out, so 15 satellites are 15 schedules and no new code. See ADR 0010.
- **A contributor's failure now fails the whole product run.** The source tier's
  Map is inline, which has no partial-failure tolerance to set: one failed
  iteration fails the tier. Per-source executions were independent, so a GSFC
  failure could not previously block S6. Tolerating it would run the gridded tier over whatever dates landed and
  publish a grid across a hole from a *successful* run; the reference contributors
  have disjoint date ranges, so on any given week only one has data to contribute.
- **`rewrite_manifest` is now `merge_manifests`.** It unions the contributors'
  manifests into one product-tier manifest instead of stamping a published product
  onto a single source's, and **fails the run when two contributors claim the same
  date** rather than letting Map completion order decide which mission's data ships.
  The AWS function `${stage}-rewrite_manifest` is not deleted by the deploy scripts
  and must be removed by hand.
- **Each tier has its own run path**, sharing one `run_id` minted by the new
  `start_run` Lambda. The product tier's manifest moves from
  `pipeline_runs/{source}/{run_id}/{published_product}/jobs.json` to
  `pipeline_runs/{published_product}/{run_id}/jobs.json` — a sibling of its
  contributors' paths rather than a child of one of them. `stage_results_prefix`
  takes `(identity, run_id, stage)` instead of parsing a manifest key to recover an
  identity it then ignored; the leaf state machines' ResultWriter JSONata is
  unchanged, since those three path segments now mean the same thing in both tiers.
- **`pipeline_init` requires a `run_id`** rather than minting one. A locally
  generated one would write to a run path nothing else in the execution reads, and
  the product tier would silently see one fewer contributor.
- **The Run summary is per published product.** `summary.json` moves to
  `pipeline_runs/{published_product}/{run_id}/summary.json`, replaces its top-level
  `source` with `published_product` + `contributors`, names a list of manifests per
  product pipeline, and reconciles the *union* across every contributor on the
  along-track side — reconciling one leg alone would report the others' dates as
  missing on a clean run. It carries a section only for the product pipelines the
  line runs, so a high-latitude satellite's summary holds `along_track` alone. Its
  `schema_version` is now its own (2) rather than `job_outcome.SCHEMA_VERSION`,
  which stays at 1 because Job outcomes are unchanged.
  The success email heads with `Product: NASA-SSH ← GSFC, S6`.
- **Released artifacts now live under a `products/` prefix**, keyed on *published
  product* rather than on source, and separate from the internal staging area
  (`daily_files/`, `crossovers/`, `oer/`, `bad_passes/`, `simple_grids/`,
  `enso_grids/`, `maps/`, `pipeline_runs/`):

  ```
  products/NASA-SSH/along_track/{year}/NASA-SSH_alt_ref_at_v1_1_{YYYYMMDD}.nc
  products/NASA-SSH/simple_grid/{year}/NASA-SSH_alt_ref_simple_grid_v1_1_{YYYYMMDD}.nc
  products/NASA-SSH/indicators/{...}
  products/NASA-SSH_S3B/along_track/{year}/NASA-SSH_S3B_alt_hilat_at_v1_1_{YYYYMMDD}.nc
  ```

  Filenames are unchanged, so moving the existing history is a prefix copy with no
  renaming and no reprocessing. The internal `indicators/{source}/` prefix is gone
  entirely — indicators write through to `products/`, since `indicators.nc` is
  self-read as a cache. `enso_grids/` and `maps/enso_maps/` stay internal (website
  assets), but their path segment is now the published product rather than a source.
  See ADR 0008.

  **Copy the existing `indicators/NASA-SSH/` contents to
  `products/NASA-SSH/indicators/` before the first run.** `load_cached_indicators`
  reads a missing key as "starting fresh", so against an empty prefix the first run
  computes only the current manifest's Mondays, silently skips the 1993
  normalization, and writes a valid-looking GMSL product missing thirty years to a
  PO.DAAC-facing filename — from a successful run.
- **The `unifier` stage is now `publisher`**, and every source runs it. The event is
  `{date, bucket, family, publish_as, contributors}`, with `family` selecting
  along-track or simple-grid promotion, so one Lambda serves both tiers. Still a
  server-side byte copy with no NetCDF engine. The AWS function `${stage}-unifier`
  and the `unifier-sm` state machine are not deleted by the deploy scripts and must
  be removed by hand, or they will keep writing the old addresses. See ADR 0009.
- **`common.unify` is deleted, not renamed.** Publication is derived from
  `product_type` (`reference` → `NASA-SSH`, `high_latitude` → `NASA-SSH_{source}`),
  so there is nothing to gate: the `unifier:` stage section, the `Need Unification?`
  Choice, and the `unify` field on the wire are all gone. `pipeline_init` now returns
  `published_product` in its place, and the finalizer's Job outcome carries
  `published_product` as provenance.
- **`enabled: bool` added to `common`**, defaulting to `false`. Set `true` on GSFC and
  S6; `false` on S6B, S3B and EXAMPLE_S3. This is now the only thing that decides
  whether a source is in production, required because derived publication means a
  product-keyed run would otherwise treat registry membership as production
  membership. A registry test fails if two `enabled` `reference` sources have
  overlapping date ranges, and the publisher refuses a date claimed by more than one
  contributor.
- **`utilities/sources/NASA-SSH.yaml` is deleted.** It was never planned or processed
  — it existed only to lend a directory segment to `daily_file_key`. Published
  identity is now resolved by `utilities/products.py`, and `published_products:` in
  `utilities/products.yaml` declares the facts no source can supply.
- **The simple gridder takes `contributors` + `publish_as` instead of `source`.**
  Contributors are *published products*, read from `products/`; `publish_as` is the
  published product the grid becomes, or `null` for development output. What a grid
  reads and what it becomes are now separate facts, and officialness is declared
  rather than inferred from the contributor set. A `null` `publish_as` resolves to a
  new `simple_grid_development` product (`id: "TBD"`) and writes to
  `simple_grids/development/{identity}/` with a `_dev_` filename family, regardless of
  contributors — deriving the identity from the contributors would have written the
  real reference DOI into a throwaway grid over `["NASA-SSH"]`. `publish_as` must be
  present in the event; absent and `null` are different.
- **The gridded tier is keyed on `published_product` instead of `source`** on the
  wire. `rewrite_manifest`, `set_sg_jobs`, `simple_grids`, `enso` and `indicators`
  all take that field, and the gridded manifest's job specs carry it in place of
  `source`. `run_summary`'s artifact renames `unified_source` to `published_product`,
  the `nasa_ssh_p3` deliverable becomes `published_along_track`, and a second
  `published_simple_grid` deliverable is added; both are unconditional, and each
  tier's promotion reconciles from its own `results/publisher_{family}/` prefix.
- **`xover`'s `reference_source` / `reference_version` become `reference_product`**,
  defaulting to `NASA-SSH`. The reference side is read from
  `products/NASA-SSH/along_track/` rather than `daily_files/p3/NASA-SSH/` — the same
  bytes at a new address. There was never a version to choose (ADR 0006 fixed it at
  P3, and a published along-track file is finalized by definition), so the field is
  gone, along with the `reference_version` global attribute on reference-crossover
  files. Crossovers are an internal cache, so no distributed artifact changes.
- `products.yaml` gains a `published_filename_template` per publishable product,
  taking `{published_name}` where the internal `filename_template` takes `{source}`.
  The two are deliberately distinct so a staging file and a released file can never
  be mistaken for each other; a product with no published template cannot be
  published.
- **`scripts/smoke.sh --source` becomes `--product`**, and `SMOKE_SOURCE` becomes
  `SMOKE_PRODUCT` (`pipeline.sh --smoke`). The pre-check asks the registry which
  Sources contribute to the line and plans each one, since a product-keyed run
  fans out over all of them and any contributor with real work would mutate data.
- The `xover` `Crossover` god-object is decomposed into composable modules (windowed
  tracks, S3/NetCDF loader, crossover search, results accumulator, and a
  `CrossoverProcessor`/`CrossoverSpec` registry that dispatches on `crossover_type`).
  Self-crossover output is preserved bit-for-bit.
- `S3B` `start_date` moved to `2018-11-24` (from `2018-04-25`).

### Removed
- `tools/manifest_generation/unifier_manifest.py`. It read a nonexistent
  `utilities/sources.yaml` and raised `FileNotFoundError` before reaching any of its
  logic, so it could not have been a working reference for the new layout.
- `summarizer`'s published-product-from-jobs-key parser, and the `parts[1]` caveats on
  `jobs_key_identity` and `stage_results_prefix`. All three existed only because the
  gridded manifest nested under the source run path, so every results helper had to
  ignore the identity it was handed.

### Fixed
- `ssha_smoothing` no longer assumes 1 Hz sampling on whole-second timestamps. It
  reindexed each day onto an integer-second grid, which raised `KeyError` for any
  source whose timestamps miss whole seconds (ERS-1, and every other AVISO L2P
  source measured except S3B). Land gaps are now filled by counting omitted samples
  from each gap's length in local sample periods, and filter taps are
  `ground_speed × sample_period` km apart. Output for the 1 Hz sources is
  unchanged. See ADR 0011.
- The AVISO L2P `ssha` comment no longer says AVISO's inter-mission bias is not
  applied. AVISO's `sea_level_anomaly`, which `ssha` is read from unchanged, already
  has `inter_mission_bias` subtracted to tie each mission to TOPEX/Poseidon (verified
  against the documented SLA formula on AltiKa, CryoSat-2, ERS-1, and Jason-1
  granules). `common.intermission_bias` is the residual against the reference
  mission on top of it.
- High-latitude daily files and simple grids no longer ship the NASA-SSH *reference*
  product's in-file identity. `title`, `summary`, `id` (DOI), `processing_level`,
  `product_short_name`, `product_version`, `references`, and `source_url` moved out of
  Python literals in `daily_files/processing/daily_file.py` and
  `simple_gridder/gridding.py` and into per-product entries in `utilities/products.yaml`,
  resolved from the source's `product_type`. Reference-product values are unchanged.
  The high-latitude values are placeholders derived from the reference mission, with
  `id: "TBD"` marking those products as not yet deliverable to PO.DAAC.
  `product_version` is now derived from the product's `version` rather than restated,
  so the filename and the in-file version cannot disagree. `geospatial_lat_min/max`
  remain hardcoded to ±90, which is wrong for every along-track product; unchanged here.
- `pass_flag_notes` in the `finalizer` now follows the source's crossover type. It was
  an unconditional literal describing self crossovers over a 20-day window, so every
  high-latitude file misdescribed its own flagging: those passes are flagged against
  the NASA-SSH reference mission, from each pass's own crossovers, collected over a
  5-day window centered on the processing day. The `reference`-source wording is
  byte-identical to what is already distributed.
- `set_sg_jobs` resolves "today" per invocation. It was bound as a default argument
  and therefore evaluated at module import, so a warm Lambda container kept planning
  simple grids against the date it started on — a container alive for two weeks
  planned two Mondays behind, and dropped the Mondays it had grown past.
- Dates with no upstream granules generate empty along-track files again. 
  `pipeline_init` now plans every date from the start of the range through the last date with 
  granules, emitting an empty `granules` list for the gaps, which `daily_files` turns into an 
  empty daily file. Granule-less dates *after* the last granule are still skipped.
- S3B MSS-swap ellipsoid bug: the bundled DTU21 mean-sea-surface grid was on the
  TOPEX/Poseidon ellipsoid while the AVISO L2P SSH is on WGS84, a ~0.68 m offset. Rebuilt
  the grid on WGS84 (`DTU21MSS_1min_WGS84.nc`); no code change. See ADR-0002.
- AVISO L2P (S3B) granule downloads now retry transient body-read/decompress errors (up to 5
  attempts, exponential backoff). A granule still unrecoverable after retries fails the job
  closed rather than writing a partial daily file, so the date self-heals on the next run. See
  issue #41.
- AVISO `inv_bar_cor` is filled with NaN (written as fill) rather than `0.0`.

## [2.4.0] - 2026-09-21

### Added
- Flagged bad-pass counts in the `run_summary` notification, reported within the
  along-track section.
- Per-source `ground_speed` in the `common` section of source configs — one canonical
  value per source, shared by OER (knot placement) and daily-file smoothing.
- `tools/compute_ground_speed.py` derives the per-source `ground_speed` constant from a
  source's L2 files.
- Handler tests for the `oer`, `bad_pass`, `daily_files`, `indicators`, and
  `run_summary` Lambda entry points (previously untested), plus `utilities.encoding`.

### Changed
- The `daily_file` Distributed Map now sets `ToleratedFailurePercentage: 5`, so a
  small fraction of failing items no longer aborts the whole map run.
- Updated the `simple_grids` basin connection table (fixed asymmetric connections,
  removed a duplicate, pruned spurious links across 12 basins), versioned it in the
  filename (`basin_connection_table_v2.txt`), and added an `HDR` header matching the
  NASA-SSH PO.DAAC reference-file convention. The loader now skips the header.
- Renamed the GSFC `dac`/`inv_bar_cor` source flavors to describe their contents:
  `GSFC_6.1_IB_APPLIED` and `GSFC_6.1_NO_ATMOS`.
- Tidied the GSFC/S6/AVISO ingestors: opened datasets are now closed deterministically
  and removed unused in-memory data.

### Fixed
- OER now skips cleanly (`status: skipped`) when a date's p1 daily file does not exist,
  instead of failing the zero-tolerance OER map. A `daily_file` job can fail and be
  absorbed by its `ToleratedFailurePercentage`, leaving no p1 to correct.
- `key_exists()` checks could report a file missing after it had landed: `s3fs` caches
  parent-directory listings forever by default, so a check that 404'd before an upstream
  file appeared poisoned that directory's listing across warm-Lambda invocations. Disabled
  the listing cache (`use_listings_cache=False`) so each check issues a fresh per-key
  `head_object`.
- GSFC ingest no longer silently emits corrupt corrections.

## [2.3.0] - 2026-07-15

### Added
- Post-deploy verification: `scripts/prod/verify.sh <version>` asserts every
  deployable target's live Lambda settled (State=Active, LastUpdateStatus=
  Successful) and runs the shipped image (`<repo>:<version>`). `release.sh` runs
  it after the Lambda deploy; it's also runnable standalone to audit prod (e.g.
  to confirm a half-applied release was reconciled). State-machine deploys now
  verify the live definition matches what was rendered (canonical JSON compare).
- `scripts/smoke.sh --source <S> --start <d> --end <d> [--stage]` — a
  non-mutating end-to-end smoke test that runs an already-processed window with
  no force_update (fast-exits to run_summary, writes no product data) and asserts
  the run summary reconciles clean. A pre-check refuses windows with real work.
- `scripts/state_machines/rollback.sh --version <X.Y.Z> --stage <s>` re-deploys a
  released version's state machine definitions by shallow-cloning that git tag,
  rendering it, and deploying with current tooling. Step Functions overwrites
  definitions in place (no per-version artifact like Lambda images in ECR), so
  the tag is the version-keyed source of truth. The working tree is untouched.
- State-machine deploys can stamp a `version` resource tag (`deploy.sh --version`)
  so the live release is queryable when deciding what to roll back to. The
  release pipeline stamps the release version; the dev pipeline stamps the git sha.
- `scripts/test.sh` runs the test suite one pytest process per stage, each rooted
  at the stage directory so stage code resolves as top-level imports (mirroring
  the Lambda container). Accepts stage selectors and pytest passthrough args, and
  prints a per-stage PASS/FAIL summary. Stage list comes from the Target registry.
- `ruff` linting: added to the `dev` extra with config in `pyproject.toml`, plus a
  fast `lint` gate in CI (`astral-sh/ruff-action`, version pinned to `uv.lock`).

### Changed
- **Dependencies consolidated into `pyproject.toml`** as the single source of
  truth, replacing `setup.py` and all 12 per-stage `requirements.txt` files. Each
  stage is a named optional extra; Dockerfiles install via `uv` (export the locked
  deps for the stage, then install the shared package with `--no-deps`), preserving
  the layer-cache split so a shared-package edit doesn't rebuild the scientific
  stack. `uv.lock` pins the full dependency graph.
- CI now runs a single job — `uv sync --extra dev` + `scripts/test.sh` — replacing
  the per-module matrix that read the now-deleted `requirements.txt` / `setup.py`.
- The build/deploy pipelines now render and deploy the Step Functions state
  machine definitions (`state_machines/*.asl.json`) alongside the Lambdas, after
  the Lambda deploy. `scripts/prod/release.sh` always ships them; the dev
  `scripts/dev/pipeline.sh` deploys them when an ASL template changed vs the base
  (or with `--all`). Previously this was a separate manual step, so an ASL change
  could ship without the orchestration that drives it (or vice versa).
- `scripts/dev/pipeline.sh --smoke` runs the non-mutating smoke test after a dev
  deploy, with source/window from the environment (`SMOKE_SOURCE` / `SMOKE_START`
  / `SMOKE_END`). Opt-in, so routine dev pushes don't start an execution.

### Fixed
- Dependency drift the split `requirements.txt` / extras sources had hidden:
  `requests` was used by `daily_files` but undeclared (resolved only transitively),
  and `simple_grids` pinned `requests==2.25.1` — unused, and in conflict with
  `python-cmr`'s `requests>=2.26.0`. Declared the former, dropped the latter.
- The Target registry (`utilities/targets.py`) now locates the repo root and its
  shared-build-path edge via `pyproject.toml` instead of the deleted `setup.py`.
- Removed vestigial stage-root `__init__.py` files (`daily_files`, `pipeline_init`)
  that shadowed the inner packages and broke test collection.
- Container Lambda deploys now wait for the code update to settle
  (`lambda wait function-updated-v2`) instead of fire-and-forget, so a failed
  image update fails the deploy at the deploy step. Previously only zip Lambdas
  waited.
- Production releases no longer fail trying to deploy a nonexistent
  `prod-podaac_auth`. The Target registry now supports stage-agnostic singletons
  via `function` (explicit Lambda name) and `deploy_stages` (which stages deploy
  it): the shared `podaac_cred_update` credential refresher is deployed under its
  real name, from prod only.
- enso image failed to build: `pillow` (transitive via `matplotlib`) resolved to
  12.x, which ships no glibc-2.26 wheel, so it fell back to a source build with no
  compiler in the image. Pinned `pillow==11.3.0` (last release with a
  manylinux_2_17 wheel) and re-locked.

## [2.2.0] - 2026-06-24

### Added
- **Run summary & job-outcome contract.** Deliverable stages now return a declared
  `JobOutcome`; a reconciling `run_summary` Lambda reads those outcomes against each
  run's manifest and writes a `pipeline_runs/{source}/{run_id}/summary.json` artifact,
  then renders the success notification from it instead of inferring success from live
  S3 listings. Adds a `processing_history` provenance attribute carried through the
  file-writing stages. See ADR 0005. (#34)
- **Fast exit for empty runs.** When `pipeline_init` finds no dates to process, the
  along-track and orchestrator state machines skip all compute (daily-file → finalizer,
  unification, simple-grids) and go straight to `run_summary`, which emits an empty
  (`expected 0 / produced 0`) summary and notification. (#34)
- **SNS failure notifications.** Pipeline failures are surfaced via SNS with grouped,
  de-duplicated failure detail. See ADR 0003. (#29)
- **Target registry** (`utilities/targets.py` + `targets.yaml`) as the single source of
  truth for build/deploy, deriving packaging kind (container image vs zip) from the
  filesystem and branching the build/deploy scripts on it. See ADR 0004. (#32)
- **AVISO L2P processor** for the high-latitude source. (#27)
- **PR-time CI gate** running unit tests across all along-track modules. (#26)

### Changed
- `pipeline_runtime` base image plus source/discovery/layout refactors (AVISO Phase 1). (#25)
- `failure_handling` reverted to failure-only; its success path is superseded by
  `run_summary`. (#34)

### Fixed
- `set_sg_jobs` no longer crashes with `min() iterable argument is empty` on no-new-files
  runs; an empty manifest now yields an empty `sg_jobs.json`. (#34)
- Deploy scripts no longer block on the AWS CLI v2 pager after each
  `update-function-code` / `update-state-machine` call. (#34)
- Bucket name resolution when running via the scheduler.
- Incorrect daily-file filename pattern.

## Prior releases

Releases before 2.2.0 predate this changelog; see the git tags for their contents:
[v2.1.0], [v2.0.0], [v1.1.0].

[Unreleased]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.1.0...HEAD
[3.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.0.1...v3.1.0
[3.0.1]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v3.0.0...v3.0.1
[3.0.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.4.0...v3.0.0
[2.4.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.3.0...v2.4.0
[2.3.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.2.0...v2.3.0
[2.2.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/compare/v2.1.0...v2.2.0
[v2.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v2.1.0
[v2.0.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v2.0.0
[v1.1.0]: https://github.com/ssh-pipelines/altimetry-processing-pipeline/releases/tag/v1.1.0
