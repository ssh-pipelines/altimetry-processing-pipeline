# Finalizer

Produces level-3 (P3) daily files from level-2 (P2) inputs. Applies a source-specific absolute offset to `ssha` and `ssha_smoothed`, flags bad passes using crossover-derived thresholds, sets metadata attributes, and uploads the finalized NetCDF to S3.

Runs as an AWS Lambda (see `Dockerfile`), invoked by a Step Function with a JSON event. The logic lives in the `Finalizer` class (`finalization/finalizer.py`).

## How it works

For each processing date, the Lambda:

1. **Validates the source** against its `utilities/sources/{source}.yaml` profile and checks the processing date falls within the source's configured date range.
2. **Loads bad passes** from `s3://{bucket}/bad_passes/{source}/{date}.json` (optional; returns an empty DataFrame if absent).
3. **Downloads the P2 daily file** from `s3://{bucket}/daily_files/p2/{source}/{year}/`.
4. **Writes pass-flag metadata** — `pass_flag_mean_num`, `pass_flag_rms_num`, `pass_flag_mean_threshold`, `pass_flag_rms_threshold` from the source config, plus `pass_flag_notes`, whose wording follows the source's **crossover type**: a `reference` source's passes are flagged against its own self crossovers, a `high_latitude` source's against the published NASA-SSH reference along-track product. The thresholds and the `flagged_passes` carrier are described identically for both.
5. **Applies bad-pass flags** — matches each bad pass as a (cycle, pass) pair, NaNs `ssha_smoothed` at those points, sets `nasa_flag = 1` there so a user can apply it to `ssha`, and records flagged passes in the `flagged_passes` attribute. Only the bad-pass points are removed from `ssha_smoothed`: P1's `nasa_flag` was already applied to the smoother's input, and the smoother's gap-filled values at those points are kept.
6. **Handles the absolute offset** — if the source offset is non-zero, removes any previously applied offset (via `absolute_offset_applied` attribute) and adds the configured one to both `ssha` and `ssha_smoothed`.
7. **Applies the intermission-bias correction** — for `high_latitude` sources, subtracts `common.intermission_bias` from `ssha`/`ssha_smoothed` to tie the absolute level onto the reference datum (OER left this in place, fitting only orbit error). Idempotent via the `intermission_bias_applied` attribute (previous value added back before the new one is subtracted). Kept as a separate lever from `offset` — the two are distinct quantities with distinct provenance. No-op for reference sources (`intermission_bias` defaults to `0.0`).
8. **Sets global attributes** — `product_generation_step = "3"`, `history`, `granule_id`, `absolute_offset_applied`, `intermission_bias_applied`, and sorts all global attributes alphabetically (case-insensitive).
9. **Appends a `processing_history` step** (generation step 3) recording the bad-pass/offset/intermission-bias application — see [`utilities/provenance.py`](../../../utilities/provenance.py) and ADR 0005.
10. **Uploads** the finalized P3 file to S3 and removes the local temp copy.

As a **deliverable stage** the handler returns a **Job outcome** (`utilities.job_outcome.JobOutcome`) declaring the P3 key it wrote — the success-side analog of the structured failure entry (ADR 0005). The Distributed Map's `ResultWriter` persists it to `SUCCEEDED_n.json`, and the `run_summary` Lambda reconciles it against the jobs manifest. The outcome's `metadata` carries the file's `processing_history`, a `provenance_complete` flag, the source's `product_type`, and the `published_product` this P3 feeds. The last is provenance only — it replaces the former `unify` flag, which used to gate the stage after it; publication is now derived and unconditional ([ADR 0009](../../../docs/adr/0009-publisher-stage-and-enabled.md)). An upload failure now **raises** (previously returned silently) so the failure path records it.

A date with no P2 returns a `skipped` outcome with `skip_reason: "upstream stage produced no input"` instead of failing. The `daily_file` Map tolerates failed dates (an S6 orbit swap that cannot run, for one), so the finalizer is handed dates that have no P2. `run_summary` replaces the skip reason with the `daily_file` error for that date. Before, the missing file was logged and the stage then crashed on an unbound local, failing the whole run with an error that named the finalizer.

## Lambda input

The Lambda receives one item from the jobs manifest per invocation:

```json
{
  "bucket": "my-bucket",
  "date": "2025-01-15",
  "source": "S6"
}
```

All three fields are required. Available sources are those whose `utilities/sources/{source}.yaml` profile declares a `finalizer:` section (see `get_available_sources`).

## Lambda output

A **Job outcome** (`JobOutcome.to_dict()`):

```json
{
  "schema_version": 1,
  "stage": "finalizer",
  "status": "success",
  "date": "2025-01-15",
  "source": "S6",
  "outputs": [
    {"key": "daily_files/p3/S6/2025/S6_alt_ref_at_v1_1_20250115.nc", "kind": "daily_file_p3"}
  ],
  "metadata": {
    "processing_history": [ ... ],
    "provenance_complete": true,
    "product_type": "reference",
    "published_product": "NASA-SSH"
  }
}
```

## S3 paths

| Path | Description |
|------|-------------|
| `daily_files/p2/{source}/{year}/{prefix}_{YYYYMMDD}.nc` | Input P2 daily file (read) |
| `bad_passes/{source}/{date}.json` | Bad-pass list from upstream stage (read, optional) |
| `daily_files/p3/{source}/{year}/{prefix}_{YYYYMMDD}.nc` | Output P3 daily file (write) |

Filename prefix is determined by the global source registry (`utilities/source_profile.py`): `{source}_alt_ref_at_v1_1` for reference products, `{source}_alt_hilat_at_v1_1` for high-latitude products.

## Source configuration

Each source is configured in a single profile at `utilities/sources/{source}.yaml`, split into two levels within that file:

**`common` block** — source-identity fields inherited by every stage (`utilities/source_profile.py`): `product_type`, `enabled`, `start_date`, `end_date`, `published_start`, `published_end`, `intermission_bias`, etc. A date outside the published range but inside the processing range is staging-only and raises: it must never produce a P3 ([ADR 0015](../../../docs/adr/0015-published-range-and-staging-only-dates.md)).

**`finalizer:` section** — finalizer-specific fields, merged over `common` by `finalization/config/source_config.py`:

| Field       | Description                                              |
|-------------|----------------------------------------------------------|
| `offset`    | Absolute offset applied to `ssha`/`ssha_smoothed` (m); manual datum tie |
| `pass_flag` | Thresholds: `mean_num`, `rms_num`, `mean_threshold`, `rms_threshold` |
| `intermission_bias` | Inherited from `common`. Measured `median(ssh1 − ssh2)` (high_lat − reference); **subtracted** from `ssha`/`ssha_smoothed` for `high_latitude` sources. Defaults to `0.0` (no-op for reference sources) |

Current sources:

| Source | Product Type   | Offset  | Intermission Bias | Start Date | End Date   |
|--------|----------------|---------|-------------------|------------|------------|
| GSFC   | reference      | 0.0     | 0.0               | 1992-10-25 | 2024-01-20 |
| S6     | reference      | 0.0313  | 0.0               | 2024-01-21 |            |
| S6B    | reference      | 0.0     | 0.0               | 2025-11-26 |            |
| S3B    | high_latitude  | 0.0     | 0.0209            | 2018-11-24 | 2026-04-10 |
| ERS1   | high_latitude  | 0.0     | 0.0177            | 1992-10-25 | 1996-06-01 |
| C2     | high_latitude  | 0.0     | 0.0199            | 2010-07-16 | 2026-07-12 |
| ENVI   | high_latitude  | 0.0     | 0.0238            | 2002-05-14 | 2012-04-08 |
| AL     | high_latitude  | 0.0     | 0.0153            | 2013-03-14 | 2026-10-05 |
| ERS2   | high_latitude  | 0.0     | 0.0200            | 1995-05-15 | 2003-06-22 |
| S3A    | high_latitude  | 0.0     | 0.0210            | 2016-06-28 | 2026-07-18 |

To add a new source, create/extend its `utilities/sources/{source}.yaml` profile with a `common` block and a `finalizer:` section. No code changes required.

## Step Function

Defined in `state_machines/finalizer.asl.json`. Uses a Distributed Map (max concurrency 500) that reads dates from a jobs manifest in S3 and invokes the `finalizer` Lambda for each date. The Map's invoke task unwraps the Lambda result (`Output: {% $states.result.Payload %}`) so the **Job outcome** — not the raw Lambda envelope — is what the `ResultWriter` persists under `pipeline_runs/{source}/{run_id}/results/finalizer/` for `run_summary` to read.

## Running tests

From the repo root (after `uv sync --extra dev`):

```bash
./scripts/test.sh finalizer
```

### Test coverage

| Test class                | What it tests                                                    |
|---------------------------|------------------------------------------------------------------|
| `TestSourceConfig`        | YAML loading, GSFC/S6 config values, invalid source, available sources |
| `TestSourceParam`         | Source stored from event param, invalid source raises, date validation warns |
| `TestLoadBadPasses`       | Missing file returns empty DF, empty list, column rename, S3 key format |
| `TestGetDailyFile`        | Download when exists, raises when not found                      |
| `TestApplyBadPass`        | Flag matching cycle/pass, `flagged_passes` attr, `ssha_smoothed` NaN, no-match |
| `TestApplyBadPassWithP1Flags` | With P1 flags present: `nasa_flag` is P1 flag or bad pass, `ssha` untouched, only bad-pass points NaN'd in `ssha_smoothed` |
| `TestApplyBadPassMatchesPairs` | Bad passes in two cycles flag only the listed (cycle, pass) pairs; a fill-valued cycle matches none |
| `TestProcessGSFC`         | Per-source upload path, offset is zero                           |
| `TestProcessS6`           | Offset applied, previous offset removed before applying          |
| `TestProcessS3B`          | Intermission bias subtracted, previous bias removed, offset/bias independent |
| `TestProcessAttributes`   | `product_generation_step`, `history`, `granule_id`, pass-flag attrs (including the per-crossover-type `pass_flag_notes`), attribute sort |
| `TestProcessWithBadPasses`| Bad passes applied during `process()`                            |
| `TestProcessS6B`          | Per-source upload path, granule ID uses source name              |
| `TestMissingP2`           | A missing P2 raises `MissingDailyFile` and the handler returns a `skipped` outcome; other errors still fail the item |

## Dependencies

Key libraries (see the `finalizer` and `pipeline_runtime` extras in the root `pyproject.toml`):

- `netCDF4` / `h5netcdf` / `h5py` — reading and writing daily file NetCDFs
- `numpy` / `pandas` — numerical computation and bad-pass DataFrames
- `boto3` / `s3fs` — AWS S3 access
- `pyyaml` — source config loading
