# Crossover Processing

Computes satellite altimetry self-crossovers from daily files. For a given processing date and satellite source, the module finds points where ascending and descending ground tracks intersect within a configurable time window, then interpolates SSH (sea surface height) and time at each crossover location.

Runs as an AWS Lambda (see `Dockerfile`), invoked by a Step Function with a JSON event.

## Lambda input

The Lambda receives one item from the jobs manifest per invocation, with `df_version` merged in by the Step Function:

```json
{
  "bucket": "my-bucket",
  "date": "2025-01-01",
  "source": "S6",
  "df_version": "p1"
}
```

| Parameter    | Example      | Description                          |
|--------------|--------------|--------------------------------------|
| `date`       | `2025-01-01` | Processing day (ISO 8601)            |
| `source`     | `S6`         | Satellite source (`GSFC`, `S6`, `S6B`, `S3B`, `ERS1`, `C2`, `AL`, `ENVI`, `ERS2`, `S3A`) |
| `df_version` | `p1`         | Daily file generation step (`p1`, `p2`) |
| `bucket`     | `my-bucket`  | S3 bucket for input/output           |

All four fields are required. Available sources are those with an `xover:` section in `utilities/sources/{source}.yaml`.

## Lambda output

```json
{
  "status": "success",
  "data": {
    "bucket": "my-bucket",
    "date": "2025-01-01",
    "source": "S6",
    "df_version": "p1"
  }
}
```

## S3 paths

| Path | Description |
|------|-------------|
| `daily_files/{df_version}/{source}/{year}/{prefix}_{YYYYMMDD}.nc` | Input daily files (read) |
| `crossovers/{df_version}/{source}/{year}/xovers_{source}-{YYYY-MM-DD}.nc` | Output crossover file (write) |

Filename prefix is determined by the global source registry (`utilities/source_profile.py`).

## How it works

`CrossoverProcessor` owns the run; the source's `crossover_type` selects a
**`CrossoverSpec`** (`SelfSpec` or `ReferenceSpec` from the `SPECS` registry) that plugs
in the type-specific load / search / to_dataset steps. Everything else is shared:

1. **`spec.load()`** — `stream_files()` globs S3 for daily files in the window, then
   `load_track_window()` concatenates them, drops NaN SSH rows, and builds arrays for
   time, lon, lat, SSH and track IDs (`cycle * 10000 + pass`) plus a per-track index.
   - `SelfSpec` loads **one** window: day through day + `window_size` + `window_padding`.
   - `ReferenceSpec` loads **two**: the high-lat source's own staged daily files over
     `[D-1, D+1]` (neighbor days so passes straddling midnight reassemble) via
     `stream_files()`, and the **published** reference along-track product over a window
     *centered* on the day via `stream_published_files()`. The reference side is read from
     `products/` regardless of the high-lat `df_version` — a published along-track file is
     finalized by definition ([ADR 0006](../../../docs/adr/0006-reference-crossovers-against-nasa-ssh-p3.md)).
2. **`spec.search()`** — For each track starting on the processing day, finds candidate
   crossing tracks and calls `xover_ssh()` per pair. `find_self_crossovers()` pairs a
   source against itself (different cycle, opposite pass direction, within one orbital
   cycle); `find_reference_crossovers()` pairs the high-lat window against the reference
   window and interpolates the reference SSH *in time* to the high-lat crossover time,
   through the nearest before/after crossings of the same reference pass number. The
   bracket may span contributing missions: GSFC and S6 share pass numbers and ground
   tracks but not cycle numbers ([ADR 0014](../../../docs/adr/0014-reference-brackets-span-contributors.md)).
3. **`xover_ssh()`** — Geometric crossover detection between two ground tracks. Finds
   where latitude-interpolated tracks cross, interpolates SSH and time at the
   intersection, and rejects crossovers where the nearest real data point is beyond a
   distance cutoff (default 30 km).
4. **`pack_records()` / `filter_and_sort()`** — Packs the typed records columnwise, then
   filters to the processing day and sorts by time. `ReferenceSpec` sets
   `two_sided_filter`, so the filter also drops `time1 < day` (its window opens *before*
   the day; the self window does not).
5. **`spec.to_dataset()` → save/upload** — Builds the type-specific `xr.Dataset` and
   writes the NetCDF. The two types carry different schemas, distinguished by a
   `crossover_type` global attribute.

## Source configuration

Orbital parameters live in the `xover:` section of `utilities/sources/{source}.yaml`:

| Parameter        | Description                                            |
|------------------|--------------------------------------------------------|
| `crossover_type` | `self` or `reference` — selects the spec (see above)   |
| `cycle_length`   | Orbital repeat period in days (used as max time diff). Required but not read on the `reference` path |
| `window_size`    | Days of data to load. Forward-looking for `self`; reinterpreted as a **centered ±** window for `reference` |
| `window_padding` | Extra days to pad the window                           |
| `max_pass_number`| Maximum pass number for the satellite                  |
| `reference_product` | *(`reference` only)* The **published product** to cross against. Defaults to `NASA-SSH`, which is the only published along-track line today |

`crossover_type` follows from the source's `product_type`: a `reference` product type
uses `self` crossovers, a `high_latitude` source uses `reference` crossovers.

`reference_product` names a published product, not a **Source** — the reference record
is composed from several missions and has no staging representation of its own, so
`products/` is the only place it exists. There is no version to pick, which is why the
former `reference_version` field is gone: one published along-track line per identity,
always finalized. The default means adding a high-latitude source needs no reference
wiring; `__post_init__` still rejects a blank value when the type is `reference`.

Current sources:

| Source | Crossover type | Cycle Length | Window Size | Window Padding |
|--------|----------------|-------------|-------------|----------------|
| GSFC   | `self`         | 9.9156 days | 10 days (forward) | 2 days   |
| S6     | `self`         | 9.9156 days | 10 days (forward) | 2 days   |
| S6B    | `self`         | 9.9156 days | 10 days (forward) | 2 days   |
| S3B    | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| ERS1   | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| C2     | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| ENVI   | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| AL     | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| ERS2   | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |
| S3A    | `reference`    | 9.9156 days | 12 days (±)       | 2 days   |

To add a new satellite, add an `xover:` section to its `utilities/sources/{source}.yaml`.
No code changes required for either existing `crossover_type` — the stage is
source-agnostic.

## Step Function

Defined in `state_machines/xover.asl.json`. Uses a Distributed Map (max concurrency 500) that reads dates from a jobs manifest in S3, merges `df_version` from the parent input into each item, and invokes the `xover` Lambda for each date. Results are written to `pipeline_runs/results/xover/` in S3.

The xover state machine is invoked twice in the along-track pipeline — once with `df_version=p1` (before OER) and once with `df_version=p2` (after OER).

## Development

```bash
# From the repo root: create the dev environment (installs every stage's deps
# plus the shared utilities package).
uv sync --extra dev

# Run this stage's tests (25 total: 13 consistency, 3 empty-input, 3 all-NaN-input, 6 config)
./scripts/test.sh xover
```

### Test data

Sample input/output files in `tests/sample_data/` are gzip-compressed to reduce repo size. The test suite automatically decompresses them to a temp directory at runtime. Input granules contain only the variables used by the processing code (`time`, `latitude`, `longitude`, `ssha_smoothed`, `cycle`, `pass`).

### Consistency tests

`ConsistencyTestCase` processes the 12 sample daily files and compares every output field against a known-good reference file. This ensures refactoring doesn't change results. Tolerances:
- SSH, lon, lat: `1e-10` absolute
- Time: `200ns` (accounts for float64 interpolation rounding)

## Dependencies

Key libraries (see the `xover` and `pipeline_runtime` extras in the root `pyproject.toml`):

- `numpy` / `pandas` — numerical computation and data manipulation
- `xarray` / `netCDF4` / `h5netcdf` / `h5py` — reading and writing NetCDFs
- `boto3` / `s3fs` — AWS S3 access
- `dask` — parallel array support (xarray backend)
- `pyyaml` — source config loading
