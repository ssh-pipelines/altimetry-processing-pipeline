# Daily Files

Generates level-1 (P1) along-track daily files from satellite altimeter data. For each processing date and source, downloads the granules `pipeline_init` discovered, ingests and harmonizes the raw data, applies quality flagging, MSS correction, smoothing, and basin mapping, then uploads the resulting NetCDF to S3.

Runs as an AWS Lambda (see `Dockerfile`), invoked by a Step Function with a JSON event.

## How it works

For each processing date, the Lambda:

1. **Validates the source** against `utilities/sources/{source}.yaml` and `SOURCE_REGISTRY`.
2. **Downloads** the granules named in the event — from PODAAC's S3 bucket for CMR sources, the AVISO HTTP endpoint for THREDDS sources, or the source S3 bucket directly for `s3_bucket` sources. Granule *discovery* happens in `pipeline_init`; this stage consumes the URIs it is handed.
3. **Ingests** raw files into a normalized `IngestedData` structure (source-specific: extracts SSHA, lat/lon, time, cycle, pass, DAC, and any source-specific fields). For S6/S6B sources, an **orbit swap** is applied per pass file: a precise orbit file (POE for NTC granules, MOE for STC granules) is downloaded from JPL, interpolated to each 1 Hz time, and converted to geodetic height; the difference from the product's altitude is added to `ku/ssha_nr` (`ingestion/orbit_swap.py`, a numpy port of JPL's `interpPosGoaToNetCDFtimes.c`, [ADR 0012](../../../docs/adr/0012-orbit-swap-in-numpy.md)). If the orbit file cannot be fetched or the swap fails (orbit file does not cover the pass, wrong output length, any exception), the ingester raises `OrbitSwapError` and the job fails, so a daily file never mixes swapped and unswapped passes. A date whose POE or MOE JPL has not yet published fails until it is. The orbit download retries connection errors, read timeouts, and 429/5xx up to four times with exponential backoff and jitter (2, 4, 8 s), and re-fetches a truncated or corrupt gzip up to twice; a 404 is not retried. Orbit files are cached in `/tmp/` by date and type so multiple passes on the same day share a single download.
4. **Processes** the ingested data into a daily file dataset:
   - Maps observations to geographic basins using basin shapefiles
   - Creates `nasa_flag` from source-specific quality flags and a rolling median filter
   - Subsets data to the target date and drops duplicate times
   - Normalizes the MSS reference to DTU21 — `reference` sources swap via a precomputed difference grid, `high_latitude` sources interpolate a bundled DTU21 grid at each granule's lon/lat ([ADR 0002](../../../docs/adr/0002-aviso-l2p-mss-handling.md))
   - Flags land/lake basins in `nasa_flag`
   - Computes `ssha_smoothed` using a 19-point Gaussian-like along-track filter, with `sigma` from the `daily_files:` config and taps `common.ground_speed × common.sample_period` km apart. Omitted samples (land crossings) are counted from each gap's length in local sample periods and filled with NaN slots, capped at 9, so the window spans 19 sample periods at any sampling rate ([ADR 0011](../../../docs/adr/0011-count-based-smoother-gap-fill.md))
   - Sets variable and global CF-compliant metadata — the shared attrs from `get_base_global_attrs`, the product's own identity (`title`, `summary`, `id`, `processing_level`, `product_short_name`, `product_version`) from `utilities/products.yaml`, and the per-source `source` / `source_url` / `references` from the source's collection metadata
5. **Validates** the output dataset against a schema (required global attributes, variables, and per-variable attributes).
6. **Appends a `processing_history` step** (generation step 1, recording the source files / granule count) before uploading — the first entry in the in-file provenance trail that OER and the finalizer extend (see [`utilities/provenance.py`](../../../utilities/provenance.py) and ADR 0005).
7. **Uploads** the P1 daily file to S3 and removes the local temp copy.

If no granules are found for a date, an empty template NetCDF with appropriate metadata is uploaded instead.

## Architecture

The code uses a plugin-style registry pattern. Each source is defined as a `SourcePipeline` — a bundle of three interchangeable components:

| Component      | Base class   | GSFC implementation                   | S6/S6B implementation                                       | S3 bucket / S3B                                 |
| -------------- | ------------ | ------------------------------------- | ----------------------------------------------------------- | ----------------------------------------------- |
| **Downloader** | `Downloader` | `S3Downloader`                        | `S3Downloader`                                              | `S3Downloader` (IAM) / `HttpDownloader` (AVISO) |
| **Ingestor**   | `Ingestor`   | `GSFCIngestor` (pass LUT, NOIB DAC)   | `S6Ingestor` (grouped NetCDF + orbit swap)                  | Source-specific                                 |
| **Processor**  | `DailyFile`  | `GSFCDailyFile` (GSFC flag splitting) | `S6DailyFile` (S6 flag logic, MSS correction)               | Source-specific                                 |

Granule discovery happens upstream in `pipeline_init`, which writes a manifest of granule URIs per date. The `SOURCE_REGISTRY` in `daily_file_job.py` maps source names to their `SourcePipeline`. To add a new satellite source, implement the three components and add a registry entry.

`HttpDownloader`'s AVISO session builder is shared rather than stage-local — `build_aviso_session` in `utilities/aviso_auth.py`, passed through the registry entry's `session_fn`.

Processing runs in two phases:

1. **Acquire** — download URIs from the manifest, ingest into normalized `IngestedData`
2. **Process** — run the source-specific `DailyFile` subclass to produce the output dataset

## Lambda input

The Lambda receives one item from the jobs manifest per invocation:

```json
{
  "bucket": "my-bucket",
  "date": "2025-01-15",
  "source": "S6",
  "granules": ["s3://podaac-ops-cumulus-protected/.../S6A_..._F09.nc"]
}
```

All four fields are required. Available sources are those with a `daily_files:` section in `utilities/sources/{source}.yaml` **and** an entry in `SOURCE_REGISTRY`. The `granules` list is produced by `pipeline_init` and consumed verbatim — no upstream discovery happens here.

## Lambda output

```json
{
  "status": "success",
  "data": {
    "bucket": "my-bucket",
    "date": "2025-01-15",
    "source": "S6"
  }
}
```

## S3 paths

| Path                                                                    | Description                                                 |
| ----------------------------------------------------------------------- | ----------------------------------------------------------- |
| `daily_files/p1/{source}/{year}/{source}_alt_ref_at_v1_1_{YYYYMMDD}.nc` | Output P1 daily file, `reference` product type (write)       |
| `daily_files/p1/{source}/{year}/{source}_alt_hilat_at_v1_1_{YYYYMMDD}.nc` | Output P1 daily file, `high_latitude` product type (write) |
| `aux_files/GSFC_NOIB/Merged_..._Cycle_{NNNN}.V5_2.nc`                   | GSFC NOIB cycle files for DAC computation (read, GSFC only) |

Both come from `utilities.pipeline_layout`; the filename family follows the source's `product_type`.

`daily_files/` is **internal staging** — per-source working state, reproducible
from upstream. The released artifact is the `publisher`'s copy of the P3 under
`products/{published product}/along_track/`, which carries a different filename
precisely so the two are never confused
([ADR 0008](../../../docs/adr/0008-published-products-prefix.md)).

## Source configuration

One file per source, `utilities/sources/{source}.yaml`, holding a `common:` block plus one section per stage. `get_source_config` merges `common` with the `daily_files:` section into a `SourceConfig`.

The `daily_files:` section — this stage's own fields:

| Field                     | Description                                                                                                                                                                                                                                                                    |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `source_mss`              | _(`reference` product type only, required)_ Source mean sea surface (e.g. DTU15, DTU18)                                                                                                                                                                                        |
| `target_mss`              | _(`reference` only, required)_ Target mean sea surface (DTU21)                                                                                                                                                                                                                 |
| `mss_diff_file`           | _(`reference` only, required)_ MSS difference grid filename                                                                                                                                                                                                                    |
| `smoothing`               | Filter parameter: `sigma` (km). The along-track speed and sample period are **not** set here — they come from `common.ground_speed` (which the OER stage shares) and `common.sample_period`.                                                                                  |
| `bad_points`              | _(optional)_ Map of ISO date strings to lists of `{time: <ISO datetime>}` entries. Any observation whose timestamp matches a listed time (at second precision) will have `nasa_flag` forced to 1, regardless of other quality criteria. Supported for GSFC and S6/S6B sources. |

`SourceConfig.__post_init__` enforces the MSS fields by product type: a `reference` source **must** set all three, and a `high_latitude` source **must not** set any of them — high-latitude processors interpolate DTU21 directly from a bundled grid instead of swapping via a diff file ([ADR 0002](../../../docs/adr/0002-aviso-l2p-mss-handling.md)).

Relevant `common:` fields (shared with other stages): `product_type`, `discovery_type`, `ground_speed`, `sample_period` (seconds between along-track samples, default `1.0`; sets the smoothing filter's tap spacing and which steps count as regular when counting omitted samples), `collections`, and — for `s3_bucket` discovery — `source_bucket`, `source_prefix_pattern`, `source_filename_pattern`, `cycle_index_key`.

Output prefixes and filenames are **not** configured per source. They are derived from `utilities.pipeline_layout` and `utilities/products.yaml`, which own the version, filename template, and in-file identity metadata per product family. Empty-file templates are built in code (`processing/empty_template.py`), not read from config.

A source's `product_type` therefore decides which identity its files carry: a `reference` source writes the `along_track_reference` product's title, DOI, and short name; a `high_latitude` source writes `along_track_high_latitude`'s. The high-latitude values are placeholders — `id: "TBD"` marks that product as not yet deliverable to PO.DAAC.

Current sources (those with a `daily_files:` section):

| Source | Product type   | Collections                                                                      | MSS handling        |
| ------ | -------------- | -------------------------------------------------------------------------------- | ------------------- |
| GSFC   | reference      | `MERGED_TP_J1_OSTM_OST_CYCLES_V61`                                               | DTU15 → DTU21 (diff file) |
| S6     | reference      | `JASON_CS_S6A_L2_ALT_LR_RED_OST_NTC_G01`, `..._NTC_G01_UNVALIDATED`, `..._STC_F` | DTU18 → DTU21 (diff file) |
| S6B    | reference      | `JASON_CS_S6B_L2_ALT_LR_RED_OST_STC_G`                                           | DTU18 → DTU21 (diff file) |
| S3B    | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-s3b-1hz` (THREDDS)                        | DTU21 interpolated  |
| ERS1   | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-e1` (THREDDS)                             | DTU21 interpolated  |
| C2     | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-c2` (THREDDS)                             | DTU21 interpolated  |
| ENVI   | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-en` (THREDDS)                             | DTU21 interpolated  |
| AL     | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-al` (THREDDS)                             | DTU21 interpolated  |
| ERS2   | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-e2` (THREDDS)                             | DTU21 interpolated  |
| S3A    | high_latitude  | `dataset-l2p-uncross-calibrated-ntc-sla-s3a-1hz` (THREDDS)                        | DTU21 interpolated  |
| EXAMPLE_S3 | reference  | — (template, not a real source)                                                  | DTU15 → DTU21 (diff file) |

To add a new source, create `utilities/sources/{source}.yaml` with a `common` block and a `daily_files:` section, implement the required components (downloader, ingestor, processor), and register them in `SOURCE_REGISTRY` (`daily_files/daily_file_job.py`).

## Step Function

Defined in `state_machines/daily_file.asl.json`. First invokes a PODAAC credentials update Lambda, then uses a Distributed Map (max concurrency 500) that reads dates from a jobs manifest in S3 and invokes the `daily_files` Lambda for each date. Results are written to `pipeline_runs/results/daily_file/` in S3.

When a job fails on a connection error or timeout (`requests` `ConnectionError` or `Timeout`) the handler raises `UpstreamUnavailable`, a `PipelineError` subclass, and the Map retries the item twice, 60 s then 120 s apart with full jitter. The `requests` adapter has already retried inside the invocation by then, but all of those attempts ran in one container, and a warm container can lose its route to AVISO for minutes. A Map retry is a new invocation with its own timeout and can land on another container. Every other failure, including an HTTP status error, is a plain `PipelineError` and is not retried.

## Running tests

From the repo root (after `uv sync --extra dev`):

```bash
./scripts/test.sh daily_files
```

## Dependencies

Key libraries (see the `daily_files` and `pipeline_runtime` extras in the root `pyproject.toml`):

- `xarray` / `netCDF4` / `h5netcdf` / `h5py` — reading and writing NetCDFs
- `numpy` / `pandas` / `scipy` — numerical computation
- `geopandas` / `shapely` / `pyproj` — basin polygon mapping
- `python-cmr` — CMR granule queries
- `boto3` / `s3fs` — AWS S3 access
- `pyyaml` — source config loading
