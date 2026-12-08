import json
import logging
import re
from collections import defaultdict
from datetime import date, datetime, timedelta

import boto3
from config.source_config import PipelineInitSourceConfig
from enumeration import build_enumerator
from enumeration.base import GranuleRef

from utilities.pipeline_layout import (
    crossover_filename,
    crossover_prefix,
    daily_file_filename,
    daily_file_prefix,
    jobs_manifest_key,
    published_jobs_manifest_key,
    run_params_key,
)

_s3 = boto3.client("s3")


def plan_jobs(
    source_config: PipelineInitSourceConfig,
    bucket: str,
    start: date,
    end: date,
    force_update: bool,
) -> list[dict]:
    """Build the list of jobs needing processing for a single source over [start, end]."""
    enumerator = build_enumerator(source_config, bucket=bucket)
    granules = enumerator.enumerate(start, end)

    by_date: dict[date, list[GranuleRef]] = defaultdict(list)
    for g in granules:
        by_date[g.date].append(g)

    if force_update:
        existing: dict[date, datetime] = {}
    else:
        existing = scan_existing_p3_mod_times(bucket, source_config, start, end)
        # A staging-only date never gets a P3, so its last product is the p2
        # crossover file; without this it would be replanned on every run.
        if source_config.has_staging_only(start, end):
            xover = scan_existing_xover_p2_mod_times(bucket, source_config, start, end)
            existing = {
                **{d: m for d, m in existing.items() if not source_config.is_staging_only(d)},
                **{d: m for d, m in xover.items() if source_config.is_staging_only(d)},
            }

    jobs: list[dict] = []
    for d in dates_to_plan(start, end, by_date):
        grs = by_date.get(d, [])
        existing_mod = existing.get(d)

        if grs:
            latest_upstream = max(g.mod_time for g in grs)
            if existing_mod is not None and not _is_newer(latest_upstream, existing_mod):
                continue
        elif existing_mod is not None:
            # Interior gap that already has its empty daily file; there is
            # nothing upstream that could supersede it.
            continue

        sorted_grs = sorted(grs, key=lambda g: (g.sort_key, g.uri))
        jobs.append(
            {
                "date": d.isoformat(),
                "source": source_config.source,
                "bucket": bucket,
                "granules": [g.uri for g in sorted_grs],
            }
        )
    return jobs


def dates_to_plan(start: date, end: date, by_date: dict[date, list[GranuleRef]]) -> list[date]:
    """Dates to consider for this run: every day from ``start`` through the last
    date that has upstream granules, plus any granule date outside that span.

    Dates within the span that have no granules are *interior gaps* — upstream
    coverage resumes after them, so their emptiness is a real property of the
    source rather than publication latency. They are planned with an empty
    ``granules`` list, which ``daily_files`` turns into an empty daily file
    (GSFC 6.1 has one such gap, 2019-02-24 through 2019-03-06; see issue #40).

    Dates *after* the last granule are deliberately excluded. Upstream products
    land well behind real time, so a granule-less trailing date usually means
    "not published yet", and writing empty files there would churn the weekly
    grids and ENSO products until the data arrives.

    When nothing at all was enumerated there is no interior to speak of and no
    dates are planned — a run over a window upstream has not reached yet must
    not blanket it with empty files. Backfilling a known gap therefore needs a
    range that extends past the gap, so that real granules bound it.
    """
    if not by_date:
        return []
    span_end = min(end, max(by_date))
    span = {start + timedelta(days=i) for i in range((span_end - start).days + 1)}
    return sorted(span | by_date.keys())


def _is_newer(upstream: datetime, existing: datetime) -> bool:
    """Compare two datetimes that may differ in tzinfo."""
    if upstream.tzinfo is None and existing.tzinfo is not None:
        upstream = upstream.replace(tzinfo=existing.tzinfo)
    elif existing.tzinfo is None and upstream.tzinfo is not None:
        existing = existing.replace(tzinfo=upstream.tzinfo)
    return upstream > existing


_SENTINEL_DATE = date(1900, 1, 1)
_SENTINEL_YYYYMMDD = "19000101"


def scan_existing_p3_mod_times(
    bucket: str,
    source_config: PipelineInitSourceConfig,
    start: date,
    end: date,
) -> dict[date, datetime]:
    """Return mod-times of existing P3 daily files in [start, end]."""
    sample_filename = daily_file_filename(source_config, _SENTINEL_DATE)
    pattern = re.escape(sample_filename).replace(_SENTINEL_YYYYMMDD, r"(\d{8})")
    regex = re.compile(pattern)

    paginator = _s3.get_paginator("list_objects_v2")

    results: dict[date, datetime] = {}
    for year in range(start.year, end.year + 1):
        prefix = daily_file_prefix(source_config.source, year, "p3")
        logging.info(f"Querying S3 for {source_config.source} daily files in {year}")
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                match = regex.search(obj["Key"])
                if not match:
                    continue
                file_date = datetime.strptime(match.group(1), "%Y%m%d").date()
                if start <= file_date <= end:
                    results[file_date] = obj["LastModified"]
    return results


def scan_existing_xover_p2_mod_times(
    bucket: str,
    source_config: PipelineInitSourceConfig,
    start: date,
    end: date,
) -> dict[date, datetime]:
    """Return mod-times of existing p2 crossover files in [start, end]."""
    # Split on the sentinel before escaping: re.escape also escapes the
    # hyphens in an ISO date, so a replace after escaping would match nothing.
    head, tail = crossover_filename(source_config.source, _SENTINEL_DATE).split(
        _SENTINEL_DATE.isoformat()
    )
    regex = re.compile(
        r"(?:^|/)" + re.escape(head) + r"(\d{4}-\d{2}-\d{2})" + re.escape(tail) + "$"
    )

    paginator = _s3.get_paginator("list_objects_v2")

    results: dict[date, datetime] = {}
    for year in range(start.year, end.year + 1):
        prefix = crossover_prefix(source_config.source, year, "p2")
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                match = regex.search(obj["Key"])
                if not match:
                    continue
                file_date = date.fromisoformat(match.group(1))
                if start <= file_date <= end:
                    results[file_date] = obj["LastModified"]
    return results


def write_manifest(
    bucket: str,
    source: str,
    run_id: str,
    jobs: list[dict],
    run_params: dict,
    *,
    published_jobs: list[dict],
) -> str:
    """Write the jobs manifest and a sibling ``run_params.json`` under this
    Source's leg of the run.

    ``run_id`` is minted by ``start_run`` and handed down, not generated here:
    one product-keyed run fans out over several Sources, and each minting its own
    would leave the product tier with no shared identity to join them on.

    The params sidecar records what the window *resolved to* for this Source
    after capping to its date range — which differs per contributor, and is why
    it survives alongside the product-tier sidecar the Run summary reports from.
    It is deliberately separate from ``jobs.json`` to keep the manifest a bare
    list its iterators (Distributed Maps, merge_manifests) already depend on.

    ``published_jobs`` is the subset in the Source's published range, written to
    ``published_jobs.json`` for bad_pass, the finalizer, the publisher and the
    product tier (ADR 0015).
    """
    key = jobs_manifest_key(source, run_id)
    for k, body in ((key, jobs), (published_jobs_manifest_key(source, run_id), published_jobs)):
        _s3.put_object(
            Bucket=bucket,
            Key=k,
            Body=json.dumps(body),
            ContentType="application/json",
        )
        logging.info(f"Wrote manifest to s3://{bucket}/{k}")

    params_key = run_params_key(source, run_id)
    _s3.put_object(
        Bucket=bucket,
        Key=params_key,
        Body=json.dumps({"source": source, "run_id": run_id, **run_params}),
        ContentType="application/json",
    )
    logging.info(f"Wrote run params to s3://{bucket}/{params_key}")
    return key


def daily_file_end_date() -> date:
    """Return the date of the most recent Monday for which a full 10-day window is available."""
    today = datetime.today().date()
    latest_simple_grid_date = today - timedelta(days=today.weekday())
    while latest_simple_grid_date + timedelta(days=4) >= today:
        latest_simple_grid_date -= timedelta(weeks=1)
    return latest_simple_grid_date + timedelta(days=4)
