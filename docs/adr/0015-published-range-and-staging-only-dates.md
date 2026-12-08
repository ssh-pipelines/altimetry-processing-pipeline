# ADR 0015: Published range and staging-only dates

- **Status**: Accepted
- **Date**: 2026-12-08

## Context

The self-crossover pipeline for a reference Source reads only that Source's own staged
daily files. GSFC and S6 are separate Sources, so near the handoff between them each
side's crossover and OER windows are cut short:

- The crossover file for day D pairs tracks from D through D + 12 days (`window_size` 10
  plus `window_padding` 2).
- OER for day D reads crossover files from D − 11 through D + 1.

GSFC's upstream V6.1 record ends 2025-12-31. With the handoff at 2026-01-01, GSFC's last
days had no forward crossover partners, and S6's first days had no backward crossover
files. Up to 48% of self crossovers were lost on 2025-12-31 and 2026-01-01.

Pairing GSFC tracks with S6 tracks in the self path is not an option. They are separate
Sources with disjoint cycle numbering, and a self crossover is a single-mission fit by
definition.

Science asked for the handoff to move earlier, so that every published day on either
side has a full single-Source crossover and OER window. GSFC can't run past its upstream
cap, so the published handoff must move back. S6 must then be processed for about 11 days
before the date it starts publishing.

Before this change, `start_date`/`end_date` was the only range a Source had. Several
places read it as the published range:

- The registry test requires enabled reference Sources to have disjoint ranges.
- `merge_manifests` fails a date claimed by two contributors.
- Every stage in the source tier, including the finalizer and the publisher, reads the
  same `jobs.json`.

Widening S6's `start_date` alone would have tripped both guards, and it would have
published S6 data on dates GSFC already publishes.

## Decision

A Source may declare a **published range** (`published_start`, `published_end`) inside
its processing range (`start_date`/`end_date`). The published range defaults to the
processing range. A date in the processing range but outside the published range is a
**staging-only date**: it runs daily_file, xover p1, OER and xover p2, and it is never
finalized or published.

`pipeline_init` writes two manifests:

- `jobs.json` holds every planned date.
- `published_jobs.json` holds the planned dates that fall in the published range.

daily_file, xover and OER read `jobs.json`. bad_pass, the finalizer, the along-track
publisher, `merge_manifests` and the Run summary's along-track reconciliation read
`published_jobs.json`. `at_pipeline` stops after xover p2 when the published manifest is
empty.

The finalizer refuses a staging-only date. A staging-only date never gets a P3, so to
decide whether such a date is up to date, `pipeline_init` checks its p2 crossover file
instead of a P3. The registry disjointness test compares published ranges.

The new ranges:

| Source | Processing range | Published range |
|---|---|---|
| GSFC | 1992-10-25 → 2025-12-31 | 1992-10-25 → 2025-12-20 |
| S6 | 2025-12-10 → | 2025-12-21 → |

## Rejected options

- **Shift `start_date`/`end_date` only.** The processing ranges would overlap, so both
  contested-date guards fail. Without a second manifest, the staging-only S6 dates would
  also be finalized and published.
- **A per-item `internal` flag in `jobs.json`.** Every downstream Map would need a Choice
  state, or each Lambda would have to learn the flag. The publisher's ItemSelector
  already drops extra fields, and the Run summary would still count those dates as
  missing P3s. A sibling manifest is the existing pattern: `set_sg_jobs` already writes
  `sg_jobs.json` this way.
- **Mix GSFC and S6 in the self path.** See Context.

## Consequences

The NASA-SSH along-track files for 2025-12-21 through 2025-12-31 are now S6 rather than
GSFC. They need to be redelivered to PO.DAAC, and the gridded and ENSO products over
that window need regenerating. The GSFC P3 files left in staging for those dates are
harmless, because `pipeline_init` judges them by their p2 crossover files.

The reference crossovers for the high-latitude Sources read `products/`. The handoff
inside the reference line therefore moves to 2025-12-21. Brackets still span it
([ADR 0014](0014-reference-brackets-span-contributors.md)), and the high-latitude rerun
window widens to about 2025-12-10 through 2026-01-10.

The S6 → S6B handoff will reuse the same fields.

Moving the handoff day, or S6's processing start, means editing the two YAMLs and
rerunning both Sources with `force_update` over the affected days.
