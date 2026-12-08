# ADR 0014: Reference-crossover brackets span contributing missions

- **Status**: Accepted
- **Date**: 2026-12-08
- **Supersedes**: decision 8 of the reference-crossover design (2026-07-16), implemented
  under [ADR 0006](0006-reference-crossovers-against-nasa-ssh-p3.md)

## Context

A reference crossover time-interpolates the NASA-SSH ssha to the high-latitude
crossover time, between the latest crossing of a reference pass before it and the
earliest one after. Crossings are grouped by reference pass number, which assumes a pass
number is one ground track in every cycle.

Decision 8 assumed GSFC and S6 do not share numbering, so a window straddling the
2026-01-01 handoff could pair two observations that are not co-located. It split each
pass-number group wherever the cycle number jumped by more than the window span, and
bracketed only within a group.

The premise holds for cycle numbers and fails for pass numbers. GSFC is built on S6
data by then but keeps its own cycle sequence (last cycle 1226, first S6 cycle 189).
Pass numbers and ground tracks are shared: across 231 passes, the last GSFC and first
S6 occurrence of a pass lie a median 1.1 km apart (p95 2.3 km), 9.916 days apart, which
is one repeat. The split therefore dropped every bracket spanning the handoff.

Every high-latitude Source had 0 reference crossovers on 2025-12-31 and 2026-01-01, and
fewer on the days around them, from 2025-12-24 to 2026-01-09. The reference OER had no
crossovers to fit on those two days.

The published reference line is aligned across contributors upstream (the S6 offset is
applied to GSFC), and the intent is that a reference crossover does not depend on which
mission underlies a NASA-SSH observation.

## Decision

Remove the origin split. Each reference pass number yields one tightest before/after
bracket regardless of the cycle numbers involved. `xover.cycle_length` is no longer read
on the reference path; it stays in the high-latitude configs because the schema
requires it.

On local C2 data for 2025-12-30 through 2026-01-02, the search now returns 1,128-1,181
crossovers per day, all bracketed one repeat apart. The before/after ssha difference
has a median of 4.0 cm for brackets spanning the handoff and 4.4-5.3 cm within one
mission, so the handoff introduces no step.

## Considered options

- **Keep a guard, keyed on co-location instead of cycle number** — reject a bracket
  whose two crossings with the high-latitude pass are more than a few km apart. That
  catches the failure decision 8 was meant to prevent: a contributor on a different
  ground track reusing pass numbers. Rejected for now because no contributor does
  that, and the tightest bracket on a repeating track is already co-located. Revisit
  if a contributor with a different orbit joins the reference line.
- **Widen `window_size`** — rejected: the split runs after the window is loaded, so a
  wider window brackets nothing new across the handoff.
- **Mix contributors on the self path as well** — out of scope. GSFC and S6 are
  separate Sources, so their self crossovers never pair across the handoff (up to ~48%
  fewer on 2025-12-31 and 2026-01-01). Left as is by decision.

## Consequences

Reference crossover files for every high-latitude Source change near 2026-01-01, and
anywhere else the reference line changes contributor. They need an xover rerun over
about 2025-12-20 to 2026-01-10, followed by OER, bad_pass and the finalizer.
`ref_cycle_before` and `ref_cycle_after` can now differ by more than one at a handoff.
