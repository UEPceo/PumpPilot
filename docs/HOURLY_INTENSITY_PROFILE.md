# Hourly intensity profile (2026-12-28)

Operator-approved measure: redistribute the collector's existing
work budget across the CET day instead of spending it uniformly.
Same daily totals, better placed: more evaluation, hydration and
shadow re-evaluation intensity in the hours where opportunities
have historically appeared, less in the dead hours, and no hour
ever at zero.

## Data base (production, read-only, 2026-12-28)

Measured with bounded `statement_timeout` and indexed day slices
(the 2026-12-27 dead-window lesson: no unbounded scans):

| Signal | Window | Shape per CET hour |
|---|---|---|
| Candidate `first_seen_at` | 7 days, 30,139 rows | Peak 06:00-09:00 (~240-300/h) and 21:00-22:00 (~240/h); trough 12:00-14:00 and 03:00-05:00 (~90-110/h) |
| Token launches `created_at` | 7 days | Same shape: peak 09:00 (249/h) and 06:00 (230/h); trough 04:00 (64/h), 14:00 (84/h) |
| Strategy observations | 3 days, 3.12M rows | Flat ~40-50k/h at every hour: the system side is uniform today (except the 2026-12-27 discovery outage, visible as the 11:00-14:00 dip) |
| `first_hot_at` | First ~24 h of the column (568 rows) | Peaks 06:00-09:00 and 15:00-19:00; near-zero 12:00-13:00 (2/h) |
| Deep evaluations | All 20 in history | 13/20 at 01:00-05:00, 7/20 at 19:00-21:00 CET |

The deep-evaluation sample is small (20, three mints), so the
profile is built on the broad supply signals (candidates +
launches, 7 days), with only a modest x1.15 tilt for 19:00-04:00
from the deep-evaluation and first-hot evidence.

## The table

`collector/hourly_profile.py`, version `2026-12-28.v1`. Combined
supply index = mean of the candidate and launch hourly shares;
tilt applied; clamped to [0.5, 1.5]; renormalized so the mean is
exactly 1.0 (the rounded table's mean is 0.9996). Peaks 06:00-09:00
and 21:00-22:00 at 1.44; troughs 14:00 at 0.57 and 04:00 at 0.59.
The module validates its own table at import (length, bounds,
mean within [0.98, 1.02]) and fails closed at startup rather than
skewing cycles with a broken table.

## Consumers (only work quanta move; no gate, threshold or
authorization path changes)

| Consumer | Base | Scaling | Bounds |
|---|---|---|---|
| Discovery cycle limit (evaluation feed) | 100 rows/cycle | x multiplier | [50, 150] |
| Snapshot rotation due age (hydration, rotation lane only) | 30 s | / multiplier | [20, 60] s |
| Graduated shadow cycle limit (M3) | 40 mints/300 s | x multiplier | [1, 200] |
| Graduated shadow re-evaluation | 45 min | / multiplier | [5, 1440] min |

Untouched by design: the discovery cycle interval (a trough hour
still cycles every interval at half the quantum -- the floor is
the guarantee that the 2026-12-27 midday window cannot be
recreated by configuration), the hot snapshot lane (2 s due), the
near-gate lane (15 s) and the graduated watchlist lane (which
rides the same 15 s lane refresh), the DexScreener request rate
(one batch per poll period regardless of due ages), provider
pacing and the dual quorum, and every strategy gate (organic
>= 8, unique >= 20, edge veto included).

## Observability and rollback

Each consumer logs the profile version, the active multiplier and
its effective value when it changes (`hourly_profile
consumer=...`), and the graduated shadow cycle log carries the
same fields every cycle. Rollback is one env var,
`COLLECTOR_HOURLY_PROFILE_MODE=off`, which makes every consumer
see multiplier 1.0 -- bit-identical to the pre-profile behaviour,
no deploy needed beyond a collector restart.

## Before / after

Before (baseline above): flat ~40-50k observations/h at all
hours; discovery limit 100 at all hours; rotation due 30 s at all
hours; shadow 40 mints / 45 min at all hours. After: compare the
same hours day-over-day -- evaluations completed per target hour,
evaluation latency in peak hours, graduated shadow evaluated/day
and handoffs/day, and the daily totals, which must not grow (the
regime re-measurement rides the daily work cycle, like batches
58/59).
