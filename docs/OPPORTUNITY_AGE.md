# Opportunity age: continuous measurement (2026-12-29)

Objectives 3 and 6 of the 2026-12-29 latency block. Implemented by
`collector/opportunity_age.py` + migration 172
(`collector_opportunity_age_snapshots`). Measurement only:
`shadow_authorizes` is pinned FALSE by CHECK and nothing reads the
table to decide anything.

## Why

Every evaluation persists an `evidence_dispersion` block (per-piece
ages, spread, max age) inside `paper_candidate_queue.readiness_evidence`,
but until now nothing aggregated it over time. Both the 2026-12-28
latency census and the 2026-12-29 phase-0 measurement reconstructed
opportunity age with hand-rolled SQL — and found, at phase 0:

- evaluations (2 h, n=2,259): snapshot piece age at evaluation
  p50 173 s / p90 ~3.9 h; 72.8 % of evaluations had a snapshot older
  than the 75 s freshness gate;
- dispersion spread p50 ~18,500 s: pieces of the same evaluation
  routinely did not coexist in time.

Anecdotes do not steer a latency programme; a series does.

## Population

Candidates updated within the last 30 minutes
(`RECENT_WINDOW_SECONDS`). The queue retains rows for days
(derived retention 168 h): at first sampling it held 29,951 rows
of which only ~2.4k were live. The series describes the live set;
the first (unwindowed) production row was discarded for exactly
this reason.

## Definitions

- **Piece age at evaluation** — `evidence_dispersion.piece_ages_ms`
  as the evaluator recorded it, aggregated per piece name
  (p50/p90, count) into `piece_age_quantiles`.
- **Max age at evaluation** — the stored `max_age_ms` (fallback: max
  of the dated pieces).
- **Max age at snapshot** — max age at evaluation plus the queue
  row's own staleness (`sampled_at − updated_at`): the age of the
  evidence the system would act on if it acted at sampling time.
- **Stale fraction** — share of evidence-bearing candidates whose
  max age at snapshot exceeds the freshness gate (75 s, the bar the
  strategy judges `token_snapshot` freshness at, collector/api.py).
- **Executable simultaneity** (objective 6) — at evaluation time the
  candidate had `sell_quote_available = true` AND its oldest dated
  piece inside the freshness gate: every piece coexisted fresh at a
  moment when a sell quote actually existed. Reported as count and
  fraction of evidence-bearing candidates. This is the temporal
  advantage measured against real execution availability, not
  against provider connectivity.
- **Desync overlap** — a `provider_desync_episodes` row (migration
  170) was open at sampling time or ended within the previous
  10 minutes, so age spikes can be attributed to feed desync.

## Running it

```bash
python3 -m collector.opportunity_age --once      # one snapshot row
python3 -m collector.opportunity_age --loop 300  # every 300 s
```

Requires `DATABASE_URL`. Each run scans at most 5,000
evidence-bearing queue rows (bounded statement timeout 20 s) and
inserts exactly one snapshot row. The daily work and the monitor
can drive `--once`; a standing `--loop` deployment is a separate,
later decision.

## Reading the series

```sql
SELECT sampled_at, candidates_with_evidence,
       max_age_snapshot_p50_ms, max_age_snapshot_p90_ms,
       stale_fraction_snapshot, simultaneous_executable_fraction,
       desync_overlap
FROM collector_opportunity_age_snapshots
ORDER BY sampled_at DESC LIMIT 20;
```

What improvement looks like: `max_age_snapshot_p90_ms` and
`stale_fraction_snapshot` trending down as claim/hydration work
lands, and `simultaneous_executable_fraction` rising from its
phase-0 baseline (~0: at phase-0 measurement no candidate sat in
`strategy_input_ready` and handoffs were 0).
