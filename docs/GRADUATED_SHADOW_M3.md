# Graduated-token shadow queue — M3 (entry-discovery analysis)

Design: `diseno-sistema-analisis-descubrimiento-entradas-2026-12-27.md`
+ `expediente-decision-terreno-2026-12-27.md` (workspace hidden
files). Authorized by the operator on 2026-12-27 as a **7-day
shadow measurement**. `execution_ready=false` throughout; nothing
in this feature can authorize, size, or gate anything.

## What it is

The curve funnel's measured failure mode is simultaneity at birth:
the modal curve candidate is missing four evidence pieces at once,
two of them structural in the first minutes of life (no DEX pair
yet, no candle history possible). Graduated PumpSwap tokens already
pass in front of the collector's sensors (~915 mints/day in market
snapshots, ~524 with hourly volume ≥ $10k), but they are never
turned into candidates, so their conversion under the same gates is
unmeasurable from inside. M3 measures it before anyone decides
anything about the terrain:

- **Universe**: PumpSwap mints whose latest market snapshot
  (≤ 30 min old) reports `volume_h1_usd ≥ $10,000` (the dossier's
  flow floor), quote assets excluded, rotated so each mint is
  re-judged at most once per 45 minutes.
- **Same ruler**: each mint's evidence row is built with candidate
  discovery's own aggregates (dual-provider reconciled flow over
  5 min, contiguous 1m-candle suffix on the sticky pair, wallet
  graph, launch metadata, launch-checkpoint risk/sell-quote) and
  judged by the **unmodified** `assess_candidate` router. Pieces
  whose evidence is not already in PostgreSQL read as missing,
  exactly as they do for curve candidates — no provider calls, no
  new quotas, no fabricated evidence.
- **Persistence**: one row per verdict in
  `paper_graduated_shadow_observations` (migration
  `161_graduated_shadow.sql`), carrying the verdict, the full
  evidence row and the raw per-gate values the M1 daily funnel-loss
  report turns into distances. Rows are inseparably labelled
  `cohort_source='graduated_shadow'` with `shadow_authorizes=false`
  pinned by a database CHECK (the batch-12 demand-shadow pattern).

## Pieces

| Piece | Where |
|---|---|
| Shadow evaluator + loop | `collector/graduated_shadow.py` |
| Loop registration (env-gated) | `collector/worker.py` (`graduated-shadow-loop`) |
| Persistence + window singleton | migration `161_graduated_shadow.sql` |
| Retention (30 d default / 14 d min) | `collector/derived_retention.py` |
| Unit + integration tests | `collector/tests/test_graduated_shadow*.py` |
| Daily reporting | M1 funnel-loss report, "Graduados en sombra (M3)" section |

## The window

`paper_graduated_shadow_mode` (singleton, `paper_bootstrap_mode`
shape) is seeded **enabled** by the migration — the operator
authorized this exact measurement — with `window_started_at` set
when the migration applies and `window_days = 7`. The loop checks
the window every cycle; when it elapses, the loop latches the row
disabled with `disabled_reason='measurement_window_elapsed'` and
the measurement is over. Turning the row (or the env switch) off
earlier ends it the same way. Nothing restarts it silently: a new
window is a new operator decision (and a new migration seed or a
manual row update by the operator).

## Invariants

- **No route to authorization.** The module never writes
  `paper_candidate_queue`, decisions, intents, positions or edge
  outcomes; nothing reads its table on an authorization path. The
  integration test asserts the real queue's row count is unchanged
  by a shadow cycle.
- **Curve route bit-identical.** `assess_candidate` and the
  discovery SQL are imported/reused, not modified; the only
  `worker.py` changes are an import, an env flag, a schema guard
  and one loop registration. Curve vetoes and counts are untouched
  (verified in production after deploy: same funnel counters, PAPER
  0/30, bootstrap shadow still counting from its own table).
- **`engine_handoff=true` on a shadow row means only** "this mint's
  preselection evidence was complete at this instant" — the M1
  report's *profundas sombra*. It creates no StrategyInput and the
  Rust engine never sees the mint.

## Reading the results

The M1 daily report gains a graduated section: evaluations/day,
distinct mints/day, shadow-deep/day (handoff verdicts and distinct
mints), the missing-piece distribution and the near-candidate
distances — the same columns as the curve funnel, so after 7 days
λ_curve and λ_graduated stand side by side, measured with the same
gates. The terrain decision that follows (whether to design a
graduated strategy lane at all) is the operator's, taken with those
numbers; M3 itself recommends nothing.

## Configuration (all bounded, fail-closed)

| Env var | Default | Bounds |
|---|---|---|
| `COLLECTOR_GRADUATED_SHADOW_ENABLED` | on | explicit `false/0/no/off` disables |
| `COLLECTOR_GRADUATED_SHADOW_INTERVAL_SECONDS` | 300 | 60–1800 |
| `COLLECTOR_GRADUATED_SHADOW_CYCLE_LIMIT` | 40 | 1–200 |
| `COLLECTOR_GRADUATED_SHADOW_REEVALUATION_MINUTES` | 45 | 5–1440 |
| `COLLECTOR_GRADUATED_SHADOW_MIN_VOLUME_H1_USD` | 10000 | ≥ 0 |
| `COLLECTOR_GRADUATED_SHADOW_RETENTION_HOURS` | 720 (30 d) | ≥ 336 (14 d) |
