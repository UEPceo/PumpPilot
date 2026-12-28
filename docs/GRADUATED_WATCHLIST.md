# Graduated watchlist — anticipation layer for the M3 shadow queue

Operator decision, 2026-12-28: implement the anticipation measures
proposed for the entry-discovery problem ("También implementa el
resto de medidas que has mencionado"). This is the user's
anticipation strategy applied to graduated tokens: when a watched
graduated mint opens its window, its evidence is already measured
and the M3 shadow evaluation is immediate, not a race.

## Why

M3's first day measured the bottleneck precisely: of 482 shadow
observations, 5 carried complete evidence. The market snapshot a
shadow cycle read had **median age 72 s, p90 256 s** against the
router's 75 s freshness gate. Graduated mints outside the curve
funnel only reach the snapshot producer through its rotation
lane, where thousands of mints share the leftover batch slots —
so freshness at evaluation time is a phase lottery, and most
first evaluations measure the tracking gap instead of the mint.

## What

**Selection** (`collector/graduated_watchlist.py`, migration 164):
automatic, from `collector_market_snapshots` rows already in
PostgreSQL. A PumpSwap mint opens a watchlist episode when:

- its hourly-max `volume_h1_usd` reached the M3 universe floor
  ($10k, the same `min_volume_h1_usd` the shadow queue uses) in
  at least **4 of the last 6 hourly buckets**;
- it is present now: latest snapshot ≤ 30 min old, volume at or
  above the floor, liquidity at or above $10k;
- ranked by sustained score (hours above × median sustained
  volume), capped at **48 open episodes**.

Measured on production 2026-12-28 (quiet morning hours): 22
mints met the persistence bar; median sustained volume ~$57k.

A mint **leaves** after 3 hours with no above-floor snapshot
(hysteresis: one quiet hour never rotates out, one loud hour
never rotates in). Membership is an episode
(`joined_at`/`left_at`/`leave_reason`, qualification JSONB kept
for audit), so every M3 observation can be attributed to
watchlist vs rest by mint + interval.

**Preparation** (allocation, never rate):

- Snapshots: open-episode mints ride a dedicated bounded lane
  (max 6 per batch) of the market observer's existing
  DexScreener claim at the near-gate 15 s refresh — same
  30-mint batches, same request rate, same global pacing
  (the batch 32/43/53/60 pattern).
- Candles: watchlist pairs are graduated pairs, already in the
  batch-60 Gecko cold tier while the M3 window is open.
- Flow/graph/holders/checkpoint pieces are used only where
  existing producers already collect them for the mint. Nothing
  new is fetched for anyone; no provider call or quota changes.

**Lifetime**: the maintenance loop runs only while the
authorized M3 measurement window (`paper_graduated_shadow_mode`)
is open. `COLLECTOR_GRADUATED_WATCHLIST_ENABLED=off` stops the
loop from being registered; criteria are env-tunable within
bounds (`COLLECTOR_GRADUATED_WATCHLIST_*`).

## Invariants

- Shadow/analysis only: the watchlist authorizes nothing,
  writes nothing but its own episode table, and is read only by
  the snapshot claim (poll selection) and offline measurement.
- No gate, threshold or router changes: `assess_candidate` and
  the M3 evidence build are untouched. The watchlist chooses
  which mints get their evidence kept fresh, never how any mint
  is judged.
- The curve PAPER route is bit-identical; the snapshot claim's
  total request rate and batch size are unchanged (lane
  arithmetic subtracts the watchlist lane from the rotation
  lane's remainder).

## Measurement (what "it works" means)

Computed from `paper_graduated_shadow_observations` joined to
episodes by mint + interval, before/after deployment:

- % of M3 evaluations of watched mints with complete evidence
  (`missing_evidence = []`) at first attempt, vs their own
  pre-episode baseline and vs the non-watched universe;
- snapshot age (`market_data_age_ms`) distribution for watched
  vs rest evaluations (target: the 75 s gate stops being a
  lottery for watched mints);
- signal→complete-evaluation latency: episode join (or first
  qualification) to the mint's first complete-evidence shadow
  observation;
- shadow entries/day (`engine_handoff`) attributable to
  watchlist vs rest.
