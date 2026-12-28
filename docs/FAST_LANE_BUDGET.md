# Fast lane: budget allocation for near-complete candidates

The latency census of 2026-12-28 (PRs #789/#790) separated process
time from waiting time across the whole bot: the decision itself is
sub-second (StrategyInput envelope p50 138 ms), and the dominant
delay for a general-queue candidate is **allocation** of the scarce
snapshot-refresh budget. At evaluation time, a rotation-lane
candidate's market snapshot arrived with age **p50 164 s / p90
3,880 s**, against **7.1 s** on the hot and graduated-watchlist
lanes. The freshness gate reads a minutes-old snapshot as absent,
so the closest general-queue candidates lost their evaluations to
a phase lottery, not to any gate.

Census proposal P-2 — *freshness by allocation, guided by
`evidence_dispersion`* — is implemented by this lane in its
operational form and is absorbed by it: instead of waiting for 7
days of dispersion data to design a lane, the lane ships with the
dispersion signal as one of its promotion arms and produces the
before/after measurement itself.

## What the lane is

A fifth lane (lane 3) inside the existing DexScreener claim
(`collector/market_observer.py::CLAIM_TOKENS_SQL`), alongside hot
(0), near-gate (1) and watchlist (2), ahead of rotation (now 4).
Same 30-mint batch every 2 s, same request rate, same pacing and
quotas: **pure reallocation**, like the hourly intensity profile
(#783). Promoted mints are due at the near-gate lane refresh
(15 s) instead of the rotation refresh (30 s, hourly-scaled).

Promotion is **refresh-only**. It never changes evaluation, gates
or authorization: `assess_candidate` does not read lane membership,
and PAPER decisions are bit-identical except for the freshness of
the input snapshot.

## Promotion criteria (`collector/fast_lane.py`)

Measured on production 2026-12-28 before fixing the thresholds
(bounded queries, statement_timeout 25 s):

- Queue state: 2,984 `awaiting_evidence` rows; missing-piece
  distance distribution 1–2 pieces: 8 mints, 3: 59, **4: 2,847
  (the M1 modal distance)**, 5: 13, 6: 57.
- At distance ≤3 the missing pieces were `minimum_unique_buyers`
  (66/67), `dual_provider_reconciled_flow` (66/67) and
  `one_minute_candle_history` (52/67) — pieces that land with
  trading and time. The snapshot piece itself was present but its
  *age at the next evaluation* is what the rotation lane loses.
- Eligible-set baseline (promotion arms below, excluding mints
  already on the near-gate lane): snapshot age at evaluation
  **p50 269 s / p90 6,756 s**.

A mint promotes when its queue row is `awaiting_evidence`, was
evaluated within 15 minutes and seen within 2 hours, and any arm
fires (service tiers in parentheses). Distance 0 never promotes,
in any arm: a complete-evidence row is the router's handoff case
(`awaiting_engine_input`), not a refresh candidate.

| Arm | Condition | Measured population |
| --- | --- | --- |
| proximity (tier 0) | 1–3 mandatory pieces missing | 62 mints |
| activity (tier 1) | ≤4 missing and snapshot-proven `buys_m5 ≥ 60` (half the shared near-gate bar of 120) | 22 mints |
| dispersion (tier 2) | ≤4 missing, ≥3 dated pieces, snapshot piece ≥120 s old, spread ≥120 s | ~420 mints |

In-lane ordering serves tier 0 first, then 1, then 2 (oldest
polled first inside a tier), so the closest candidates keep the
15 s cadence and the dispersion arm — the largest population —
receives the slots the higher tiers leave in each batch.

## Budget, cap and the anti-starvation floor

- Cap: **6 mints per batch** (`FAST_LANE_SNAPSHOT_LANE_MAX`), the
  watchlist lane's size.
- Floor (integrity registry risk R4 — priority lanes starving the
  general queue): the fast allowance is
  `min(cap, batch − hot − near-gate − watchlist − min(6, rotation due))`,
  so rotation always keeps at least **6 slots**
  (`ROTATION_LANE_MIN_SLOTS`) whenever that many rotation mints
  are due. Verified by integration test: under a 20-mint hot
  flood the fast lane yields to 4 and rotation keeps exactly 6.
- Return of quota: rotation's allowance subtracts the fast lane's
  *actual* take, so when no candidate is promoted the full batch
  stays with rotation in the same claim (integration-tested).

## Exit and TTL

Membership is recomputed from live queue fields on every claim;
there is no persisted membership. A mint leaves the lane when:

- its evidence completes — state leaves `awaiting_evidence` and
  the hot lane (awaiting_engine_input) or evaluation takes over;
- its signals decay — distance grows, activity falls, or the
  pieces re-align (dispersion arm stops firing);
- discovery stops refreshing its queue row — the 15-minute
  evaluation-recency bound is the TTL, so the lane cannot become
  a second permanent watchlist: a frozen row ejects itself.

## Measurement (before / after)

Anchors: per-evaluation `evidence_dispersion` (PR #789) and the
claim's per-lane log counters (`market claim lanes hot=…
near_gate=… watchlist=… fast=… rotation=…`).

- **Before** (2026-12-28, pre-deploy): eligible-set snapshot age
  at evaluation p50 269 s / p90 6,756 s; general queue overall
  p50 164 s / p90 3,880 s (census).
- **After**: to be read over the first full day in production —
  snapshot age at evaluation for promoted mints (target: the
  hot/watchlist band), % of promoted mints reaching a complete
  evaluation (`awaiting_engine_input`), rotation-lane freshness
  for the remaining queue (must not degrade beyond the budgeted
  floor), and deep evaluations / M3 handoffs attributable to
  promoted mints. The regime reading is assigned to the daily
  work cycle, like the batch 58/59 and hourly-profile
  remeasurements.
