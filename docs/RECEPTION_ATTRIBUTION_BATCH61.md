# Batch 61 — Reception-time mint attribution for the graduated universe

**Problem (measured by batch 60).** In the M3 graduated shadow,
reconciled dual flow was present in only ~1.3–1.6 % of evaluations
(7/449 with flow ≥ 8): the PumpSwap trades of graduated mints sit
in the pending raw pool with no mint attribution before decode,
so no claim phase could select them, and the general claim's
backlog tiers never reach them. The handoff rate of the graduated
shadow (5 entries when this batch started; the operator's rule is
100 shadow entries → PAPER) is decided by this missing flow.

**Idea.** The PumpSwap AMM already emits its Anchor events in the
log stream the collector receives. A signature's pool — and, for
pool creations, its mints — can be read from the notification
payload itself, at reception, with no transaction fetch and no
decode. That attribution is persisted as a light selection index
and used by one new claim phase to spend a bounded slice of the
*existing* decode budget on the graduated universe's fresh
trades.

## What the reception payload actually carries (measured)

Sampled 1,200 PumpSwap raw notifications and 254 decoder-labelled
rows from production (2026-12-28):

- Buy/Sell activity is only in `Program data:` log lines (the
  instruction lines carry just `Buy`/`Sell`/`BuyExactQuoteIn`).
- Anchor events are emitted with the AMM program
  (`pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA`) on top of the
  invocation stack; tracking the stack separates them from other
  programs' data lines.
- `BuyEvent` (discriminator `67f4521f2cf57777`): pool at byte
  offset 120, user at 152. `SellEvent` (`3e2f370aa503dc2a`): pool
  at 120, user at 152. `CreatePoolEvent` (`b1310cd2a076a774`):
  base_mint at 50, quote_mint at 82, pool at 173.
- Validation against decoder ground truth: pool matched in
  254/254 labelled rows; CreatePool base/quote/pool exact in
  97/97; the traded mint derived with the decoder's own
  `_resolve_trade_and_quote_mints` matched in 97/97 (91/97 pools
  place wrapped SOL on the base side — the resolver's swap case).
- Coverage: 1,069/1,078 unique signatures (99.2 %) of the sample
  carried an event with a pool. The remaining ~0.8 % (log-truncated
  or event-less notifications) simply get no index row and keep
  the pre-batch-61 selection behaviour.
- Pool→mint resolution stays in-house: the snapshot store covered
  64/262 distinct sample pools; the M3 universe is defined from
  snapshots, so its pools resolve by construction. CreatePool rows
  carry the mints directly.

## Components

- `collector/reception_attribution.py` — event parser (stack
  tracking, fixed offsets, fail-closed on malformed/ambiguous
  payloads), row persistence, the M3 claim SQL (two variants), the
  watchlist presence probe and the retention prune.
- Migration `165_reception_attribution.sql` —
  `collector_reception_attributions` (PK signature+provider+pool;
  method/confidence provenance on every row; received-at and pool
  indexes).
- `collector/worker.py` — reception hooks on the batch and
  single-item persistence paths (after the raw row is durable;
  failures lose nothing), and the M3 claim phase inside
  `reprocess_pending`.

## Invariants

- **Selection, never evidence.** The index only decides which
  pending rows the existing dual-provider decode reaches first.
  Decision evidence remains the decoded, quorum-checked event set;
  nothing in the PAPER curve route reads this table.
- **No new budget.** The phase claims at most
  `COLLECTOR_M3_CLAIM_BATCH` (default 6) rows per cycle. In
  unpaused cycles the claims are carved out of the general
  claim's batch (its limit is reduced by what the phase claimed).
  Under live-queue backpressure the phase is yield-exempt and
  bounded, like the coverage (12) and fresh-create (6) phases:
  deployment measurement showed the live queue permanently
  saturated (depth 1000/1000; the general claim reduced to its
  fair-share row), so an unpaused-only phase would never run —
  the starvation batches 53/58 already removed for their phases.
  Every claim still passes the shared decode semaphore and the
  dual-provider gates; provider pacing is unchanged.
- **Same gates.** The claim SQL repeats the other phases' decode
  gates verbatim (status set, retry budget, exponential backoff,
  active-row exclusions, `FOR UPDATE SKIP LOCKED`).
- **Universe, not vibes.** A signature is targeted only when its
  resolved mint's own latest fresh snapshot (≤ 30 min) clears the
  shadow's volume floor — the same universe definition the
  graduated shadow judges — or when the mint/pool has an open
  watchlist episode (once migration 164's table exists; probed via
  `to_regclass`, cached 5 min, no-watchlist SQL variant until
  then).
- **Failure-isolated.** Any error in the phase logs
  `m3_claim_failed` and degrades the cycle to its pre-batch-61
  shape.
- **Bounded index.** Attributions are pruned after
  `COLLECTOR_RECEPTION_ATTRIBUTION_RETENTION_HOURS` (default 48 h)
  inside the claim transaction.

## Cost notes

- Reception parsing is pure CPU on payloads already in memory; no
  new subscriptions, no new RPC calls, no quota change.
- The claim SQL was EXPLAIN-validated against production: an early
  `DISTINCT ON` pool→mint join read each pair's whole snapshot
  history (~157 ms/pool, 21.2 s total); the shipped form probes
  the newest snapshot per pool with a `LATERAL … LIMIT 1`
  (~0.04 ms/pool warm) and the full claim measures ~1.1 s cold in
  the worst seeded case, once per unpaused cycle.
- Switches: `COLLECTOR_RECEPTION_ATTRIBUTION_ENABLED` and
  `COLLECTOR_M3_CLAIM_ENABLED` (both default on; setting either to
  `0/false/no/off` restores pre-batch-61 behaviour).

## Measurement plan (before/after)

On M3 evaluations, against the batch-60 baseline (flow ≥ 8 in
1.3 %, complete-evidence and handoff counts from the shadow's own
counters): % of evaluations with reconciled dual flow present,
% with complete evidence, shadow entries/day in the window after
deployment, and the pending backlog trend (no structural growth).
The attribution coverage itself (rows/day, % of PumpSwap
signatures attributed) is observable from the index table.
