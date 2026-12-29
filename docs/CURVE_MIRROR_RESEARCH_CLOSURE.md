# CurveMirror — research closure (2026-12-29)

Closure of roadmap objective 2A ("finish CurveMirror") as a **research
closure**: real epoch, checkpoint advance executed and measured, parity
measured. The consumer decision (whether CurveMirror may ever feed
StrategyInput) was prepared for the operator at the end of this
document with the evidence in front of it, and the operator **took it
on 2026-12-29: Option A — archive as closed research** (see the final
section). This closure is therefore definitive: no consumer, no
ingestion expansion, no further spend.

Baseline before this closure (scope audit, 2026-12-28): the Rust
mirror engine, the journal/snapshot/checkpoint schema (migrations
082/139/141/142) and the shadow measurement all existed, but
production held only integration fixtures — 13 cursors, all
invalidated, 0 valid safe prefixes, 10 epochs all invalidated, journal
with 9 synthetic rows, `PAPER_TRADE_EVENT_FEED_ENABLED=false`
everywhere. CurveMirror had never touched real chain data.

## What was executed on real data (2026-12-29, production)

All steps used the official one-shot operator CLI
(`collector/global_slot_coverage_cli.py`) against the production
database and the configured A/B provider pair (publicnode +
solana-public), inside the collector container. No service was
restarted, no flag was changed, no deployment was made.

1. **Real research epoch bootstrapped.**
   Runtime `curve-mirror-research-2026-12-29` (a dedicated research
   runtime, deliberately not a PAPER account: the bootstrap deletes
   the runtime's legacy snapshot and moves its cursor, and an active
   research epoch makes daemon snapshot restore fail closed with
   `trade_event_mirror_epoch_research_only` — binding that to a live
   PAPER account would be a landmine for any future feed work, with
   zero upside, since a research epoch is consumer-unauthorized by
   construction).
   - Anchor: slot **487187217**, a fresh dual-provider finalized block
     witness (both providers enumerated the identical block; anchor
     scan first verified read-only, then persisted).
   - Epoch id `76b73078-e770-52fc-a450-ebdba120c112`, status
     `active_research`, mint scope `post_anchor_verified_launches`,
     `consumer_authorized=false` (forced), cursor at the anchor with
     `safe_prefix_valid=true`,
     `invalidation_reason='verified_empty_research_epoch_bootstrap'`.
   - This is the first non-fixture epoch and the first valid safe
     prefix in the system's history.

2. **Checkpoint advance executed over real blocks — measured to its
   wall.** The full official path was run
   (range scan → persist evidence → terminal decode → verify and
   advance) over the range following the anchor:
   - Range scan: works on real data. Both providers agree on produced
     slots and block witnesses. Two operational facts measured:
     (a) a range can hold at most 16 produced blocks per scan and
     Pump blocks carry transactions in nearly every slot, so advance
     ranges are ~16 slots (~7 s of chain time) per run;
     (b) witness fetch is intermittently fragile tonight —
     solana-public failed a block witness at slot 487187224 in one
     attempt (`provider_witness_gap`) while publicnode was ready;
     retries succeed. Each attempt costs ~32 `getBlock` calls of
     ~3.8 MB, so blind retries are not free and were not used.
   - Evidence persisted for blocks 487187218–487187221: **739 Pump
     transactions** with dual-provider block identity.
   - **Terminal decode: gap on 4/4 blocks**
     (`terminal_or_provider_event_reconciliation_gap`). Root cause,
     measured: `collector_raw_notifications` contains **0 rows** for
     those slots. The collector's dual raw ingestion only covers the
     transactions of mints it follows (~2,147 rows in the last 2,000
     slots near head vs ~185 Pump transactions per block on chain —
     roughly **0.6 % coverage** of arbitrary Pump blocks). Terminal
     decode for arbitrary finalized ranges is therefore structurally
     unavailable today, regardless of the mirror.
   - Journal reconciliation (the next gate) would also fail: the
     research runtime's journal is empty, and the only journal writer
     is the paper-runtime daemon's trade-event feed (see gate 1
     below).
   - The safe prefix therefore remains at the anchor. This is the
     machinery working as designed — fail-closed — not a defect in
     the mirror: the verifier refused to bless a prefix it could not
     reconcile exactly.

3. **Parity, measured.**
   - Mirror-vs-dual-quote parity series
     (`aggregate_curve_mirror_shadow`): **N = 0 comparable rows**.
     Sampled directly: 0 of the 200 most recent strategy observations
     carry any `curve_mirror_round_trip` / `curve_mirror_observation`
     payload. By construction this cannot be otherwise while the
     daemon feed is off: mirror observations are only attached after
     a gap-free feed sync, which has never happened in production.
   - Verifier-internal rebuild parity (journal → projection diff,
     enforced inside `verify_and_advance_runtime_checkpoint`) was
     never reached: the run stops earlier, at terminal decode.
   - Daemon restore parity is **impossible by design** for a research
     epoch: restore requires `consumer_authorized=true`, and
     migration 142 forces that flag to FALSE with a CHECK constraint
     on both the cursor and the epoch tables. There is no code path —
     not even an operator SQL update without a new migration — that
     sets it. A bootstrapped epoch is a valid research boundary, not
     a restorable consumer snapshot; the audit criterion "daemon
     restores from the epoch snapshot with parity" is structurally
     unsatisfiable in the current schema, and this closure records
     that instead of pretending otherwise.

## The three seals (why CurveMirror cannot operate on real data today)

CurveMirror's verification machinery is complete and internally
consistent, and it is sealed at three independent gates, all of them
policy seals rather than defects:

1. **Authorization seal.** `consumer_authorized` is forced FALSE by
   database CHECK (migration 142). The daemon trade-event feed can
   never start (restore fails closed before it), and no consumer can
   ever be authorized, without a new migration whose entire purpose
   would be consumer authorization.
2. **Ingestion-scope seal.** Checkpoint promotion requires terminal
   decode agreement for every Pump transaction in the range, derived
   from dual-provider raw notifications. The collector ingests raw
   notifications only for followed mints (~0.6 % of Pump traffic);
   arbitrary-block coverage is ~0, and the decode pipeline already
   carries a large backlog for the followed subset. Program-wide
   dual ingestion would be a step change in RPC/decode cost against
   the free-plan discipline.
3. **Journal seal.** The append-only journal — the input the
   verifier reconciles exactly — is written only by the daemon feed
   of gate 1. Even with decode coverage, an unjournaled range cannot
   promote.

## Verdict

**Archive CurveMirror as closed research.** The engine, the durable
checkpoint protocol and the epoch machinery are proven on real chain
data up to the exact gates that seal them, and those gates are
deliberate. The live research epoch above remains in production as
the standing proof artifact (inert: no daemon uses that runtime, the
feed stays off, `execution_ready` remains false everywhere).

Reopening would require *both* a consumer-authorization decision
(new migration + feed enablement, first in shadow) *and* a funded
ingestion-scope expansion (program-wide dual raw coverage) — a large,
ongoing free-quota cost for a component whose StrategyInput value is
still hypothetical: the derived curve observation of batches 55/57
already covers the production need CurveMirror was meant to serve
(563 mints and growing), at a fraction of the cost.

## Operator decision (taken 2026-12-29)

The options prepared for the operator were:

- **Option A (recommended): archive as closed research.** Keep the
  epoch and this closure as the final state. No further spend.
- **Option B: authorize a consumer path.** New migration lifting the
  `consumer_authorized` seal for a named runtime, feed enabled in
  shadow only, plus program-wide dual ingestion budgeted against
  free quotas — with the explicit understanding that decode coverage
  and the backlog make checkpoint promotion a multi-week build, and
  that any StrategyInput use still starts in shadow with its own
  parity gate (≥1,000 eligible comparisons) before any decision use.

**Decision: Option A.** On 2026-12-29 (01:47 CET, main chat) the
operator decided expressly: «Perfecto, pues archivamos». CurveMirror
is archived as closed research, definitively: no consumer will be
authorized and no ingestion expansion will be funded under this
closure. The research epoch in production
(`curve-mirror-research-2026-12-29`, anchor slot 487187217) remains
untouched as an inert, verified artifact; nothing is enabled and
nothing consumes it. Reopening is no longer a pending default: it
would require a new, explicit operator decision naming both costs
in Option B.
