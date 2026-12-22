# PumpPilot — Competitive weakness audit
Date: 2026-12-22
Repository baseline: `main` at `b1411f0aac4c37f3148c639100f53aab22038518` (merge #689)
Scope: repository/code/documentation review only. No VPS, production database, deployment, migrations, signing, broadcast, or LIVE activation.

## Executive conclusion

PumpPilot has accumulated substantial safety, evidence, collector, and PAPER infrastructure. The competitive gap is no longer primarily the absence of isolated components. It is the distance between components that exist in code and an end-to-end, empirically validated advantage that can detect, price, enter, supervise, and exit a token faster and more profitably than alternatives.

A merged feature is not proof of deployment. A quote is not a fill. A synthetic benchmark is not market latency. A counterfactual label is not realized PnL. Keep `execution_ready=false` unless the complete evidence contract is met.

## Findings ranked by competitive impact

### P0 — CurveMirror cannot yet be promoted to a trusted live/research decision feed

Evidence:
- `docs/CURVE_MIRROR_DURABLE_CHECKPOINTS.md` describes durable invalidation and restore rejection, not a complete automatic rebuild.
- `docs/GLOBAL_FINALIZED_SLOT_SCANNER.md` says the scanner requires an already trusted checkpoint anchor. Migration 139 invalidated legacy snapshots; scanning forward cannot establish an arbitrary initial anchor.
- The same document requires dual-provider finalized block evidence, terminal A/B decode outcomes, parent/hash lineage, exact journal coverage and snapshot recomputation before checkpoint advancement.
- `engine/src/curve_mirror.rs` remains a bounded in-memory research mirror; `engine/src/strategy.rs` labels its observation as provenance/audit only.

Impact: CurveMirror is not yet a safe low-latency source for StrategyInput, executable quotes, fills, or authorization. The missing bootstrap is a real architecture gap, not a threshold-tuning task.

Work without VPS:
1. Design a deterministic bootstrap protocol with an explicit bounded mint/slot scope and trusted anchor source.
2. Require two independent finalized block witnesses, transaction ordering, terminal decode quorum, contiguous produced-slot/parent lineage and exact journal reconstruction.
3. Add adversarial tests for missing slots, skipped slots, fork/hash conflicts, late terminal revisions, duplicate events, reordered transactions, partial provider coverage, truncation and restart.
4. Keep feed disabled and research-only until the full verifier can prove the prefix. Never auto-bless a legacy snapshot.

Acceptance: a reproducible offline fixture can bootstrap a new research epoch, reject every incomplete/conflicting fixture, rebuild the bounded mirror exactly from journal events, and prove deterministic replay. No quote or execution authority is added.

### P0 — No demonstrated real-market net edge

Evidence:
- `docs/STRATEGY_EDGE_RESEARCH_PLAN.md` explicitly rejects synthetic soak, in-sample return, win rate and indicator scores as proof of profitability.
- The plan requires point-in-time data, failed/dead/unsellable launches, realistic all-in costs, chronological leakage-safe splits, frozen baselines, no-trade controls, confidence intervals and cohort/regime stability.
- `docs/GUIA_HASTA_LIVE.md` (19 Dec snapshot) reports zero calibration entries at that point and no closed outcomes; this is historical documentation, not a current VPS assertion.
- `docs/LIVE_ROADMAP.md` is dated 14 Dec and is stale relative to later main commits; it must not be used as current runtime truth.

Impact: the system cannot claim predictive superiority or authorize LIVE based on existing synthetic/replay evidence.

Work without VPS:
1. Audit the exporter and dataset builder for point-in-time feature availability and immutable provenance.
2. Preserve the full opportunity denominator, including rejected/no-trade candidates and failed/dead launches.
3. Separate realized fills, shadow/counterfactual outcomes and censored/unobservable outcomes at schema and report level.
4. Add day/token-cohort bootstrap confidence intervals and sensitivity analysis for fees, slippage, latency and failed fills.
5. Compare frozen baseline, candidate policy and no-trade controls on identical chronological folds.

Acceptance: deterministic report reproduces from a pinned dataset/config/commit; no leakage across folds; every excluded record has an explicit reason; positive OOS net expectancy with 95% lower confidence bound above zero is required before any strategy promotion. Sample-size threshold alone is insufficient.

### P0 — Execution readiness is not yet equivalent to end-to-end venue execution proof

Evidence:
- `docs/LIVE_EXECUTION_READINESS.md` requires fresh exact-notional buy and sell routes, provenance, mint decimals, quote age, impact/slippage, priority fee, ATA/rent, Token-2022 transfer fees and conservative all-in costs.
- `docs/LIVE_ROADMAP.md` records C12 as incomplete: no complete Mainnet producer per venue connected to `assess_execution_readiness()`; the Pump/PumpSwap builder is unsigned and single-instruction; BUY preflight does not prove SELL against post-BUY state or same-bank deltas.
- `collector/execution_venue.py` and `collector/execution_readiness.py` contain readiness logic, but each producer/consumer path still needs a contract-level audit against the exact transaction lifecycle.

Impact: a plausible route can be non-executable or materially worse after landing, fees and state changes.

Work without VPS:
1. Build a venue capability matrix: bonding curve, graduated PumpSwap, special-fee/boost pools, Token-2022, unsupported route.
2. For each supported venue, specify exact-notional BUY and SELL quote, account prerequisites, state dependency, fee sources, quote TTL and failure semantics.
3. Add deterministic contract tests for post-BUY state, sellability, account creation/rent, transfer fees, priority fees, Jito tips, slippage and unknown-cost rejection.
4. Treat unsupported venues as explicit non-quotable, never as zero-cost or fallback-ready.

Acceptance: each supported venue has a complete evidence bundle and negative tests; unknown fee/state/route data fails closed; no localnet result is presented as Mainnet execution proof.

### P1 — End-to-end market latency and landed execution latency remain unproven

Evidence:
- `docs/LATENCY_DIAGNOSTICS_API.md` defines persisted, account-scoped, bounded latency aggregation, valid monotonic durations and slot coverage reporting.
- `engine/src/bin/hot_path_bench.rs` explicitly measures synthetic in-process CPU only; it excludes network, RPC, Yellowstone, Postgres, signing, Jito, landing and confirmation.
- The latest merges #686 and #689 improve finalized slot evidence and silent slot-delivery recovery, but do not by themselves prove event-to-landed-transaction latency.

Impact: CPU microbenchmarks can look excellent while upstream detection, queueing, quote refresh or transaction landing loses the opportunity.

Work without VPS:
1. Define one trace contract with event slot/signature/transaction index, provider receive time, decode completion, candidate enqueue/dequeue, evidence refresh, decision, quote request/response, order construction, send, signature status, landed slot and reconciliation.
2. Carry monotonic clocks only within a process/boot namespace; use wall-clock/slot correlation across processes with explicit uncertainty.
3. Report stage p50/p95/p99/max, sample counts, missing-stage rates, clock-domain exclusions and per-provider slot lag/coverage.
4. Keep CPU benchmark and end-to-end benchmark labels strictly separate.

Acceptance: replay fixtures validate trace completeness and clock-domain rules; operational latency claims are withheld until production observations include send and landed/confirmed stages.

### P1 — Market universe and survivorship controls need a single canonical contract

Evidence:
- `docs/STRATEGY_EDGE_RESEARCH_PLAN.md` requires dead launches, failed launches, rugs, stale feeds, unsellable tokens and delisted pools.
- `docs/LIVE_ROADMAP.md` warns that TradeEvent-only samples omit launches without trades and failed transactions.
- The candidate router is explicitly informational and cannot authorize entries (`collector/candidate_discovery.py`).

Impact: selection conditioned on observed trades or surviving tokens overstates opportunity quality and can hide catastrophic failure modes.

Work without VPS:
1. Define canonical launch/opportunity identity and lifecycle states: first seen, launch observed, traded, failed, censored, unsellable, graduated, delisted.
2. Ensure every opportunity has a terminal or explicitly censored research label; do not silently drop missing data.
3. Measure decoder/provider coverage and censoring by cohort and time.
4. Separate the discovery queue's routing score from strategy alpha and execution readiness.

Acceptance: denominator reconciliation across discovery, event journal, labels and walk-forward dataset; every missing opportunity is accounted for.

### P1 — Signal quality must be measured by incremental predictive value

Evidence:
- `docs/STRATEGY_DECISION_PIPELINE.md` requires organic demand, price confirmation, strategy health, account risk and exitability.
- `collector/candidate_discovery.py` describes itself as an evidence-completeness router, not an alpha gate.
- The edge plan requires independent strategy families, ablations, baseline/no-trade comparisons and regime-aware evaluation.

Impact: many risk signals can reject bad tokens without identifying tokens with positive expected net return. More filters do not automatically create alpha and can create excessive abstention or delayed entries.

Work without VPS:
1. Add feature ablations and incremental lift tests for each signal family.
2. Measure precision/recall at fixed opportunity coverage, net expectancy by decile, false-positive cost and missed-winner cost.
3. Test event-time lead/lag to ensure features precede the return interval.
4. Calibrate thresholds only on training folds and freeze them for OOS.

Acceptance: each retained signal demonstrates incremental OOS value or a separately documented risk-control benefit; no threshold is promoted based only on in-sample separation.

### P2 — Documentation and status truth are fragmented

Evidence:
- `docs/LIVE_ROADMAP.md` identifies itself as last updated 14 Dec.
- `docs/GUIA_HASTA_LIVE.md` is dated 19 Dec and references a different deployment/commit snapshot.
- Current main has later changes through merge #689 on 21 Dec.

Impact: contributors can duplicate work, treat historical VPS status as current, or act on obsolete migration/PR information.

Work without VPS:
1. Establish one current status index that links immutable history, current code gates, open PRs and last operator-verified deployment.
2. Mark every runtime claim with observation timestamp and source; distinguish code, CI, deployment and runtime evidence.
3. Update stale documents by adding a current pointer rather than rewriting historical evidence.

Acceptance: a new contributor can identify current main SHA, last verified VPS SHA/time, open blockers and safe next task without inferring deployment from merge history.

## False leads explicitly not to reopen without new evidence

- Do not build another independent Jupiter limiter: `collector/jupiter_gateway.py` already has a PostgreSQL-backed acquire path and priority aging. Verify deployment/usage before changing it.
- Do not rebuild durable exit intents from scratch: `collector/exit_intents.py` and migration 103 implement a persistent state machine where directives do not advance filled fraction; persisted fills do.
- Do not weaken wash, holder, creator, sellability, freshness or quorum gates to increase candidate count.
- Do not treat hot-path CPU benchmark results as network or trading latency.

## Recommended implementation order (repository-only)

1. **CurveMirror bootstrap protocol and adversarial replay tests** — closes a hard blocker preventing use of the low-latency research mirror.
2. **Canonical market-universe / censoring contract** — prevents biased training data before more strategy tuning.
3. **Venue execution contract tests** — ensures a quote is genuinely executable for exact size and both legs.
4. **Latency trace contract and replay validator** — makes the next operational measurements trustworthy.
5. **Leakage-safe OOS experiment harness and signal ablations** — determines whether any strategy has measurable net edge.
6. **Single source-of-truth status document** — prevents stale state from contaminating implementation decisions.

## Safety boundary

This audit is repository analysis only. It does not change VPS state, production data, migrations, deployment, flags, signing, broadcasting, wallets, or LIVE authorization. PAPER/LIVE gates remain unchanged; `execution_ready=false` until complete evidence is independently verified.
