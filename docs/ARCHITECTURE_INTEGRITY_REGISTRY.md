# Architecture Integrity Registry

A living register of PumpPilot's historically introduced capabilities: where
each one lives today, what consumes it in the real flow, whether it is still
integrated, what proves it works, and what regression risk it carries.

Purpose: when a module is modified, this registry makes it possible to detect
that a guarantee introduced weeks earlier is being accidentally removed, and
to avoid building a second solution for a problem that already has one.

Created 2026-12-28 from the operator's historical PR audit (PRs up to #782).
Initial population verified against `main` at `0a179c36` on 2026-12-28:
module and consumer columns were checked in the code at that commit, and PR
states were checked on GitHub the same day. Anything that could not be
checked is marked **Unverified** rather than asserted. One row (#783, hourly
intensity profile) was verified at `d0fb6bb6`, the `main` head this registry's
own branch is based on.

This registry is descriptive, never authorizing. A "Preserved" row is a claim
about code integration, not evidence of a production effect; production
verification remains with the monitor, the funnel report (M1) and the
deployed-checkout checks.

## Status legend

| Status | Meaning |
|---|---|
| Preserved | Implemented and consumed by the current real flow. |
| Degraded | Still exists, but with fewer guarantees than when introduced. |
| Disconnected | Implemented, but no operational flow uses it (or it is switched off in production). |
| Superseded | Correctly replaced by a later implementation; do not recover the original. |
| In recovery | Known gap with an open PR or an agreed recovery action. |
| Parked | Deliberately on hold by operator decision. |
| Unverified | Not checked in the pass that last touched the row. |

## How to use this registry

**Before modifying a module**

1. Find the row(s) for the functionality that module implements or consumes.
2. Note its current consumer and its regression risk. If your change removes,
   renames or bypasses a consumer, the row's status changes with your PR —
   say so explicitly in the PR body.
3. If you are about to build something and no row exists, search the registry
   first: a disconnected or superseded row may mean the capability already
   exists and only needs reconnecting or must not be duplicated.

**When merging a PR**

- Any merged PR that creates, removes, reconnects or supersedes a registered
  functionality updates its row in the same PR (or in a follow-up docs PR in
  the same batch): consumer, status, proof and pending action, plus the
  "last verified" date of the row.
- A PR that supersedes a registered functionality adds the successor PR to
  the row instead of deleting the row. History is the point of the registry.

**Periodic review**

- Re-verify the "Consumer" column against `main` at each milestone (first
  closed PAPER operation, each LIVE phase) and at least monthly: a module
  that still compiles but lost its consumer is a silent regression.
- The five transversal risks in the last section carry their own checks.

---

## 1. Preserved capabilities

Verified against `main` @ `0a179c36` (2026-12-28) unless noted.

| Functionality | Origin PR(s) | Module / file | Current consumer in the real flow | Status | Proof it works | Regression risk | Pending action |
|---|---|---|---|---|---|---|---|
| Wallet Graph (wallet intelligence) | #5 → #57 → #59, quant line #752 | `engine/src/wallet_graph.rs` | `engine/src/strategy.rs` and `engine/src/collector_strategy_input.rs` (StrategyInput build) | Preserved | Unit tests in the module (`#[cfg(test)]`); CI 7/7 on every merge | A StrategyInput refactor could silently drop graph features | None |
| StrategyInput (typed evidence contract) | #58 → #60 → #62 → #65–#70 | `engine/src/collector_strategy_input.rs`, `engine/src/strategy_input_builder.rs`; evidence built by `collector/strategy_evidence.py`, routed by `collector/candidate_discovery.py::assess_candidate` | `engine/src/bin/paper_runtime_daemon.rs` (the PAPER runtime) | Preserved | Collector evidence test suites (`collector/tests/test_strategy_evidence_fields.py` et al.); engine tests | Field added on one side only → evidence reads as absent and candidates die silently | None |
| Dual-RPC quorum / reconciliation | #8 → #18 and later | `collector/provider_pair.py`, `collector/reconcile_provider_quorum.py`, `collector/strategy_evidence.py::execution_provider_quorum` | The candidate evaluation pipeline (`assess_candidate` → `execution_quorum_and_costs`) | Preserved | Production behaviour measured daily (quorum disagreements are a tracked funnel cause) | Raising coverage by weakening the 2-of-2 quorum would degrade it invisibly | None — quorum is not to be relaxed |
| NetEdgeLearner | #31 → #74; quant line #752 | `engine/src/edge_optimizer.rs` (`NetEdgeLearner`), `engine/src/strategy_runtime.rs::learner_edge_for` | `AdaptiveNetEdgeRuntime` in `engine/src/paper_execution.rs` and the PAPER daemon | Preserved (inert by design: returns `None` until a real cohort exists, issue #500) | Unit tests in `edge_optimizer.rs`; accelerated-recalibration invariant tests (#779) | Cohort contamination (see risk R5) would teach it a fictitious edge | Blocked on real outcomes, not on code |
| Walk-forward validation | #40 → #82 | `collector/shadow_walk_forward.py`, `collector/closed_trade_walk_forward.py`, `collector/ohlcv_walk_forward.py`; walk-forward slice in `engine/src/learning_recalibration.rs` | API learning reports (`collector/api.py`, closed-ledger walk-forward) and the #779 recalibration ledger | Preserved | `collector/tests/test_shadow_walk_forward.py`, `test_closed_trade_walk_forward.py`, `test_ohlcv_walk_forward.py` | Using in-sample results as validation would void the guarantee | None |
| Persistent PAPER ledger | #22–#29 and later | `collector/paper_ledger.py`, `engine/src/paper_ledger_client.rs`, `paper_*` schema | PAPER runtime daemon; calibration accounting | Preserved | Ledger idempotency/corruption tests; production ledger reconciles daily (0/30 calibration state is read from it) | Any write path that bypasses the ledger breaks auditability | None |
| Position / account recovery | #24, #27, #39 | `collector/paper_recovery.py::recover_account_snapshot` | `collector/api.py` (account snapshot endpoint, api.py:4218) | Preserved | Module derivation shared with the API snapshot path | Recovery logic drifting from ledger logic → two truths about one account | None |
| Execution cost model | #68, #81 and later | `collector/all_in_cost_model.py`, `engine/src/cost_model.rs`; consumed via `strategy_evidence.py::execution_quorum_and_costs` | Candidate assessment and sizing (cost side) | Preserved as a model; **landed costs still pending** — `paper_attempt_costs` held 0 rows on 2026-12-29 and q=0.10 remains declared, not measured. But the quote-implied half is now **measured** (2026-12-29, `collector/measured_costs.py`, `docs/REAL_COST_PRODUCER_DESIGN.md`): curve all-in round-trip is a deterministic **252 bps** at 0.03 SOL (6,175 continuity-verified quotes; the flat 2.06 % haircut understates it by ~46 bps on every quote); PumpSwap median ≈190 bps with p05 43 / p95 462 bps over 11,517 cost-complete quotes (per-quote figure exists and is the honest input); Jupiter routes unmeasured (0 simulated, transfer-fee complete 2.5 %) | Cost-model tests; localnet roundtrips with measured manifests (batches 50/51/54/56); `test_measured_costs.py` | Treating the modelled haircut as a measured cost in any decision; treating quote-implied cost as landed cost | Close real costs: the authenticated producer now exists for the curve venue (2026-12-29, `collector/real_cost_producer.py`, design P-B in `docs/REAL_COST_PRODUCER_DESIGN.md`): exact unsigned builders, dual-RPC source snapshot, stateful BUY→SELL fork session, detached Ed25519 attestation and HMAC envelope, consumed by the dry shell with `execution_ready` still False until P-D seals manifests into `paper_attempt_costs`; the PumpSwap venue (P-C) landed in the same producer the same day (pool/vault state transitions with fee buckets and signed virtual offset, cross-checked against `quote_pumpswap_round_trip`); the ≥30-manifest measured prior (P-D) follows; future shadow-analysis versions price curve at 252 bps and PumpSwap per-quote, sealed artefacts keep their declared assumptions |
| Anti-wash detection | #713–#716 | `collector/strategy_evidence.py::_wash_trade`, `collector/funding_links_sql.py` | Inside `assess_candidate` evidence assembly | Preserved | `docs/HIGH_CONFIDENCE_WASH_DETECTION.md`; evidence test suites | Loosening the high-precision bar would convert suspicion into false vetoes | None |
| Near-gate prioritization lanes | #717–#754; fast lane 2026-12-28 (census P-2) | `collector/funding_links_sql.py::near_gate_sql`, lanes in `collector/market_observer.py` (hot / near-gate / watchlist / fast / rotation), `collector/fast_lane.py` (promotion arms: proximity ≤3 missing, activity buys_m5≥60, dispersion ≥120 s; cap 6/batch, rotation floor 6), `collector/holder_samples.py`, `collector/candidate_discovery.py` | The collector evaluation pipeline (snapshot refresh allocation; lanes are refresh-only, `assess_candidate` never reads lane membership) | Preserved | Production funnel measurements (batches 36–61 records); `collector/tests/test_fast_lane.py`, `test_fast_lane_claim_integration.py`, `test_market_observer_claim_integration.py`; fast-lane criteria measured on production 2026-12-28 (eligible-set snapshot age at evaluation baseline p50 269 s / p90 6,756 s), `docs/FAST_LANE_BUDGET.md` | Priority lanes starving normal lanes (see risk R4) — the fast lane carries the explicit floor as its mitigation | Periodic starvation check (R4); fast-lane regime remeasurement (promoted snapshot age, rotation freshness) in the daily work cycle |
| Educational prior (shadow only) | #774, fix #777 | `engine/src/edge_prior.rs`, `collector/build_bucket_prior.py` | Shadow surface only (`edge_prior` in calibration payload); authorizes nothing by construction | Preserved (shadow) | `collector/tests/test_edge_prior.py`, `test_edge_prior_integration.py`; production check 2026-12-27: authorization bit-identical with/without prior | Any path letting the prior influence authorization would be circular self-authorization | F4 (real influence) is out of scope unless the operator decides otherwise |
| Accelerated learning recalibration | #779 | `engine/src/learning_recalibration.rs`, migration 163 (`paper_learning_recalibrations`) | PAPER runtime: event trigger every 5 newly sealed real outcomes; result exposed in the calibration payload | Preserved (armed, waiting: 0 outcomes, 0 recalibrations at deploy) | Invariant tests: authorize/not-authorize identical with and without the mechanism (5 scenarios) | A trigger bug re-firing or skipping intervals after restarts (state is restored from the ledger by design) | Fires on its own when outcomes exist |
| AdaptiveNetEdgeRuntime | #752 | `engine/src/strategy_runtime.rs` | `engine/src/paper_execution.rs`, PAPER runtime daemon | Preserved | Engine test suites; soak binaries (`adaptive_soak`) | See risk R2 (consumption check) | Periodic consumption check (R2) |
| Capital Allocation (OOS allocator) | #752 | `engine/src/portfolio_allocator.rs::allocate_portfolio`, `collector/portfolio_allocation.py` | PAPER runtime daemon (daemon:1818 `allocate_portfolio`); runs in shadow while there is no validated edge (multiplier 1.0) | Preserved (shadow behaviour by design) | Unit tests in `portfolio_allocator.rs`; daemon integration points fixed by tests | Allocator output being read as authorization — it can only harden/reduce, never authorize | Periodic consumption check (R2) |
| Execution assessment (unified state) | layer-5 audit line; quant line #752 per operator audit | `collector/execution_assessment.py` (one state enum, per-component origin; unknown mandatory component ⇒ `InsufficientEvidence`) | Execution-readiness / evidence path (`collector/execution_readiness.py`) | Preserved as an assessment layer; `execution_ready=false` until an authenticated producer exists | Module contract tests; readiness stays false in production (verified repeatedly) | Trusting `entry_allowed` without recomputing state from component origins (the module itself forbids this) | Authenticated producer is the roadmap blocker (objective 3) |
| M3 graduated shadow line | #776, #778, #780, #781, #782 | `collector/graduated_shadow.py`, `collector/graduated_shadow_outcomes.py`, `collector/graduated_watchlist.py`, `collector/reception_attribution.py` (migrations 161, 162, 164, 165) | Shadow-only: M3 observation loop, M1 funnel report quality section; `shadow_authorizes=false` by CHECK constraint | Preserved (shadow) | `collector/tests/test_graduated_shadow*.py`, `test_graduated_watchlist*.py`, `test_graduated_shadow_outcomes*.py`; production: window open until 2027-01-03, entries counted toward the operator's 100-entry rule | Shadow results being read as PAPER evidence (see R5) | At 100 shadow entries the operator's rule moves graduated terrain to PAPER |
| Token-2022 support (research routes) | #760 (curve), #765 (PumpSwap localnet) | `collector/token2022_extensions.py`, `collector/token2022_localnet_policy.py`, engine curve manifest path | Localnet/lab validation routes for curve and PumpSwap | Preserved as research support — **not** a mainnet execution authorization | Lab suites (12/12 real mints in batch 54 record) | Confusing lab support with proven mainnet costs/conditions per route | Per-route real cost proof belongs to objective 3 |
| Temporal integrity (T0–T10 anchor registry + ingestion stage census) | batch 26 (registry); latency census 2026-12-28 (this line) | `collector/latency_aggregation.py` (`SPAN_REGISTRY`, `aggregate_ingestion_stages`, `compute_evidence_dispersion`); anchors on `collector_raw_notifications` (migration 166: `decode_first_claimed_at`, `hydration_ready_at`, `decoded_committed_at`; T2 = pre-existing `received_at`); stamps written by `collector/worker.py` (`mark_decode_attempt_started`, decode attempt path); dispersion persisted per evaluation in `paper_candidate_queue.readiness_evidence.evidence_dispersion` by `collector/candidate_discovery.py` (refreshing pieces only: market snapshot, dual-flow latest event, wallet-graph latest event, exit quote; the one-shot launch checkpoint is excluded by design) | Offline census/diagnostics only (`internal_paper_latency_diagnostics` for the decision side); no authorization path reads any anchor | Preserved (observability) | `collector/tests/test_latency_aggregation.py`, `test_excellence_batch26_2026_12_25.py` (registry denominators), worker stamp assertions in `test_worker_config.py`; first regime census 2026-12-28 in the goal's hidden_files (`latency-census-2026-12-28.md`): stage 1 p50 34.2 s / p90 107.6 s (24 h), hydration attempt→fetch p50 11.1 s (pacing-bound), decision-side process sub-second p50 | Dropping a stamp in a worker refactor silently returns a stage to "missing instant" and the census degrades without an error | Re-census in regime after 24 h of anchors; keep stamps when touching the decode attempt path |
| Opportunity age (continuous per-opportunity evidence-age series + executable simultaneity) | latency block 2026-12-29 (objectives 3 and 6) | `collector/opportunity_age.py`; table `collector_opportunity_age_snapshots` (migration 172, `shadow_authorizes` pinned FALSE) | Standalone sampler (CLI `--once` / `--loop`); driven by daily work/monitor, no standing loop deployed yet; no authorization path reads it | Preserved (observability) | `collector/tests/test_opportunity_age.py`; design and definitions in `docs/OPPORTUNITY_AGE.md`; phase-0 baseline (2026-12-29): snapshot piece at evaluation p50 173 s / p90 ~3.9 h, 72.8 % of evaluations past the 75 s freshness gate, executable simultaneity ~0 | Reading a falling age series as an authorization signal — it measures evidence age only | Take snapshots on the daily cadence; judge latency work against the series, not ad-hoc SQL |
| Feed desync episodes + micro-regime degraded observation readiness | #804 (instrumentation, migration 170); degraded micro activation 2026-12-29 (migration 173) | `collector/feed_desync.py` (episode loop + degraded state machine + `read_degraded_micro_state`); design in `docs/FEED_DESYNC_DEGRADED_MODE.md` | Instrumentation: none (record only). Degraded micro: `collector/api.py::_runtime_calibration_status` — only the feeds component of PAPER observation readiness, only while an open episode is `degraded_active` and fresh; the PAPER daemon consumes it via `ready` | Preserved (instrumentation); degraded micro **active** behind `COLLECTOR_FEED_DEGRADED_MICRO_ENABLED` (operator decision 2026-12-29) | `collector/tests/test_feed_desync.py` (state machine: entry/exit/barred/reconciliation), `test_calibration_status.py` (degraded readiness path, stale-row fail-closed); production episodes measured from 2026-12-29 (29 slot_dispersion episodes, all inside the micro envelope) | Reading degraded readiness as evidence authorization — mitigated by construction: `shadow_authorizes` pinned FALSE, evidence quorum paths (`strategy_evidence`, confirmations, execution evidence, holders) never read the degraded state, strict `dual_feeds_healthy` still computed and reported | Daily work judges entries/exits and reconciliation verdicts per regime; the general degraded design (other causes/regimes) stays inactive without a new operator decision |
| Hourly intensity profile (budget redistribution by CET hour) | #783 | `collector/hourly_profile.py` (one versioned multiplier table; daily mean 1.0 — redistribution, not an increase) | `collector/candidate_discovery.py`, `collector/market_observer.py`, `collector/graduated_shadow.py` cycle budgets (verified at `d0fb6bb6`) | Preserved | `collector/tests/test_hourly_profile.py`; PR #783 data base measured on production (7-day candidate/launch distribution by hour) | A future cycle added without wiring the profile silently returns to uniform spending | None |
| Collector memory control | #742 | Hydration caches in the collector (module correspondence **Unverified** in this pass) | Collector worker | Preserved per operator audit; monitor watches container stability | OOM incident closed by #742; monitor exception alerts since | Cache growth regression would lose exactly the most interesting events | Verify module mapping at next registry review |

## 2. Superseded — correctly replaced, do not recover the original

All six pairs verified on GitHub on 2026-12-28: the original is closed and
**not** merged; the successor is closed and merged.

| Original PR | Successor PR | Capability | Note |
|---|---|---|---|
| #505 | #506 | Prioritize PAPER exit quotes for positions with persisted exit intent | Same title; successor carries the work with added guarantees |
| #651 | #653 | Durable attempt-to-outcome traceability (original: dual-RPC confirmed-not-landed proof) | Successor closes the traceability loop |
| #657 | #658 | Decision / localnet-intent / execution lifecycle diagnostics | Successor separates the three lifecycles |
| #684 | #686 | Persist finalized ranges and verify mirror prefixes | Successor is the merged form |
| #693 | #688 | CurveMirror research-epoch bootstrap | Successor (#688) is the merged form; the epoch bootstrap was **executed on real data on 2026-12-29** (research runtime, anchor slot 487187217; issue #696's premise is now satisfied — see `docs/CURVE_MIRROR_RESEARCH_CLOSURE.md`) |
| #729 | #731 | Android operational dashboard → authenticated PAPER controls and live runtime heartbeat | Successor is the merged form |

## 3. In recovery — useful capabilities not yet in `main`

PR states verified on GitHub on 2026-12-28 (all still open).

| PR | Capability | State today | Registry finding | Agreed action |
|---|---|---|---|---|
| #690 | Dynamic ATA rent reserve (owner program, Token-2022 extensions, real account size, dual-RPC agreement; recoverable rent ≠ economic loss) | **Recovered 2026-12-28 via #787** (merge `5c65f895`, deployed and verified in production); #690 closed as superseded | In `main`: `collector/pump_ata_rent.py` (sizing + dual-RPC, cached per account size) feeds the batch-26 `economic_contract` measured path on both the curve and PumpSwap routes (PumpSwap keeps its own accounting fields); venue components expose the reserve as capital (`rent_and_ata_reserve_lamports`, `cash_required_total_lamports`), never as cost/PnL; measured provenance re-derives in `execution_venue` or fails closed | Done. Watch: the legacy fixed constants (2,039,280) remain only as conservative fallbacks — production measurement showed both RPC providers agreeing on lower current rent values (767,350 for a 170-byte Token-2022 ATA), so unmeasured paths over-reserve, never under-reserve |
| #496 | Bound operational data and container log growth | Open (`feat/operational-data-retention`) | **Partially superseded**: the Docker log bounds (json-file 20m × 5) are already in `main` via #554 (commit `896127a3`, verified in `deployment/docker-compose.yml` `x-logging`). What remains of #496 (notification-retention documentation and any residual pieces) is **Unverified** against `main` | Audit the remainder of #496 against `main` and `docs/DATA_RETENTION.md` / #734 retention, then close or reduce the PR; never delete ledger, attempts, outcomes or cost/execution evidence to gain space |
| #698 | Jito paired landing calibration with temporal integrity (randomized pairs, dual-RPC confirmation, sealed immutable results, multiple-comparison control) | **Integrated 2026-12-28 via #792** (merge commit `51cde6d`, deployed inert and verified in production); #698 closed as superseded | In `main`: `collector/jito_landing_evidence.py`, `collector/jito_experiment_collector.py`, `collector/jito_experiment_scheduler.py`; migration **167** applied in production with both experiment tables empty (0 assignments, 0 observations). Scheduler opt-in (`COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED`, default false) and **not enabled in production**: no execution adapter exists, so assignments cannot complete and the paired sample remains **0 pairs**. Research only: no execution consumer, no send-policy effect | Keep as independent research; do not change send policy until a real paired sample exists (sufficiency criteria in `docs/JITO_LANDING_EVIDENCE.md`: ≥100 complete pairs per stratum, all gates green) |
| #501 | Replay diagnostics with explicit PASS / FAIL / UNKNOWN semantics (a replay full of confirmed events does not prove costs, executable depth, holders, absence of wash, exit quote or net edge) | **Recovered 2026-12-28 via #793** (merge commit `fceaebec`); #501 closed as superseded | The substance was already in `main` via the direct commit `fdbd23e4` (2026-12-14, the same day the PR opened): `collector/replay_features.py`, `collector/market_replay.py` and their tests verified byte-identical to the PR head, and the Rust `diagnose_entry_gates` in `main` is a later, finer version than the PR's. What was missing landed in #793: `collector/tristate_verdict.py` as the single source of the PASS/FAIL/UNKNOWN semantics with a mandatory reason; `rust_gate_diagnostics` with an explicit per-gate reason in `replay_features.py` (`rust_gate_status` derives from it, no parallel validator); tri-state `profitability_gate` + `profitability_gate_reason` in `market_replay.py` and `strategy_research.py`, so incomplete samples and unresolvable evidence read UNKNOWN with the missing piece named instead of a false FAIL. Diagnostics/research only: no worker/API consumer, no deployment, `rust_entry_eligible` remains always False | Done. Keep the tri-state semantics in diagnostics and research tools; never as an authorization path |
| #414 + #490 | Strict simulated execution evidence gate (#414) + recomputable stateful execution evidence (#490) | **Consolidated 2026-12-29 via #803** (merge commit `72d2aa3`); #414 and #490 closed as superseded | In `main`: `collector/mainnet_execution_evidence.py` — one frozen `MainnetExecutionEvidence` contract with two independent verdicts, `localnet_paper_validated` and `mainnet_execution_ready`; each assessor hard-codes the other domain's flag to False and there is deliberately no combine API, so neither verdict can elevate the other. It composes the base validator already in `main` (`collector/execution_readiness.py`, manifest v1, via #420) instead of duplicating it, and adds #490's trust layer adapted to manifest v1: serialized-transaction account reconstruction (legacy + v0/ALT; every reconstructed key must be a subset of the leg snapshot, fee payer = snapshot owner), dual source-snapshot attestations bound to both digests, and a detached Ed25519 simulator attestation verified against the operator trust anchor `PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY` (no anchor configured → fail-closed). `collector/stateful_evidence_dry.py` runs through the consolidated contract, pins no-anchor (does not even read the env anchor) and never authorizes. Since 2026-12-29 a producer exists that satisfies the contract (`collector/real_cost_producer.py`, curve venue first): typed in-process evidence, dual source-snapshot attestations, simulator attestation under the operator anchor, HMAC envelope at rest. It is consumed only through the dry shell's producer entry point, which reports the internal verdict but keeps `execution_ready` False until P-D; no production decision path invokes it | Done. Keep the two verdicts strictly separate — never introduce a combine/mixing API. The producer is validated in dry mode under the contract in `docs/MAINNET_EXECUTION_EVIDENCE.md`; connecting any producer verdict to a live decision path remains a separate operator decision, and `mainnet_execution_ready` authorizes nothing by itself |
| #756 | Muse Research Bridge (read-only: health, capabilities, metrics, opportunities, trades, data quality; HMAC, anti-replay, query limits) | Draft, open | Not active. Security note: the documented SSH identity for operations belongs to the Docker group and must **not** be reused as the bridge identity | Complete integration only with a new restricted identity, independent secrets and least privilege; activation is a separate operator decision |
| #763 | PAPER/LIVE trade-close notifications via ntfy | Draft, open | Incomplete per operator audit: event table exists; publisher, dispatcher, transactional outbox, retry worker and integration tests still pending | Complete the full chain before calling notifications done |
| #764 | Liquidity Hub, manual mode | Draft, open | Partial (analysis and source modules) | Complete as manual analysis/management only: no deposits, withdrawals or autonomous reinvestment |
| #499 | Isolated Rust Yellowstone mainnet shadow observer (receive/decode latency, slot evolution, payload completeness, p50/p95/p99, stream health) | Draft, open | A second permanent consumer is not justified yet; a Yellowstone ingestion/diagnostics line already exists in the collector | Benchmark against the existing line on the same event set; merge only if it shows a measurable advantage that pays its CPU/memory/maintenance cost |
| #767 | Perps module (Hyperliquid perps; `execution_ready=false`) | **P1 in production collecting + phase-2 shadow runtime implemented 2026-12-28** (operator decisions 2026-12-28 21:40/22:16/23:25 CET) | P1 live: `collector/perps_collector.py`, migration **168** (mode row enabled at deployment; real BTC/ETH/SOL/HYPE snapshots/funding/L2 growing, health rows ok). Phase 2: shadow strategy runtime over collected data only — migration **169** (`perps_shadow_mode` seeded disabled with own risk caps + domain kill switch, `perps_shadow_positions`, `perps_shadow_outcomes` with `shadow_authorizes` pinned FALSE), `perps_strategy.py` (F5 premium reversion, F3 funding contrarian, F1 momentum as control only), `perps_position.py` (isolated-margin mirror), `perps_shadow.py`, `perps_learner.py` (pre-registered promotion gates: n≥30 across ≥2 windows, NW LCB95 net R > 0, PF ≥ 1.35, DD ≤ 15R, zero liquidations) behind `COLLECTOR_PERPS_SHADOW_ENABLED` (default off) plus the mode row; P1 collecting and shadow running live since 2026-12-28. Competitive design in `docs/PERPS_COMPETITIVE_SYSTEM_DESIGN.md`; promotion-gate surface: `collector/perps_cohort_report.py` (read-only CLI over sealed outcomes). Aggressive shadow variant (operator order 2026-12-29; migration **171**): `variant` axis on positions/outcomes, F5/F3 aggressive entry bands (z ≥ 1.5; funding pct ≥ 95 / ≤ 5) at a 2x tier in separately-bucketed cohorts under the identical promotion gates and shared domain caps/kill switch, F1 control without an aggressive arm, collection/shadow cadence 120 s with the realized-vol step derived from real snapshot spacing. No keys, no orders, no ledger; nothing reads the perps tables on an authorization path | Cohort accrues in shadow; F4 (OI-confirmed momentum) design-only until ≥30 days of OI history. P4 (testnet) still requires its own operator decision (prior mainnet deposit, with his yes at the moment); P5 untouched |

## 4. Parked

| PR | Capability | Decision |
|---|---|---|

## 5. Known disconnected item

| Functionality | Origin PR(s) | Module / file | State | Finding | Pending action |
|---|---|---|---|---|---|
| CurveMirror (mirror engine, journal/snapshot/checkpoint, epochs) | #674–#697; epoch bootstrap #688 | `engine/src/curve_mirror.rs`; daemon integration in `paper_runtime_daemon.rs` (`build_curve_mirror_observation_if_valid`) | **Research closed 2026-12-29** (see `docs/CURVE_MIRROR_RESEARCH_CLOSURE.md`) | The 2026-12-29 research closure executed the machinery on real chain data: a real epoch was bootstrapped in production (runtime `curve-mirror-research-2026-12-29`, anchor slot 487187217, dual-provider finalized witness, `safe_prefix_valid=true` at the anchor, `consumer_authorized=false`) — the first non-fixture epoch in the system's history. The checkpoint-advance path was then run end-to-end and stopped, fail-closed by design, at terminal decode: `collector_raw_notifications` covers only followed mints (~0.6 % of Pump transactions; 0 rows for the measured range's 739 transactions), and the journal's only writer (the daemon feed) is sealed because migration 142 forces `consumer_authorized=FALSE` by CHECK on both tables — no code path enables it. Mirror-vs-quote parity is N=0 by construction (0/200 sampled observations carry mirror payloads). What lives in production remains the derived curve observation of batches 55/57 (`collector/curve_market_observations.py`) | Archived as closed research — **operator decision taken 2026-12-29 (Option A: archive, definitively)**. No consumer and no ingestion expansion. The research epoch remains in the database untouched as an inert artifact. Reopening would require a new explicit operator decision for BOTH a consumer-authorization migration (feed in shadow first) AND a funded program-wide dual-ingestion expansion; neither is implied by this closure. Decision recorded in the closure document |

---

## 6. Transversal regression risks (standing watch)

From the operator's 2026-12-28 audit. Each risk names its check; the check
runs at the periodic registry review and whenever a PR touches the area.

### R1. Duplication of evidence mechanisms

Several generations of quote, cost and execution validators coexist.
Check: for each evidence concept (quote validity, cost, execution state)
name the single source of truth in this registry; a PR that introduces a
parallel validator for an existing concept must state why the current one
cannot serve, or consolidate. Closed case: the #414 + #490 consolidation (section 3), landed 2026-12-29 via #803 as the single `MainnetExecutionEvidence` contract, which composes the existing base validator instead of duplicating it.

### R2. Metrics disconnected from decisions

A module can produce a score that nobody consumes, is consumed at the wrong
moment, without provenance, after expiry, or that lets a research signal
modify a decision it is not authorized to modify.
Check: periodically verify that the five quant lines of #752 are still
consumed in the effective PAPER decision flow — NetEdgeLearner
(`edge_optimizer.rs` → `strategy_runtime.rs`), AdaptiveNetEdgeRuntime
(`strategy_runtime.rs` → `paper_execution.rs` / daemon), Wallet Intelligence
(`wallet_graph.rs` → StrategyInput build), Execution Intelligence /
assessment (`execution_assessment.py` → readiness path), Capital Allocation
(`portfolio_allocator.rs` → daemon, shadow while no validated edge).
Last verified: 2026-12-28, all five consumed (see section 1 rows).

### R3. Migration incompatibility

The migration sequence is long and still growing.
Check: order and dependencies, idempotency, concurrent indexes, recovery
after interruption, runtime, and API/collector/Rust compatibility follow
`docs/MIGRATION_NUMBERING.md`; long-running migrations must be registered
for the deploy budget (lesson of migration 159). The M3 sequence 161–165
must stay intact and ordered.

### R4. Infrastructure overload and lane starvation

Prioritization lanes are numerous.
Check: priority lanes must demonstrably not starve normal lanes, and
polling pressure must not become a new source of event loss. Measured in
the funnel report (M1) and the monitor; any new lane ships with its
starvation bound stated in its PR.

### R5. Learning integrity — never mix the four kinds of outcome

Hypothetical labels (shadow outcomes), simulated PAPER results, reconciled
PAPER results and on-chain confirmed LIVE results are different populations.
Mixing them would teach the system a profitability that does not exist.
Check: every outcome store declares its population (`cohort_source`) and
whether it can authorize (`shadow_authorizes=false` pins in migrations 161
and 162 are the pattern); the educational prior never enters the
authorizing learner; shadow populations never enter the real cohort.

---

*Registry created 2026-12-28. Rows carry their own verification basis;
production-state findings cite the 2026-12-28 scope audit
(`alcance-objetivos-2026-12-28`) where they were not re-measured in the
creating pass.*
