# Parallel quantitative competitiveness audit — 2026-12-26

## Scope and evidence standard

Static repository audit of the current `main` source and docs, followed by isolated changes on branch `audit/parallel-quant-competitive-workstreams`. This is not a VPS/production inspection. No runtime metrics, profitability, OOS pass, or deployment status are inferred from source code. Muse-owned PRs were left untouched.

## Executive status

| Workstream | Existing capability | Material gap / risk | Work started in this branch |
|---|---|---|---|
| NetEdge Engine | Round-trip cost breakdown, quote freshness, cost stress, closed-trade HAC learner | The simple gross-edge gate does not model probability of successful exit or explicit failed/unsellable outcome in expected value | Added a research-only probability-weighted EV primitive with strict input validation and tests; not wired into production |
| Execution Intelligence | p50/p95/p99 event→decode→evidence→decision→quote telemetry and venue coverage | Submit/landed execution latency is not measurable while there is no sender; per-provider freshness SLO history and collector→Rust hop decomposition remain gaps | Audited and documented boundaries; next work is provider-specific time-series and transport-hop attribution, not fabricated submit metrics |
| Wallet Intelligence | Time-aware graph, provider evidence fields, funding/cluster relations and dual-source evidence in collector | In-memory graph dedup keyed only by signature+event index drops a second provider's attestation, reducing independent-source provenance | Fixed canonical-event vs provider-attestation deduplication; canonical event volume is counted once while each provider's evidence is retained; added regression tests |
| Quant Validation | Chronological walk-forward report, compounded OOS drawdown, HAC LCB95 and fail-closed graduation verdict | A code gate is not proof of a qualifying real closed-trade cohort; the audit records no such cohort as established | Preserve existing gates; explicitly keep sample/edge claims unproven until real reconciled OOS evidence is supplied |
| Capital Allocation | Rust allocator with OOS, PF, drawdown, risk, reserve, health and regime constraints | Allocator/apply functions appear only at definitions and unit-test call sites in `engine/src/strategy_runtime.rs`; not proven in production candidate sizing | Marked as integration blocker; next step is a shadow-only orchestration adapter and end-to-end tests, never a production sizing change without validation |

## Detailed findings

### 1. NetEdge Engine

`engine/src/cost_model.rs` contains an all-in round-trip cost model and `net_edge_clears`, which compares gross edge with costs plus a fixed strategy buffer. `engine/src/edge_optimizer.rs` learns from closed, sealed net outcomes and uses a HAC lower confidence bound.

Gap: an opportunity with attractive conditional upside can still have negative expected value when exit probability is low or failed exits are severe. The existing cost gate does not itself encode those mutually exclusive outcomes. A probability estimate must be calibrated from chronological, size-specific exit evidence; it must never be invented from a heuristic.

Change: added `ExitOutcomeEstimate` and `expected_net_outcome` to `cost_model.rs`. It calculates:
`p_exit × (gross_return_if_exited − all_in_costs) + (1 − p_exit) × failure_net_return − uncertainty_buffer`.
Inputs are bounded and non-finite/invalid values return `None`. Failure outcome must be non-positive and must already include costs incurred in the failed-exit scenario. Tests cover weighting, invalid probabilities and unsellable-risk penalty.

Safety: research primitive only; not wired into entry authorization or learner. It must not be consumed by production until exit-probability and failure-loss calibration have independent chronological evidence.

### 2. Execution Intelligence

`collector/audit_observability.py` already exposes stage latency percentiles, venue quote coverage and DB SLO shaping; `docs/CHATGPT_AUDIT_VERIFICATION_2026-12-19.md` records event→decode→evidence→decision→quote coverage. Missing/negative samples are excluded and named, not clamped.

Material gaps: collector→Rust transport-hop breakdown and per-provider freshness SLO history are not established in the audit. Submit/landed latency cannot be reported as a measured metric when no transaction sender is active. Quote availability is not fill probability; simulation is not landed execution.

Next implementation: persist provider-specific heartbeat/freshness observations as a bounded time series; add monotonic-clock hop measurements only when clock domain/boot identity permits valid subtraction; expose p50/p95/p99 and sample/exclusion counts. Keep submit/landing fields explicitly unavailable until a separately authorized execution path exists.

### 3. Wallet Intelligence

`engine/src/wallet_graph.rs` previously deduplicated by `(signature,event_index)` before retaining the second provider's evidence. This meant a matching observation from another provider could be discarded from the graph's evidence list, even though provider identity is part of the evidence model.

Change in this branch: canonical event identity and provider-observation identity are now tracked separately. The canonical relationship and amount contribute once to edge totals; each independent provider attestation is retained without double-counting event volume. A duplicate canonical event that maps to a different relationship fails closed. Regression tests cover second-provider retention and conflicting duplicate relationships.

Remaining: bounded multi-hop funding clusters, source-coverage-aware confidence, evidence expiry/decay, and high-precision coordinated wash-cycle classification. Graph edges remain observed evidence, not proof of common beneficial ownership. The collector backlog already identifies these gaps; do not lower existing gates.

### 4. Quant Validation Framework

`collector/closed_trade_walk_forward.py` and the 19-Dec audit document describe chronological OOS evaluation, compounded-equity drawdown, HAC LCB95 and fail-closed graduation gates (including minimum reconciled OOS sample, profit factor and drawdown). The report must distinguish `insufficient_data` from `failed`; synthetic virtual-lab rows are not realized market outcomes.

Gap: source-level gates do not establish that PumpPilot currently has a qualifying real, closed, reconciled OOS cohort. Production/PAPER data availability and sample sufficiency must be measured from immutable evidence before any strategy claim. Continue including failed, reverted, censored and unsellable outcomes; preserve a no-trade baseline and multiple-testing controls.

Next: add a reproducible manifest for every study (commit, dataset hash, source coverage, period, feature schema, cost-model version, exclusions, fold boundaries and config hash), and run the same study twice to verify deterministic results. Keep final holdout untouched.

### 5. Capital Allocation

`engine/src/portfolio_allocator.rs` defines a conservative PAPER allocator with HAC edge evidence, risk, drawdown, fee drag, reserve and regime controls. Static search of `engine/src/strategy_runtime.rs` found `allocate_paper_portfolio` and `apply_paper_portfolio_allocation` definitions plus unit-test references, but no production caller in that file. Therefore the existence of allocator code must not be represented as active capital allocation.

Next: trace all candidate/position entry paths and create a shadow allocation decision record from fully closed OOS strategy evidence. Add tests proving caps, reserves, correlations, stale data and insufficient samples cause abstention. Only after parity/replay and PAPER validation should a reviewed integration route allocation into PAPER sizing; never let the allocator increase hard risk limits.

## Branch changes

- `engine/src/wallet_graph.rs`: provider-attestation preservation and conflicting-event fail-closed behavior; regression tests added.
- `engine/src/cost_model.rs`: probability-weighted expected-net-outcome research primitive; validation tests added.
- These source changes have not been compiled or run in this environment. CI must verify them before merge.

## Required next steps across the five workstreams

1. NetEdge: add calibrated probability/failure-loss datasets by size, venue and regime; compare EV predictions with realized reconciled outcomes.
2. Execution: persist provider freshness history and collector→Rust stage spans; do not invent submit/landed metrics.
3. Wallet: multi-hop graph evidence with bounded time/slot windows, provenance coverage, expiry and labelled precision/recall evaluation.
4. Validation: immutable dataset manifests, deterministic replay, walk-forward folds, locked OOS and no-trade baseline.
5. Capital: wire a shadow allocator to the actual candidate orchestration path, with end-to-end tests and no change to hard caps.

## Non-negotiable gates

No VPS/Termux work, deployment, signing, broadcast, live sender, risk-limit increase, production strategy promotion or LIVE activation. Keep `execution_ready=false`. Do not modify Muse-owned branches/PRs. Run CI and review test evidence before proposing merge.
