# Parallel quantitative competitiveness integration — 2026-12-26

## Scope and evidence standard

Repository-level implementation on `audit/parallel-quant-competitive-workstreams`. No VPS/production inspection or deployment was performed. Muse-owned PRs/branches were not modified. No signing, transaction construction or broadcast was enabled. This integration is limited to the candidate-decision and PAPER research path.

## End-to-end wiring

The five workstreams now converge in the Rust candidate-preselection path. The combined evidence is persisted in the candidate observation as `quant_pipeline`, alongside the existing latency, strategy-input, quote, wallet and risk evidence.

### 1. NetEdge Engine — calibrated exit-risk EV

- Added `ExitOutcomeEstimate` and `expected_net_outcome` to `engine/src/cost_model.rs`.
- Added a read-only authenticated API `GET /internal/v1/paper/accounts/{account_id}/exit-reliability`.
- The endpoint groups terminal PAPER exit-intent outcomes by the same regime/setup bucket used by the learner. A closed position with a reconciled intent is a success; an open position whose exit intents are all terminally failed, with no reconciled or nonterminal intent, is a failure; open positions without intents, active intents and inconsistent cases remain censored.
- Rust calibration uses a one-sided 95% Wilson lower confidence bound. It requires at least 50 resolved positions and censoring no greater than 20%; otherwise the probability remains unavailable.
- The candidate path computes probability-weighted EV from expected gross edge, the maximum available fresh round-trip cost across the quote assessments, a conservative full-notional loss for failed/unsellable exits (`-1.0)), and the existing minimum-net-edge uncertainty buffer. The failed-exit scenario applies a full-notional loss plus the quoted all-in round-trip cost as a conservative cost proxy; it is not presented as a measured failed-transaction cost.
- A calibrated non-positive EV rejects the candidate. A positive EV applies the empirical exit-probability LCB as an additional position-size multiplier.
- Important semantics: this is **PAPER exit-intent reliability**, not on-chain fill/landing probability. The model is not used to claim LIVE execution readiness. If evidence is missing or censored, the new overlay stays unavailable and the existing strategy/quote/risk gates remain in force.

### 2. Execution Intelligence — decision-path trace

- Existing persisted p50/p95/p99 latency segments (event→decode→evidence→decision→quote), venue coverage and quote freshness remain connected to candidate evidence.
- The new `quant_pipeline` is persisted with the same candidate decision, so latency/quote evidence can be correlated with the NetEdge and allocator verdict.
- Still open: durable per-provider freshness SLO history and explicit Collector→Rust transport-hop spans.
- Submit/landed latency remains unavailable while there is no transaction sender. No quote is described as a fill.

### 3. Wallet Intelligence — source-aware graph and anti-wash inputs

- Fixed the Rust graph helper's deduplication semantics: canonical event volume is counted once while each independent provider attestation is retained; a duplicate signature/event mapped to a conflicting relationship fails closed.
- The active candidate path continues to consume the collector's persisted graph/funding/flow evidence through the versioned strategy-input envelope and existing on-chain-flow/rug-pull gates.
- The Rust graph helper is not the collector's primary persistence path; its correction does not replace or claim to modify the collector SQL ingestion. Relationship evidence is not proof of common beneficial ownership.

### 4. Quant Validation — OOS evidence contract

- `collector/closed_trade_walk_forward.py` now exports the chronological, disjoint-fold selected OOS series with position identity, regime/setup, close timestamp, realized net return, sealed gross return and sealed all-in cost fractions.
- Gross minus all-in cost is checked against realized net return. Rows without verified sealed manifest values carry missing cost fields; the Rust allocator rejects incomplete series.
- Added authenticated read-only API `GET /internal/v1/paper/accounts/{account_id}/quant-research-evidence`, including the earliest selected OOS timestamp.
- The API is bounded to 3,000 eligible ledger rows. If the limit is exceeded, it returns `row_cap_exceeded` with no partial series; truncated OOS samples are never allocated.
- Existing walk-forward graduation gates remain authoritative: reconciled OOS sample, profit factor, drawdown, HAC LCB, fee drag and regime coverage. Sample size alone never graduates.

### 5. Capital Allocation — candidate sizing integration

- The Rust candidate path fetches the OOS series, per-bucket exit-reliability cohorts and strategy-health status at most once per candidate cycle.
- Before walk-forward graduation, the allocator is explicitly `shadow_only_not_graduated`. This avoids a circular freeze that would prevent PAPER from collecting the evidence required for graduation; existing hard per-trade/account risk caps continue to apply.
- Once the OOS report is `reported` and graduation passes, the Rust allocator recomputes stressed OOS returns, HAC edge, drawdown, loss streak and positive-regime count, then applies current health, regime, provider agreement, feed gap, volatility, indicator conflict, daily loss and risk constraints.
- Each OOS trade must have a calibrated exit-probability LCB for its own regime/setup bucket, computed from an authenticated exit-reliability snapshot strictly before the first OOS timestamp. The cutoff is part of the signed request path; positions created after the cutoff and exit-intent state changes after the cutoff are excluded or treated as censored. This prevents using OOS outcomes to calibrate their own failure probability. The allocator adjusts every OOS outcome for the probability of successful exit and a full-notional loss plus quoted-cost proxy on failure, then applies the 1.5x cost stress. Missing bucket calibration blocks allocation rather than silently treating failed exits as zero loss.
- A positive allocation produces a strategy-level SOL cap that is applied to candidate sizing. If the graduated allocator blocks or the evidence is inconsistent, the candidate is rejected.
- This remains PAPER-only. It does not relax account risk limits or authorize LIVE.

## Validation and current status

- Added unit tests for Wilson calibration boundaries, expected-net outcome weighting, exit-reliability parsing, OOS series reconciliation, allocator cap application, high-volatility/health rejection and ungraduated shadow-only behavior.
- Added PostgreSQL/API integration tests for authenticated exit-reliability and quant-research endpoints, including empty evidence remaining unknown.
- The first CI pass exposed two incorrect test boundary expectations (49+1 is 50 resolved; a 20% censor rate is allowed). Those assertions were corrected. The subsequent CI run must complete successfully before merge; do not infer success from the previous run.
- CI has not yet been confirmed green for the latest head. Keep PR draft until all required jobs pass and review the final diff.

## Non-negotiable gates

No VPS/Termux work, deployment, signing, broadcast, live sender, risk-limit increase, production strategy promotion or LIVE activation. Keep `execution_ready=false`. Missing or censored evidence remains unknown, never zero. No merge until CI and code review are complete.
