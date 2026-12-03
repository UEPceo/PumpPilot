# PumpPilot — Strategy Edge Research and Improvement Plan

Status: research plan; paper-only. No strategy is approved for live execution by this document.

## Objective

Identify whether any Pump.fun/Solana entry-and-exit policy has a repeatable positive net expectancy after realistic execution costs. Improve the decision policy only when an experiment demonstrates incremental out-of-sample value over the frozen baseline.

A successful build, synthetic soak, indicator score, win rate, or in-sample return is not evidence of profitability.

## Current evidence and limitations

1. The current `adaptive_soak` binary is a synthetic prequential experiment. It generates two setup cohorts with deliberately reversed synthetic edges across two regimes, uses fixed synthetic return magnitudes plus deterministic noise, and applies assumed slippage/fees. It verifies learner mechanics and accounting, not Pump.fun market prediction.
2. The current seven-stage strategy decision pipeline documents integrity, token risk, organic demand, price confirmation, strategy health, account risk and exitability/cost. Its own status states that the complete immutable-observation entry evaluator, executable quote orchestration, on-chain depth and reliable OHLCV reconstruction are not fully connected.
3. The indicator engine has a multi-indicator feature set, but indicators are correlated transformations of price/volume and must prove incremental predictive value against simple baselines.
4. Existing one-minute GeckoTerminal OHLCV is not a substitute for transaction-level executable prices, short-interval candles, or size-specific sell quotes. Short bars must not be fabricated from periodic DEX snapshots.
5. The swap decoder/reconciler work is not yet validated end-to-end. Token-side balance deltas alone do not establish quote amount, execution price, fees or per-instruction attribution when several swaps share a mint.
6. Existing synthetic 10k/50k/100k runs must remain labelled synthetic. No real-market profitability claim is permitted until timestamped market data and execution assumptions are independently validated.

## Baseline paper-account export (implemented; execution not yet run)

A read-only exporter is available as `collector.paper_attribution`. It joins closed/open positions to their original decisions and fill ledger, preserves the opportunity denominator from `paper_strategy_observations`, and summarizes counterfactual shadow labels separately by horizon and decision action.

Run it from the repository root with a database account restricted to SELECT:

```bash
DATABASE_URL="$PUMPPILOT_READONLY_DATABASE_URL" \
  python -m collector.paper_attribution \
  --account-id "$PAPER_ACCOUNT_ID" \
  --output paper-attribution.json
```

The report checks that each closed position's realized PnL matches the sum of its sell-fill realized PnL, reports fee and slippage fields, and flags mismatches instead of repairing them. Shadow returns are never included in realized PnL, win rate or profit factor.

Exit-intent provenance update (2026-12-03): migration `035_paper_exit_attribution.sql` adds nullable `paper_fills.exit_reason` and bounded `exit_context` JSON for sell fills. The collector validates a closed vocabulary of exit intents and persists the context in the same transaction as the sell fill; invalid values fail before any ledger mutation. Existing and runtime-originated exits without an explicit reason remain NULL/unknown rather than being inferred. The read-only exporter now reports negative realized sell-fill PnL by recorded exit intent, while explicitly labelling this as intent distribution—not causal root-cause attribution. The Rust `PaperCloseRequest` now carries a typed optional exit reason through the authenticated ledger payload. Existing close callers still pass `None`; the adaptive supervisor does not yet initiate a close or supply a verified reason, so its exits remain NULL/unknown. The taxonomy is a record of explicit exit intent only, not causal loss attribution. PostgreSQL CI validates migration, persistence, idempotency and rejection paths; the exporter remains read-only and still needs a run against a configured account.

## Quantitative engine and integration audit (implemented as research groundwork)

- Added `engine/src/statistics.rs`: chronological Newey-West/Bartlett HAC standard error and finite-sample Student-t lower confidence endpoint, with unit tests for invalid samples, constant returns, serial correlation and uncertainty.
- `engine/src/edge_optimizer.rs` now uses the HAC estimator instead of an iid normal standard error when screening closed-trade net edge.
- Added `docs/INTELLIGENCE_INTEGRATION_AUDIT.md` with the static connectivity matrix and the complete candidate-to-learning contract.

Static audit finding: the paper supervisor restores and refreshes learner history and monitors open positions, but it does not currently call the Rust candidate-entry evaluation path or persist candidate decisions from a live candidate feed. It computes indicator summaries for open positions but calls the market-only controller, not the indicator-learner position method. Wallet graph and launch-feature helpers have no production caller verified. Therefore the components are not yet fully integrated into one autonomous intelligent loop.

## Replay integrity correction

The replay candidate builder previously used the future exit snapshot's liquidity as an entry filter and rejected candidates when any future mark-path gap exceeded the configured threshold. Both conditions leak information that is unavailable at entry and can create survivorship bias. Entry eligibility now checks only the historical lookback and entry-time liquidity. Future exit liquidity remains an exit-time impact input; future path gaps mark the candidate as unresolved and the simulator excludes it from completed-trade profitability metrics. Walk-forward training eligibility fails closed if unresolved exit-data candidates are present. A dedicated regression test covers future liquidity collapse, and the gap test now verifies that the entry is retained but its outcome is marked incomplete.

## Phase 0 — Freeze and reproduce the baseline

Deliverables:
- Pin a baseline commit, configuration, feature schema, strategy thresholds, cost model and dataset version.
- Export a deterministic run manifest with commit SHA, data source/provenance, time range, opportunity count, exclusion counts, fee/slippage assumptions, random seed (synthetic only), and model/config hashes.
- Produce per-trade and per-opportunity records: decision timestamp, features available at decision time, gate outcomes, strategy family, entry/exit timestamps, entry/exit quote evidence, token quantity, quote quantity, fees, priority/network costs, slippage, realized net PnL and reason for exit/rejection.
- Report performance by token age, liquidity band, volatility, demand cohort, strategy family and market regime. Include all rejected candidates for counterfactual analysis, without treating their hypothetical returns as executable profits.

Acceptance:
- Repeated replay of the same manifest is deterministic.
- Every trade can be reconstructed from timestamped evidence.
- Missing execution evidence is explicitly marked and excluded from realized-profit claims.
- Baseline is frozen before candidate experimentation.

## Phase 1 — Data integrity and executable market replay

Build the research dataset before tuning the strategy.

Required event provenance:
- Preserve raw transaction, signature, slot, block/transaction ordering, outer/inner instruction index, stack height, program ID, instruction bytes, logs, pre/post token balances, pre/post lamport balances and provider provenance.
- Decode against version-pinned program IDLs and deployment/program versions.
- Reconcile swap token quantities and quote-side quantities against transaction balance changes and account ownership. Attribute fees, rent, WSOL wrapping/unwrapping, Token-2022 transfer fees and priority/network fees separately.
- Quarantine ambiguous multi-swap transactions, missing balances, inconsistent providers, failed transactions, unknown instruction layouts and unresolved quote-side deltas.
- Never treat instruction limits (min output/max cost) as actual fills.
- Never infer quote amount from a generic wallet SOL delta if it includes fees, rent, unrelated transfers or multiple swaps.

Market replay requirements:
- Build chronological pool/token state from verified swaps and liquidity events; handle slot ordering, duplicate signatures, forks/reorgs and missing data.
- Calculate short bars (e.g. 5s/15s) only from reconciled, ordered swap events with quote/token quantities and timestamps/slots. Record sample count, gaps, source and completeness. Do not emit a bar if required fields are missing.
- Obtain size-specific buy and sell quote/depth evidence or conservatively model AMM reserves with validated pool state. A mid-price or last trade is not an executable quote.
- Include dead launches, failed launches, rugs, stale feeds, provider outages, unsellable tokens and delisted pools. Avoid survivorship bias.
- Separate observed market price from executable paper fill. Apply spread, AMM fee, Token-2022 fee, priority cost, price impact, slippage, latency and failed/reverted transaction assumptions.
- Persist dataset version and immutable source references for every replay.

Acceptance:
- Independent reconciliation checks agree on supported events.
- Data gaps and ambiguous events fail closed.
- Short-interval bars have no fabricated values and can be regenerated deterministically.
- A paper fill requires valid entry and exit evidence at the intended size; otherwise mark unfilled/unknown, not a profitable exit.

## Phase 2 — Diagnose loss attribution

Before changing the strategy, classify baseline losses into:
- Bad token selection / structural token risk.
- False organic-demand signal / wallet concentration / wash activity.
- Entry timing (too early, late chase, failed breakout, weak pullback).
- Exit policy (stop too wide, stop too tight, late exit, time decay, failure to protect gains).
- Liquidity and execution (impact, spread, failed sell, stale quote, priority delay).
- Data integrity / stale or conflicting providers.
- Strategy-regime mismatch.
- Position sizing / portfolio correlation / overexposure.

Report both counts and net SOL/USD impact. Include rejected-opportunity counterfactuals separately, with realistic entry and exit costs. Identify the largest contributors to net losses and the cohorts where expectancy is positive or negative. Do not tune a parameter until its failure category is supported by enough observations.

Acceptance:
- Loss attribution reconciles to total realized net PnL, with an explicit unclassified remainder.
- Each proposed change names the failure category it is intended to address and the metric expected to improve.

## Phase 3 — Test independent strategy families

Freeze the risk framework and compare one change at a time.

A. Continuation:
- Broadening unique-buyer participation, sustained net demand and liquidity stability.
- Price/volume confirmation over multiple horizons; avoid first-seconds chase.
- Entry only when expected gross edge exceeds calibrated all-in round-trip costs plus uncertainty buffer.

B. Pullback:
- Existing positive trend and organic demand remain intact.
- Pullback in volatility-normalized terms, with liquidity and buyer participation not deteriorating.
- Re-entry confirmation; no averaging down into deteriorating demand.

C. Breakout:
- Defined consolidation/range and verified break with broad participation.
- Reject thin-liquidity spikes, concentrated wallets and breakouts with poor sell depth.
- Model latency and entry slippage after confirmation.

D. No-trade policy:
- Explicitly test abstention during uncertainty, low liquidity, poor feed health, weak demand and unattractive cost/edge ratio.
- Compare against always-enter, current baseline and cash/no-trade baselines.

For each family test multiple parameter sets only inside training windows. Use nested chronological validation or a pre-registered limited search to control multiple-testing/selection bias. Keep rejected candidates in the dataset to evaluate false rejects and missed opportunities, but do not assume they were tradable.

Acceptance:
- Incremental value versus baseline is positive out-of-sample after costs.
- The result is not driven by one token, one short interval or one market regime.
- Candidate complexity is justified by improvement over simple baselines.

## Phase 4 — Optimize exits independently

Evaluate exit rules using identical entry opportunities and position sizing:
- Volatility/structure-based initial stop.
- Fixed-risk maximum loss and emergency invalidation.
- Time stop when expected movement fails to materialize.
- Trailing protection after net profit clears all-in costs and uncertainty buffer.
- Partial exits only when depth/impact evidence supports them.
- Demand/liquidity deterioration exit review, with verified executable sell evidence.
- Hard exitability failure and circuit-breaker handling.

Measure net expectancy, tail loss, adverse/favourable excursion, time in trade, giveback, realized versus theoretical exit, failed sells and cost paid. Never assume a stop fills at its trigger price in an illiquid token.

Acceptance:
- Exit candidate improves risk-adjusted net performance without hiding losses as unfilled trades.
- All exit variants use identical entry set and cost/fill model.

## Phase 5 — Adaptive learner and promotion control

The learner may choose among pre-validated strategy profiles; it must not invent untested rules or raise risk limits.

Requirements:
- Train only on closed, reconciled outcomes available before the next decision timestamp.
- Keep immutable chronological train/validation/test partitions; final holdout is not used for tuning.
- Evaluate calibration and predictive lift, not just classification accuracy.
- Track sample size, uncertainty, feature schema, model version, trained-through timestamp, source dataset hash and decision reason.
- Segment by strategy family and observable regime only where sample size supports it; otherwise pool or abstain.
- Detect drift and suspend a profile when evidence deteriorates.
- Persist model state and outcomes; replay after restart must reproduce decisions.
- No automatic promotion from synthetic data, shadow labels, unrealized PnL or counterfactual labels.
- Promotion requires independent OOS performance, adequate sample size, positive lower confidence bound for net expectancy, controlled drawdown and robustness across folds/regimes. Compare against frozen baseline and no-trade.
- If evidence is insufficient or conflicting, use no-trade/research-only. Risk limits remain fixed and independent from learner outputs.

## Phase 6 — Walk-forward evaluation and scale tests

Evaluation protocol:
- Chronological rolling folds with strict feature/label availability cutoffs.
- Training and tuning occur only in past windows; validation selects candidates; final holdout is evaluated once.
- Prequential evaluation may update from an outcome only after that trade is closed and recorded; report this separately from frozen-model holdout.
- Bootstrap confidence intervals by day/token cohort (not naïve independent trade resampling where trades cluster).
- Report sample size, coverage, expectancy net, profit factor, max drawdown, drawdown duration, return on equity/notional, turnover, exposure, fees, slippage, failed fills, trade frequency, abstention rate and regime/fold dispersion.
- Compare baseline, candidate, no-trade and simple rule-based controls on the same opportunities and cost model.
- Only after replay data and methodology are validated run 10k/50k/100k scale/load tests. Those tiers measure stability and statistical evidence volume, not market truth by themselves.

Provisional research gates (not profitability guarantees):
- Positive OOS net expectancy with lower confidence bound above zero.
- Profit factor >= 1.20 after all costs.
- Maximum drawdown <= 10% under declared equity and sizing model.
- At least 500 OOS closed trades overall and at least 100 in each reported fold/profile where promotion is claimed; raise this where confidence intervals remain wide.
- Positive results across multiple chronological folds and more than one regime.
- No material concentration of PnL in a single token or day.
- No promotion if any critical data-integrity or execution assumption is unvalidated.

## Risk and operating constraints

- Paper-only. No signing, custody or live order execution.
- Preserve hard exposure, per-position, daily-loss and kill-switch limits outside the learner.
- Missing/stale/conflicting market data freezes new entries; never synthesize an exit fill.
- A sustained negative efficiency state triggers the exact alert: **BAJA EFICIENCIA Y PARADA AUTOMÁTICA**.
- Do not increase position size because of bullish indicators or a high model score.
- Do not merge or promote a research branch until review and CI evidence are available.

## Immediate implementation sequence

1. Run the read-only per-decision/per-trade export and capture a reproducible baseline manifest.
2. Persist explicit exit-reason provenance, then add causal loss attribution reconciled to total PnL.
3. Audit the existing paper fill/cost model against the market replay contract.
4. Complete transaction-level quote-side reconciliation and short-bar integrity before enabling 5s/15s research.
5. Build the chronological replay dataset and no-trade controls.
6. Add continuation/pullback/breakout experiments, one family at a time.
7. Test exits separately on identical entries.
8. Add promotion gates and only then compare adaptive selection.
9. Run chronological OOS evaluations; only after those pass, run 10k/50k/100k scale tests.

## Definition of done

The strategy improvement project is complete only when an independently reproducible, versioned market replay shows a robust positive net edge over the frozen baseline and no-trade controls after realistic execution costs, with bounded drawdown, validated data provenance, and a persisted audit trail. Until then PumpPilot remains paper-only and research-only.

## Next implementation phase — close the orchestration gaps

1. Trace the collector's candidate source and construct a canonical, immutable candidate-evaluation payload with explicit `unknown` states.
2. Add a dedicated paper candidate-evaluation worker that assembles complete `StrategyInput` only from validated sources, calls the edge/indicator-gated Rust runtime, and persists every Reject/Watch/Enter decision.
3. Keep the existing position supervisor separate; wire indicator deterioration only after setup/regime provenance can be restored for each position.
4. Add durable wallet/creator cluster features only after event-level quote amounts and ownership provenance are reconciled.
5. Add prequential prediction logs and model/version metadata before training updates; keep shadow labels outside realized-outcome learning.
6. Add integration tests for the entire candidate-to-ledger-to-learning loop. Do not trigger CI until the user authorizes it or local validation is available.

### Capital-flow integration milestone

The market-context API sources buyer/seller breadth and momentum from the dual-provider, quote-reconciled capital-flow ledger and now also exports net quote-flow ratio and top-wallet share within one quote-asset/decimals pair. These features flow through the Rust paper client and supervisor into adaptive position risk; negative net flow plus weakening price can classify distribution, freeze entries and tighten risk with hysteresis. Direct SOL/SPL/Token-2022 transfer evidence is now persisted per provider, and only exact two-provider matches become funding links exposed through bounded wallet funding paths. `strategy_runtime.rs` exposes a freshness/quorum-gated candidate-flow adapter, but a dedicated candidate feed/worker still needs to call it and persist versioned feature vectors. Do not treat open-position supervision as candidate discovery or entry execution.


### Connected on-chain candidate gate and profit feedback

- The persisted Rust paper-entry path now retrieves live collector market context at candidate entry and applies the dual-provider flow gate before a paper position can be written.
- The entry decision and strategy observation retain the exact on-chain evidence snapshot (freshness, provider coverage, buyers/sellers, creator sale, quote-flow ratio, top-wallet concentration and price change).
- Migration 025 adds immutable, per-position profit scores after final close. Score = round(50 + 50 × tanh(net_return_fraction / 0.05)); 50 is break-even. It is derived from reconciled net PnL and original entry notional after costs.
- The Rust learner recomputes and validates the score from restored net returns, exposes mean score diagnostics, and continues to use chronological HAC net-return evidence as the primary promotion gate.
- Remaining gap: autonomous candidate discovery and complete, verified StrategyInput construction; the entry gate is connected but does not fabricate unavailable authority/holder/creator/executable-quote fields.


### Real-time strategy health and candidate discovery

- Collector runs autonomous candidate discovery every 10 seconds and retains per-candidate evidence completeness, missing fields and a conservative preselection score. The queue is explicitly non-authorizing.
- Collector runs strategy health checks every 30 seconds from reconciled closed-trade net returns, score cohorts and separate 5m/15m shadow warnings.
- Degraded strategy health reduces new paper candidate size by 75%; critical health latches an account entry freeze. The Rust persisted entry path fetches the latest report before processing a candidate.
- Android hides the virtual laboratory from normal navigation and exposes a compact expandable brain panel with telemetry, recent decisions, candidate counts and server-side chat.
- The autonomous queue is not yet a full candidate-to-entry loop: its Rust StrategyInput adapter is intentionally not marked ready. Missing authority/holder/rugpull/executable quote fields are never fabricated.


### Cognitive-loop wiring update — 2026-12-03

The persistent PAPER supervisor now sends each complete candidate envelope through the same restored `AdaptiveNetEdgeRuntime` used for learning from reconciled closed trades. The setup key is derived deterministically from the validated candle regime and detected pattern. The resulting Reject/Watch/EnterPaper/EnterPaperResearch decision, learner reasons, versioned StrategyInput envelope and collector evidence are persisted as an immutable strategy observation. This record is a decision audit only: the candidate observer never calls the paper-entry endpoint and never creates a fill or position. Incomplete typed evidence remains an explicit Watch with named missing components.

For open positions, fresh validated OHLCV now reaches `evaluate_position_indicators` as well as the market/on-chain adaptive controller. The indicator learner's historical cohort assessment can therefore add risk-review directives. When candles are missing or stale, the supervisor uses the market-only controller, freezes new entries through its existing fail-closed data gates, and does not invent an indicator exit. Because the original strategy setup is not yet persisted on each position, open-position indicator learning uses a named pooled setup bucket (0) rather than guessing the entry pattern.

This closes the observation-to-decision-to-memory path, but it does not prove a profitable edge or authorize entries. Missing holder census/beneficial-owner clusters, creator history, complete executable buy/sell quotes, mark-to-market and fully calibrated chronological OOS evidence still block promotion. No model can increase hard risk limits; no synthetic or shadow outcome is promoted into realized learning.
