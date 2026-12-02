# Research-driven strategy decision pipeline

## Objective

Turn the launch, wallet-behaviour, rug-pull, market-structure and execution research into an auditable decision path. The engine is deterministic. A score is a ranking heuristic, never a probability or expected return. A decision is not an order and a paper fill is not a real fill.

## Decision path

1. **Integrity gate** — require fresh observations, no slot gap, two configured providers, complete per-event two-provider agreement and zero observed mismatches. Missing or conflicting data returns Watch/Reject; never infer a healthy value.
2. **Token and launch risk** — screen mint/freeze authorities, Token-2022 restrictions, transfer fees, holder concentration, creator history, creator fast sells, bundle concentration, early sniper concentration, wash-trading indicators and critical-data coverage. The complete rug-pull screen also checks creator/related-wallet distribution, liquidity removal, drawdown and sellability.
3. **Organic demand** — look for broad external participation and a rising population of unique buyers. A raw buy/sell spike is not sufficient; unusually high ratios and suspected wash activity do not qualify. Creator and related-wallet selling outweighs a superficial buy count.
4. **Price confirmation** — require bullish OHLCV structure with volume confirmation. The engine does not chase a buy event or the first seconds of price discovery.
5. **Strategy health** — closed-trade profiles use realized PnL net of fees and execution costs. A losing cohort is rejected. An unproven cohort can only create a separately labelled research-paper sample, never a validated strategy entry.
6. **Account risk** — calculate size from equity, stop distance and round-trip costs, then apply per-position and total exposure limits. Validated paper risk is capped at 1%; exploratory research samples at 0.1%. Daily loss limits block new risk.
7. **Exitability and cost** — require a fresh, size-specific sell quote, at least 2x estimated exit depth versus intended position, bounded entry/exit impact and known round-trip costs. If any quote or cost input is absent or stale, do not enter.

The collector integration should short-circuit in this order: run inexpensive integrity/token/behaviour/demand/price/risk checks first, then request the size-specific sell quote only for candidates that survive. Timestamped DEX Screener price/liquidity context is now connected to open-position monitoring, but it is not an executable quote or on-chain reserve feed. The seven-stage entry evaluator still consumes a complete immutable observation; real OHLCV reconstruction, quote-fetch orchestration and on-chain depth remain pending.

## Open-position feedback loop

The adaptive controller observes price drawdown, liquidity change, organic buyer change, volatility, feed health, quote freshness and rolling net expectancy from closed trades. It can freeze entries, tighten risk, request partial exposure reduction, request exit review or pause a losing strategy. A partial reduction is only simulated against a fresh quote. ExitReview is not an automatic liquidation. Broken feeds freeze new entries but do not fabricate an executable exit.

## Paper execution

The paper book is deterministic and currently in-memory. It supports idempotent entry/exit requests, partial fills, cost basis, fee/slippage accounting, realized net PnL and adaptive reduction directives. Exploratory and validated paper positions are labelled separately. PostgreSQL persistence, restart recovery, concurrency control, collector wiring and historical replay are required before treating it as a persistent paper account.

## Lab validation

The headless suite includes:
- 14 research-driven strategy scenarios, including provider disagreement/coverage, creator selling, wash trading, weak buyers, stale sell quote, excessive impact, losing and unproven strategy, risk cap and missing data.
- Adaptive regime scenarios for distribution, capitulation, volatility, feed loss, recovery and poor expectancy.
- Paper position open/close smoke scenario plus unit tests for partial fills, partial exits, idempotency, stale quotes and adaptive reductions.

Synthetic lab success verifies deterministic logic only. It does not establish a profitable strategy or validate mainnet feed accuracy. Next validation requires timestamped mainnet replay with failures and dead launches included, realistic fills/costs, walk-forward splits, at least 500 paper samples as an initial evidence threshold, positive out-of-sample net expectancy, controlled drawdown and comparison with a no-trade baseline.


## Fee-adjusted expected net edge gate

A candidate is not economically eligible merely because its chart or buy flow looks attractive. The execution observation must provide all three values for the intended order size:

- `round_trip_cost_fraction`: all-in expected round-trip cost, including AMM swap fees, provider/network/priority fees, token transfer fees, spread, price impact and slippage on both entry and exit.
- `expected_gross_edge_fraction`: conservative expected gross move before costs, estimated from a calibrated strategy cohort and current market regime. A heuristic score or raw buy/sell ratio is not an edge estimate.
- `minimum_net_edge_fraction`: an additional buffer for model uncertainty and execution variance.

The engine only passes this gate when gross expected edge is strictly greater than all-in round-trip costs plus the net-edge buffer. Missing, stale, non-finite or out-of-range values fail closed to Watch. Entry/exit impact limits remain independent guardrails. The same all-in cost estimate is supplied to position sizing; it must not be double-counted or silently omitted. Actual paper PnL is reconciled from fills and actual simulated fees/slippage, not from the pre-trade estimate.

The cost model must be validated against observed provider fee schedules, priority fees, token-specific transfer fees, quote sizes and realized execution slippage. Until calibrated, the edge estimate is research-only and cannot authorize live trading.

## Scaled traceable soak tiers

CI runs independent 10,000, 50,000 and 100,000 synthetic paper round-trip tiers. Each tier emits one entry and one exit audit event per transaction, with ordered sequence IDs, deterministic synthetic labeling, idempotent retry assertions, zero-open-position assertion and a chained integrity checksum. Each tier publishes its own JSONL trace and summary. These are execution-ledger and resource-stability tests only; they are not historical market replay, profitability evidence, PostgreSQL runtime integration or mainnet transaction counts.


## Closed-trade net-edge adaptation

The Rust `edge_optimizer` module segments outcomes by strategy setup and market regime. It accepts only fully closed trades with realized net return after all fees, slippage and execution costs; open PnL, raw win rate and heuristic scores are not training labels. Each segment retains a bounded rolling window of up to 200 outcomes.

Unknown or undersampled segments are research-only (10% risk multiplier); after 30 closed outcomes, a non-positive mean net return blocks the segment, a positive mean with a non-positive conservative lower confidence bound is reduced to research-only (25%), and only a positive lower bound permits the validated profile. Five consecutive net-losing closes trigger a segment cooldown. Invalid, non-finite, out-of-order or capacity-exceeding observations fail closed.

This first module is deterministic and in-memory. It is not yet wired to the strategy entry evaluator, PostgreSQL ledger, adaptive open-position controller or replay pipeline. Its normal lower-bound statistic is a conservative screening heuristic, not a calibrated probability or proof of future profitability. Thresholds require walk-forward calibration and must not self-update live.


## Runtime wiring for adaptive net edge

`strategy_runtime::AdaptiveNetEdgeRuntime` now applies the segment assessment after the seven-stage entry evaluator and before the paper book can accept an entry. A blocked segment converts an otherwise eligible candidate to Reject; an uncertain or unproven segment is downgraded to research-only and its position size is reduced; a validated learner result never promotes a base research-only decision. The heuristic score is not changed or treated as a probability.

The same runtime accepts a closed-trade outcome only when its PaperBook position is closed and the supplied net-return sign agrees with the realized net SOL PnL. Stable position IDs make repeated learning attempts idempotency-safe. The selected segment's realized expectancy and sample count are then passed to the existing adaptive regime controller, whose risk actions are applied to the open paper positions through `PaperBook::apply_adaptive_decision`.

**Runtime status:** the learner is rebuilt from the durable closed-trade outcome table at startup and periodically thereafter. Any incomplete history or reconciliation failure freezes the account durably and records an integrity event. The Compose paper-runtime supervisor reads fresh DEX Screener context for each open position, runs per-position hysteresis, and durably records freeze/reduction/exit-review directives. It still has no size-specific sell quote, validated on-chain pool reserve or OHLCV stream; it deliberately creates no positions and executes no exits. This remains paper-only.


## Adaptive versus baseline synthetic experiment

CI now runs a prequential experiment at 10,000, 50,000 and 100,000 candidate opportunities. Two deterministic synthetic setup cohorts have intentionally different underlying edge; each receives 30 calibration closes before out-of-sample scoring begins. The adaptive learner blocks the negative cohort, keeps the positive cohort only when its conservative lower bound is positive, and uses 10% research sizing while evidence is insufficient. Baseline and adaptive variants receive identical generated prices and round-trip costs.

The report includes OOS PnL, expectancy, win rate, profit factor, drawdown, return on entry notional, and counts of blocked/reduced/validated candidates. Because the cohort labels and return distributions are deliberately synthetic, this validates adaptation mechanics and accounting only. It is not evidence that the bot can identify profitable tokens in live Pump.fun conditions. Mainnet replay with timestamped observations, dead launches, provider outages, realistic liquidity and size-specific sell quotes remains mandatory.


## On-chain signals in open-position supervision

The authenticated market-context response now includes decoded Pump/PumpSwap activity for each open mint:
- Unique buyer and seller wallets over the latest 30 seconds and five minutes.
- Change in unique buyers versus the immediately preceding 30-second window. If the preceding window has no buyers, the change is unknown rather than fabricated.
- Creator sell detection over the latest 60 seconds, using the canonical creator record in `token_launches`.
- Number of decoded events and exact event-level two-provider agreement coverage.

Provider agreement counts only when the independent provider observations match the canonical event on signature, slot, instruction index, program, mint, actor wallet, relation and instruction name. A provider count without matching decoded fields is not corroboration.

The adaptive controller consumes these signals for open positions. A creator sale is a critical event: freeze new entries and persist an exit-review directive. Seller dominance or falling buyer momentum combined with negative price movement moves the position into distribution handling; repeated adverse observations can request a 25% exposure reduction. Missing creator identity, stale on-chain evidence, or agreement below 100% freezes new entries and holds the position pending review. None of these directives is an executable sell.

The current data boundary remains important: these are decoded program events, not a complete reconstruction of every Solana token transfer or wallet balance. They do not yet provide holder concentration, related-wallet cluster confidence, token authority state, pool reserve depth or size-specific executable sell quotes. The supervisor must continue to fail closed when those are required.
