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

The collector integration should short-circuit in this order: run inexpensive integrity/token/behaviour/demand/price/risk checks first, then request the size-specific sell quote only for candidates that survive. The current Rust evaluator consumes a complete immutable observation; the quote-fetch orchestration and real market-data adapter are still pending.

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
