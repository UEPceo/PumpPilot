# Adaptive regime and open-position control

## Purpose
The adaptive controller evaluates market-condition changes while a paper position is open. It is deterministic, stateful and risk-reducing. It does not predict guaranteed reversals, submit transactions, or increase exposure.

## Inputs
Each observation carries feed health, sell-quote freshness, short-window liquidity drawdown, price drawdown from a local peak, short-window price change, organic-buyer change, realized-volatility ratio and strategy expectancy from fully closed trades. Missing optional metrics do not become zero. Non-finite or out-of-range critical measurements fail closed.

## Regimes
- Expansion: positive short-window price change without a major organic-buyer contraction.
- Range: no sufficiently strong directional or adverse evidence.
- Distribution: liquidity/price deterioration or falling organic participation while price is negative.
- Capitulation: critical liquidity removal or price drawdown.
- High volatility: realized volatility materially exceeds its rolling baseline.
- Unknown: feed unhealthy or malformed measurements.

These labels are descriptive classifications, not calibrated probabilities.

## Position responses
- One adverse observation: freeze new entries and tighten risk where deterioration/high volatility is detected.
- Persistent adverse observations: reduce exposure by 25% (50% when the strategy's rolling net expectancy is poor), freeze new entries and tighten risk.
- Critical deterioration: immediately freeze new entries and request an exit review.
- Poor strategy expectancy: pause the strategy after the minimum closed-trade sample; open positions are reduced only after persistence checks.
- Unhealthy feed or malformed data: freeze entries and hold pending reconciliation. Do not trigger an automated market exit from stale data.
- Stale/unavailable sell quote: freeze new entries and expose the condition; never imply an exit is executable.

The controller only emits instructions. A separate execution/risk layer must validate current balances, quote freshness, minimum output, slippage, transaction simulation and idempotency before any future paper or live order. The current project remains paper-only.

## Hysteresis and safeguards
The controller requires repeated adverse observations before ordinary exposure reduction, preventing one noisy sample from causing repeated position churn. Critical liquidity/price events bypass hysteresis. Healthy observations decay the adverse counter. Actions never increase exposure or widen risk.

## Calibration requirements
Thresholds are initial engineering defaults, not proven profitable values. Calibrate them using time-ordered replay and walk-forward tests across launch, bonding-curve, migrated-pool, low-liquidity, high-volatility and feed-degraded regimes. Measure false exits, missed deterioration, net expectancy after costs, drawdown, turnover and execution feasibility. Keep a no-trade baseline. Do not tune against a single token or period.

## Headless virtual lab
The shared CI runner also executes nine deterministic adaptive sequences: healthy hold, persistent distribution, critical liquidity shock, feed loss, volatility spike, poor closed-trade expectancy, stale sell quote, recovery after a transient shock and malformed observation. The report records each scenario's final regime and risk actions.

## Test coverage
Rust unit tests cover healthy hold, one-sample hysteresis, persistent deterioration, immediate critical exit review, feed failure, poor closed-trade expectancy, insufficient sample size, stale sell quote and malformed numeric input.
