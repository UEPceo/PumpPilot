# Walk-forward strategy research

The historical replay now runs a separate chronological strategy tournament over persisted DEX Screener observations and decoded Pump/PumpSwap events. It does not use generated prices.

## Candidate family

The first research family is intentionally narrow and interpretable: momentum continuation variants across 3 lookback windows, 3 holding windows and 4 momentum thresholds (36 configurations). Every candidate requires the same fail-closed on-chain gate: at least two unique buyers in the last 30 seconds, buyers greater than sellers, 100% event-level two-provider agreement and a known absence of creator selling. Candidates without evidence are excluded, not imputed.

## Walk-forward protocol

Three expanding chronological folds are used:
- Train on the first 50% of observations; test on the next 15%.
- Train on the first 65%; test on the next 15%.
- Train on the first 80%; test on the final 20%.

A candidate is assigned to a window only when its entry is inside that window and its complete holding/exit path ends before the window boundary. The test start is exclusive. No outcome from a test window is used to select that fold's strategy.

A strategy is eligible for selection only if the training window contains at least the configured minimum number of completed trades (default 100), positive net PnL after modeled fees/slippage, profit factor >=1.2, a positive approximate 95% lower bound for net return on entry notional, and maximum drawdown <=10% of starting equity. The highest lower-bound strategy is selected. If none qualifies, the fold stays in cash (no-trade baseline).

The test windows are evaluated with the same portfolio constraints and cost model. The aggregate research gate requires all three test folds to have at least 100 trades, at least 500 OOS trades overall, positive net PnL, profit factor >=1.2 and a positive approximate lower bound. Failure or insufficient history is reported explicitly.

## Important limits

- The lower bound is a normal approximation used as a screening heuristic; it is not calibrated statistical inference.
- The first family tests only momentum lookback/holding/threshold variants. It is not a broad search over all possible strategies and cannot establish a universal optimum.
- DEX Screener observations are indicative snapshots, not OHLCV candles, on-chain reserves, executable depth or size-specific sell quotes. Slippage remains modeled.
- The replay still does not call the Rust seven-stage entry evaluator. The current on-chain event gate is narrower than the complete production risk screen. This tournament is a research baseline, not a production entry authorization.
- Results are meaningful only after the collector has accumulated a time-diverse dataset containing failed launches, dead tokens, outages and censored outcomes. A short or selectively collected sample must not be used to claim edge.
- A passing gate is necessary but not sufficient for paper deployment. Review fold-by-fold results, event coverage, fill assumptions, drawdown and sensitivity before promoting any strategy.
- No signing, wallet custody, live orders or automatic exits are part of this research runner.
