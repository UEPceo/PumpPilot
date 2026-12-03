# Closed OHLCV walk-forward research

This runner connects the existing chronological 3-fold walk-forward tournament to persisted, completed GeckoTerminal 1-minute OHLCV candles. It does not generate prices or fill missing candles.

## Data construction

- Price history comes from collector_ohlcv_candles with provider geckoterminal and timeframe 60 seconds.
- Only candles whose close time is at least 15 seconds in the past are loaded.
- Each candle close is the observation timestamp and price used by the momentum signal.
- Displayed liquidity is joined from the latest DEX Screener snapshot for the same mint and pair at or before that candle close. The observation must be no more than 180 seconds old by default. Future liquidity is never used.
- Current candle volume must be at least the prior five-candle average by default (1.0x). Missing or zero volume fails closed.
- The existing two-provider decoded-event gate is applied at each candidate entry: event quorum, at least two unique buyers in 30 seconds, buyers greater than sellers, and known creator status with no creator sale.

The strategy tournament currently evaluates 36 momentum configurations (lookback 2/3/5 candles, holding 2/3/5 candles, momentum threshold 100/200/300/500 bps), with the volume confirmation fixed at the configured ratio. Other families in the portfolio registry do not gain an OHLCV signal generator from this runner and remain blocked unless their own causal generator and evidence are implemented.

## Walk-forward and risk

Three expanding chronological folds are retained: train 50% / test next 15%, train 65% / test next 15%, train 80% / test final 20%. A candidate's complete exit path must fit inside its train or test interval. The test period is not used to select that fold's strategy. If no strategy passes training, the fold remains in cash.

Costs are stressed at 1.5x. The aggregate gate requires at least 500 out-of-sample round trips, at least 150 in each of the three test folds, positive net PnL, profit factor at least 1.3, positive Newey-West HAC 95% lower bound and maximum test-fold drawdown no greater than 15%. The lower bound is a screening statistic, not calibrated proof. All balances are fictitious USD. No signer, transaction builder, broadcast, or live order exists in this runner.

## Run

Apply the ordered collector migrations and ensure the collector has persisted both GeckoTerminal candles and DEX Screener snapshots. Set DATABASE_URL in the environment (do not put credentials in CLI arguments), then run:

```bash
python -m collector.ohlcv_walk_forward --since 2026-11-01T00:00:00+00:00 --output-dir ./artifacts/ohlcv-walk-forward
```

The runner writes closed-ohlcv-walk-forward.json with dataset SHA-256, candle quality counts, data interval, fold selections, training metrics, OOS metrics and the no-trade baseline. Exit code 0 means the research gate passed; exit code 3 means the available data did not pass or was insufficient. Neither result authorizes live trading.
