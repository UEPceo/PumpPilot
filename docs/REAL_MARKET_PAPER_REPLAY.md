# Real-market paper replay

## Purpose and evidence boundary

`collector.market_replay` replays only timestamped rows already persisted in `collector_market_snapshots`. It never generates synthetic market returns. It uses a fictitious USD account and creates paper round trips from observed DEX Screener base-token prices.

This is an indicative market-snapshot experiment, not an OHLCV backtest or a replay of executable Solana swaps. DEX Screener pair liquidity is not executable depth. The slippage estimate is a conservative configurable model, not a quote. The replay has no signer, no wallet, no transaction submission and no live orders.

## Sampling and baseline strategy

Default baseline rules, deliberately simple and explicit:
- Same token mint and same pair only; base-token observations only.
- Require at least three prior snapshots and positive momentum of at least 150 bps.
- Require entry and exit displayed liquidity of at least USD 10,000.
- Enter at the current persisted observation and exit three later observations for the same pair.
- Reject any observation window with non-positive or greater-than-180-second gaps.
- Do not overlap positions: one fictitious position at a time across the replay.
- Start with USD 10,000 fictitious balance; each position uses 1% of current balance.
- Charge 25 bps fee on each side.
- Estimate slippage on each side as 20 bps base plus 25% of position-notional/displayed-liquidity ratio in bps, capped at 500 bps.

These are initial research parameters, not a claim that the strategy is profitable or production-ready. They should be tested on a chronological train/validation/test split before tuning. Do not optimize the parameters against the final test period.

## Scale tiers and insufficient history

The runner evaluates 10,000, 50,000 and 100,000 completed round trips independently, each starting from the same fictitious balance. It will never duplicate snapshots or synthesize missing trades to reach a tier.

If the persisted dataset does not contain enough eligible, non-overlapping round trips, that tier reports the number available and `data_sufficient=false`. The process exits with code 3 and summary status `insufficient_market_history`. This is an expected safe outcome while the observer is accumulating data.

Every trace record contains entry/exit snapshot IDs, mint, pair, timestamps, observed prices, estimated fees/slippage, position notional and net PnL. The summary includes a SHA-256 digest of the selected snapshot dataset. Outputs are stored in the Docker named volume `market-replay-results`.

## Start the data collection first

Configure database and the two RPC providers, apply migrations, pass the preflight and start the collector/API as described in [MAINNET_DATA_PIPELINE.md](MAINNET_DATA_PIPELINE.md). Then start market observation:

```bash
docker compose -f docker-compose.collector.yml --profile market-data up -d --build market-observer
```

Allow the observer to accumulate enough observations. It refreshes a given token no more frequently than once per 60 seconds. A 100,000-round-trip sample may require a substantial observation history; the runner reports actual availability rather than guessing.

## Run all three tiers

```bash
docker compose -f docker-compose.collector.yml --profile market-replay run --rm market-replay
```

The service starts the required API and market observer dependencies. The summary and JSONL traces are retained in the named volume.

To export results to the host (replace the volume name if Compose uses a custom project name):

```bash
mkdir -p artifacts/pumppilot-market-replay
docker run --rm \
  -v pumppilot_market-replay-results:/results:ro \
  -v "$PWD/artifacts/pumppilot-market-replay:/out" \
  busybox sh -c 'cp /results/* /out/'
```

For direct local execution with the same database, set `DATABASE_URL` in the environment and run:

```bash
python -m collector.market_replay --output-dir ./artifacts/pumppilot-market-replay
```

## Interpretation

A positive result is only a hypothesis. The next validation must use untouched out-of-sample periods, include delisted/dead tokens and stale-data gaps, compare against a no-trade baseline, stress fees/slippage and liquidity, and verify robustness across providers and market regimes. The current snapshot source does not provide complete historical candles or size-specific executable exit quotes.
