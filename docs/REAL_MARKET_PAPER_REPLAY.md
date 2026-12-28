# Real-market paper replay

## Purpose and evidence boundary

`collector.market_replay` replays only timestamped rows already persisted in `collector_market_snapshots`. It never generates synthetic market returns. It uses a fictitious USD account and creates paper round trips from observed DEX Screener base-token prices.

This is an indicative market-snapshot experiment, not an OHLCV backtest or a replay of executable Solana swaps. DEX Screener pair liquidity is not executable depth. The slippage estimate is a conservative configurable model, not a quote. Reported drawdown is measured at realized close events and does not include intra-trade mark-to-market drawdown because the current replay does not have a continuous executable price path. The replay has no signer, no wallet, no transaction submission and no live orders.

## Sampling and baseline strategy

Default baseline rules, deliberately simple and explicit:
- Same token mint and same pair only; base-token observations only.
- Require at least three prior snapshots and positive momentum of at least 150 bps.
- Require entry and exit displayed liquidity of at least USD 10,000.
- Enter at the current persisted observation and exit three later observations for the same pair.
- Reject any observation window with non-positive or greater-than-180-second gaps.
- Permit up to five simultaneous fictitious positions, with at most one open position per mint.
- Start with USD 10,000 fictitious balance; each position uses 1% of current equity, subject to a 10% single-position cap.
- Aggregate open cost basis is capped at 60% of equity and at least 30% of equity remains uncommitted as reserve.
- Charge 25 bps fee on each side.
- Estimate slippage on each side as 20 bps base plus 25% of position-notional/displayed-liquidity ratio in bps, capped at 500 bps.

These are initial research parameters, not a claim that the strategy is profitable or production-ready. They should be tested on a chronological train/validation/test split before tuning. Do not optimize the parameters against the final test period.

## Scale tiers and insufficient history

The runner evaluates 10,000, 50,000 and 100,000 completed round trips independently, each starting from the same fictitious balance. It models up to five concurrent positions, limits aggregate exposure to 60% of equity, reserves 30%, and prevents simultaneous positions in the same mint. It will never duplicate snapshots or synthesize missing trades to reach a tier.

If the persisted dataset does not contain enough eligible, non-overlapping round trips, that tier reports the number available and `data_sufficient=false`. The process exits with code 3 and summary status `insufficient_market_history`. This is an expected safe outcome while the observer is accumulating data.

Every trace record contains entry/exit snapshot IDs, mint, pair, timestamps, observed prices, estimated fees/slippage, position notional, net PnL and the on-chain buyer/seller/provider/creator evidence used by the entry gate. The summary includes a SHA-256 digest of the selected snapshot dataset. Outputs are stored in the Docker named volume `market-replay-results`.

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

The replay service reads PostgreSQL only; it does not start the observer or API. Start and verify the observer separately, allow it to accumulate a sufficiently large history, then run the one-shot replay. The summary and JSONL traces are retained in the named volume.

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

## On-chain signal gate

Before a candidate can enter a paper tier, the runner joins the same mint's decoded Pump/PumpSwap events at the candidate entry timestamp. It requires at least two unique buyers in the previous 30 seconds, 100% two-provider agreement for the decoded events in the previous five minutes, more unique buyers than sellers in the 30-second window, and a known creator identity with no creator sale in the previous 60 seconds. Missing creator identity or missing provider evidence is counted as insufficient evidence and rejects the candidate; it is not converted into a positive signal. The event-history query is bounded to 500,000 rows and fails closed if exceeded.

This on-chain gate is an explicit research filter in the Python replay. It is not yet a full invocation of the seven-stage Rust strategy evaluator. Holder concentration, token authorities, instruction-level quote flow, pool reserve reconstruction and size-specific executable sell quotes remain missing; the replay must not be described as a complete production strategy simulation.

## Verdict semantics (three-state)

Every verdict in the replay and research reports is three-state — `PASS`, `FAIL` or `UNKNOWN` — and carries an explicit reason. `collector/tristate_verdict.py` is the canonical implementation (the Rust mirror is `diagnose_entry_gates` in `engine/src/strategy.rs`). `UNKNOWN` means the evidence cannot demonstrate the proposition either way, and its reason names the missing piece; it is never folded into `FAIL`, because missing evidence is not an adverse observation.

- The summary's `profitability_gate` is `UNKNOWN` when the run did not complete every requested round trip, skipped candidates over unresolved exit data, or completed nothing; `profitability_gate_reason` names which. Only a fully demonstrable run can be `PASS` or `FAIL`, and the gate stays scoped to the snapshot model (`profitability_gate_scope`), never to execution profitability.
- Per-mint on-chain features expose `rust_gate_diagnostics` (state and reason per gate) alongside the `rust_gate_status` state map. Gates the decoded-event stream cannot demonstrate — first-block buyers, snipers, wash trading, holder distribution, size-specific sell quote, executable depth, all-in cost, net edge — stay `UNKNOWN` with the missing provenance named. Snapshot replay never sets `rust_entry_eligible` to true.

## Interpretation

A positive result is only a hypothesis. The replay assumes fills at observed snapshot prices adjusted by modeled slippage; it does not simulate failed swaps, confirmation delays, MEV, sandwich attacks, or the path of prices between snapshots. Its close-to-close drawdown can understate intratrade risk. The next validation must use untouched out-of-sample periods, include delisted/dead tokens and stale-data gaps, compare against a no-trade baseline, stress fees/slippage and liquidity, and verify robustness across providers and market regimes. The current snapshot source does not provide complete historical candles or size-specific executable exit quotes.
