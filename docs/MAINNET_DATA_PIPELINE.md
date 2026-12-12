# Solana mainnet observation and adaptive paper controls

## Data path

1. `collector.worker` consumes confirmed Pump/PumpSwap logs from two independently configured HTTPS/WSS RPC providers. It persists each raw provider notification and fetched transaction before decoding, then records decoded instruction evidence and provider agreement.
2. `collector.backfill` scans `getSignaturesForAddress` history for the same program IDs on each provider. It reuses the pinned decoder and raw-first persistence path. Per-provider/program cursors are checkpointed after each fully processed page, so reruns resume safely. The RPC provider's retention and indexing limits bound historical coverage; a completed scan is not proof of genesis-to-tip completeness.
3. `collector.market_observer` polls DEX Screener's Solana token-pairs endpoint in batches of up to 30 mints. It persists price, liquidity, rolling volume, rolling transaction counters, pair identity and raw source payload. It polls each token no more frequently than the configured refresh interval and backs off for 60 seconds after errors.
4. The internal HMAC-authenticated API returns the latest two observations for the deepest indexed pair and computes price change/liquidity decline only when both samples exist and the latest sample is fresh. The response includes RPC feed health and explicitly reports that no size-specific sell quote is available.
5. The Rust paper supervisor polls this context for each open paper position and runs a separate hysteresis controller per position. It persists `freeze_new_entries`, `tighten_risk`, `reduce_exposure` and `exit_review` directives before applying them to its local book. Reduction and review flags are durable; no sell order is created or executed.

## Start sequence

Configure two independent provider accounts in the deployment environment. Required variables:

- `DATABASE_URL`
- `SOLANA_PROVIDER_A_WS`, `SOLANA_PROVIDER_A_HTTP`, optional `SOLANA_PROVIDER_A_BEARER_TOKEN`, `SOLANA_PROVIDER_A_ID`
- `SOLANA_PROVIDER_B_WS`, `SOLANA_PROVIDER_B_HTTP`, optional `SOLANA_PROVIDER_B_BEARER_TOKEN`, `SOLANA_PROVIDER_B_ID`
- `PUMPPILOT_JWT_SECRET` (at least 32 bytes)
- `PUMPPILOT_INTERNAL_PAPER_SECRET` (at least 32 bytes)
- `PAPER_ACCOUNT_ID` (existing paper account UUID, only for the supervisor)

Apply migrations and validate both providers before starting observation:

```bash
docker compose -f docker-compose.collector.yml run --rm collector python -m collector.migrate
docker compose -f docker-compose.collector.yml run --rm collector python -m collector.preflight
```

Start the live dual-provider collector and API:

```bash
docker compose -f docker-compose.collector.yml up -d --build collector api
```

Run a bounded historical scan. `BACKFILL_MAX_SIGNATURES` is a per-provider, per-program additional-signature cap; start small, inspect coverage and provider quotas, then resume with further runs:

```bash
BACKFILL_MAX_SIGNATURES=1000 docker compose -f docker-compose.collector.yml --profile backfill run --rm backfill
```

Start the live market observer:

```bash
docker compose -f docker-compose.collector.yml --profile market-data up -d --build market-observer
```

The `paper-runtime` profile also starts the market observer automatically. It requires an existing reconciled paper account:

```bash
docker compose -f docker-compose.collector.yml --profile paper-runtime up -d --build paper-runtime
```

## Interpretation and hard limits

- DEX Screener is a single third-party market-context source. It is not a second independent RPC provider, and its displayed liquidity is not executable depth.
- DEX Screener's public pair endpoint provides current pair price/liquidity and rolling aggregate windows, not historical OHLCV candles. Polling creates our own timestamped snapshots only after collection begins; it cannot recreate pre-collection price paths.
- Owner-level token balance changes are not instruction-level swap amounts. Multi-instruction transactions remain excluded from quote-flow aggregates; native SOL deltas include rent/transfers and are not promoted to quote volume.
- The adaptive supervisor deliberately sets `sell_quote_fresh=false`. It may freeze entries, request a reduction or mark exit review, but cannot simulate a trustworthy market exit or execute a sell without a fresh size-specific quote and validated pool depth.
- Historical scans may be incomplete due provider retention, indexing delay, rate limits, forks or unsupported instructions. Unknown raw transactions remain stored; they are not silently treated as valid decoded swaps.
- No signing, wallet custody, live trading or automatic exits are implemented.

## PublicNode Yellowstone option

The collector supports an opt-in confirmed Yellowstone gRPC stream for the
existing PublicNode provider A. It replaces A's WSS log consumer while
retaining A HTTPS fallback and independent provider B. The gRPC stream does
not count as a third quorum member. See [COLLECTOR_RUNTIME.md](COLLECTOR_RUNTIME.md#optional-publicnode-yellowstone-transaction-feed)
for token setup, failure behavior, and the fail-closed quorum contract.

