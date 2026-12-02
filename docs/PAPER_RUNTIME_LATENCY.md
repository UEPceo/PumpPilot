# Paper runtime latency and bounded concurrency

## Current execution boundary

PumpPilot is paper-only. It does not construct, sign, submit or confirm Solana transactions. Therefore this service cannot report order-submission latency, landing latency or confirmation latency. The current supervisor measures its own observation and persistence cycle, not an order path.

## Market-context fan-out improvement

The previous supervisor fetched market context sequentially for each distinct open-position mint. Each request can use the internal API client's five-second timeout, so a slow provider/API could make the monitoring pass grow approximately with the number of unique mints.

The supervisor now:
- Deduplicates open-position mints before fetching.
- Fetches distinct mint contexts in bounded concurrent batches.
- Defaults to eight concurrent requests; configurable with `PAPER_MARKET_CONTEXT_CONCURRENCY` from 1 to 32.
- Keeps directive writes and local state changes ordered: a directive is persisted before its matching PaperBook mutation.
- Converts a failed worker/request into an explicitly unhealthy, stale context. It never substitutes a healthy value.
- Logs `reconcile_ms`, `market_context_fetch_ms`, `position_processing_ms` and `cycle_ms` for every healthy supervisor cycle.

The concurrency unit test verifies that duplicate mints are fetched once and that observed parallelism stays within the configured bound. It is a correctness test, not a network latency benchmark.

## What these timings do and do not mean

- `market_context_fetch_ms`: elapsed wall time to fetch all unique open-position mints, including internal API and database/network delay.
- `reconcile_ms`: persisted paper-book snapshot reconciliation time.
- `position_processing_ms`: time spent processing positions and persisting any newly required directives.
- `cycle_ms`: elapsed time from the start of reconciliation through market observation/directive processing and edge-history refresh.

The polling interval remains 15 seconds by default. It is a monitoring cadence, not a transaction execution delay. Do not interpret DEX Screener context as an executable quote or as a sell permission.

## Next latency milestone: a real execution path

Before measuring order latency, a separate paper execution adapter must model the complete path and record monotonic timestamps for:
1. Provider event receipt.
2. Raw event persistence and decode completion.
3. Strategy decision completion.
4. Quote request and quote response.
5. Transaction construction and simulation.
6. External signer hand-off (not implemented).
7. RPC submission acknowledgement (not implemented).
8. Signature landing and confirmed/finalized status (not implemented).

Report p50/p95/p99 per stage and end-to-end, separated by provider, region, token/pool and transaction type. Use monotonic clocks for durations and wall-clock timestamps only for cross-service correlation. Never label local Rust benchmark time as Solana confirmation time.

Any future live execution work remains gated on a separately reviewed signer boundary, explicit authorization, strict risk limits, kill switch, fee-aware size-specific sell quotes and successful mainnet replay. This PR does not add signing or live orders.
