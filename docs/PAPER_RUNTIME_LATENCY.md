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

## Collector -> daemon synchronization latency

Synchronization between the collector and the PAPER daemon goes through
Postgres plus the internal HTTP API; that durable path is authoritative.
Three cadences bound how quickly committed collector work reaches the
daemon, and none of them changes any decision or gate:

- **Maintenance cycle** (`PAPER_RECONCILE_INTERVAL_SECONDS`, default 15 s,
  valid 5-300 s): reconciles the persisted book, refreshes learner history,
  syncs the TradeEvent feed when enabled, and processes
  candidates/positions. The default is deliberately not lowered: each
  cycle is internal API/Postgres work, so a faster default would multiply
  that load for every deployment. The wakeup path below is the low-latency
  route; a faster maintenance poll is an operator choice with measured
  headroom, not a new default.
- **UDP wakeup** (`PAPER_RUNTIME_WAKEUP_ENABLED`, default `false`): the
  collector emits an advisory datagram after each committed candidate batch
  and, when the TradeEvent feed is enabled, after committed confirmed
  TradeEvents. The daemon only accepts exact known payloads from private
  peers and runs at most one wakeup-driven sync pass per
  `PAPER_RUNTIME_WAKEUP_THROTTLE_MS` (default 1000 ms, valid 100-60000 ms,
  invalid values fail closed at startup). That throttle is the anti-storm
  bound: emission can burst per decoded transaction, while a sync pass
  fetches candidate/strategy-input evidence over the internal API.
  Lowering it toward 100-250 ms shortens sync latency once wakeups are
  enabled, at proportionally more daemon cycles and API/DB load; the
  100 ms floor caps wakeup-driven passes at 10/s. Datagrams arriving
  inside the throttle window are coalesced into pending flags rather
  than discarded, bursts are drained in a bounded batch, candidate
  wakeups also sync the TradeEvent feed when enabled, and startup runs
  an initial sync instead of waiting for the first maintenance cycle.
- **Calibration refresh** (`PAPER_CALIBRATION_REFRESH_SECONDS`, default
  60 s, valid 15-3600 s): one internal API call, checked only inside the
  maintenance cycle, so its effective granularity is that cycle.

TradeEvent evidence defaults stay off: `COLLECTOR_PERSIST_TRADE_EVENTS`
(collector writes decoded confirmed TradeEvents to Postgres; extra DB
writes/storage, no extra RPC, no execution authority) and
`PAPER_TRADE_EVENT_FEED_ENABLED` (daemon syncs that evidence into the
CurveMirror journal; observational only, feed gaps freeze entries) both
default `false`. Enabling them on the VPS is an explicit operator
decision. Recommended staged order, one flag at a time with rollback by turning
the last flag back off: (1) deploy and observe `rpc_capacity` /
`decode_queue_pressure` with defaults; (2) Yellowstone confirmed stream
if a token is available; (3) `COLLECTOR_PERSIST_TRADE_EVENTS=true` and
let indexed evidence accumulate; (4) `PAPER_TRADE_EVENT_FEED_ENABLED=true`
and verify cursor advance with no blocking gap; (5)
`PAPER_RUNTIME_WAKEUP_ENABLED=true` on collector and daemon, then lower
`PAPER_RUNTIME_WAKEUP_THROTTLE_MS` only while API/DB load and sync
duration stay measured and bounded; (6) processed stream remains
advisory only; (7) provider-B `getBlock` hydration
(`COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED`, default `false`) only after
the feasibility probe and with `block_hydration` diagnostics watched
against provider-B 429/cooldown and response-byte budget — see
`docs/COLLECTOR_RPC_CAPACITY.md`. Stop/roll back a stage on feed gaps, entry freezes,
429/cooldown growth, Alchemy CU growth, or queue-age regression.

The block `transaction_index` is ordering metadata from the Yellowstone
provider-A transport; provider B's HTTP view does not carry it. The feed
therefore requires exact dual-provider payload agreement plus at least one
non-null index, and rejects conflicting indexes. It never copies A's index
onto B's evidence row. Events with no index from either provider remain a
blocking gap, so enabling persistence before Yellowstone can still require
an operator-chosen activation boundary for historical unindexed rows.

## CurveMirror feed-page latency (observability only)

When the confirmed TradeEvent feed is enabled, every fetch attempt now
emits a page record, including empty responses and failures. Records include
a bounded `page_outcome` (`committed`, `empty`, `blocking_gap`, or
`failed`) and a bounded `failure_stage` (`feed_fetch`,
`feed_validation`, `feed_envelope`, `event_decode`, `cursor_order`,
`cursor_missing`, `mirror_apply`, `journal_persist`, or `none`).
No raw error message, signature, or mint identifier is copied into the
structured record. The original error is still returned to the existing
caller unchanged.

Each page record captures separate monotonic durations for:

- `mirror_feed_fetch`: internal API request/response for one page.
- `mirror_event_decode`: JSON row extraction, typed event decoding and
  cursor-order validation.
- `mirror_update`: transactional in-memory CurveMirror batch application.
- `mirror_journal_persist`: client request/response duration for durable
  journal persistence. This is **not** a pure PostgreSQL execution time;
  it includes internal HTTP and database work.
- `mirror_feed_page`: elapsed time from page fetch start through successful
  journal persistence, or through rollback on a persistence failure.

The cumulative cycle histogram line includes p50/p95/p99/max for these
stages. A separate `curve_mirror_page_latency` JSON line reports each
attempt's event count, resulting curve count, cursor slot, stage durations,
gap state, persistence status, page outcome, failure stage and whether the
in-memory undo log was rolled back. It intentionally omits signatures,
mint identifiers and raw error text. Empty pages are counted rather than
silently omitted. Failed fetch, validation, envelope, decode, cursor-order,
mirror-apply and journal-persist paths emit a bounded failure record.
Failed journal persistence is measured and logged only after rollback;
the cursor is not advanced.

These measurements isolate the Rust/API page path. They do not yet provide
a pure server-side PostgreSQL commit span, and they do not subtract a
chain timestamp from a host clock. Collector-side Yellowstone spans remain
separately available in `collector_raw_notifications`; correlate those
with mirror page measurements only using explicit signature/slot/index
provenance and verified clock-domain alignment. Do not infer event age
from unverified wall clocks. All metrics are observational, carry
`execution_ready=false`, and do not influence candidate selection,
entry/exit decisions, or authorization.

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
