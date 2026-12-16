# Data retention: keeping the raw table bounded unattended

## Why this exists (2026-12-16 disk incident)

The VPS disk filled to 100% and killed Postgres, the collector, the API and
both paper runtimes. `collector_raw_notifications` had regrown from ~0.5 GB
(after the 2026-12-11 `VACUUM FULL`) to 50 GB in five days: 23.9M rows,
7.7M of them `pending`, only 164k `expired`. Separately, pre-deploy database
backups in `/var/backups/pumppilot` accumulated without rotation (6 copies,
25 GB); backup rotation lives in `deployment/apply_vps_update.sh`.

Measured inflow over 2026-12-11 20:24Z → 2026-12-15 08:48Z (84.4 h):

| status | rows | rows/day |
|---|---:|---:|
| failed_transaction | 9.39M | 2.67M |
| pending (stock, expiry barely ran) | 7.70M | 2.19M net growth |
| no_matching_instruction | 6.51M | 1.85M |
| expired | 0.16M | — |
| decoded | 0.10M | 0.03M |
| **total inflow** | **23.87M** | **6.79M/day ≈ 4,700/min ≈ 14 GB/day** |

Average row size ≈ 2.1 KB. Decode throughput is capped by the free-RPC
budget (~40 paired signatures/min), so ~99% of raw rows are never decoded:
retention, not decode, is what bounds this table.

## Root causes fixed

1. **`failed_transaction` was retained forever** (39% of inflow) to preserve
   failed-launch evidence: +5.6 GB/day with no bound. It now has its own
   retention window, 48 h by default with a 48 h floor
   (`COLLECTOR_FAILED_RETENTION_HOURS`). Evidence that must outlive 48 h
   belongs in derived aggregate tables, not raw payloads.
2. **Single batch per cycle, fixed sleep.** Expiry (compose default batch
   250) could expire at most ~1,000/min even with instant queries, below the
   ~1,520/min net pending growth; any slow batch collapsed outflow further
   with no catch-up. Cycles now repeat batches until caught up or a bounded
   time budget (`COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS`, default 30 s)
   is spent, sleep 15 s while behind and 60 s once caught up (IO pacing, below). Each batch is
   its own short `SKIP LOCKED` transaction, so ingestion is never blocked.
3. **Residence time 48 h pending + 48 h expired.** Retry claims only rows
   younger than 15 minutes and strategy envelopes live 120 seconds. Pending
   now expires after 24 h by default (`COLLECTOR_PENDING_EXPIRY_HOURS`,
   floor 6 h) and expired rows are deleted after a 6 h audit window
   (`COLLECTOR_EXPIRED_RETENTION_HOURS`).
4. **Query shapes could not use indexes.** `ANY(...)`/`OR` predicates over
   statuses cannot use the partial pending index under generic plans, and
   terminal statuses had no status-leading index. Batches now run per status
   (`decode_status = $1`, oldest first) backed by migration 083
   `(decode_status, received_at)`, built concurrently.

## Write amplification: payload pruning, indexes, pacing (2026-12-16 IO incident)

Later the same day the disk was the bottleneck again, differently: iowait
30-41%, PAPER evidence reads timing out (>30 s) while ingestion wrote
~4,700 rows/min with full notification JSON, retention deleted ~15k
rows/min (3.2x inflow, ~85% duty cycle) and autovacuum ANALYZE ran 17.6 s.
No single query was slow; everything contended for one QEMU disk.

- **Payload pruning** (`collector/raw_payload_policy.py`): nothing reads
  `raw_payload` back (decode fetches by signature or reuses
  `raw_transaction`; tiebreak compares fresh RPC views; replay reads decoded
  events). Terminal rows (`decoded`, `no_matching_instruction`,
  `failed_transaction`, `expired`) now store metadata plus a stub
  (`_pruned`, reason, original size, MD5 fingerprint) instead of the full
  notification JSON — stubbed at insert when the prefilter classifies
  terminal, pruned in the same UPDATE on decode/expiry transitions.
  `raw_transaction` is kept for `decoded` (offline re-decode) and dropped
  for failed/no-matching/expired. `pending`/`transaction_unavailable` keep
  everything; `decode_error` keeps everything (decoder-bug evidence). Lost:
  verbatim notification logs of terminal rows and hydrated bodies of
  failed/no-matching rows — no live path reads either. A no-matching row
  re-claimed after a decoder upgrade re-fetches by signature and fails
  closed to `transaction_unavailable` if the RPC no longer serves it.
- **Indexes** (migration 097): the table carried 11 indexes, each maintained
  per insert. Dropped concurrently: `collector_raw_pending_idx` (partial
  subset of 083) and the pre-052 retry indexes
  `collector_raw_retry_idx`/`collector_raw_retry_active_idx` (the claim
  matches `idx_collector_raw_retry_fair` exactly).
- **Compression/autovacuum** (migration 098): lz4 TOAST for
  `raw_payload`/`raw_transaction` where the build supports it; ANALYZE
  cadence halved (0.02/50k) — status distribution changes slowly.
- **Retention pacing**: rounds pause for as long as they ran (50% duty
  inside a cycle) and behind cycles sleep 15 s. At the measured batch cost
  that caps outflow near 7.5k rows/min, still ~1.6x inflow: backlog drains,
  steady state keeps up, and half the disk stays free for ingestion and
  evidence. The cap is duty cycle, so outflow rises by itself as batches
  get cheaper (stubbed rows, fewer indexes).

Existing fat rows are not rewritten in bulk (that would be its own IO
storm); retention deletes them inside their windows, so the table reaches
the new steady state within ~48 h of deploying.

## Steady state with deployment defaults

Upper-bound stock at the measured inflow. Terminal rows are stub-sized
(metadata + stub + indexes, ~0.5 KB); only pending rows carry full payloads,
so the old rows x ~2.1 KB bound no longer applies:

| status | window | stock |
|---|---|---:|
| pending | 24 h | ≤2.19M |
| expired | 6 h after expiry | ≤0.55M |
| failed_transaction | 48 h | 5.34M |
| no_matching_instruction | 48 h | 3.70M |
| decoded | 48 h | 0.06M |
| **total** | | **≤11.8M rows, mostly stub-sized (≈6 GB)** |

`decode_error` rows are still never expired or deleted (decoder-bug evidence
needing operator review); their volume is bounded by decoder correctness.
Every cycle logs `raw_retention_cycle` with expired/deleted counts, rounds,
behind flag, capped old-row backlog counts and free disk GiB, and warns when
the old-row backlog exceeds 10,000 rows or free disk drops below 10 GiB
(error below 5 GiB). Watch those lines after deployment: `behind=true`
persisting across cycles means outflow still cannot track inflow and windows
or batch sizes need tightening, not operator cleanup. Retention statements
carry their own 60 s per-query timeout: the loop shares the worker pool
(`command_timeout=10`, sized for hot ingest/decode), and on 2026-12-16 that
10 s budget aborted every cycle under contention before anything expired or
deleted. A failed cycle logs `raw_retention_cycle_failed operation=...`
naming the statement that failed (`expire:<status>`, `delete:<status>` or
`backlog:<probe>`). The backlog probe counts per status with equality
predicates so the `(decode_status, received_at)` index (migration 083)
serves each count; its earlier `decode_status = ANY(...)` shape scanned the
received-at index oldest-first filtering status and timed out past 60 s per
cycle on 2026-12-16 once few old terminal rows remained among millions of
pre-cutoff rows.

## OHLCV candles and market snapshots: no row retention (deliberate)

`collector_ohlcv_candles` (~3.1M rows / 2.5 GB on 2026-12-16) and
`collector_market_snapshots` (~6.2 GB) grow without a deletion window, and
that is a reviewed decision, not an oversight:

- **Live strategy reads are short-window** — evidence candles take the
  newest 120 closed 60 s candles of the best pair from the last 30 minutes
  of snapshots; candidate discovery counts candles in 30 minutes; the
  calibration count reads the newest snapshots only. Nothing live needs
  old rows, and migrations 099/100 make those reads bounded index-only
  probes regardless of table size, so growth no longer taxes the hot path.
- **Research consumers read arbitrary history**: `ohlcv_walk_forward`
  replays candles from an operator-chosen `since` with point-in-time
  liquidity joins into snapshots, and `market_replay` replays snapshots
  from an operator-chosen `since`. Deleting old candles/snapshots would
  silently truncate the evidence those tools exist to measure — the same
  reason decoded events and PAPER ledger rows are never purged. A
  retention window here is an evidence-policy decision for the operator,
  not a performance fix.
- **Growth is poller-bounded, not inflow-bounded**: rows arrive only for
  polled candidate pairs at GeckoTerminal/DexScreener cadence, orders of
  magnitude below raw-notification inflow, and the disk guard below warns
  long before either table can repeat the raw incident.
- **First lever if size bites**: neither table's `raw_payload` JSONB is
  read back anywhere (verified 2026-12-16: insert-only). Stubbing it at
  insert, mirroring `raw_payload_policy.py`, would cut most of the bytes
  while keeping every derived column and row. That is still an evidence
  decision (verbatim provider payloads are lost) and needs its own
  reviewed change with operator sign-off.

## Disk guard: warning now, degradation as a deliberate follow-up

The retention loop measures free space on `/` (the Compose deployment shares
one host disk between the collector container and the PostgreSQL volume) and
logs warning/error thresholds. It deliberately does **not** degrade ingestion
on low disk yet: pausing intake drops raw evidence and changes quorum
behaviour, so that policy (threshold, what pauses first, how it resumes and
how the gap is marked) deserves its own reviewed change rather than riding
along with this fix. The backlog + disk warnings are the early signal until
then.

## Knobs (all fail-closed at startup)

| env | default | range |
|---|---|---|
| `COLLECTOR_RAW_RETENTION_HOURS` | 48 | 24–336 |
| `COLLECTOR_RAW_RETENTION_BATCH` | 1000 | 1–5000 |
| `COLLECTOR_FAILED_RETENTION_HOURS` | 48 | 48–336 |
| `COLLECTOR_EXPIRED_RETENTION_HOURS` | 6 | 1–336 |
| `COLLECTOR_PENDING_EXPIRY_HOURS` | 24 | 6–336 |
| `COLLECTOR_PENDING_EXPIRY_BATCH` | 1000 | 1–5000 |
| `COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS` | 30 | 5–300 |

Batch sizes are per status per round. Raising windows raises steady-state
disk linearly; check the table above before doing so.
