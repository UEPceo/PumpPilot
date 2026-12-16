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
   is spent, sleep 5 s while behind and 60 s once caught up. Each batch is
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

## Steady state with deployment defaults

Upper-bound stock at the measured inflow (rows × ~2.1 KB):

| status | window | stock |
|---|---|---:|
| pending | 24 h | ≤2.19M |
| expired | 6 h after expiry | ≤0.55M |
| failed_transaction | 48 h | 5.34M |
| no_matching_instruction | 48 h | 3.70M |
| decoded | 48 h | 0.06M |
| **total** | | **≤11.8M rows ≈ 25 GB** |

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
