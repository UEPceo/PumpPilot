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
   (`COLLECTOR_EXPIRED_RETENTION_HOURS`). Since 2026-12-29 the pending
   default is the 6 h floor: measured 1.22M pending rows (~11 GB table)
   while no claim phase reaches a pending row older than 3,600 s (M3
   window; general 900 s). The one age-exempt consumer, the coverage-pair
   claim, keeps its rows: pending expiry exempts any row referenced by an
   incomplete coverage pair (32,313 such rows older than 6 h at
   measurement) until that slot's coverage completes.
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
  for failed/no-matching/expired. `transaction_unavailable` keeps
  everything; `decode_error` keeps `raw_transaction` (decoder-bug
  evidence). Lost: verbatim notification logs of terminal rows and
  hydrated bodies of failed/no-matching rows — no live path reads
  either. A no-matching row re-claimed after a decoder upgrade
  re-fetches by signature and fails closed to
  `transaction_unavailable` if the RPC no longer serves it.
- **Pending light stub** (2026-12-24 batch 18): production held 5.3M
  `pending` rows / ~10 GB of payload nobody reads back (decode fetches
  by signature or reuses `raw_transaction`; hot/graph/slot-coverage
  pending rows already carry only small synthetic payloads). Pending
  rows admitted as `trade`/`unknown` now store a light stub at insert
  (`_pruned` + `prune_reason='pending_at_insert:admission=...'`, no
  canonical JSON/MD5/size — that per-row work was itself CPU). Pending
  `create` rows and rows with no/unknown admission class fail closed
  to the full payload; on an intra-batch duplicate merge the highest
  admission class wins, so a create sighting keeps the full payload.
  Existing fat pending rows are not rewritten in bulk; retention
  expires them inside their window.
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
(metadata + stub + indexes, ~0.5 KB); only pending create/
unknown-admission rows carry full payloads (batch 18),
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

## Derived tables: bounded retention (2026-12-19, supersedes 2026-12-16)

Until 2026-12-19 the derived tables had no deletion window, deliberately:
live reads are short-window and research tools (`ohlcv_walk_forward`,
`market_replay`, shadow walk-forward) replay arbitrary history, so a
window truncates research evidence. That decision assumed poller-bounded
growth orders of magnitude below raw inflow. Measured on 2026-12-19
evening it no longer holds: observations ~390 rows/min (8.3 GB),
snapshots ~560/min (6.8 GB), transfer observations ~145/min (1.8 GB),
shadow outcomes ~145/min (1.3 GB), OHLCV ~40/min (4.0 GB) -- ~4.5 GB/day
combined, `n_tup_del = 0` on all of them. The monitor raised disk
critical at 86.4%; a pre-deploy `pg_dump` of the full 58 GB database
then ran 1 h 45 min, held a snapshot blocking vacuum and concurrent
index drops, and pushed the disk to 90% before the monitor aborted it
(migrations had not started; the partial dump and 5 GiB reserve were
removed by the script's own failure path, disk back to 73% after also
dropping six zero-scan indexes, migration 124).

`collector/derived_retention.py` now bounds each table by an age window
whose floor protects its live consumer: snapshots 48 h (live evidence
<= 1 h), observations 72 h (shadow labeling reads 72 h back; floor is
72 h), shadow outcomes 72 h (quality window 48 h; capped at the
observation window, see below), OHLCV 14 d (72 h labeling plus exit
horizon), transfer observations 7 d by `received_at` (funding-graph
evidence; `observed_at` is on-chain event time and can be years old).
Batch 5 (2026-12-23) adds terminal localnet intents 30 d, the three
quote tables 30 d and acceptance events 7 d. Batch 6 (2026-12-23)
bounds the second wave: holder-sample / mint-authority / venue-vault
observations 30 d (queue-guarded: evidence for a mint still
awaiting/blocked is never pruned), pump.fun read telemetry 14 d,
Jito tip-floor observations 30 d, capital-flow events/windows 14 d
(events by `received_at`), launch checkpoints and mint slot
coverage 30 d (queue-guarded), expired candidate-queue rows 7 d
(never with a queued/claimed localnet intent), the runtime
trade-event journal 7 d and only rows the runtime cursor already
replayed (`slot <= last_slot`), and Pump trade events 14 d by
`received_at`. Migration 148 builds the missing age indexes
concurrently; each retention cycle logs a
`derived_retention_inventory` line (size + oldest-row age per
table). No `VACUUM FULL`: bounded deletes + autovacuum only.
Batches are bounded `SKIP LOCKED` deletes, oldest first, repeated
within a cycle budget with the same ~50% IO duty pacing as raw
retention. Age indexes: 087/120 already existed; migrations 125-127 add
shadow/OHLCV/transfer. Research replay beyond these windows is
truncated -- that is the accepted cost, recorded here; raise a window
via env (max 30 d) before it matters, knowing steady-state disk rises
linearly. The PAPER/LIVE ledgers (including decisions), decoded
events/sources, wallet-graph evidence/links and token launches are
still never purged by retention.

First night in production (2026-12-20) this loop pruned nothing: the
windows had been chosen per live consumer without checking the FK
graph. Shadow outcomes reference snapshots, candles and observations
and the candidate queue references snapshots, with no index on any of
those FK columns, so deleting one snapshot seq-scanned the 2.2 M-row
shadow table for the FK check and the first batch timed out at 60 s,
aborting every cycle. Fixes: migrations 128-132 add the FK indexes;
133-134 make the nullable provenance pointers (entry/exit snapshot and
candle, candidate latest snapshot) `ON DELETE SET NULL` so each table
keeps its own window (label values live on the shadow row; a pointer
to a pruned snapshot is not evidence); the shadow window defaults to
72 h and policy validation clamps a shadow window longer than the
observation window (with a warning, so a stale `.env` value cannot
crash-loop the retention task), because that FK is the shadow
primary key and a longer shadow window would block observation
pruning (a `NOT EXISTS`
guard still skips referenced observations); shadow rows prune first
each round; and one table failing a round is recorded per table
instead of aborting the others. The same deploy also recreated
`idx_collector_raw_retry_fair` by hand because `apply_vps_update.sh`
still required the index migration 124 had dropped; the script now
requires its absence and migration 135 drops it again.

The pre-deploy backup changed with the same incident:
`deployment/apply_vps_update.sh` now dumps with
`--exclude-table-data` for the retention-bound tables above plus raw
notifications (schema kept, ~53 GB of the ~58 GB database); batch
5/6 added the quote, acceptance, per-mint evidence, capital-flow,
checkpoint, slot-coverage, Pump trade-event, Jito tip-floor and
pump.fun read tables to the same exclusion (candidate queue and
trade-event journal/cursors stay in the dump). The backup
exists to roll back migrations and the ledger, which stay in the dump;
restoring recreates the excluded tables empty and ingestion refills
them. A full dump remains possible by hand when an operator wants an
archive, on a disk with room for it.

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
| `COLLECTOR_SNAPSHOT_RETENTION_HOURS` | 48 | 24–720 |
| `COLLECTOR_OBSERVATION_RETENTION_HOURS` | 72 | 72–720 |
| `COLLECTOR_SHADOW_RETENTION_HOURS` | 72 | 72–720, clamped to observation window |
| `COLLECTOR_OHLCV_RETENTION_HOURS` | 336 | 96–720 |
| `COLLECTOR_TRANSFER_RETENTION_HOURS` | 168 | 48–720 |
| `COLLECTOR_DERIVED_RETENTION_BATCH` | 1000 | 1–5000 |
| `COLLECTOR_DERIVED_RETENTION_CYCLE_BUDGET_SECONDS` | 60 | 5–300 |
| `COLLECTOR_LOCALNET_INTENT_RETENTION_HOURS` | 720 | 720 (floor) |
| `COLLECTOR_QUOTE_RETENTION_HOURS` | 720 | 720 (floor) |
| `COLLECTOR_ACCEPTANCE_RETENTION_HOURS` | 168 | 168–720 |
| `COLLECTOR_MINT_EVIDENCE_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_PUMPFUN_READ_RETENTION_HOURS` | 336 | 168–720 |
| `COLLECTOR_JITO_TIP_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_CAPITAL_FLOW_RETENTION_HOURS` | 336 | 168–720 |
| `COLLECTOR_LAUNCH_CHECKPOINT_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_SLOT_COVERAGE_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_EXPIRED_CANDIDATE_RETENTION_HOURS` | 168 | 72–720 |
| `COLLECTOR_TRADE_JOURNAL_RETENTION_HOURS` | 168 | 72–720 |
| `COLLECTOR_PUMP_TRADE_RETENTION_HOURS` | 336 | 168–720 |
| `COLLECTOR_LAUNCH_REPAIR_RETENTION_HOURS` | 720 | 720 (floor) |
| `COLLECTOR_DEMAND_SHADOW_RETENTION_HOURS` | 336 | 168–720 |
| `COLLECTOR_GRADUATED_SHADOW_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_GRADUATED_SHADOW_OUTCOMES_RETENTION_HOURS` | 720 | 336–720 |
| `COLLECTOR_DELTA_VIEW_RETENTION_HOURS` | 336 | 168–720 |
| `COLLECTOR_DECODE_VIEW_RETENTION_HOURS` | 168 | 72–720 |
| `COLLECTOR_RECEPTION_ATTRIBUTION_RETENTION_HOURS` | 48 | 12–168 |

Batch sizes are per status per round. Raising windows raises steady-state
disk linearly; check the table above before doing so.

## PR #496 recovery audit (2026-12-28)

PR #496 ("Bound operational data and container log growth", 2026-12-14)
was never merged, and a historical audit flagged the risk that later
retention work (#734 and the batches above) had not replaced it. The
verification against main and production on 2026-12-28 found:

- **Container log limits: already in main and effective.** The
  `x-logging` anchor (`json-file`, 20 MiB × 5 files) entered main via
  PR #554 (commit `896127a`, 2026-12-15) and is applied by every
  service in both Compose files. `docker inspect` on 2026-12-28 showed
  all running production containers with those exact limits, and total
  container logs were ~81 MB on a 72%-full disk — logs are not the
  disk driver; the PostgreSQL volume is, and it is governed by the
  retention windows in this document.
- **Raw-notification retention passthrough: already in main**, with a
  stricter batch default (1000) than #496 proposed (2000), plus the
  cycle-budget knob #496 did not have.
- **The one real gap #496's spirit still exposed:** 19 derived-table
  windows (and the reception-attribution window) existed only as code
  defaults in `collector/derived_retention.py` / `collector/worker.py`.
  They are now plumbed through `deployment/docker-compose.yml` and
  documented in `deployment/.env.example` at exactly the code defaults
  — no window changed, nothing extra is deleted — and a deployment
  test derives the expected surface from `DERIVED_TABLES` so a future
  table cannot silently ship unplumbed again.
- **Protected evidence is unchanged:** PAPER/LIVE ledgers and
  decisions, decoded events/sources, wallet-graph evidence, token
  launches, execution/cost evidence and the `decode_error` quarantine
  remain outside every automated purge, as listed in the sections
  above. PR #496 is closed as superseded by #554 + this completion.
