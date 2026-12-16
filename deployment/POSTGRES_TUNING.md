# PostgreSQL tuning (VPS)

The `postgres` service in `docker-compose.yml` runs with explicit `-c`
parameters instead of the image defaults. This document records why each
value was chosen, how to deploy a change, and the separate operator step
for reclaiming bloated tables.

## Why (2026-12-16)

The VPS has 4 vCPU and 8 GB RAM shared by PostgreSQL, collector, api and
paper-runtime. The database is ~24 GB under continuous ingestion. With the
image defaults (`shared_buffers=128MB`, `work_mem=4MB`,
`effective_cache_size=4GB`) PostgreSQL ran at ~245% CPU with load average
7.2, PAPER candidate prefetch took ~77 s per cycle with 15 s evidence-fetch
timeouts, a simple latest-decisions query took 27 s, retention hit sporadic
timeouts and the calibration `ready` flag oscillated. The hot working set
(indexes over raw notifications, decoded events and evidence tables) did
not fit in 128 MB, so reads kept evicting each other.

## Parameters and rationale

Sized for 8 GB RAM total, leaving headroom for collector + api + runtime
(Python/Rust processes, page cache for the OS, Docker).

| Parameter | Value | Why |
|---|---|---|
| `shared_buffers` | `2GB` | 25% of RAM, the standard starting point. Holds the hot index/heap pages for raw, decoded and evidence tables instead of re-reading them from disk under ingestion churn. |
| `effective_cache_size` | `5GB` | Planner hint for OS page cache + shared buffers. Tells the planner index scans are cheap because most of the working set is cached; the 4 GB default understated this host. |
| `work_mem` | `16MB` | Sorts/hashes in evidence and calibration queries spilled at 4 MB. Connection budget: api pool 12 + collector pool 12 + runtime + migrate + operator psql, capped by `max_connections=80`. Worst case is bounded: even 40 concurrent sorts at 16 MB (hashes may use 2× via `hash_mem_multiplier`) stay near ~1 GB transient, inside the headroom left by `shared_buffers`. |
| `maintenance_work_mem` | `512MB` | Faster `CREATE INDEX` (concurrent index migrations), `VACUUM` and `ANALYZE` on multi-GB tables. Only maintenance sessions use it, and few run at once. |
| `max_connections` | `80` | Pools need ~30; 80 leaves operator/migration room while bounding worst-case `work_mem` multiplication. Default 100 was not harmful, just unbudgeted. |
| `random_page_cost` | `1.1` | SSD storage. The 4.0 default is a spinning-disk assumption that biased the planner away from index scans this workload depends on. |
| `effective_io_concurrency` | `200` | SSD can service many parallel page fetches (bitmap heap scans, index-only probes). Default 1 assumed a single disk queue. |
| `checkpoint_timeout` | `15min` | Ingestion generates WAL continuously; 5 min default checkpoints forced frequent full-page-write bursts. |
| `checkpoint_completion_target` | `0.9` | Spread checkpoint writes over the interval instead of spiking I/O at the end. |
| `max_wal_size` | `4GB` | Lets checkpoints be time-driven rather than size-driven under ingestion; disk has headroom (59 GB free at tuning time). |
| `min_wal_size` | `1GB` | Recycle WAL segments instead of unlink/recreate churn. |
| `wal_compression` | `on` | Raw notification payloads compress well; trades a little CPU for less WAL I/O and smaller checkpoints. |
| `max_parallel_workers` | `4` | Matches 4 vCPU. Default 8 oversubscribed the host shared with collector/api/runtime. |
| `max_parallel_workers_per_gather` | `2` | One query may use half the machine; two heavy queries can still run side by side without starving ingestion. |
| `max_parallel_maintenance_workers` | `2` | Parallel index builds/vacuum without monopolising CPU. |
| `autovacuum_naptime` | `30s` | Hot tables churn fast (raw notifications, snapshots, observations); check twice as often as the 1 min default. |
| `autovacuum_vacuum_scale_factor` | `0.05` | Vacuum at 5% dead tuples instead of 20%: on multi-million-row tables 20% is hundreds of MB of bloat before autovacuum acts. |
| `autovacuum_analyze_scale_factor` | `0.02` | Fresher statistics for the planner after bulk deletes/inserts; stale stats caused bad plans on 2026-12-16. |
| `autovacuum_vacuum_cost_limit` | `2000` | Default 200 throttled vacuum to a crawl on SSD; 2000 lets it keep up with ingestion churn. `autovacuum_vacuum_cost_delay` stays at the 2 ms default. |
| `jit` | `off` | Workload is short OLTP-style evidence reads; JIT compilation overhead per query cost more than it saved. Revisit only if long analytical queries become hot. |

Deliberately untouched: `fsync` and `synchronous_commit` stay at their
durable defaults (the PAPER/LIVE ledger must not trade durability for
speed), credentials, ports and volumes are unchanged.

`shm_size: "1gb"` on the service gives parallel query dynamic shared
memory room beyond Docker's 64 MB default `/dev/shm`.

## Deploying a tuning change

Parameters are passed as container `command`, so a change needs the
postgres container recreated. Data lives in the `pumppilot-postgres`
volume and is untouched; expect a brief database restart (seconds to a
minute) during which collector/api/runtime retry or degrade fail-closed.

```bash
cd /opt/PumpPilot
git pull --ff-only origin main
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --no-deps postgres
docker compose --env-file deployment/.env -f deployment/docker-compose.yml ps postgres
```

Verify the live values (not just the file):

```bash
docker exec pumppilot-postgres-1 psql -U pumppilot -d pumppilot -At -c \
  "SELECT name, setting, unit FROM pg_settings WHERE name IN
   ('shared_buffers','effective_cache_size','work_mem','maintenance_work_mem',
    'max_connections','random_page_cost','effective_io_concurrency',
    'checkpoint_timeout','max_wal_size','wal_compression',
    'max_parallel_workers','max_parallel_workers_per_gather',
    'autovacuum_vacuum_scale_factor','jit') ORDER BY name;"
```

Then watch one PAPER cycle: candidate prefetch time, evidence-fetch
timeouts, `raw_retention_cycle` lines and calibration `ready` stability.

Rollback is reverting the compose change and recreating the container the
same way; no data migration is involved.

## Bloated tables: VACUUM FULL as a separate operator step

Tuning does not reclaim space already bloated. Measured 2026-12-16
(size vs live rows, statistics may be stale — re-check before acting):

- `collector_market_snapshots` ~6.2 GB / ~9k live
- `collector_ohlcv_candles` ~2.6 GB / ~3.1M live, ~380k dead
- `paper_strategy_observations` ~1.4 GB / ~11k live
- `collector_transfer_observations` ~1.3 GB / ~34k live
- `collector_wallet_funding_links` ~0.7 GB / ~17k live

`VACUUM FULL` rewrites the table and takes an `ACCESS EXCLUSIVE` lock for
the whole rewrite: reads and writes to that table block until it finishes.
It also needs free disk roughly equal to the table's live size (the new
copy) — check `df -h /` first. Do it as a deliberate operator step, one
table at a time, smallest first to validate timing, during a quiet
window; expect collector/API features touching that table to stall or
fail closed meanwhile. Suggested order:

```bash
docker exec pumppilot-postgres-1 psql -U pumppilot -d pumppilot -At -c \
  "SELECT relname, pg_size_pretty(pg_total_relation_size(relid)), n_live_tup, n_dead_tup
   FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 15;"
# then, per table, smallest bloated first:
docker exec pumppilot-postgres-1 psql -U pumppilot -d pumppilot -c \
  "VACUUM (FULL, ANALYZE) collector_wallet_funding_links;"
```

Order: `collector_wallet_funding_links`, `collector_transfer_observations`,
`paper_strategy_observations`, `collector_ohlcv_candles`,
`collector_market_snapshots` last (largest; also the one PAPER evidence
reads hit, so expect evidence timeouts during its rewrite).

Retention policy for these observation tables is a separate front: without
it they will bloat again, just more slowly with the autovacuum settings
above. `VACUUM FULL` is the one-off reclaim, not the fix for growth.

## pg_stat_statements

`shared_preload_libraries=pg_stat_statements` is set in the Compose postgres
command and migration 096 creates the extension. It needs a postgres
container recreate to take effect (postmaster-level setting); until then the
extension exists but its view errors. After recreating, attribute load with:

```bash
docker exec pumppilot-postgres-1 psql -U pumppilot -d pumppilot -At -c \
  "SELECT round(total_exec_time), calls, left(query, 120)
   FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 15;"
# reset counters before a measurement window:
docker exec pumppilot-postgres-1 psql -U pumppilot -d pumppilot -At -c \
  "SELECT pg_stat_statements_reset();"
```
