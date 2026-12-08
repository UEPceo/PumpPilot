# Paper VPS recovery

Run this on the paper VPS after the schema, integrity, calibration, and stale-freeze changes are on `main`. It does not clear a risk or integrity pause, sign a transaction, or enable live trading. Chainstack HTTP 403 is an external key or plan failure; fix that before expecting quotes or a cleared integrity latch.

## Update

```bash
cd /opt/PumpPilot
git checkout main
git pull --ff-only origin main
bash deployment/apply_vps_update.sh
```

The script pulls `main`, backs up Postgres, applies migrations, then rebuilds and recreates the API, collector, and paper runtime. The image entrypoint also migrates before those processes start. The first boot can spend tens of minutes building the raw-table indexes. Wait until `apply_vps_update.sh` exits 0. Do not start a second copy while it is running.

If the script stops on disk space, a dirty tree, or a non-research account, fix that exact error before rerunning it.

## Resolve the solana-public integrity latch

Do this only after Chainstack is accepting HTTP again. The command refuses a disconnected, stale, or integrity-blocked peer, and it refuses a single slot sample. It blocks for about five minutes while both providers' confirmed slots must move forward together and stay past the unresolved regression watermark.

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector \
  python -m collector.reconcile_provider_quorum --provider-id solana-public --observation-minutes 5
```

A successful run prints `provider_integrity_reconciled` and `signing_enabled: false`. `auto_unblocked` is false: this was an operator command, not a heartbeat. If the peer is still HTTP 403, the command exits with `rpc_http_403_forbidden` or `independent_provider_not_healthy` and leaves the latch set.

## Verify

```bash
cd /opt/PumpPilot
bash scripts/paper-runtime-vps-diagnostic.sh
```

Then count the fresh independent pair, recent quotes, and live candidates:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml exec -T collector \
  python - <<'PY'
import asyncio, json, os
import asyncpg

SQL = {
 "quorum_pair_fresh": """
   SELECT count(*) AS quorum_pair_fresh
   FROM collector_feeds
   WHERE provider_id IN ('publicnode','solana-public')
     AND enabled AND connected AND NOT integrity_blocked
     AND last_heartbeat_at >= now() - interval '30 seconds'
 """,
 "fresh_quotes": """
   SELECT
     (SELECT count(*) FROM collector_jupiter_route_quotes
       WHERE observed_at >= now() - interval '5 minutes') AS jupiter_5m,
     (SELECT count(*) FROM pumpfun_curve_quotes
       WHERE observed_at >= now() - interval '5 minutes') AS curve_5m,
     (SELECT count(*) FROM pumpfun_pumpswap_quotes
       WHERE observed_at >= now() - interval '5 minutes') AS pumpswap_5m
 """,
 "candidates": """
   SELECT count(*) FILTER (WHERE candidate_state <> 'expired') AS active_candidates,
          count(*) FILTER (WHERE candidate_state = 'expired') AS expired_candidates,
          max(last_seen_at) AS latest_seen
   FROM paper_candidate_queue
 """,
}

async def main():
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=8, command_timeout=8)
    try:
        for name, sql in SQL.items():
            rows = await conn.fetch(sql)
            print(json.dumps({"metric": name, "rows": [dict(row) for row in rows]}, default=str))
    finally:
        await conn.close()

asyncio.run(main())
PY
```

`quorum_pair_fresh` must be 2. At least one of `jupiter_5m` or `curve_5m` must be greater than 0, and `active_candidates` must be greater than 0, before treating the paper loop as able to see a new candidate. `execution_ready` stays 0: these quotes are not executable orders.

The configured paper account is not unpaused by this procedure. If `paused` is still true, read the latch and leave it set when the cause is `integrity` or `risk_limit`:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml exec -T postgres \
  sh -lc 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
    SELECT account_id, paused, entries_frozen, entry_freeze_cause
    FROM paper_accounts
    ORDER BY created_at;
    SELECT event_type, reason, occurred_at
    FROM paper_integrity_events
    ORDER BY occurred_at DESC
    LIMIT 10;
  "'
```

`entry_freeze_cause` of `integrity` or `risk_limit` is not cleared by a healthy market. `stale_or_missing_inputs` clears itself only after the inputs that froze it are healthy again.

## What stays outside this repository

- Chainstack HTTP 403. The collector logs `http_403_forbidden` and `provider_authorization_rejected`, then excludes that provider from quorum. Rotating the key or plan is an operator action.
- Which two RPC providers are configured. Quorum remains two independent providers at 100 percent coverage. This runbook does not add a third provider and does not accept a single provider.
- `launch_checkpoints` stays empty until its producer is deployed separately.
