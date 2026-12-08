# Paper VPS recovery

Paper-only. This does not sign, broadcast, or enable live trading. Quorum stays two independent providers. Edit `deployment/.env` before the update script: after this change the script accepts only `publicnode` and `solana-public`.

## 1. Point the pair at the free endpoints

In `deployment/.env`, set these lines. Leave the bearer tokens empty. A Helius or Alchemy free-signup URL may replace either endpoint later; do not commit that key.

```
SOLANA_PROVIDER_A_ID=publicnode
SOLANA_PROVIDER_A_HTTP=https://solana-rpc.publicnode.com
SOLANA_PROVIDER_A_WS=wss://solana-rpc.publicnode.com
SOLANA_PROVIDER_A_BEARER_TOKEN=
SOLANA_PROVIDER_B_ID=solana-public
SOLANA_PROVIDER_B_HTTP=https://api.mainnet-beta.solana.com
SOLANA_PROVIDER_B_WS=wss://api.mainnet-beta.solana.com
SOLANA_PROVIDER_B_BEARER_TOKEN=
```

`publicnode` is PublicNode. `solana-public` is the Solana Foundation endpoint, not PublicNode. On 2026-12-08 PublicNode did not deliver Pump `logsSubscribe` mentions during a 20 second confirmed probe, and `solana.drpc.org` returned HTTP 403. Event quorum stays closed until both providers emit the same logs. That is fail-closed, not a one-provider mode.

## 2. Update

```bash
cd /opt/PumpPilot
git checkout main
git pull --ff-only origin main
bash deployment/apply_vps_update.sh
```

The script backs up Postgres, applies migrations, and rebuilds the API, collector, and paper runtime. Wait until it exits 0. The first index build can take tens of minutes.

## 3. Reconcile the solana-public integrity latch

Run this only after `publicnode` is connected and not integrity-blocked. The command blocks for about five minutes. Both confirmed slot series must move forward together and stay past the old regression watermark. It does not clear a manual integrity hold.

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector \
  python -m collector.reconcile_provider_quorum --provider-id solana-public --observation-minutes 5
```

Success prints `provider_integrity_reconciled`, `signing_enabled` false, and `auto_unblocked` false. If PublicNode is down or its slots disagree, the command exits and the latch stays set.

## 4. Unpause the paper account

Use the account id already in `deployment/.env` as `PAPER_ACCOUNT_ID`. This clears `paused`, `entries_frozen`, and `entry_freeze_cause=integrity` only. It refuses a risk-limit freeze and any live control that is not `disabled`.

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector \
  python -m collector.paper_account_unpause --account-id "$PAPER_ACCOUNT_ID" --reason "owner requested paper restart on free rpc"
```

If that shell does not have `PAPER_ACCOUNT_ID`, pass the UUID from `deployment/.env` directly. Success includes `"signing_enabled": false` and `"status": "unpause"`.

Restart the paper runtime so the process adopts the cleared row instead of writing the old pause back:

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --force-recreate --no-deps paper-runtime
```

If quotes or provider quorum are still missing, the runtime may set `entries_frozen` again with `entry_freeze_cause=stale_or_missing_inputs`. That is fail-closed. It does not by itself set `paused`. A `risk_limit` cause is not cleared by this command.

## 5. Verify

```bash
cd /opt/PumpPilot
bash scripts/paper-runtime-vps-diagnostic.sh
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
       WHERE observed_at >= now() - interval '5 minutes') AS curve_5m
 """,
 "candidates": """
   SELECT count(*) FILTER (WHERE candidate_state <> 'expired') AS active_candidates,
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

Expected when the free pair is actually healthy: `quorum_pair_fresh` is 2. Fresh quotes and active candidates can still be 0 while Pump log mentions are missing from one provider. `execution_ready` stays 0. `signing_enabled` stays false.

```bash
cd /opt/PumpPilot
docker compose --env-file deployment/.env -f deployment/docker-compose.yml exec -T postgres \
  sh -lc 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
    SELECT account_id, paused, entries_frozen, entry_freeze_cause
    FROM paper_accounts ORDER BY created_at;
    SELECT event_type, reason, occurred_at
    FROM paper_integrity_events ORDER BY occurred_at DESC LIMIT 5;
  "'
```

After a successful unpause, the account row has `paused` false, `entries_frozen` false, and `entry_freeze_cause` null, and the newest integrity event is `operator_unpause`.
