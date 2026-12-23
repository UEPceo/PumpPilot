#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
ENV_FILE=deployment/.env
BASE=deployment/docker-compose.yml
OVERRIDE=deployment/docker-compose.research.yml
[[ -f "$ENV_FILE" && -f "$BASE" && -f "$OVERRIDE" ]] || { echo 'ERROR: required deployment files missing' >&2; exit 2; }
chmod 600 "$ENV_FILE"
COMPOSE=(docker compose --env-file "$ENV_FILE" -f "$BASE" -f "$OVERRIDE")

echo 'Ensuring API/migrations are available; existing PAPER runtime is not restarted.'
"${COMPOSE[@]}" up -d api

RESEARCH_ID="$(sed -n 's/^PAPER_RESEARCH_ACCOUNT_ID=//p' "$ENV_FILE" | tail -n 1)"
if [[ -z "$RESEARCH_ID" ]]; then
  RESEARCH_ID="$("${COMPOSE[@]}" exec -T api python - <<'PY'
import asyncio, os
import asyncpg
from collector.paper_ledger import create_paper_account
async def main():
    pool = await asyncpg.create_pool(os.environ['DATABASE_URL'], min_size=1, max_size=2)
    try:
        account_id = await create_paper_account(pool, 'research', 'PumpPilot continuous localnet research')
        async with pool.acquire() as conn:
            await conn.execute(
                'UPDATE paper_accounts SET paused=FALSE,entries_frozen=FALSE WHERE account_id=$1 AND account_mode=$2',
                account_id, 'research')
        print(account_id)
    finally:
        await pool.close()
asyncio.run(main())
PY
  )"
  [[ "$RESEARCH_ID" =~ ^[0-9a-fA-F-]{36}$ ]] || { echo 'ERROR: failed to provision research account' >&2; exit 2; }
  printf '\n# Dedicated continuous PAPER research/localnet account.\nPAPER_RESEARCH_ACCOUNT_ID=%s\n' "$RESEARCH_ID" >> "$ENV_FILE"
  chmod 600 "$ENV_FILE"
else
  [[ "$RESEARCH_ID" =~ ^[0-9a-fA-F-]{36}$ ]] || { echo 'ERROR: PAPER_RESEARCH_ACCOUNT_ID is not a UUID' >&2; exit 2; }
  "${COMPOSE[@]}" exec -T api python - "$RESEARCH_ID" <<'PY'
import asyncio, os, sys
from uuid import UUID
import asyncpg
async def main():
    pool = await asyncpg.create_pool(os.environ['DATABASE_URL'], min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                'SELECT account_mode,label,paused,entries_frozen FROM paper_accounts WHERE account_id=$1', UUID(sys.argv[1]))
        if row is None or row['account_mode'] != 'research' or row['label'] != 'PumpPilot continuous localnet research':
            raise RuntimeError('configured UUID is not the dedicated research account')
        if row['paused'] or row['entries_frozen']:
            raise RuntimeError('research account is paused/frozen; refusing implicit unpause')
        print('existing research account verified active')
    finally:
        await pool.close()
asyncio.run(main())
PY
fi

PRODUCTION_ID="$("${COMPOSE[@]}" config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["services"]["paper-runtime"]["environment"]["PAPER_ACCOUNT_ID"])')"
[[ "$RESEARCH_ID" != "$PRODUCTION_ID" ]] || { echo 'ERROR: research and production account IDs must differ' >&2; exit 2; }
"${COMPOSE[@]}" --profile research --profile localnet config --quiet

echo 'Starting only the parallel research runtime and persistent localnet worker.'
# Build-once + --no-build --no-deps (2026-12-23): an up --build here
# rebuilt shared tags through dependencies (migrate/api) and could
# recreate api from a newer pumppilot-collector:latest than the
# running collector, the deploy #706 mismatch. Build only the two
# research representatives, then start exactly those two services;
# api/migrate/collector/paper-runtime are not touched.
"${COMPOSE[@]}" --profile research --profile localnet build --no-deps paper-runtime-research localnet-paper-worker-research
"${COMPOSE[@]}" --profile research --profile localnet up -d --no-build --no-deps paper-runtime-research localnet-paper-worker-research

echo '=== Research services ==='
"${COMPOSE[@]}" --profile research --profile localnet ps paper-runtime-research localnet-paper-worker-research
RUNNING_SERVICES="$("${COMPOSE[@]}" --profile research --profile localnet ps --status running --services)"
grep -Fxq paper-runtime-research <<< "$RUNNING_SERVICES" || { echo 'ERROR: research runtime is not running' >&2; exit 5; }
grep -Fxq localnet-paper-worker-research <<< "$RUNNING_SERVICES" || { echo 'ERROR: research localnet worker is not running' >&2; exit 5; }
WORKER_READY=false
for attempt in $(seq 1 15); do
  WORKER_LOGS="$("${COMPOSE[@]}" logs --tail=50 localnet-paper-worker-research 2>&1 || true)"
  if grep -Fq 'paper_localnet_worker_ready cluster=localnet_only queue=candidate_intents' <<< "$WORKER_LOGS"; then WORKER_READY=true; break; fi
  sleep 2
done
if [[ "$WORKER_READY" != true ]]; then
  printf '%s\n' "$WORKER_LOGS" >&2
  echo 'ERROR: localnet worker did not report its localnet-only ready state' >&2
  exit 5
fi
WORKER_ACCOUNT="$("${COMPOSE[@]}" exec -T localnet-paper-worker-research python -c 'import os; print(os.environ.get("PAPER_ACCOUNT_ID", ""))')"
[[ "$WORKER_ACCOUNT" == "$RESEARCH_ID" ]] || { echo 'ERROR: worker account binding mismatch' >&2; exit 5; }
echo 'Worker ready: persistent polling enabled, cluster=localnet_only, account binding verified.'
echo '=== Account isolation ==='
"${COMPOSE[@]}" exec -T api python - "$RESEARCH_ID" "$PRODUCTION_ID" <<'PY'
import asyncio, os, sys
from uuid import UUID
import asyncpg
async def main():
    research, production = UUID(sys.argv[1]), UUID(sys.argv[2])
    if research == production: raise SystemExit('FAIL: account IDs collide')
    pool = await asyncpg.create_pool(os.environ['DATABASE_URL'], min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch('SELECT account_id,account_mode,paused,entries_frozen FROM paper_accounts WHERE account_id=ANY($1::uuid[])', [research, production])
        if len(rows) != 2: raise SystemExit('FAIL: account records missing')
        r = next(x for x in rows if x['account_id'] == research)
        p = next(x for x in rows if x['account_id'] == production)
        if r['account_mode'] != 'research' or r['paused'] or r['entries_frozen']: raise SystemExit('FAIL: research account is not active')
        print(f"research={r['account_id']} mode={r['account_mode']} paused={r['paused']} frozen={r['entries_frozen']}")
        print(f"production={p['account_id']} mode={p['account_mode']} paused={p['paused']} frozen={p['entries_frozen']} (untouched)")
    finally: await pool.close()
asyncio.run(main())
PY
echo 'Continuous localnet research services requested. No Mainnet signing/broadcast is configured.'
