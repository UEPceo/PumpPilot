#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ENV_FILE="deployment/.env"
if [[ $# -ne 0 ]]; then
  echo "This acceptance path is intent-bound; it selects the exact route from a fresh localnet candidate intent and accepts no manual manifest." >&2
  exit 2
fi
if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing deployment/.env; copy deployment/.env.example and configure the existing PAPER account first" >&2
  exit 2
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f deployment/docker-compose.yml)
ORIGINAL_PAPER_ACCOUNT_ID="$("${COMPOSE[@]}" config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["services"]["paper-runtime"]["environment"]["PAPER_ACCOUNT_ID"])')"
ORIGINAL_PAPER_RUNTIME_RUNNING=false
if "${COMPOSE[@]}" ps --services --filter status=running | grep -Fxq "paper-runtime"; then
  ORIGINAL_PAPER_RUNTIME_RUNNING=true
fi
if [[ ! "$ORIGINAL_PAPER_ACCOUNT_ID" =~ ^[0-9a-fA-F-]{36}$ ]]; then
  echo "configured PAPER_ACCOUNT_ID could not be resolved; refusing localnet acceptance" >&2
  exit 2
fi

P0_TEST_ACCOUNT_ID=""
ROUND_TRIP_ID=""
RUN_LABEL="PumpPilot P0 intent acceptance $(date -u +%Y%m%dT%H%M%S)-${BASHPID}"
cleanup() {
  set +e
  if [[ -n "$P0_TEST_ACCOUNT_ID" ]]; then
    env "PAPER_ACCOUNT_ID=$P0_TEST_ACCOUNT_ID" "${COMPOSE[@]}" stop paper-runtime >/dev/null 2>&1 || true
  fi
  if [[ "$ORIGINAL_PAPER_RUNTIME_RUNNING" == "true" ]]; then
    env "PAPER_ACCOUNT_ID=$ORIGINAL_PAPER_ACCOUNT_ID" "${COMPOSE[@]}" up -d paper-runtime >/dev/null 2>&1 || true
  else
    env "PAPER_ACCOUNT_ID=$ORIGINAL_PAPER_ACCOUNT_ID" "${COMPOSE[@]}" stop paper-runtime >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "Building API, collector, PAPER runtime and isolated localnet worker/runner"
"${COMPOSE[@]}" --profile localnet build api collector paper-runtime localnet-paper-worker localnet-runner
"${COMPOSE[@]}" up -d api collector

echo "Creating an isolated research account for this localnet acceptance run"
P0_TEST_ACCOUNT_ID="$("${COMPOSE[@]}" exec -T api python - "$RUN_LABEL" <<'PY'
import asyncio, os, sys
import asyncpg
from collector.paper_ledger import create_paper_account

async def main():
    label = sys.argv[1]
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            existing = await conn.fetchval(
                "SELECT account_id FROM paper_accounts WHERE account_mode='research' AND label=$1",
                label,
            )
        account_id = existing or await create_paper_account(pool, "research", label)
        print(account_id)
    finally:
        await pool.close()

asyncio.run(main())
PY
)"
if [[ ! "$P0_TEST_ACCOUNT_ID" =~ ^[0-9a-fA-F-]{36}$ ]]; then
  echo "isolated localnet research account creation failed; refusing to run" >&2
  exit 2
fi
COMPOSE_TEST=(env "PAPER_ACCOUNT_ID=$P0_TEST_ACCOUNT_ID" "${COMPOSE[@]}")

echo "Starting PAPER observer only on the isolated research account"
"${COMPOSE_TEST[@]}" up -d paper-runtime

find_localnet_intent() {
  "${COMPOSE[@]}" exec -T api python - "$P0_TEST_ACCOUNT_ID" <<'PY'
import asyncio, sys, os
from uuid import UUID
import asyncpg

async def main():
    account_id = UUID(sys.argv[1])
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT i.intent_id,i.mint,i.route_venue,
                          COALESCE(i.pool_address,i.bonding_curve_address) AS route_address,
                          i.route_fingerprint_sha256,
                          (EXTRACT(EPOCH FROM (now()-i.created_at))*1000)::bigint AS age_ms
                   FROM paper_localnet_candidate_intents i
                   JOIN paper_strategy_observations o
                     ON o.account_id=i.account_id AND o.observation_id=i.observation_id
                    AND o.mint=i.mint AND o.action=i.strategy_action
                   JOIN paper_accounts a ON a.account_id=i.account_id
                   WHERE i.account_id=$1 AND i.status='queued'
                     AND i.attempt_count=0
                     AND i.created_at BETWEEN now()-interval '120 seconds' AND now()
                     AND i.route_observed_at_ms BETWEEN
                         (EXTRACT(EPOCH FROM (now()-interval '120 seconds'))*1000)::bigint
                         AND (EXTRACT(EPOCH FROM now())*1000)::bigint
                     AND o.action IN ('EnterPaper','EnterPaperResearch')
                     AND a.paused IS FALSE AND a.entries_frozen IS FALSE
                     AND NOT EXISTS (
                       SELECT 1 FROM paper_strategy_observations newer
                       WHERE newer.account_id=o.account_id AND newer.mint=o.mint
                         AND (newer.observed_at_ms,newer.created_at,newer.observation_id)
                             > (o.observed_at_ms,o.created_at,o.observation_id)
                     )
                   ORDER BY i.created_at DESC,i.intent_id DESC LIMIT 1""",
                account_id,
            )
        if row is not None and row["age_ms"] is not None and 0 <= row["age_ms"] <= 120000:
            print("|".join((
                str(row["intent_id"]), row["mint"], row["route_venue"],
                row["route_address"], row["route_fingerprint_sha256"].strip(),
            )))
    finally:
        await pool.close()

asyncio.run(main())
PY
}

echo "Waiting up to 10 minutes for a fresh, strategy-approved venue-typed localnet intent"
INTENT=""
for _attempt in $(seq 1 300); do
  INTENT="$(find_localnet_intent)"
  if [[ -n "$INTENT" ]]; then break; fi
  sleep 2
done
if [[ -z "$INTENT" ]]; then
  echo "No fresh Pump/PumpSwap localnet intent was produced; no localnet transaction was executed" >&2
  exit 6
fi
IFS='|' read -r INTENT_ID MINT ROUTE_VENUE ROUTE_ADDRESS ROUTE_FINGERPRINT <<< "$INTENT"
if [[ ! "$INTENT_ID" =~ ^[0-9a-fA-F-]{36}$ || ! "$ROUTE_FINGERPRINT" =~ ^[0-9a-f]{64}$ ]]; then
  echo "candidate intent identity is malformed; refusing execution" >&2
  exit 6
fi
ROUND_TRIP_ID="p0-${INTENT_ID//-/}"
echo "Selected intent $INTENT_ID mint=$MINT venue=$ROUTE_VENUE route=$ROUTE_ADDRESS"

echo "Stopping the isolated PAPER observer to freeze the exact intent and observation"
"${COMPOSE_TEST[@]}" stop paper-runtime

echo "Executing exactly one queued intent through the loopback-only worker"
"${COMPOSE_TEST[@]}" --profile localnet run --build --rm --no-deps \
  -e PAPER_LOCALNET_WORKER_ENABLED=true \
  -e PAPER_LOCALNET_WORKER_ONCE=true \
  localnet-paper-worker

INTENT_STATUS="$("${COMPOSE[@]}" exec -T api python - "$INTENT_ID" <<'PY'
import asyncio, sys, os
from uuid import UUID
import asyncpg

async def main():
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status,last_error,result FROM paper_localnet_candidate_intents WHERE intent_id=$1",
                UUID(sys.argv[1]),
            )
        if row is None:
            print("missing")
        else:
            print(row["status"])
            if row["last_error"]:
                print(row["last_error"], file=sys.stderr)
    finally:
        await pool.close()

asyncio.run(main())
PY
)"
if [[ "$INTENT_STATUS" != "completed" ]]; then
  echo "localnet worker did not complete the exact intent (status=$INTENT_STATUS); refusing to continue" >&2
  exit 5
fi

echo "Injecting a crash boundary after the durable BUY commit"
set +e
timeout 35s "${COMPOSE_TEST[@]}" run --build --rm --no-deps \
  -e PAPER_P0_TEST_FAIL_AFTER_BUY_COMMIT=1 \
  -e PAPER_RECONCILE_INTERVAL_SECONDS=5 \
  -e PAPER_OBSERVATION_MINUTES=1 \
  paper-runtime
FAILPOINT_STATUS=$?
set -e
if [[ "$FAILPOINT_STATUS" -ne 124 ]]; then
  echo "P0 BUY-commit failure-injection daemon exited unexpectedly: $FAILPOINT_STATUS" >&2
  exit 4
fi

"${COMPOSE_TEST[@]}" --profile localnet run --rm --no-deps localnet-runner \
  --verify-buy-committed --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting isolated PAPER runtime; it must recover the committed BUY and exact SELL"
"${COMPOSE_TEST[@]}" up -d --build paper-runtime
"${COMPOSE_TEST[@]}" --profile localnet run --rm --no-deps localnet-runner \
  --wait-verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting once more to verify closed-outcome restoration into the isolated learner"
RESTARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
"${COMPOSE_TEST[@]}" restart paper-runtime
RESTORED_CLOSED_OUTCOMES=""
for _attempt in $(seq 1 30); do
  RESTORED_CLOSED_OUTCOMES="$("${COMPOSE_TEST[@]}" logs --since="$RESTARTED_AT" paper-runtime 2>/dev/null \
    | grep -Eo '"restored_closed_outcomes":[0-9]+' | tail -n 1 | cut -d: -f2 || true)"
  if [[ -n "$RESTORED_CLOSED_OUTCOMES" && "$RESTORED_CLOSED_OUTCOMES" -ge 1 ]]; then
    break
  fi
  sleep 2
done
if [[ -z "$RESTORED_CLOSED_OUTCOMES" || "$RESTORED_CLOSED_OUTCOMES" -lt 1 ]]; then
  echo "Isolated PAPER runtime did not confirm closed-outcome learner restoration after restart" >&2
  "${COMPOSE_TEST[@]}" logs --tail=100 paper-runtime >&2 || true
  exit 3
fi

"${COMPOSE_TEST[@]}" --profile localnet run --rm --no-deps localnet-runner \
  --verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "P0 intent-bound localnet BUY/SELL, recovery, learner restoration and idempotency passed in isolated research account $P0_TEST_ACCOUNT_ID: $ROUND_TRIP_ID"
