#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ENV_FILE="deployment/.env"
MANIFEST_HOST="${1:-}"
MANIFEST_ARGS=()
AUTO_MANIFEST=0
if [[ -n "$MANIFEST_HOST" ]]; then
  MANIFEST_CONTAINER="/app/$MANIFEST_HOST"
  MANIFEST_ARGS=(--manifest "$MANIFEST_CONTAINER")
else
  AUTO_MANIFEST=1
fi
ROUND_TRIP_ID="${ROUND_TRIP_ID:-p0-localnet-$(date -u +%Y%m%dT%H%M%S)-$$}"
QUOTE_BUDGET="${P0_QUOTE_BUDGET_LAMPORTS:-10000000}"
BUY_AMOUNT="${P0_BUY_TOKEN_AMOUNT_RAW:-1000000}"
MIN_BUY="${P0_MIN_BUY_TOKEN_RAW:-1}"
MIN_SELL="${P0_MIN_SELL_QUOTE_RAW:-1}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing deployment/.env; copy deployment/.env.example and configure the existing PAPER account first" >&2
  exit 2
fi
if [[ -n "$MANIFEST_HOST" && ! -f "$MANIFEST_HOST" ]]; then
  echo "missing localnet manifest: $MANIFEST_HOST" >&2
  exit 2
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f deployment/docker-compose.yml)
# Preserve the operator's configured account. All acceptance writes go to a
# unique research account so localnet test outcomes cannot train the production
# PAPER learner or enter the OOS evidence sample.
ORIGINAL_PAPER_ACCOUNT_ID="$("${COMPOSE[@]}" config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["services"]["paper-runtime"]["environment"]["PAPER_ACCOUNT_ID"])')"
if [[ ! "$ORIGINAL_PAPER_ACCOUNT_ID" =~ ^[0-9a-fA-F-]{36}$ ]]; then
  echo "configured PAPER_ACCOUNT_ID could not be resolved; refusing localnet acceptance" >&2
  exit 2
fi

P0_TEST_ACCOUNT_ID=""
CHECK_LOG=""
cleanup() {
  set +e
  if [[ -n "$P0_TEST_ACCOUNT_ID" ]]; then
    env "PAPER_ACCOUNT_ID=$P0_TEST_ACCOUNT_ID" "${COMPOSE[@]}" stop paper-runtime >/dev/null 2>&1 || true
  fi
  env "PAPER_ACCOUNT_ID=$ORIGINAL_PAPER_ACCOUNT_ID" "${COMPOSE[@]}" up -d paper-runtime >/dev/null 2>&1 || true
  [[ -z "$CHECK_LOG" ]] || rm -f "$CHECK_LOG"
}
trap cleanup EXIT

echo "Building API, collector, PAPER runtime and isolated localnet runner"
"${COMPOSE[@]}" --profile localnet build api collector paper-runtime localnet-runner
"${COMPOSE[@]}" up -d api collector

echo "Creating an isolated research account for this localnet acceptance run"
P0_TEST_ACCOUNT_ID="$("${COMPOSE[@]}" exec -T api python - "$ROUND_TRIP_ID" <<'PY'
import asyncio, sys, os
import asyncpg
from collector.paper_ledger import create_paper_account

async def main():
    label = "PumpPilot P0 localnet acceptance " + sys.argv[1]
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

# Run the candidate/strategy observer against the isolated account only. The
# normal account is restored by the EXIT trap on success, error or interruption.
"${COMPOSE_TEST[@]}" up -d paper-runtime

find_entry_decision() {
  local mint_filter="$1"
  local require_pool="$2"
  "\${COMPOSE[@]}" exec -T api python - "$P0_TEST_ACCOUNT_ID" "$mint_filter" "$require_pool" <<'PY'
import asyncio, sys, os
from uuid import UUID
import asyncpg

async def main():
    account_id = UUID(sys.argv[1])
    mint_filter = sys.argv[2] or None
    require_pool = sys.argv[3].lower() == "true"
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """WITH latest AS (
                     SELECT DISTINCT ON (d.mint)
                            d.decision_id,d.mint,d.action,d.created_at
                     FROM paper_decisions d
                     WHERE d.account_id=$1
                       AND ($2::text IS NULL OR d.mint=$2)
                     ORDER BY d.mint,d.created_at DESC,d.decision_id DESC
                   )
                   SELECT l.decision_id,l.mint,
                          (EXTRACT(EPOCH FROM (now()-l.created_at))*1000)::bigint AS age_ms
                   FROM latest l
                   JOIN paper_accounts a ON a.account_id=$1
                   WHERE l.action IN ('EnterPaper','EnterPaperResearch')
                     AND l.created_at >= now()-interval '120 seconds'
                     AND a.paused IS FALSE AND a.entries_frozen IS FALSE
                     AND (
                       NOT $3::boolean OR EXISTS (
                         SELECT 1 FROM collector_market_snapshots m
                         WHERE m.dex_id='pumpswap' AND m.target_is_base=TRUE
                           AND m.quote_token_address='So11111111111111111111111111111111111111112'
                           AND m.token_mint=l.mint AND m.base_token_address=l.mint
                           AND m.observed_at >= now()-interval '120 seconds'
                           AND m.observed_at <= now()
                           AND m.liquidity_quote >= 0.05 AND m.liquidity_usd >= 50
                       )
                     )
                   ORDER BY l.created_at DESC LIMIT 1""",
                account_id, mint_filter, require_pool,
            )
        if row is not None and row["age_ms"] is not None and 0 <= row["age_ms"] <= 120000:
            print(f"{row['decision_id']}|{row['mint']}")
    finally:
        await pool.close()

asyncio.run(main())
PY
}

if [[ "$AUTO_MANIFEST" -eq 1 ]]; then
  echo "Waiting for a fresh PAPER entry decision whose mint has an eligible SOL-quoted PumpSwap pool"
  DECISION=""
  for _attempt in $(seq 1 300); do
    DECISION="$(find_entry_decision "" true)"
    if [[ -n "$DECISION" ]]; then break; fi
    sleep 2
  done
  if [[ -z "$DECISION" ]]; then
    echo "No fresh strategy-approved mint with an eligible PumpSwap pool appeared within 10 minutes; no localnet trade was executed" >&2
    exit 6
  fi
  IFS='|' read -r DECISION_ID MINT <<< "$DECISION"
  MANIFEST_ARGS=(--auto-manifest --mint "$MINT")
  echo "Selected strategy-approved mint $MINT and decision $DECISION_ID"
else
  echo "Verifying the supplied localnet manifest and resolving its mint"
  CHECK_LOG="$(mktemp)"
  if ! "\${COMPOSE_TEST[@]}" --profile localnet run --rm --no-deps localnet-runner \
      "\${MANIFEST_ARGS[@]}" --check-only >"$CHECK_LOG" 2>&1; then
    cat "$CHECK_LOG" >&2
    echo "Supplied manifest failed localnet owner/venue checks; no trade was executed" >&2
    exit 5
  fi
  cat "$CHECK_LOG"
  MINT="$(python3 -c 'import json,sys; lines=open(sys.argv[1]).read().splitlines(); values=[json.loads(line) for line in lines if line.lstrip().startswith("{")]; print(next(item["mint"] for item in reversed(values) if item.get("status")=="P0_LOCALNET_MANIFEST_READY"))' "$CHECK_LOG")"
  rm -f "$CHECK_LOG"
  CHECK_LOG=""
  echo "Waiting for a fresh PAPER entry decision bound to manifest mint $MINT"
  DECISION=""
  for _attempt in $(seq 1 60); do
    DECISION="$(find_entry_decision "$MINT" false)"
    if [[ -n "$DECISION" ]]; then break; fi
    sleep 2
  done
  if [[ -z "$DECISION" ]]; then
    echo "No fresh strategy-approved PAPER decision for the manifest mint; no localnet transaction was executed" >&2
    exit 6
  fi
  IFS='|' read -r DECISION_ID DECISION_MINT <<< "$DECISION"
  if [[ "$DECISION_MINT" != "$MINT" ]]; then
    echo "PAPER decision mint did not match the supplied manifest; refusing execution" >&2
    exit 6
  fi
fi

echo "Stopping the isolated PAPER observer to freeze the exact decision identity"
"\${COMPOSE_TEST[@]}" stop paper-runtime

echo "Rechecking a fresh PumpSwap pool and on-chain owner verification for $MINT"
CHECK_LOG="$(mktemp)"
if ! "\${COMPOSE_TEST[@]}" --profile localnet run --rm --no-deps localnet-runner \
    "\${MANIFEST_ARGS[@]}" --check-only >"$CHECK_LOG" 2>&1; then
  cat "$CHECK_LOG" >&2
  echo "No eligible, owner-verified pool for the strategy-approved mint; no localnet trade was executed" >&2
  exit 5
fi
cat "$CHECK_LOG"
rm -f "$CHECK_LOG"
CHECK_LOG=""

echo "Checking that the exact StrategyInput for $MINT passes the real Rust entry gate"
"${COMPOSE_TEST[@]}" run --rm --no-deps -e PAPER_RUNTIME_PREFLIGHT_MINT="$MINT" paper-runtime

echo "Running isolated localnet BUY->SELL round trip: $ROUND_TRIP_ID"
"${COMPOSE_TEST[@]}" --profile localnet run --build --rm localnet-runner \
  "${MANIFEST_ARGS[@]}" --fresh --round-trip-id "$ROUND_TRIP_ID" \
  --decision-id "$DECISION_ID" \
  --quote-budget-lamports "$QUOTE_BUDGET" \
  --buy-token-amount-raw "$BUY_AMOUNT" \
  --minimum-buy-token-raw "$MIN_BUY" \
  --minimum-sell-quote-raw "$MIN_SELL" --execute-only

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

"${COMPOSE_TEST[@]}" --profile localnet run --rm localnet-runner \
  --verify-buy-committed --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting the isolated PAPER runtime; it must recover the open BUY and commit the exact SELL"
"${COMPOSE_TEST[@]}" up -d --build paper-runtime
"${COMPOSE_TEST[@]}" --profile localnet run --rm localnet-runner \
  --wait-verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting once more to verify the closed outcome is restored into the isolated learner"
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

"${COMPOSE_TEST[@]}" --profile localnet run --rm localnet-runner \
  --verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "P0 localnet ledger, BUY recovery, SELL close, learner restoration and idempotency passed in isolated research account $P0_TEST_ACCOUNT_ID: $ROUND_TRIP_ID"
