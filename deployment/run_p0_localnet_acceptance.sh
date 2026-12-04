#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ENV_FILE="deployment/.env"
MANIFEST_HOST="${1:-}"
MANIFEST_ARGS=()
if [[ -n "$MANIFEST_HOST" ]]; then
  MANIFEST_CONTAINER="/app/${MANIFEST_HOST}"
  MANIFEST_ARGS=(--manifest "$MANIFEST_CONTAINER")
else
  MANIFEST_ARGS=(--auto-manifest)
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
# Never leave the normal PAPER daemon stopped if a localnet check aborts.
trap '"${COMPOSE[@]}" up -d paper-runtime >/dev/null 2>&1 || true; [[ -z "${CHECK_LOG:-}" ]] || rm -f "$CHECK_LOG"' EXIT

echo "Building and refreshing the API, collector, PAPER daemon and isolated localnet runner"
"${COMPOSE[@]}" --profile localnet build api collector paper-runtime localnet-runner
"${COMPOSE[@]}" up -d api collector paper-runtime

echo "Waiting for a fresh PumpSwap SOL pool and on-chain owner verification"
CHECK_LOG="$(mktemp)"
MANIFEST_READY=0
for _attempt in $(seq 1 60); do
  if "${COMPOSE[@]}" --profile localnet run --rm --no-deps localnet-runner \
      "${MANIFEST_ARGS[@]}" --check-only >"$CHECK_LOG" 2>&1; then
    cat "$CHECK_LOG"
    MANIFEST_READY=1
    break
  fi
  sleep 10
done
if [[ "$MANIFEST_READY" -ne 1 ]]; then
  cat "$CHECK_LOG" >&2
  echo "No fresh eligible pool was available after 10 minutes; no localnet trade was executed" >&2
  exit 5
fi
MINT="$(python3 -c 'import json,sys; lines=open(sys.argv[1]).read().splitlines(); values=[json.loads(line) for line in lines if line.lstrip().startswith("{")]; print(next(item["mint"] for item in reversed(values) if item.get("status")=="P0_LOCALNET_MANIFEST_READY"))' "$CHECK_LOG")"
rm -f "$CHECK_LOG"
CHECK_LOG=""

echo "Stopping the normal PAPER daemon so the read-only strategy preflight and failpoint run are isolated"
"${COMPOSE[@]}" stop paper-runtime
echo "Checking that the exact StrategyInput for $MINT passes the real Rust entry gate before localnet execution"
"${COMPOSE[@]}" run --rm --no-deps -e PAPER_RUNTIME_PREFLIGHT_MINT="$MINT" paper-runtime

echo "Running isolated localnet BUY->SELL round trip: $ROUND_TRIP_ID"
"${COMPOSE[@]}" --profile localnet run --build --rm localnet-runner \
  "${MANIFEST_ARGS[@]}" --fresh --round-trip-id "$ROUND_TRIP_ID" \
  --quote-budget-lamports "$QUOTE_BUDGET" \
  --buy-token-amount-raw "$BUY_AMOUNT" \
  --minimum-buy-token-raw "$MIN_BUY" \
  --minimum-sell-quote-raw "$MIN_SELL" --execute-only

echo "Injecting a crash boundary after the durable BUY commit"
set +e
timeout 35s "${COMPOSE[@]}" run --build --rm --no-deps \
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

"${COMPOSE[@]}" --profile localnet run --rm localnet-runner \
  --verify-buy-committed --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting the normal PAPER runtime; it must recover the open BUY and commit the exact SELL"
"${COMPOSE[@]}" up -d --build paper-runtime
"${COMPOSE[@]}" --profile localnet run --rm localnet-runner \
  --wait-verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "Restarting once more to verify the closed outcome is restored into the learner"
RESTARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
"${COMPOSE[@]}" restart paper-runtime

RESTORED_CLOSED_OUTCOMES=""
for _attempt in $(seq 1 30); do
  RESTORED_CLOSED_OUTCOMES="$("${COMPOSE[@]}" logs --since="$RESTARTED_AT" paper-runtime 2>/dev/null \
    | grep -Eo '"restored_closed_outcomes":[0-9]+' | tail -n 1 | cut -d: -f2 || true)"
  if [[ -n "$RESTORED_CLOSED_OUTCOMES" && "$RESTORED_CLOSED_OUTCOMES" -ge 1 ]]; then
    break
  fi
  sleep 2
done
if [[ -z "$RESTORED_CLOSED_OUTCOMES" || "$RESTORED_CLOSED_OUTCOMES" -lt 1 ]]; then
  echo "PAPER runtime did not confirm closed-outcome learner restoration after restart" >&2
  "${COMPOSE[@]}" logs --tail=100 paper-runtime >&2 || true
  exit 3
fi

"${COMPOSE[@]}" --profile localnet run --rm localnet-runner \
  --verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "P0 localnet ledger, BUY recovery, SELL close, learner restoration and idempotency passed: $ROUND_TRIP_ID"
