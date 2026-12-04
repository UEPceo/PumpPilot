#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ENV_FILE="deployment/.env"
MANIFEST_HOST="${1:-deployment/localnet-pumpswap-manifest.json}"
MANIFEST_CONTAINER="/app/${MANIFEST_HOST}"
ROUND_TRIP_ID="${ROUND_TRIP_ID:-p0-localnet-$(date -u +%Y%m%dT%H%M%S)-$$}"
QUOTE_BUDGET="${P0_QUOTE_BUDGET_LAMPORTS:-10000000}"
BUY_AMOUNT="${P0_BUY_TOKEN_AMOUNT_RAW:-1000000}"
MIN_BUY="${P0_MIN_BUY_TOKEN_RAW:-1}"
MIN_SELL="${P0_MIN_SELL_QUOTE_RAW:-1}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing deployment/.env; copy deployment/.env.example and configure the existing PAPER account first" >&2
  exit 2
fi
if [[ ! -f "$MANIFEST_HOST" ]]; then
  echo "missing localnet manifest: $MANIFEST_HOST; copy and fill the matching .example.json template" >&2
  exit 2
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f deployment/docker-compose.yml)

echo "Running isolated localnet BUY->SELL round trip: $ROUND_TRIP_ID"
"${COMPOSE[@]}" --profile localnet run --build --rm localnet-runner \
  --manifest "$MANIFEST_CONTAINER" --fresh --round-trip-id "$ROUND_TRIP_ID" \
  --quote-budget-lamports "$QUOTE_BUDGET" \
  --buy-token-amount-raw "$BUY_AMOUNT" \
  --minimum-buy-token-raw "$MIN_BUY" \
  --minimum-sell-quote-raw "$MIN_SELL"

echo "Restarting PAPER runtime to verify durable learner recovery"
"${COMPOSE[@]}" restart paper-runtime
sleep 5

"${COMPOSE[@]}" --profile localnet run --rm localnet-runner \
  --verify-only --round-trip-id "$ROUND_TRIP_ID"

echo "P0 localnet ledger and restart acceptance passed: $ROUND_TRIP_ID"
