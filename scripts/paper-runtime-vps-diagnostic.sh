#!/usr/bin/env bash
# Read-only PumpPilot VPS diagnostic. Run from the directory containing deployment/docker-compose.yml.
# Does not restart services, modify the database, print environment values, or expose credentials.
set -uo pipefail

if ! command -v docker >/dev/null 2>&1; then
  echo "ERROR: docker CLI not found"
  exit 2
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "ERROR: Docker Compose v2 is required"
  exit 2
fi
if [[ ! -f deployment/docker-compose.yml ]]; then
  echo "ERROR: run this script from the PumpPilot repository root"
  exit 2
fi

echo "=== UTC timestamp ==="
date -u '+%Y-%m-%dT%H:%M:%SZ'

echo
echo "=== Compose service state (read-only) ==="
docker compose -f deployment/docker-compose.yml ps

echo
echo "=== Required runtime configuration presence (values are never printed) ==="
for key in DATABASE_URL SOLANA_PROVIDER_A_HTTP SOLANA_PROVIDER_B_HTTP PAPER_ACCOUNT_ID PUMPPILOT_INTERNAL_PAPER_SECRET; do
  if grep -Eq "^\${key}=.+" .env 2>/dev/null; then
    printf '%s: present in .env\n' "$key"
  else
    printf '%s: not confirmed in .env (may be injected by the deployment environment)\n' "$key"
  fi
done

echo
echo "=== Persisted runtime and pipeline metrics ==="
if docker compose -f deployment/docker-compose.yml exec -T collector python - <<'PY'
import asyncio
import json
import os
import asyncpg

QUERIES = {
    "paper_runtime": """
      SELECT max(last_seen_at) AS latest_heartbeat,
             count(*) FILTER (WHERE last_seen_at > now()-interval '10 minutes') AS fresh_instances,
             count(*) AS total_instances
      FROM paper_runtime_heartbeats
    """,
    "paper_ledger": """
      SELECT (SELECT count(*) FROM paper_positions) AS positions,
             (SELECT count(*) FROM paper_fills) AS fills,
             (SELECT count(*) FROM paper_edge_outcomes) AS closed_outcomes
    """,
    "candidate_queue": """
      SELECT candidate_state, count(*) AS rows
      FROM paper_candidate_queue GROUP BY candidate_state ORDER BY candidate_state
    """,
    "launch_checkpoints": """
      SELECT count(*) AS rows, max(captured_at) AS latest FROM launch_checkpoints
    """,
    "curve_quotes": """
      SELECT count(*) AS rows, max(observed_at) AS latest,
             count(*) FILTER (WHERE execution_ready) AS execution_ready
      FROM pumpfun_curve_quotes
    """,
    "pumpswap_quotes": """
      SELECT count(*) AS rows, max(observed_at) AS latest
      FROM pumpfun_pumpswap_quotes
    """,
    "jupiter_route_quotes": """
      SELECT count(*) AS rows, max(observed_at) AS latest,
             count(*) FILTER (WHERE execution_ready) AS execution_ready
      FROM collector_jupiter_route_quotes
    """,
}

async def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("DATABASE_URL_missing_inside_collector")
    conn = await asyncpg.connect(dsn, timeout=10)
    try:
        for name, sql in QUERIES.items():
            try:
                rows = await conn.fetch(sql)
                print(json.dumps({"metric": name, "rows": [dict(r) for r in rows]}, default=str))
            except Exception as exc:
                # Report only the error class; never print connection strings or query parameters.
                print(json.dumps({"metric": name, "error_type": type(exc).__name__}))
    finally:
        await conn.close()

asyncio.run(main())
PY
then
  echo "Database diagnostic completed."
else
  echo "WARNING: could not query through the collector container; check its service state and database connectivity."
fi

echo
echo "=== Relevant recent errors (credential-redacted) ==="
for service in collector paper-runtime api; do
  echo "--- $service ---"
  docker compose -f deployment/docker-compose.yml logs --since=30m --tail=300 "$service" 2>/dev/null \
    | grep -Ei 'error|exception|failed|timeout|degraded|panic|unhealthy|refused|429|403' \
    | tail -n 25 \
    | sed -E 's#(https?://)[^/@ ]+:[^/@ ]+@#\1[REDACTED]@#g; s/(Bearer )[A-Za-z0-9._~+\/-]+/\1[REDACTED]/g; s/(token|secret|password|api[_-]?key)([=: ]+)[^ ,;]+/\1\2[REDACTED]/Ig'
done

echo
echo "Diagnostic finished. No services were restarted and no database rows were changed."
