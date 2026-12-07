#!/usr/bin/env bash
# One-command, read-only PumpPilot VPS diagnostic.
# Run from the repository root. Never prints environment values or changes services/DB.
set -uo pipefail
COMPOSE=(docker compose -f deployment/docker-compose.yml)
section() { printf '\n========== %s ==========\n' "$1"; }
if ! command -v docker >/dev/null 2>&1; then echo "ERROR: docker CLI not found"; exit 2; fi
if ! docker compose version >/dev/null 2>&1; then echo "ERROR: Docker Compose v2 is required"; exit 2; fi
if [[ ! -f deployment/docker-compose.yml ]]; then echo "ERROR: run from /opt/PumpPilot (repository root)"; exit 2; fi
section "TIME AND HOST"
date -u '+UTC: %Y-%m-%dT%H:%M:%SZ'
hostname
printf 'Repository: '; git rev-parse --show-toplevel 2>/dev/null || pwd
printf 'Git branch/commit: '; git branch --show-current 2>/dev/null; git rev-parse --short HEAD 2>/dev/null
section "COMPOSE CONFIG VALIDATION"
if "${COMPOSE[@]}" config -q; then echo "Compose configuration: valid"; else echo "ERROR: compose configuration invalid"; fi
section "ALL CONTAINERS, INCLUDING STOPPED"
"${COMPOSE[@]}" ps -a
section "SERVICE DEFINITIONS"
"${COMPOSE[@]}" config --services
section "CONFIGURATION PRESENCE ONLY (NO VALUES)"
for key in DATABASE_URL POSTGRES_PASSWORD PUMPPILOT_JWT_SECRET PUMPPILOT_INTERNAL_PAPER_SECRET PAPER_ACCOUNT_ID SOLANA_PROVIDER_A_ID SOLANA_PROVIDER_A_WS SOLANA_PROVIDER_A_HTTP SOLANA_PROVIDER_B_ID SOLANA_PROVIDER_B_WS SOLANA_PROVIDER_B_HTTP; do
  if awk -v k="$key" 'index($0,k"=")==1 && length($0)>length(k)+1 {found=1} END {exit !found}' .env 2>/dev/null; then printf '%s: present in root .env\n' "$key"
  elif printenv "$key" >/dev/null 2>&1; then printf '%s: present in process environment\n' "$key"
  else printf '%s: NOT CONFIRMED (may be injected elsewhere)\n' "$key"; fi
done
section "RECENT SERVICE ERRORS (LAST 60 MINUTES; REDACTED)"
for service in postgres migrate api collector paper-runtime; do
  echo "--- $service ---"
  logs=$("${COMPOSE[@]}" logs --no-color --since=60m --tail=500 "$service" 2>&1 || true)
  matches=$(printf '%s\n' "$logs" | grep -Ei 'error|exception|failed|timeout|degraded|panic|unhealthy|refused|429|403|traceback|fatal' | tail -n 35 || true)
  if [[ -n "$matches" ]]; then
    printf '%s\n' "$matches" | sed -E 's#(https?://)[^/@ ]+:[^/@ ]+@#\1[REDACTED]@#g; s/(Bearer )[A-Za-z0-9._~+\/-]+/\1[REDACTED]/g; s/((token|secret|password|api[_-]?key)[=: ]+)[^ ,;]+/\1[REDACTED]/Ig'
  else echo "(no matching error lines; service may be stopped or have no recent errors)"; fi
done
section "PAPER DATABASE METRICS (READ-ONLY)"
if "${COMPOSE[@]}" ps --status running --services | grep -qx collector; then
  if "${COMPOSE[@]}" exec -T collector python - <<'PY'
import asyncio, json, os, asyncpg
QUERIES = {
 "heartbeat": "SELECT max(last_seen_at) latest_heartbeat, count(*) FILTER (WHERE last_seen_at > now()-interval '10 minutes') fresh_instances, count(*) total_instances FROM paper_runtime_heartbeats",
 "ledger": "SELECT (SELECT count(*) FROM paper_positions) positions, (SELECT count(*) FROM paper_fills) fills, (SELECT count(*) FROM paper_edge_outcomes) closed_outcomes",
 "candidate_queue": "SELECT candidate_state,count(*) rows,max(last_seen_at) latest_seen FROM paper_candidate_queue GROUP BY candidate_state ORDER BY candidate_state",
 "launch_checkpoints": "SELECT count(*) rows, max(captured_at) latest FROM launch_checkpoints",
 "curve_quotes": "SELECT count(*) rows, max(observed_at) latest, count(*) FILTER (WHERE execution_ready) execution_ready FROM pumpfun_curve_quotes",
 "pumpswap_quotes": "SELECT count(*) rows, max(observed_at) latest FROM pumpfun_pumpswap_quotes",
 "jupiter_quotes": "SELECT count(*) rows, max(observed_at) latest, count(*) FILTER (WHERE execution_ready) execution_ready FROM collector_jupiter_route_quotes",
 "provider_health": "SELECT f.provider_id,f.connected,f.last_heartbeat_at,f.last_slot,f.last_error,f.integrity_blocked,c.last_notification_at,c.latest_seen_slot,c.last_reconciled_slot FROM collector_feeds f LEFT JOIN collector_provider_checkpoints c USING(provider_id) ORDER BY f.provider_id",
 "raw_ingestion": "SELECT count(*) total, max(received_at) latest_received, count(*) FILTER (WHERE received_at > now()-interval '10 minutes') received_10m, count(*) FILTER (WHERE decode_status IN ('pending','transaction_unavailable','decode_error')) pending_or_retry, count(*) FILTER (WHERE decode_status='decoded') decoded, count(*) FILTER (WHERE decode_status='no_matching_instruction') no_matching, count(*) FILTER (WHERE decode_status='failed_transaction') failed_tx FROM collector_raw_notifications",
 "raw_decode_status": "SELECT decode_status,count(*) rows,max(received_at) latest FROM collector_raw_notifications GROUP BY decode_status ORDER BY decode_status",
 "decoded_events": "SELECT count(*) total,max(received_at) latest_received,max(observed_at) latest_observed,count(*) FILTER (WHERE received_at > now()-interval '10 minutes') received_10m FROM collector_decoded_events",
 "launch_metadata": "SELECT completeness,count(*) rows,max(created_record_at) latest_record FROM token_launches GROUP BY completeness ORDER BY completeness",
 "launch_checkpoints": "SELECT count(*) rows,max(captured_at) latest,count(*) FILTER (WHERE completeness='complete') complete_rows,count(*) FILTER (WHERE completeness<>'complete') incomplete_rows FROM launch_checkpoints",
}
async def main():
 dsn=os.environ.get("DATABASE_URL")
 if not dsn: print('DATABASE_URL missing inside collector'); return
 conn=await asyncpg.connect(dsn, timeout=8)
 try:
  for name,sql in QUERIES.items():
   try: print(json.dumps({"metric":name,"rows":[dict(r) for r in await conn.fetch(sql)]},default=str))
   except Exception as e: print(json.dumps({"metric":name,"error_type":type(e).__name__}))
 finally: await conn.close()
asyncio.run(main())
PY
  then echo "Database queries completed."
  else echo "WARNING: collector was running but DB query failed."; fi
else echo "NOT RUN: collector container is not running; inspect service state and logs above."; fi
section "END"
echo "Read-only diagnostic complete. No services restarted; no database rows changed."
