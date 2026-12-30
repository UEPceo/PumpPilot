#!/usr/bin/env bash
# One-command, read-only PumpPilot VPS diagnostic.
# Run from the repository root. Never prints environment values or changes services/DB.
set -uo pipefail
COMPOSE=(docker compose); if [[ -f deployment/.env ]]; then COMPOSE+=(--env-file deployment/.env); fi; COMPOSE+=(-f deployment/docker-compose.yml)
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
for key in DATABASE_URL POSTGRES_PASSWORD PUMPPILOT_JWT_SECRET PUMPPILOT_INTERNAL_PAPER_SECRET PUMPPILOT_MONITOR_EVENT_SECRET PAPER_ACCOUNT_ID SOLANA_PROVIDER_A_ID SOLANA_PROVIDER_A_WS SOLANA_PROVIDER_A_HTTP SOLANA_PROVIDER_B_ID SOLANA_PROVIDER_B_WS SOLANA_PROVIDER_B_HTTP SOLANA_PROVIDER_C_ID SOLANA_PROVIDER_C_HTTP SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET PAPER_LOCALNET_WORKER_ENABLED; do
  if awk -v k="$key" 'index($0,k"=")==1 && length($0)>length(k)+1 {found=1} END {exit !found}' deployment/.env 2>/dev/null; then printf '%s: present in deployment/.env\n' "$key"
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
import asyncio, json, os, asyncpg, sys

# Keep this diagnostic bounded: use recent indexed windows and PostgreSQL's
# planner estimate instead of repeatedly COUNT(*)-scanning millions of raw rows.
QUERIES = {
 "heartbeat": "SELECT max(last_seen_at) latest_heartbeat, count(*) FILTER (WHERE last_seen_at > now()-interval '10 minutes') fresh_instances, count(*) total_instances FROM paper_runtime_heartbeats",
 "ledger": "SELECT (SELECT count(*) FROM paper_positions) positions, (SELECT count(*) FROM paper_fills) fills, (SELECT count(*) FROM paper_edge_outcomes) closed_outcomes",
 "candidate_queue": "SELECT candidate_state,count(*) rows,max(last_seen_at) latest_seen FROM paper_candidate_queue GROUP BY candidate_state ORDER BY candidate_state",
 "curve_quotes": "SELECT count(*) rows, max(observed_at) latest, count(*) FILTER (WHERE observed_at > now()-interval '120 seconds') fresh_120s, count(*) FILTER (WHERE provider_quorum) quorum, count(*) FILTER (WHERE fee_schedule_complete) fee_complete, count(*) FILTER (WHERE execution_ready) execution_ready FROM pumpfun_curve_quotes",
 "pumpswap_quotes": "SELECT count(*) rows, max(observed_at) latest, count(*) FILTER (WHERE observed_at > now()-interval '10 seconds') fresh_10s, count(*) FILTER (WHERE quote_payload->>'costs_complete'='true') costs_complete, count(*) FILTER (WHERE quote_payload->>'execution_ready'='true') execution_ready FROM pumpfun_pumpswap_quotes",
 "localnet_intents": "SELECT status,count(*) rows,max(created_at) latest FROM paper_localnet_candidate_intents WHERE created_at > now()-interval '24 hours' GROUP BY status ORDER BY status",
 "raw_table_stats": "SELECT n_live_tup,n_dead_tup,last_autovacuum,last_autoanalyze, (SELECT reloptions FROM pg_class WHERE oid='collector_raw_notifications'::regclass) reloptions FROM pg_stat_user_tables WHERE relname='collector_raw_notifications'",
 "jupiter_quotes": "SELECT count(*) rows, max(observed_at) latest, count(*) FILTER (WHERE execution_ready) execution_ready FROM collector_jupiter_route_quotes",
 "provider_health": "SELECT f.provider_id,f.connected,f.last_heartbeat_at,f.last_slot,(f.last_error IS NOT NULL) AS has_last_error,f.integrity_blocked,c.last_notification_at,c.latest_seen_slot,c.last_observed_slot,c.last_reconciled_slot FROM collector_feeds f LEFT JOIN collector_provider_checkpoints c USING(provider_id) ORDER BY f.provider_id",
 "provider_integrity_alerts": "SELECT provider_id,alert_type,observed_slot,expected_min_slot,created_at,resolved_at,(evidence_reference IS NOT NULL) AS has_evidence_reference FROM collector_integrity_alerts WHERE resolved_at IS NULL ORDER BY created_at DESC LIMIT 20",
 "raw_table_estimate": "SELECT c.reltuples::bigint estimated_rows, pg_size_pretty(pg_total_relation_size(c.oid)) total_size FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname='collector_raw_notifications'",
 "raw_ingestion_recent": "SELECT count(*) FILTER (WHERE received_at > now()-interval '10 minutes') received_10m, count(*) FILTER (WHERE received_at > now()-interval '10 minutes' AND decode_status IN ('pending','transaction_unavailable','decode_error')) pending_or_retry_10m, count(*) FILTER (WHERE received_at > now()-interval '10 minutes' AND decode_status='decoded') decoded_10m, max(received_at) latest_received FROM collector_raw_notifications WHERE received_at > now()-interval '10 minutes'",
 "raw_retry_backlog": "SELECT decode_status,retry_exhausted,CASE WHEN decode_attempts=0 THEN '0' WHEN decode_attempts BETWEEN 1 AND 3 THEN '1-3' WHEN decode_attempts BETWEEN 4 AND 9 THEN '4-9' ELSE '10+' END attempt_band,CASE WHEN received_at >= now()-interval '15 minutes' THEN 'within_retry_age' ELSE 'older_than_retry_age' END age_band,count(*) rows,min(received_at) oldest,max(received_at) newest FROM collector_raw_notifications WHERE received_at > now()-interval '24 hours' AND decode_status IN ('pending','transaction_unavailable','decode_error') GROUP BY decode_status,retry_exhausted,attempt_band,age_band ORDER BY decode_status,age_band,retry_exhausted,attempt_band",
 "decoded_events_recent": "SELECT count(*) total_10m,max(received_at) latest_received,max(observed_at) latest_observed FROM collector_decoded_events WHERE received_at > now()-interval '10 minutes'",
 "launch_metadata": "SELECT completeness,count(*) rows,max(created_record_at) latest_record FROM token_launches GROUP BY completeness ORDER BY completeness",
 "launch_checkpoints": "SELECT count(*) rows,max(captured_at) latest,count(*) FILTER (WHERE completeness='complete') complete_rows,count(*) FILTER (WHERE completeness<>'complete') incomplete_rows FROM launch_checkpoints",
 "tiebreaker_cu_monthly": "SELECT usage_day,method,cu_spent,call_count FROM collector_tiebreaker_cu_usage WHERE usage_day >= date_trunc('month', now())::date ORDER BY usage_day,method",
}

async def main():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        print(json.dumps({"metric":"database_connection","error":"DATABASE_URL missing inside collector"}), flush=True)
        return
    conn = None
    try:
        try:
            conn = await asyncio.wait_for(asyncpg.connect(dsn, timeout=8, command_timeout=8), timeout=10)
        except Exception as exc:
            print(json.dumps({"metric":"database_connection","error_type":type(exc).__name__}), flush=True)
            return
        for name, sql in QUERIES.items():
            try:
                rows = await asyncio.wait_for(conn.fetch(sql), timeout=12)
                print(json.dumps({"metric":name,"rows":[dict(row) for row in rows]}, default=str), flush=True)
            except Exception as exc:
                print(json.dumps({"metric":name,"error_type":type(exc).__name__}), flush=True)
                # A failed metric must not abort the remaining independent probes.
                try:
                    if conn.is_closed():
                        conn = await asyncio.wait_for(asyncpg.connect(dsn, timeout=8, command_timeout=8), timeout=10)
                except Exception as reconnect_error:
                    print(json.dumps({"metric":"database_reconnect","error_type":type(reconnect_error).__name__}), flush=True)
                    return
    finally:
        if conn is not None and not conn.is_closed():
            try:
                await asyncio.wait_for(conn.close(), timeout=3)
            except Exception:
                pass

try:
    asyncio.run(main())
except Exception as exc:
    print(json.dumps({"metric":"diagnostic_fatal","error_type":type(exc).__name__}), flush=True)
    # Diagnostics are observational; don't hide individual failures behind
    # docker compose exec's generic non-zero warning.
    sys.exit(0)
PY
  then echo "Database queries completed."
  else echo "WARNING: collector was running but DB query failed."; fi
else echo "NOT RUN: collector container is not running; inspect service state and logs above."; fi
section "END"
echo "Read-only diagnostic complete. No services restarted; no database rows changed."
