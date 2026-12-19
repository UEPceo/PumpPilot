"""Read-only audit observability: venue coverage, DB SLO, stage latency.

ChatGPT audit 2026-12-19 §8/§10/§13 asked for measurements that already
exist as persisted rows but were never aggregated: which mints are
quotable per venue and why the rest are not, PostgreSQL health signals,
and event->decode->evidence->decision->quote latency percentiles.

Hard rules: this module only reads existing rows. It issues no RPC, no
quote requests and no writes; it never lowers a threshold and cannot
authorize entries or LIVE. Missing data is reported as unknown/unavailable
with a named reason, never as zero or success.
"""
from __future__ import annotations

import math
import shutil
from collections import Counter, defaultdict
from datetime import datetime

# ---------------------------------------------------------------------------
# Pure aggregation helpers (unit-tested without a database)
# ---------------------------------------------------------------------------

def percentile(values, fraction):
    """Linear-interpolation percentile; None for an empty sample."""
    ordered = sorted(values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    rank = fraction * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _percentile_block(values_ms):
    return {
        "n": len(values_ms),
        "p50_ms": percentile(values_ms, 0.50),
        "p95_ms": percentile(values_ms, 0.95),
        "p99_ms": percentile(values_ms, 0.99),
    }


def venue_coverage(rows):
    """Aggregate quotable / non-quotable (with reason) / unknown per venue.

    Each row: {"venue": str, "quotable": True|False|None, "reason": str|None}.
    ``quotable=None`` means the venue was attempted but the persisted state
    does not prove quotability either way; it is never folded into either
    bucket. Reasons are only counted for proven non-quotable rows.
    """
    per_venue = defaultdict(Counter)
    reasons = defaultdict(Counter)
    for row in rows:
        venue = row.get("venue") or "unknown_venue"
        per_venue[venue]["attempted"] += 1
        quotable = row.get("quotable")
        if quotable is True:
            per_venue[venue]["quotable"] += 1
        elif quotable is False:
            per_venue[venue]["non_quotable"] += 1
            reasons[venue][row.get("reason") or "reason_not_recorded"] += 1
        else:
            per_venue[venue]["unknown"] += 1

    def block(counts, venue_reasons):
        attempted = counts["attempted"]
        return {
            "attempted": attempted,
            "quotable": counts["quotable"],
            "non_quotable": counts["non_quotable"],
            "unknown": counts["unknown"],
            "quotable_pct_of_attempted": (
                round(100.0 * counts["quotable"] / attempted, 2) if attempted else None
            ),
            "non_quotable_reasons": dict(sorted(venue_reasons.items())),
        }

    venues = {venue: block(per_venue[venue], reasons[venue])
              for venue in sorted(per_venue)}
    total_counts = Counter()
    total_reasons = Counter()
    for venue in per_venue:
        total_counts.update(per_venue[venue])
        total_reasons.update(reasons[venue])
    return {
        "status": "reported" if rows else "no_venue_rows",
        "scope": "persisted_quote_poll_state_and_quote_rows_only_no_new_rpc",
        "venues": venues,
        "total": block(total_counts, total_reasons),
        "interpretation": (
            "Coverage denominator is mints a quote producer actually "
            "attempted (persisted poll state) or quoted in the window. "
            "Mints never attempted are not counted as quotable or "
            "non-quotable; the unattempted universe stays unmeasured here."
        ),
    }


LATENCY_STAGES = ("event_at", "decoded_at", "evidence_at", "decision_at", "quote_at")
LATENCY_SEGMENTS = (
    ("event_to_decode", "event_at", "decoded_at"),
    ("decode_to_evidence", "decoded_at", "evidence_at"),
    ("evidence_to_decision", "evidence_at", "decision_at"),
    ("decision_to_quote", "decision_at", "quote_at"),
    ("event_to_decision", "event_at", "decision_at"),
    ("event_to_quote", "event_at", "quote_at"),
)

STAGE_DEFINITIONS = {
    "event_at": "min collector_decoded_events.observed_at for the mint",
    "decoded_at": "min collector_decoded_events.received_at for the mint",
    "evidence_at": "paper_candidate_queue.first_seen_at (evidence collection starts)",
    "decision_at": "min paper_strategy_observations.observed_at_ms for the mint",
    "quote_at": "min observed_at across curve/PumpSwap/Jupiter quote tables for the mint",
}


def latency_percentiles(rows):
    """p50/p95/p99 per stage segment from persisted timestamps only.

    Rows carry the five stage timestamps (aware datetimes or None). A
    segment sample is used only when both endpoints exist, are timezone
    aware and are not negative; every exclusion is counted by name so a
    thin or broken sample cannot masquerade as a fast pipeline.
    """
    samples = {name: [] for name, _, _ in LATENCY_SEGMENTS}
    excluded = {name: Counter() for name, _, _ in LATENCY_SEGMENTS}
    for row in rows:
        for name, start_key, end_key in LATENCY_SEGMENTS:
            start, end = row.get(start_key), row.get(end_key)
            if start is None:
                excluded[name]["missing_start_timestamp"] += 1
                continue
            if end is None:
                excluded[name]["missing_end_timestamp"] += 1
                continue
            if (not isinstance(start, datetime) or not isinstance(end, datetime)
                    or start.tzinfo is None or end.tzinfo is None):
                excluded[name]["naive_or_invalid_timestamp"] += 1
                continue
            delta_ms = (end - start).total_seconds() * 1000.0
            if delta_ms < 0:
                excluded[name]["negative_duration"] += 1
                continue
            samples[name].append(delta_ms)
    return {
        "status": "reported" if rows else "no_candidate_rows",
        "sample_unit": "one paper_candidate_queue mint in window",
        "candidate_rows": len(rows),
        "stage_definitions": STAGE_DEFINITIONS,
        "segments": {
            name: {**_percentile_block(samples[name]),
                   "excluded": dict(sorted(excluded[name].items()))}
            for name, _, _ in LATENCY_SEGMENTS
        },
        "interpretation": (
            "Persisted-timestamp latency only. Quote capture can precede "
            "the strategy decision for a mint, in which case "
            "decision_to_quote samples are excluded as negative and "
            "counted, never clamped to zero. This is not submit/landing "
            "latency and proves nothing about execution."
        ),
    }


def disk_usage_slo(path):
    """Disk usage for an explicitly configured path; never guessed."""
    if not path:
        return {"status": "not_configured",
                "reason": "PUMPPILOT_OBSERVABILITY_DISK_PATH_not_set"}
    try:
        usage = shutil.disk_usage(path)
    except OSError:
        return {"status": "unavailable", "reason": "disk_usage_read_failed"}
    return {
        "status": "reported",
        "path_scope": "configured_path_filesystem",
        "total_bytes": usage.total,
        "used_bytes": usage.used,
        "free_bytes": usage.free,
        "used_pct": round(100.0 * usage.used / usage.total, 2) if usage.total else None,
    }


def db_slo_summary(database_row, table_rows, connection_rows, disk):
    """Shape raw pg_stat rows into a read-only DB SLO block with warnings.

    Thresholds here only name warnings for a human/monitor; they gate
    nothing. Cumulative counters keep their stats_reset timestamp so a
    large temp_bytes value is never read as a current rate.
    """
    if not database_row:
        return {"status": "unavailable", "reason": "pg_stat_database_row_missing"}
    warnings = []
    tables = []
    for row in table_rows or []:
        live = int(row.get("n_live_tup") or 0)
        dead = int(row.get("n_dead_tup") or 0)
        dead_ratio = round(dead / (live + dead), 4) if (live + dead) else None
        tables.append({
            "table": row.get("relname"),
            "n_live_tup": live,
            "n_dead_tup": dead,
            "dead_tuple_ratio": dead_ratio,
            "last_autovacuum": _iso(row.get("last_autovacuum")),
            "last_autoanalyze": _iso(row.get("last_autoanalyze")),
            "autovacuum_count": int(row.get("autovacuum_count") or 0),
        })
        if dead_ratio is not None and dead_ratio > 0.20 and dead >= 10_000:
            warnings.append(f"dead_tuple_ratio_high:{row.get('relname')}")
    connections = {row.get("state") or "unknown": int(row.get("count") or 0)
                   for row in connection_rows or []}
    total_connections = sum(connections.values())
    max_connections = database_row.get("max_connections")
    utilization = None
    if max_connections:
        utilization = round(total_connections / int(max_connections), 4)
        if utilization > 0.80:
            warnings.append("connection_utilization_above_80pct")
    if disk.get("used_pct") is not None and disk["used_pct"] > 85.0:
        warnings.append("disk_used_above_85pct")
    return {
        "status": "reported",
        "scope": "read_only_pg_stat_no_writes_no_vacuum_triggered",
        "database_size_bytes": _int_or_none(database_row.get("database_size_bytes")),
        "temp_files": _int_or_none(database_row.get("temp_files")),
        "temp_bytes": _int_or_none(database_row.get("temp_bytes")),
        "deadlocks": _int_or_none(database_row.get("deadlocks")),
        "xact_commit": _int_or_none(database_row.get("xact_commit")),
        "xact_rollback": _int_or_none(database_row.get("xact_rollback")),
        "stats_reset": _iso(database_row.get("stats_reset")),
        "connections_by_state": connections,
        "connections_total": total_connections,
        "max_connections": _int_or_none(max_connections),
        "connection_utilization": utilization,
        "top_dead_tuple_tables": tables,
        "disk": disk,
        "warnings": warnings,
    }


def _iso(value):
    return value.isoformat() if isinstance(value, datetime) else value


def _int_or_none(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Read-only SQL over existing rows (no RPC, no writes)
# ---------------------------------------------------------------------------

# One row per (venue, mint) attempted or quoted inside the window. The
# latest persisted poll outcome decides current quotability: 'ok' proves
# quotable, any other recorded outcome is the named non-quotable reason,
# and a quote row without poll state still proves quotable. A mint with
# neither is simply absent (unattempted), never invented.
VENUE_COVERAGE_SQL = """
WITH curve AS (
  SELECT COALESCE(ps.mint, q.mint) AS mint,
         CASE WHEN ps.last_result = 'ok' THEN TRUE
              WHEN ps.last_result IS NOT NULL THEN FALSE
              WHEN q.mint IS NOT NULL THEN TRUE END AS quotable,
         CASE WHEN ps.last_result IS NOT NULL AND ps.last_result <> 'ok'
              THEN ps.last_result END AS reason
  FROM (SELECT mint, last_result FROM pump_quote_poll_state
        WHERE last_attempt_at >= now() - make_interval(mins => $1)) ps
  FULL JOIN (SELECT DISTINCT mint FROM pumpfun_curve_quotes
             WHERE observed_at >= now() - make_interval(mins => $1)) q
    ON q.mint = ps.mint
), pumpswap AS (
  SELECT COALESCE(ps.mint, q.mint) AS mint,
         CASE WHEN ps.last_result = 'ok' THEN TRUE
              WHEN ps.last_result IS NOT NULL THEN FALSE
              WHEN q.mint IS NOT NULL THEN TRUE END AS quotable,
         CASE WHEN ps.last_result IS NOT NULL AND ps.last_result <> 'ok'
              THEN ps.last_result END AS reason
  FROM (SELECT mint, last_result FROM pumpswap_quote_poll_state
        WHERE last_attempt_at >= now() - make_interval(mins => $1)) ps
  FULL JOIN (SELECT DISTINCT mint FROM pumpfun_pumpswap_quotes
             WHERE observed_at >= now() - make_interval(mins => $1)) q
    ON q.mint = ps.mint
), jupiter AS (
  SELECT COALESCE(ps.mint, q.mint) AS mint,
         CASE WHEN ps.last_outcome = 'ok' THEN TRUE
              WHEN ps.last_outcome IS NOT NULL THEN FALSE
              WHEN q.mint IS NOT NULL THEN TRUE END AS quotable,
         CASE WHEN ps.last_outcome IS NOT NULL AND ps.last_outcome <> 'ok'
              THEN COALESCE(ps.last_error_code, ps.last_outcome) END AS reason
  FROM (SELECT mint, last_outcome, last_error_code
        FROM collector_jupiter_quote_poll_state
        WHERE last_attempt_at >= now() - make_interval(mins => $1)) ps
  FULL JOIN (SELECT DISTINCT mint FROM collector_jupiter_route_quotes
             WHERE observed_at >= now() - make_interval(mins => $1)) q
    ON q.mint = ps.mint
)
SELECT 'pump_bonding_curve' AS venue, mint, quotable, reason FROM curve
UNION ALL SELECT 'pumpswap', mint, quotable, reason FROM pumpswap
UNION ALL SELECT 'jupiter', mint, quotable, reason FROM jupiter
"""

LATENCY_SQL = """
SELECT c.mint,
       ev.event_at, ev.decoded_at,
       c.first_seen_at AS evidence_at,
       obs.decision_at,
       LEAST(qc.quote_at, qp.quote_at, qj.quote_at) AS quote_at
FROM paper_candidate_queue c
LEFT JOIN LATERAL (
  SELECT MIN(observed_at) AS event_at, MIN(received_at) AS decoded_at
  FROM collector_decoded_events WHERE mint = c.mint
) ev ON TRUE
LEFT JOIN LATERAL (
  SELECT to_timestamp(MIN(observed_at_ms) / 1000.0) AS decision_at
  FROM paper_strategy_observations WHERE mint = c.mint
) obs ON TRUE
LEFT JOIN LATERAL (
  SELECT MIN(observed_at) AS quote_at FROM pumpfun_curve_quotes WHERE mint = c.mint
) qc ON TRUE
LEFT JOIN LATERAL (
  SELECT MIN(observed_at) AS quote_at FROM pumpfun_pumpswap_quotes WHERE mint = c.mint
) qp ON TRUE
LEFT JOIN LATERAL (
  SELECT MIN(observed_at) AS quote_at FROM collector_jupiter_route_quotes WHERE mint = c.mint
) qj ON TRUE
WHERE c.first_seen_at >= now() - make_interval(mins => $1)
ORDER BY c.first_seen_at DESC
LIMIT $2
"""

DB_DATABASE_SQL = """
SELECT pg_database_size(current_database()) AS database_size_bytes,
       d.temp_files, d.temp_bytes, d.deadlocks,
       d.xact_commit, d.xact_rollback, d.stats_reset,
       current_setting('max_connections')::int AS max_connections
FROM pg_stat_database d
WHERE d.datname = current_database()
"""

DB_TABLES_SQL = """
SELECT relname, n_live_tup, n_dead_tup, last_autovacuum, last_autoanalyze,
       autovacuum_count
FROM pg_stat_user_tables
ORDER BY n_dead_tup DESC
LIMIT 10
"""

DB_CONNECTIONS_SQL = """
SELECT COALESCE(state, 'unknown') AS state, COUNT(*)::int AS count
FROM pg_stat_activity
WHERE datname = current_database()
GROUP BY state
"""


ACCEPTANCE_SQL = """
SELECT kind,mint,venue,source,outcome,quote_id,age_ms,fetch_ms,
       lock_wait_ms,reused,duplicate,detail
FROM collector_acceptance_events
WHERE recorded_at >= now() - make_interval(mins => $1)
ORDER BY recorded_at DESC LIMIT 20000
"""


async def fetch_audit_observability(conn, *, window_minutes=360,
                                    candidate_limit=500, disk_path=None):
    """Assemble the observability block from one read-only connection."""
    window_minutes = max(1, min(int(window_minutes), 60 * 24 * 7))
    candidate_limit = max(1, min(int(candidate_limit), 2000))
    venue_rows = [dict(row) for row in await conn.fetch(
        VENUE_COVERAGE_SQL, window_minutes)]
    latency_rows = [dict(row) for row in await conn.fetch(
        LATENCY_SQL, window_minutes, candidate_limit)]
    database_row = await conn.fetchrow(DB_DATABASE_SQL)
    table_rows = [dict(row) for row in await conn.fetch(DB_TABLES_SQL)]
    connection_rows = [dict(row) for row in await conn.fetch(DB_CONNECTIONS_SQL)]
    # Audit v2 acceptance: quote reuse/throttle/duplicates, % served
    # <=1.5 s, hot cycle latencies. Missing table (pre-migration) is
    # named unavailable, never zeros.
    try:
        acceptance_rows = [dict(row) for row in await conn.fetch(
            ACCEPTANCE_SQL, window_minutes)]
        from .acceptance import summarize_hot_cycles, summarize_quote_attempts
        acceptance = {
            "status": "reported",
            "quote_attempts": summarize_quote_attempts(
                [r for r in acceptance_rows if r["kind"] == "quote_attempt"]),
            "hot_activity": summarize_hot_cycles(
                [r for r in acceptance_rows if r["kind"] == "hot_activity_cycle"]),
        }
    except Exception:
        acceptance = {"status": "unavailable",
                      "reason": "acceptance_events_query_failed"}
    return {
        "status": "reported",
        "window_minutes": window_minutes,
        "acceptance": acceptance,
        "venue_coverage": venue_coverage(venue_rows),
        "stage_latency": latency_percentiles(latency_rows),
        "database_slo": db_slo_summary(
            dict(database_row) if database_row else None,
            table_rows, connection_rows, disk_usage_slo(disk_path)),
    }
