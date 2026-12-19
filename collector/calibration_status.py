"""Bounded, fail-closed learning-calibration counts.

The paper runtime reads this endpoint on a short timeout. A missing provider
pair or a count that cannot finish must return ready=false. It must not scan
until the client disconnects.

History of the dual-provider counts (decoded events, graph edges):

- The original correlated ``COUNT(DISTINCT provider_id)`` per event took
  19.3 s on the VPS (2026-12-16) against the 3 s budget, so ``ready`` could
  never become true however much evidence existed.
- Newest-first with two ``EXISTS`` probes and covering indexes (migrations
  084-087) still took 15.5 s: the planner chose a parallel seq scan plus
  hash join and materialised ~124k dual matches before applying the
  ``LIMIT``, so newest-first never cut early. Forcing index scans took
  7.1 s. Any single unbounded query shape is one planner estimate away
  from materialising the whole window.

The counts therefore run as bounded probes. Each probe materialises only
the newest ``bound`` rows of the calibration window (index-only, ordered
by ``observed_at DESC``) and counts dual-provider rows inside that slice,
capped at requirement+1. The result is exact, never an estimate:

- if the cap is reached inside the slice, the capped window count is the
  cap, exactly what the unbounded count would report;
- if the slice contains the whole window (``scanned < bound``), the count
  is the exact window count;
- otherwise the bound widens (x4) and the probe repeats, inside one shared
  deadline. If the widest bound still cannot prove the count, the caller
  fails closed with ``calibration_counts_unavailable`` instead of serving
  an undercount.

Cost is deterministic: with dual coverage dense in recent rows (the VPS
measured ~60% of decoded events dual), the first bound (cap x8) already
reaches the cap after scanning a few thousand index-only rows, and even a
hash-join plan is bounded by the materialised slice. Widening only happens
when recent dual coverage is genuinely scarce, which is precisely when
calibration evidence is weak. No cache and no incremental counter: counts
are read live from the evidence tables on every poll, so retention
deletions are reflected immediately and there is no staleness window.

Dual-provider membership is two ``EXISTS`` probes, one per configured
provider (``($2::text[])[1]`` / ``($2::text[])[2]``), which is exactly
``COUNT(DISTINCT provider_id) = 2`` over the configured pair.
"""
from __future__ import annotations

import asyncio
import time

# Probe bounds as multiples of the cap. The first bound assumes at least
# 1-in-8 recent rows are dual-provider; widening covers scarcer coverage.
PROBE_BOUND_MULTIPLIERS = (8, 32, 128, 512)
# Absolute ceiling for one materialised slice, whatever the requirement.
MAX_PROBE_BOUND = 1_000_000

DECODED_PROBE_SQL = """
WITH recent AS MATERIALIZED (
  SELECT signature, event_index, program_id, slot
  FROM collector_decoded_events
  WHERE observed_at >= $1
  ORDER BY observed_at DESC
  LIMIT $4
)
SELECT
  (SELECT count(*) FROM recent) AS scanned,
  (SELECT count(*) FROM (
     SELECT 1
     FROM recent e
     WHERE EXISTS (
       SELECT 1
       FROM collector_decoded_event_sources s
       WHERE s.signature=e.signature AND s.event_index=e.event_index
         AND s.program_id=e.program_id AND s.slot=e.slot
         AND s.provider_id = ($2::text[])[1]
     )
     AND EXISTS (
       SELECT 1
       FROM collector_decoded_event_sources s
       WHERE s.signature=e.signature AND s.event_index=e.event_index
         AND s.program_id=e.program_id AND s.slot=e.slot
         AND s.provider_id = ($2::text[])[2]
     )
     LIMIT $3
  ) dual_cap) AS dual_count
"""

GRAPH_PROBE_SQL = """
WITH recent AS MATERIALIZED (
  SELECT signature, event_index, program_id, MAX(observed_at) AS observed_at
  FROM wallet_graph_evidence
  WHERE observed_at >= $1
  GROUP BY signature, event_index, program_id
  ORDER BY MAX(observed_at) DESC
  LIMIT $4
)
SELECT
  (SELECT count(*) FROM recent) AS scanned,
  (SELECT count(*) FROM (
     SELECT 1
     FROM recent e
     WHERE EXISTS (
       SELECT 1
       FROM collector_decoded_events de
       WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
         AND EXISTS (
           SELECT 1
           FROM collector_decoded_event_sources s
           WHERE s.signature=de.signature AND s.event_index=de.event_index
             AND s.program_id=de.program_id AND s.slot=de.slot
             AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
             AND s.relation=de.relation
             AND s.instruction_name=de.instruction_name
             AND s.provider_id = ($2::text[])[1]
         )
         AND EXISTS (
           SELECT 1
           FROM collector_decoded_event_sources s
           WHERE s.signature=de.signature AND s.event_index=de.event_index
             AND s.program_id=de.program_id AND s.slot=de.slot
             AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
             AND s.relation=de.relation
             AND s.instruction_name=de.instruction_name
             AND s.provider_id = ($2::text[])[2]
         )
     )
     LIMIT $3
  ) dual_cap) AS dual_count
"""

SIMPLE_COUNT_SQL = """
SELECT
  (SELECT count(*) FROM (
     SELECT 1 FROM pumpfun_curve_quotes
     WHERE observed_at >= $1 AND provider_quorum IS TRUE
     ORDER BY observed_at DESC
     LIMIT $2
  ) curve_cap) AS curve_quotes,
  (SELECT count(*) FROM (
     SELECT 1 FROM collector_market_snapshots
     WHERE observed_at >= $1
     ORDER BY observed_at DESC
     LIMIT $3
  ) market_cap) AS market_snapshots
"""

COUNT_TIMEOUT_SECONDS = 3


async def _bounded_dual_count(conn, sql, started_at, provider_ids, cap,
                              *, deadline):
    """Exact capped dual-provider count, or None if unprovable in bounds.

    Widens the newest-first slice until the cap is reached or the slice is
    the whole window. Raises whatever the connection raises on timeout;
    the caller maps that to fail-closed.
    """
    for multiplier in PROBE_BOUND_MULTIPLIERS:
        bound = min(cap * multiplier, MAX_PROBE_BOUND)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("calibration_count_deadline_exceeded")
        row = await conn.fetchrow(
            sql, started_at, list(provider_ids), cap, bound,
            timeout=remaining,
        )
        dual_count = int(row["dual_count"])
        if dual_count >= cap or int(row["scanned"]) < bound:
            return dual_count
        if bound >= MAX_PROBE_BOUND:
            break
    return None


async def fetch_calibration_counts(conn, started_at, provider_ids, *,
                                   decoded_cap, graph_cap, curve_cap,
                                   market_cap, pool=None):
    """All four capped counts inside one shared deadline.

    Returns None when a dual-provider count cannot be proven within the
    probe bounds; the caller must fail closed. Timeouts propagate.

    With ``pool`` the three probes run concurrently on separate pooled
    connections inside the same 3 s deadline: sequential probes queued
    behind evidence-envelope traffic made ``ready`` oscillate false on the
    VPS (2026-12-16) even though each probe alone was sub-second. The
    evidence handler caps its own pool use (EVIDENCE_DB_SLOTS of 12), so
    these connections are reserved headroom, not extra load. Semantics are
    unchanged: same probes, same deadline, same fail-closed mapping.
    """
    deadline = time.monotonic() + COUNT_TIMEOUT_SECONDS

    async def _simple(c):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("calibration_count_deadline_exceeded")
        return await c.fetchrow(
            SIMPLE_COUNT_SQL, started_at, curve_cap, market_cap,
            timeout=remaining,
        )

    if pool is None:
        decoded = await _bounded_dual_count(
            conn, DECODED_PROBE_SQL, started_at, provider_ids, decoded_cap,
            deadline=deadline,
        )
        if decoded is None:
            return None
        graph = await _bounded_dual_count(
            conn, GRAPH_PROBE_SQL, started_at, provider_ids, graph_cap,
            deadline=deadline,
        )
        if graph is None:
            return None
        simple = await _simple(conn)
    else:
        async def _on_pooled(fn):
            async with pool.acquire() as pooled:
                return await fn(pooled)

        decoded, graph, simple = await asyncio.gather(
            _on_pooled(lambda c: _bounded_dual_count(
                c, DECODED_PROBE_SQL, started_at, provider_ids, decoded_cap,
                deadline=deadline)),
            _on_pooled(lambda c: _bounded_dual_count(
                c, GRAPH_PROBE_SQL, started_at, provider_ids, graph_cap,
                deadline=deadline)),
            _on_pooled(_simple),
        )
        if decoded is None or graph is None:
            return None
    return {
        "decoded_events": decoded,
        "graph_edges": graph,
        "curve_quotes": int(simple["curve_quotes"]),
        "market_snapshots": int(simple["market_snapshots"]),
    }


def unavailable_calibration(reason: str, *, started: bool, started_at: str | None = None) -> dict:
    """A calibration read that cannot be proven stays not ready."""
    if reason not in {
        "configured_provider_pair_missing",
        "calibration_counts_unavailable",
    }:
        raise ValueError("unknown_calibration_unavailable_reason")
    return {
        "started": started,
        "ready": False,
        "calibration_complete": False,
        "started_at": started_at,
        "elapsed_seconds": None,
        "remaining_seconds": None,
        "completed_at": None,
        "counts": {
            "decoded_events": 0, "graph_edges": 0,
            "curve_quotes": 0, "market_snapshots": 0,
        },
        "requirements": None,
        "checks": {},
        "blocking_reasons": [reason],
        "healthy_solana_providers": 0,
    }
