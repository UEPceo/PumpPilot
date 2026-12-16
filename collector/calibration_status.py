"""Bounded, fail-closed learning-calibration counts.

The paper runtime reads this endpoint on a short timeout. A missing provider
pair or a count that cannot finish must return ready=false. It must not scan
until the client disconnects.

Each count is capped at requirement+1 and scans newest-first so the cap is
reached from recent rows, where dual-provider coverage is densest, instead of
walking the whole window from ``started_at``. The previous form ran a
correlated ``COUNT(DISTINCT provider_id)`` subquery per decoded event with no
ordering; on the VPS (2026-12-16) the first count alone took 19.3 s against
the 3 s budget, so ``ready`` could never become true however much evidence
existed. Dual-provider membership is now two ``EXISTS`` probes, one per
configured provider (``($2::text[])[1]`` / ``($2::text[])[2]``), which is exactly the old
``COUNT(DISTINCT ...) = 2`` over the configured pair. Covering indexes from
migrations 084-087 let every probe and scan run index-only.
"""
from __future__ import annotations

COUNT_SQL = """
SELECT
  (SELECT count(*) FROM (
     SELECT 1
     FROM collector_decoded_events e
     WHERE e.observed_at >= $1
       AND EXISTS (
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
     ORDER BY e.observed_at DESC
     LIMIT $3
  ) decoded_cap) AS decoded_events,
  (SELECT count(*) FROM (
     SELECT 1
     FROM wallet_graph_evidence e
     WHERE e.observed_at >= $1
       AND EXISTS (
         SELECT 1
         FROM collector_decoded_events de
         WHERE de.signature=e.signature AND de.event_index=e.event_index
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
     ORDER BY e.observed_at DESC
     LIMIT $4
  ) edge_cap) AS graph_edges,
  (SELECT count(*) FROM (
     SELECT 1 FROM pumpfun_curve_quotes
     WHERE observed_at >= $1 AND provider_quorum IS TRUE
     ORDER BY observed_at DESC
     LIMIT $5
  ) curve_cap) AS curve_quotes,
  (SELECT count(*) FROM (
     SELECT 1 FROM collector_market_snapshots
     WHERE observed_at >= $1
     ORDER BY observed_at DESC
     LIMIT $6
  ) market_cap) AS market_snapshots
"""

COUNT_TIMEOUT_SECONDS = 3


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
