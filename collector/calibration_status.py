"""Bounded, fail-closed learning-calibration counts.

The paper runtime reads this endpoint on a short timeout. A missing provider
pair or a count that cannot finish must return ready=false. It must not scan
until the client disconnects.
"""
from __future__ import annotations

COUNT_SQL = """
SELECT
  (SELECT count(*) FROM (
     SELECT 1
     FROM collector_decoded_events e
     WHERE e.observed_at >= $1
       AND (
         SELECT COUNT(DISTINCT s.provider_id)
         FROM collector_decoded_event_sources s
         WHERE s.signature=e.signature AND s.event_index=e.event_index
           AND s.program_id=e.program_id AND s.slot=e.slot
           AND s.provider_id = ANY($2::text[])
       ) = 2
     LIMIT $3
  ) decoded_cap) AS decoded_events,
  (SELECT count(*) FROM (
     SELECT 1
     FROM wallet_graph_evidence e
     WHERE e.observed_at >= $1
       AND EXISTS (
         SELECT 1
         FROM collector_decoded_events de
         JOIN collector_decoded_event_sources s
           ON s.signature=de.signature AND s.event_index=de.event_index
          AND s.program_id=de.program_id AND s.provider_id = ANY($2::text[])
          AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
          AND s.relation=de.relation AND s.instruction_name=de.instruction_name
         WHERE de.signature=e.signature AND de.event_index=e.event_index
         GROUP BY de.program_id
         HAVING COUNT(DISTINCT s.provider_id)=2
       )
     LIMIT $4
  ) edge_cap) AS graph_edges,
  (SELECT count(*) FROM (
     SELECT 1 FROM pumpfun_curve_quotes
     WHERE observed_at >= $1 AND provider_quorum IS TRUE
     LIMIT $5
  ) curve_cap) AS curve_quotes,
  (SELECT count(*) FROM (
     SELECT 1 FROM collector_market_snapshots
     WHERE observed_at >= $1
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
