"""Fast lane: budget allocation for near-complete queue candidates.

The latency census (2026-12-28, PRs #789/#790) showed the decision
itself is sub-second; the dominant delay for a general-queue
candidate is *allocation* of the scarce snapshot-refresh budget:
at evaluation time its market snapshot arrived with age p50 164 s /
p90 3,880 s on the rotation lane, against 7.1 s on the hot and
watchlist lanes. The census proposal P-2 (freshness by allocation,
guided by ``evidence_dispersion``) is implemented here in its
operational form: a bounded fast lane inside the existing
DexScreener claim (``market_observer.CLAIM_TOKENS_SQL``), exactly
like the near-gate (batch 32/43/53) and watchlist (2026-12-28)
lanes before it. Same 30-mint batch, same request rate, same due
discipline; allocation only, no new budget.

Promotion is a *refresh* promotion only. It never changes
evaluation, gates or authorization: ``assess_candidate`` does not
read lane membership, and PAPER decisions are bit-identical except
for the freshness of the input snapshot. Membership is recomputed
from live queue fields on every claim (2 s), so there is no
persisted membership to clean up: a mint leaves the lane when its
evidence completes (state leaves ``awaiting_evidence`` and the hot
lane takes over), when its signals decay (buyers/activity/
dispersion fall below the arms), or when discovery stops
refreshing its queue row (the evaluation-recency bound below is
the TTL: a frozen row ejects itself within
``EVALUATION_RECENCY_MINUTES``).

Promotion arms (a mint needs one; measured on production
2026-12-28, see docs/FAST_LANE_BUDGET.md):

- ``proximity`` (tier 0): between 1 and ``PROXIMITY_MAX_MISSING``
  mandatory evidence pieces missing. The M1 funnel report puts the
  modal distance at 4 pieces; distance 1–3 was 67 mints, the
  closest population to a handoff. Distance 0 never promotes, in
  any arm: a row with complete evidence is the router's handoff
  case (``awaiting_engine_input``), not a refresh candidate, and
  an ``awaiting_evidence`` row claiming completeness is
  inconsistent state, not a signal.
- ``activity`` (tier 1): distance <=``ACTIVITY_MAX_MISSING`` and
  snapshot-proven activity ``buys_m5 >= ACTIVITY_MIN_BUYS_M5``
  (half the shared near-gate bar of 120): demand is rising now, so
  the remaining pieces are the ones that land with trading.
- ``dispersion`` (tier 2): distance
  <=``DISPERSION_MAX_MISSING``, at least
  ``DISPERSION_MIN_PIECES_DATED`` dated pieces, the snapshot piece
  at least ``DISPERSION_MIN_SNAPSHOT_AGE_MS`` old and the spread
  at least ``DISPERSION_MIN_SPREAD_MS``: the pieces exist but are
  misaligned in time -- the exact candidate a synchronized refresh
  rescues (baseline for the eligible set: snapshot age at
  evaluation p50 269 s / p90 6,756 s).

Common bounds: the queue row was evaluated within
``EVALUATION_RECENCY_MINUTES`` and the mint was seen within
``LAST_SEEN_HOURS``. Mints already served by the near-gate lane
keep that lane (lane precedence in the claim SQL); the fast lane
only promotes what the existing lanes do not already cover.
"""
from __future__ import annotations

from typing import Any

PROXIMITY_MAX_MISSING = 3
ACTIVITY_MAX_MISSING = 4
ACTIVITY_MIN_BUYS_M5 = 60
DISPERSION_MAX_MISSING = 4
DISPERSION_MIN_PIECES_DATED = 3
DISPERSION_MIN_SNAPSHOT_AGE_MS = 120_000
DISPERSION_MIN_SPREAD_MS = 120_000
EVALUATION_RECENCY_MINUTES = 15
LAST_SEEN_HOURS = 2

ARM_PROXIMITY = "proximity"
ARM_ACTIVITY = "activity"
ARM_DISPERSION = "dispersion"
# In-lane service order: closest candidates are served first; the
# dispersion arm is the largest population and only receives the
# slots the higher tiers leave in a batch.
ARM_TIER = {ARM_PROXIMITY: 0, ARM_ACTIVITY: 1, ARM_DISPERSION: 2}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def fast_lane_arm(
    *,
    candidate_state: str | None,
    missing_count: int | None,
    dispersion: dict | None,
    recent_buys_m5: int | None,
    evaluated_recently: bool,
    seen_recently: bool,
) -> str | None:
    """Python mirror of the claim-SQL promotion predicate.

    Returns the arm name (see ``ARM_TIER`` for service order) or
    None when the candidate is not promoted. Only
    ``awaiting_evidence`` candidates promote: an
    ``awaiting_engine_input`` mint already rides the hot lane and
    a ``blocked`` mint is blocked on safety evidence, not on
    freshness. Kept in lockstep with ``fast_lane_sql`` by the
    unit tests.
    """
    if candidate_state != "awaiting_evidence":
        return None
    if not evaluated_recently or not seen_recently:
        return None
    if missing_count is None or missing_count < 1:
        return None
    if missing_count <= PROXIMITY_MAX_MISSING:
        return ARM_PROXIMITY
    if missing_count > max(ACTIVITY_MAX_MISSING, DISPERSION_MAX_MISSING):
        return None
    buys = _number(recent_buys_m5)
    if buys is not None and buys >= ACTIVITY_MIN_BUYS_M5:
        return ARM_ACTIVITY
    if isinstance(dispersion, dict):
        pieces_dated = _number(dispersion.get("pieces_dated"))
        spread_ms = _number(dispersion.get("spread_ms"))
        piece_ages = dispersion.get("piece_ages_ms")
        snapshot_age = (
            _number(piece_ages.get("market_snapshot"))
            if isinstance(piece_ages, dict) else None
        )
        if (
            pieces_dated is not None
            and pieces_dated >= DISPERSION_MIN_PIECES_DATED
            and snapshot_age is not None
            and snapshot_age >= DISPERSION_MIN_SNAPSHOT_AGE_MS
            and spread_ms is not None
            and spread_ms >= DISPERSION_MIN_SPREAD_MS
        ):
            return ARM_DISPERSION
    return None


def fast_lane_sql(alias: str, buys_m5_sql: str) -> str:
    """Promotion predicate over a ``paper_candidate_queue`` alias.

    Returns a SQL expression evaluating to the arm tier (0/1/2) or
    NULL when not promoted. ``buys_m5_sql`` is the caller's
    snapshot-activity expression for the same alias
    (``activity_buys_m5_sql`` in candidate_discovery), passed in so
    this module stays free of import cycles. All thresholds come
    from the constants above -- single source of truth shared with
    the Python mirror.
    """
    dispersion = f"{alias}.readiness_evidence->'evidence_dispersion'"
    return f"""CASE
      WHEN {alias}.candidate_state='awaiting_evidence'
       AND {alias}.updated_at >= now()-interval '{EVALUATION_RECENCY_MINUTES} minutes'
       AND {alias}.last_seen_at >= now()-interval '{LAST_SEEN_HOURS} hours'
       AND jsonb_array_length({alias}.missing_evidence)
           BETWEEN 1 AND {PROXIMITY_MAX_MISSING}
      THEN 0
      WHEN {alias}.candidate_state='awaiting_evidence'
       AND {alias}.updated_at >= now()-interval '{EVALUATION_RECENCY_MINUTES} minutes'
       AND {alias}.last_seen_at >= now()-interval '{LAST_SEEN_HOURS} hours'
       AND jsonb_array_length({alias}.missing_evidence)
           BETWEEN 1 AND {ACTIVITY_MAX_MISSING}
       AND COALESCE({buys_m5_sql},0)>={ACTIVITY_MIN_BUYS_M5}
      THEN 1
      WHEN {alias}.candidate_state='awaiting_evidence'
       AND {alias}.updated_at >= now()-interval '{EVALUATION_RECENCY_MINUTES} minutes'
       AND {alias}.last_seen_at >= now()-interval '{LAST_SEEN_HOURS} hours'
       AND jsonb_array_length({alias}.missing_evidence)
           BETWEEN 1 AND {DISPERSION_MAX_MISSING}
       AND ({dispersion}->>'pieces_dated')::int
           >={DISPERSION_MIN_PIECES_DATED}
       AND ({dispersion}->'piece_ages_ms'->>'market_snapshot')::float
           >={DISPERSION_MIN_SNAPSHOT_AGE_MS}
       AND ({dispersion}->>'spread_ms')::float
           >={DISPERSION_MIN_SPREAD_MS}
      THEN 2 END"""
