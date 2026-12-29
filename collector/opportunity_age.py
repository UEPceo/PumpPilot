"""Continuous opportunity-age measurement (latency block, 2026-12-29).

Objectives 3 and 6 of the 2026-12-29 latency block: measure the age
of every opportunity continuously -- not only provider connectivity
-- and measure the temporal advantage against real execution
availability.

Why this exists: each evaluation already persists an
``evidence_dispersion`` block (piece ages, spread, max age) inside
``paper_candidate_queue.readiness_evidence``, but nothing aggregated
it over time. The 2026-12-29 phase-0 measurement had to reconstruct
it by hand and found evaluations running with a snapshot piece
p50 173 s / p90 ~3.9 h old, 72.8 % of them past the 75 s freshness
gate the strategy judges snapshots at (collector/api.py). This
module samples the live candidate queue, aggregates the ages and
persists one row per run into ``collector_opportunity_age_snapshots``
(migration 172): a standing series the daily work and the monitor
can read instead of re-deriving.

Population: candidates updated within RECENT_WINDOW_SECONDS
(30 min) of sampling. The queue retains rows for days, so the
unwindowed stock is an archive, not the live opportunity set --
the first production run (2026-12-29) sampled the archive and
reported its ages; the window is what makes the series describe
opportunities the system is actually working on.

Definitions (kept deliberately close to the persisted evidence):

- Piece age at evaluation: ``evidence_dispersion.piece_ages_ms``
  values, exactly as the evaluator recorded them.
- Max age at snapshot: the stored ``max_age_ms`` plus the row's own
  staleness (``sampled_at - updated_at``): the age of the evidence
  the system would act on if it acted at sampling time.
- Stale: max age at snapshot beyond ``FRESHNESS_GATE_MS`` (75 s, the
  snapshot freshness bar in collector/api.py).
- Executable simultaneity (objective 6): at evaluation time the
  candidate had ``sell_quote_available`` true AND its oldest dated
  piece inside the freshness gate -- i.e. every piece of evidence
  coexisted fresh at a moment when a sell quote actually existed.
  This is the share of evaluations where the temporal advantage was
  real against execution availability, not merely on paper.

What this is not: an authorization path. The snapshot table pins
``shadow_authorizes = FALSE`` by CHECK and nothing reads it to
decide anything; it is measurement only, like the desync episodes
(migration 170).

Standalone use (same pattern as raw_retention):

    python3 -m collector.opportunity_age --once        # one snapshot
    python3 -m collector.opportunity_age --loop 300    # every 300 s

Requires DATABASE_URL. Read queries carry a bounded statement
timeout and the candidate scan is capped (QUEUE_SCAN_LIMIT); the
writer inserts exactly one row per run.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Optional, Sequence

import asyncpg

# The strategy judges token_snapshot freshness at a 75 s source lag
# (collector/api.py). Opportunity age is reported against the same
# bar so "stale" means "the router would call it stale".
FRESHNESS_GATE_MS = 75_000

# Bounded scan of the live candidate queue per run; the cap is
# headroom over the recent window below, not a window itself.
QUEUE_SCAN_LIMIT = 5_000

# The queue retains rows for days (derived retention 168 h), so the
# live opportunity set is the recently-updated population, not the
# archived stock: at first production sampling (2026-12-29) the
# queue held 29,951 rows of which only ~2.4k were updated in the
# previous 30 min, and an unwindowed scan reported the archive's
# ages (stale fraction 1.0, wallet-graph p50 ~7.5 h) instead of the
# live set's. Only rows updated inside this window are sampled.
RECENT_WINDOW_SECONDS = 1_800

QUERY_TIMEOUT_SECONDS = 20.0

# An episode overlapping the sampling instant (or the 10 minutes
# before it) marks the snapshot so age spikes can be attributed to
# feed desync instead of rediscovered by hand.
DESYNC_LOOKBACK_SECONDS = 600


def percentile(values: Sequence[float], q: float) -> Optional[float]:
    """Linear-interpolation percentile (percentile_cont semantics)."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = q * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    frac = rank - low
    return float(ordered[low] + (ordered[high] - ordered[low]) * frac)


@dataclass
class OpportunityAgeSummary:
    candidates_total: int = 0
    candidates_with_evidence: int = 0
    piece_age_quantiles: dict[str, dict[str, Any]] = field(default_factory=dict)
    max_age_eval_p50_ms: Optional[float] = None
    max_age_eval_p90_ms: Optional[float] = None
    max_age_snapshot_p50_ms: Optional[float] = None
    max_age_snapshot_p90_ms: Optional[float] = None
    stale_fraction_snapshot: Optional[float] = None
    simultaneous_executable_count: int = 0
    simultaneous_executable_fraction: Optional[float] = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "candidates_total": self.candidates_total,
            "candidates_with_evidence": self.candidates_with_evidence,
            "piece_age_quantiles": self.piece_age_quantiles,
            "max_age_eval_p50_ms": self.max_age_eval_p50_ms,
            "max_age_eval_p90_ms": self.max_age_eval_p90_ms,
            "max_age_snapshot_p50_ms": self.max_age_snapshot_p50_ms,
            "max_age_snapshot_p90_ms": self.max_age_snapshot_p90_ms,
            "stale_fraction_snapshot": self.stale_fraction_snapshot,
            "simultaneous_executable_count": self.simultaneous_executable_count,
            "simultaneous_executable_fraction":
                self.simultaneous_executable_fraction,
        }


def _as_float(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def aggregate_opportunity_age(
    rows: Iterable[tuple[datetime, Any]],
    *,
    sampled_at: datetime,
    freshness_gate_ms: int = FRESHNESS_GATE_MS,
) -> OpportunityAgeSummary:
    """Aggregate (updated_at, readiness_evidence) rows into one summary.

    Pure function: evidence may arrive as a dict or as a JSON string
    (asyncpg returns JSONB as str unless a codec is registered).
    Rows without a usable evidence_dispersion block count toward
    candidates_total only.
    """
    summary = OpportunityAgeSummary()
    piece_ages: dict[str, list[float]] = {}
    max_age_eval: list[float] = []
    max_age_snapshot: list[float] = []
    stale = 0
    for updated_at, evidence in rows:
        summary.candidates_total += 1
        if isinstance(evidence, str):
            try:
                evidence = json.loads(evidence)
            except ValueError:
                continue
        if not isinstance(evidence, Mapping):
            continue
        dispersion = evidence.get("evidence_dispersion")
        if not isinstance(dispersion, Mapping):
            continue
        pieces = dispersion.get("piece_ages_ms")
        if not isinstance(pieces, Mapping) or not pieces:
            continue
        dated = {
            str(name): age
            for name, raw_age in pieces.items()
            if (age := _as_float(raw_age)) is not None
        }
        if not dated:
            continue
        summary.candidates_with_evidence += 1
        for name, age in dated.items():
            piece_ages.setdefault(name, []).append(age)
        stored_max = _as_float(dispersion.get("max_age_ms"))
        eval_max = stored_max if stored_max is not None else max(dated.values())
        max_age_eval.append(eval_max)
        staleness_ms = max(
            0.0, (sampled_at - updated_at).total_seconds() * 1000.0
        )
        snapshot_max = eval_max + staleness_ms
        max_age_snapshot.append(snapshot_max)
        if snapshot_max > freshness_gate_ms:
            stale += 1
        # Executable simultaneity is judged at evaluation time: all
        # pieces fresh together AND a sell quote actually available.
        if evidence.get("sell_quote_available") is True and (
            eval_max <= freshness_gate_ms
        ):
            summary.simultaneous_executable_count += 1
    for name, ages in sorted(piece_ages.items()):
        summary.piece_age_quantiles[name] = {
            "n": len(ages),
            "p50_ms": percentile(ages, 0.5),
            "p90_ms": percentile(ages, 0.9),
        }
    summary.max_age_eval_p50_ms = percentile(max_age_eval, 0.5)
    summary.max_age_eval_p90_ms = percentile(max_age_eval, 0.9)
    summary.max_age_snapshot_p50_ms = percentile(max_age_snapshot, 0.5)
    summary.max_age_snapshot_p90_ms = percentile(max_age_snapshot, 0.9)
    if max_age_snapshot:
        summary.stale_fraction_snapshot = stale / len(max_age_snapshot)
    if summary.candidates_with_evidence:
        summary.simultaneous_executable_fraction = (
            summary.simultaneous_executable_count
            / summary.candidates_with_evidence
        )
    return summary


async def sample_opportunity_age(
    pool: asyncpg.Pool, *, sampled_at: Optional[datetime] = None,
) -> OpportunityAgeSummary:
    """Take one snapshot: read the queue, aggregate, persist, return."""
    sampled_at = sampled_at or datetime.now(timezone.utc)
    window_start = sampled_at - timedelta(seconds=RECENT_WINDOW_SECONDS)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT updated_at, readiness_evidence
               FROM paper_candidate_queue
               WHERE readiness_evidence IS NOT NULL
                 AND updated_at >= $2
               ORDER BY updated_at DESC
               LIMIT $1""",
            QUEUE_SCAN_LIMIT, window_start,
            timeout=QUERY_TIMEOUT_SECONDS,
        )
        total = await conn.fetchval(
            """SELECT count(*) FROM paper_candidate_queue
               WHERE updated_at >= $1""",
            window_start, timeout=QUERY_TIMEOUT_SECONDS,
        )
        desync_overlap = await conn.fetchval(
            """SELECT EXISTS (
                 SELECT 1 FROM provider_desync_episodes
                 WHERE started_at <= $1
                   AND (ended_at IS NULL
                        OR ended_at >= $1 - ($2::int * interval '1 second'))
               )""",
            sampled_at, DESYNC_LOOKBACK_SECONDS,
            timeout=QUERY_TIMEOUT_SECONDS,
        )
    pairs = [
        (row["updated_at"], row["readiness_evidence"]) for row in rows
    ]
    summary = aggregate_opportunity_age(pairs, sampled_at=sampled_at)
    # candidates_total must describe the whole queue, not only the
    # evidence-bearing scan: rows without evidence still count.
    summary.candidates_total = int(total or 0)
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_opportunity_age_snapshots (
                 sampled_at, candidates_total, candidates_with_evidence,
                 freshness_gate_ms, piece_age_quantiles,
                 max_age_eval_p50_ms, max_age_eval_p90_ms,
                 max_age_snapshot_p50_ms, max_age_snapshot_p90_ms,
                 stale_fraction_snapshot,
                 simultaneous_executable_count,
                 simultaneous_executable_fraction, desync_overlap
               ) VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9,$10,$11,$12,$13)""",
            sampled_at, summary.candidates_total,
            summary.candidates_with_evidence, FRESHNESS_GATE_MS,
            json.dumps(summary.piece_age_quantiles),
            summary.max_age_eval_p50_ms, summary.max_age_eval_p90_ms,
            summary.max_age_snapshot_p50_ms,
            summary.max_age_snapshot_p90_ms,
            summary.stale_fraction_snapshot,
            summary.simultaneous_executable_count,
            summary.simultaneous_executable_fraction,
            bool(desync_overlap),
            timeout=QUERY_TIMEOUT_SECONDS,
        )
    return summary


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sample continuous opportunity-age snapshots.",
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--once", action="store_true", help="take one snapshot and exit",
    )
    group.add_argument(
        "--loop", type=int, metavar="SECONDS",
        help="take a snapshot every SECONDS seconds",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("DATABASE_URL"),
        help="PostgreSQL DSN (default: $DATABASE_URL)",
    )
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> int:
    if not args.database_url:
        print("DATABASE_URL is required", file=sys.stderr)
        return 2
    pool = await asyncpg.create_pool(args.database_url, min_size=1, max_size=2)
    try:
        while True:
            summary = await sample_opportunity_age(pool)
            print(json.dumps(summary.as_dict(), default=str), flush=True)
            if args.once:
                return 0
            await asyncio.sleep(max(30, int(args.loop)))
    finally:
        await pool.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    return asyncio.run(_run(parse_args(argv)))


if __name__ == "__main__":
    raise SystemExit(main())
