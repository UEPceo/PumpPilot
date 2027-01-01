"""Perps shadow cohort report: promotion-gate status per bucket.

One-shot, read-only operator CLI (same pattern as
global_slot_coverage_cli): it reads the sealed outcomes of
migration 169, groups them with perps_learner.evaluate_cohort and
prints, per bucket ``strategy|variant|asset|vol_regime|leverage``
(the variant axis of the 2026-12-29 addendum separates the
aggressive arm's cohort from the strict baseline's), the
pre-registered promotion gates of the design spec (phase-2
addendum): n and window coverage, Newey-West LCB95 of mean net R,
profit factor, max drawdown, liquidation bar. Nothing is scheduled
or enabled by the worker; the report authorizes nothing -- it makes
the cohort's distance to the shadow -> operational-PAPER gate
visible so the promotion decision is taken on printed evidence,
never on impressions.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timezone

import asyncpg

from .database_url_guard import validated_database_url
from .perps_learner import (
    MAX_DD_R, MIN_N, MIN_PF, MIN_PER_WINDOW, MIN_WINDOWS,
    evaluate_cohort)
from .perps_shadow import _json_object

OUTCOMES_SQL = """
SELECT strategy, variant, asset, leverage, entry_time, net_r,
       funding_paid_usd, entry_fee_usd, exit_fee_usd,
       outcome_class, exit_reason, features
FROM perps_shadow_outcomes
WHERE venue = $1
ORDER BY entry_time
"""


def _outcome_from_row(row) -> dict:
    outcome = dict(row)
    outcome["features"] = _json_object(outcome.get("features"))
    return outcome


def build_report(outcomes: list[dict]) -> dict:
    """Cohort report over sealed outcome dicts (pure)."""
    buckets = evaluate_cohort(outcomes)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_outcomes": len(outcomes),
        "buckets": buckets,
    }


def _gate_lines(stats: dict) -> list[str]:
    lines = [
        f"n={stats['n']} (gate >={MIN_N})",
        f"windows>={MIN_PER_WINDOW}: {stats['windows_ge10']} "
        f"(gate >={MIN_WINDOWS})",
        f"NW LCB95 mean R={stats['nw_lcb95_mean_R']:.4f} (gate >0)",
        f"PF={stats['pf']:.2f} (gate >={MIN_PF})",
        f"max DD={stats['max_dd_R']:.1f}R (gate <={MAX_DD_R}R)",
        f"liquidations={stats['liquidations']} (gate =0)",
        f"sum R={stats['sum_R']:.2f} "
        f"funding={stats['total_funding_paid']:.2f} "
        f"fees={stats['total_fees']:.2f}",
        # Report-only context (adaptation 2027-01-01, point D):
        # the shrinkage posterior tempers small-n readings; the
        # gates above never read it. Fee drag and the exit-cause
        # mix are the decomposition the calibration was adapted
        # on, printed per bucket so the next adaptation starts
        # from the same evidence.
        f"mean R raw={stats['mean_R']:.4f} "
        f"posterior={stats['post_mean_R']:.4f} "
        f"(n_eff={stats['n_effective']:.1f})",
        "exits: " + ", ".join(
            f"{reason}={count}"
            for reason, count in sorted(
                stats["exit_mix"].items(),
                key=lambda kv: (-kv[1], kv[0]))),
    ]
    return lines


def render_text(report: dict) -> str:
    """Stable plain-text rendering of the cohort report (pure)."""
    lines = [
        "perps shadow cohort report "
        f"generated_at={report['generated_at']}",
        f"total_outcomes={report['total_outcomes']}",
    ]
    if not report["buckets"]:
        lines.append("buckets: none (no sealed outcomes yet)")
    for key, stats in report["buckets"].items():
        lines.append(f"bucket {key}: verdict={stats['verdict']}")
        for gate in _gate_lines(stats):
            lines.append(f"  {gate}")
        for reason in stats["verdict_reasons"]:
            lines.append(f"  reason: {reason}")
    return "\n".join(lines) + "\n"


async def _fetch_outcomes(venue: str) -> list[dict]:
    pool = await asyncpg.create_pool(
        validated_database_url(os.getenv("DATABASE_URL")),
        min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(OUTCOMES_SQL, venue)
    finally:
        await pool.close()
    return [_outcome_from_row(r) for r in rows]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Perps shadow cohort promotion-gate report "
                    "(read-only).")
    parser.add_argument("--venue", default="hyperliquid")
    parser.add_argument("--json", action="store_true",
                        help="emit the report as JSON")
    args = parser.parse_args(argv)
    outcomes = asyncio.run(_fetch_outcomes(args.venue))
    report = build_report(outcomes)
    if args.json:
        json.dump(report, sys.stdout, indent=2, default=str)
        sys.stdout.write("\n")
    else:
        sys.stdout.write(render_text(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
