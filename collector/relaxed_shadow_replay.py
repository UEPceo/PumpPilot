"""RELAXED-SHADOW replay: counterfactual graph-gate variants V1/V2.

Offline measurement only. This module reads persisted strategy
observations (the exact envelopes the strict Rust gate evaluated),
re-evaluates ONLY the onchain-graph stage under one relaxed variant
at a time, and simulates the exit of the candidates the strict route
blocked solely for that graph parameter. It never authorizes an
entry, never touches the paper account and never spends a real
decision quote: exits are labelled from the same-pair DEX snapshot
price path (``shadow_outcomes``), so every PnL figure here is a
simulated, cost-adjusted estimate -- never an observed execution.

Variants (one at a time, never combined; see
docs/RELAXED_SHADOW.md and the experiment design of 2026-12-26):

- V1: graph provider-agreement coverage >= 95% instead of == 100%,
  every other graph sub-condition kept strict (counts > 0, latest
  event age <= 120 s).
- V2: graph latest_event_age_ms <= 300 s instead of <= 120 s, with
  coverage kept at exactly 100% and counts strict.

Demand (organic >= 8, unique >= 20), token control, rugpull,
exitability and every other stage stay exactly as the strict route
evaluated them: a candidate counts as variant-accepted only when
the graph reason is its *sole* blocking reason. Promotion is
impossible from this tool: without a positive, reconciled strict
baseline (paper calibration is 0/30, edge None) the gate status is
always ``not_promotable_no_positive_strict_baseline``.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Iterable

GRAPH_BLOCK_REASON = "onchain_wallet_graph_missing_or_stale"
# Reasons that also appear on research entries the strict route
# *does* authorize (EnterPaperResearch); they are notes, not blocks.
NON_BLOCKING_REASONS = frozenset({
    "strategy_edge_not_yet_proven_research_sample_only",
    "calibration_mode_edge_uncalibrated",
})
STRICT_GRAPH_COVERAGE_PCT = 100.0
STRICT_GRAPH_MAX_EVENT_AGE_MS = 120_000
VARIANT_PARAMETERS = {
    "V1": {"coverage_min_pct": 95.0,
           "max_event_age_ms": STRICT_GRAPH_MAX_EVENT_AGE_MS},
    "V2": {"coverage_min_pct": STRICT_GRAPH_COVERAGE_PCT,
           "max_event_age_ms": 300_000},
}
SEVERE_ADVERSE_EXCURSION = Decimal("-0.80")
DEFAULT_HORIZON_SECONDS = 900


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) \
        and value == value


def find_graph_fields(evidence: Any) -> dict | None:
    """Locate the graph sub-fields in any persisted evidence shape.

    Returns the first mapping that carries both graph keys the
    variants need (coverage pct and latest event age). Shapes seen
    in production: ``onchain_intelligence.graph`` (execution path),
    ``collector_envelope.components.onchain_graph.data`` (envelope)
    and top-level ``onchain_graph``. A partial shape without both
    keys cannot classify a variant and yields None -- the replay
    reports it as insufficient data instead of guessing.
    """
    if isinstance(evidence, dict):
        coverage = evidence.get("provider_agreement_coverage_pct")
        age = evidence.get("latest_event_age_ms")
        if _is_number(coverage) and (age is None or _is_number(age)):
            return evidence
        for value in evidence.values():
            found = find_graph_fields(value)
            if found is not None:
                return found
    elif isinstance(evidence, list):
        for value in evidence:
            found = find_graph_fields(value)
            if found is not None:
                return found
    return None


def _graph_subchecks(graph: dict, *, coverage_min_pct: float,
                     coverage_exact: bool,
                     max_event_age_ms: int) -> dict:
    coverage = graph.get("provider_agreement_coverage_pct")
    age = graph.get("latest_event_age_ms")
    counts_ok = all(
        _is_number(graph.get(key)) and graph.get(key) > 0
        for key in ("evidence_count", "edge_count", "connected_wallets",
                    "provider_confirmed_evidence_count")
    )
    if coverage_exact:
        coverage_ok = _is_number(coverage) and coverage == coverage_min_pct
    else:
        coverage_ok = _is_number(coverage) and coverage >= coverage_min_pct
    age_ok = _is_number(age) and age <= max_event_age_ms
    return {"counts_ok": counts_ok, "coverage_ok": coverage_ok,
            "age_ok": age_ok,
            "all_ok": counts_ok and coverage_ok and age_ok}


def strict_graph_ok(graph: dict) -> bool:
    return _graph_subchecks(
        graph, coverage_min_pct=STRICT_GRAPH_COVERAGE_PCT,
        coverage_exact=True,
        max_event_age_ms=STRICT_GRAPH_MAX_EVENT_AGE_MS)["all_ok"]


def variant_graph_ok(graph: dict, variant: str) -> bool:
    params = VARIANT_PARAMETERS[variant]
    return _graph_subchecks(
        graph, coverage_min_pct=params["coverage_min_pct"],
        coverage_exact=(variant == "V2"),
        max_event_age_ms=params["max_event_age_ms"])["all_ok"]


def classify_observation(observation: dict, variant: str) -> dict:
    """Paired strict-vs-variant verdict for one persisted observation.

    Outcomes: ``both_accept`` (strict already entered; control),
    ``both_block`` (blocked by something else, or by graph sub-
    conditions the variant does not relax), ``variant_only_accept``
    (the counterfactual sample), ``insufficient_graph_fields``
    (persisted evidence lacks the graph sub-fields; never guessed).
    """
    if variant not in VARIANT_PARAMETERS:
        raise ValueError("unknown_relaxed_variant")
    action = observation.get("action")
    reasons = [str(r) for r in observation.get("reasons") or []]
    base = {"mint": observation.get("mint"),
            "observation_id": observation.get("observation_id"),
            "observed_at_ms": observation.get("observed_at_ms"),
            "strict_action": action}
    if action in ("EnterPaper", "EnterPaperResearch"):
        return {**base, "paired_outcome": "both_accept"}
    blockers = {r for r in reasons if r not in NON_BLOCKING_REASONS}
    if GRAPH_BLOCK_REASON not in blockers:
        return {**base, "paired_outcome": "both_block",
                "detail": "blocked_without_graph_reason"}
    if blockers != {GRAPH_BLOCK_REASON}:
        return {**base, "paired_outcome": "both_block",
                "detail": "blocked_by_graph_and_other_reasons",
                "other_blockers": sorted(blockers - {GRAPH_BLOCK_REASON})}
    graph = find_graph_fields(observation.get("evidence"))
    if graph is None:
        return {**base, "paired_outcome": "insufficient_graph_fields",
                "detail": "graph_reason_present_but_subfields_not_persisted"}
    if strict_graph_ok(graph):
        # The Rust gate blocked on graph but the persisted sub-fields
        # pass: the block came from a field this replay cannot see
        # (e.g. component status). Not a variant candidate.
        return {**base, "paired_outcome": "both_block",
                "detail": "graph_block_not_attributable_to_variant_parameter"}
    if variant_graph_ok(graph, variant):
        return {**base, "paired_outcome": "variant_only_accept",
                "graph": {key: graph.get(key) for key in (
                    "evidence_count", "edge_count", "connected_wallets",
                    "provider_confirmed_evidence_count",
                    "provider_agreement_coverage_pct",
                    "latest_event_age_ms")}}
    return {**base, "paired_outcome": "both_block",
            "detail": "variant_still_blocks_on_graph"}


def extract_round_trip_cost_fraction(evidence: Any) -> Decimal | None:
    """All-in round-trip cost fraction measured at decision time.

    Uses the persisted quote assessment's trading net return when
    present (a negative bps figure on a zero-edge quote is the
    measured round-trip cost). Returns None when nothing measured
    was persisted -- the replay then records the outcome without a
    PnL figure instead of inventing a cost.
    """
    if isinstance(evidence, dict):
        bps = evidence.get("trading_net_return_bps")
        if _is_number(bps):
            return Decimal(str(-bps)) / Decimal(10_000)
        for value in evidence.values():
            found = extract_round_trip_cost_fraction(value)
            if found is not None:
                return found
    elif isinstance(evidence, list):
        for value in evidence:
            found = extract_round_trip_cost_fraction(value)
            if found is not None:
                return found
    return None


def simulate_exit(observation: dict, snapshots: list[dict], *,
                  horizon_seconds: int = DEFAULT_HORIZON_SECONDS) -> dict:
    """Simulated exit for a variant-only candidate, no look-ahead.

    Reuses ``shadow_outcomes.build_shadow_label``: the entry price
    is the first same-pair snapshot at/after the decision instant
    and the exit is the first snapshot at/after the horizon, with
    the path density checks of the labeler. Costs come from the
    decision-time quote assessment when persisted. Everything is
    labelled estimated: a DEX snapshot path is not an executable
    quote.
    """
    from collector.shadow_outcomes import build_shadow_label

    label = build_shadow_label(observation, snapshots, horizon_seconds)
    if label is None:
        return {"exit_quality": "no_sellable_price_path",
                "simulated": True, "costs_observed": False}
    gross = Decimal(label["shadow_return_fraction"])
    adverse = Decimal(label["max_adverse_excursion_fraction"])
    cost = extract_round_trip_cost_fraction(observation.get("evidence"))
    net = None
    if cost is not None and Decimal(0) <= cost <= Decimal("0.20"):
        net = (Decimal(1) + gross) * (Decimal(1) - cost) - Decimal(1)
    return {
        "exit_quality": "sellable_price_path",
        "simulated": True,
        "costs_observed": cost is not None,
        "gross_return_fraction": str(gross),
        "net_return_fraction_estimated": (
            str(net) if net is not None else None),
        "max_adverse_excursion_fraction": str(adverse),
        "severe_adverse_excursion": adverse <= SEVERE_ADVERSE_EXCURSION,
        "sample_count": label["sample_count"],
        "max_gap_seconds": label["max_gap_seconds"],
    }


def summarize(records: Iterable[dict], *, variant: str) -> dict:
    """Per-variant paired summary + promotion gate status."""
    records = list(records)
    counts: dict[str, int] = {}
    for record in records:
        counts[record["paired_outcome"]] = \
            counts.get(record["paired_outcome"], 0) + 1
    accepted = [r for r in records
                if r["paired_outcome"] == "variant_only_accept"]
    closed = [r for r in accepted
              if (r.get("exit") or {}).get("exit_quality")
              == "sellable_price_path"]
    nets = [Decimal(r["exit"]["net_return_fraction_estimated"])
            for r in closed
            if r["exit"].get("net_return_fraction_estimated") is not None]
    gains = sum((n for n in nets if n > 0), Decimal(0))
    losses = sum((-n for n in nets if n < 0), Decimal(0))
    equity = Decimal(0)
    peak = Decimal(0)
    max_drawdown = Decimal(0)
    for net in nets:
        equity += net
        peak = max(peak, equity)
        max_drawdown = min(max_drawdown, equity - peak)
    return {
        "variant": variant,
        "parameters": VARIANT_PARAMETERS[variant],
        "paired_observations": len(records),
        "paired_outcomes": counts,
        "variant_only_accepted": len(accepted),
        "simulated_closed": len(closed),
        "simulated_closed_with_measured_costs": len(nets),
        "exit_not_sellable": len(accepted) - len(closed),
        "severe_adverse_excursions": sum(
            1 for r in closed if r["exit"].get("severe_adverse_excursion")),
        "net_pnl_fraction_sum_estimated": (
            str(sum(nets, Decimal(0))) if nets else None),
        "profit_factor_estimated": (
            str(gains / losses) if losses > 0 else None),
        "max_drawdown_fraction_estimated": (
            str(max_drawdown) if nets else None),
        "promotion_gate_status":
            "not_promotable_no_positive_strict_baseline",
        "promotion_note":
            "Paper calibration is 0/30 with edge None: no positive "
            "reconciled strict baseline exists, so no variant can be "
            "promoted regardless of this replay's simulated figures.",
    }


async def run_replay(pool, *, variant: str, window_hours: int,
                     horizon_seconds: int = DEFAULT_HORIZON_SECONDS,
                     limit: int = 5000) -> dict:
    """Read-only replay over persisted observations in the window.

    Only fully evaluated observations are paired (the Rust gate's
    reasons must be present); preselection-only rows never reached
    the gate and are counted separately for context.
    """
    if variant not in VARIANT_PARAMETERS:
        raise ValueError("unknown_relaxed_variant")
    if not 1 <= window_hours <= 24 * 30:
        raise ValueError("window_hours_out_of_range")
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT account_id, observation_id, mint, action, reasons,
                      evidence, observed_at_ms
               FROM paper_strategy_observations
               WHERE observed_at_ms >= $1::bigint
                 AND reasons::text LIKE '%onchain_wallet_graph%'
               ORDER BY observed_at_ms ASC
               LIMIT $2""",
            now_ms - window_hours * 3_600_000, limit)
        records = []
        for row in rows:
            observation = dict(row)
            observation["reasons"] = _json_value(row["reasons"])
            observation["evidence"] = _json_value(row["evidence"])
            record = classify_observation(observation, variant)
            if record["paired_outcome"] == "variant_only_accept":
                snapshots = await conn.fetch(
                    """SELECT snapshot_id, pair_address, price_usd,
                              observed_at
                       FROM collector_market_snapshots
                       WHERE token_mint = $1 AND target_is_base = TRUE
                         AND price_usd > 0 AND liquidity_usd > 0
                         AND observed_at >= to_timestamp($2::double
                               precision / 1000.0)
                         AND observed_at <= to_timestamp($2::double
                               precision / 1000.0)
                             + interval '3720 seconds'
                       ORDER BY observed_at ASC, snapshot_id ASC""",
                    row["mint"], row["observed_at_ms"])
                record["exit"] = simulate_exit(
                    observation, [dict(s) for s in snapshots],
                    horizon_seconds=horizon_seconds)
            records.append(record)
    summary = summarize(records, variant=variant)
    summary["window_hours"] = window_hours
    summary["horizon_seconds"] = horizon_seconds
    summary["generated_at"] = datetime.now(timezone.utc).isoformat()
    summary["records"] = records
    return summary


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


async def _main_async(args) -> dict:
    import asyncpg

    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is required; do not put credentials in "
            "command-line arguments")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        return await run_replay(
            pool, variant=args.variant, window_hours=args.window_hours,
            horizon_seconds=args.horizon_seconds)
    finally:
        await pool.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="RELAXED-SHADOW offline replay (never authorizes)")
    parser.add_argument("--variant", choices=sorted(VARIANT_PARAMETERS),
                        required=True)
    parser.add_argument("--window-hours", type=int, default=72)
    parser.add_argument("--horizon-seconds", type=int,
                        default=DEFAULT_HORIZON_SECONDS,
                        choices=(300, 900, 3600))
    parser.add_argument("--out", type=str, default=None)
    args = parser.parse_args(argv)
    result = asyncio.run(_main_async(args))
    text = json.dumps(result, indent=2, default=str)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
