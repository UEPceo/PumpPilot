"""Measured quote-implied round-trip costs from persisted venue quotes.

This module is deliberately pure: callers supply already-read quote
payload objects (``pumpfun_curve_quotes.net_quote_payload`` and
``pumpfun_pumpswap_quotes.quote_payload``). It aggregates the all-in
round-trip cost each *stored quote itself* implies, per venue, so the
flat analysis haircut can be compared against measured quote evidence
instead of folklore.

Semantics, stated once and never blurred:

- These are **quote-implied** costs, not landed costs. A quote proves
  what the venue arithmetic charged at quote time on a verified
  post-buy state (curve) or a cost-complete pool snapshot (PumpSwap).
  It does not prove what a landed transaction would have paid: failed
  attempts, realized slippage against the quote and price movement
  during landing are separate components that only sealed attempt
  manifests (``paper_attempt_costs``) can measure.
- Rent is never a cost here. Both payload families already exclude
  the recoverable ATA rent deposit from their net PnL figures (it is
  reported separately as a cash requirement / reserve); this module
  only reads those net figures and never re-adds rent.
- Rows that cannot prove completeness are excluded with a named
  reason, never silently treated as zero cost.
"""
from __future__ import annotations

import math
from collections import Counter
from typing import Any, Iterable

SCHEMA_VERSION = 1
MAX_QUOTE_ROWS = 50_000

# The flat round-trip haircut used by shadow analysis today
# (collector/shadow_walk_forward.py DEFAULT_ROUND_TRIP_COST_FRACTION
# and collector/build_bucket_prior.py). Kept as the comparison
# reference, not as an input to any decision.
DEFAULT_REFERENCE_HAIRCUT_BPS = 206


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _nearest_rank(sorted_values: list[float], fraction: float) -> float | None:
    """Nearest-rank percentile, no interpolation (house convention)."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(fraction * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def _distribution(samples: list[float]) -> dict[str, Any]:
    ordered = sorted(samples)
    return {
        "n": len(ordered),
        "min_bps": ordered[0] if ordered else None,
        "p05_bps": _nearest_rank(ordered, 0.05),
        "p25_bps": _nearest_rank(ordered, 0.25),
        "p50_bps": _nearest_rank(ordered, 0.50),
        "p75_bps": _nearest_rank(ordered, 0.75),
        "p95_bps": _nearest_rank(ordered, 0.95),
        "max_bps": ordered[-1] if ordered else None,
        # A venue whose cost is a fixed fee schedule shows no spread;
        # flag it so readers do not mistake determinism for sampling.
        "deterministic": bool(ordered) and ordered[0] == ordered[-1],
        "percentile_method": "nearest_rank_no_interpolation",
    }


def _curve_sample(payload: Any, exclusions: Counter) -> float | None:
    """All-in round-trip cost (bps, positive) from one curve payload."""
    if not isinstance(payload, dict):
        exclusions["row_malformed"] += 1
        return None
    proof = payload.get("post_buy_sell_proof")
    if not isinstance(proof, dict) or proof.get("state_continuity_verified") is not True:
        exclusions["curve_state_continuity_unverified"] += 1
        return None
    chain_costs = payload.get("chain_costs")
    if not isinstance(chain_costs, dict):
        exclusions["curve_chain_costs_missing"] += 1
        return None
    all_in_bps = chain_costs.get("all_in_net_return_bps")
    if not _is_int(all_in_bps):
        exclusions["curve_all_in_return_missing"] += 1
        return None
    if chain_costs.get("execution_costs_complete") is not True:
        exclusions["curve_execution_costs_incomplete"] += 1
        return None
    # Net return is negative for a cost; report cost as positive bps.
    return float(-all_in_bps)


def _pumpswap_sample(payload: Any, exclusions: Counter) -> float | None:
    """All-in round-trip cost (bps, positive) from one PumpSwap payload."""
    if not isinstance(payload, dict):
        exclusions["row_malformed"] += 1
        return None
    if payload.get("costs_complete") is not True:
        exclusions["pumpswap_costs_incomplete"] += 1
        return None
    pnl = payload.get("all_in_net_pnl_raw")
    size = payload.get("quote_input_raw")
    if not _is_int(pnl) or not _is_int(size) or size <= 0:
        exclusions["pumpswap_all_in_figures_missing"] += 1
        return None
    # all_in_net_pnl_raw already excludes the recoverable rent deposit
    # (the payload reports it separately as a cash figure); a negative
    # PnL is the round-trip cost.
    return -10_000.0 * float(pnl) / float(size)


def _venue_report(
    payloads: Iterable[Any], extractor, reference_haircut_bps: int,
) -> dict[str, Any]:
    exclusions: Counter = Counter()
    samples: list[float] = []
    row_count = 0
    truncated = False
    for payload in payloads:
        if row_count >= MAX_QUOTE_ROWS:
            truncated = True
            break
        row_count += 1
        sample = extractor(payload, exclusions)
        if sample is not None:
            samples.append(sample)
    worse = sum(1 for sample in samples if sample > reference_haircut_bps)
    report = _distribution(samples)
    report.update({
        "rows_seen": row_count,
        "rows_truncated": truncated,
        "exclusions": dict(sorted(exclusions.items())),
        "reference_haircut_bps": reference_haircut_bps,
        "share_worse_than_reference_pct": (
            round(100.0 * worse / len(samples), 1) if samples else None
        ),
        "median_minus_reference_bps": (
            round(report["p50_bps"] - reference_haircut_bps, 1)
            if report["p50_bps"] is not None else None
        ),
    })
    return report


def summarize_measured_costs(
    curve_payloads: Iterable[Any],
    pumpswap_payloads: Iterable[Any],
    *,
    reference_haircut_bps: int = DEFAULT_REFERENCE_HAIRCUT_BPS,
) -> dict[str, Any]:
    """Per-venue quote-implied all-in round-trip cost distributions.

    The result is labelled ``quote_implied_not_landed`` on purpose:
    it calibrates analysis assumptions, it is not realized cost
    evidence and must never be presented as such.
    """
    if not _is_int(reference_haircut_bps) or reference_haircut_bps < 0:
        raise ValueError("reference_haircut_bps_out_of_range")
    return {
        "schema_version": SCHEMA_VERSION,
        "cost_basis": "quote_implied_not_landed",
        "venues": {
            "pump_bonding_curve": _venue_report(
                curve_payloads, _curve_sample, reference_haircut_bps),
            "pumpswap": _venue_report(
                pumpswap_payloads, _pumpswap_sample, reference_haircut_bps),
        },
    }
