"""Deterministic, profit-based quality scoring for fully closed paper trades.

The score is an interpretable transformation of reconciled net return, not a
probability of future profit and not an independent training label.
"""
from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation
from typing import Any

SCORING_VERSION = "profit-score-v1"
RETURN_SCALE = 0.05


def score_closed_trade(net_pnl_sol: Any, entry_notional_sol: Any) -> dict[str, Any]:
    """Score realized net profitability on a 0..100 scale; 50 is break-even."""
    try:
        pnl = Decimal(str(net_pnl_sol))
        notional = Decimal(str(entry_notional_sol))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("invalid_trade_score_input") from None
    if not pnl.is_finite() or not notional.is_finite() or notional <= 0:
        raise ValueError("invalid_trade_score_input")
    raw_return = pnl / notional
    if not raw_return.is_finite() or raw_return < Decimal("-1") or raw_return > Decimal("10"):
        raise ValueError("trade_score_return_out_of_range")
    net_return = raw_return.quantize(Decimal("0.000000000001"))
    raw = 50.0 + 50.0 * math.tanh(float(net_return) / RETURN_SCALE)
    score = max(0, min(100, int(math.floor(raw + 0.5))))
    if score < 20:
        grade = "very_poor"
    elif score < 40:
        grade = "poor"
    elif score < 60:
        grade = "neutral"
    elif score < 80:
        grade = "good"
    else:
        grade = "excellent"
    return {
        "scoring_version": SCORING_VERSION,
        "profit_score": score,
        "grade": grade,
        "net_pnl_sol": str(pnl),
        "entry_notional_sol": str(notional),
        "net_return_fraction": str(net_return),
        "break_even_score": 50,
        "return_scale_fraction": RETURN_SCALE,
    }
