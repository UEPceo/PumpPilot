"""Perps exit lab unit tests.

The paired trailing-stop counterfactual: trigger simulation on
synthetic mark paths, the funding/fee conventions, the fallback
to the designed outcome when the rule would not have acted, and
the cohort exclusions (liquidations and data gaps never enter
the lab).
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.perps_exit_lab import (
    build_lab, counterfactual_net_r, grid_key, simulate_trailing)

T0 = datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc)


def _marks(prices):
    return [{"observed_at": T0 + timedelta(minutes=2 * (i + 1)),
             "mark_px": Decimal(str(p))}
            for i, p in enumerate(prices)]


def _outcome(**over):
    base = {
        "strategy": "funding_contrarian", "variant": "strict",
        "asset": "BTC", "side": "long", "leverage": 1,
        "margin_usd": Decimal("1000"), "size": Decimal("10"),
        "entry_time": T0,
        "exit_time": T0 + timedelta(minutes=10),
        "entry_price": Decimal("100"),
        "entry_fee_usd": Decimal("4.5"),
        "funding_paid_usd": Decimal("0"),
        "net_r": Decimal("-0.02"),
        "exit_reason": "time_stop", "outcome_class": "closed",
        "fee_state": {},
    }
    base.update(over)
    return base


def test_trailing_trigger_long_and_short():
    marks = _marks([101, 102, "100.4", 101, "100.8"])
    hit = simulate_trailing(
        marks, "long", Decimal("100"), Decimal("3"),
        Decimal("0.5"), Decimal("0.5"))
    assert hit is not None and hit[1] == Decimal("100.4")
    # Same path, tighter rule never arms (peak gain 2 < 3).
    assert simulate_trailing(
        marks, "long", Decimal("100"), Decimal("3"),
        Decimal("1.0"), Decimal("1.0")) is None
    # Short mirror: gains are price drops.
    short_marks = _marks([98, "99.7"])
    hit = simulate_trailing(
        short_marks, "short", Decimal("100"), Decimal("3"),
        Decimal("0.5"), Decimal("0.5"))
    assert hit is not None and hit[1] == Decimal("99.7")


def test_counterfactual_acts_and_falls_back():
    outcome = _outcome()
    marks = _marks([101, 102, "100.4", 101, "100.8"])
    outcome["exit_time"] = marks[-1]["observed_at"]
    # act0.5/trail0.5 triggers at 100.4 (t+6m), before the
    # designed exit: gross 4.00, exit fee 0.4518, no funding.
    cf = counterfactual_net_r(
        outcome, marks, [], Decimal("0.5"), Decimal("0.5"))
    assert cf == (Decimal("4") - Decimal("4.5")
                  - Decimal("0.4518")) / Decimal("1000")
    assert cf > outcome["net_r"]
    # act1.0 never arms on this path: paired fallback.
    cf = counterfactual_net_r(
        outcome, marks, [], Decimal("1.0"), Decimal("1.0"))
    assert cf == outcome["net_r"]


def test_counterfactual_funding_scales_with_settlements_due():
    outcome = _outcome(funding_paid_usd=Decimal("8"))
    marks = _marks([101, 102, "100.4", 101, "100.8"])
    outcome["exit_time"] = marks[-1]["observed_at"]
    funding_times = [T0 + timedelta(hours=1), T0 + timedelta(hours=2),
                     T0 + timedelta(hours=3), T0 + timedelta(hours=4)]
    # Trigger at t+6m: zero settlements due before it, so the
    # counterfactual books no funding at all.
    cf = counterfactual_net_r(
        outcome, marks, funding_times, Decimal("0.5"), Decimal("0.5"))
    assert cf == (Decimal("4") - Decimal("4.5")
                  - Decimal("0.4518")) / Decimal("1000")


def test_build_lab_excludes_and_pairs():
    outcome = _outcome()
    marks = _marks([101, 102, "100.4", 101, "100.8"])
    outcome["exit_time"] = marks[-1]["observed_at"]
    cases = [
        {"outcome": outcome, "marks": marks, "funding_times": []},
        {"outcome": _outcome(outcome_class="liquidated_book"),
         "marks": marks, "funding_times": []},
        {"outcome": _outcome(exit_reason="data_gap"),
         "marks": marks, "funding_times": []},
    ]
    report = build_lab(cases)
    assert report["eligible_outcomes"] == 1
    bucket = report["buckets"]["funding_contrarian|strict|BTC|1x"]
    assert bucket["n"] == 1
    cell = bucket["grid"][grid_key(Decimal("0.5"), Decimal("0.5"))]
    assert cell["acted"] == 1 and cell["improved"] == 1
    assert cell["mean_diff_R"] > 0
    idle = bucket["grid"][grid_key(Decimal("1.0"), Decimal("1.0"))]
    assert idle["acted"] == 0 and idle["mean_diff_R"] == 0
