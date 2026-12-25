"""Batch 28: coverage claim priority, flow buy symmetry, intent
supersede only on non-Enter, demand throttle bypass (25 Dec 2026).

Measured batch27: 11 shadow snapshots over both demand bars and
quote_validated=24, but 0/30 -- the only mint over the bars had
6 coverage rows starved behind mint-ASC claim order, 18 evidence
persist failures in the richest cycles, and 309 decision-quote
attempts that could never unblock incomplete coverage fields.
"""
from __future__ import annotations

import inspect
import unittest

from collector import api, localnet_paper_worker, worker
from collector.onchain_flows import (
    MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY,
    classify_capital_flow_event,
)

SOL = "So11111111111111111111111111111111111111112"


def _native_missing_quote(token_delta):
    return {
        "balance_status": "quote_delta_missing",
        "direction_consistent": True,
        "quote_direction_consistent": None,
        "quote_mint": None,
        "quote_delta_raw": None,
        "token_delta_raw": token_delta,
        "details": {
            "quote_candidates_with_nonzero_delta": 0,
            "native_sol_is_not_quote": True,
        },
    }


_UNSET_QUOTE = {"quote_mint": None, "quote_amount_raw": None, "source": None}


class CoverageClaimPriorityTests(unittest.TestCase):
    def test_near_gate_and_starved_attempt_rank_before_mint(self):
        sql = worker.COVERAGE_PAIR_CLAIM_SQL
        self.assertIn("near_gate_tier", sql)
        self.assertIn("COALESCE(q.unique_buyers_5m,0)>=20", sql)
        self.assertIn("unique_buyers_as_of >= now()-interval '60 seconds'", sql)
        order = sql[sql.rindex("ORDER BY best.near_gate_tier"):]
        self.assertLess(order.index("near_gate_tier"),
                        order.index("best.pair_mint ASC"))
        self.assertLess(
            order.index("last_decode_attempt_at ASC NULLS FIRST"),
            order.index("best.pair_mint ASC"))


class FlowBuySymmetryTests(unittest.TestCase):
    def test_native_sol_curve_buy_excluded_by_construction(self):
        result = classify_capital_flow_event(
            "bought", _native_missing_quote(1_000), 1, dict(_UNSET_QUOTE))
        self.assertEqual(result["attribution_status"], "missing_quote")
        self.assertTrue(result["details"]["coverage_denominator_excluded"])
        self.assertEqual(result["details"]["missing_quote_kind"],
                         MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY)

    def test_buy_wrong_direction_still_blocks(self):
        result = classify_capital_flow_event(
            "bought", _native_missing_quote(-1_000), 1, dict(_UNSET_QUOTE))
        self.assertFalse(result["details"]["coverage_denominator_excluded"])

    def test_pumpswap_non_v2_exact_quote_source_accepted(self):
        result = classify_capital_flow_event(
            "bought", None, 1, {
                "quote_mint": SOL,
                "quote_amount_raw": 30_000_000,
                "quote_decimals": 9,
                "source": "pumpswap_idl_buy_exact_quote_in",
            })
        self.assertEqual(result["attribution_status"],
                         "single_swap_instruction_quote_exact")


class IntentSupersedeTests(unittest.TestCase):
    def test_only_non_enter_supersedes(self):
        for fn in (localnet_paper_worker._expire_stale,
                   localnet_paper_worker._claim_one):
            src = inspect.getsource(fn)
            self.assertIn(
                "newer.action NOT IN ('EnterPaper','EnterPaperResearch')",
                src)
        src = inspect.getsource(api.internal_paper_localnet_candidate_intent)
        self.assertNotIn('latest["observation_id"] != observation_id', src)


class DemandThrottleTests(unittest.TestCase):
    def test_demand_confirmed_bypasses_preparation_throttle(self):
        src = inspect.getsource(api.internal_paper_curve_round_trip_quote)
        self.assertIn('request.query.get("demand") == "1"', src)
        self.assertIn("if throttle_age is not None and not demand_confirmed:",
                      src)


if __name__ == "__main__":
    unittest.main()

# CI rerun probe: postgres integration flake check.
