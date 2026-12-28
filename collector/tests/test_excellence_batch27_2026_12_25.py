"""Batch 27: intent fresh quote, shadow quotable, near-gate
pre-warm, honest observed labels, lease progress (25 Dec 2026)."""
from __future__ import annotations

import inspect
import unittest

from collector import worker
from collector.candidate_discovery import HOT_ROUTER_SQL
from collector.execution_assessment import assess_execution
from collector.jupiter_route_quotes import QUOTE_CANDIDATE_SQL
from collector.pumpfun_curve_quotes import CURVE_QUOTE_CANDIDATE_SQL
from collector.pumpswap_quotes import PUMPSWAP_QUOTE_CANDIDATE_SQL

NEAR_GATE = "COALESCE(c.unique_buyers_5m,0)>=20"


class ShadowQuotableTests(unittest.TestCase):
    def test_shadow_excludes_proven_impossible_and_prefers_quotable(self):
        src = inspect.getsource(worker._hot_shadow_candidate)
        self.assertIn("NOT {KNOWN_NONQUOTABLE_EXISTS_SQL}", src)
        self.assertIn("NOT {KNOWN_IRRECOVERABLE_SQL}", src)
        # Quotable/coverage rank ahead of the demand keys.
        self.assertLess(
            src.index("{QUOTABLE_EXISTS_SQL} DESC"),
            src.index("(q.unique_buyers_5m >= 20) DESC"))
        self.assertLess(
            src.index("{COVERAGE_COMPLETE_EXISTS_SQL} DESC"),
            src.index("(q.unique_buyers_5m >= 20) DESC"))


class NearGatePrewarmTests(unittest.TestCase):
    def test_token_risk_near_gate_sub_tier_behind_hot(self):
        sql = worker.TOKEN_RISK_CANDIDATE_SQL
        self.assertIn("THEN 1 ELSE 2 END AS priority", sql)
        self.assertIn("COALESCE(q.unique_buyers_5m,0)>=20", sql)
        # Batch 39: holder/census due extends to the near-gate
        # pre-arm tier (priority<=1); spend is re-proven against
        # near_gate_sql at spend time.
        self.assertIn("r.priority<=1", sql)

    def test_quote_pollers_near_gate_tier(self):
        for sql in (CURVE_QUOTE_CANDIDATE_SQL,
                    PUMPSWAP_QUOTE_CANDIDATE_SQL,
                    QUOTE_CANDIDATE_SQL):
            self.assertIn(NEAR_GATE, sql)
            self.assertIn("candles_1m_count>=29", sql)
        # Curve/PumpSwap near-gate shares the hot due override.
        self.assertIn("near-gate pre-warm", CURVE_QUOTE_CANDIDATE_SQL)
        self.assertIn("near-gate pre-warm", PUMPSWAP_QUOTE_CANDIDATE_SQL)


class LeaseProgressTests(unittest.TestCase):
    def test_stagnant_lease_loses_stickiness_at_four_minutes(self):
        self.assertIn("interval '4 minutes'", HOT_ROUTER_SQL)
        self.assertIn("lease progress", HOT_ROUTER_SQL)

    def test_unique20_orders_after_lease_tier(self):
        self.assertLess(
            HOT_ROUTER_SQL.index("lease_tier ASC"),
            HOT_ROUTER_SQL.index(
                "(CASE WHEN COALESCE(unique_buyers_5m,0) >= 20"))


class ObservedLabelsTests(unittest.TestCase):
    def test_estimated_components_are_partially_verified(self):
        result = assess_execution({
            "route_quote": "observed",
            "network_fees": "estimated",
            "transfer_fee": "observed",
            "sell_depth": "estimated",
            "provider_quorum": "observed",
            "slot_continuity": "observed",
            "jito_tip": {"origin": "policy_zero",
                         "policy_id": "not_routed_in_paper"},
            "rent": "estimated",
        })
        self.assertEqual(result["state"], "partially_verified")
        self.assertFalse(result["entry_allowed"])

    def test_api_producer_labels_estimated_and_rent_treatment(self):
        from collector import api
        src = inspect.getsource(api)
        self.assertIn(
            '"network_fees": "estimated" if _exec.get('
            '"network_fees_complete")', src)
        self.assertIn(
            '"sell_depth": "estimated" if _exec.get('
            '"sell_depth_to_position_ratio")', src)
        self.assertIn(
            '"rent": "estimated" if (_exec.get('
            '"rent_and_ata_cost_lamports") is not None or _exec.get('
            '"rent_and_ata_reserve_lamports")', src)
        self.assertIn("included_in_round_trip_cost_not_credited_recoverable",
                      src)
        self.assertIn("recoverable_cash_deposit_excluded_from_cost", src)


if __name__ == "__main__":
    unittest.main()
