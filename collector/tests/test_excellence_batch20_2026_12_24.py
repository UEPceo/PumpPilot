"""Batch 20 (2026-12-24): hot completeness coincidence (CI rerun).

Production diagnosis: 100% of hot evidence lines lacked 5
components at once; OHLCV failed on mixed provider provenance
(238/314), snapshot stale was the #1 funnel blocker, token-control
cannot_unblock blocked 96% of hot cycles before organic, and the
free budgets were spent blind to gate proximity. Every change
reorders or substitutes inside existing ceilings; organic 8 /
unique 20 and all safety gates are unchanged.
"""
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASE = datetime(2026, 12, 24, tzinfo=timezone.utc)


def _candles(providers):
    return [{
        "candle_opened_at": BASE + timedelta(minutes=i),
        "provider": provider,
    } for i, provider in enumerate(providers)]


class MonoProviderSuffixTests(unittest.TestCase):
    def test_mixed_prefix_trims_to_complete_suffix(self):
        from collector.api import _mono_provider_candle_suffix
        rows = _candles(["old"] * 10 + ["gecko"] * 40)
        suffix = _mono_provider_candle_suffix(rows)
        self.assertEqual(len(suffix), 40)
        self.assertTrue(all(r["provider"] == "gecko" for r in suffix))

    def test_short_suffix_changes_nothing(self):
        from collector.api import _mono_provider_candle_suffix
        rows = _candles(["old"] * 30 + ["gecko"] * 20)
        self.assertEqual(len(_mono_provider_candle_suffix(rows)), 50)

    def test_gap_suffix_still_applies(self):
        from collector.api import _mono_provider_candle_suffix
        rows = _candles(["gecko"] * 50)
        rows[5]["candle_opened_at"] += timedelta(minutes=3)
        suffix = _mono_provider_candle_suffix(rows)
        self.assertLess(len(suffix), 50)
        self.assertGreaterEqual(len(suffix), 35)

    def test_gap_suffix_below_gate_changes_nothing(self):
        from collector.api import _mono_provider_candle_suffix
        rows = _candles(["gecko"] * 40)
        del rows[20]
        self.assertEqual(len(_mono_provider_candle_suffix(rows)), 39)

    def test_missing_provider_never_trims(self):
        from collector.api import _mono_provider_candle_suffix
        rows = _candles([None] * 50)
        self.assertEqual(len(_mono_provider_candle_suffix(rows)), 50)


class SnapshotFreshnessTests(unittest.TestCase):
    def test_market_final_reread_and_sol_mask_bound(self):
        source = (ROOT / "collector" / "api.py").read_text()
        self.assertIn('"market_final"', source)
        self.assertIn("interval '2 seconds'", source)
        # Final re-read happens before evidence computation so the
        # rugpull liquidity fields judge the delivered snapshot.
        self.assertLess(source.index('"market_final"'),
                        source.index("evidence_fields = compute_strategy_evidence"))


class GeckoProximityTests(unittest.TestCase):
    def test_hot_due_floor_120(self):
        from collector.gecko_ohlcv import POLL_INTERVAL_SECONDS
        self.assertEqual(POLL_INTERVAL_SECONDS, 120)

    def test_claim_near_gate_class_and_refresh_first(self):
        from collector.gecko_ohlcv import CLAIM_NEXT_PAIR_SQL
        self.assertIn("q.candles_1m_count>=29", CLAIM_NEXT_PAIR_SQL)
        self.assertIn("COALESCE(q.unique_buyers_5m,0)>=20",
                      CLAIM_NEXT_PAIR_SQL)
        self.assertIn("c.priority = 1 AND c.tier_rank <= 4",
                      CLAIM_NEXT_PAIR_SQL)

    def test_sticky_fallback_to_polled_pair(self):
        from collector.gecko_ohlcv import sticky_best_pair_sql
        sql = sticky_best_pair_sql("$1")
        self.assertIn("fallback AS", sql)
        self.assertIn("candle_count>0", sql)
        self.assertIn("COALESCE(", sql)


class ProximityOrderingTests(unittest.TestCase):
    def test_slot_coverage_near_gate_priority(self):
        from collector.slot_coverage import RPC_SELECTION_SQL
        self.assertIn("COALESCE(c.unique_buyers_5m,0) >= 20",
                      RPC_SELECTION_SQL)

    def test_launch_repair_unique_jump(self):
        from collector.worker import LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("fresh_unique_ge20", LAUNCH_REPAIR_CANDIDATE_SQL)
        self.assertIn("OR fresh_unique_ge20",
                      LAUNCH_REPAIR_CANDIDATE_SQL)

    def test_census_deterministic_suppression(self):
        from collector.worker import TOKEN_RISK_CANDIDATE_SQL
        self.assertIn("census_account_cap_exceeded",
                      TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("census_deterministic_fresh_count,0)=0",
                      TOKEN_RISK_CANDIDATE_SQL)

    def test_token_risk_stagger_second_hot(self):
        source = (ROOT / "collector" / "worker.py").read_text()
        self.assertIn("delay = 20.0 if hot and hot_seen >= 1", source)


class HolderRetryTests(unittest.TestCase):
    def test_retry_wait_predicts_condemned_retry(self):
        import collector.holder_samples as module
        module._HOLDER_LARGEST_LAST_AT["batch20-provider"] = \
            time.monotonic()
        try:
            wait = module.holder_retry_wait_seconds("batch20-provider")
            self.assertGreater(wait, 10.0)
            self.assertLessEqual(wait, 20.0)
        finally:
            module._HOLDER_LARGEST_LAST_AT.pop("batch20-provider", None)
        self.assertEqual(
            module.holder_retry_wait_seconds("batch20-unknown"), 0.0)

    def test_census_deadline_90(self):
        from collector.holder_samples import CENSUS_TOTAL_DEADLINE_SECONDS
        self.assertEqual(CENSUS_TOTAL_DEADLINE_SECONDS, 90.0)


class DaemonSubstitutionTests(unittest.TestCase):
    def test_substitution_decoupled_from_could_unblock(self):
        source = (ROOT / "engine" / "src" / "bin"
                  / "paper_runtime_daemon.rs").read_text()
        self.assertIn("organic_buyers_30s.map(|v| v >= 3)", source)
        self.assertIn("mint_authority={:?}", source)
        self.assertIn("funding_cluster={:?}", source)


if __name__ == "__main__":
    unittest.main()
