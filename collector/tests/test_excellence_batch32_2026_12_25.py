from __future__ import annotations

import asyncio
import inspect
import unittest
from pathlib import Path

from collector import market_observer, pumpfun_curve_quotes as curve
from collector import pumpswap_quotes

ROOT = Path(__file__).resolve().parents[2]


class SnapshotLaneTests(unittest.TestCase):
    def test_near_gate_lane_bounded_inside_same_batch(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        # Near-gate = fresh unique>=12 awaiting evidence (router
        # near-miss floor); lane capped, rotation keeps the rest.
        self.assertIn("unique_buyers_5m,0)>=12", sql)
        self.assertIn("interval '60 seconds'", sql)
        self.assertEqual(
            market_observer.NEAR_GATE_SNAPSHOT_LANE_MAX, 12)
        self.assertIn("lane_rank<=12", sql)
        self.assertIn("hot_taken", sql)
        self.assertIn("near_taken", sql)
        # Same batch size / due windows: allocation only.
        self.assertIn("LIMIT $2", sql)
        self.assertEqual(market_observer.BATCH_SIZE, 30)
        self.assertEqual(market_observer.TOKEN_REFRESH_SECONDS, 30)


class PrewarmPriorityTests(unittest.TestCase):
    def test_curve_candidate_marks_near_gate_tier(self):
        sql = curve.CURVE_QUOTE_CANDIDATE_SQL
        self.assertIn("AS is_near_gate", sql)
        self.assertIn("candles_1m_count>=29", sql)
        self.assertIn("unique_buyers_5m,0)>=20", sql)

    def test_curve_prewarm_shares_evidence_priority(self):
        source = inspect.getsource(curve._observe_curve_mint_claimed)
        self.assertIn(
            'rpc_priority = "evidence" if (hot or prewarm)',
            source)
        loop = inspect.getsource(curve.quote_loop)
        # Pre-warm bypasses the single non-hot semaphore slot.
        # Batch 40 supersedes the batch-32 scheduling note: the
        # record now uses the hot scheduling class for prewarm
        # (generic 180 s refresh exceeded the 120 s component
        # bound between successes; measured near-gate ages
        # 100-150 s).
        self.assertIn("if is_hot or is_near_gate:", loop)
        self.assertIn("prewarm=is_near_gate and not is_hot", loop)
        quoted = inspect.getsource(curve._observe_quoted)
        self.assertIn("hot=is_hot, prewarm=prewarm", quoted)
        self.assertIn("hot=is_hot or prewarm)", quoted)

    def test_pumpswap_prewarm_shares_evidence_priority(self):
        self.assertIn("AS is_near_gate",
                      pumpswap_quotes.PUMPSWAP_QUOTE_CANDIDATE_SQL)
        source = inspect.getsource(pumpswap_quotes.pumpswap_quote_loop)
        self.assertIn("hot=is_hot or is_near_gate", source)
        # Batch 40: poll scheduling records near-gate attempts
        # with the hot class too (was: the true hot flag only).
        self.assertIn(
            "hot=is_hot or is_near_gate)", source)


class DispatchPrewarmTests(unittest.IsolatedAsyncioTestCase):
    async def test_prewarm_does_not_block_cycle_wait(self):
        started = []
        release = asyncio.Event()

        async def observe(mint, is_hot, is_near_gate=False):
            started.append((mint, is_hot, is_near_gate))
            if is_near_gate:
                await release.wait()

        in_flight = {}
        await asyncio.wait_for(
            curve._dispatch_quote_batch(
                [("hotmint", True, False),
                 ("nearmint", False, True)],
                observe, in_flight, wait_seconds=1.0),
            timeout=2.0)
        self.assertIn(("nearmint", False, True), started)
        self.assertIn("nearmint", in_flight)
        self.assertNotIn("hotmint", in_flight)
        release.set()
        await asyncio.gather(*in_flight.values())


class DecisionQuotePreparationTests(unittest.TestCase):
    def test_coverage_guard_judges_typed_fields_not_labels(self):
        daemon = (ROOT / "engine" / "src" / "bin"
                  / "paper_runtime_daemon.rs").read_text()
        self.assertIn(
            "fn quote_preparation_coverage_fields_missing", daemon)
        self.assertIn(
            "let coverage_blocked =\n        "
            "!rugpull_could_unblock && coverage_fields_missing;",
            daemon)
        # Entry bars unchanged: preparation organic>=2/unique>=20,
        # entry demand organic>=8/unique>=20.
        self.assertIn("organic_buyers_30s.map(|v| v >= 2)", daemon)
        self.assertIn("unique_buyers_5m.map(|v| v >= 20)", daemon)
        self.assertIn("organic_buyers_30s.map(|v| v >= 8)", daemon)


if __name__ == "__main__":
    unittest.main()
