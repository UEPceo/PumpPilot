# Batch 24: uncapped fresh hot deadline (burst reachable),
# alternating signature page inside the 4/min/provider cap, and
# mint-authority background deadline inside the token-risk
# per-mint timeout. Gates 8/20 and quotas unchanged.
import inspect
import unittest

from collector import mint_authorities, rpc_rate_limit, worker


class HotDeadlineUncappedTests(unittest.TestCase):
    def test_eighth_grant_inside_deadline(self):
        # 1.5 s pacing: grants at 0,1.5,...,10.5 (8th),12,13.5.
        # A fresh buy admitted at age<6 s must still be waiting
        # (not deadline-dropped) when its grant lands.
        deadline = worker.hot_decode_deadline_seconds
        for position in range(10):
            grant_at = position * 1.5 + 1.5  # + page/interleave slack
            age = 5.0
            self.assertTrue(worker.hot_deficit_admits(age, position)
                            or position >= 8)
            self.assertGreater(deadline(age, True), grant_at)

    def test_deadline_is_block_time_plus_26(self):
        deadline = worker.hot_decode_deadline_seconds
        for age in (0.0, 3.0, 10.0, 20.0):
            self.assertEqual(age + deadline(age, True), 26.0)
        self.assertEqual(deadline(60.0, True), 20.0)   # backfill
        self.assertEqual(deadline(0.0, False), 10.0)   # non-deficit

    def test_gates_and_caps_unchanged(self):
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)
        self.assertEqual(rpc_rate_limit.HOT_ACTIVITY_CAP_PER_MINUTE, 30)


class AlternatingSignaturePageTests(unittest.TestCase):
    def test_one_page_per_cycle_alternating_with_peer_fallback(self):
        source = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("_HOT_SIGNATURE_PAGE_TURN", source)
        self.assertIn("primary = providers[turn % len(providers)]", source)
        self.assertIn("if not isinstance(page, list)", source)
        # No parallel both-provider page fetch remains.
        self.assertNotIn(
            "asyncio.gather(\n        *(_hot_signature_page", source)


class MintAuthorityDeadlineTests(unittest.TestCase):
    def test_background_deadline_inside_token_risk_timeout(self):
        source = inspect.getsource(mint_authorities.fetch_mint_account)
        self.assertIn('20.0 if priority == "evidence" else 30.0', source)
        self.assertLess(30.0, worker.TOKEN_RISK_MINT_TIMEOUT_SECONDS)


if __name__ == "__main__":
    unittest.main()
