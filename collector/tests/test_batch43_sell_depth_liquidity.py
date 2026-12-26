"""Batch 43 (2026-12-26): sell-depth / liquidity-60s family in hot/near-gate.

Measured in production (6 h of hot_evidence_gaps, a33ad91):
near-gate envelopes (unique_buyers_5m>=20, n=156) had the family
complete in 87% -- liquidity_quote missing 0, liquidity_60s/drawdown
missing 4 (2.6%, snapshot-history phase holes at the generic 30 s
refresh), sell_depth missing 17 (11%), ALL of them one hot PumpSwap
mint whose quote tuple went stale: successes landed in pairs ~60 s
apart, then droughts of 300-550 s while attempts failed with
fee_account_provider_state_conflict (pool/candidate_vault bytes
differing at slots 6-55 apart after the cap-2 aligned re-reads) and
rpc slot-deadline expiries, and the hot retry exponent (15/30/60 s)
plus 10-45 s failed fetches spaced attempts past the 120 s bound.
The no-demand population's missing depth is physical (dead curves
with real_quote_reserves=0 have no sell payout at all) and stays
fail-closed; nothing here changes a threshold, the quorum bars or
the 45-90 s liquidity lookback definition.
"""
import unittest

from collector import market_observer
from collector.pump_fee_evidence import is_transient_slot_timing_result
from collector.pumpswap_quotes import _pumpswap_quote_retry_delay


class TransientSlotTimingClassTests(unittest.TestCase):
    def test_conflict_gap_and_deadline_tokens_are_transient(self):
        for result in (
            "fee_account_provider_state_conflict_candidate_vault",
            "fee_account_provider_state_conflict_pool",
            "rpc_account_batch_provider_slot_gap",
            "fee_account_provider_slot_gap",
            "rpc_multiple_accounts_slot_deadline_expired",
        ):
            self.assertTrue(is_transient_slot_timing_result(result), result)

    def test_illness_and_success_are_not_transient(self):
        for result in ("ok", "rpc_http_429", "rpc_transport_failed",
                       "rpc_timeout", "quote_size_invalid", None, 42):
            self.assertFalse(is_transient_slot_timing_result(result), result)


class PumpSwapHotRetryTests(unittest.TestCase):
    def test_transient_class_retries_flat_at_base_for_hot(self):
        for failures in (1, 2, 3, 5, 8):
            self.assertEqual(
                _pumpswap_quote_retry_delay(
                    "fee_account_provider_state_conflict_candidate_vault",
                    failures, hot=True),
                15)

    def test_other_hot_failures_keep_bounded_exponent(self):
        delays = [
            _pumpswap_quote_retry_delay("some_other_error", failures, hot=True)
            for failures in (1, 2, 3, 5)
        ]
        self.assertEqual(delays, [15, 30, 60, 60])

    def test_generic_schedule_unchanged_for_transient_class(self):
        # Non-hot mints keep the generic 120-900 s schedule even for
        # the transient class: the flat retry is a hot/near-gate
        # continuity measure, not a global pacing change.
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict_candidate_vault",
                1, hot=False),
            120)
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict_candidate_vault",
                3, hot=False),
            480)


class NearGateSnapshotLaneTests(unittest.TestCase):
    def test_refresh_constant_and_lane_cap(self):
        self.assertEqual(market_observer.NEAR_GATE_SNAPSHOT_REFRESH_SECONDS, 15)
        self.assertEqual(market_observer.NEAR_GATE_SNAPSHOT_LANE_MAX, 12)
        # Generic refresh untouched: rotation mints keep 30 s.
        self.assertEqual(market_observer.TOKEN_REFRESH_SECONDS, 30)

    def test_claim_sql_dues_near_gate_at_its_own_refresh(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        self.assertIn("WHEN c.near_gate", sql)
        self.assertIn("THEN ($4::int * interval '1 second')", sql)

    def test_claim_sql_near_gate_has_activity_arm(self):
        # The buys_m5>=120 arm from the shared near-gate definition:
        # snapshot-proven activity counts even when the queue unique
        # count (slow rotation) is stale.
        sql = market_observer.CLAIM_TOKENS_SQL
        self.assertIn("COALESCE(q.unique_buyers_5m,0)>=12", sql)
        self.assertIn("ms.buys_m5", sql)
        self.assertIn(">=120", sql)


if __name__ == "__main__":
    unittest.main()
