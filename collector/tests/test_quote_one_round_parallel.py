"""One-round quote + parallelism regressions (2026-12-19)."""
import asyncio
import base64
import unittest
from unittest.mock import AsyncMock, patch

from collector import api, holder_samples
from collector.candidate_discovery import HOT_ROUTER_SQL
from collector.pump_fee_evidence import fetch_dual_rpc_account_batch
from collector.pumpswap_quotes import pumpswap_candidate_vaults


class CandidateVaultsTest(unittest.TestCase):
    def test_base_vault_ata_matches_production_identity(self):
        # Verified against collector_venue_vault_observations rows.
        candidates = pumpswap_candidate_vaults(
            "Cz3LEhsv5enHmwomeZG5JUcvNU7rRK52oXkkrm3Tpump",
            "3d23L2hZvkBuXvehp96Zp49GQsjqZaWdJGDEKiykoesa")
        self.assertEqual(
            candidates["base_token2022"],
            "D66mNYaQcTgUfrmPtL1wrgig9oHWrpfKwWY9EvKCQZ3y")
        self.assertNotEqual(candidates["base_spl"],
                            candidates["base_token2022"])


class _FakeResponse:
    def __init__(self, payload):
        self.status = 200
        self._payload = payload
        self.headers = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        return self._payload


class _FakeSession:
    """getMultipleAccounts where candidate B does not exist."""

    def __init__(self):
        self.calls = []

    def post(self, url, headers=None, json=None):
        self.calls.append((url, json))
        addresses = json["params"][0]
        values = []
        for address in addresses:
            if address == "candidate-missing":
                values.append(None)
            else:
                values.append({
                    "owner": "owner-" + address,
                    "data": [base64.b64encode(b"x" * 8).decode(), "base64"],
                })
        return _FakeResponse({
            "jsonrpc": "2.0", "id": 1,
            "result": {"context": {"slot": 100}, "value": values}})


class AllowMissingBatchTest(unittest.TestCase):
    def test_agreed_missing_candidate_in_one_round(self):
        session = _FakeSession()
        with patch("collector.pump_fee_evidence.wait_for_rpc_url",
                   new=AsyncMock(return_value=None)):
            pairs = asyncio.run(fetch_dual_rpc_account_batch(
                session,
                addresses=["pool", "candidate-missing", "vault"],
                rpc_a="https://a.example", rpc_b="https://b.example",
                max_slot_gap=32,
                allow_missing=frozenset({"candidate-missing"})))
        self.assertEqual(pairs["candidate-missing"], (None, None))
        self.assertIsNotNone(pairs["pool"][0])
        # One grant per provider for the whole batch.
        self.assertEqual(len(session.calls), 2)

    def test_missing_not_allowed_still_fails_closed(self):
        session = _FakeSession()
        with patch("collector.pump_fee_evidence.wait_for_rpc_url",
                   new=AsyncMock(return_value=None)):
            with self.assertRaises(Exception):
                asyncio.run(fetch_dual_rpc_account_batch(
                    session,
                    addresses=["pool", "candidate-missing"],
                    rpc_a="https://a.example",
                    rpc_b="https://b.example", max_slot_gap=32))


class DecisionThrottleTest(unittest.TestCase):
    def tearDown(self):
        api._curve_decision_quote_last_success.clear()

    def test_usable_serve_throttles_45s_stale_serve_retries_5s(self):
        api._arm_decision_quote_throttle("mint-usable", 1_200)
        _, window = api._curve_decision_quote_last_success["mint-usable"]
        self.assertEqual(window, 45.0)
        api._arm_decision_quote_throttle("mint-stale", 2_400)
        _, window = api._curve_decision_quote_last_success["mint-stale"]
        self.assertEqual(window, 5.0)
        self.assertIsNotNone(
            api._decision_quote_throttle_age("mint-stale", 10**9)
            if False else api._decision_quote_throttle_age(
                "mint-stale",
                api._curve_decision_quote_last_success["mint-stale"][0] + 2))
        self.assertIsNone(api._decision_quote_throttle_age(
            "mint-stale",
            api._curve_decision_quote_last_success["mint-stale"][0] + 6))


class CensusQueueTest(unittest.TestCase):
    def test_not_needed_when_top20_accounted_above_75(self):
        result = holder_samples._enqueue_holder_census(
            None, None, [], "mint", "owner", "1000",
            [{"amount_raw": "800"}])
        self.assertEqual(
            result["status"], "not_needed_top20_accounted_above_75")


class RouterOrganicTierTest(unittest.TestCase):
    def test_organic_tier_before_stickiness(self):
        self.assertIn("organic_buyers_30s >= 8", HOT_ROUTER_SQL)
        self.assertIn("organic_buyers_30s >= 3", HOT_ROUTER_SQL)
        self.assertIn("organic_buyers_30s <= 2", HOT_ROUTER_SQL)
        self.assertIn("buys_m5 >= 120", HOT_ROUTER_SQL)
        self.assertIn("collector_event_balance_deltas", HOT_ROUTER_SQL)
        self.assertIn("direction_consistent=TRUE", HOT_ROUTER_SQL)
        self.assertLess(
            HOT_ROUTER_SQL.index("organic_buyers_30s >= 8"),
            HOT_ROUTER_SQL.index("reachability_tier ASC"))


class HotActivityConcentrationTest(unittest.TestCase):
    def test_primary_mint_continuous_within_ceiling(self):
        from collector import worker
        from collector.rpc_rate_limit import HOT_ACTIVITY_CAP_PER_MINUTE
        self.assertEqual(worker.HOT_ACTIVITY_POLL_SECONDS, 15)
        self.assertEqual(worker.HOT_ACTIVITY_SIGNATURES_PER_CYCLE, 10)
        self.assertEqual(HOT_ACTIVITY_CAP_PER_MINUTE, 30)
        # Batch 23 burst offers 10/cycle; the rolling cap, not the
        # offered rate, bounds grants per minute.
        self.assertGreater(
            worker.HOT_ACTIVITY_SIGNATURES_PER_CYCLE * 60
            // worker.HOT_ACTIVITY_POLL_SECONDS,
            HOT_ACTIVITY_CAP_PER_MINUTE)
        # Still inside the unchanged 40/min/provider ceiling with
        # >=10 grants/min left for evidence/background.
        self.assertLessEqual(HOT_ACTIVITY_CAP_PER_MINUTE, 30)


if __name__ == "__main__":
    unittest.main()


class KnownVenueFastPathTest(unittest.TestCase):
    def _run_observe(self, *, known, helper_side_effect=None):
        from collector import pumpfun_curve_quotes as curve
        from collector import pumpswap_quotes
        mint = "So11111111111111111111111111111111111111112"
        with patch.dict("os.environ", {
                "SOLANA_PROVIDER_A_HTTP": "https://a.example",
                "SOLANA_PROVIDER_B_HTTP": "https://b.example"}), \
             patch.object(curve, "_known_pumpswap_venue",
                          new=AsyncMock(return_value=known)), \
             patch.object(curve, "_observe_pumpswap_mint",
                          new=AsyncMock(
                              side_effect=helper_side_effect,
                              return_value="ok")) as helper, \
             patch.object(curve, "_fetch_merged_curve_batch",
                          new=AsyncMock(side_effect=RuntimeError(
                              "curve_batch_must_not_run"))) as batch, \
             patch.object(curve, "claim_quote_fetch",
                          new=AsyncMock(return_value="claim-token")), \
             patch.object(curve, "release_quote_claim",
                          new=AsyncMock(return_value=True)), \
             patch.object(pumpswap_quotes,
                          "record_pumpswap_quote_poll_result",
                          new=AsyncMock(return_value=None)):
            outcome = asyncio.run(curve.observe_curve_mint(
                object(), object(), mint, hot=True))
        return outcome, helper, batch

    def test_known_pumpswap_skips_curve_batch(self):
        outcome, helper, batch = self._run_observe(known=True)
        self.assertEqual(outcome, "ok")
        helper.assert_awaited_once()
        batch.assert_not_awaited()

    def test_unknown_venue_keeps_curve_discovery_path(self):
        outcome, helper, batch = self._run_observe(known=False)
        self.assertEqual(outcome, "curve_batch_must_not_run")
        helper.assert_not_awaited()
        batch.assert_awaited_once()

    def test_fast_path_failure_never_falls_back_to_curve(self):
        outcome, helper, batch = self._run_observe(
            known=True,
            helper_side_effect=RuntimeError("pumpswap_snapshot_failed"))
        self.assertEqual(outcome, "pumpswap_snapshot_failed")
        helper.assert_awaited_once()
        batch.assert_not_awaited()


class PriorityBeforeSnapshotSchedulerTest(unittest.TestCase):
    def test_priority_fee_evidence_before_snapshot_but_aged_first(self):
        import time as time_module
        from collector.rpc_rate_limit import (
            ProviderRateState, _SlotWaiter, _choose_waiter)
        loop = asyncio.new_event_loop()
        try:
            now = time_module.monotonic()
            state = ProviderRateState(asyncio.Lock())
            state.other_grants_since_evidence = 2
            snapshot = _SlotWaiter(
                "evidence", "pump_fee_evidence", now - 1,
                loop.create_future())
            priority = _SlotWaiter(
                "evidence", "priority_fee", now,
                loop.create_future())
            state.waiters.extend([snapshot, priority])
            self.assertIs(_choose_waiter(state, now), priority)
            snapshot.requested_at = now - 7
            self.assertIs(_choose_waiter(state, now), snapshot)
            snapshot.future.cancel()
            priority.future.cancel()
        finally:
            loop.close()


class DiscoveryPreselectionTest(unittest.TestCase):
    def test_aggregates_only_for_selected_universe(self):
        from pathlib import Path
        source = (Path(__file__).resolve().parents[1]
                  / "candidate_discovery.py").read_text()
        discovery = source[source.index("selected AS MATERIALIZED"):]
        self.assertLess(discovery.index("selected AS MATERIALIZED"),
                        discovery.index("flow AS ("))
        self.assertEqual(source.count("FROM selected r"), 6)
        # Router lateral only over probed subset (lote 4 cost bound).
        self.assertIn("probed AS MATERIALIZED", source)


class PumpSwapStageTimingsTest(unittest.TestCase):
    def test_snapshot_and_priority_wait_timings_recorded(self):
        from types import SimpleNamespace
        from collector import pumpswap_quotes as pumpswap
        snapshot = SimpleNamespace(
            pool_address="pool",
            pool=SimpleNamespace(base_vault="base", quote_vault="quote"),
            provider_a_slot=100, provider_b_slot=100)
        timings = {}
        with patch.object(
                pumpswap, "fetch_pumpswap_snapshot",
                new=AsyncMock(return_value=snapshot)), \
             patch.object(
                pumpswap, "fetch_dual_rpc_priority_fee_quote",
                new=AsyncMock(return_value={
                    "latest_common_slot": 100,
                    "priority_fee_lamports": 1})):
            result, priority, error = asyncio.run(
                pumpswap.fetch_pumpswap_snapshot_and_priority(
                    object(), mint="mint", rpc_a="https://a.example",
                    rpc_b="https://b.example", hot=False,
                    timings=timings))
        self.assertIs(result, snapshot)
        self.assertIsNotNone(priority)
        self.assertIsNone(error)
        self.assertIn("snapshot", timings)
        self.assertIn("priority_wait", timings)


class AuditFixes20261219Test(unittest.TestCase):
    """Regressions from the late code audit of 01a4eec8."""

    def test_hot_cap_and_ratio_are_hard_bounds_under_contention(self):
        import time as time_module
        from collector.rpc_rate_limit import (
            ProviderRateState, _SlotWaiter, _choose_waiter)
        loop = asyncio.new_event_loop()
        try:
            now = time_module.monotonic()
            for setup in ("cap", "ratio"):
                state = ProviderRateState(asyncio.Lock())
                hot = _SlotWaiter("decode", "hot_activity_decode",
                                  now, loop.create_future())
                evidence = _SlotWaiter("evidence", "mint_authorities",
                                       now, loop.create_future())
                state.waiters.extend([hot, evidence])
                state.other_grants_since_evidence = 2
                if setup == "cap":
                    state.hot_decode_grant_history.extend([now - 1] * 30)
                else:
                    state.hot_grants_since_other = 6
                self.assertIs(_choose_waiter(state, now), evidence, setup)
                hot.future.cancel(); evidence.future.cancel()
            # Interleave 6:1 (2026-12-19): below 6 hot grants since
            # the last other grant, hot still wins over non-aged
            # evidence; the rolling 30/min cap above still binds.
            from collector.rpc_rate_limit import (
                HOT_ACTIVITY_CAP_PER_MINUTE,
                HOT_ACTIVITY_GRANTS_PER_OTHER)
            self.assertEqual(HOT_ACTIVITY_GRANTS_PER_OTHER, 6)
            self.assertEqual(HOT_ACTIVITY_CAP_PER_MINUTE, 30)
            state = ProviderRateState(asyncio.Lock())
            hot = _SlotWaiter("decode", "hot_activity_decode",
                              now, loop.create_future())
            evidence = _SlotWaiter("evidence", "mint_authorities",
                                   now, loop.create_future())
            state.waiters.extend([hot, evidence])
            state.other_grants_since_evidence = 2
            state.hot_grants_since_other = 5
            self.assertIs(_choose_waiter(state, now), hot)
            hot.future.cancel(); evidence.future.cancel()
            # Aged evidence still jumps first, even at 0 hot grants.
            state = ProviderRateState(asyncio.Lock())
            hot = _SlotWaiter("decode", "hot_activity_decode",
                              now, loop.create_future())
            aged = _SlotWaiter("evidence", "mint_authorities",
                               now - 10, loop.create_future())
            state.waiters.extend([hot, aged])
            self.assertIs(_choose_waiter(state, now), aged)
            hot.future.cancel(); aged.future.cancel()
            # Signature page does not consume the decode cap.
            state = ProviderRateState(asyncio.Lock())
            sig = _SlotWaiter("decode", "hot_activity_signatures",
                              now, loop.create_future())
            hot = _SlotWaiter("decode", "hot_activity_decode",
                              now, loop.create_future())
            state.waiters.extend([sig, hot])
            state.hot_decode_grant_history.extend([now - 1] * 30)
            self.assertIs(_choose_waiter(state, now), sig)
            sig.future.cancel(); hot.future.cancel()
        finally:
            loop.close()

    def test_router_organic_never_jumps_tier4_and_slot_aligned(self):
        self.assertIn("AND reachability_tier < 4",
                      HOT_ROUTER_SQL)
        self.assertIn("AND s.slot=e.slot", HOT_ROUTER_SQL)

    def test_decision_tuple_and_size_contracts(self):
        from pathlib import Path
        source = (Path(__file__).resolve().parents[1]
                  / "api.py").read_text()
        self.assertIn("_decision_tuple_complete", source)
        self.assertIn("quote_size_lamports=$2", source)
        self.assertIn("quote_input_raw=$2", source)
        self.assertFalse(api._decision_tuple_complete(
            {"buy_price_impact_pct": None,
             "round_trip_cost_fraction": 0.1,
             "sell_depth_to_position_ratio": 3.0}))
        self.assertTrue(api._decision_tuple_complete(
            {"buy_price_impact_pct": 1.0,
             "round_trip_cost_fraction": 0.1,
             "sell_depth_to_position_ratio": 3.0}))

    def test_hot_activity_worker_guards(self):
        from pathlib import Path
        source = (Path(__file__).resolve().parents[1]
                  / "worker.py").read_text()
        self.assertIn("ACTIVITY_BUYS_M5_SQL", source)
        self.assertIn('"limit": 200', source)
        self.assertIn("not isinstance(block_time, (int, float))", source)
        self.assertIn("failed_transaction','decode_error'", source)
        self.assertIn("Batch 23 burst", source)
        self.assertIn("hot_focus_index", source)

    def test_graph_uses_indexed_branches(self):
        from pathlib import Path
        source = (Path(__file__).resolve().parents[1]
                  / "candidate_discovery.py").read_text()
        self.assertIn("g.from_entity_id=r2.mint", source)
        self.assertIn("g.to_entity_id=r2.mint", source)
        self.assertNotIn(
            "ON g.from_entity_id=r.mint OR g.to_entity_id=r.mint", source)
