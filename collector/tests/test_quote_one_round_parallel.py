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

    def test_usable_serve_throttles_90s_stale_serve_retries_30s(self):
        api._arm_decision_quote_throttle("mint-usable", 1_200)
        _, window = api._curve_decision_quote_last_success["mint-usable"]
        self.assertEqual(window, 90.0)
        api._arm_decision_quote_throttle("mint-stale", 2_400)
        _, window = api._curve_decision_quote_last_success["mint-stale"]
        self.assertEqual(window, 30.0)
        self.assertIsNotNone(
            api._decision_quote_throttle_age("mint-stale", 10**9)
            if False else api._decision_quote_throttle_age(
                "mint-stale",
                api._curve_decision_quote_last_success["mint-stale"][0] + 5))
        self.assertIsNone(api._decision_quote_throttle_age(
            "mint-stale",
            api._curve_decision_quote_last_success["mint-stale"][0] + 31))


class CensusQueueTest(unittest.TestCase):
    def test_not_needed_when_top20_accounted_above_75(self):
        result = holder_samples._enqueue_holder_census(
            None, None, [], "mint", "owner", "1000",
            [{"amount_raw": "800"}])
        self.assertEqual(
            result["status"], "not_needed_top20_accounted_above_75")


class RouterOrganicTierTest(unittest.TestCase):
    def test_organic_tier_before_stickiness(self):
        self.assertIn("organic_buyers_30s >= 3", HOT_ROUTER_SQL)
        self.assertIn("organic_buyers_30s <= 2", HOT_ROUTER_SQL)
        self.assertLess(
            HOT_ROUTER_SQL.index("organic_buyers_30s >= 3"),
            HOT_ROUTER_SQL.index("lease_tier ASC,\n                      -- Proven activity"))


if __name__ == "__main__":
    unittest.main()
