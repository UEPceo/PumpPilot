import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import preflight


class StagingPreflightTests(unittest.IsolatedAsyncioTestCase):
    async def test_preflight_requires_both_independent_provider_probes_and_database(self):
        providers = [SimpleNamespace(provider_id="a"), SimpleNamespace(provider_id="b")]
        registry = {
            "pump_buy": {"program_id": "Pump111111111111111111111111111111111111"},
            "pump_amm_buy": {"program_id": "AMM111111111111111111111111111111111111"},
        }
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=providers):
                with patch.object(preflight, "load_registry", return_value=registry):
                    with patch.object(preflight, "probe_provider", new=AsyncMock(side_effect=[
                        {"provider_id": "a", "confirmed_slot": 10},
                        {"provider_id": "b", "confirmed_slot": 11},
                    ])) as probe:
                        with patch.object(preflight, "check_database", new=AsyncMock(
                            return_value={"migrations": 36, "registered_providers": 2,
                                          "currently_connected": 2, "latest_paper_account_id": "test-account",
                                          "live_controls": {"mode": "disabled"}}
                        )) as database:
                            with patch.object(preflight, "probe_jupiter_quote", new=AsyncMock(
                                return_value={"status": "connected", "quote_only": True}
                            )):
                                with patch.object(preflight, "turnkey_connection_status", new=AsyncMock(
                                    return_value={"available": False, "status": "not_configured"}
                                )):
                                    result = await preflight.run_preflight()
        self.assertTrue(result["ready_for_observation"])
        self.assertEqual(result["mode"], "read-only-observation")
        self.assertEqual(probe.await_count, 2)
        probe.assert_any_await(providers[0], sorted({
            "Pump111111111111111111111111111111111111",
            "AMM111111111111111111111111111111111111",
        }))
        database.assert_awaited_once_with("postgresql://test", {"a", "b"})
        self.assertIn("No paper orders", " ".join(result["limitations"]))
        self.assertEqual(result["jupiter"]["status"], "connected")
        self.assertEqual(result["turnkey"]["status"], "not_configured")
        self.assertFalse(result["live_execution_ready"])
        self.assertIn("turnkey_wallet_preflight_not_connected", result["live_blockers"])
        self.assertIn("mainnet_broadcast_and_confirmation_reconciliation_missing", result["live_blockers"])

    async def test_preflight_fails_closed_when_one_provider_is_unavailable(self):
        providers = [object(), object()]
        registry = {"pump_buy": {"program_id": "Pump111111111111111111111111111111111111"}}
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=providers):
                with patch.object(preflight, "load_registry", return_value=registry):
                    with patch.object(preflight, "probe_provider", new=AsyncMock(side_effect=[
                        {"provider_id": "a"}, RuntimeError("provider unavailable")
                    ])):
                        with self.assertRaisesRegex(RuntimeError, "provider unavailable"):
                            await preflight.run_preflight()

    async def test_preflight_requires_database_url(self):
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DATABASE_URL"):
                await preflight.run_preflight()

    async def test_preflight_rejects_empty_decoder_registry(self):
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=[SimpleNamespace(provider_id="a"), SimpleNamespace(provider_id="b")]):
                with patch.object(preflight, "load_registry", return_value={}):
                    with self.assertRaisesRegex(RuntimeError, "no program IDs"):
                        await preflight.run_preflight()


if __name__ == "__main__":
    unittest.main()
