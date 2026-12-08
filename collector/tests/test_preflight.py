import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import preflight


class StagingPreflightTests(unittest.IsolatedAsyncioTestCase):
    def providers(self):
        return [SimpleNamespace(provider_id=name) for name in ("a", "b", "c")]

    def registry(self):
        return {
            "pump_buy": {"program_id": "Pump111111111111111111111111111111111111"},
            "pump_amm_buy": {"program_id": "AMM111111111111111111111111111111111111"},
        }

    async def test_preflight_accepts_any_two_healthy_provider_probes(self):
        providers = self.providers()
        registry = self.registry()
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=providers):
                with patch.object(preflight, "load_registry", return_value=registry):
                    with patch.object(preflight, "probe_provider", new=AsyncMock(side_effect=[
                        {"provider_id": "a", "status": "healthy", "confirmed_slot": 10},
                        {"provider_id": "b", "status": "healthy", "confirmed_slot": 11},
                        RuntimeError("provider c unavailable"),
                    ])) as probe:
                        with patch.object(preflight, "check_database", new=AsyncMock(
                            return_value={"ready": True, "migrations": 9, "registered_providers": 3,
                                          "currently_connected": 2}
                        )) as database:
                            result = await preflight.run_preflight()
        self.assertTrue(result["ready_for_observation"])
        self.assertEqual(result["provider_quorum"]["transport_healthy"], 2)
        self.assertFalse(result["provider_quorum"]["event_quorum_verified"])
        self.assertEqual(probe.await_count, 3)
        database.assert_awaited_once_with("postgresql://test", {"a", "b", "c"})
        self.assertIn("No paper orders", " ".join(result["limitations"]))

    async def test_preflight_fails_closed_with_only_one_healthy_provider(self):
        providers = self.providers()
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=providers):
                with patch.object(preflight, "load_registry", return_value=self.registry()):
                    with patch.object(preflight, "probe_provider", new=AsyncMock(side_effect=[
                        {"provider_id": "a", "status": "healthy"},
                        RuntimeError("provider b unavailable"),
                        RuntimeError("provider c unavailable"),
                    ])):
                        with patch.object(preflight, "check_database", new=AsyncMock(
                            return_value={"ready": True}
                        )):
                            result = await preflight.run_preflight()
        self.assertFalse(result["ready_for_observation"])
        self.assertEqual(result["provider_quorum"]["transport_healthy"], 1)

    async def test_preflight_requires_database_url(self):
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DATABASE_URL"):
                await preflight.run_preflight()

    async def test_preflight_rejects_empty_decoder_registry(self):
        with patch.dict("os.environ", {"DATABASE_URL": "postgresql://test"}, clear=True):
            with patch.object(preflight, "load_providers", return_value=self.providers()):
                with patch.object(preflight, "load_registry", return_value={}):
                    with self.assertRaisesRegex(RuntimeError, "no program IDs"):
                        await preflight.run_preflight()


if __name__ == "__main__":
    unittest.main()
