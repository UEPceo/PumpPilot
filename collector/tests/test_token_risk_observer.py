import unittest
from unittest.mock import AsyncMock, patch

from collector.worker import observe_token_risk_for_mint


class TokenRiskObserverTests(unittest.IsolatedAsyncioTestCase):
    async def test_holder_sample_waits_for_dual_provider_mint_authority(self):
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "partial", "provider_count": 1,
        })) as authority, patch(
            "collector.worker.observe_holder_sample_with_quorum", new=AsyncMock()
        ) as holders:
            result = await observe_token_risk_for_mint(object(), object(), [], "mint")
        authority.assert_awaited_once()
        holders.assert_not_awaited()
        self.assertEqual(result["holder_status"], "blocked_by_authority_quorum")

    async def test_holder_sample_uses_verified_owner_program_and_supply(self):
        pool, session, providers = object(), object(), ["a", "b"]
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "available", "owner_program": "token-program", "supply_raw": "1000",
        })), patch(
            "collector.worker.observe_holder_sample_with_quorum",
            new=AsyncMock(return_value={"status": "available"}),
        ) as holders:
            result = await observe_token_risk_for_mint(pool, session, providers, "mint")
        holders.assert_awaited_once_with(pool, session, providers, "mint", "token-program", "1000")
        self.assertEqual(result["holder_status"], "available")


if __name__ == "__main__":
    unittest.main()
