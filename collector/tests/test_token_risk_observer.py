import unittest
from unittest.mock import AsyncMock, patch

from collector.worker import TOKEN_RISK_CANDIDATE_SQL, observe_token_risk_for_mint


class TokenRiskObserverTests(unittest.IsolatedAsyncioTestCase):
    def test_active_strategy_candidates_are_prioritized_for_risk_sampling(self):
        self.assertIn("FROM paper_candidate_queue", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("candidate_state IN ('awaiting_evidence','awaiting_engine_input')", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("awaiting_engine_input' THEN 0 ELSE 1 END AS priority", TOKEN_RISK_CANDIDATE_SQL)
        # Oldest-due-first within state priority: the mint whose authority
        # evidence is oldest (or missing) refreshes first, not the
        # top-scored one, so the whole hot set can be fresh at once.
        self.assertIn(
            "ORDER BY r.priority ASC,a.authority_latest_at ASC NULLS FIRST,r.score DESC",
            TOKEN_RISK_CANDIDATE_SQL,
        )
        self.assertIn("MAX(observed_at) AS authority_latest_at", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("collector_mint_authority_observations", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("collector_holder_sample_observations", TOKEN_RISK_CANDIDATE_SQL)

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
