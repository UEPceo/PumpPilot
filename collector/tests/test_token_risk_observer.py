import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.worker import (
    TOKEN_RISK_CANDIDATE_SQL, observe_token_risk_for_mint,
    token_risk_sleep_seconds,
)


class TokenRiskObserverTests(unittest.IsolatedAsyncioTestCase):
    def test_active_strategy_candidates_are_prioritized_for_risk_sampling(self):
        self.assertIn("FROM paper_candidate_queue", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("candidate_state IN ('awaiting_evidence','awaiting_engine_input')", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("awaiting_engine_input' THEN 0", TOKEN_RISK_CANDIDATE_SQL)
        # Batch 27 near-gate sub-tier behind hot, ahead of awaiting.
        self.assertIn("THEN 1 ELSE 2 END AS priority", TOKEN_RISK_CANDIDATE_SQL)
        # Oldest-due-first within state priority, judged on the staler of
        # authority/holders: the mint whose evidence is oldest (or
        # missing) refreshes first, not the top-scored one, so the whole
        # hot set can be fresh at once.
        self.assertIn("LEAST(COALESCE(a.authority_oldest_at", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("COALESCE(h.oldest_at", TOKEN_RISK_CANDIDATE_SQL)
        # Freshness is the oldest configured-provider row: MAX hid a
        # stale second provider, and unfiltered legacy-provider rows
        # (helius/chainstack) counted toward the quorum.
        self.assertIn("MAX(observed_at) AS latest_at", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("MIN(latest_at) AS authority_oldest_at", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("MIN(latest_at) AS oldest_at", TOKEN_RISK_CANDIDATE_SQL)
        self.assertEqual(TOKEN_RISK_CANDIDATE_SQL.count("provider_id = ANY($3::text[])"), 1)
        # Holders CTE + census CTE, both scoped to configured ids.
        self.assertEqual(TOKEN_RISK_CANDIDATE_SQL.count("provider_id = ANY($4::text[])"), 2)
        # Batch 39: holder/census due extends from hot (0) to the
        # near-gate pre-arm tier (1).
        self.assertIn("r.priority<=1 AND", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("collector_mint_authority_observations", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("collector_holder_sample_observations", TOKEN_RISK_CANDIDATE_SQL)
        # Maturity-reachable before young within each priority, so
        # authority/holder budget is not spent on mints that cannot
        # reach 35 candles inside the hot lease (2026-12-18).
        self.assertIn("q.candles_1m_count>=35", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("MIN(maturity_tier) AS maturity_tier",
                      TOKEN_RISK_CANDIDATE_SQL)
        # Census due (batch 5): hot + dual sample + top20<=75 on
        # both witnesses + census absent/failed/invalid or oldest
        # witness >=60 s makes the mint due even when authority and
        # holders are fresh.
        self.assertIn("census_top20_le_75", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("BOOL_AND(hs.supply_raw > 0", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("top20.top20_raw * 4 <= hs.supply_raw * 3",
                      TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("census_invalid_count>0", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("census_witness_count<2", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn(
            "c.census_oldest_at <= now()-interval '60 seconds'",
            TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn(
            "hs.census_status IS DISTINCT FROM 'available'",
            TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn(
            "hs.census_supply_raw IS DISTINCT FROM hs.supply_raw",
            TOKEN_RISK_CANDIDATE_SQL)
        # Census CTE is restricted to hot + near-gate pre-arm
        # tiers (batch 39; was hot-only before).
        self.assertIn("JOIN recent r ON r.mint=hs.mint AND r.priority<=1",
                      TOKEN_RISK_CANDIDATE_SQL)
        order = TOKEN_RISK_CANDIDATE_SQL[
            TOKEN_RISK_CANDIDATE_SQL.index("ORDER BY r.priority ASC,"):]
        self.assertLess(order.index("r.maturity_tier ASC"),
                        order.index("LEAST(COALESCE"))

    async def test_holder_sample_waits_for_dual_provider_mint_authority(self):
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "partial", "provider_count": 1,
        })) as authority, patch(
            "collector.worker.observe_holder_sample_external", new=AsyncMock()
        ) as holders:
            result = await observe_token_risk_for_mint(object(), object(), [], "mint")
        authority.assert_awaited_once()
        holders.assert_not_awaited()
        self.assertEqual(result["holder_status"], "blocked_by_authority_quorum")

    async def test_holder_sample_uses_verified_owner_program_and_supply(self):
        session, providers = object(), ["a", "b"]
        conn = AsyncMock()
        conn.fetchval = AsyncMock(return_value="awaiting_engine_input")
        pool = unittest.mock.MagicMock()
        pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
        pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "available", "owner_program": "token-program", "supply_raw": "1000",
        })), patch(
            "collector.worker.observe_holder_sample_external",
            new=AsyncMock(return_value={"status": "available"}),
        ) as holders:
            result = await observe_token_risk_for_mint(pool, session, providers, "mint")
        holders.assert_awaited_once_with(pool, session, "mint", "token-program", "1000")
        self.assertEqual(result["holder_status"], "available")

    async def test_holders_proceed_when_supply_dual_agreed_despite_quorum_failure(self):
        # Authority quorum failed (slot spread) but both providers
        # agreed on owner+supply: holder sampling must not block.
        conn = AsyncMock()
        conn.fetchval = AsyncMock(return_value="awaiting_engine_input")
        pool = unittest.mock.MagicMock()
        pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
        pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
        providers = [
            SimpleNamespace(provider_id="alpha"),
            SimpleNamespace(provider_id="beta"),
        ]
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "partial", "provider_count": 2, "agreement": True,
            "owner_program": "token-program", "supply_raw": "1000",
        })), patch(
            "collector.worker.observe_holder_sample_external",
            new=AsyncMock(return_value={"status": "available"}),
        ) as holders:
            result = await observe_token_risk_for_mint(
                pool, object(), providers, "mint")
        holders.assert_awaited_once()
        self.assertEqual(result["holder_status"], "available")
        self.assertEqual(result["authority_status"], "partial")

    async def test_holder_budget_reserved_for_hot_set(self):
        conn = AsyncMock()
        conn.fetchval = AsyncMock(return_value="awaiting_evidence")
        pool = unittest.mock.MagicMock()
        pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
        pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "available", "owner_program": "token-program", "supply_raw": "1000",
        })), patch(
            "collector.worker.observe_holder_sample_external", new=AsyncMock(),
        ) as holders:
            result = await observe_token_risk_for_mint(pool, object(), ["a", "b"], "mint")
        holders.assert_not_awaited()
        self.assertEqual(result["holder_status"], "reserved_for_hot_set")


if __name__ == "__main__":
    unittest.main()


class TokenRiskCadenceTests(unittest.IsolatedAsyncioTestCase):
    def test_sleep_bounds_cycle_period_for_120s_freshness(self):
        # Fast cycle (holder method in cooldown, no RPC spent): idle
        # sleep stays at the configured interval, never faster.
        with patch("collector.worker.TOKEN_RISK_REFRESH_SECONDS", 40):
            self.assertEqual(token_risk_sleep_seconds(2), 38)
            # Rotation: 1 mint per 40 s cycle, each hot mint refreshed
            # every ~80 s inside the 120 s freshness window.
            self.assertEqual(token_risk_sleep_seconds(45), 5)
            self.assertEqual(token_risk_sleep_seconds(200), 5)

    async def test_deferred_path_reserves_holder_budget_for_observer(self):
        with patch("collector.worker.observe_mint_with_quorum", new=AsyncMock(return_value={
            "status": "available", "owner_program": "token-program", "supply_raw": "1000",
        })), patch(
            "collector.worker.observe_holder_sample_external", new=AsyncMock(),
        ) as holders:
            result = await observe_token_risk_for_mint(
                object(), object(), ["a", "b"], "mint", include_holders=False,
            )
        holders.assert_not_awaited()
        self.assertEqual(result["holder_status"], "reserved_for_token_risk_observer")
