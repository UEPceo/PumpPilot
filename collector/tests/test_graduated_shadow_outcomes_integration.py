"""Graduated shadow outcome tracking (migration 162) integration tests.

Against PostgreSQL: a matured M3 handoff entry with a dense
same-pair snapshot path is labelled at all three horizons with
the inseparable shadow labels; the hypothetical net is the gross
minus the flat 0.0256 cost haircut; a second labeler pass inserts
nothing (idempotent); a non-handoff observation is never
labelled; and the real paper_candidate_queue is never written.
Retroactivity is exercised by seeding the entry two hours in the
past, inside the labeler's 72 h scan window.
"""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import asyncpg

from collector import graduated_shadow_outcomes as gso
from collector import migrate
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

MINT = "GradOutcomeMint111111111111111111111111111111"
PAIR = "GradOutcomePair111111111111111111111111111111"
QUOTE = "So11111111111111111111111111111111111111112"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class GraduatedShadowOutcomesIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=4)
        self.entry_time = datetime.now(timezone.utc) - timedelta(hours=2)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_outcomes "
                "WHERE mint=$1", MINT)
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_observations "
                "WHERE mint=$1", MINT)
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
            # One handoff entry (the labeler's population) and one
            # non-handoff evaluation (never labelled).
            self.handoff_id = await conn.fetchval(
                """INSERT INTO paper_graduated_shadow_observations
                     (mint, pair_address, candidate_state, engine_handoff,
                      preselection_score, missing_evidence, evidence,
                      observed_at)
                   VALUES ($1, $2, 'awaiting_engine_input', TRUE, 80,
                           '[]'::jsonb, '{}'::jsonb, $3)
                   RETURNING shadow_id""",
                MINT, PAIR, self.entry_time)
            await conn.execute(
                """INSERT INTO paper_graduated_shadow_observations
                     (mint, pair_address, candidate_state, engine_handoff,
                      preselection_score, missing_evidence, evidence,
                      observed_at)
                   VALUES ($1, $2, 'awaiting_evidence', FALSE, 40,
                           '["candles"]'::jsonb, '{}'::jsonb, $3)""",
                MINT, PAIR, self.entry_time)
            # Dense same-pair path: entry at +30 s (price 1.0), a
            # sample every 60 s for the full 62-minute label window,
            # rising to 1.5 mid-path and settling at 1.2.
            rows = []
            for i in range(63):
                offset = 30 + 60 * i
                if offset <= 1800:
                    price = Decimal("1.0") + Decimal("0.5") * offset / 1800
                else:
                    price = Decimal("1.5") - Decimal("0.3") * (
                        offset - 1800) / 1920
                rows.append((MINT, PAIR, QUOTE, price,
                             self.entry_time + timedelta(seconds=offset)))
            await conn.executemany(
                """INSERT INTO collector_market_snapshots
                     (token_mint, pair_address, dex_id,
                      base_token_address, quote_token_address,
                      target_is_base, price_usd, price_native,
                      liquidity_usd, volume_h1_usd, pair_created_at,
                      observed_at, source, raw_payload)
                   VALUES ($1, $2, 'pumpswap', $1, $3, TRUE, $4,
                           0.000021, 85000, 25000,
                           now() - interval '2 days', $5,
                           'dexscreener', '{}'::jsonb)""",
                rows)
            self.queue_before = await conn.fetchval(
                "SELECT count(*) FROM paper_candidate_queue")

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_outcomes "
                "WHERE mint=$1", MINT)
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_observations "
                "WHERE mint=$1", MINT)
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
        await self.pool.close()

    async def test_labels_all_horizons_and_idempotent(self):
        inserted = await gso.label_matured_graduated_entries(
            self.pool, limit=10)
        self.assertEqual(inserted, 3)
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT horizon_seconds, shadow_return_fraction,
                          net_return_fraction, cost_haircut_fraction,
                          cohort_source, shadow_authorizes,
                          label_source, exit_rules
                   FROM paper_graduated_shadow_outcomes
                   WHERE shadow_id=$1 ORDER BY horizon_seconds""",
                self.handoff_id)
            queue_after = await conn.fetchval(
                "SELECT count(*) FROM paper_candidate_queue")
        self.assertEqual(len(rows), 3)
        self.assertEqual(
            [r["horizon_seconds"] for r in rows], [300, 900, 3600])
        for row in rows:
            self.assertEqual(row["cohort_source"], "graduated_shadow")
            self.assertFalse(row["shadow_authorizes"])
            self.assertEqual(
                row["label_source"], "dex_snapshot_same_pair_path")
            self.assertEqual(
                row["cost_haircut_fraction"], Decimal("0.0256"))
            self.assertLess(
                abs(row["net_return_fraction"]
                    - (row["shadow_return_fraction"] - Decimal("0.0256"))),
                Decimal("0.000000001"))
            rules = row["exit_rules"]
            if isinstance(rules, str):
                rules = json.loads(rules)
            self.assertIn("time", rules)
            self.assertIn("target_stop", rules)
            self.assertIn("trailing", rules)
        self.assertEqual(queue_after, self.queue_before)
        # Idempotent: everything already labelled.
        inserted_again = await gso.label_matured_graduated_entries(
            self.pool, limit=10)
        self.assertEqual(inserted_again, 0)


if __name__ == "__main__":
    unittest.main()
