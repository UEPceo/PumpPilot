import json
import os
import time
import unittest
import uuid
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, patch

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.api import create_app
from collector.auth import internal_request_signature
from collector.decoder import b58encode
from collector.paper_ledger import create_paper_account

DATABASE_URL = integration_database_url()
JWT_SECRET = "paper-quote-api-jwt-" + ("j" * 40)
INTERNAL_SECRET = "paper-quote-api-hmac-" + ("h" * 40)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class PaperRoundTripQuoteApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4)
        self.provider_a = "provider-a"
        self.provider_b = "provider-b"
        self.retired_provider = "retired-provider"
        self._old_provider_a = os.environ.get("SOLANA_PROVIDER_A_ID")
        self._old_provider_b = os.environ.get("SOLANA_PROVIDER_B_ID")
        os.environ["SOLANA_PROVIDER_A_ID"] = self.provider_a
        os.environ["SOLANA_PROVIDER_B_ID"] = self.provider_b
        self.account_id = await create_paper_account(
            self.pool, "validated", "paper quote API integration"
        )
        self.mint = b58encode(bytes([31] * 32))
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,program_id,decoder_version,completeness)
                   VALUES($1,$2,100,$3,'quote-api-test','complete')
                   ON CONFLICT(mint) DO NOTHING""",
                self.mint, b58encode(bytes([32] * 32)),
                "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
            )
            await conn.execute(
                """INSERT INTO collector_jupiter_route_quotes
                   (mint,quote_provider,observed_at,quote_size_lamports,
                    buy_in_amount_raw,buy_out_amount_raw,buy_router,buy_route_labels,
                    buy_network_fees,sell_in_amount_raw,sell_out_amount_raw,
                    sell_router,sell_route_labels,sell_network_fees,
                    round_trip_route_return_pct,network_fees_complete,
                    transfer_fee_complete,missing)
                   VALUES($1,'jupiter_swap_v2_order',now(),100000000,
                          100000000,2000000000,'metis','["raydium"]'::jsonb,
                          '{"signature_fee_lamports":5000,"priority_fee_lamports":10000,"rent_fee_lamports":0}'::jsonb,
                          2000000000,102000000,'metis','["raydium"]'::jsonb,
                          '{"signature_fee_lamports":5000,"priority_fee_lamports":10000,"rent_fee_lamports":0}'::jsonb,
                          2.0,TRUE,FALSE,'["token_2022_transfer_fee_verification"]'::jsonb)""",
                self.mint,
            )
        self.client = TestClient(TestServer(create_app(self.pool, JWT_SECRET, INTERNAL_SECRET)))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_mint_authority_observations WHERE mint=$1",
                self.mint,
            )
        await self.pool.close()
        if self._old_provider_a is None:
            os.environ.pop("SOLANA_PROVIDER_A_ID", None)
        else:
            os.environ["SOLANA_PROVIDER_A_ID"] = self._old_provider_a
        if self._old_provider_b is None:
            os.environ.pop("SOLANA_PROVIDER_B_ID", None)
        else:
            os.environ["SOLANA_PROVIDER_B_ID"] = self._old_provider_b

    async def seed_mint_authority(self, provider_ids):
        """Seed identical, fresh mint-authority observations for the given providers."""
        async with self.pool.acquire() as conn:
            for provider_id in provider_ids:
                await conn.execute(
                    """INSERT INTO collector_feeds(
                         provider_id,endpoint_label,enabled,connected,integrity_blocked,
                         last_heartbeat_at,last_slot
                       ) VALUES($1,$1,TRUE,TRUE,FALSE,now(),1000)
                       ON CONFLICT(provider_id) DO UPDATE SET enabled=TRUE,connected=TRUE,
                         integrity_blocked=FALSE,last_heartbeat_at=now(),
                         last_slot=EXCLUDED.last_slot""",
                    provider_id,
                )
            await conn.execute(
                "DELETE FROM collector_mint_authority_observations WHERE mint=$1",
                self.mint,
            )
            for provider_id in provider_ids:
                await conn.execute(
                    """INSERT INTO collector_mint_authority_observations
                       (mint,provider_id,slot,observed_at,owner_program,mint_authority,
                        freeze_authority,supply_raw,decimals,initialized,account_data_len,
                        token_2022_extensions_present)
                       VALUES($1,$2,100,now(),
                               'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA',
                               NULL,NULL,1000000,6,TRUE,82,FALSE)""",
                    self.mint, provider_id,
                )

    async def get_round_trip_quote(self):
        path = f"/internal/v1/market/{self.mint}/paper-round-trip-quote?size_lamports=100000000&max_age_seconds=20"
        with patch(
            "collector.jupiter_route_quotes.fetch_round_trip_quote",
            new=AsyncMock(return_value=self.quote_observation()),
        ):
            response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 200)
        return await response.json()

    def quote_observation(self, size=100_000_000, observed_at=None):
        buy = {
            "in_amount": str(size), "out_amount": "2000000000", "router": "metis",
            "route_labels": ["raydium"], "price_impact_pct": "0.2",
            "fee_bps": None, "fee_mint": None, "platform_fee": None,
            "signature_fee_lamports": 5000, "priority_fee_lamports": 10000,
            "rent_fee_lamports": 0, "gasless": False,
            "signature_fee_payer": None, "priority_fee_payer": None, "rent_fee_payer": None,
        }
        sell = dict(buy)
        sell["in_amount"] = "2000000000"
        sell["out_amount"] = "102000000"
        return {
            "mint": self.mint, "quote_provider": "jupiter_swap_v2_order",
            "observed_at": observed_at or datetime.now(timezone.utc),
            "quote_size_lamports": size, "buy": buy, "sell": sell,
            "round_trip_route_return_pct": "2",
            "quote_only": True, "transaction_built": False, "simulated": False,
            "network_fees_complete": True, "network_fee_total_lamports": 30000,
            "transfer_fee_complete": False, "execution_ready": False,
            "status": "partial", "missing": ["token_2022_transfer_fee_verification"],
        }

    def headers(self, method, path, body=b""):
        # The server verifies the signature against request.path, which
        # excludes the query string; sign the same canonical path.
        sign_path = path.split("?", 1)[0]
        timestamp = str(int(time.time()))
        nonce = "quote-api-" + uuid.uuid4().hex
        signature = internal_request_signature(
            INTERNAL_SECRET, timestamp, nonce, method, sign_path, body
        )
        return {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }

    async def test_returns_exact_size_quote_pair_as_indicative_only(self):
        path = f"/internal/v1/market/{self.mint}/paper-round-trip-quote?size_lamports=100000000&max_age_seconds=20"
        with patch(
            "collector.jupiter_route_quotes.fetch_round_trip_quote",
            new=AsyncMock(return_value=self.quote_observation()),
        ):
            response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 200)
        body = await response.json()
        self.assertEqual(body["buy"]["in_amount"], "100000000")
        self.assertEqual(body["sell"]["in_amount"], "2000000000")
        self.assertTrue(body["quote_only"])
        self.assertTrue(body["indicative_only"])
        self.assertFalse(body["execution_ready"])
        self.assertFalse(body["transfer_fee_complete"])
        # The fixture has no dual-provider mint-authority observations; decimals
        # must remain explicitly unverified rather than inferred from quote data.
        self.assertIsNone(body["token_decimals"])
        self.assertFalse(body["token_decimals_verified"])

    async def test_retired_provider_observations_do_not_verify_decimals(self):
        # Regression: the entry route must only count mint-authority
        # observations from the configured provider pair. Historical rows from
        # a retired (unconfigured) provider plus one configured provider used
        # to satisfy the two-provider quorum check; they must not anymore.
        await self.seed_mint_authority([self.provider_a, self.retired_provider])
        body = await self.get_round_trip_quote()
        self.assertIsNone(body["token_decimals"])
        self.assertFalse(body["token_decimals_verified"])
        self.assertFalse(body["transfer_fee_complete"])

    async def test_configured_provider_pair_observations_verify_decimals(self):
        # Guard against over-filtering: observations from both configured
        # providers, in agreement, still verify the decimals.
        await self.seed_mint_authority([self.provider_a, self.provider_b])
        body = await self.get_round_trip_quote()
        self.assertEqual(body["token_decimals"], 6)
        self.assertTrue(body["token_decimals_verified"])

    async def test_rejects_different_notional_and_missing_quote(self):
        path = f"/internal/v1/market/{self.mint}/paper-round-trip-quote?size_lamports=200000000&max_age_seconds=20"
        with patch(
            "collector.jupiter_route_quotes.fetch_round_trip_quote",
            new=AsyncMock(side_effect=RuntimeError("no exact-size route")),
        ):
            response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 502)

    async def test_position_exit_quote_requires_exact_positive_raw_quantity(self):
        path = f"/internal/v1/market/{self.mint}/paper-position-exit-quote?token_amount_raw=0"
        response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 400)

    async def test_position_exit_quote_fails_closed_without_dual_provider_authority(self):
        path = f"/internal/v1/market/{self.mint}/paper-position-exit-quote?token_amount_raw=2000000000"
        response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 409)
        self.assertIn("transfer_fee_unverified", await response.text())

    async def test_position_exit_quote_marks_unknown_jito_tip_as_incomplete(self):
        await self.seed_mint_authority([self.provider_a, self.provider_b])
        quote = {
            "in_amount": "2000000000",
            "out_amount": "102000000",
            "router": "metis",
            "price_impact_pct": "0.2",
            "signature_fee_lamports": 5000,
            "priority_fee_lamports": 10000,
            "rent_fee_lamports": 0,
        }
        path = f"/internal/v1/market/{self.mint}/paper-position-exit-quote?token_amount_raw=2000000000"
        with patch(
            "collector.jupiter_route_quotes.fetch_order_quote",
            new=AsyncMock(return_value=quote),
        ):
            response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 200)
        body = await response.json()
        self.assertIsNone(body["sell"]["jito_tip_lamports"])
        self.assertFalse(body["network_fees_complete"])
        self.assertFalse(body["execution_ready"])
        self.assertTrue(body["quote_only"])
        self.assertTrue(body["indicative_only"])

    async def test_rejects_stale_quote(self):
        stale = self.quote_observation(observed_at=datetime.now(timezone.utc)-timedelta(minutes=2))
        path = f"/internal/v1/market/{self.mint}/paper-round-trip-quote?size_lamports=100000000&max_age_seconds=20"
        with patch(
            "collector.jupiter_route_quotes.fetch_round_trip_quote",
            new=AsyncMock(return_value=stale),
        ):
            response = await self.client.get(path, headers=self.headers("GET", path))
        self.assertEqual(response.status, 409)
