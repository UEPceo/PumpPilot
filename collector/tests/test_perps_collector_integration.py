"""Perps P1 collector (migration 168) integration tests.

Against PostgreSQL with a fake Info client (no network): one cycle
persists asset snapshots, L2 aggregates, backfilled funding and a
health row; a second cycle at the same instant is idempotent; the
funding gap detector closes hourly settlements and reports a hole
the venue does not fill; the mode row starts disabled, so the loop
exits immediately until the deployment step enables it.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import asyncpg

from collector import migrate
from collector import perps_collector as pc
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

NOW = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)


def _ctx_payload():
    meta = {"universe": [
        {"name": "BTC", "szDecimals": 5, "maxLeverage": 40,
         "marginTableId": 56},
        {"name": "ETH", "szDecimals": 4, "maxLeverage": 25,
         "marginTableId": 55},
    ]}
    ctxs = [
        {"funding": "0.0000125", "openInterest": "100.5",
         "prevDayPx": "87000", "dayNtlVlm": "1000000", "premium": "0.0004",
         "oraclePx": "88100", "markPx": "88101", "midPx": "88100.5",
         "impactPxs": ["88100", "88102"]},
        {"funding": "-0.00003", "openInterest": "2000",
         "prevDayPx": "2900", "dayNtlVlm": "2000000", "premium": "-0.0002",
         "oraclePx": "2950", "markPx": "2951", "midPx": "2950.5",
         "impactPxs": None},
    ]
    return [meta, ctxs]


def _book_payload():
    return {"coin": "BTC", "time": 1767000000000, "levels": [
        [{"px": "100.0", "sz": "2.0", "n": 1},
         {"px": "99.9", "sz": "3.0", "n": 1}],
        [{"px": "100.1", "sz": "1.0", "n": 1},
         {"px": "100.2", "sz": "4.0", "n": 1}],
    ]}


class FakeInfoClient(pc.HyperliquidInfoClient):
    """Venue double: serves canned payloads, counts calls."""

    def __init__(self, funding_by_asset):
        self.calls = []
        self._funding = funding_by_asset

    async def meta_and_asset_ctxs(self):
        self.calls.append(("ctxs",))
        return _ctx_payload()

    async def funding_history(self, coin, start_ms, end_ms):
        self.calls.append(("funding", coin, start_ms, end_ms))
        rows = []
        cursor = start_ms
        while cursor < end_ms:
            rows.append({
                "coin": coin, "fundingRate": "0.0001",
                "premium": "0.0002", "time": cursor,
            })
            cursor += 3600_000
        return [r for r in rows
                if r["time"] in self._funding.get(coin, set())]

    async def l2_book(self, coin):
        self.calls.append(("l2", coin))
        return _book_payload()


def _full_funding(assets, start, hours):
    stamps = {int((start + timedelta(hours=i)).timestamp() * 1000)
              for i in range(hours)}
    return {a: set(stamps) for a in assets}


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class PerpsCollectorIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5)
        async with self.pool.acquire() as conn:
            for table in ("perps_asset_snapshots", "perps_l2_snapshots",
                          "perps_funding_history",
                          "perps_collection_health"):
                await conn.execute(f"DELETE FROM {table}")
            await conn.execute(
                "UPDATE perps_collection_mode SET enabled=FALSE, "
                "disabled_at=NULL, disabled_reason=NULL WHERE id=1")

    async def asyncTearDown(self):
        await self.pool.close()

    async def test_cycle_persists_snapshots_funding_l2_and_health(self):
        assets = ["BTC", "ETH"]
        backfill_start = NOW - timedelta(
            hours=pc.FUNDING_BACKFILL_MAX_HOURS)
        client = FakeInfoClient(
            _full_funding(assets, backfill_start,
                          pc.FUNDING_BACKFILL_MAX_HOURS))
        result = await pc.run_collection_cycle(
            self.pool, client, assets, NOW)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["assets_polled"], 2)
        self.assertEqual(result["snapshots_written"], 2)
        self.assertEqual(result["l2_written"], 2)
        self.assertEqual(
            result["funding_rows_written"],
            2 * pc.FUNDING_BACKFILL_MAX_HOURS)
        async with self.pool.acquire() as conn:
            snap = await conn.fetchrow(
                "SELECT * FROM perps_asset_snapshots WHERE asset='BTC'")
            self.assertEqual(snap["funding_rate"], Decimal("0.0000125"))
            self.assertEqual(
                snap["open_interest_usd"],
                Decimal("100.5") * Decimal("88101"))
            self.assertEqual(snap["max_leverage"], 40)
            health = await conn.fetchrow(
                "SELECT * FROM perps_collection_health "
                "ORDER BY health_id DESC LIMIT 1")
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["funding_gap_assets"], [])
            self.assertTrue(health["venue_liveness_ok"])

        # Idempotency: the same cycle instant writes nothing new.
        again = await pc.run_collection_cycle(
            self.pool, client, assets, NOW)
        self.assertEqual(again["snapshots_written"], 0)
        self.assertEqual(again["l2_written"], 0)
        self.assertEqual(again["funding_rows_written"], 0)
        self.assertEqual(again["status"], "ok")

    async def test_funding_gap_is_reported_not_fabricated(self):
        assets = ["BTC"]
        backfill_start = NOW - timedelta(
            hours=pc.FUNDING_BACKFILL_MAX_HOURS)
        served = _full_funding(assets, backfill_start,
                                pc.FUNDING_BACKFILL_MAX_HOURS)
        missing_hour = int(
            (NOW - timedelta(hours=3)).timestamp() * 1000)
        served["BTC"].discard(missing_hour)
        client = FakeInfoClient(served)
        result = await pc.run_collection_cycle(
            self.pool, client, assets, NOW)
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["funding_gap_assets"], ["BTC"])
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_funding_history "
                "WHERE asset='BTC' AND funding_time=$1",
                NOW - timedelta(hours=3))
            self.assertEqual(count, 0)
            health = await conn.fetchrow(
                "SELECT * FROM perps_collection_health "
                "ORDER BY health_id DESC LIMIT 1")
            self.assertEqual(health["status"], "degraded")
            self.assertEqual(health["funding_gap_assets"], ["BTC"])

    async def test_loop_exits_while_mode_disabled(self):
        # Migration seeds the mode row disabled: the loop must exit
        # without a single venue call (the null session raises if
        # the loop tries to reach the venue anyway).
        await pc.perps_collector_loop(
            self.pool, _NullSession(), cycle_seconds=120.0)
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_collection_health")
            self.assertEqual(count, 0)


class _NullSession:
    """Fails the test if the loop touches the network while disabled."""

    async def post(self, *args, **kwargs):  # pragma: no cover
        raise AssertionError("venue called while mode disabled")
