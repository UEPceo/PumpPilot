"""Batch 55: curve-derived market observations for no-pair mints.

Unit coverage for the three pieces that do not need PostgreSQL:

- the queue-bounded TradeEvent persistence flag and the mint
  filter inside ``persist_trade_events`` (events for mints outside
  the candidate queue are dropped before any database write, the
  unbounded path is byte-for-byte the previous behaviour);
- the derivation math (spot price from virtual reserves, real
  reserve liquidity) and the upsert value mapping, including the
  typed provenance constants;
- the evidence-builder fallback: typed curve component construction
  and the DEX > curve precedence (a fresh DEX snapshot always wins;
  a stale DEX row only yields to strictly fresher curve state; a
  fresher DEX row is never displaced by older curve state).

The derivation SQL itself (provider dedupe, window aggregates) is
covered against real PostgreSQL in
test_curve_market_observations_integration.py.
"""
import os
import struct
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

from collector.api import (
    _curve_observation_preferred, _curve_snapshot_component,
)
from collector.curve_market_observations import (
    CURVE_LIQUIDITY_SEMANTICS, CURVE_MARKET_VENUE,
    CURVE_OBSERVATION_SOURCE, CURVE_PRICE_SEMANTICS, CURVE_STATE_AS_OF,
    _observation_values, curve_price_sol, derive_bonding_curve_address,
)
from collector.decoder import b58encode
from collector.pump_trade_events import (
    EVENT_IX_TAG, PUMP_PROGRAM_ID, TRADE_EVENT_DISCRIMINATOR,
    persist_trade_events, queue_bounded_trade_events_enabled,
)

MINT = b58encode(bytes([1]) * 32)
OTHER_MINT = b58encode(bytes([9]) * 32)


def core_payload():
    out = bytearray()
    out += bytes([1]) * 32  # mint
    out += struct.pack("<QQB", 100_000_000, 3_000_000_000_000, 1)
    out += bytes([2]) * 32
    out += struct.pack("<q", 1_765_000_000)
    out += struct.pack("<QQQQ", 1_069_000_000_000_000, 1_061_000_000_000_000,
                       30_000_000_000, 789_000_000_000_000)
    out += bytes([3]) * 32
    out += struct.pack("<QQ", 95, 950_000)
    out += bytes([4]) * 32
    out += struct.pack("<QQ", 30, 300_000)
    assert len(out) == 217
    return bytes(out)


def transaction():
    raw = EVENT_IX_TAG + TRADE_EVENT_DISCRIMINATOR + core_payload()
    event_ix = {"programId": PUMP_PROGRAM_ID, "accounts": [],
                "data": b58encode(raw)}
    outer_ix = {"programId": PUMP_PROGRAM_ID, "accounts": [],
                "data": b58encode(b"not-event")}
    meta = {"err": None,
            "innerInstructions": [{"index": 0, "instructions": [event_ix]}]}
    return {"result": {"slot": 7, "meta": meta,
            "transaction": {"message": {"accountKeys": [PUMP_PROGRAM_ID],
                                        "instructions": [outer_ix]}}}}


class _FakePool:
    def __init__(self):
        self.calls = []

    def acquire(self):
        pool = self

        class Transaction:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class Connection:
            def transaction(self):
                return Transaction()

            async def execute(self, sql, *args):
                pool.calls.append((sql, args))
                return "INSERT 0 1"

        class Acquire:
            async def __aenter__(self):
                return Connection()

            async def __aexit__(self, *args):
                return False

        return Acquire()


class BoundedPersistenceFlagTests(unittest.TestCase):
    def test_bounded_mode_on_by_default(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertTrue(queue_bounded_trade_events_enabled())

    def test_bounded_mode_explicit_values(self):
        with patch.dict(os.environ, {
                "COLLECTOR_PERSIST_TRADE_EVENTS_QUEUE_BOUNDED": "false"}):
            self.assertFalse(queue_bounded_trade_events_enabled())
        with patch.dict(os.environ, {
                "COLLECTOR_PERSIST_TRADE_EVENTS_QUEUE_BOUNDED": "1"}):
            self.assertTrue(queue_bounded_trade_events_enabled())

    def test_bounded_mode_invalid_value_fails_closed(self):
        with patch.dict(os.environ, {
                "COLLECTOR_PERSIST_TRADE_EVENTS_QUEUE_BOUNDED": "sometimes"}):
            with self.assertRaises(RuntimeError):
                queue_bounded_trade_events_enabled()


class MintFilterPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def _persist(self, mint_filter):
        pool = _FakePool()
        inserted = await persist_trade_events(
            pool, "publicnode", "sig", 7, None,
            datetime.now(timezone.utc), transaction(),
            mint_filter=mint_filter)
        return inserted, pool.calls

    async def test_unbounded_persists_everything(self):
        inserted, calls = await self._persist(None)
        self.assertEqual(inserted, 1)
        self.assertEqual(len(calls), 1)

    async def test_filter_keeps_queued_mint(self):
        inserted, calls = await self._persist({MINT})
        self.assertEqual(inserted, 1)
        self.assertEqual(len(calls), 1)

    async def test_filter_drops_non_queued_mint_before_any_write(self):
        inserted, calls = await self._persist({OTHER_MINT})
        self.assertEqual(inserted, 0)
        self.assertEqual(calls, [])

    async def test_empty_filter_persists_nothing(self):
        inserted, calls = await self._persist(frozenset())
        self.assertEqual(inserted, 0)
        self.assertEqual(calls, [])


class DerivationMathTests(unittest.TestCase):
    def test_price_from_virtual_reserves(self):
        # 30 SOL virtual against 789_000_000 tokens (raw 7.89e14, 6 dp).
        price = curve_price_sol(30_000_000_000, 789_000_000_000_000, 6)
        self.assertEqual(
            price, Decimal(30) / Decimal(789_000_000))

    def test_price_rejects_unusable_inputs(self):
        self.assertIsNone(curve_price_sol(1, 0, 6))
        self.assertIsNone(curve_price_sol(1, 10, 19))
        self.assertIsNone(curve_price_sol(1, 10, -1))
        self.assertIsNone(curve_price_sol("x", 10, 6))

    def test_provenance_constants_are_the_typed_contract(self):
        self.assertEqual(
            CURVE_OBSERVATION_SOURCE, "pump_curve_trade_event_stream")
        self.assertEqual(CURVE_MARKET_VENUE, "pump_bonding_curve")
        self.assertEqual(
            CURVE_LIQUIDITY_SEMANTICS,
            "bonding_curve_real_quote_reserves_not_executable_depth")
        self.assertEqual(CURVE_PRICE_SEMANTICS, "curve_virtual_reserve_spot")
        self.assertEqual(CURVE_STATE_AS_OF, "last_trade_event")

    def test_observation_values_map_row_with_typed_provenance(self):
        row = {
            "mint": MINT, "signature": "sig55", "slot": 123,
            "event_timestamp": 1_765_000_000,
            "virtual_sol_reserves": 30_000_000_000,
            "virtual_token_reserves": 789_000_000_000_000,
            "real_sol_reserves": 2_500_000_000,
            "real_token_reserves": 700_000_000_000_000,
            "decimals": 6,
            "volume_5m_raw": 3_000_000_000,
            "volume_1h_raw": 9_000_000_000,
            "buys_5m": 4, "sells_5m": 2, "event_count_1h": 11,
        }
        values = _observation_values(row)
        self.assertIsNotNone(values)
        self.assertEqual(values[0], MINT)
        self.assertEqual(values[1], derive_bonding_curve_address(MINT))
        self.assertEqual(values[2], CURVE_OBSERVATION_SOURCE)
        self.assertEqual(values[3], CURVE_MARKET_VENUE)
        self.assertEqual(values[4], CURVE_LIQUIDITY_SEMANTICS)
        self.assertEqual(values[5], CURVE_PRICE_SEMANTICS)
        self.assertEqual(values[6], CURVE_STATE_AS_OF)
        self.assertEqual(values[12], Decimal(30) / Decimal(789_000_000))
        self.assertEqual(values[13], Decimal("2.5"))  # real SOL reserves
        self.assertEqual(values[14], Decimal(3))      # volume 5m SOL
        self.assertEqual(values[15], Decimal(9))      # volume 1h SOL
        self.assertEqual(values[16:19], (4, 2, 11))
        self.assertEqual(values[19], 1_765_000_000)

    def test_observation_values_skip_mint_without_honest_price(self):
        row = {
            "mint": MINT, "signature": "sig55", "slot": 123,
            "event_timestamp": 1_765_000_000,
            "virtual_sol_reserves": 30_000_000_000,
            "virtual_token_reserves": 0,
            "real_sol_reserves": 2_500_000_000,
            "real_token_reserves": 700_000_000_000_000,
            "decimals": 6,
            "volume_5m_raw": 0, "volume_1h_raw": 0,
            "buys_5m": 0, "sells_5m": 0, "event_count_1h": 1,
        }
        self.assertIsNone(_observation_values(row))


def _curve_observation(now, *, seconds_ago=30):
    return {
        "mint": MINT,
        "curve_address": derive_bonding_curve_address(MINT),
        "virtual_sol_reserves_raw": Decimal(30_000_000_000),
        "virtual_token_reserves_raw": Decimal(789_000_000_000_000),
        "real_sol_reserves_raw": Decimal(2_500_000_000),
        "real_token_reserves_raw": Decimal(700_000_000_000_000),
        "token_decimals": 6,
        "price_sol": "0.000000038022813688212927756653992395",
        "liquidity_sol": "2.5",
        "volume_5m_sol": "3",
        "volume_1h_sol": "9",
        "buys_5m": 4, "sells_5m": 2, "event_count_1h": 11,
        "last_event_at": now - timedelta(seconds=seconds_ago),
        "last_slot": 123, "last_signature": "sig55",
    }


def _authority_data():
    return {
        "mint_authority_active": False,
        "freeze_authority_active": False,
        "supply_raw": 1_000_000_000_000_000,
        "decimals": 6,
        "top10_account_balance_pct": 21.5,
        "ownership_distribution_status":
            "partial_top20_token_account_sample",
        "holder_gap_reason": None,
    }


class CurveComponentTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)

    def test_component_carries_typed_curve_provenance(self):
        component = _curve_snapshot_component(
            _curve_observation(self.now), _authority_data(),
            {"top10_account_balance_pct": 21.5}, None, self.now)
        self.assertEqual(component["source"], CURVE_OBSERVATION_SOURCE)
        self.assertEqual(component["status"], "partial")
        data = component["data"]
        self.assertEqual(data["market_venue"], "pump_bonding_curve")
        self.assertEqual(
            data["liquidity_semantics"],
            "bonding_curve_real_quote_reserves_not_executable_depth")
        self.assertEqual(data["price_semantics"], "curve_virtual_reserve_spot")
        self.assertEqual(data["state_as_of"], "last_trade_event")
        self.assertEqual(
            data["pair_address"], derive_bonding_curve_address(MINT))
        self.assertEqual(data["source_lag_ms"], 30_000)
        self.assertEqual(data["age_seconds"], 30)

    def test_component_market_fields_come_from_curve_state(self):
        component = _curve_snapshot_component(
            _curve_observation(self.now), _authority_data(),
            {"top10_account_balance_pct": 21.5}, None, self.now)
        data = component["data"]
        # Liquidity is the real quote reserve (2.5 SOL), never a
        # fabricated executable depth; price/market cap use the
        # virtual-reserve spot and the dual-agreed supply.
        self.assertEqual(data["liquidity_sol"], "2.5")
        self.assertEqual(
            Decimal(data["price_sol"]),
            Decimal(30) / Decimal(789_000_000))
        self.assertEqual(
            Decimal(data["market_cap_sol"]),
            Decimal(30) / Decimal(789_000_000) * Decimal(1_000_000_000))
        self.assertEqual(data["volume_5m_sol"], "3")
        self.assertEqual(data["volume_1h_sol"], "9")
        self.assertEqual(data["buy_sell_ratio"], "2")
        # USD fields are not invented for a curve observation.
        self.assertIsNone(data["price_usd"])
        self.assertIsNone(data["liquidity_usd"])
        # Authority/holder fields merge from their own producers.
        self.assertEqual(data["mint_authority_active"], False)
        self.assertEqual(data["top10_holder_pct"], 21.5)
        self.assertIsNone(data["creator_rug_rate"])

    def test_component_without_authority_keeps_market_cap_missing(self):
        component = _curve_snapshot_component(
            _curve_observation(self.now), None, None,
            "holders_dual_sample_missing", self.now)
        data = component["data"]
        self.assertIsNone(data["market_cap_sol"])
        self.assertIsNone(data["mint_authority_active"])
        self.assertIsNone(data["top10_holder_pct"])
        self.assertEqual(
            data["holder_gap_reason"], "holders_dual_sample_missing")
        # The stored single-source price may be carried, but the
        # component stays incomplete without authority/holder data.
        self.assertIsNotNone(data["price_sol"])

    def test_component_requires_a_real_event_time(self):
        observation = _curve_observation(self.now)
        observation["last_event_at"] = None
        self.assertIsNone(_curve_snapshot_component(
            observation, _authority_data(), None, None, self.now))


class CurvePrecedenceTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)

    def _market(self, seconds_ago):
        return {"observed_at": self.now - timedelta(seconds=seconds_ago)}

    def test_no_market_row_uses_curve(self):
        self.assertTrue(_curve_observation_preferred(
            None, _curve_observation(self.now), self.now))

    def test_fresh_dex_always_wins(self):
        # DEX 10 s old beats a 5 s old curve event: precedence is
        # about the venue, not just recency, inside the fresh budget.
        self.assertFalse(_curve_observation_preferred(
            self._market(10),
            _curve_observation(self.now, seconds_ago=5), self.now))
        self.assertFalse(_curve_observation_preferred(
            self._market(75),
            _curve_observation(self.now, seconds_ago=1), self.now))

    def test_stale_dex_yields_to_fresher_curve(self):
        self.assertTrue(_curve_observation_preferred(
            self._market(3600),
            _curve_observation(self.now, seconds_ago=30), self.now))

    def test_stale_dex_kept_when_curve_is_staler(self):
        self.assertFalse(_curve_observation_preferred(
            self._market(3600),
            _curve_observation(self.now, seconds_ago=7200), self.now))

    def test_no_curve_observation_no_fallback(self):
        self.assertFalse(_curve_observation_preferred(
            None, None, self.now))
        self.assertFalse(_curve_observation_preferred(
            self._market(3600), None, self.now))


if __name__ == "__main__":
    unittest.main()
