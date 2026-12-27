"""Batch 57 (2026-12-27): funnel structure -- stream registration
in the batch path, discovery intake resilience + launch catch-up,
quote-poll curve observations, evaluation spread.

Diagnosis (funnel-marginal-census-2026-12-27.md + same-day
production follow-ups):
- Batch 52's stream launch registration lived only in the per-item
  fallback; production traffic flows through the batch persist
  path, so it never ran (0 stream_launch_registered lines since
  the deploy) and stage-1 stayed at ~29 s median with coverage
  bounded by decode throughput (~5.5k of ~50-65k creates/day).
- The 2026-12-27 11:00-12:59 UTC dead window: discovery cycles
  failed before the new-mint scan for ~2 h (0 queue writes, 0 new
  candidates) while decode/snapshots/strategy kept flowing, and
  the scan's 20-minute lookback made the loss permanent.
- The curve fallback produced observations only for queue mints
  with persisted TradeEvents (83/2,383 in 2 h) while 63 queue
  mints held a fresh dual-quorum curve quote and no observation.
- The candidate-queue endpoint's deterministic head made the
  runtime re-evaluate the same ~20 mints every cycle (997k
  ticks/day over 636 mints).
"""
import inspect
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import api, candidate_discovery, curve_market_observations, worker
from collector.curve_market_observations import (
    CURVE_MARKET_VENUE, CURVE_OBSERVATION_SOURCE,
    CURVE_QUOTE_OBSERVATION_SOURCE, CURVE_QUOTE_STATE_AS_OF,
    _quote_observation_values, derive_curve_observations_from_quotes,
)

ROOT = Path(__file__).resolve().parents[2]
MINT = "So11111111111111111111111111111111111111112"
NOW = datetime(2026, 12, 27, 17, 0, 0, tzinfo=timezone.utc)


def _yellowstone_item(signature="sig-create", admission="create",
                      transaction=None):
    provider = SimpleNamespace(provider_id="publicnode")
    return {
        "kind": "yellowstone",
        "provider": provider,
        "signature": signature,
        "slot": 4242,
        "transaction": {"meta": {"err": None}} if transaction is None
                       else transaction,
        "registry": {},
        "admission_by_program": {
            "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P": admission},
    }


class BatchStreamRegistrationTests(unittest.IsolatedAsyncioTestCase):
    def _hub(self):
        hub = worker.FeedPersistenceHub(object(), queue_size=4, workers=1)
        hub.ensure_started = lambda: None
        return hub

    async def test_batch_registers_create_items_once_per_signature(self):
        hub = self._hub()
        registered = AsyncMock(return_value=1)
        with patch.object(worker, "persist_stream_launch_records",
                          registered):
            await hub._register_stream_launches_batch([
                _yellowstone_item("sig-a"),
                _yellowstone_item("sig-a"),  # duplicate in batch
                _yellowstone_item("sig-b"),
            ])
        self.assertEqual(registered.await_count, 2)

    async def test_batch_skips_trade_and_transactionless_items(self):
        hub = self._hub()
        registered = AsyncMock(return_value=1)
        websocket_item = {
            "kind": "websocket", "provider": SimpleNamespace(
                provider_id="solana-public"),
            "signature": "sig-ws", "slot": 1, "transaction": None,
            "registry": {}, "admission_by_program": {},
        }
        no_tx = _yellowstone_item("sig-notx")
        no_tx["transaction"] = None
        with patch.object(worker, "persist_stream_launch_records",
                          registered):
            await hub._register_stream_launches_batch([
                _yellowstone_item("sig-trade", admission="trade"),
                websocket_item,
                no_tx,
            ])
        registered.assert_not_awaited()

    async def test_batch_registration_failure_is_contained(self):
        hub = self._hub()
        failing = AsyncMock(side_effect=RuntimeError("boom"))
        with patch.object(worker, "persist_stream_launch_records",
                          failing):
            # A registration failure must never break the batch
            # persist path: raw rows are already durable.
            await hub._register_stream_launches_batch(
                [_yellowstone_item("sig-x")])
        failing.assert_awaited_once()

    def test_batch_persist_path_wires_registration(self):
        src = inspect.getsource(worker.FeedPersistenceHub._persist_log_batch)
        self.assertIn("_register_stream_launches_batch", src)
        helper = inspect.getsource(
            worker.FeedPersistenceHub._register_stream_launches_batch)
        self.assertIn('"create"', helper)
        self.assertIn('item.get("transaction") is None', helper)


class DiscoveryResilienceTests(unittest.TestCase):
    def test_new_scan_unions_launch_catchup_branch(self):
        src = inspect.getsource(candidate_discovery.discover_candidates)
        self.assertIn("FROM token_launches l", src)
        self.assertIn("l.created_at AS last_seen", src)
        # Same lookback parameter as the decoded-events branch.
        self.assertIn(
            "l.created_at >= now()-($1::int*interval '1 minute')", src)

    def test_refresh_failure_still_runs_new_scan(self):
        src = inspect.getsource(candidate_discovery.discover_candidates)
        self.assertIn("refresh_error", src)
        # The refresh error is only re-raised after intake ran, and
        # discovery success is never claimed for a failed refresh
        # (expiry suspension semantics preserved).
        raise_at = src.rindex("raise refresh_error")
        new_scan_at = src.index('_run_scope("new"')
        self.assertLess(new_scan_at, raise_at)
        success_at = src.index("note_discovery_success()")
        guard_at = src.index("if refresh_error is None:")
        self.assertLess(guard_at, success_at)


class _QuoteFakePool:
    """Minimal pool fake for the quote derivation: fetch returns
    canned candidate rows, execute records upserts."""

    def __init__(self, rows):
        self.rows = rows
        self.upserts = []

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

            async def fetch(self, sql, *args):
                pool.fetched_sql = sql
                return pool.rows

            async def execute(self, sql, *args):
                pool.upserts.append(args)
                return "INSERT 0 1"

        class Acquire:
            async def __aenter__(self):
                return Connection()

            async def __aexit__(self, *args):
                return False

        return Acquire()


def _quote_row(**overrides):
    row = {
        "mint": MINT,
        "curve_address": "CurveAddress1111111111111111111111111111111",
        "slot": 987654,
        "observed_at": NOW,
        "virtual_quote_reserves": 30_000_000_000,
        "virtual_token_reserves": 1_073_000_000_000_000,
        "real_quote_reserves": 2_500_000_000,
        "real_token_reserves": 800_000_000_000_000,
        "decimals": 6,
    }
    row.update(overrides)
    return row


class QuoteDerivationTests(unittest.IsolatedAsyncioTestCase):
    def test_quote_values_carry_quote_provenance_and_null_trades(self):
        values = _quote_observation_values(_quote_row())
        self.assertIsNotNone(values)
        (mint, curve_address, source, venue, _liq_sem, _price_sem,
         state_as_of, virtual_sol, virtual_token, real_sol, _real_tok,
         decimals, price, liquidity, volume_5m, volume_1h, buys, sells,
         events_1h, last_event_epoch, last_slot, last_signature) = values
        self.assertEqual(mint, MINT)
        self.assertEqual(source, CURVE_QUOTE_OBSERVATION_SOURCE)
        self.assertEqual(venue, CURVE_MARKET_VENUE)
        self.assertEqual(state_as_of, CURVE_QUOTE_STATE_AS_OF)
        self.assertNotEqual(source, CURVE_OBSERVATION_SOURCE)
        # Trade-only fields are unknown for a quote, never zero.
        self.assertIsNone(volume_5m)
        self.assertIsNone(volume_1h)
        self.assertIsNone(buys)
        self.assertIsNone(sells)
        self.assertIsNone(events_1h)
        self.assertIsNone(last_signature)
        self.assertEqual(last_slot, 987654)
        self.assertEqual(last_event_epoch, int(NOW.timestamp()))
        # Same reserve math as the trade derivation.
        self.assertEqual(virtual_sol, 30_000_000_000)
        self.assertEqual(liquidity, 2_500_000_000 / 10**9)

    def test_quote_values_skip_unusable_price(self):
        self.assertIsNone(_quote_observation_values(
            _quote_row(virtual_token_reserves=0)))

    async def test_quote_derivation_upserts_candidates(self):
        pool = _QuoteFakePool([_quote_row()])
        written = await derive_curve_observations_from_quotes(pool)
        self.assertEqual(written, 1)
        self.assertEqual(len(pool.upserts), 1)
        self.assertIn("provider_quorum = TRUE", pool.fetched_sql)
        self.assertIn("curve_complete = FALSE", pool.fetched_sql)

    def test_quote_candidates_require_quorum_and_open_curve(self):
        sql = curve_market_observations._QUOTE_CANDIDATES_SQL
        self.assertIn("provider_quorum = TRUE", sql)
        self.assertIn("curve_complete = FALSE", sql)
        # Monotonic guard: never overwrite a fresher trade row.
        self.assertIn("o.last_event_at < l.observed_at", sql)

    def test_migration_158_relaxes_trade_only_columns(self):
        migration = (
            ROOT / "collector" / "migrations"
            / "158_curve_observation_quote_source.sql").read_text()
        for column in ("buys_5m", "sells_5m", "event_count_1h",
                       "last_signature"):
            self.assertIn(f"{column} DROP NOT NULL", migration)


class QuoteComponentTypingTests(unittest.TestCase):
    def test_component_uses_the_rows_own_provenance(self):
        observation = {
            "source": CURVE_QUOTE_OBSERVATION_SOURCE,
            "state_as_of": CURVE_QUOTE_STATE_AS_OF,
            "last_event_at": NOW - timedelta(seconds=10),
            "virtual_sol_reserves_raw": 30_000_000_000,
            "virtual_token_reserves_raw": 1_073_000_000_000_000,
            "liquidity_sol": "2.5",
            "price_sol": "0.000000028",
            "volume_5m_sol": None,
            "volume_1h_sol": None,
            "buys_5m": None,
            "sells_5m": None,
            "curve_address": "CurveAddress1111111111111111111111111111111",
        }
        component = api._curve_snapshot_component(
            observation, None, None, None, NOW)
        self.assertEqual(component["source"], CURVE_QUOTE_OBSERVATION_SOURCE)
        self.assertEqual(
            component["data"]["state_as_of"], CURVE_QUOTE_STATE_AS_OF)
        self.assertIsNone(component["data"]["buys_m5"])
        self.assertIsNone(component["data"]["volume_5m_sol"])
        self.assertIsNone(component["data"]["buy_sell_ratio"])

    def test_component_falls_back_to_trade_typing_when_untyped(self):
        observation = {
            "last_event_at": NOW - timedelta(seconds=10),
            "virtual_sol_reserves_raw": 30_000_000_000,
            "virtual_token_reserves_raw": 1_073_000_000_000_000,
            "liquidity_sol": "2.5",
            "price_sol": "0.000000028",
            "volume_5m_sol": "3",
            "volume_1h_sol": "9",
            "buys_5m": 4,
            "sells_5m": 2,
            "curve_address": "CurveAddress1111111111111111111111111111111",
        }
        component = api._curve_snapshot_component(
            observation, None, None, None, NOW)
        self.assertEqual(component["source"], CURVE_OBSERVATION_SOURCE)
        self.assertEqual(component["data"]["state_as_of"], "last_trade_event")


class EvaluationSpreadTests(unittest.TestCase):
    def test_queue_endpoint_rotates_the_tail(self):
        src = inspect.getsource(api.internal_candidate_queue)
        self.assertIn("md5(c.mint||':'||", src)
        # Hot priority is still the head of the ordering.
        order_at = src.index("ORDER BY")
        hot_at = src.index("awaiting_engine_input", order_at)
        md5_at = src.index("md5(c.mint", order_at)
        self.assertLess(hot_at, md5_at)


if __name__ == "__main__":
    unittest.main()
