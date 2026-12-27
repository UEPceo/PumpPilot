"""Batch 52 (2026-12-27): launch registration from the stream's own
create event, partial rows carrying their creation timestamp, and
the immutable first_hot_at stamp.

Pinned root cause (detection-latency measurement, production
6fe2bb9, 72 h): the decoded stream sees a mint ~3.2 s (median)
after creation, but the token_launches row materialized through
the hydration/retry decode with a 46.6 s median and a 12.6 % tail
>30 min; preselection (+6 s) and the first snapshot (+31 s) hang
off that row. The Yellowstone feed already carries the full
confirmed transaction inline, so the hub now registers the launch
from that payload at stream time (single-source, partial); the
hydration decode remains the reconciliation that completes it.
Thresholds, quorum and free-tier ceilings unchanged; LIVE off.
"""
import inspect
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from collector import candidate_discovery as cd
from collector import worker

ROOT = Path(__file__).resolve().parents[2]
PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
WHEN = datetime(2026, 12, 27, 2, 0, tzinfo=timezone.utc)


class FakeConnection:
    def __init__(self):
        self.sql = ""
        self.args = ()

    async def execute(self, sql, *args):
        self.sql, self.args = sql, args


def create_event(**overrides):
    event = {
        "relation": "created", "mint": "Mint52", "actor_wallet": "Creator",
        "program_id": PUMP, "decoder_version": "test",
        "instruction_name": "create_v2", "event_index": 0,
        "account_map": {},
    }
    event.update(overrides)
    return event


class PartialCarriesCreationTimestampTests(unittest.IsolatedAsyncioTestCase):
    async def _record(self, event, observed_at=WHEN, dual=False, slot=456):
        conn = FakeConnection()
        await worker.persist_token_launch_record(
            conn, "publicnode", slot, observed_at, event,
            dual_complete=dual)
        return conn

    async def test_single_view_partial_carries_event_timestamp(self):
        conn = await self._record(create_event())
        self.assertEqual(conn.args[6], "partial")
        self.assertEqual(conn.args[3], WHEN)
        self.assertEqual(conn.args[2], 456)
        self.assertEqual(conn.args[1], "Creator")

    async def test_partial_without_creator_still_carries_timestamp(self):
        conn = await self._record(create_event(actor_wallet=None))
        self.assertEqual(conn.args[6], "partial")
        self.assertIsNone(conn.args[1])
        self.assertEqual(conn.args[3], WHEN)

    async def test_partial_without_block_time_carries_nothing(self):
        conn = await self._record(create_event(), observed_at=None)
        self.assertEqual(conn.args[6], "partial")
        self.assertIsNone(conn.args[3])

    async def test_pool_create_never_carries_launch_timestamp(self):
        conn = await self._record(create_event(
            instruction_name="create_pool",
            program_id="pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
            account_map={"coin_creator_argument": "CoinCreator"}))
        self.assertIsNone(conn.args[2])
        self.assertIsNone(conn.args[3])
        self.assertEqual(conn.args[6], "partial")

    async def test_non_pump_create_carries_nothing(self):
        conn = await self._record(create_event(
            program_id="OtherProgram1111111111111111111111111111111"))
        self.assertIsNone(conn.args[3])
        self.assertEqual(conn.args[6], "partial")

    async def test_conflict_clause_partial_fills_only_missing(self):
        conn = await self._record(create_event())
        self.assertIn("COALESCE(token_launches.created_at", conn.sql)
        # The complete branch stays first: a dual-complete record
        # still replaces provenance atomically (batch 9).
        self.assertLess(
            conn.sql.index("WHEN EXCLUDED.completeness='complete'\n                             THEN EXCLUDED.created_at"),
            conn.sql.index("COALESCE(token_launches.created_at"))


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self):
        self.conn = FakeConnection()

    def acquire(self):
        return FakeAcquire(self.conn)


class StreamLaunchRegistrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_transaction_registers_nothing(self):
        pool = FakePool()
        with patch.object(worker, "decode_transaction") as decode:
            registered = await worker.persist_stream_launch_records(
                pool, "publicnode", 100, {"meta": {"err": {}}}, {})
        self.assertEqual(registered, 0)
        decode.assert_not_called()

    async def test_undecodable_payload_registers_nothing(self):
        pool = FakePool()
        with patch.object(
                worker, "decode_transaction",
                side_effect=ValueError("bad payload")):
            registered = await worker.persist_stream_launch_records(
                pool, "publicnode", 100, {"meta": {"err": None}}, {})
        self.assertEqual(registered, 0)

    async def test_no_create_event_registers_nothing(self):
        pool = FakePool()
        with patch.object(
                worker, "decode_transaction",
                return_value=[{"relation": "bought"}]):
            registered = await worker.persist_stream_launch_records(
                pool, "publicnode", 100, {"meta": {"err": None}}, {})
        self.assertEqual(registered, 0)

    async def test_create_event_registers_partial_launch(self):
        pool = FakePool()
        event = create_event()
        with patch.object(
                worker, "decode_transaction", return_value=[event]), \
                patch.object(
                    worker, "persist_token_launch_record",
                    new=AsyncMock()) as persist:
            registered = await worker.persist_stream_launch_records(
                pool, "publicnode", 100,
                {"meta": {"err": None}, "blockTime": 1766800000}, {})
        self.assertEqual(registered, 1)
        persist.assert_awaited_once()
        args, kwargs = persist.await_args
        self.assertIs(args[0], pool.conn)
        self.assertEqual(args[1], "publicnode")
        self.assertEqual(args[2], 100)
        self.assertEqual(
            args[3], datetime.fromtimestamp(1766800000, tz=timezone.utc))
        self.assertIs(args[4], event)
        # Single-source: never claims dual completeness.
        self.assertNotEqual(kwargs.get("dual_complete"), True)

    def test_hub_wires_stream_registration_behind_create_admission(self):
        # Batch 57: the registration call itself moved into the
        # shared _register_stream_launch helper (the batch path
        # uses it too); the per-item path keeps the create-admission
        # + inline-transaction gate that guards the call.
        src = inspect.getsource(
            worker.FeedPersistenceHub._persist_yellowstone_item)
        self.assertIn("_register_stream_launch", src)
        self.assertIn('admission == "create"', src)
        self.assertIn('item["transaction"] is not None', src)
        helper = inspect.getsource(
            worker.FeedPersistenceHub._register_stream_launch)
        self.assertIn("persist_stream_launch_records", helper)


class FirstHotAtTests(unittest.TestCase):
    def test_migration_adds_column_idempotently(self):
        migration = (
            ROOT / "collector/migrations/155_candidate_first_hot_at.sql"
        ).read_text()
        self.assertIn("ADD COLUMN IF NOT EXISTS first_hot_at", migration)

    def test_router_stamps_first_hot_once(self):
        self.assertIn(
            "first_hot_at=COALESCE(q.first_hot_at", cd.HOT_ROUTER_SQL)
        # Exactly one assignment: promotion stamps it; demotion and
        # lease handling never move or clear it.
        self.assertEqual(cd.HOT_ROUTER_SQL.count("first_hot_at="), 1)


if __name__ == "__main__":
    unittest.main()
