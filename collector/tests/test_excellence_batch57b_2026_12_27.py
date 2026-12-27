"""Batch 57b (2026-12-27): launch registration at decode time.

Diagnosis (batch 57 production follow-up): batch 52/57 registered
launches from the stream payload, but in the production topology
that wiring can never fire -- the Yellowstone gRPC stream is
disabled (COLLECTOR_PUBLICNODE_GRPC_ENABLED unset) and the live
feed is the publicnode websocket plus the decode queue, whose
items carry no inline transaction (0 stream_launch_registered
lines in production). The launch row only materialized at the
end of persist_decoded_event, inside the globally serialized
decoded-event transaction, leaving stage 1 at a ~29-38 s median
while the decode held the hydrated transaction (and its
blockTime) in hand seconds after creation.

Batch 57b registers the launch inside _decode_and_persist_attempt
when a created event is persisted: _register_decode_launches
runs per agreed decoded view, on its own connection, before the
per-event persistence loop, reusing persist_token_launch_record
with its batch 9/52 provenance semantics unchanged.
"""
import inspect
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from collector import worker

MINT = "So11111111111111111111111111111111111111112"
MINT_B = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
OBSERVED = datetime(2026, 12, 27, 18, 0, 0, tzinfo=timezone.utc)


class _FakeAcquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self):
        self.conn = object()
        self.acquisitions = 0

    def acquire(self):
        self.acquisitions += 1
        return _FakeAcquire(self.conn)


def _event(relation, mint=MINT):
    return {"relation": relation, "mint": mint}


class DecodeLaunchRegistrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_registers_created_events_with_view_blocktime(self):
        pool = _FakePool()
        persist = AsyncMock()
        events = [_event("created"), _event("bought"), _event("sold")]
        with patch.object(worker, "persist_token_launch_record", persist):
            registered = await worker._register_decode_launches(
                pool, "publicnode", 4242, OBSERVED, events,
                dual_complete=True)
        self.assertEqual(registered, 1)
        persist.assert_awaited_once_with(
            pool.conn, "publicnode", 4242, OBSERVED, events[0],
            dual_complete=True)

    async def test_registers_each_created_event_once(self):
        pool = _FakePool()
        persist = AsyncMock()
        events = [_event("created"), _event("created", MINT_B)]
        with patch.object(worker, "persist_token_launch_record", persist):
            registered = await worker._register_decode_launches(
                pool, "solana-public", 99, OBSERVED, events)
        self.assertEqual(registered, 2)
        self.assertEqual(persist.await_count, 2)
        # Single-source by default: never self-promotes to complete.
        for call in persist.await_args_list:
            self.assertFalse(call.kwargs["dual_complete"])

    async def test_no_created_events_never_touches_the_pool(self):
        pool = _FakePool()
        persist = AsyncMock()
        with patch.object(worker, "persist_token_launch_record", persist):
            registered = await worker._register_decode_launches(
                pool, "publicnode", 1, OBSERVED,
                [_event("bought"), _event("sold")])
        self.assertEqual(registered, 0)
        self.assertEqual(pool.acquisitions, 0)
        persist.assert_not_awaited()

    async def test_failure_is_contained_and_remaining_events_register(self):
        pool = _FakePool()
        persist = AsyncMock(side_effect=[RuntimeError("boom"), None])
        events = [_event("created"), _event("created", MINT_B)]
        with patch.object(worker, "persist_token_launch_record", persist):
            # A failed registration must not break the decode
            # attempt: event persistence below still runs and
            # registers the launch through the old path.
            registered = await worker._register_decode_launches(
                pool, "publicnode", 7, OBSERVED, events)
        self.assertEqual(registered, 1)
        self.assertEqual(persist.await_count, 2)

    def test_decode_attempt_wires_registration_before_event_persist(self):
        src = inspect.getsource(worker._decode_and_persist_attempt)
        wired = src.index("_register_decode_launches")
        persisted = src.index("persist_decoded_event(")
        self.assertLess(wired, persisted)
        # Registration lives in the agreed-views branch only:
        # disputed or failed views never register a launch here.
        agreed = src.index("elif decoded_views:")
        self.assertLess(agreed, wired)
        helper = inspect.getsource(worker._register_decode_launches)
        self.assertIn("persist_token_launch_record", helper)
        self.assertIn('event.get("relation") == "created"', helper)


if __name__ == "__main__":
    unittest.main()
