import struct
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from collector.decoder import b58encode
from collector.pump_trade_events import (
    EVENT_IX_TAG, PUMP_PROGRAM_ID, TRADE_EVENT_DISCRIMINATOR,
    TradeEventError, decode_trade_event_payload, decode_transaction_trade_events,
    is_sol_quoted, trade_events_enabled, persist_trade_events,
)


def core_payload(is_buy=True):
    out = bytearray()
    out += bytes([1]) * 32
    out += struct.pack("<QQB", 100_000_000, 3_000_000_000_000, int(is_buy))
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


def transaction(data, *, failed=False, inner=True):
    event_ix = {"programId": PUMP_PROGRAM_ID, "accounts": [], "data": b58encode(data)}
    outer_ix = {"programId": PUMP_PROGRAM_ID, "accounts": [], "data": b58encode(b"not-event")}
    meta = {"err": {"InstructionError": [0, "Custom"]} if failed else None,
            "innerInstructions": [{"index": 0, "instructions": [event_ix]}] if inner else []}
    return {"result": {"slot": 7, "meta": meta,
        "transaction": {"message": {"accountKeys": [PUMP_PROGRAM_ID],
                                    "instructions": [outer_ix]}}}}


class PumpTradeEventTests(unittest.TestCase):
    def test_core_fields_decode_without_rpc_or_tail_assumptions(self):
        event = decode_trade_event_payload(core_payload())
        self.assertEqual(event["sol_amount"], 100_000_000)
        self.assertEqual(event["fee_basis_points"], 95)
        self.assertEqual(event["creator_fee_basis_points"], 30)
        self.assertIsNone(event["block0_fee"])
        self.assertTrue(is_sol_quoted(event))

    def test_inner_event_only_and_execution_ordinal(self):
        raw = EVENT_IX_TAG + TRADE_EVENT_DISCRIMINATOR + core_payload()
        events = decode_transaction_trade_events(transaction(raw))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["event_index"], 1)
        self.assertEqual(events[0]["outer_instruction_index"], 0)
        self.assertEqual(events[0]["inner_instruction_index"], 0)

    def test_failed_transactions_and_outer_lookalikes_are_ignored(self):
        raw = EVENT_IX_TAG + TRADE_EVENT_DISCRIMINATOR + core_payload()
        self.assertEqual(decode_transaction_trade_events(transaction(raw, failed=True)), [])
        self.assertEqual(decode_transaction_trade_events(transaction(raw, inner=False)), [])

    def test_malformed_core_and_boolean_fail_closed(self):
        with self.assertRaises(TradeEventError):
            decode_trade_event_payload(core_payload()[:-1])
        bad = bytearray(core_payload())
        bad[48] = 2
        with self.assertRaises(TradeEventError):
            decode_trade_event_payload(bytes(bad))

    def test_tail_block0_fee_is_preserved(self):
        tail = bytes([1]) + struct.pack("<QQQ", 1, 2, 3)
        tail += struct.pack("<q", 1_765_000_001)
        name = b"buy"
        tail += struct.pack("<I", len(name)) + name + bytes([0])
        tail += struct.pack("<QQQQ", 0, 0, 0, 0)
        tail += struct.pack("<I", 0)
        tail += bytes([0]) * 32
        tail += struct.pack("<QQQQQQQQ", 1, 2, 3, 4, 5, 6, 7, 8)
        event = decode_trade_event_payload(core_payload() + tail)
        self.assertEqual(event["block0_fee"], 8)
        self.assertEqual(event["ix_name"], "buy")

    def test_persistence_flag_is_opt_in_and_strict(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertFalse(trade_events_enabled())
        with patch.dict("os.environ", {"COLLECTOR_PERSIST_TRADE_EVENTS": "true"}):
            self.assertTrue(trade_events_enabled())
        with patch.dict("os.environ", {"COLLECTOR_PERSIST_TRADE_EVENTS": "sometimes"}):
            with self.assertRaises(RuntimeError):
                trade_events_enabled()



class PumpTradeEventPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_persistence_carries_verified_transaction_index(self):
        raw = EVENT_IX_TAG + TRADE_EVENT_DISCRIMINATOR + core_payload()
        calls = []

        class Transaction:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class Connection:
            def transaction(self):
                return Transaction()
            async def execute(self, sql, *args):
                calls.append((sql, args))
                return "INSERT 0 1"

        class Acquire:
            async def __aenter__(self):
                return Connection()
            async def __aexit__(self, *args):
                return False

        class Pool:
            def acquire(self):
                return Acquire()

        received = datetime.now(timezone.utc)
        inserted = await persist_trade_events(
            Pool(), "publicnode", "signature", 7, None, received,
            transaction(raw), transaction_index=11,
        )
        self.assertEqual(inserted, 1)
        self.assertEqual(len(calls), 1)
        sql, args = calls[0]
        self.assertIn("transaction_index", sql)
        self.assertIn("fee_recipient", sql)
        self.assertEqual(args[7], b58encode(bytes([3]) * 32))
        self.assertIn("DO UPDATE", sql)
        self.assertIn("collector_pump_trade_events.transaction_index IS NULL", sql)
        self.assertEqual(args[4], 11)

    async def test_invalid_transaction_index_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "trade_event_transaction_index_invalid"):
            await persist_trade_events(
                object(), "publicnode", "signature", 7, None,
                datetime.now(timezone.utc), {}, transaction_index=-1,
            )

if __name__ == "__main__":
    unittest.main()
