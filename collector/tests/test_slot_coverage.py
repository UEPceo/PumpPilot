import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import slot_coverage
from collector.slot_coverage import (
    BACKFILL_SQL,
    PAIRS_LOAD_SQL,
    PAIRS_PERSIST_SQL,
    SELECTION_SQL,
    block_evidence,
    cover_slot,
    load_persisted_pairs,
    prioritize_slots,
    recheck_pairs,
)


PROGRAM = "PumpProgram1111111111111111111111111111111111"


def transaction(signature, account_keys, *, loaded=None, meta=True):
    tx_meta = {}
    if loaded is not None:
        tx_meta["loadedAddresses"] = loaded
    return {
        "transaction": {
            "signatures": [signature],
            "message": {"accountKeys": account_keys},
        },
        "meta": tx_meta if meta else None,
    }


class SlotCoverageEvidenceTests(unittest.TestCase):
    def test_uncovered_slots_are_prioritized_and_completed_slots_rotate(self):
        from datetime import datetime, timezone, timedelta
        now = datetime.now(timezone.utc)
        slots = [100, 101, 102, 103]
        rows = [
            {"slot": 100, "complete": True, "last_seen_at": now},
            {"slot": 101, "complete": False, "last_seen_at": now},
            {"slot": 102, "complete": True, "last_seen_at": now - timedelta(minutes=5)},
        ]
        self.assertEqual(prioritize_slots(slots, rows), [103, 101, 102, 100])

    def test_extracts_watched_program_pairs_from_static_keys(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", [PROGRAM, "wallet"])],
        }
        evidence = block_evidence(block, {PROGRAM})
        self.assertIsNotNone(evidence)
        self.assertEqual(evidence["blockhash"], "hash-a")
        self.assertEqual(evidence["parent_slot"], 99)
        self.assertEqual(evidence["signatures"], frozenset({"sig-a"}))
        self.assertEqual(evidence["watched_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_includes_loaded_addresses_for_versioned_transactions(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction(
                "sig-a", ["wallet"],
                loaded={"writable": [PROGRAM], "readonly": []},
            )],
        }
        evidence = block_evidence(block, {PROGRAM})
        self.assertEqual(evidence["watched_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_missing_transaction_metadata_fails_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", [PROGRAM], meta=False)],
        }
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_versioned_transaction_without_loaded_addresses_fails_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", ["wallet"])],
        }
        block["transactions"][0]["transaction"]["message"]["addressTableLookups"] = [
            {"accountKey": "lookup-table"}
        ]
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_duplicate_signatures_fail_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [
                transaction("sig-a", [PROGRAM]),
                transaction("sig-a", ["wallet"]),
            ],
        }
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_mint_pairs_only_include_transactions_touching_the_mint(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [
                transaction("sig-a", [PROGRAM, "MintA"]),
                transaction("sig-b", [PROGRAM, "MintB"]),
                transaction("sig-c", ["MintA", "wallet"]),
            ],
        }
        evidence = block_evidence(block, {PROGRAM}, mint="MintA")
        self.assertEqual(
            evidence["watched_pairs"],
            frozenset({("sig-a", PROGRAM), ("sig-b", PROGRAM)}),
        )
        self.assertEqual(
            evidence["mint_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_empty_valid_block_has_empty_watched_set(self):
        block = {"blockhash": "hash-a", "parentSlot": 99, "transactions": []}
        evidence = block_evidence(block, {PROGRAM})
        self.assertIsNotNone(evidence)
        self.assertEqual(evidence["watched_pairs"], frozenset())


class FakeConn:
    def __init__(self, terminal_count=0, persisted_pairs=None):
        self.executed = []
        self.terminal_count = terminal_count
        # Simulates collector_mint_slot_pairs across a restart: pairs
        # persisted by cover_slot/recheck are what load returns.
        self.persisted_pairs = list(persisted_pairs or [])

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        if "collector_mint_slot_pairs" in sql and "INSERT" in sql:
            for signature, program in zip(args[2], args[3]):
                pair = (signature, program)
                if pair not in self.persisted_pairs:
                    self.persisted_pairs.append(pair)
        return "INSERT 0 1"

    async def fetch(self, sql, *args):
        assert "collector_mint_slot_pairs" in sql
        return [
            {"signature": signature, "program_id": program}
            for signature, program in self.persisted_pairs
        ]

    async def fetchval(self, sql, *args):
        return self.terminal_count


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Ctx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Ctx()


def mint_block():
    return {
        "blockhash": "hash-a",
        "parentSlot": 99,
        "transactions": [
            transaction("sig-a", [PROGRAM, "MintA"]),
            transaction("sig-b", [PROGRAM, "MintB"]),
        ],
    }


PROVIDERS = [SimpleNamespace(provider_id="prov-a"),
             SimpleNamespace(provider_id="prov-b")]


class SlotCoverageSqlShapeTests(unittest.TestCase):
    def test_selection_sql_avoids_reserved_offset_alias(self):
        # OFFSET is reserved in PostgreSQL; AS o(offset) killed every
        # production cycle with PostgresSyntaxError (2026-12-17).
        self.assertNotIn("o.offset", SELECTION_SQL)
        self.assertNotIn("(offset)", SELECTION_SQL)
        self.assertIn("o(slot_offset)", SELECTION_SQL)
        self.assertIn("collector_mint_slot_coverage", SELECTION_SQL)
        # Maturity-reachable awaiting before young awaiting, after
        # the hot priority: getBlock budget goes to mints that can
        # validate inside the hot lease (2026-12-18).
        self.assertIn("c.candles_1m_count>=35", SELECTION_SQL)
        order = SELECTION_SQL[SELECTION_SQL.index("ORDER BY priority,"):]
        self.assertLess(order.index("c.candles_1m_count>=35"),
                        order.index("cov.last_seen_at"))

    def test_selection_backs_off_archival_dead_slots(self):
        self.assertIn("cov.gap_reason='block_unavailable'", SELECTION_SQL)
        self.assertIn("interval '30 minutes'", SELECTION_SQL)

    def test_backfill_only_revives_stale_non_terminal_rows(self):
        self.assertIn("received_at=now()", BACKFILL_SQL)
        self.assertIn("'pending','transaction_unavailable'", BACKFILL_SQL)
        self.assertIn("retry_exhausted=FALSE", BACKFILL_SQL)
        self.assertIn("decode_attempts < 20", BACKFILL_SQL)


class CoverSlotTests(unittest.IsolatedAsyncioTestCase):
    async def test_block_unavailable_persists_gap_and_returns_no_pairs(self):
        conn = FakeConn()
        with patch.object(slot_coverage, "_get_block",
                          new=AsyncMock(return_value=None)):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA")
        self.assertIsNone(result)
        persist = [args for sql, args in conn.executed
                   if "collector_mint_slot_coverage" in sql]
        self.assertEqual(len(persist), 1)
        self.assertEqual(persist[0][3], False)
        self.assertEqual(persist[0][4], "block_unavailable")

    async def test_waiting_on_decode_returns_dual_verified_pairs(self):
        conn = FakeConn(terminal_count=0)
        with patch.object(slot_coverage, "_get_block",
                          new=AsyncMock(return_value=mint_block())):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA")
        self.assertEqual(result, frozenset({("sig-a", PROGRAM)}))
        backfills = [sql for sql, _ in conn.executed
                     if "collector_raw_notifications" in sql]
        self.assertEqual(len(backfills), 1)

    async def test_terminal_pairs_complete_and_return_none(self):
        # One mint pair x two providers = 2 terminal rows required.
        conn = FakeConn(terminal_count=2)
        with patch.object(slot_coverage, "_get_block",
                          new=AsyncMock(return_value=mint_block())):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA")
        self.assertIsNone(result)
        persist = [args for sql, args in conn.executed
                   if "collector_mint_slot_coverage" in sql]
        self.assertEqual(persist[0][3], True)
        self.assertIsNone(persist[0][4])

    async def test_recheck_pairs_is_db_only_and_fail_closed(self):
        pairs = frozenset({("sig-a", PROGRAM)})
        conn = FakeConn(terminal_count=1)  # only one provider terminal
        done = await recheck_pairs(
            FakePool(conn), "MintA", 100, ["prov-a", "prov-b"], pairs)
        self.assertFalse(done)
        persist = [args for sql, args in conn.executed
                   if "collector_mint_slot_coverage" in sql]
        self.assertEqual(persist[0][3], False)

        conn = FakeConn(terminal_count=2)
        done = await recheck_pairs(
            FakePool(conn), "MintA", 100, ["prov-a", "prov-b"], pairs)
        self.assertTrue(done)
        persist = [args for sql, args in conn.executed
                   if "collector_mint_slot_coverage" in sql]
        self.assertEqual(persist[0][3], True)

    async def test_pairs_persist_and_survive_restart_via_db_load(self):
        conn = FakeConn(terminal_count=0)
        with patch.object(slot_coverage, "_get_block",
                          new=AsyncMock(return_value=mint_block())):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA")
        self.assertEqual(result, frozenset({("sig-a", PROGRAM)}))
        persists = [sql for sql, _ in conn.executed
                    if "collector_mint_slot_pairs" in sql]
        self.assertEqual(len(persists), 1)
        # Simulated restart: a fresh pool/conn whose only state is the
        # persisted pair rows rechecks DB-only, no getBlock needed.
        restarted = FakeConn(
            terminal_count=2,
            persisted_pairs=[("sig-a", PROGRAM)])
        loaded = await load_persisted_pairs(
            FakePool(restarted), "MintA", 100)
        self.assertEqual(loaded, frozenset({("sig-a", PROGRAM)}))
        done = await recheck_pairs(
            FakePool(restarted), "MintA", 100,
            ["prov-a", "prov-b"], loaded)
        self.assertTrue(done)

    def test_pairs_sql_is_mint_slot_signature_program_exact(self):
        self.assertIn(
            "ON CONFLICT (mint, slot, signature, program_id)",
            PAIRS_PERSIST_SQL)
        self.assertIn("WHERE mint=$1 AND slot=$2", PAIRS_LOAD_SQL)


if __name__ == "__main__":
    unittest.main()
