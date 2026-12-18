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
    normalize_fallback_providers,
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

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False
        return _Tx()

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
        if "collector_holder_provider_usage" in sql:
            return 0
        if "retry_exhausted" in sql:
            return getattr(self, "exhausted_count", 0)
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
                        order.index("c.preselection_score"))
        # Grouped by mint after priority/maturity: score picks the
        # mint, mint+slot keep its three launch slots in one batch.
        self.assertLess(order.index("c.preselection_score DESC NULLS LAST"),
                        order.index("c.mint ASC"))
        self.assertLess(order.index("c.mint ASC"), order.index("slot ASC"))
        self.assertIn("AS maturity_reachable", SELECTION_SQL)

    def test_selection_backs_off_archival_dead_slots(self):
        self.assertIn("interval '30 minutes'", SELECTION_SQL)
        # NULL-safe backoff (2026-12-18): NOT(cov.gap_reason=... AND
        # ...) over the LEFT JOIN excluded every mint without a
        # coverage row (hot 6/6, selection 0).
        self.assertIn("COALESCE(cov.gap_reason, '') IN",
                      SELECTION_SQL)
        self.assertIn("'block_unavailable'", SELECTION_SQL)
        self.assertIn("COALESCE(cov.last_seen_at,", SELECTION_SQL)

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


FALLBACK_D = ("orbitflare", "https://orbit.example/rpc", "orbitflare")
FALLBACK_C = ("alchemy", "https://alchemy.example/rpc", "alchemy")


def _persist_args(conn):
    return [args for sql, args in conn.executed
            if "collector_mint_slot_coverage" in sql]


class FallbackWitnessTests(unittest.IsolatedAsyncioTestCase):
    def test_normalize_fallback_providers_fail_closed(self):
        items = [
            FALLBACK_D,
            ("prov-a", "https://a.example", "orbitflare"),  # A/B collision
            ("orbitflare", "https://dup.example", "orbitflare"),  # dup
            ("insecure", "http://x.example", "orbitflare"),
            SimpleNamespace(provider_id="alchemy",
                            http_url="https://alchemy.example",
                            kind="alchemy", bearer_token=None),
            (None, "https://x.example", "orbitflare"),
        ]
        normalized = normalize_fallback_providers(items, ["prov-a", "prov-b"])
        self.assertEqual([item.provider_id for item in normalized],
                         ["orbitflare", "alchemy"])
        self.assertEqual(normalized[0].kind, "orbitflare")

    async def test_fallback_witness_completes_with_real_observed_by(self):
        # A archival-dead, B serves, D witnesses alongside B. Terminal
        # proof still needs 1 pair x A/B = 2 rows.
        conn = FakeConn(terminal_count=2)
        calls = []

        async def fake_get_block(session, provider, slot, caller="slot_coverage", priority="background"):
            calls.append((provider.provider_id, caller))
            if provider.provider_id == "prov-a":
                return None, "rpc_-32004"
            return mint_block(), None

        with patch.object(slot_coverage, "_get_block", new=fake_get_block):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA", fallback_providers=[FALLBACK_D, FALLBACK_C])
        self.assertIsNone(result)
        # D tried once, C never (D returned a block).
        self.assertEqual([c for c in calls if c[0] == "orbitflare"],
                         [("orbitflare", "slot_coverage_fallback")])
        self.assertNotIn("alchemy", [c[0] for c in calls])
        persist = _persist_args(conn)
        self.assertEqual(persist[0][2], ["prov-b", "orbitflare"])
        self.assertEqual(persist[0][3], True)
        # Charged once against the shared holders usage counter.
        usage = [args for sql, args in conn.executed
                 if "collector_holder_provider_usage" in sql and "INSERT" in sql]
        self.assertEqual(len(usage), 1)
        self.assertEqual(usage[0][1], "getBlock")
        # Backfill stays on the A/B decode pair.
        backfill = [args for sql, args in conn.executed
                    if "collector_raw_notifications" in sql]
        self.assertEqual(backfill[0][3], ["prov-a", "prov-b"])

    async def test_fallback_disagreement_never_shops_for_agreement(self):
        conn = FakeConn(terminal_count=2)
        other = mint_block()
        other["blockhash"] = "hash-other"
        calls = []

        async def fake_get_block(session, provider, slot, caller="slot_coverage", priority="background"):
            calls.append(provider.provider_id)
            if provider.provider_id == "prov-a":
                return None, "http_403"
            if provider.provider_id == "orbitflare":
                return other, None
            return mint_block(), None

        with patch.object(slot_coverage, "_get_block", new=fake_get_block):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA", fallback_providers=[FALLBACK_D, FALLBACK_C])
        self.assertIsNone(result)
        self.assertNotIn("alchemy", calls)
        persist = _persist_args(conn)
        self.assertEqual(persist[0][3], False)
        self.assertEqual(persist[0][4], "provider_block_disagreement")
        self.assertEqual(persist[0][2], ["prov-b", "orbitflare"])

    async def test_c_tried_only_when_d_fails_to_return_block(self):
        conn = FakeConn(terminal_count=2)
        calls = []

        async def fake_get_block(session, provider, slot, caller="slot_coverage", priority="background"):
            calls.append(provider.provider_id)
            if provider.provider_id in ("prov-a", "orbitflare"):
                return None, "transport"
            return mint_block(), None

        with patch.object(slot_coverage, "_get_block", new=fake_get_block):
            await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA", fallback_providers=[FALLBACK_D, FALLBACK_C])
        self.assertEqual(calls.count("orbitflare"), 1)
        self.assertEqual(calls.count("alchemy"), 1)
        self.assertEqual(_persist_args(conn)[0][2], ["prov-b", "alchemy"])

    async def test_no_fallback_when_both_ab_fail_or_not_allowed(self):
        for fallback_allowed, side in (
                (True, (None, "transport")),
                (False, None)):
            conn = FakeConn()
            calls = []

            async def fake_get_block(session, provider, slot,
                                     caller="slot_coverage",
                                     priority="background"):
                calls.append(provider.provider_id)
                if provider.provider_id == "prov-b" and side is None:
                    return mint_block(), None
                return None, "http_429"

            with patch.object(slot_coverage, "_get_block", new=fake_get_block):
                result = await cover_slot(
                    FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                    mint="MintA", fallback_providers=[FALLBACK_D],
                    fallback_allowed=fallback_allowed)
            self.assertIsNone(result)
            self.assertNotIn("orbitflare", calls)
            persist = _persist_args(conn)
            self.assertEqual(persist[0][4], "block_unavailable")

    async def test_fallback_budget_exhausted_makes_no_call(self):
        conn = FakeConn()
        calls = []

        async def fake_get_block(session, provider, slot, caller="slot_coverage", priority="background"):
            calls.append(provider.provider_id)
            if provider.provider_id == "prov-a":
                return None, "rpc_-32004"
            return mint_block(), None

        with patch.object(slot_coverage, "_get_block", new=fake_get_block), \
                patch("collector.holder_samples._charge_holder_budget",
                      new=AsyncMock(return_value=False)):
            result = await cover_slot(
                FakePool(conn), None, PROVIDERS, 100, {PROGRAM},
                mint="MintA", fallback_providers=[FALLBACK_D])
        self.assertIsNone(result)
        self.assertNotIn("orbitflare", calls)
        persist = _persist_args(conn)
        self.assertEqual(persist[0][4], "block_unavailable")
        # Only the survivor witnessed anything.
        self.assertEqual(persist[0][2], ["prov-b"])

    async def test_recheck_preserves_fallback_witnesses(self):
        pairs = frozenset({("sig-a", PROGRAM)})
        conn = FakeConn(terminal_count=2,
                        persisted_pairs=[("sig-a", PROGRAM)])
        conn.fetchval = AsyncMock(side_effect=[["prov-b", "orbitflare"], 2])
        done = await recheck_pairs(
            FakePool(conn), "MintA", 100, ["prov-a", "prov-b"], pairs)
        self.assertTrue(done)
        persist = _persist_args(conn)
        self.assertEqual(persist[0][2], ["prov-b", "orbitflare"])
        self.assertEqual(persist[0][3], True)


class _FakeContent:
    def __init__(self, body):
        self._body = body

    async def iter_chunked(self, _size):
        yield self._body


class _FakeResponse:
    def __init__(self, status=200, body=b"{}", headers=None,
                 content_length=None):
        self.status = status
        self.headers = headers or {}
        self.content_length = content_length
        self.content = _FakeContent(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeSession:
    def __init__(self, response=None, exc=None):
        self._response = response
        self._exc = exc

    def post(self, url, json=None, headers=None):
        if self._exc is not None:
            raise self._exc
        return self._response


class GetBlockReasonTests(unittest.IsolatedAsyncioTestCase):
    async def _reason(self, session):
        provider = SimpleNamespace(
            provider_id="prov-a", http_url="https://a.example",
            bearer_token=None)
        with patch.object(slot_coverage, "wait_for_provider_slot",
                          new=AsyncMock()):
            return await slot_coverage._get_block(session, provider, 100)

    async def test_classified_failure_reasons(self):
        import asyncio as _asyncio
        import json as _json

        block, reason = await self._reason(_FakeSession(
            _FakeResponse(status=429, headers={"Retry-After": "30"})))
        self.assertEqual((block, reason), (None, "http_429"))

        block, reason = await self._reason(_FakeSession(
            _FakeResponse(status=403)))
        self.assertEqual(reason, "http_403")

        body = _json.dumps(
            {"error": {"code": -32004, "message": "x"}}).encode()
        block, reason = await self._reason(_FakeSession(
            _FakeResponse(body=body)))
        self.assertEqual(reason, "rpc_-32004")

        body = _json.dumps({"result": None}).encode()
        block, reason = await self._reason(_FakeSession(
            _FakeResponse(body=body)))
        self.assertEqual(reason, "rpc_null_result")

        block, reason = await self._reason(_FakeSession(
            _FakeResponse(body=b"not json")))
        self.assertEqual(reason, "shape")

        block, reason = await self._reason(_FakeSession(
            _FakeResponse(content_length=slot_coverage.MAX_RESPONSE_BYTES + 1)))
        self.assertEqual(reason, "response_cap")

        block, reason = await self._reason(_FakeSession(
            exc=_asyncio.TimeoutError()))
        self.assertEqual(reason, "timeout")

        import aiohttp
        block, reason = await self._reason(_FakeSession(
            exc=aiohttp.ClientConnectionError("down")))
        self.assertEqual(reason, "transport")

        body = _json.dumps({"result": mint_block()}).encode()
        block, reason = await self._reason(_FakeSession(
            _FakeResponse(body=body)))
        self.assertIsNone(reason)
        self.assertEqual(block["blockhash"], "hash-a")


if __name__ == "__main__":
    unittest.main()

# CI retrigger: Android job flaky, no Android changes in this PR.
