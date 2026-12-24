"""Batch 4 excellence (2026-12-23): LIVE RPC pacing inside the shared
ceiling, atomic journal transition+event with prev_hash chain,
single-attribution daily PnL, persisted/stratified decision->intent
latency. No LIVE, no signing, no funds: fakes only.
"""
import asyncio
import base64
import copy
import json
import os
import time
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

os.environ.setdefault("COLLECTOR_RPC_MIN_INTERVAL_SECONDS", "0.05")

from collector import live_rpc
from collector.exit_intents import create_exit_intent
from collector.latency_aggregation import aggregate_decision_to_intent
from collector.live_execution_journal import (
    append_execution_event,
    chain_genesis_hash,
    event_chain_hash,
    event_identity_hash,
    live_daily_realized_pnl_lamports,
    reserve_execution_with_event,
    transition_execution_with_event,
    transition_execution_with_events,
    validate_event,
    verify_event_chain_rows,
    verify_execution_event_chain,
)
from collector.live_rpc import (
    LiveRpcPacingUnavailable,
    RpcEndpoint,
    _rpc,
    broadcast_idempotently,
    live_rpc_pacing,
)
from collector.rpc_rate_limit import reset_provider_rate_limits_for_tests

RPC_A = RpcEndpoint(url="https://a.example", bearer="")
RPC_B = RpcEndpoint(url="https://b.example", bearer="")


class _FakeResponse:
    def __init__(self, payload, status=200, headers=None):
        self._payload = payload
        self.status = status
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        return self._payload


class _FakeSession:
    def __init__(self, payload=None, status=200, headers=None):
        self.payload = payload or {"jsonrpc": "2.0", "id": 1, "result": "ok"}
        self.status = status
        self.headers = headers
        self.posts = []

    def post(self, url, json=None, headers=None):
        self.posts.append((url, json))
        return _FakeResponse(self.payload, self.status, self.headers)


class LiveRpcPacingTests(unittest.IsolatedAsyncioTestCase):
    def test_pacing_classification_prioritizes_inside_ceiling(self):
        for method in ("sendTransaction", "simulateTransaction",
                       "isBlockhashValid"):
            priority, caller, aged = live_rpc_pacing(method)
            self.assertEqual((priority, caller, aged),
                             ("evidence", "live_critical", True), method)
        for method in ("getGenesisHash", "getMultipleAccounts",
                       "getSignatureStatuses", "getBlockHeight", "getSlot"):
            priority, caller, aged = live_rpc_pacing(method)
            self.assertEqual((priority, caller, aged),
                             ("evidence", "live_evidence", False), method)
        self.assertEqual(live_rpc_pacing("getTransaction"),
                         ("background", "live_background", False))
        self.assertEqual(live_rpc_pacing("getFutureMethod")[0], "background")

    async def test_rpc_claims_slot_before_sending(self):
        order = []

        async def fake_wait(url, **kwargs):
            order.append(("wait", url, kwargs))
            return "a.example"

        session = _FakeSession()
        original_post = session.post

        def post(url, json=None, headers=None):
            order.append(("post", url, json["method"]))
            return original_post(url, json=json, headers=headers)

        session.post = post
        with patch.object(live_rpc, "wait_for_rpc_url", fake_wait):
            result = await _rpc(session, RPC_A, "sendTransaction", ["tx"])
        self.assertEqual(result, "ok")
        self.assertEqual(order[0][0], "wait")
        self.assertEqual(order[1][0], "post")
        self.assertEqual(order[0][2], {
            "priority": "evidence", "caller": "live_critical",
            "method": "sendTransaction", "aged": True,
            "deadline_seconds": 20.0,
        })

    async def test_rpc_pacing_failure_never_sends(self):
        session = _FakeSession()
        with patch.object(
                live_rpc, "wait_for_rpc_url",
                new=AsyncMock(side_effect=RuntimeError(
                    "rpc_global_pacing_unavailable"))):
            with self.assertRaises(LiveRpcPacingUnavailable):
                await _rpc(session, RPC_A, "sendTransaction", ["tx"])
        self.assertEqual(session.posts, [])

    async def test_rpc_429_records_shared_cooldown(self):
        session = _FakeSession(status=429, headers={"Retry-After": "30"})
        recorded = []
        with patch.object(live_rpc, "wait_for_rpc_url",
                          new=AsyncMock(return_value="a.example")), \
                patch.object(live_rpc, "record_rpc_rate_limit",
                             lambda url, retry, method=None: recorded.append(
                                 (url, retry, method))):
            with self.assertRaisesRegex(Exception, "live_rpc_http_429"):
                await _rpc(session, RPC_A, "getSlot", [])
        self.assertEqual(recorded, [(RPC_A.url, "30", "getSlot")])

    async def test_real_limiter_spaces_live_calls_per_provider(self):
        reset_provider_rate_limits_for_tests()
        try:
            session = _FakeSession()
            endpoint = RpcEndpoint(url="https://pacing-batch4.example")
            started = time.monotonic()
            await _rpc(session, endpoint, "getSlot", [])
            await _rpc(session, endpoint, "getSlot", [])
            elapsed = time.monotonic() - started
            # Floor test interval is 0.05 s; two grants to one
            # provider cannot land inside one interval.
            self.assertGreaterEqual(elapsed, 0.04)
            self.assertEqual(len(session.posts), 2)
        finally:
            reset_provider_rate_limits_for_tests()

    async def test_broadcast_pacing_failure_is_not_unknown(self):
        from solders.hash import Hash
        from solders.instruction import Instruction
        from solders.keypair import Keypair
        from solders.message import MessageV0
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction

        keypair = Keypair()
        message = MessageV0.try_compile(
            keypair.pubkey(),
            [Instruction(Pubkey.from_string(
                "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"),
                b"batch4", [])],
            [], Hash.default())
        signed = VersionedTransaction(message, [keypair])
        signature = str(signed.signatures[0])
        signed_b64 = base64.b64encode(bytes(signed)).decode("ascii")

        async def fake_rpc(session, endpoint, method, params):
            if method == "isBlockhashValid":
                return {"value": True}
            if method == "getGenesisHash":
                return live_rpc.MAINNET_GENESIS_HASH
            if method == "getSignatureStatuses":
                return {"value": [None]}
            if method == "sendTransaction":
                raise LiveRpcPacingUnavailable("live_rpc_pacing_unavailable")
            raise AssertionError(method)

        with patch.object(live_rpc, "_rpc", fake_rpc), \
                patch.dict(os.environ,
                           {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}):
            with self.assertRaises(LiveRpcPacingUnavailable):
                await broadcast_idempotently(
                    object(), RPC_A, RPC_B, signed_b64, signature,
                    expected_wallet=str(keypair.pubkey()),
                    simulation_evidence={
                        "signature": signature, "signature_verified": True,
                        "rpc_a": {"slot": 100}, "rpc_b": {"slot": 101},
                    },
                    execution_status="simulated",
                    confirm_live_execution=True)


class _FakeJournalConn:
    """Minimal transactional stand-in interpreting the journal SQL."""

    def __init__(self, execution_id):
        self.execution_id = execution_id
        self.row = {
            "execution_id": execution_id, "status": "planned",
            "signature": None, "unsigned_transaction_sha256": None,
            "signed_transaction_sha256": None, "final_evidence": {},
            "failure_code": None,
        }
        self.events = []
        self.reserved_request = None
        self.fail_event_insert = False

    @asynccontextmanager
    async def transaction(self):
        snapshot = (copy.deepcopy(self.row), copy.deepcopy(self.events),
                    copy.deepcopy(self.reserved_request))
        try:
            yield
        except Exception:
            self.row, self.events, self.reserved_request = snapshot
            raise

    async def fetchval(self, query, *args):
        if "INSERT INTO live_executions" in query:
            if self.reserved_request is not None:
                return None
            self.reserved_request = args
            return args[0]
        raise AssertionError(query)

    async def fetchrow(self, query, *args):
        if "WHERE idempotency_key=$1" in query:
            request = self.reserved_request
            return {
                "execution_id": request[0], "idempotency_key": request[1],
                "account_id": request[2], "cluster": "mainnet-beta",
                "wallet": request[3], "venue": request[4], "leg": request[5],
                "pool": request[6], "input_mint": request[7],
                "output_mint": request[8], "input_amount_raw": request[9],
                "minimum_output_raw": request[10],
                "closes_execution_id": request[11], "status": "planned",
                "request_evidence": json.loads(request[12]),
            }
        if "FROM live_executions WHERE execution_id=$1 FOR UPDATE" in query:
            if "SELECT execution_id FROM" in query:
                return {"execution_id": self.execution_id}
            return dict(self.row)
        if "FROM live_execution_events" in query and "event_hash=$2" in query:
            for event in self.events:
                if event["event_hash"] == args[1]:
                    return dict(event)
            return None
        if "ORDER BY event_id DESC" in query:
            if not self.events:
                return None
            last = self.events[-1]
            return {"event_hash": last["event_hash"],
                    "chain_hash": last["chain_hash"]}
        raise AssertionError(query)

    async def fetch(self, query, *args):
        assert "FROM live_execution_events" in query
        return [dict(event) for event in self.events]

    async def execute(self, query, *args):
        if "UPDATE live_executions SET status=$2" in query:
            self.row["status"] = args[1]
            if args[2] is not None:
                self.row["signature"] = args[2]
            if args[3] is not None:
                self.row["unsigned_transaction_sha256"] = args[3]
            if args[4] is not None:
                self.row["signed_transaction_sha256"] = args[4]
            evidence = json.loads(args[5])
            if evidence:
                self.row["final_evidence"] = evidence
            self.row["failure_code"] = args[6]
            return "UPDATE 1"
        if "INSERT INTO live_execution_events" in query:
            if self.fail_event_insert:
                raise RuntimeError("simulated_event_insert_failure")
            (execution_id, event_hash, prev_hash, chain_hash, event_type,
             provider, signature, slot, payload) = args
            if any(e["event_hash"] == event_hash for e in self.events):
                return "INSERT 0 0"
            self.events.append({
                "event_id": len(self.events) + 1,
                "execution_id": execution_id, "event_hash": event_hash,
                "prev_hash": prev_hash, "chain_hash": chain_hash,
                "event_type": event_type, "provider": provider,
                "signature": signature, "slot": slot,
                "payload": json.loads(payload),
            })
            return "INSERT 0 1"
        raise AssertionError(query)


class JournalChainAtomicityTests(unittest.IsolatedAsyncioTestCase):
    async def test_appended_events_form_verifiable_chain(self):
        eid = uuid4()
        conn = _FakeJournalConn(eid)
        await append_execution_event(conn, eid, "plan_reserved", "live_runner",
                                     {"leg": "buy"})
        await append_execution_event(conn, eid, "gate_passed", "live_gate",
                                     {"phase": "planned"})
        # Idempotent replay dedupes instead of forking the chain.
        await append_execution_event(conn, eid, "gate_passed", "live_gate",
                                     {"phase": "planned"})
        self.assertEqual(len(conn.events), 2)
        self.assertEqual(conn.events[0]["prev_hash"], chain_genesis_hash(eid))
        self.assertEqual(conn.events[1]["prev_hash"],
                         conn.events[0]["chain_hash"])
        result = await verify_execution_event_chain(conn, eid)
        self.assertTrue(result["valid"], result)
        self.assertEqual(result["chained_count"], 2)
        self.assertEqual(result["head_chain_hash"],
                         conn.events[-1]["chain_hash"])

    async def test_tampered_payload_breaks_chain(self):
        eid = uuid4()
        conn = _FakeJournalConn(eid)
        await append_execution_event(conn, eid, "gate_passed", "live_gate",
                                     {"phase": "planned", "amount": 100.0})
        rows = copy.deepcopy(conn.events)
        # JSONB number normalization (100.0 -> 100) must still verify.
        rows[0]["payload"]["amount"] = 100
        self.assertTrue(verify_event_chain_rows(eid, rows)["valid"])
        rows[0]["payload"]["amount"] = 101
        result = verify_event_chain_rows(eid, rows)
        self.assertFalse(result["valid"])
        self.assertEqual(result["broken_at_event_id"], 1)

    async def test_legacy_prefix_anchors_first_chained_event(self):
        eid = uuid4()
        legacy_hash = event_identity_hash("plan_reserved", "live_runner",
                                          {"leg": "buy"})
        payload = {"phase": "planned"}
        chained_hash = event_identity_hash("gate_passed", "live_gate", payload)
        rows = [
            {"event_id": 1, "event_hash": legacy_hash, "prev_hash": None,
             "chain_hash": None, "event_type": "plan_reserved",
             "provider": "live_runner", "signature": None, "slot": None,
             "payload": {"leg": "buy"}},
            {"event_id": 2, "event_hash": chained_hash,
             "prev_hash": legacy_hash,
             "chain_hash": event_chain_hash(
                 eid, legacy_hash, chained_hash, "gate_passed", "live_gate",
                 payload),
             "event_type": "gate_passed", "provider": "live_gate",
             "signature": None, "slot": None, "payload": payload},
        ]
        result = verify_event_chain_rows(eid, rows)
        self.assertTrue(result["valid"], result)
        self.assertEqual((result["legacy_count"], result["chained_count"]),
                         (1, 1))
        rows[1]["prev_hash"] = chain_genesis_hash(eid)
        self.assertFalse(verify_event_chain_rows(eid, rows)["valid"])

    async def test_transition_and_events_commit_or_roll_back_together(self):
        eid = uuid4()
        conn = _FakeJournalConn(eid)
        conn.row["status"] = "broadcast"
        conn.fail_event_insert = True
        with self.assertRaisesRegex(RuntimeError, "simulated_event_insert"):
            await transition_execution_with_events(
                conn, eid, "broadcast", "failed",
                [{"event_type": "provider_finalized", "provider": "rpc_a",
                  "payload": {"slot": 10}, "signature": "sig", "slot": 10},
                 {"event_type": "execution_failed", "provider": "dual_rpc",
                  "payload": {"attempt_status": "confirmed_failure"},
                  "signature": "sig", "slot": 10}],
                failure_code="live_onchain_transaction_failed")
        # Neither the status nor any event survived the failure.
        self.assertEqual(conn.row["status"], "broadcast")
        self.assertEqual(conn.events, [])

        conn.fail_event_insert = False
        result = await transition_execution_with_events(
            conn, eid, "broadcast", "failed",
            [{"event_type": "provider_finalized", "provider": "rpc_a",
              "payload": {"slot": 10}, "signature": "sig", "slot": 10},
             {"event_type": "execution_failed", "provider": "dual_rpc",
              "payload": {"attempt_status": "confirmed_failure"},
              "signature": "sig", "slot": 10}],
            failure_code="live_onchain_transaction_failed")
        self.assertEqual(result, "failed")
        self.assertEqual(conn.row["status"], "failed")
        self.assertEqual([e["event_type"] for e in conn.events],
                         ["provider_finalized", "execution_failed"])
        self.assertTrue(
            (await verify_execution_event_chain(conn, eid))["valid"])

    async def test_replay_heals_either_legacy_partial_state(self):
        eid = uuid4()
        conn = _FakeJournalConn(eid)
        # Legacy crash: status advanced, event missing.
        conn.row["status"] = "signed"
        await transition_execution_with_event(
            conn, eid, "planned", "signed",
            event_type="turnkey_signed", provider="turnkey",
            payload={"cluster": "mainnet-beta"}, event_signature="sig")
        self.assertEqual([e["event_type"] for e in conn.events],
                         ["turnkey_signed"])
        # Legacy crash: event present, status not advanced.
        conn2 = _FakeJournalConn(eid)
        await append_execution_event(
            conn2, eid, "turnkey_signed", "turnkey",
            {"cluster": "mainnet-beta"}, signature="sig")
        await transition_execution_with_event(
            conn2, eid, "planned", "signed",
            event_type="turnkey_signed", provider="turnkey",
            payload={"cluster": "mainnet-beta"}, event_signature="sig")
        self.assertEqual(conn2.row["status"], "signed")
        self.assertEqual(len(conn2.events), 1)

    async def test_reserve_with_event_is_atomic_and_replay_safe(self):
        eid = uuid4()
        conn = _FakeJournalConn(eid)
        request = {
            "execution_id": str(eid),
            "idempotency_key": f"live-batch4-{uuid4()}",
            "account_id": str(uuid4()), "cluster": "mainnet-beta",
            "wallet": "W" * 44, "venue": "jupiter", "leg": "buy",
            "pool": "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
            "input_mint": "So11111111111111111111111111111111111111112",
            "output_mint": "M" * 44, "input_amount_raw": "1000000",
            "minimum_output_raw": "900000",
            "request_evidence": {"decision_digest": "a" * 64},
        }
        # reserve_execution_with_event runs in the caller's transaction.
        async with conn.transaction():
            reservation = await reserve_execution_with_event(conn, request)
        self.assertFalse(reservation["idempotent_replay"])
        self.assertEqual([e["event_type"] for e in conn.events],
                         ["plan_reserved"])
        self.assertEqual(conn.events[0]["prev_hash"], chain_genesis_hash(eid))
        async with conn.transaction():
            replay = await reserve_execution_with_event(conn, request)
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(len(conn.events), 1)

    def test_unsigned_simulation_event_type_is_allowed(self):
        validate_event("unsigned_dual_simulation_passed", "dual_rpc",
                       {"signature_verified": False})


class DailyPnlAttributionTests(unittest.IsolatedAsyncioTestCase):
    async def test_attempt_costs_attributed_exactly_once(self):
        queries = []

        class Conn:
            async def fetchval(self, query, *args):
                queries.append(query)
                if "status IN ('unknown'" in query:
                    return False
                if "all_in_cost_complete" in query:
                    return False
                if "missing" in query or "actual_output_amount_raw' IS NULL" in query:
                    return False
                if "closed_trade_executions" in query:
                    return 13000
                return -100000

        pnl = await live_daily_realized_pnl_lamports(
            Conn(), str(uuid4()),
            day_start=datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0))
        self.assertEqual(pnl, -113000)
        costs_query = next(q for q in queries
                           if "closed_trade_executions" in q)
        # Round-trip legs count on close day; only landed FAILED
        # attempts count by creation day. The old predicate counted a
        # reconciled BUY on both days.
        self.assertIn("execution_id IN (SELECT execution_id "
                      "FROM closed_trade_executions)", costs_query)
        self.assertIn("execution.status='failed'", costs_query)
        self.assertIn("execution.created_at >= $2", costs_query)
        self.assertNotIn(
            "execution.created_at >= $2\n               OR execution.execution_id",
            costs_query)


class DecisionToIntentLatencyTests(unittest.IsolatedAsyncioTestCase):
    def test_stratified_aggregation_counts_missing_not_zero(self):
        result = aggregate_decision_to_intent([
            {"decision_to_intent_ms": 10, "intent_kind": "entry",
             "route_venue": "pump", "strategy_action": "EnterPaper"},
            {"decision_to_intent_ms": 30, "intent_kind": "entry",
             "route_venue": "pumpswap", "strategy_action": "EnterPaper"},
            {"decision_to_intent_ms": 90, "intent_kind": "exit",
             "reason": "stop_loss"},
            {"decision_to_intent_ms": None, "intent_kind": "entry"},
            {"decision_to_intent_ms": -5, "intent_kind": "exit"},
            {"decision_to_intent_ms": "fast", "intent_kind": "exit"},
        ])
        self.assertEqual(result["sample_count"], 3)
        self.assertEqual(result["overall"]["p50"], 30)
        self.assertEqual(result["strata"]["intent_kind"]["entry"]["p50"], 10)
        self.assertEqual(result["strata"]["route_venue"]["pump"]["max"], 10)
        self.assertEqual(result["strata"]["reason"]["stop_loss"]["p50"], 90)
        self.assertEqual(result["exclusions"]["decision_to_intent_missing"], 1)
        self.assertEqual(result["exclusions"]["decision_to_intent_invalid"], 2)

    async def test_exit_intent_persists_decision_latency(self):
        captured = {}

        class Conn:
            async def fetchrow(self, query, *args):
                captured["query"] = query
                captured["args"] = args
                return {
                    "account_id": args[1], "position_id": args[2],
                    "requested_fraction": Decimal("1"),
                    "decision_observed_at_ms": args[7],
                    "decision_to_intent_ms": args[8],
                }

        account_id = uuid4()
        row = await create_exit_intent(
            Conn(), exit_intent_id="exit-1", account_id=account_id,
            position_id="pos-1", mint="M" * 44, reason="take_profit",
            requested_fraction=Decimal("1"), idempotency_key="exit-key-1",
            decision_observed_at_ms=1_700_000_000_000,
            decision_to_intent_ms=42)
        self.assertIn("decision_observed_at_ms,decision_to_intent_ms",
                      captured["query"])
        self.assertEqual(captured["args"][7:], (1_700_000_000_000, 42))
        self.assertEqual(row["decision_to_intent_ms"], 42)

        # Implausible telemetry stores NULLs and never blocks the exit.
        row = await create_exit_intent(
            Conn(), exit_intent_id="exit-2", account_id=account_id,
            position_id="pos-1", mint="M" * 44, reason="take_profit",
            requested_fraction=Decimal("1"), idempotency_key="exit-key-2",
            decision_observed_at_ms=-1, decision_to_intent_ms=999_999_999)
        self.assertEqual(captured["args"][7:], (None, None))
        self.assertIsNone(row["decision_to_intent_ms"])


class Migration146Tests(unittest.TestCase):
    def test_migration_146_chain_latency_and_event_type(self):
        path = (Path(__file__).resolve().parents[1] / "migrations"
                / "146_live_journal_chain_decision_latency.sql")
        sql = path.read_text()
        self.assertIn("prev_hash", sql)
        self.assertIn("chain_hash", sql)
        self.assertIn("live_execution_events_prev_hash_unique", sql)
        self.assertIn("unsigned_dual_simulation_passed", sql)
        self.assertIn("paper_localnet_candidate_intents", sql)
        self.assertIn("paper_exit_intents", sql)
        self.assertIn("decision_to_intent_ms", sql)


if __name__ == "__main__":
    unittest.main()
