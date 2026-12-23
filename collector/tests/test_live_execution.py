import base64
import hashlib
import os
import asyncio
import unittest
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

from solders.hash import Hash
from solders.instruction import Instruction
from solders.keypair import Keypair
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.live_execution import (
    JUPITER_AGGREGATOR_PROGRAM_ID,
    LiveExecutionError,
    LiveSubmissionPermit,
    _buy_risk_terms,
    _live_risk_pnl_usd,
    _try_record_live_risk_close,
    _validate_unsigned_live_plan,
    execute_live_order,
    recover_live_execution,
    validate_live_submission_receipt,
)
from collector.live_risk import LiveRiskBlocked
from collector.live_execution_journal import validate_status_transition
from collector.live_gates import MAINNET_GENESIS_HASH, LiveGateError, LiveGateState
from collector.live_rpc import MAINNET_GENESIS_HASH as RPC_GENESIS
from collector.live_rpc import RpcEndpoint

SOL = "So11111111111111111111111111111111111111112"
MINT = "M" * 44
WALLET_KEYPAIR = Keypair()
WALLET = str(WALLET_KEYPAIR.pubkey())
ACCOUNT_ID = str(uuid4())
RPC_A = RpcEndpoint(url="https://a.example", bearer="")
RPC_B = RpcEndpoint(url="https://b.example", bearer="")
# LIVE RPC calls now claim shared pacing slots (batch 4); keep the
# test interval at the floor so the fake-RPC suite stays fast. The
# ceiling itself is covered in test_excellence_batch4_2026_12_23.
os.environ.setdefault("COLLECTOR_RPC_MIN_INTERVAL_SECONDS", "0.05")


def _unsigned_memo_b64():
    memo_program = Pubkey.from_string("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")
    message = MessageV0.try_compile(
        WALLET_KEYPAIR.pubkey(), [Instruction(memo_program, b"live-test", [])], [],
        Hash.default(),
    )
    unsigned = VersionedTransaction.populate(message, [Signature.default()])
    return base64.b64encode(bytes(unsigned)).decode("ascii")


def _risk_evidence(**overrides):
    evidence = {
        "decision_digest": "a" * 64,
        "bucket": "regime=2/setup=5",
        "sol_usd_price": "100",
        "sol_usd_observed_at": datetime.now(timezone.utc).isoformat(),
        "sol_usd_source": "test-price-source",
    }
    evidence.update(overrides)
    return evidence


def _buy_request(**overrides):
    request = {
        "execution_id": str(uuid4()),
        "idempotency_key": f"live-test-{uuid4()}",
        "account_id": ACCOUNT_ID,
        "cluster": "mainnet-beta",
        "wallet": WALLET,
        "venue": "jupiter",
        "leg": "buy",
        "pool": JUPITER_AGGREGATOR_PROGRAM_ID,
        "input_mint": SOL,
        "output_mint": MINT,
        "input_amount_raw": "1000000",
        "minimum_output_raw": "900000",
        "request_evidence": _risk_evidence(),
    }
    request.update(overrides)
    return request


def _jupiter_plan(request, *, unsigned_b64=None):
    unsigned_b64 = unsigned_b64 or _unsigned_memo_b64()
    recent_blockhash = str(VersionedTransaction.from_bytes(
        base64.b64decode(unsigned_b64, validate=True)
    ).message.recent_blockhash)
    return {
        "status": "unsigned_live_plan", "cluster": "mainnet-beta",
        "signed": False, "simulated": False, "broadcast": False,
        "execution_ready": False, "paper_fill_created": False,
        "unsigned_transaction_base64": unsigned_b64,
        "wallet": WALLET, "mint": MINT, "quote_mint": SOL,
        "curve_or_pool": JUPITER_AGGREGATOR_PROGRAM_ID, "venue": "jupiter", "leg": "buy",
        "input_mint": SOL, "output_mint": MINT,
        "input_amount_raw": "1000000", "minimum_output_raw": "900000",
        "jupiter_request_id": "req-1", "jupiter_router": "jupiter",
        "jupiter_route_labels": ["Jupiter"],
        "jupiter_out_amount": "950000", "jupiter_min_out_amount": "945250",
        "jupiter_price_impact": "0.1",
        "jupiter_network_fees": {
            "signatureFeeLamports": 5000,
            "prioritizationFeeLamports": 1000,
            "rentFeeLamports": 2039280,
        },
        "jupiter_missing_network_fees": [],
        "last_valid_block_height": 1000,
        "recent_blockhash": recent_blockhash,
        "lookup_table_evidence": [], "transaction_integrity": {},
    }


def _gate_state():
    return LiveGateState(
        account_id=ACCOUNT_ID, mode="armed", cluster="mainnet-beta",
        armed_by_user=True, armed_at="2026-12-09T00:00:00+00:00",
        max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("1"),
        max_open_positions=1, kill_switch_engaged=False, kill_switch_reason=None,
    )


class _MemoryJournal:
    """In-memory stand-in for the live journal functions, same transition graph."""

    def __init__(self):
        self.rows = {}
        self.events = []
        self.risk_opens = []
        self.risk_closes = []

    async def risk_open(self, conn, account_id, **kwargs):
        self.risk_opens.append({"conn": conn, "account_id": account_id, **kwargs})
        return {"status": "opened", "position_id": kwargs["position_id"],
                "position_status": "open"}

    async def risk_close(self, conn, account_id, **kwargs):
        self.risk_closes.append({"conn": conn, "account_id": account_id, **kwargs})
        return {"status": "closed", "events": [], "halted": False}

    async def reserve(self, conn, request):
        key = request["idempotency_key"]
        for row in self.rows.values():
            if row["idempotency_key"] == key:
                return {"execution_id": row["execution_id"], "status": row["status"],
                        "idempotent_replay": True}
        row = {
            "execution_id": request["execution_id"], "idempotency_key": key,
            "account_id": request["account_id"], "cluster": "mainnet-beta",
            "wallet": request["wallet"], "venue": request["venue"], "leg": request["leg"],
            "pool": request["pool"], "input_mint": request["input_mint"],
            "output_mint": request["output_mint"],
            "input_amount_raw": str(request["input_amount_raw"]),
            "minimum_output_raw": str(request["minimum_output_raw"]),
            "closes_execution_id": request.get("closes_execution_id"),
            "status": "planned", "signature": None, "last_valid_block_height": None,
            "recent_blockhash": None, "unsigned_transaction_sha256": None, "signed_transaction_sha256": None,
            "request_evidence": request["request_evidence"], "final_evidence": {},
            "failure_code": None,
        }
        self.rows[row["execution_id"]] = row
        return {"execution_id": row["execution_id"], "status": "planned",
                "idempotent_replay": False}

    async def bind_expiry(self, conn, execution_id, height, recent_blockhash, unsigned_hash):
        row = self.rows[str(execution_id)]
        requested = (height, recent_blockhash, unsigned_hash)
        existing = (
            row["last_valid_block_height"], row["recent_blockhash"],
            row["unsigned_transaction_sha256"],
        )
        if any(value is not None and value != wanted
               for value, wanted in zip(existing, requested)):
            raise RuntimeError("live_execution_transaction_binding_conflict")
        row["last_valid_block_height"] = height
        row["recent_blockhash"] = recent_blockhash
        row["unsigned_transaction_sha256"] = unsigned_hash
        return height

    async def load(self, conn, execution_id):
        row = self.rows.get(str(execution_id))
        return dict(row) if row else None

    async def transition(self, conn, execution_id, expected, nxt, **kwargs):
        validate_status_transition(expected, nxt)
        row = self.rows[str(execution_id)]
        if row["status"] == nxt:
            return row["status"]
        if row["status"] != expected:
            raise RuntimeError("live_execution_status_conflict")
        row["status"] = nxt
        if kwargs.get("signature") is not None:
            row["signature"] = kwargs["signature"]
        if kwargs.get("unsigned_hash") is not None:
            row["unsigned_transaction_sha256"] = kwargs["unsigned_hash"]
        if kwargs.get("signed_hash") is not None:
            row["signed_transaction_sha256"] = kwargs["signed_hash"]
        if kwargs.get("final_evidence"):
            row["final_evidence"] = kwargs["final_evidence"]
        if kwargs.get("failure_code") is not None:
            row["failure_code"] = kwargs["failure_code"]
        return nxt

    async def append_event(self, conn, execution_id, event_type, provider, payload, **kwargs):
        self.events.append({
            "execution_id": str(execution_id), "event_type": event_type,
            "provider": provider, "payload": payload,
            "signature": kwargs.get("signature"), "slot": kwargs.get("slot"),
        })
        return True

    async def reserve_with_event(self, conn, request, **kwargs):
        reservation = await self.reserve(conn, request)
        await self.append_event(
            conn, request["execution_id"], "plan_reserved", "live_runner",
            {"cluster": "mainnet-beta", "leg": request["leg"],
             "venue": request["venue"],
             "closes_execution_id": request.get("closes_execution_id")})
        return reservation

    async def transition_with_events(self, conn, execution_id, expected, nxt,
                                     events, **kwargs):
        result = await self.transition(
            conn, execution_id, expected, nxt, **kwargs)
        for event in events:
            await self.append_event(
                conn, execution_id, event["event_type"], event["provider"],
                event["payload"], signature=event.get("signature"),
                slot=event.get("slot"))
        return result

    async def transition_with_event(self, conn, execution_id, expected, nxt,
                                    *, event_type, provider, payload,
                                    event_signature=None, event_slot=None,
                                    **kwargs):
        return await self.transition_with_events(
            conn, execution_id, expected, nxt,
            [{"event_type": event_type, "provider": provider,
              "payload": payload, "signature": event_signature,
              "slot": event_slot}], **kwargs)


class _FakeRpcResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        return self._payload


class _FakeRpcSession:
    def __init__(self, *, signature, fail_send=False, fail_unsigned_simulation=False):
        self.signature = signature
        self.fail_send = fail_send
        self.fail_unsigned_simulation = fail_unsigned_simulation
        self.sent = False

    def post(self, url, json=None, headers=None):
        method = (json or {}).get("method")
        params = (json or {}).get("params") or []
        if method == "getGenesisHash":
            result = RPC_GENESIS
        elif method == "simulateTransaction":
            is_unsigned = (params[1] or {}).get("sigVerify") is False
            err = {"InstructionError": [0, "Custom"]} if self.fail_unsigned_simulation and is_unsigned else None
            result = {"context": {"slot": 100},
                      "value": {"err": err, "unitsConsumed": 1000}}
        elif method == "isBlockhashValid":
            result = {"value": True}
        elif method == "getSignatureStatuses":
            if self.sent:
                result = {"value": [{"confirmationStatus": "finalized", "slot": 123, "err": None}]}
            else:
                result = {"value": [None]}
        elif method == "sendTransaction":
            if self.fail_send:
                raise RuntimeError("transport down")
            self.sent = True
            result = self.signature
        elif method == "getTransaction":
            result = {
                "slot": 123,
                "transaction": {
                    "signatures": [self.signature],
                    "message": {"accountKeys": [WALLET]},
                },
                "meta": {
                    "err": None, "fee": 5000,
                    "preBalances": [10_000_000_000],
                    "postBalances": [9_998_995_000],
                    "preTokenBalances": [],
                    "postTokenBalances": [{
                        "owner": WALLET, "mint": MINT,
                        "uiTokenAmount": {"amount": "950000"},
                    }],
                },
            }
        else:
            raise AssertionError(f"unexpected method {method}")
        return _FakeRpcResponse({"jsonrpc": "2.0", "id": 1, "result": result})


async def _fake_sign_live_plan(session, *, unsigned_plan, request):
    raw = base64.b64decode(unsigned_plan["unsigned_transaction_base64"], validate=True)
    tx = VersionedTransaction.from_bytes(raw)
    signed = VersionedTransaction(tx.message, [WALLET_KEYPAIR])
    return {
        "signed_transaction": base64.b64encode(bytes(signed)).decode("ascii"),
        "signature": str(signed.signatures[0]),
    }


class LiveSubmissionPermitTests(unittest.TestCase):
    def test_permit_requires_armed_released_and_mainnet_genesis(self):
        permit = LiveSubmissionPermit(
            operator_armed=True, kill_switch_disengaged=True,
            expected_genesis_hash=MAINNET_GENESIS_HASH,
        )
        permit.validate()
        with self.assertRaisesRegex(LiveExecutionError, "not_armed"):
            LiveSubmissionPermit(False, True, MAINNET_GENESIS_HASH).validate()
        with self.assertRaisesRegex(LiveExecutionError, "kill_switch_engaged"):
            LiveSubmissionPermit(True, False, MAINNET_GENESIS_HASH).validate()
        with self.assertRaisesRegex(LiveExecutionError, "genesis_mismatch"):
            LiveSubmissionPermit(True, True, "devnet").validate()

    def test_receipt_validation_binds_digest_signature_and_simulation(self):
        permit = LiveSubmissionPermit(True, True, MAINNET_GENESIS_HASH)
        simulation = {"signature": "1" * 64, "signature_verified": True,
                      "rpc_a": {"slot": 100}, "rpc_b": {"slot": 101}}
        receipt = {"cluster": "mainnet-beta", "message_digest": "a" * 64,
                   "signature": "1" * 64, "accepted": True, "finalized": False}
        validate_live_submission_receipt(
            receipt, expected_message_digest="a" * 64, expected_signature="1" * 64,
            simulation=simulation, permit=permit,
        )
        with self.assertRaisesRegex(LiveExecutionError, "receipt_contract_invalid"):
            validate_live_submission_receipt(
                {**receipt, "cluster": "devnet"}, expected_message_digest="a" * 64,
                expected_signature="1" * 64, simulation=simulation, permit=permit,
            )


class LivePlanValidationTests(unittest.TestCase):
    def test_valid_jupiter_plan_passes_and_mismatches_fail(self):
        request = _buy_request()
        _validate_unsigned_live_plan(_jupiter_plan(request), request)
        with self.assertRaisesRegex(LiveExecutionError, "plan_request_mismatch"):
            _validate_unsigned_live_plan(
                _jupiter_plan(request), _buy_request(input_amount_raw="2000000"))
        with self.assertRaisesRegex(LiveExecutionError, "minimum_output_below_request_floor"):
            plan = _jupiter_plan(request)
            plan["jupiter_min_out_amount"] = "899999"
            _validate_unsigned_live_plan(plan, request)
        with self.assertRaisesRegex(LiveExecutionError, "plan_state_invalid"):
            plan = _jupiter_plan(request)
            plan["signed"] = True
            _validate_unsigned_live_plan(plan, request)


class LiveRunnerTests(unittest.IsolatedAsyncioTestCase):
    @contextmanager
    def _patched(self, journal, *, gate_error=None, open_positions=0, pnl=0):
        patches = [
            patch("collector.live_execution.load_execution", journal.load),
            patch("collector.live_execution.bind_execution_expiry", journal.bind_expiry),
            patch("collector.live_execution.check_dual_rpc_blockhash_expiry",
                  new=AsyncMock(return_value={"checked": True, "remaining_blocks": 100})),
            patch("collector.live_execution.append_execution_event", journal.append_event),
            patch("collector.live_execution.reserve_execution_with_event",
                  journal.reserve_with_event),
            patch("collector.live_execution.transition_execution_with_event",
                  journal.transition_with_event),
            patch("collector.live_execution.transition_execution_with_events",
                  journal.transition_with_events),
            patch("collector.live_execution.count_live_open_positions",
                  new=AsyncMock(return_value=open_positions)),
            patch("collector.live_execution.live_daily_realized_pnl_lamports",
                  new=AsyncMock(return_value=pnl)),
            patch("collector.live_execution._sign_live_plan", _fake_sign_live_plan),
            patch("collector.live_execution.record_live_open_conn", journal.risk_open),
            patch("collector.live_execution.record_live_close_conn", journal.risk_close),
        ]
        if gate_error is not None:
            async def _deny(*args, **kwargs):
                raise gate_error
            patches.append(patch("collector.live_execution.require_live_gate", _deny))
        else:
            patches.append(patch(
                "collector.live_execution.require_live_gate",
                new=AsyncMock(return_value=_gate_state()),
            ))
        with ExitStack() as stack:
            for patcher in patches:
                stack.enter_context(patcher)
            yield

    async def test_happy_path_jupiter_buy_reconciles(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        unsigned = base64.b64decode(plan["unsigned_transaction_base64"], validate=True)
        signed = VersionedTransaction(
            VersionedTransaction.from_bytes(unsigned).message, [WALLET_KEYPAIR])
        signature = str(signed.signatures[0])
        session = _FakeRpcSession(signature=signature)
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self._patched(journal):
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
                )
        self.assertEqual(result["status"], "reconciled")
        self.assertTrue(result["broadcasted"])
        self.assertEqual(result["signature"], signature)
        self.assertEqual(result["actual_output_amount_raw"], 950000)
        self.assertEqual(journal.rows[request["execution_id"]]["status"], "reconciled")
        self.assertEqual(journal.rows[request["execution_id"]]["last_valid_block_height"], 1000)
        self.assertEqual(
            journal.rows[request["execution_id"]]["recent_blockhash"],
            _jupiter_plan(request)["recent_blockhash"],
        )
        self.assertEqual(
            journal.rows[request["execution_id"]]["unsigned_transaction_sha256"],
            hashlib.sha256(base64.b64decode(
                _jupiter_plan(request)["unsigned_transaction_base64"], validate=True,
            )).hexdigest(),
        )
        # USD risk reservation: same conn as the journal, position is
        # the execution, all-in notional (input 1_000_000 + fees
        # 2_045_280 + reserve 10_000 lamports) at $100 = $0.31,
        # bucket carried.
        self.assertEqual(len(journal.risk_opens), 1)
        self.assertEqual(journal.risk_opens[0]["position_id"], request["execution_id"])
        self.assertEqual(journal.risk_opens[0]["bucket"], "regime=2/setup=5")
        self.assertEqual(journal.risk_opens[0]["notional_usd"], Decimal("0.31"))
        self.assertEqual(result["live_risk_notional_usd"], "0.31")
        self.assertEqual(journal.risk_closes, [])
        event_types = [e["event_type"] for e in journal.events]
        for expected in ("gate_passed", "unsigned_dual_simulation_passed", "turnkey_signed",
                         "dual_simulation_passed", "broadcast_accepted",
                         "provider_finalized", "balances_reconciled"):
            self.assertIn(expected, event_types)

    async def test_recovery_retires_planned_unsigned_reservation(self):
        journal = _MemoryJournal()
        request = _buy_request()
        await journal.reserve(None, request)
        row = journal.rows[request["execution_id"]]
        with patch("collector.live_execution.load_execution", journal.load), \
             patch("collector.live_execution.append_execution_event", journal.append_event), \
             patch("collector.live_execution.transition_execution_with_event",
                   journal.transition_with_event), \
             patch("collector.live_execution.transition_execution_with_events",
                   journal.transition_with_events), \
             patch("collector.live_execution.transition_execution_with_event",
                   journal.transition_with_event), \
             patch("collector.live_execution.transition_execution_with_events",
                   journal.transition_with_events):
            result = await recover_live_execution(
                None, UUID(request["execution_id"]),
                rpc_a=RPC_A, rpc_b=RPC_B,
            )
        self.assertEqual(result["status"], "failed_before_signing")
        self.assertEqual(row["status"], "failed")
        self.assertFalse(row["final_evidence"]["signature_persisted"])

    async def test_recovery_seals_not_landed_only_after_dual_rpc_expiry_proof(self):
        journal = _MemoryJournal()
        request = _buy_request()
        await journal.reserve(None, request)
        row = journal.rows[request["execution_id"]]
        row.update({
            "status": "unknown", "signature": "signed-attempt-signature",
            "last_valid_block_height": 500,
            "recent_blockhash": "11111111111111111111111111111111",
        })
        proof_manifest = {
            "slot": 700, "evidence_sha256": "b" * 64,
            "not_landed_proof_sha256": "a" * 64,
            "not_landed_proof": {
                "last_valid_block_height": 500,
                "recent_blockhash": "11111111111111111111111111111111",
            },
        }
        with patch("collector.live_execution.load_execution", journal.load), \
             patch("collector.live_execution.append_execution_event", journal.append_event), \
             patch("collector.live_execution.transition_execution_with_event",
                   journal.transition_with_event), \
             patch("collector.live_execution.transition_execution_with_events",
                   journal.transition_with_events), \
             patch("collector.live_execution.observe_signature_on_two_rpcs",
                   new=AsyncMock(return_value={
                       "rpc_a_observed": False, "rpc_b_observed": False,
                   })), \
             patch("collector.all_in_cost_model.confirm_and_persist_not_landed_attempt",
                   new=AsyncMock(return_value=proof_manifest)) as persist:
            result = await recover_live_execution(
                None, UUID(request["execution_id"]),
                rpc_a=RPC_A, rpc_b=RPC_B, session=object(),
            )
        self.assertEqual(result["status"], "confirmed_not_landed")
        self.assertFalse(result["rebroadcasted"])
        self.assertEqual(row["status"], "failed")
        self.assertTrue(row["final_evidence"]["all_in_cost_complete"])
        persist.assert_awaited_once()
        self.assertEqual(persist.await_args.kwargs["last_valid_block_height"], 500)
        self.assertEqual(persist.await_args.kwargs["recent_blockhash"],
                         "11111111111111111111111111111111")
        self.assertEqual(persist.await_args.kwargs["attempt_id"], request["execution_id"])

    async def test_unsigned_simulation_failure_blocks_before_turnkey_signing(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        session = _FakeRpcSession(signature="1" * 64, fail_unsigned_simulation=True)
        with self._patched(journal):
            with patch("collector.live_execution._sign_live_plan", new_callable=AsyncMock) as signer:
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
                )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_signed_simulation_failed")
        signer.assert_not_awaited()
        self.assertFalse(result["broadcasted"])

    async def test_gate_denial_fails_before_broadcast(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        session = _FakeRpcSession(signature="1" * 64)
        with self._patched(journal, gate_error=LiveGateError("live_gate_kill_switch_engaged")):
            result = await execute_live_order(
                None, request=request, unsigned_plan=plan, session=session,
                rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
            )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_gate_kill_switch_engaged")
        self.assertFalse(result["broadcasted"])
        self.assertEqual(journal.rows[request["execution_id"]]["status"], "failed")
        self.assertIn("gate_denied", [e["event_type"] for e in journal.events])
        self.assertTrue(result["live_risk_reservation_released"])
        self.assertEqual(len(journal.risk_closes), 1)
        self.assertEqual(journal.risk_closes[0]["realized_net_pnl_usd"], Decimal("0"))
        self.assertTrue(
            journal.risk_closes[0]["idempotency_key"].startswith("live-void:"))

    async def test_open_position_limit_blocks_a_new_buy(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        session = _FakeRpcSession(signature="1" * 64)
        with self._patched(journal, open_positions=1):
            result = await execute_live_order(
                None, request=request, unsigned_plan=plan, session=session,
                rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
            )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_open_position_limit_reached")

    async def test_daily_loss_limit_blocks_a_new_buy(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        session = _FakeRpcSession(signature="1" * 64)
        with self._patched(journal, pnl=-1_000_000_000):
            result = await execute_live_order(
                None, request=request, unsigned_plan=plan, session=session,
                rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
            )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_daily_loss_limit_reached")

    async def test_missing_broadcast_approval_waits_without_broadcasting(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        unsigned = base64.b64decode(plan["unsigned_transaction_base64"], validate=True)
        signed = VersionedTransaction(
            VersionedTransaction.from_bytes(unsigned).message, [WALLET_KEYPAIR])
        session = _FakeRpcSession(signature=str(signed.signatures[0]))
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "false"}, clear=False):
            with self._patched(journal):
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=False,
                )
        self.assertEqual(result["status"], "awaiting_manual_live_approval")
        self.assertFalse(result["broadcasted"])
        self.assertFalse(session.sent)
        self.assertEqual(journal.rows[request["execution_id"]]["status"], "simulated")
        self.assertEqual(len(journal.risk_opens), 1)
        self.assertEqual(journal.risk_closes, [])

    async def test_sell_requires_a_reconciled_buy_for_the_exact_quantity(self):
        journal = _MemoryJournal()
        buy_id = str(uuid4())
        request = _buy_request(
            leg="sell", venue="jupiter", input_mint=MINT, output_mint=SOL,
            pool=JUPITER_AGGREGATOR_PROGRAM_ID, closes_execution_id=buy_id,
            input_amount_raw="950000", minimum_output_raw="900000",
        )
        plan = _jupiter_plan(request)
        plan["leg"] = "sell"
        plan["mint"] = MINT
        plan["input_mint"] = MINT
        plan["output_mint"] = SOL
        plan["input_amount_raw"] = "950000"
        session = _FakeRpcSession(signature="1" * 64)
        with patch("collector.live_execution.load_open_buy_for_sell",
                   new=AsyncMock(return_value=None)):
            with self._patched(journal):
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
                )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_sell_buy_not_reconciled")

    async def test_ambiguous_broadcast_becomes_unknown_never_retried(self):
        journal = _MemoryJournal()
        request = _buy_request()
        plan = _jupiter_plan(request)
        unsigned = base64.b64decode(plan["unsigned_transaction_base64"], validate=True)
        signed = VersionedTransaction(
            VersionedTransaction.from_bytes(unsigned).message, [WALLET_KEYPAIR])
        session = _FakeRpcSession(signature=str(signed.signatures[0]), fail_send=True)
        with patch.dict(os.environ, {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self._patched(journal):
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
                )
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(result["broadcasted"], "unknown")
        self.assertEqual(journal.rows[request["execution_id"]]["status"], "unknown")

    async def test_recovery_reconciles_an_observed_broadcast_without_rebroadcast(self):
        journal = _MemoryJournal()
        request = _buy_request()
        unsigned = base64.b64decode(_unsigned_memo_b64(), validate=True)
        signed = VersionedTransaction(
            VersionedTransaction.from_bytes(unsigned).message, [WALLET_KEYPAIR])
        signature = str(signed.signatures[0])
        journal.rows[request["execution_id"]] = {
            "execution_id": request["execution_id"], "idempotency_key": request["idempotency_key"],
            "account_id": ACCOUNT_ID, "cluster": "mainnet-beta", "wallet": WALLET,
            "venue": "jupiter", "leg": "buy", "pool": JUPITER_AGGREGATOR_PROGRAM_ID,
            "input_mint": SOL, "output_mint": MINT, "input_amount_raw": "1000000",
            "minimum_output_raw": "900000", "closes_execution_id": None,
            "status": "broadcast", "signature": signature,
            "unsigned_transaction_sha256": None, "signed_transaction_sha256": None,
            "request_evidence": {}, "final_evidence": {}, "failure_code": None,
        }
        session = _FakeRpcSession(signature=signature)
        session.sent = True
        with self._patched(journal):
            result = await recover_live_execution(
                None, request["execution_id"], rpc_a=RPC_A, rpc_b=RPC_B, session=session,
            )
        self.assertEqual(result["status"], "reconciled")
        self.assertTrue(result["recovered"])
        self.assertFalse(result["rebroadcasted"])
        self.assertEqual(journal.rows[request["execution_id"]]["status"], "reconciled")



class LiveRiskWiringTests(unittest.IsolatedAsyncioTestCase):
    """Frente D: USD limits wired into the executor, mocks only."""

    def _patched(self, journal, **kwargs):
        return LiveRunnerTests()._patched(journal, **kwargs)

    async def test_buy_without_bucket_or_price_refuses_before_journal(self):
        for evidence, code in (
            ({"decision_digest": "a" * 64}, "live_risk_bucket_required"),
            (_risk_evidence(bucket="bad bucket"), "live_risk_bucket_invalid"),
            (_risk_evidence(sol_usd_price=None), "live_sol_usd_price_invalid"),
            ({k: v for k, v in _risk_evidence().items() if k != "sol_usd_price"},
             "live_sol_usd_price_required"),
        ):
            journal = _MemoryJournal()
            request = _buy_request(request_evidence=evidence)
            plan = _jupiter_plan(request)
            session = _FakeRpcSession(signature="1" * 64)
            with self._patched(journal):
                with patch("collector.live_execution._sign_live_plan",
                           new_callable=AsyncMock) as signer:
                    with self.assertRaisesRegex(LiveExecutionError, code):
                        await execute_live_order(
                            None, request=request, unsigned_plan=plan,
                            session=session, rpc_a=RPC_A, rpc_b=RPC_B,
                            confirm_live_execution=True,
                        )
            self.assertEqual(journal.rows, {})
            self.assertEqual(journal.risk_opens, [])
            signer.assert_not_awaited()

    async def test_buy_with_stale_price_fails_and_releases_reservation(self):
        journal = _MemoryJournal()
        stale = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        request = _buy_request(
            request_evidence=_risk_evidence(sol_usd_observed_at=stale))
        plan = _jupiter_plan(request)
        session = _FakeRpcSession(signature="1" * 64)
        with self._patched(journal):
            with patch("collector.live_execution._sign_live_plan",
                       new_callable=AsyncMock) as signer:
                result = await execute_live_order(
                    None, request=request, unsigned_plan=plan, session=session,
                    rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
                )
        self.assertEqual(result["status"], "failed_before_broadcast")
        self.assertEqual(result["failure_code"], "live_sol_usd_price_stale")
        self.assertTrue(result["live_risk_reservation_released"])
        self.assertEqual(len(journal.risk_opens), 1)
        self.assertEqual(len(journal.risk_closes), 1)
        signer.assert_not_awaited()
        self.assertFalse(session.sent)

    async def test_risk_block_or_missing_policy_refuses_before_signing(self):
        for side_effect, code in (
            (LiveRiskBlocked("live_risk_daily_loss_limit"),
             "live_risk_daily_loss_limit"),
            (LiveRiskBlocked("live_risk_max_open_positions"),
             "live_risk_max_open_positions"),
            (ValueError("live_risk_not_initialized"), "live_risk_not_initialized"),
        ):
            journal = _MemoryJournal()
            request = _buy_request()
            plan = _jupiter_plan(request)
            session = _FakeRpcSession(signature="1" * 64)
            with self._patched(journal):
                with patch("collector.live_execution.record_live_open_conn",
                           new=AsyncMock(side_effect=side_effect)), \
                     patch("collector.live_execution._sign_live_plan",
                           new_callable=AsyncMock) as signer:
                    with self.assertRaisesRegex(LiveExecutionError, code):
                        await execute_live_order(
                            None, request=request, unsigned_plan=plan,
                            session=session, rpc_a=RPC_A, rpc_b=RPC_B,
                            confirm_live_execution=True,
                        )
            signer.assert_not_awaited()
            self.assertFalse(session.sent)

    async def test_concurrent_buys_only_one_reserves_and_signs(self):
        journal = _MemoryJournal()
        lock = asyncio.Lock()
        opened = []

        async def one_open_only(conn, account_id, **kwargs):
            async with lock:
                if opened:
                    raise LiveRiskBlocked("live_risk_max_open_positions")
                opened.append(kwargs["position_id"])
                return {"status": "opened",
                        "position_id": kwargs["position_id"],
                        "position_status": "open"}

        async def run_one():
            request = _buy_request()
            plan = _jupiter_plan(request)
            unsigned = base64.b64decode(
                plan["unsigned_transaction_base64"], validate=True)
            signed = VersionedTransaction(
                VersionedTransaction.from_bytes(unsigned).message,
                [WALLET_KEYPAIR])
            session = _FakeRpcSession(signature=str(signed.signatures[0]))
            return await execute_live_order(
                None, request=request, unsigned_plan=plan, session=session,
                rpc_a=RPC_A, rpc_b=RPC_B, confirm_live_execution=True,
            )

        with patch.dict(os.environ,
                        {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self._patched(journal):
                with patch("collector.live_execution.record_live_open_conn",
                           one_open_only):
                    results = await asyncio.gather(
                        run_one(), run_one(), return_exceptions=True)
        reconciled = [r for r in results
                      if isinstance(r, dict) and r["status"] == "reconciled"]
        refused = [r for r in results if isinstance(r, LiveExecutionError)]
        self.assertEqual(len(reconciled), 1)
        self.assertEqual(len(refused), 1)
        self.assertEqual(str(refused[0]), "live_risk_max_open_positions")
        self.assertEqual(len(opened), 1)

    async def test_sell_reconciled_records_usd_risk_close(self):
        journal = _MemoryJournal()
        buy_id = str(uuid4())
        request = _buy_request(
            leg="sell", input_mint=MINT, output_mint=SOL,
            closes_execution_id=buy_id,
            input_amount_raw="950000", minimum_output_raw="900000",
        )
        plan = _jupiter_plan(request)
        plan.update({"leg": "sell", "input_mint": MINT, "output_mint": SOL,
                     "input_amount_raw": "950000"})
        unsigned = base64.b64decode(plan["unsigned_transaction_base64"], validate=True)
        signed = VersionedTransaction(
            VersionedTransaction.from_bytes(unsigned).message, [WALLET_KEYPAIR])
        session = _FakeRpcSession(signature=str(signed.signatures[0]))
        buy = {
            "status": "reconciled", "input_amount_raw": "1000000",
            "final_evidence": {
                "actual_output_amount_raw": "950000",
                "all_in_cost_complete": True,
                "network_fee_lamports": 5000, "jito_tip_paid_lamports": 0,
                "rent_deposit_lamports": 0, "rent_refund_lamports": 0,
            },
        }
        attempt = {
            "attempt_status": "confirmed_success", "finalized_slot": 123,
            "network_fee_lamports": 5000, "jito_tip_paid_lamports": 0,
            "rent_deposit_lamports": 0, "rent_refund_lamports": 0,
            "dual_rpc_reconciled": True,
        }
        reconciled = {
            "finalized_slot": 123, "network_fee_lamports": 5000,
            "wallet_native_delta_lamports": 895000,
            "input_amount_raw": 950000, "actual_output_amount_raw": 900000,
            "minimum_output_raw": 900000,
        }
        with patch.dict(os.environ,
                        {"PUMPPILOT_LIVE_BROADCAST_APPROVED": "true"}, clear=False):
            with self._patched(journal):
                with patch("collector.live_execution.load_open_buy_for_sell",
                           new=AsyncMock(return_value=buy)), \
                     patch("collector.live_execution_journal.is_buy_closed",
                           new=AsyncMock(return_value=False)), \
                     patch("collector.live_execution.reconcile_dual_finalized_attempts",
                           return_value=attempt), \
                     patch("collector.live_execution.reconcile_dual_finalized_swaps",
                           return_value=reconciled), \
                     patch("collector.live_execution._persist_attempt_cost",
                           new=AsyncMock(return_value=True)):
                    result = await execute_live_order(
                        None, request=request, unsigned_plan=plan,
                        session=session, rpc_a=RPC_A, rpc_b=RPC_B,
                        confirm_live_execution=True,
                    )
        self.assertEqual(result["status"], "reconciled")
        self.assertFalse(result["live_risk_close_pending"])
        # 900000 - 1000000 - 5000 - 5000 = -110000 lamports at $100/SOL
        # = -$0.011, floored to -$0.02 (never flattering the ledger).
        self.assertEqual(result["realized_net_pnl_usd"], "-0.02")
        self.assertEqual(len(journal.risk_closes), 1)
        self.assertEqual(journal.risk_closes[0]["position_id"], buy_id)
        self.assertEqual(
            journal.risk_closes[0]["realized_net_pnl_usd"], Decimal("-0.02"))

    async def test_risk_close_pends_without_fresh_price_or_complete_costs(self):
        buy = {
            "input_amount_raw": "100000000",
            "final_evidence": {
                "all_in_cost_complete": True,
                "network_fee_lamports": 5000, "jito_tip_paid_lamports": 0,
                "rent_deposit_lamports": 0, "rent_refund_lamports": 0,
            },
        }
        attempt = {"network_fee_lamports": 5000, "jito_tip_paid_lamports": 0,
                   "rent_deposit_lamports": 0, "rent_refund_lamports": 0}
        request = _buy_request(leg="sell", closes_execution_id=str(uuid4()))
        with patch("collector.live_execution.record_live_close_conn",
                   new_callable=AsyncMock) as close:
            pending = await _try_record_live_risk_close(
                None, request=request, sell_price=None, buy=buy,
                sell_actual_output_raw=90_000_000, sell_attempt=attempt,
                sell_cost_complete=True)
            self.assertTrue(pending["live_risk_close_pending"])
            close.assert_not_awaited()
            pending = await _try_record_live_risk_close(
                None, request=request, sell_price=Decimal("100"), buy=buy,
                sell_actual_output_raw=90_000_000, sell_attempt=attempt,
                sell_cost_complete=False)
            self.assertTrue(pending["live_risk_close_pending"])
            close.assert_not_awaited()

    def test_notional_rounds_up_and_pnl_rounds_down(self):
        terms = _buy_risk_terms(_buy_request(
            input_amount_raw="1",
            request_evidence=_risk_evidence(
                signature_fee_lamports=0, priority_fee_lamports=0,
                rent_fee_lamports=0)))
        self.assertEqual(terms["notional_usd"], Decimal("0.01"))
        # All-in: input + fees + rent + 1% reserve, exact lamports.
        terms = _buy_risk_terms(_buy_request(
            input_amount_raw="1000000",
            request_evidence=_risk_evidence(
                signature_fee_lamports=5000, priority_fee_lamports=1000,
                rent_fee_lamports=2039280)))
        self.assertEqual(terms["all_in_lamports"], 3055280)
        self.assertEqual(terms["reserve_lamports"], 10000)
        self.assertEqual(terms["notional_usd"], Decimal("0.31"))
        # Unknown fees fail closed, never counted as zero.
        with self.assertRaisesRegex(
                LiveExecutionError, "live_all_in_fees_incomplete"):
            _buy_risk_terms(_buy_request())
        self.assertTrue(terms["price_fresh"])
        self.assertEqual(
            _live_risk_pnl_usd(-10_010_000, Decimal("100")), Decimal("-1.01"))
        self.assertEqual(
            _live_risk_pnl_usd(10_010_000, Decimal("100")), Decimal("1.00"))


if __name__ == "__main__":
    unittest.main()


class LivePlanGateTests(unittest.TestCase):
    """50 bps slippage band, impact gate and declared fee caps."""

    def test_slippage_band_above_50bps_rejected(self):
        request = _buy_request()
        plan = _jupiter_plan(request)
        _validate_unsigned_live_plan(plan, request)  # 945250/950000 = 50bps
        plan["jupiter_min_out_amount"] = "945249"
        with self.assertRaisesRegex(
                LiveExecutionError, "live_slippage_band_above_50bps"):
            _validate_unsigned_live_plan(plan, request)

    def test_impact_gate_entry_3_exit_5(self):
        request = _buy_request()
        plan = _jupiter_plan(request)
        plan["jupiter_price_impact"] = "3.0"
        _validate_unsigned_live_plan(plan, request)
        plan["jupiter_price_impact"] = "3.01"
        with self.assertRaisesRegex(
                LiveExecutionError, "live_price_impact_above_gate"):
            _validate_unsigned_live_plan(plan, request)
        plan["jupiter_price_impact"] = None
        with self.assertRaisesRegex(
                LiveExecutionError, "live_price_impact_missing_or_invalid"):
            _validate_unsigned_live_plan(plan, request)

    def test_declared_priority_and_all_in_caps_bind_plan_fees(self):
        plan = _jupiter_plan(_buy_request())
        # Priority 1000 <= cap, all-in 2_045_280 <= cap: passes.
        request = _buy_request(request_evidence=_risk_evidence(
            max_priority_fee_lamports=1000,
            max_all_in_fee_lamports=2045280))
        _validate_unsigned_live_plan(plan, request)
        request = _buy_request(request_evidence=_risk_evidence(
            max_priority_fee_lamports=999))
        with self.assertRaisesRegex(
                LiveExecutionError, "live_priority_fee_above_cap"):
            _validate_unsigned_live_plan(plan, request)
        request = _buy_request(request_evidence=_risk_evidence(
            max_all_in_fee_lamports=2045279))
        with self.assertRaisesRegex(
                LiveExecutionError, "live_all_in_fees_above_cap"):
            _validate_unsigned_live_plan(plan, request)
        # Declared cap with fees absent from the plan fails closed.
        plan = _jupiter_plan(_buy_request())
        del plan["jupiter_network_fees"]
        request = _buy_request(request_evidence=_risk_evidence(
            max_priority_fee_lamports=1000))
        with self.assertRaisesRegex(
                LiveExecutionError, "live_priority_fee_missing_for_cap"):
            _validate_unsigned_live_plan(plan, request)
