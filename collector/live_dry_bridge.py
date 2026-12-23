"""LIVE dry-run bridge: decision -> durable planned intent -> gates
-> terminal dry stop, never signing (2026-12-23 batch 6).

This module rehearses the exact LIVE intent path with the signer
and broadcast physically absent: it imports no signer, no sender
and no RPC client, and its terminal transition is
``planned -> failed`` with ``failure_code='dry_run_terminal'``.
Flag ``PUMPPILOT_LIVE_DRY_BRIDGE_ENABLED`` defaults off and no
Compose service runs it; wiring a caller is a separate reviewed
step that still cannot sign through this module.

Order is deliberate and mirrors the real runner's durability
contract:

1. The decision is sealed into ``request_evidence``
   (``dry_run=true``, bridge version, decision id/time, unsigned
   plan digest) and reserved idempotently as a ``planned``
   execution *before* any quote/gate work, so an exit intent is
   durable before a sell quote exists and a crash leaves a
   recoverable planned row, not a lost decision.
2. The unsigned plan digest is bound to the reservation.
3. Gates run in order: kill switch, LIVE gate/risk state,
   preflight. The default preflight gate fails closed
   (``dry_preflight_not_configured``): the real preflight is a
   network/Jupiter path and is deliberately not wired here; a
   caller may inject an async preflight callable.
4. Terminal dry stop before signing, with the gate verdict and
   decision->intent latency in the chained journal event.

Recovery (``recover_dry_intents``) lists sealed dry executions
left ``planned``/``unknown`` by a crash and terminally retires
the planned ones without any rebroadcast; ``unknown`` rows are
reported and left untouched for operator review. It only ever
touches rows carrying the dry seal.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
import uuid
from typing import Any, Awaitable, Callable

from .live_execution_journal import (
    reserve_execution_with_event, transition_execution_with_event,
    validate_execution_request,
)
from .live_gates import evaluate_live_gate, load_live_gate_state

LOG = logging.getLogger("pumppilot.live_dry_bridge")

DRY_BRIDGE_FLAG = "PUMPPILOT_LIVE_DRY_BRIDGE_ENABLED"
DRY_BRIDGE_VERSION = "live_dry_bridge_v1"
DRY_TERMINAL_FAILURE_CODE = "dry_run_terminal"
DRY_RECOVERY_FAILURE_CODE = "dry_run_recovered_no_rebroadcast"
_PROVIDER = "live_dry_bridge"
# Deterministic execution ids: replaying the same decision (same
# idempotency key) reserves the same execution instead of a second.
_EXECUTION_NAMESPACE = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")


def dry_bridge_enabled(environ: dict | None = None) -> bool:
    env = os.environ if environ is None else environ
    return str(env.get(DRY_BRIDGE_FLAG, "")).strip().lower() in {
        "true", "1"}


def _plan_digest(unsigned_plan: dict) -> str:
    canonical = json.dumps(
        unsigned_plan, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def build_dry_request(decision: dict) -> dict:
    """Seal a decision into an idempotent planned-execution request.

    ``decision``: {decision_id, decided_at_ms, idempotency_key,
    account_id, wallet, venue, leg, pool, input_mint, output_mint,
    input_amount_raw, minimum_output_raw, unsigned_plan,
    closes_execution_id?}. The unsigned plan is digested, never
    stored verbatim and never signed.
    """
    if not isinstance(decision, dict):
        raise ValueError("live_dry_decision_shape_invalid")
    unsigned_plan = decision.get("unsigned_plan")
    if not isinstance(unsigned_plan, dict) or not unsigned_plan:
        raise ValueError("live_dry_unsigned_plan_required")
    decided_at_ms = decision.get("decided_at_ms")
    if (isinstance(decided_at_ms, bool)
            or not isinstance(decided_at_ms, int) or decided_at_ms <= 0):
        raise ValueError("live_dry_decided_at_ms_invalid")
    decision_id = decision.get("decision_id")
    if not isinstance(decision_id, str) or not 1 <= len(decision_id) <= 128:
        raise ValueError("live_dry_decision_id_invalid")
    idempotency_key = decision.get("idempotency_key")
    if not isinstance(idempotency_key, str) or not idempotency_key:
        raise ValueError("live_dry_idempotency_key_required")
    request = {
        "execution_id": str(uuid.uuid5(
            _EXECUTION_NAMESPACE, f"{DRY_BRIDGE_VERSION}:{idempotency_key}")),
        "idempotency_key": idempotency_key,
        "account_id": decision.get("account_id"),
        "cluster": "mainnet-beta",
        "wallet": decision.get("wallet"),
        "venue": decision.get("venue"),
        "leg": decision.get("leg"),
        "pool": decision.get("pool"),
        "input_mint": decision.get("input_mint"),
        "output_mint": decision.get("output_mint"),
        "input_amount_raw": decision.get("input_amount_raw"),
        "minimum_output_raw": decision.get("minimum_output_raw"),
        "request_evidence": {
            "dry_run": True,
            "bridge": DRY_BRIDGE_VERSION,
            "decision_id": decision_id,
            "decided_at_ms": decided_at_ms,
            "unsigned_plan_sha256": _plan_digest(unsigned_plan),
            "signing_performed": False,
            "broadcast_performed": False,
        },
    }
    if decision.get("closes_execution_id") is not None:
        request["closes_execution_id"] = decision["closes_execution_id"]
    return validate_execution_request(request)


async def _kill_switch_gate(conn, _request: dict) -> dict:
    row = await conn.fetchrow(
        "SELECT engaged,reason FROM live_kill_switch WHERE switch_id=1")
    if row is None:
        return {"gate": "kill_switch", "passed": False,
                "reason": "live_kill_switch_missing"}
    engaged = bool(row["engaged"])
    return {"gate": "kill_switch", "passed": not engaged,
            "reason": ("live_gate_kill_switch_engaged" if engaged
                       else "kill_switch_released")}


async def _risk_gate(conn, request: dict) -> dict:
    state = await load_live_gate_state(conn, str(request["account_id"]))
    verdict = evaluate_live_gate(state)
    return {"gate": "live_risk", "passed": bool(verdict["allowed"]),
            "reason": verdict["reason"], "checks": verdict["checks"]}


async def _preflight_not_configured(_conn, _request: dict) -> dict:
    # Fail closed: no network preflight is wired into the dry
    # bridge, so an unconfigured bridge can never report a pass.
    return {"gate": "preflight", "passed": False,
            "reason": "dry_preflight_not_configured"}


GateCallable = Callable[[Any, dict], Awaitable[dict]]


async def run_dry_bridge(
    conn, decision: dict, *, environ: dict | None = None,
    preflight_gate: GateCallable | None = None,
    kill_switch_gate: GateCallable | None = None,
    risk_gate: GateCallable | None = None,
    now_ms: Callable[[], int] | None = None,
) -> dict:
    """Reserve, gate and terminally stop one dry intent.

    Returns a verdict dict; when the flag is off it touches no
    database state at all. Gate denial still terminally stops the
    intent (the rehearsal is complete either way) and the verdict
    names the first denying gate.
    """
    if not dry_bridge_enabled(environ):
        return {"status": "disabled", "dry_run": True,
                "signing_performed": False, "broadcast_performed": False}
    clock = now_ms or (lambda: int(time.time() * 1000))
    request = build_dry_request(decision)
    execution_id = uuid.UUID(request["execution_id"])
    decided_at_ms = request["request_evidence"]["decided_at_ms"]

    async with conn.transaction():
        reservation = await reserve_execution_with_event(
            conn, request, provider=_PROVIDER)
    reserved_at_ms = clock()
    decision_to_intent_ms = max(0, reserved_at_ms - decided_at_ms)
    if reservation["status"] != "planned":
        # Idempotent replay of an already-terminal dry intent:
        # return the sealed verdict shape without re-running gates
        # or attempting a second terminal transition.
        return {
            "status": "dry_terminal",
            "dry_run": True,
            "execution_id": str(execution_id),
            "idempotent_replay": True,
            "gates": [],
            "gates_passed": None,
            "denial_reason": None,
            "decision_to_intent_ms": decision_to_intent_ms,
            "signing_performed": False,
            "broadcast_performed": False,
        }

    gates = []
    for gate_fn in (kill_switch_gate or _kill_switch_gate,
                    risk_gate or _risk_gate,
                    preflight_gate or _preflight_not_configured):
        verdict = await gate_fn(conn, request)
        gates.append(verdict)
        if not verdict.get("passed"):
            break
    gates_passed = all(gate.get("passed") for gate in gates)
    denial = next((gate for gate in gates if not gate.get("passed")), None)

    payload = {
        "dry_run": True,
        "bridge": DRY_BRIDGE_VERSION,
        "decision_id": request["request_evidence"]["decision_id"],
        "unsigned_plan_sha256":
            request["request_evidence"]["unsigned_plan_sha256"],
        "decision_to_intent_ms": decision_to_intent_ms,
        "gates": [{"gate": gate.get("gate"),
                   "passed": bool(gate.get("passed")),
                   "reason": gate.get("reason")} for gate in gates],
        "terminal": "dry_run_stop_before_signing",
        "signing_performed": False,
        "broadcast_performed": False,
    }
    # Terminal dry stop: planned -> failed, chained event in the
    # same transaction. There is no signer/broadcast call after
    # this point because there is none in this module at all.
    await transition_execution_with_event(
        conn, execution_id, "planned", "failed",
        event_type="gate_passed" if gates_passed else "gate_denied",
        provider=_PROVIDER, payload=payload,
        unsigned_hash=request["request_evidence"]["unsigned_plan_sha256"],
        final_evidence=payload,
        failure_code=DRY_TERMINAL_FAILURE_CODE)
    LOG.info(
        "live_dry_bridge_terminal execution_id=%s leg=%s "
        "gates_passed=%s denial=%s decision_to_intent_ms=%s "
        "idempotent_replay=%s",
        execution_id, request["leg"], gates_passed,
        denial.get("reason") if denial else "-",
        decision_to_intent_ms, reservation["idempotent_replay"])
    return {
        "status": "dry_terminal",
        "dry_run": True,
        "execution_id": str(execution_id),
        "idempotent_replay": reservation["idempotent_replay"],
        "gates": gates,
        "gates_passed": gates_passed,
        "denial_reason": denial.get("reason") if denial else None,
        "decision_to_intent_ms": decision_to_intent_ms,
        "signing_performed": False,
        "broadcast_performed": False,
    }


async def recover_dry_intents(conn, *, limit: int = 100) -> dict:
    """Retire crash-orphaned sealed dry intents; never rebroadcast.

    ``planned`` dry rows are terminally failed with a recovery
    event; ``unknown`` dry rows are reported and left untouched
    (their state is genuinely unknown and an operator must look).
    Rows without the dry seal are never selected.
    """
    if not 1 <= limit <= 500:
        raise ValueError("live_dry_recovery_limit_out_of_range")
    rows = await conn.fetch(
        """SELECT execution_id,status,leg
           FROM live_executions
           WHERE status IN ('planned','unknown')
             AND request_evidence->>'dry_run' = 'true'
             AND request_evidence->>'bridge' = $1
           ORDER BY created_at ASC LIMIT $2""",
        DRY_BRIDGE_VERSION, limit)
    recovered, unknown = [], []
    for row in rows:
        execution_id = row["execution_id"]
        if row["status"] == "unknown":
            unknown.append(str(execution_id))
            continue
        payload = {
            "dry_run": True,
            "bridge": DRY_BRIDGE_VERSION,
            "terminal": "dry_run_recovered_no_rebroadcast",
            "signing_performed": False,
            "broadcast_performed": False,
        }
        await transition_execution_with_event(
            conn, uuid.UUID(str(execution_id)), "planned", "failed",
            event_type="recovery_observed", provider=_PROVIDER,
            payload=payload, final_evidence=payload,
            failure_code=DRY_RECOVERY_FAILURE_CODE)
        recovered.append(str(execution_id))
    if recovered or unknown:
        LOG.warning(
            "live_dry_bridge_recovery recovered_planned=%s unknown=%s",
            len(recovered), len(unknown))
    return {"recovered_planned": recovered, "unknown": unknown,
            "broadcast_performed": False}
