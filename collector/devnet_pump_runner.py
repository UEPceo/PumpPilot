"""Opt-in Devnet-only Pump/PumpSwap execution; no Mainnet or PAPER side effects."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
from typing import Any
from uuid import UUID

import aiohttp

from .devnet_orca_execution import (
    DEVNET_GENESIS_HASH, DevnetOrcaExecutionError,
    _rpc, _validate_rpc_pair, _signature_status,
    verify_signed_transaction_pair, simulate_signed_on_two_rpcs,
    wait_finalized_on_two_rpcs, fetch_finalized_transaction_pair,
    reconcile_dual_finalized_swaps, observe_signature_on_two_rpcs,
)
from .devnet_pump_journal import (
    append_execution_event, load_execution, reserve_execution, transition_execution, validate_request,
)


def _sha256_b64(value: str) -> str:
    return hashlib.sha256(base64.b64decode(value, validate=True)).hexdigest()


def _failure_code(exc: Exception) -> str:
    value = str(exc)
    return value if 1 <= len(value) <= 96 and re.fullmatch(r"[a-z0-9_]+", value) else type(exc).__name__.lower()


def _validate_plan(request: dict[str, Any], plan: dict[str, Any]) -> None:
    required = {
        "status", "cluster", "signed", "simulated", "broadcast", "execution_ready",
        "paper_fill_created", "unsigned_transaction_base64", "wallet", "market_address",
        "mint", "quote_mint", "venue", "leg", "instruction_amount_raw",
        "instruction_limit_raw", "input_mint", "output_mint", "input_amount_raw",
        "minimum_output_raw",
    }
    if not isinstance(plan, dict) or not required.issubset(plan):
        raise ValueError("devnet_pump_unsigned_plan_incomplete")
    if (plan["cluster"] != "devnet" or plan["status"] != "unsigned_dual_rpc_simulated_plan"
            or plan["signed"] is not False or plan["simulated"] is not True
            or plan["broadcast"] is not False or plan["execution_ready"] is not False
            or plan["paper_fill_created"] is not False):
        raise ValueError("devnet_pump_plan_state_contract_invalid")
    if (plan["wallet"] != request["wallet"]
            or plan["market_address"] != request["market_address"]
            or plan["mint"] != request["mint"]
            or plan["quote_mint"] != request["quote_mint"]
            or plan["venue"] != request["venue"] or plan["leg"] != request["leg"]
            or str(plan["input_amount_raw"]) != str(request["input_amount_raw"])
            or str(plan["minimum_output_raw"]) != str(request["minimum_output_raw"])):
        raise ValueError("devnet_pump_plan_request_binding_mismatch")
    expected_input = plan["quote_mint"] if plan["leg"] == "buy" else plan["mint"]
    expected_output = plan["mint"] if plan["leg"] == "buy" else plan["quote_mint"]
    if plan["input_mint"] != expected_input or plan["output_mint"] != expected_output:
        raise ValueError("devnet_pump_plan_trade_direction_mismatch")
    if plan["venue"] not in {"pump", "pumpswap"} or plan["leg"] not in {"buy", "sell"}:
        raise ValueError("devnet_pump_plan_venue_or_leg_invalid")
    for key in ("instruction_amount_raw", "instruction_limit_raw", "input_amount_raw", "minimum_output_raw"):
        value = plan[key]
        if isinstance(value, bool) or not str(value).isdigit() or int(value) <= 0:
            raise ValueError("devnet_pump_plan_amount_invalid")
    if not isinstance(plan["unsigned_transaction_base64"], str) or not plan["unsigned_transaction_base64"]:
        raise ValueError("devnet_pump_unsigned_transaction_missing")


async def _broadcast_once(
    session: aiohttp.ClientSession, rpc_a: str, rpc_b: str, signed_b64: str,
    signature: str, *, wallet: str, simulation: dict[str, Any],
    confirm_devnet_execution: bool,
) -> dict[str, Any]:
    from solders.transaction import VersionedTransaction
    _validate_rpc_pair(rpc_a, rpc_b)
    if simulation.get("signature") != signature or simulation.get("signature_verified") is not True:
        raise DevnetOrcaExecutionError("devnet_pump_dual_simulation_binding_invalid")
    if confirm_devnet_execution is not True:
        raise DevnetOrcaExecutionError("devnet_pump_explicit_confirmation_required")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED", "").strip().lower() != "true":
        raise DevnetOrcaExecutionError("devnet_pump_broadcast_not_approved")
    try:
        raw = base64.b64decode(signed_b64, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise DevnetOrcaExecutionError("devnet_pump_signed_transaction_invalid") from None
    if (not tx.signatures or str(tx.signatures[0]) != signature
            or not tx.message.account_keys or str(tx.message.account_keys[0]) != wallet
            or tx.message.header.num_required_signatures != 1):
        raise DevnetOrcaExecutionError("devnet_pump_signed_transaction_binding_mismatch")
    valid_a, valid_b, genesis_a, genesis_b = await asyncio.gather(
        _rpc(session, rpc_a, "isBlockhashValid", [str(tx.message.recent_blockhash), {"commitment": "confirmed"}]),
        _rpc(session, rpc_b, "isBlockhashValid", [str(tx.message.recent_blockhash), {"commitment": "confirmed"}]),
        _rpc(session, rpc_a, "getGenesisHash", []),
        _rpc(session, rpc_b, "getGenesisHash", []),
    )
    if genesis_a != DEVNET_GENESIS_HASH or genesis_b != DEVNET_GENESIS_HASH:
        raise DevnetOrcaExecutionError("devnet_pump_genesis_mismatch")
    if valid_a.get("value") is not True or valid_b.get("value") is not True:
        raise DevnetOrcaExecutionError("devnet_pump_blockhash_not_valid")
    status_a, status_b = await asyncio.gather(
        _signature_status(session, rpc_a, signature),
        _signature_status(session, rpc_b, signature),
    )
    if status_a is not None or status_b is not None:
        return {"status": "already_submitted", "signature": signature, "broadcasted_now": False}
    try:
        returned = await _rpc(session, rpc_a, "sendTransaction", [signed_b64, {
            "encoding": "base64", "skipPreflight": False,
            "preflightCommitment": "confirmed", "maxRetries": 0,
        }])
    except Exception:
        observed = await asyncio.gather(
            _signature_status(session, rpc_a, signature),
            _signature_status(session, rpc_b, signature),
        )
        if any(value is not None for value in observed):
            return {"status": "submission_observed_after_transport_error",
                    "signature": signature, "broadcasted_now": False}
        raise DevnetOrcaExecutionError("devnet_pump_broadcast_unknown_do_not_retry") from None
    if returned != signature:
        raise DevnetOrcaExecutionError("devnet_pump_broadcast_signature_mismatch")
    return {"status": "broadcast_accepted", "signature": signature, "broadcasted_now": True}


async def execute_devnet_pump_swap(
    conn, *, request: dict[str, Any], unsigned_plan: dict[str, Any],
    expected_account_id: str, rpc_a: str, rpc_b: str,
    confirm_devnet_execution: bool = False,
) -> dict[str, Any]:
    """Sign, dual-simulate, submit once only after two explicit gates, and reconcile."""
    validate_request(request)
    _validate_plan(request, unsigned_plan)
    _validate_rpc_pair(rpc_a, rpc_b)
    reservation = await reserve_execution(conn, request)
    execution_id = UUID(str(request["execution_id"]))
    phase = reservation["status"]
    if phase != "planned":
        return {"status": "existing_execution_requires_read_only_recovery",
                "execution_id": str(execution_id), "stored_status": phase,
                "broadcasted": False}
    unsigned_b64 = unsigned_plan["unsigned_transaction_base64"]
    unsigned_hash = _sha256_b64(unsigned_b64)
    signature = None
    try:
        from .turnkey_signer import sign_devnet_pump_transaction
        signed_result = await sign_devnet_pump_transaction(
            unsigned_b64, expected_account_id=expected_account_id,
            expected_public_key=unsigned_plan["wallet"],
            expected_mint=unsigned_plan["mint"],
            expected_quote_mint=unsigned_plan["quote_mint"],
            expected_curve_or_pool=unsigned_plan["market_address"],
            expected_amount=unsigned_plan["instruction_amount_raw"],
            expected_limit_amount=unsigned_plan["instruction_limit_raw"],
            venue=unsigned_plan["venue"], leg=unsigned_plan["leg"],
        )
        signed_b64 = signed_result["signed_transaction"]
        signature = verify_signed_transaction_pair(unsigned_b64, signed_b64, unsigned_plan["wallet"])
        signed_hash = _sha256_b64(signed_b64)
        await transition_execution(
            conn, execution_id, "planned", "signed", signature=signature,
            unsigned_hash=unsigned_hash, signed_hash=signed_hash,
        )
        phase = "signed"
        await append_execution_event(
            conn, execution_id, "turnkey_signed", "turnkey",
            {"cluster": "devnet", "venue": unsigned_plan["venue"],
             "signed_hash": signed_hash, "broadcasted": False}, signature=signature,
        )
        timeout = aiohttp.ClientTimeout(total=25)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            simulation = await simulate_signed_on_two_rpcs(session, rpc_a, rpc_b, signed_b64)
            await transition_execution(conn, execution_id, "signed", "simulated")
            phase = "simulated"
            await append_execution_event(
                conn, execution_id, "dual_simulation_passed", "dual_rpc",
                {"rpc_a": simulation["rpc_a"], "rpc_b": simulation["rpc_b"],
                 "signature_verified": True}, signature=signature,
            )
            if confirm_devnet_execution is not True or os.getenv(
                "PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED", ""
            ).strip().lower() != "true":
                return {"status": "awaiting_explicit_devnet_approval",
                        "execution_id": str(execution_id), "signature": signature,
                        "stored_status": "simulated", "broadcasted": False,
                        "required_gates": ["confirm_devnet_execution=true",
                                           "PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED=true"]}
            broadcast = await _broadcast_once(
                session, rpc_a, rpc_b, signed_b64, signature,
                wallet=unsigned_plan["wallet"], simulation=simulation,
                confirm_devnet_execution=confirm_devnet_execution,
            )
            await transition_execution(conn, execution_id, "simulated", "broadcast")
            phase = "broadcast"
            await append_execution_event(
                conn, execution_id, "broadcast_accepted", "rpc_a",
                {"status": broadcast["status"], "broadcasted_now": broadcast["broadcasted_now"]},
                signature=signature,
            )
            await wait_finalized_on_two_rpcs(session, rpc_a, rpc_b, signature)
            tx_a, tx_b = await fetch_finalized_transaction_pair(session, rpc_a, rpc_b, signature)
            reconciled = reconcile_dual_finalized_swaps(
                tx_a, tx_b, expected_signature=signature,
                expected_wallet=unsigned_plan["wallet"],
                input_mint=unsigned_plan["input_mint"],
                output_mint=unsigned_plan["output_mint"],
                input_amount_raw=unsigned_plan["input_amount_raw"],
                minimum_output_raw=unsigned_plan["minimum_output_raw"],
            )
            final = {
                "finalized_slot": reconciled["finalized_slot"],
                "network_fee_lamports": reconciled["network_fee_lamports"],
                "wallet_native_delta_lamports": reconciled["wallet_native_delta_lamports"],
                "input_amount_raw": str(reconciled["input_amount_raw"]),
                "actual_output_amount_raw": str(reconciled["actual_output_amount_raw"]),
                "minimum_output_raw": str(reconciled["minimum_output_raw"]),
                "dual_rpc_reconciled": True,
            }
            await append_execution_event(conn, execution_id, "provider_finalized", "rpc_a",
                                         {"slot": reconciled["finalized_slot"]},
                                         signature=signature, slot=reconciled["finalized_slot"])
            await append_execution_event(conn, execution_id, "provider_finalized", "rpc_b",
                                         {"slot": reconciled["finalized_slot"]},
                                         signature=signature, slot=reconciled["finalized_slot"])
            await transition_execution(conn, execution_id, "broadcast", "finalized",
                                       final_evidence=final)
            phase = "finalized"
            await append_execution_event(conn, execution_id, "balances_reconciled", "dual_rpc",
                                         final, signature=signature, slot=reconciled["finalized_slot"])
            await transition_execution(conn, execution_id, "finalized", "reconciled",
                                       final_evidence=final)
            return {"status": "reconciled", "execution_id": str(execution_id),
                    "signature": signature, "broadcasted": True,
                    "paper_fill_created": False, "live_enabled": False, **reconciled}
    except Exception as exc:
        code = _failure_code(exc)
        if phase in {"planned", "signed", "simulated"}:
            target = "unknown" if code == "devnet_pump_broadcast_unknown_do_not_retry" else "failed"
            try:
                await transition_execution(conn, execution_id, phase, target,
                                           failure_code=code, signature=signature)
                await append_execution_event(
                    conn, execution_id,
                    "recovery_observed" if target == "unknown" else "execution_failed",
                    "runner",
                    {"failure_code": code, "broadcasted": target == "unknown",
                     "retry_forbidden": target == "unknown"}, signature=signature,
                )
            except Exception:
                pass
            if target == "unknown":
                return {"status": "unknown_requires_read_only_recovery",
                        "execution_id": str(execution_id), "signature": signature,
                        "failure_code": code, "broadcasted": "unknown"}
            return {"status": "failed_before_broadcast", "execution_id": str(execution_id),
                    "failure_code": code, "broadcasted": False}
        if phase in {"broadcast", "finalized"}:
            try:
                await transition_execution(conn, execution_id, phase, "unknown",
                                           failure_code=code, signature=signature)
                await append_execution_event(
                    conn, execution_id, "recovery_observed", "runner",
                    {"failure_code": code, "retry_forbidden": True}, signature=signature,
                )
            except Exception:
                pass
            return {"status": "unknown_requires_read_only_recovery",
                    "execution_id": str(execution_id), "signature": signature,
                    "failure_code": code, "broadcasted": "unknown"}
        raise


async def recover_devnet_pump_execution(
    conn, execution_id: UUID, *, rpc_a: str, rpc_b: str,
) -> dict[str, Any]:
    """Read-only recovery: observe both RPCs; this function never signs or broadcasts."""
    _validate_rpc_pair(rpc_a, rpc_b)
    stored = await load_execution(conn, execution_id)
    if stored is None:
        raise ValueError("devnet_pump_execution_not_found")
    signature = stored.get("signature")
    if not signature:
        return {"status": stored["status"], "execution_id": str(execution_id),
                "signature": None, "broadcasted": False, "recovery": "no_signature"}
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        observed = await observe_signature_on_two_rpcs(session, rpc_a, rpc_b, signature)
        return {"status": stored["status"], "execution_id": str(execution_id),
                "signature": signature, "broadcasted": stored["status"] in {
                    "broadcast", "finalized", "reconciled", "unknown"},
                "rpc_observation": observed, "rebroadcasted": False}
