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
    observe_signature_on_two_rpcs,
)
from .auth import contains_sensitive_key
from .devnet_pump_journal import (
    append_execution_event, bind_unsigned_plan, load_execution, reserve_execution,
    transition_execution, validate_request,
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
        "minimum_output_raw", "unsigned_simulation",
    }
    if not isinstance(plan, dict) or not required.issubset(plan):
        raise ValueError("devnet_pump_unsigned_plan_incomplete")
    if contains_sensitive_key(plan):
        raise ValueError("devnet_pump_sensitive_plan_fields_rejected")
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
    if plan["quote_mint"] != "So11111111111111111111111111111111111111112":
        raise ValueError("devnet_pump_quote_mint_must_be_wsol")
    if plan["leg"] == "buy":
        if (str(plan["instruction_amount_raw"]) != str(request["minimum_output_raw"])
                or str(plan["instruction_limit_raw"]) != str(request["input_amount_raw"])):
            raise ValueError("devnet_pump_buy_instruction_amount_binding_mismatch")
    else:
        if (str(plan["instruction_amount_raw"]) != str(request["input_amount_raw"])
                or str(plan["instruction_limit_raw"]) != str(request["minimum_output_raw"])):
            raise ValueError("devnet_pump_sell_instruction_amount_binding_mismatch")
    for key in ("instruction_amount_raw", "instruction_limit_raw", "input_amount_raw", "minimum_output_raw"):
        value = plan[key]
        if isinstance(value, bool) or not str(value).isdigit() or int(value) <= 0:
            raise ValueError("devnet_pump_plan_amount_invalid")
    if not isinstance(plan["unsigned_transaction_base64"], str) or not plan["unsigned_transaction_base64"]:
        raise ValueError("devnet_pump_unsigned_transaction_missing")
    sim = plan["unsigned_simulation"]
    if (not isinstance(sim, dict) or sim.get("signature_verified") is not False
            or not isinstance(sim.get("rpc_a"), dict) or not isinstance(sim.get("rpc_b"), dict)):
        raise ValueError("devnet_pump_unsigned_simulation_evidence_missing")
    for provider in ("rpc_a", "rpc_b"):
        evidence = sim[provider]
        if (isinstance(evidence.get("slot"), bool) or not isinstance(evidence.get("slot"), int)
                or evidence["slot"] <= 0 or isinstance(evidence.get("units_consumed"), bool)
                or not isinstance(evidence.get("units_consumed"), int)
                or evidence["units_consumed"] <= 0 or evidence.get("err") is not None):
            raise ValueError("devnet_pump_unsigned_simulation_evidence_invalid")
    if abs(sim["rpc_a"]["slot"] - sim["rpc_b"]["slot"]) > 32:
        raise ValueError("devnet_pump_unsigned_simulation_slot_spread")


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


async def build_and_simulate_devnet_pump_plan(
    *, venue: str, leg: str, accounts: dict[str, str], mint: str, quote_mint: str,
    market_address: str, instruction_amount_raw: int, instruction_limit_raw: int,
    recent_blockhash: str, rpc_a: str, rpc_b: str,
) -> dict[str, Any]:
    """Build and dual-simulate one unsigned Pump swap; never signs or broadcasts."""
    _validate_rpc_pair(rpc_a, rpc_b)
    if venue not in {"pump", "pumpswap"} or leg not in {"buy", "sell"}:
        raise ValueError("devnet_pump_venue_or_leg_invalid")
    if quote_mint != "So11111111111111111111111111111111111111112":
        raise ValueError("devnet_pump_quote_mint_must_be_wsol")
    if (not isinstance(accounts, dict) or accounts.get("user") is None
            or contains_sensitive_key(accounts)):
        raise ValueError("devnet_pump_account_map_invalid_or_sensitive")
    from .pump_instruction_builder import build_unsigned_swap_transaction
    from .devnet_pump_signer_guard import validate_pump_devnet_transaction
    unsigned_b64 = build_unsigned_swap_transaction(
        venue=venue, leg=leg, accounts=accounts,
        amount_raw=instruction_amount_raw, limit_amount_raw=instruction_limit_raw,
        recent_blockhash=recent_blockhash, allow_partial_fill=False,
    )
    wallet = accounts["user"]
    validate_pump_devnet_transaction(
        unsigned_b64, expected_wallet=wallet, expected_mint=mint,
        expected_quote_mint=quote_mint, expected_curve_or_pool=market_address,
        expected_amount=instruction_amount_raw,
        expected_limit_amount=instruction_limit_raw, venue=venue, leg=leg,
    )
    input_mint = quote_mint if leg == "buy" else mint
    output_mint = mint if leg == "buy" else quote_mint
    input_amount = instruction_limit_raw if leg == "buy" else instruction_amount_raw
    minimum_output = instruction_amount_raw if leg == "buy" else instruction_limit_raw
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        genesis_a, genesis_b = await asyncio.gather(
            _rpc(session, rpc_a, "getGenesisHash", []),
            _rpc(session, rpc_b, "getGenesisHash", []),
        )
        if genesis_a != DEVNET_GENESIS_HASH or genesis_b != DEVNET_GENESIS_HASH:
            raise DevnetOrcaExecutionError("devnet_pump_genesis_mismatch")
        sim_a, sim_b = await asyncio.gather(
            _rpc(session, rpc_a, "simulateTransaction", [unsigned_b64, {
                "encoding": "base64", "commitment": "confirmed",
                "sigVerify": False, "replaceRecentBlockhash": False,
            }]),
            _rpc(session, rpc_b, "simulateTransaction", [unsigned_b64, {
                "encoding": "base64", "commitment": "confirmed",
                "sigVerify": False, "replaceRecentBlockhash": False,
            }]),
        )
    def evidence(result: dict[str, Any]) -> dict[str, Any]:
        value = result.get("value") if isinstance(result, dict) else None
        context = result.get("context") if isinstance(result, dict) else None
        slot = context.get("slot") if isinstance(context, dict) else None
        if not isinstance(value, dict) or value.get("err") is not None:
            raise DevnetOrcaExecutionError("devnet_pump_unsigned_simulation_failed")
        units = value.get("unitsConsumed")
        if (isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0
                or isinstance(units, bool) or not isinstance(units, int) or units <= 0):
            raise DevnetOrcaExecutionError("devnet_pump_unsigned_simulation_evidence_invalid")
        return {"slot": slot, "units_consumed": units, "err": None}
    ev_a, ev_b = evidence(sim_a), evidence(sim_b)
    if abs(ev_a["slot"] - ev_b["slot"]) > 32:
        raise DevnetOrcaExecutionError("devnet_pump_unsigned_simulation_slot_spread")
    return {
        "status": "unsigned_dual_rpc_simulated_plan", "cluster": "devnet",
        "signed": False, "simulated": True, "broadcast": False,
        "execution_ready": False, "paper_fill_created": False,
        "unsigned_transaction_base64": unsigned_b64,
        "wallet": wallet, "market_address": market_address,
        "mint": mint, "quote_mint": quote_mint, "venue": venue, "leg": leg,
        "instruction_amount_raw": str(instruction_amount_raw),
        "instruction_limit_raw": str(instruction_limit_raw),
        "input_mint": input_mint, "output_mint": output_mint,
        "input_amount_raw": str(input_amount),
        "minimum_output_raw": str(minimum_output),
        "unsigned_simulation": {"rpc_a": ev_a, "rpc_b": ev_b,
                                "signature_verified": False},
    }


def reconcile_dual_finalized_pump_swaps(
    transaction_a: dict[str, Any], transaction_b: dict[str, Any], *,
    expected_signature: str, expected_wallet: str, leg: str,
    input_mint: str, output_mint: str, input_limit_raw: int | str,
    minimum_output_raw: int | str,
) -> dict[str, Any]:
    """Reconcile Pump exact-output BUY or exact-input SELL from two finalized RPCs."""
    from .devnet_orca_execution import _token_amount_for_owner_mint
    slot_a, slot_b = transaction_a.get("slot"), transaction_b.get("slot")
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
            or slot_a != slot_b):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_slot_disagreement")
    meta_a, meta_b = transaction_a.get("meta") or {}, transaction_b.get("meta") or {}
    for key in ("fee", "preBalances", "postBalances", "preTokenBalances",
                "postTokenBalances", "err"):
        if meta_a.get(key) != meta_b.get(key):
            raise DevnetOrcaExecutionError("devnet_pump_finalized_provider_metadata_disagreement")
    if transaction_a.get("transaction") != transaction_b.get("transaction"):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_transaction_disagreement")
    meta = meta_a
    tx = transaction_a.get("transaction") or {}
    message = tx.get("message") or {}
    keys = message.get("accountKeys")
    signatures = tx.get("signatures")
    if not isinstance(keys, list) or not keys or not isinstance(signatures, list):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_transaction_shape_invalid")
    payer = keys[0].get("pubkey") if isinstance(keys[0], dict) else keys[0]
    if (payer != expected_wallet or not isinstance(signatures, list)
            or len(signatures) != 1 or signatures[0] != expected_signature):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_signature_binding_mismatch")
    fee = meta.get("fee")
    pre_lamports, post_lamports = meta.get("preBalances"), meta.get("postBalances")
    if (meta.get("err") is not None or isinstance(fee, bool) or not isinstance(fee, int) or fee <= 0
            or not isinstance(pre_lamports, list) or not isinstance(post_lamports, list)
            or not pre_lamports or len(pre_lamports) != len(post_lamports)
            or any(isinstance(v, bool) or not isinstance(v, int) or v < 0
                   for v in pre_lamports + post_lamports)):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_balance_evidence_invalid")
    pre_tokens, post_tokens = meta.get("preTokenBalances"), meta.get("postTokenBalances")
    if not isinstance(pre_tokens, list) or not isinstance(post_tokens, list):
        raise DevnetOrcaExecutionError("devnet_pump_finalized_token_balances_missing")
    input_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, input_mint)
    input_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, input_mint)
    output_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, output_mint)
    output_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, output_mint)
    actual_input = input_before - input_after
    actual_output = output_after - output_before
    limit, minimum = int(input_limit_raw), int(minimum_output_raw)
    if actual_input <= 0 or actual_output < minimum:
        raise DevnetOrcaExecutionError("devnet_pump_finalized_swap_delta_below_limit")
    if leg == "buy":
        # Pump BUY is exact token output with a maximum quote-input bound.
        if input_mint != "So11111111111111111111111111111111111111112" or actual_input > limit:
            raise DevnetOrcaExecutionError("devnet_pump_buy_input_exceeds_max_quote")
    elif leg == "sell":
        # Pump SELL is exact token input with a minimum quote-output bound.
        if output_mint != "So11111111111111111111111111111111111111112" or actual_input != limit:
            raise DevnetOrcaExecutionError("devnet_pump_sell_input_amount_mismatch")
    else:
        raise DevnetOrcaExecutionError("devnet_pump_finalized_leg_invalid")
    result = {
        "reconciled": True, "signature": expected_signature,
        "network_fee_lamports": fee,
        "wallet_native_delta_lamports": post_lamports[0] - pre_lamports[0],
        "input_amount_raw": actual_input, "input_limit_raw": limit,
        "actual_output_amount_raw": actual_output,
        "minimum_output_raw": minimum, "finalized_slot": slot_a,
        "dual_rpc_reconciled": True, "paper_fill_created": False,
        "live_enabled": False,
    }
    return result


async def execute_devnet_pump_swap(
    conn, *, request: dict[str, Any], unsigned_plan: dict[str, Any],
    expected_account_id: str, rpc_a: str, rpc_b: str,
    confirm_devnet_execution: bool = False,
) -> dict[str, Any]:
    """Sign and simulate; broadcast only after durable intent plus two approval gates."""
    validate_request(request)
    _validate_plan(request, unsigned_plan)
    _validate_rpc_pair(rpc_a, rpc_b)
    reservation = await reserve_execution(conn, request)
    execution_id = UUID(str(request["execution_id"]))
    phase = reservation["status"]
    if phase not in {"planned", "signed", "simulated"}:
        return {"status": "existing_execution_requires_read_only_recovery",
                "execution_id": str(execution_id), "stored_status": phase,
                "broadcasted": phase in {"broadcast", "finalized", "reconciled", "unknown"}}
    stored = await load_execution(conn, execution_id)
    if stored is None:
        raise RuntimeError("devnet_pump_journal_record_missing")
    unsigned_b64 = unsigned_plan["unsigned_transaction_base64"]
    unsigned_hash = _sha256_b64(unsigned_b64)
    if (stored.get("unsigned_transaction_sha256") is not None
            and stored["unsigned_transaction_sha256"] != unsigned_hash):
        raise RuntimeError("devnet_pump_unsigned_plan_changed_on_resume")
    if phase == "planned":
        await bind_unsigned_plan(conn, execution_id, unsigned_hash)
        await append_execution_event(
            conn, execution_id, "plan_reserved", "runner",
            {"cluster": "devnet", "venue": unsigned_plan["venue"],
             "leg": unsigned_plan["leg"], "unsigned_transaction_sha256": unsigned_hash,
             "unsigned_simulation": unsigned_plan["unsigned_simulation"]},
        )
    signature = None
    try:
        if phase == "planned":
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
            signature = verify_signed_transaction_pair(
                unsigned_b64, signed_b64, unsigned_plan["wallet"],
            )
            signed_hash = _sha256_b64(signed_b64)
            await transition_execution(
                conn, execution_id, "planned", "signed", signature=signature,
                unsigned_hash=unsigned_hash, signed_hash=signed_hash,
                signed_transaction_b64=signed_b64,
            )
            phase = "signed"
            await append_execution_event(
                conn, execution_id, "turnkey_signed", "turnkey",
                {"cluster": "devnet", "venue": unsigned_plan["venue"],
                 "signed_hash": signed_hash, "broadcasted": False}, signature=signature,
            )
        else:
            signed_b64 = stored.get("signed_transaction_base64")
            if not isinstance(signed_b64, str) or not signed_b64:
                raise RuntimeError("devnet_pump_signed_transaction_missing_on_resume")
            signature = verify_signed_transaction_pair(
                unsigned_b64, signed_b64, unsigned_plan["wallet"],
            )
            if (stored.get("signature") != signature
                    or stored.get("signed_transaction_sha256") != _sha256_b64(signed_b64)):
                raise RuntimeError("devnet_pump_signed_transaction_journal_mismatch")

        timeout = aiohttp.ClientTimeout(total=25)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            simulation = await simulate_signed_on_two_rpcs(session, rpc_a, rpc_b, signed_b64)
            if phase == "signed":
                await transition_execution(conn, execution_id, "signed", "simulated")
                phase = "simulated"
            await append_execution_event(
                conn, execution_id, "dual_simulation_passed", "dual_rpc",
                {"rpc_a": simulation["rpc_a"], "rpc_b": simulation["rpc_b"],
                 "signature_verified": True}, signature=signature,
            )
            if (confirm_devnet_execution is not True
                    or os.getenv("PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED", "").strip().lower() != "true"):
                return {"status": "awaiting_explicit_devnet_approval",
                        "execution_id": str(execution_id), "signature": signature,
                        "stored_status": "simulated", "broadcasted": False,
                        "required_gates": ["confirm_devnet_execution=true",
                                           "PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED=true"]}

            # Commit the irreversible boundary before the network call. If the
            # process dies or the response is ambiguous, future calls are recovery-only.
            await transition_execution(conn, execution_id, "simulated", "broadcast")
            phase = "broadcast"
            await append_execution_event(
                conn, execution_id, "broadcast_attempted", "runner",
                {"cluster": "devnet", "retry_forbidden": True}, signature=signature,
            )
            broadcast = await _broadcast_once(
                session, rpc_a, rpc_b, signed_b64, signature,
                wallet=unsigned_plan["wallet"], simulation=simulation,
                confirm_devnet_execution=confirm_devnet_execution,
            )
            await append_execution_event(
                conn, execution_id, "broadcast_accepted", "rpc_a",
                {"status": broadcast["status"], "broadcasted_now": broadcast["broadcasted_now"]},
                signature=signature,
            )
            await wait_finalized_on_two_rpcs(session, rpc_a, rpc_b, signature)
            tx_a, tx_b = await fetch_finalized_transaction_pair(
                session, rpc_a, rpc_b, signature,
            )
            reconciled = reconcile_dual_finalized_pump_swaps(
                tx_a, tx_b, expected_signature=signature,
                expected_wallet=unsigned_plan["wallet"], leg=unsigned_plan["leg"],
                input_mint=unsigned_plan["input_mint"],
                output_mint=unsigned_plan["output_mint"],
                input_limit_raw=unsigned_plan["input_amount_raw"],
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
            await append_execution_event(
                conn, execution_id, "provider_finalized", "rpc_a",
                {"slot": reconciled["finalized_slot"]}, signature=signature,
                slot=reconciled["finalized_slot"],
            )
            await append_execution_event(
                conn, execution_id, "provider_finalized", "rpc_b",
                {"slot": reconciled["finalized_slot"]}, signature=signature,
                slot=reconciled["finalized_slot"],
            )
            await transition_execution(
                conn, execution_id, "broadcast", "finalized", final_evidence=final,
            )
            phase = "finalized"
            await append_execution_event(
                conn, execution_id, "balances_reconciled", "dual_rpc",
                final, signature=signature, slot=reconciled["finalized_slot"],
            )
            await transition_execution(
                conn, execution_id, "finalized", "reconciled", final_evidence=final,
            )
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


async def recover_devnet_pump_execution(
    conn, execution_id: UUID, *, rpc_a: str, rpc_b: str,
) -> dict[str, Any]:
    """Read-only dual-RPC recovery; it never signs, submits or rebroadcasts."""
    _validate_rpc_pair(rpc_a, rpc_b)
    stored = await load_execution(conn, execution_id)
    if stored is None:
        raise ValueError("devnet_pump_execution_not_found")
    signature = stored.get("signature")
    phase = stored["status"]
    if not signature:
        return {"status": phase, "execution_id": str(execution_id),
                "signature": None, "broadcasted": False, "recovery": "no_signature"}
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        observed = await observe_signature_on_two_rpcs(session, rpc_a, rpc_b, signature)
        statuses = (observed.get("rpc_a_status"), observed.get("rpc_b_status"))
        finalized = all(
            isinstance(item, dict) and item.get("confirmationStatus") == "finalized"
            for item in statuses
        )
        if not finalized or phase not in {"broadcast", "unknown", "finalized"}:
            return {"status": phase, "execution_id": str(execution_id),
                    "signature": signature,
                    "broadcasted": phase in {"broadcast", "finalized", "reconciled", "unknown"},
                    "rpc_observation": observed, "rebroadcasted": False}
        tx_a, tx_b = await fetch_finalized_transaction_pair(
            session, rpc_a, rpc_b, signature,
        )
        reconciled = reconcile_dual_finalized_pump_swaps(
            tx_a, tx_b, expected_signature=signature,
            expected_wallet=stored["wallet"], leg=stored["leg"],
            input_mint=stored["quote_mint"] if stored["leg"] == "buy" else stored["mint"],
            output_mint=stored["mint"] if stored["leg"] == "buy" else stored["quote_mint"],
            input_limit_raw=stored["input_amount_raw"],
            minimum_output_raw=stored["minimum_output_raw"],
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
    if phase != "finalized":
        await append_execution_event(
            conn, execution_id, "provider_finalized", "rpc_a",
            {"slot": reconciled["finalized_slot"]}, signature=signature,
            slot=reconciled["finalized_slot"],
        )
        await append_execution_event(
            conn, execution_id, "provider_finalized", "rpc_b",
            {"slot": reconciled["finalized_slot"]}, signature=signature,
            slot=reconciled["finalized_slot"],
        )
        await transition_execution(
            conn, execution_id, phase, "finalized", final_evidence=final,
        )
    await append_execution_event(
        conn, execution_id, "balances_reconciled", "dual_rpc",
        final, signature=signature, slot=reconciled["finalized_slot"],
    )
    await transition_execution(
        conn, execution_id, "finalized", "reconciled", final_evidence=final,
    )
    return {"status": "reconciled", "execution_id": str(execution_id),
            "signature": signature, "broadcasted": True,
            "rebroadcasted": False, "paper_fill_created": False,
            "live_enabled": False, **reconciled}
