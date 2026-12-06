"""Opt-in Devnet-only Orca swap runner.

This orchestrator is not exposed as a public API route. A controlled server-side job
must supply a verified unsigned plan, durable journal connection and explicit
Devnet confirmation. It never writes PAPER fills or enables Mainnet.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import re
from typing import Any
from uuid import UUID

import aiohttp

from .devnet_orca_execution import (
    DevnetOrcaExecutionError,
    broadcast_idempotently,
    fetch_finalized_transaction_pair,
    reconcile_dual_finalized_swaps,
    observe_signature_on_two_rpcs,
    simulate_signed_on_two_rpcs,
    verify_signed_transaction_pair,
    wait_finalized_on_two_rpcs,
)
from .devnet_orca_journal import (
    append_execution_event,
    reserve_execution,
    transition_execution,
    load_execution,
)


def _sha256_b64(value: str) -> str:
    raw = base64.b64decode(value, validate=True)
    return hashlib.sha256(raw).hexdigest()


def _safe_failure_code(exc: Exception) -> str:
    message = str(exc)
    if 1 <= len(message) <= 96 and re.fullmatch(r"[a-z0-9_]+", message):
        return message
    return type(exc).__name__.lower()


async def execute_devnet_orca_swap(
    conn,
    *,
    request: dict[str, Any],
    unsigned_plan: dict[str, Any],
    expected_account_id: str,
    rpc_a: str,
    rpc_b: str,
    confirm_devnet_execution: bool = False,
) -> dict[str, Any]:
    """Sign, dual-simulate, broadcast once, await dual finality and reconcile.

    The caller must pass the exact unsigned plan output and a matching durable
    request. Planned/signed/simulated records may resume safely; broadcasted records
    are handled only by the read-only recovery function and are never re-broadcast.
    """
    required_plan = {
        "status", "cluster", "signed", "simulated", "broadcast", "execution_ready",
        "paper_fill_created", "unsigned_transaction_base64", "wallet", "pool",
        "input_mint", "output_mint", "input_amount_raw", "minimum_output_raw",
        "token_mint_a", "token_mint_b", "token_vault_a", "token_vault_b",
        "tick_array_accounts", "oracle_account", "last_valid_block_height", "latest_blockhash",
    }
    if not isinstance(unsigned_plan, dict) or not required_plan.issubset(unsigned_plan):
        raise ValueError("devnet_orca_unsigned_plan_incomplete")
    if (unsigned_plan["cluster"] != "devnet"
            or unsigned_plan["status"] != "unsigned_dual_rpc_simulated_plan"
            or unsigned_plan["signed"] is not False
            or unsigned_plan["simulated"] is not True
            or unsigned_plan["broadcast"] is not False
            or unsigned_plan["execution_ready"] is not False
            or unsigned_plan["paper_fill_created"] is not False):
        raise ValueError("devnet_orca_plan_state_contract_invalid")
    if (unsigned_plan["wallet"] != request.get("wallet")
            or unsigned_plan["pool"] != request.get("pool")
            or unsigned_plan["input_mint"] != request.get("input_mint")
            or unsigned_plan["output_mint"] != request.get("output_mint")
            or str(unsigned_plan["input_amount_raw"]) != str(request.get("input_amount_raw"))
            or str(unsigned_plan["minimum_output_raw"]) != str(request.get("minimum_output_raw"))):
        raise ValueError("devnet_orca_plan_request_binding_mismatch")

    reservation = await reserve_execution(conn, request)
    execution_id = UUID(str(request["execution_id"]))
    phase = reservation["status"]
    if phase not in {"planned", "signed", "simulated"}:
        return {
            "status": "existing_execution_requires_recovery",
            "execution_id": reservation["execution_id"],
            "stored_status": phase,
            "broadcasted": False,
        }
    stored = await load_execution(conn, execution_id)
    if stored is None:
        raise RuntimeError("devnet_orca_journal_record_missing")
    unsigned_hash = _sha256_b64(unsigned_plan["unsigned_transaction_base64"])
    try:
        from .devnet_blockhash_guard import check_devnet_blockhash_freshness
        freshness_timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=freshness_timeout) as freshness_session:
            blockhash_evidence = await check_devnet_blockhash_freshness(
                freshness_session, rpc_a, rpc_b,
                unsigned_plan["last_valid_block_height"],
            )
        from .turnkey_signer import sign_devnet_orca_transaction

        signed_result = await sign_devnet_orca_transaction(
            unsigned_plan["unsigned_transaction_base64"],
            expected_account_id=expected_account_id,
            expected_public_key=unsigned_plan["wallet"],
            expected_pool=unsigned_plan["pool"],
            expected_input_mint=unsigned_plan["input_mint"],
            expected_output_mint=unsigned_plan["output_mint"],
            expected_input_amount=unsigned_plan["input_amount_raw"],
            expected_min_output=unsigned_plan["minimum_output_raw"],
            expected_token_mint_a=unsigned_plan["token_mint_a"],
            expected_token_mint_b=unsigned_plan["token_mint_b"],
            expected_token_vault_a=unsigned_plan["token_vault_a"],
            expected_token_vault_b=unsigned_plan["token_vault_b"],
            expected_tick_arrays=unsigned_plan["tick_array_accounts"],
            expected_oracle=unsigned_plan["oracle_account"],
            expected_recent_blockhash=unsigned_plan["latest_blockhash"],
        )
        signed_b64 = signed_result["signed_transaction"]
        signature = verify_signed_transaction_pair(
            unsigned_plan["unsigned_transaction_base64"], signed_b64, unsigned_plan["wallet"],
        )
        signed_hash = _sha256_b64(signed_b64)
        if phase == "planned":
            await transition_execution(
                conn, execution_id, "planned", "signed",
                signature=signature, unsigned_hash=unsigned_hash, signed_hash=signed_hash,
            )
            phase = "signed"
        elif (stored.get("signature") != signature
                or stored.get("unsigned_transaction_sha256") != unsigned_hash
                or stored.get("signed_transaction_sha256") != signed_hash):
            raise RuntimeError("devnet_orca_resumed_signature_binding_conflict")
        await append_execution_event(
            conn, execution_id, "turnkey_signed", "turnkey",
            {"cluster": "devnet", "signed_hash": signed_hash, "broadcasted": False,
             "blockhash_freshness": blockhash_evidence},
            signature=signature,
        )

        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            simulation = await simulate_signed_on_two_rpcs(session, rpc_a, rpc_b, signed_b64)
            if phase == "signed":
                await transition_execution(conn, execution_id, "signed", "simulated")
                phase = "simulated"
            await append_execution_event(
                conn, execution_id, "dual_simulation_passed", "dual_rpc",
                {"rpc_a": simulation["rpc_a"], "rpc_b": simulation["rpc_b"],
                 "signature_verified": True},
                signature=signature,
            )
            phase = "simulated"

            try:
                broadcast = await broadcast_idempotently(
                    session, rpc_a, rpc_b, signed_b64, signature,
                    expected_wallet=unsigned_plan["wallet"],
                    simulation_evidence=simulation,
                    execution_status="simulated",
                    confirm_devnet_execution=confirm_devnet_execution,
                )
            except DevnetOrcaExecutionError as exc:
                code = _safe_failure_code(exc)
                if code in {
                    "devnet_orca_explicit_execution_confirmation_required",
                    "devnet_orca_broadcast_not_approved",
                }:
                    return {"status": "awaiting_manual_devnet_approval",
                            "execution_id": str(execution_id), "signature": signature,
                            "stored_status": "simulated", "broadcasted": False,
                            "required_gate": code}
                if code == "devnet_orca_broadcast_unknown_do_not_retry":
                    await transition_execution(
                        conn, execution_id, "simulated", "unknown", failure_code=code,
                    )
                    await append_execution_event(
                        conn, execution_id, "recovery_observed", "dual_rpc",
                        {"status": "submission_unknown", "retry_forbidden": True},
                        signature=signature,
                    )
                    return {"status": "unknown", "execution_id": str(execution_id),
                            "signature": signature, "broadcasted": "unknown"}
                raise

            phase = "broadcast"
            await append_execution_event(
                conn, execution_id, "broadcast_accepted", "rpc_a",
                {"status": broadcast["status"], "broadcasted_now": broadcast["broadcasted_now"]},
                signature=signature,
            )
            await transition_execution(conn, execution_id, "simulated", "broadcast")

            await wait_finalized_on_two_rpcs(session, rpc_a, rpc_b, signature)
            tx_a, tx_b = await fetch_finalized_transaction_pair(
                session, rpc_a, rpc_b, signature,
            )
            reconciled = reconcile_dual_finalized_swaps(
                tx_a, tx_b,
                expected_signature=signature,
                expected_wallet=unsigned_plan["wallet"],
                input_mint=unsigned_plan["input_mint"],
                output_mint=unsigned_plan["output_mint"],
                input_amount_raw=unsigned_plan["input_amount_raw"],
                minimum_output_raw=unsigned_plan["minimum_output_raw"],
            )
            final_evidence = {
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
            phase = "finalized"
            await transition_execution(
                conn, execution_id, "broadcast", "finalized",
                final_evidence=final_evidence,
            )
            await append_execution_event(
                conn, execution_id, "balances_reconciled", "dual_rpc",
                final_evidence, signature=signature, slot=reconciled["finalized_slot"],
            )
            await transition_execution(
                conn, execution_id, "finalized", "reconciled",
                final_evidence=final_evidence,
            )
            return {
                "status": "reconciled",
                "execution_id": str(execution_id),
                "signature": signature,
                "broadcasted": True,
                **reconciled,
                "paper_fill_created": False,
                "live_enabled": False,
            }

    except Exception as exc:
        code = _safe_failure_code(exc)
        if phase in {"planned", "signed", "simulated"}:
            try:
                await transition_execution(
                    conn, execution_id, phase, "failed", failure_code=code,
                )
                await append_execution_event(
                    conn, execution_id, "execution_failed", "runner",
                    {"failure_code": code, "broadcasted": False},
                )
            except Exception:
                pass
            return {"status": "failed_before_broadcast", "execution_id": str(execution_id),
                    "failure_code": code, "broadcasted": False}
        if phase in {"broadcast", "finalized"}:
            try:
                stored = await load_execution(conn, execution_id)
                current = stored["status"] if stored else phase
                await append_execution_event(
                    conn, execution_id, "recovery_observed", "runner",
                    {"failure_code": code, "manual_recovery_required": True},
                    signature=signature if "signature" in locals() else None,
                )
                if current in {"simulated", "broadcast", "finalized"}:
                    await transition_execution(
                        conn, execution_id, current, "unknown", failure_code=code,
                    )
            except Exception:
                pass
            return {"status": "unknown_requires_recovery", "execution_id": str(execution_id),
                    "signature": signature if "signature" in locals() else None,
                    "failure_code": code, "broadcasted": "possibly"}
        raise


async def recover_devnet_orca_execution(
    conn,
    execution_id: UUID,
    *,
    rpc_a: str,
    rpc_b: str,
    finality_timeout_seconds: int = 180,
) -> dict[str, Any]:
    """Recover a journaled submission after restart without ever rebroadcasting."""
    execution = await load_execution(conn, execution_id)
    if execution is None:
        raise ValueError("devnet_orca_execution_not_found")
    status = execution["status"]
    signature = execution.get("signature")
    if status == "reconciled":
        return {"status": "reconciled", "execution_id": str(execution_id),
                "signature": signature, "recovered": True}
    if not signature or status in {"planned", "signed", "simulated", "failed"}:
        return {"status": "not_submitted_or_not_recoverable",
                "execution_id": str(execution_id), "stored_status": status,
                "rebroadcasted": False}

    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        observed = await observe_signature_on_two_rpcs(session, rpc_a, rpc_b, signature)
        if not observed["rpc_a_observed"] and not observed["rpc_b_observed"]:
            return {"status": "not_observed_no_rebroadcast",
                    "execution_id": str(execution_id), "signature": signature,
                    "rebroadcasted": False}
        await wait_finalized_on_two_rpcs(
            session, rpc_a, rpc_b, signature,
            timeout_seconds=finality_timeout_seconds,
        )
        tx_a, tx_b = await fetch_finalized_transaction_pair(
            session, rpc_a, rpc_b, signature,
        )
        reconciled = reconcile_dual_finalized_swaps(
            tx_a, tx_b,
            expected_signature=signature,
            expected_wallet=execution["wallet"],
            input_mint=execution["input_mint"],
            output_mint=execution["output_mint"],
            input_amount_raw=execution["input_amount_raw"],
            minimum_output_raw=execution["minimum_output_raw"],
        )
    final_evidence = {
        "finalized_slot": reconciled["finalized_slot"],
        "network_fee_lamports": reconciled["network_fee_lamports"],
        "wallet_native_delta_lamports": reconciled["wallet_native_delta_lamports"],
        "input_amount_raw": str(reconciled["input_amount_raw"]),
        "actual_output_amount_raw": str(reconciled["actual_output_amount_raw"]),
        "minimum_output_raw": str(reconciled["minimum_output_raw"]),
        "dual_rpc_reconciled": True,
        "recovered_after_restart": True,
    }
    if status not in {"broadcast", "unknown", "finalized"}:
        return {"status": "recovery_state_not_supported",
                "execution_id": str(execution_id), "stored_status": status,
                "rebroadcasted": False}
    await append_execution_event(
        conn, execution_id, "recovery_observed", "dual_rpc",
        {"status": "finalized_and_reconciled", "slot": reconciled["finalized_slot"]},
        signature=signature, slot=reconciled["finalized_slot"],
    )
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
    if status in {"broadcast", "unknown"}:
        await transition_execution(
            conn, execution_id, status, "finalized", final_evidence=final_evidence,
        )
    await append_execution_event(
        conn, execution_id, "balances_reconciled", "dual_rpc",
        final_evidence, signature=signature, slot=reconciled["finalized_slot"],
    )
    await transition_execution(
        conn, execution_id, "finalized", "reconciled",
        final_evidence=final_evidence,
    )
    return {
        "status": "reconciled",
        "execution_id": str(execution_id),
        "signature": signature,
        "recovered": True,
        "rebroadcasted": False,
        **reconciled,
        "paper_fill_created": False,
        "live_enabled": False,
    }
