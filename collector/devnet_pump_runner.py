"""Pump/PumpSwap Devnet-only execution runner.

Accepts a single exact unsigned swap plan. It validates the Pump IDL/account
allowlist before Turnkey signing, dual-simulates, broadcasts at most once only
after explicit operator confirmation plus server-side approval, then reconciles
finalized metadata from two independent Devnet RPCs. It never writes PAPER fills.
"""
from __future__ import annotations
import base64, hashlib, os, re
from typing import Any
from uuid import UUID
import aiohttp
from .devnet_orca_execution import (
    DevnetOrcaExecutionError, _rpc, _validate_rpc_pair, _signature_status,
    simulate_signed_on_two_rpcs, verify_signed_transaction_pair,
    wait_finalized_on_two_rpcs, fetch_finalized_transaction_pair,
    reconcile_dual_finalized_swaps, observe_signature_on_two_rpcs,
)
from .devnet_pump_journal import (
    append_execution_event, reserve_execution, transition_execution, load_execution,
)
from .devnet_orca_execution import DEVNET_GENESIS_HASH

def validate_devnet_pump_submission_receipt(
    receipt: dict[str, Any],
    *,
    expected_message_digest: str,
    expected_signature: str,
    simulation: dict[str, Any],
    devnet_permit_approved: bool,
) -> None:
    """Enforce the Rust SubmissionReceipt contract at the Python Pump runner boundary."""
    if (not isinstance(receipt, dict)
            or receipt.get("cluster") != "devnet"
            or receipt.get("accepted") is not True
            or receipt.get("finalized") is not False
            or receipt.get("message_digest") != expected_message_digest
            or receipt.get("signature") != expected_signature
            or not re.fullmatch(r"[0-9a-f]{64}", expected_message_digest or "")
            or not isinstance(expected_signature, str)
            or not 64 <= len(expected_signature) <= 88
            or not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]+", expected_signature)
            or devnet_permit_approved is not True):
        raise ValueError("devnet_pump_submission_receipt_contract_invalid")
    if (not isinstance(simulation, dict)
            or simulation.get("signature") != expected_signature
            or simulation.get("signature_verified") is not True
            or not isinstance(simulation.get("rpc_a"), dict)
            or not isinstance(simulation.get("rpc_b"), dict)):
        raise ValueError("devnet_pump_submission_receipt_simulation_invalid")
    slots = [simulation["rpc_a"].get("slot"), simulation["rpc_b"].get("slot")]
    if any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0 for slot in slots):
        raise ValueError("devnet_pump_submission_receipt_simulation_invalid")
    if abs(slots[0] - slots[1]) > 32:
        raise ValueError("devnet_pump_submission_receipt_simulation_invalid")


def _sha(value: str) -> str:
    return hashlib.sha256(base64.b64decode(value,validate=True)).hexdigest()

def _account_evidence_entries(plan: dict[str, Any]) -> list[dict[str, str]]:
    evidence = plan.get("account_evidence")
    if not isinstance(evidence, dict):
        raise ValueError("devnet_pump_dual_rpc_account_evidence_missing")
    required = {"mint", "quote_mint", "curve_or_pool", "global_or_global_config", "fee_config",
                "user_base_token_account", "buyback_fee_recipient"}
    if plan.get("venue") == "pumpswap":
        required |= {"base_vault", "quote_vault", "user_quote_token_account"}
        if not plan.get("pool_base_vault") or not plan.get("pool_quote_vault"):
            raise ValueError("devnet_pump_pool_vault_bindings_missing")
    elif plan.get("venue") == "pump":
        required |= {"curve_base_vault"}
    if not required.issubset(evidence):
        raise ValueError("devnet_pump_required_account_evidence_missing")
    entries = []
    for role in sorted(required):
        item = evidence.get(role)
        if not isinstance(item, dict):
            raise ValueError("devnet_pump_account_evidence_invalid")
        address, owner, digest = item.get("address"), item.get("owner"), item.get("sha256")
        if (not isinstance(address, str) or not 32 <= len(address) <= 64
            or not isinstance(owner, str) or not 32 <= len(owner) <= 64
            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise ValueError("devnet_pump_account_evidence_invalid")
        pump_program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        pumpswap_program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        fee_program = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV"
        token_programs = {"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                         "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"}
        expected_owner = {
            "mint": token_programs,
            "quote_mint": token_programs,
            "curve_or_pool": {pump_program if plan.get("venue") == "pump" else pumpswap_program},
            "global_or_global_config": {pump_program if plan.get("venue") == "pump" else pumpswap_program},
            "fee_config": {fee_program},
            "base_vault": token_programs,
            "quote_vault": token_programs,
            "curve_base_vault": token_programs,
            "user_base_token_account": token_programs,
            "user_quote_token_account": token_programs,
            "buyback_fee_recipient": ({ "11111111111111111111111111111111" } if plan.get("venue") == "pump" and plan.get("quote_mint") == "So11111111111111111111111111111111111111112" else token_programs),
        }[role]
        if owner not in expected_owner:
            raise ValueError("devnet_pump_account_expected_owner_invalid")
        entries.append({"role": role, "address": address, "owner": owner, "sha256": digest})
    by_role = {item["role"]: item["address"] for item in entries}
    by_owner = {item["role"]: item["owner"] for item in entries}
    if (by_role["mint"] != plan.get("mint") or by_role["quote_mint"] != plan.get("quote_mint")
        or by_role["curve_or_pool"] != plan.get("curve_or_pool")):
        raise ValueError("devnet_pump_account_address_binding_mismatch")
    from .devnet_pump_signer_guard import BUYBACK_FEE_RECIPIENTS, _ata
    if by_owner["mint"] != plan.get("base_token_program") or by_owner["quote_mint"] != plan.get("quote_token_program"):
        raise ValueError("devnet_pump_mint_token_program_binding_mismatch")
    if plan.get("venue") == "pump":
        if by_owner["curve_base_vault"] != by_owner["mint"] or by_owner["user_base_token_account"] != by_owner["mint"]:
            raise ValueError("devnet_pump_base_token_program_binding_mismatch")
        if by_role["curve_base_vault"] != _ata(plan["curve_or_pool"], plan["mint"], by_owner["curve_base_vault"]):
            raise ValueError("devnet_pump_curve_base_vault_binding_mismatch")
        if by_role["user_base_token_account"] != _ata(plan["wallet"], plan["mint"], by_owner["user_base_token_account"]):
            raise ValueError("devnet_pump_user_base_ata_binding_mismatch")
        if plan.get("quote_mint") == "So11111111111111111111111111111111111111112":
            if by_role["buyback_fee_recipient"] not in BUYBACK_FEE_RECIPIENTS:
                raise ValueError("devnet_pump_buyback_recipient_not_allowed")
        else:
            allowed = {_ata(recipient, plan["quote_mint"], by_owner["buyback_fee_recipient"]) for recipient in BUYBACK_FEE_RECIPIENTS}
            if by_role["buyback_fee_recipient"] not in allowed:
                raise ValueError("devnet_pump_buyback_recipient_not_allowed")
    else:
        if (by_owner["base_vault"] != by_owner["mint"] or by_owner["quote_vault"] != by_owner["quote_mint"]
            or by_owner["user_base_token_account"] != by_owner["mint"]
            or by_owner["user_quote_token_account"] != by_owner["quote_mint"]
            or by_owner["buyback_fee_recipient"] != by_owner["quote_mint"]):
            raise ValueError("devnet_pump_pumpswap_token_program_binding_mismatch")
        if by_role["base_vault"] != plan.get("pool_base_vault") or by_role["quote_vault"] != plan.get("pool_quote_vault"):
            raise ValueError("devnet_pump_pool_vault_evidence_binding_mismatch")
        if by_role["user_base_token_account"] != _ata(plan["wallet"], plan["mint"], by_owner["user_base_token_account"]):
            raise ValueError("devnet_pump_user_base_ata_binding_mismatch")
        if by_role["user_quote_token_account"] != _ata(plan["wallet"], plan["quote_mint"], by_owner["user_quote_token_account"]):
            raise ValueError("devnet_pump_user_quote_ata_binding_mismatch")
        allowed = {_ata(recipient, plan["quote_mint"], by_owner["buyback_fee_recipient"]) for recipient in BUYBACK_FEE_RECIPIENTS}
        if by_role["buyback_fee_recipient"] not in allowed:
            raise ValueError("devnet_pump_buyback_recipient_not_allowed")
    return entries


async def verify_pump_devnet_accounts_on_two_rpcs(session, rpc_a: str, rpc_b: str,
                                                    plan: dict[str, Any]) -> dict[str, Any]:
    """Require matching account owners and bytes for all execution-critical accounts."""
    entries = _account_evidence_entries(plan)
    addresses = [item["address"] for item in entries]
    options = {"encoding": "base64", "commitment": "confirmed"}
    result_a, result_b = await __import__("asyncio").gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [addresses, options]),
        _rpc(session, rpc_b, "getMultipleAccounts", [addresses, options]),
    )
    context_a = result_a.get("context") if isinstance(result_a, dict) else None
    context_b = result_b.get("context") if isinstance(result_b, dict) else None
    slot_a = context_a.get("slot") if isinstance(context_a, dict) else None
    slot_b = context_b.get("slot") if isinstance(context_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
        or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
        or abs(slot_a - slot_b) > 32):
        raise DevnetOrcaExecutionError("devnet_pump_account_slot_quorum_invalid")
    values_a = result_a.get("value") if isinstance(result_a, dict) else None
    values_b = result_b.get("value") if isinstance(result_b, dict) else None
    if not isinstance(values_a, list) or not isinstance(values_b, list) or len(values_a) != len(entries) or len(values_b) != len(entries):
        raise DevnetOrcaExecutionError("devnet_pump_account_response_shape_invalid")
    verified = []
    raw_by_role: dict[str, bytes] = {}
    for expected, account_a, account_b in zip(entries, values_a, values_b):
        if not isinstance(account_a, dict) or not isinstance(account_b, dict):
            raise DevnetOrcaExecutionError("devnet_pump_account_missing_on_provider")
        if account_a.get("owner") != expected["owner"] or account_b.get("owner") != expected["owner"]:
            raise DevnetOrcaExecutionError("devnet_pump_account_owner_mismatch")
        data_a, data_b = account_a.get("data"), account_b.get("data")
        if (not isinstance(data_a, list) or len(data_a) < 1 or not isinstance(data_a[0], str)
            or not isinstance(data_b, list) or len(data_b) < 1 or not isinstance(data_b[0], str)
            or data_a[1] != "base64" or data_b[1] != "base64"):
            raise DevnetOrcaExecutionError("devnet_pump_account_data_encoding_invalid")
        try:
            raw_a = base64.b64decode(data_a[0], validate=True)
            raw_b = base64.b64decode(data_b[0], validate=True)
        except Exception:
            raise DevnetOrcaExecutionError("devnet_pump_account_data_decode_failed") from None
        digest_a, digest_b = hashlib.sha256(raw_a).hexdigest(), hashlib.sha256(raw_b).hexdigest()
        if digest_a != expected["sha256"] or digest_b != expected["sha256"] or raw_a != raw_b:
            raise DevnetOrcaExecutionError("devnet_pump_account_data_disagreement")
        raw_by_role[expected["role"]] = raw_a
        verified.append({"role": expected["role"], "address": expected["address"],
                         "owner": expected["owner"], "sha256": digest_a})
    from .pump_account_decoders import (
        decode_pump_fee_config, decode_pump_global_fees, decode_pumpswap_global_config,
    )
    fee_evidence = next(item for item in entries if item["role"] == "fee_config")
    global_evidence = next(item for item in entries if item["role"] == "global_or_global_config")
    decode_pump_fee_config(raw_by_role["fee_config"], actual_owner=fee_evidence["owner"])
    if plan.get("venue") == "pump":
        decode_pump_global_fees(raw_by_role["global_or_global_config"], actual_owner=global_evidence["owner"])
    else:
        decode_pumpswap_global_config(raw_by_role["global_or_global_config"], actual_owner=global_evidence["owner"])
    if plan.get("venue") == "pumpswap":
        from .pump_account_decoders import decode_pumpswap_pool, decode_pumpswap_vault
        pool_evidence = next(item for item in entries if item["role"] == "curve_or_pool")
        pool_state = decode_pumpswap_pool(
            raw_by_role["curve_or_pool"], actual_owner=pool_evidence["owner"],
            address=pool_evidence["address"], expected_base_mint=plan["mint"],
            expected_quote_mint=plan["quote_mint"],
        )
        if (pool_state.base_vault != next(item["address"] for item in entries if item["role"] == "base_vault")
            or pool_state.quote_vault != next(item["address"] for item in entries if item["role"] == "quote_vault")):
            raise DevnetOrcaExecutionError("devnet_pump_pool_vault_address_mismatch")
        base_vault = next(item for item in entries if item["role"] == "base_vault")
        quote_vault = next(item for item in entries if item["role"] == "quote_vault")
        decode_pumpswap_vault(
            raw_by_role["base_vault"], actual_owner=base_vault["owner"],
            expected_mint=plan["mint"], expected_authority=pool_state.address,
        )
        decode_pumpswap_vault(
            raw_by_role["quote_vault"], actual_owner=quote_vault["owner"],
            expected_mint=plan["quote_mint"], expected_authority=pool_state.address,
        )
        user_base = next(item for item in entries if item["role"] == "user_base_token_account")
        user_quote = next(item for item in entries if item["role"] == "user_quote_token_account")
        buyback = next(item for item in entries if item["role"] == "buyback_fee_recipient")
        decode_pumpswap_vault(
            raw_by_role["user_base_token_account"], actual_owner=user_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["wallet"],
        )
        decode_pumpswap_vault(
            raw_by_role["user_quote_token_account"], actual_owner=user_quote["owner"],
            expected_mint=plan["quote_mint"], expected_authority=plan["wallet"],
        )
        from .devnet_pump_signer_guard import BUYBACK_FEE_RECIPIENTS, _ata
        recipient = next((wallet for wallet in BUYBACK_FEE_RECIPIENTS
                          if _ata(wallet, plan["quote_mint"], buyback["owner"]) == buyback["address"]), None)
        if recipient is None:
            raise DevnetOrcaExecutionError("devnet_pump_buyback_recipient_not_allowed")
        decode_pumpswap_vault(
            raw_by_role["buyback_fee_recipient"], actual_owner=buyback["owner"],
            expected_mint=plan["quote_mint"], expected_authority=recipient,
        )
    else:
        from .pump_account_decoders import decode_pumpswap_vault
        curve_base = next(item for item in entries if item["role"] == "curve_base_vault")
        user_base = next(item for item in entries if item["role"] == "user_base_token_account")
        decode_pumpswap_vault(
            raw_by_role["curve_base_vault"], actual_owner=curve_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["curve_or_pool"],
        )
        decode_pumpswap_vault(
            raw_by_role["user_base_token_account"], actual_owner=user_base["owner"],
            expected_mint=plan["mint"], expected_authority=plan["wallet"],
        )
    return {"rpc_a_slot": slot_a, "rpc_b_slot": slot_b, "accounts": verified,
            "dual_rpc_account_quorum": True}


def _failure(exc: Exception) -> str:
    value=str(exc)
    return value if 1 <= len(value) <= 96 and re.fullmatch(r"[a-z0-9_]+",value) else type(exc).__name__.lower()

def _require_pump_broadcast_approval(confirm: bool) -> None:
    if confirm is not True:
        raise DevnetOrcaExecutionError("devnet_pump_explicit_confirmation_required")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED", "").strip().lower() != "true":
        raise DevnetOrcaExecutionError("devnet_pump_broadcast_not_approved")


async def _broadcast_pump(session,rpc_a,rpc_b,signed_b64,signature,*,wallet,simulation,confirm):
    from solders.transaction import VersionedTransaction
    _validate_rpc_pair(rpc_a,rpc_b)
    if simulation.get("signature") != signature or simulation.get("signature_verified") is not True:
        raise DevnetOrcaExecutionError("devnet_pump_dual_simulation_required")
    raw=base64.b64decode(signed_b64,validate=True); tx=VersionedTransaction.from_bytes(raw)
    if str(tx.signatures[0]) != signature or str(tx.message.account_keys[0]) != wallet:
        raise DevnetOrcaExecutionError("devnet_pump_signed_transaction_binding_mismatch")
    blockhash=str(tx.message.recent_blockhash)
    valid=await __import__("asyncio").gather(
        _rpc(session,rpc_a,"isBlockhashValid",[blockhash,{"commitment":"confirmed"}]),
        _rpc(session,rpc_b,"isBlockhashValid",[blockhash,{"commitment":"confirmed"}]))
    if any(x.get("value") is not True for x in valid):
        raise DevnetOrcaExecutionError("devnet_pump_blockhash_not_valid")
    genesis=await __import__("asyncio").gather(_rpc(session,rpc_a,"getGenesisHash",[]),_rpc(session,rpc_b,"getGenesisHash",[]))
    if genesis != [DEVNET_GENESIS_HASH,DEVNET_GENESIS_HASH]:
        raise DevnetOrcaExecutionError("devnet_pump_genesis_mismatch")
    _require_pump_broadcast_approval(confirm)
    statuses=await __import__("asyncio").gather(_signature_status(session,rpc_a,signature),_signature_status(session,rpc_b,signature))
    if any(x is not None for x in statuses):
        return {"status":"already_submitted","signature":signature,"broadcasted_now":False}
    try:
        returned=await _rpc(session,rpc_a,"sendTransaction",[signed_b64,{"encoding":"base64","skipPreflight":False,"preflightCommitment":"confirmed","maxRetries":0}])
    except Exception:
        try:
            observed=await __import__("asyncio").gather(_signature_status(session,rpc_a,signature),_signature_status(session,rpc_b,signature))
        except Exception:
            raise DevnetOrcaExecutionError("devnet_pump_broadcast_unknown_do_not_retry") from None
        if any(x is not None for x in observed):
            return {"status":"submission_observed_after_transport_error","signature":signature,"broadcasted_now":False}
        raise DevnetOrcaExecutionError("devnet_pump_broadcast_unknown_do_not_retry") from None
    if returned != signature: raise DevnetOrcaExecutionError("devnet_pump_signature_mismatch")
    return {"status":"broadcast_accepted","signature":signature,"broadcasted_now":True}

async def fetch_devnet_pump_account_evidence(session, rpc_a: str, rpc_b: str,
                                                    venue: str, accounts: dict[str, str]) -> dict[str, Any]:
    """Fetch the exact account manifest from both Devnet RPCs and hash matching bytes."""
    from .devnet_pump_signer_guard import (
        PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID,
        SYSTEM_PROGRAM_ID, TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
    )
    if venue not in {"pump", "pumpswap"}:
        raise ValueError("devnet_pump_venue_invalid")
    if accounts.get("quote_mint") != "So11111111111111111111111111111111111111112":
        raise ValueError("devnet_pump_quote_mint_not_supported_yet")
    base_program, quote_program = accounts.get("base_token_program"), accounts.get("quote_token_program")
    if base_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID} or quote_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise ValueError("devnet_pump_token_program_invalid")
    if venue == "pump":
        roles = {
            "mint": (accounts["base_mint"], base_program),
            "quote_mint": (accounts["quote_mint"], quote_program),
            "curve_or_pool": (accounts["bonding_curve"], PUMP_PROGRAM_ID),
            "global_or_global_config": (accounts["global"], PUMP_PROGRAM_ID),
            "fee_config": (accounts["fee_config"], PUMP_FEE_PROGRAM_ID),
            "curve_base_vault": (accounts["associated_base_bonding_curve"], base_program),
            "user_base_token_account": (accounts["associated_base_user"], base_program),
            "buyback_fee_recipient": (accounts["buyback_fee_recipient"], SYSTEM_PROGRAM_ID),
        }
    else:
        roles = {
            "mint": (accounts["base_mint"], base_program),
            "quote_mint": (accounts["quote_mint"], quote_program),
            "curve_or_pool": (accounts["pool"], PUMPSWAP_PROGRAM_ID),
            "global_or_global_config": (accounts["global_config"], PUMPSWAP_PROGRAM_ID),
            "fee_config": (accounts["fee_config"], PUMP_FEE_PROGRAM_ID),
            "base_vault": (accounts["pool_base_token_account"], base_program),
            "quote_vault": (accounts["pool_quote_token_account"], quote_program),
            "user_base_token_account": (accounts["user_base_token_account"], base_program),
            "user_quote_token_account": (accounts["user_quote_token_account"], quote_program),
            "buyback_fee_recipient": (accounts["buyback_fee_recipient"], quote_program),
        }
    entries = sorted(
        [{"role": role, "address": address, "owner": owner} for role, (address, owner) in roles.items()],
        key=lambda item: item["role"],
    )
    addresses = [item["address"] for item in entries]
    options = {"encoding": "base64", "commitment": "confirmed"}
    result_a, result_b = await __import__("asyncio").gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [addresses, options]),
        _rpc(session, rpc_b, "getMultipleAccounts", [addresses, options]),
    )
    slot_a = result_a.get("context", {}).get("slot") if isinstance(result_a, dict) else None
    slot_b = result_b.get("context", {}).get("slot") if isinstance(result_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
        or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
        or abs(slot_a - slot_b) > 32):
        raise DevnetOrcaExecutionError("devnet_pump_account_slot_quorum_invalid")
    values_a, values_b = result_a.get("value"), result_b.get("value")
    if (not isinstance(values_a, list) or not isinstance(values_b, list)
        or len(values_a) != len(entries) or len(values_b) != len(entries)):
        raise DevnetOrcaExecutionError("devnet_pump_account_response_shape_invalid")
    evidence = {}
    for expected, account_a, account_b in zip(entries, values_a, values_b):
        if not isinstance(account_a, dict) or not isinstance(account_b, dict):
            raise DevnetOrcaExecutionError("devnet_pump_account_missing_on_provider")
        if account_a.get("owner") != expected["owner"] or account_b.get("owner") != expected["owner"]:
            raise DevnetOrcaExecutionError("devnet_pump_account_owner_mismatch")
        data_a, data_b = account_a.get("data"), account_b.get("data")
        if (not isinstance(data_a, list) or len(data_a) < 2 or data_a[1] != "base64"
            or not isinstance(data_a[0], str) or not isinstance(data_b, list)
            or len(data_b) < 2 or data_b[1] != "base64" or not isinstance(data_b[0], str)):
            raise DevnetOrcaExecutionError("devnet_pump_account_data_encoding_invalid")
        try:
            raw_a, raw_b = base64.b64decode(data_a[0], validate=True), base64.b64decode(data_b[0], validate=True)
        except Exception:
            raise DevnetOrcaExecutionError("devnet_pump_account_data_decode_failed") from None
        if not raw_a or raw_a != raw_b:
            raise DevnetOrcaExecutionError("devnet_pump_account_data_disagreement")
        evidence[expected["role"]] = {
            "address": expected["address"], "owner": expected["owner"],
            "sha256": hashlib.sha256(raw_a).hexdigest(),
        }
    return {"account_evidence": evidence, "rpc_a_slot": slot_a, "rpc_b_slot": slot_b}


def build_unsigned_devnet_pump_plan(*, request: dict[str, Any], accounts: dict[str, str],
                                         account_evidence: dict[str, Any], venue: str, leg: str,
                                         recent_blockhash: str) -> dict[str, Any]:
    """Compile one exact unsigned Pump/PumpSwap transaction; never signs or simulates."""
    from .pump_instruction_builder import build_unsigned_swap_transaction
    if not isinstance(request, dict) or request.get("cluster") != "devnet":
        raise ValueError("devnet_pump_plan_request_must_be_devnet")
    if venue not in {"pump", "pumpswap"} or leg not in {"buy", "sell"}:
        raise ValueError("devnet_pump_venue_or_leg_invalid")
    if not isinstance(accounts, dict) or not isinstance(account_evidence, dict):
        raise ValueError("devnet_pump_plan_account_map_invalid")
    wallet = accounts.get("user")
    mint = accounts.get("base_mint")
    quote_mint = accounts.get("quote_mint")
    curve_or_pool = accounts.get("bonding_curve") if venue == "pump" else accounts.get("pool")
    if (wallet != request.get("wallet") or curve_or_pool != request.get("pool")
        or mint is None or quote_mint is None
        or quote_mint != "So11111111111111111111111111111111111111112"):
        raise ValueError("devnet_pump_plan_request_account_binding_mismatch")
    if (accounts.get("base_token_program") is None or accounts.get("quote_token_program") is None):
        raise ValueError("devnet_pump_plan_token_program_missing")
    input_amount = int(request.get("input_amount_raw", 0))
    minimum_output = int(request.get("minimum_output_raw", 0))
    if input_amount <= 0 or minimum_output <= 0:
        raise ValueError("devnet_pump_plan_amount_invalid")
    if leg == "buy":
        if request.get("input_mint") != quote_mint or request.get("output_mint") != mint:
            raise ValueError("devnet_pump_buy_mint_direction_invalid")
        amount_raw, limit_amount_raw = minimum_output, input_amount
    else:
        if request.get("input_mint") != mint or request.get("output_mint") != quote_mint:
            raise ValueError("devnet_pump_sell_mint_direction_invalid")
        amount_raw, limit_amount_raw = input_amount, minimum_output
    unsigned_b64 = build_unsigned_swap_transaction(
        venue=venue, leg=leg, accounts=accounts,
        amount_raw=amount_raw, limit_amount_raw=limit_amount_raw,
        recent_blockhash=recent_blockhash,
    )
    plan = {
        "status": "unsigned_devnet_plan", "cluster": "devnet",
        "signed": False, "simulated": False, "broadcast": False,
        "execution_ready": False, "paper_fill_created": False,
        "unsigned_transaction_base64": unsigned_b64,
        "wallet": wallet, "mint": mint, "quote_mint": quote_mint,
        "curve_or_pool": curve_or_pool, "venue": venue, "leg": leg,
        "amount_raw": str(amount_raw), "limit_amount_raw": str(limit_amount_raw),
        "input_mint": request["input_mint"], "output_mint": request["output_mint"],
        "input_amount_raw": str(input_amount), "minimum_output_raw": str(minimum_output),
        "base_token_program": accounts["base_token_program"],
        "quote_token_program": accounts["quote_token_program"],
        "pool_base_vault": accounts.get("pool_base_token_account"),
        "pool_quote_vault": accounts.get("pool_quote_token_account"),
        "account_evidence": account_evidence,
    }
    _account_evidence_entries(plan)
    bound_request = dict(request)
    request_evidence = dict(request.get("request_evidence") or {})
    request_evidence.update({"venue": venue, "leg": leg, "account_evidence": account_evidence})
    bound_request["request_evidence"] = request_evidence
    return {"request": bound_request, "unsigned_plan": plan}


async def execute_devnet_pump_swap(conn, *, request:dict[str,Any], unsigned_plan:dict[str,Any],
    expected_account_id:str, rpc_a:str, rpc_b:str, confirm_devnet_execution:bool=False) -> dict[str,Any]:
    required={"status","cluster","signed","simulated","broadcast","execution_ready","paper_fill_created",
      "unsigned_transaction_base64","wallet","mint","quote_mint","curve_or_pool","venue","leg",
      "amount_raw","limit_amount_raw","input_mint","output_mint","input_amount_raw","minimum_output_raw","account_evidence","base_token_program","quote_token_program"}
    if not isinstance(unsigned_plan,dict) or not required.issubset(unsigned_plan):
        raise ValueError("devnet_pump_unsigned_plan_incomplete")
    if (unsigned_plan["cluster"]!="devnet" or unsigned_plan["status"]!="unsigned_devnet_plan"
      or unsigned_plan["signed"] is not False or unsigned_plan["simulated"] is not False
      or unsigned_plan["broadcast"] is not False or unsigned_plan["execution_ready"] is not False
      or unsigned_plan["paper_fill_created"] is not False):
        raise ValueError("devnet_pump_plan_state_invalid")
    if (unsigned_plan["wallet"]!=request.get("wallet") or unsigned_plan["curve_or_pool"]!=request.get("pool")
      or unsigned_plan["input_mint"]!=request.get("input_mint") or unsigned_plan["output_mint"]!=request.get("output_mint")
      or str(unsigned_plan["input_amount_raw"])!=str(request.get("input_amount_raw"))
      or str(unsigned_plan["minimum_output_raw"])!=str(request.get("minimum_output_raw"))):
        raise ValueError("devnet_pump_plan_request_mismatch")
    if request.get("cluster") != "devnet":
        raise ValueError("devnet_pump_cluster_must_be_devnet")
    if not isinstance(request.get("request_evidence"), dict) or request["request_evidence"].get("account_evidence") != unsigned_plan["account_evidence"]:
        raise ValueError("devnet_pump_journal_evidence_binding_mismatch")
    if unsigned_plan["venue"] not in {"pump", "pumpswap"} or unsigned_plan["leg"] not in {"buy", "sell"}:
        raise ValueError("devnet_pump_venue_or_leg_invalid")
    if unsigned_plan["quote_mint"] != "So11111111111111111111111111111111111111112":
        raise ValueError("devnet_pump_quote_mint_not_supported_yet")
    if unsigned_plan["leg"] == "buy":
        amount_bindings_match = (
            str(unsigned_plan["limit_amount_raw"]) == str(unsigned_plan["input_amount_raw"])
            and str(unsigned_plan["amount_raw"]) == str(unsigned_plan["minimum_output_raw"])
        )
        expected_pair = (unsigned_plan["quote_mint"], unsigned_plan["mint"])
    else:
        amount_bindings_match = (
            str(unsigned_plan["amount_raw"]) == str(unsigned_plan["input_amount_raw"])
            and str(unsigned_plan["limit_amount_raw"]) == str(unsigned_plan["minimum_output_raw"])
        )
        expected_pair = (unsigned_plan["mint"], unsigned_plan["quote_mint"])
    if not amount_bindings_match:
        raise ValueError("devnet_pump_amount_direction_binding_mismatch")
    if (unsigned_plan["input_mint"], unsigned_plan["output_mint"]) != expected_pair:
        raise ValueError("devnet_pump_leg_mint_direction_mismatch")
    reservation=await reserve_execution(conn,request); eid=UUID(str(request["execution_id"])); phase=reservation["status"]
    if phase not in {"planned","signed","simulated"}:
        return {"status":"existing_execution_requires_recovery","execution_id":reservation["execution_id"],"stored_status":phase,"broadcasted":False}
    stored=await load_execution(conn,eid)
    if stored is None: raise RuntimeError("devnet_pump_journal_record_missing")
    signature=None
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as account_session:
            account_quorum = await verify_pump_devnet_accounts_on_two_rpcs(
                account_session, rpc_a, rpc_b, unsigned_plan,
            )
        from .turnkey_signer import sign_devnet_pump_transaction
        signed=await sign_devnet_pump_transaction(unsigned_plan["unsigned_transaction_base64"],
          expected_account_id=expected_account_id,expected_public_key=unsigned_plan["wallet"],
          expected_mint=unsigned_plan["mint"],expected_quote_mint=unsigned_plan["quote_mint"],
          expected_curve_or_pool=unsigned_plan["curve_or_pool"],expected_amount=unsigned_plan["amount_raw"],
          expected_limit_amount=unsigned_plan["limit_amount_raw"],venue=unsigned_plan["venue"],leg=unsigned_plan["leg"],
          expected_pool_base_vault=unsigned_plan.get("pool_base_vault"),
          expected_pool_quote_vault=unsigned_plan.get("pool_quote_vault"),
          expected_base_token_program=unsigned_plan["base_token_program"],
          expected_quote_token_program=unsigned_plan["quote_token_program"])
        signed_b64=signed["signed_transaction"]
        signature=verify_signed_transaction_pair(unsigned_plan["unsigned_transaction_base64"],signed_b64,unsigned_plan["wallet"])
        unsigned_hash=_sha(unsigned_plan["unsigned_transaction_base64"]); signed_hash=_sha(signed_b64)
        if phase=="planned":
            await transition_execution(conn,eid,"planned","signed",signature=signature,unsigned_hash=unsigned_hash,signed_hash=signed_hash); phase="signed"
        elif stored.get("signature")!=signature or stored.get("unsigned_transaction_sha256")!=unsigned_hash or stored.get("signed_transaction_sha256")!=signed_hash:
            raise RuntimeError("devnet_pump_resumed_signature_conflict")
        await append_execution_event(conn,eid,"turnkey_signed","turnkey",{"cluster":"devnet","signed_hash":signed_hash,"broadcasted":False},signature=signature)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            simulation=await simulate_signed_on_two_rpcs(session,rpc_a,rpc_b,signed_b64)
            if phase=="signed": await transition_execution(conn,eid,"signed","simulated"); phase="simulated"
            await append_execution_event(conn,eid,"dual_simulation_passed","dual_rpc",{"rpc_a":simulation["rpc_a"],"rpc_b":simulation["rpc_b"],"signature_verified":True,"account_quorum":account_quorum},signature=signature)
            try:
                result=await _broadcast_pump(session,rpc_a,rpc_b,signed_b64,signature,wallet=unsigned_plan["wallet"],simulation=simulation,confirm=confirm_devnet_execution)
                receipt = {
                    "cluster": "devnet",
                    "message_digest": signed_hash,
                    "signature": result.get("signature"),
                    "accepted": result.get("status") in {
                        "broadcast_accepted", "already_submitted",
                        "submission_observed_after_transport_error",
                    },
                    "finalized": False,
                }
                try:
                    validate_devnet_pump_submission_receipt(
                        receipt, expected_message_digest=signed_hash,
                        expected_signature=signature, simulation=simulation,
                        devnet_permit_approved=True,
                    )
                except ValueError as exc:
                    await transition_execution(conn,eid,"simulated","unknown",
                                                failure_code="submission_receipt_contract_invalid")
                    await append_execution_event(
                        conn,eid,"recovery_observed","receipt_validator",
                        {"status":"submission_receipt_contract_invalid","retry_forbidden":True},
                        signature=signature,
                    )
                    return {"status":"unknown","execution_id":str(eid),
                            "signature":signature,"broadcasted":"unknown",
                            "failure_code":str(exc)}
            except DevnetOrcaExecutionError as exc:
                code=_failure(exc)
                if code in {"devnet_pump_explicit_confirmation_required","devnet_pump_broadcast_not_approved"}:
                    return {"status":"awaiting_manual_devnet_approval","execution_id":str(eid),"signature":signature,"broadcasted":False,"required_gate":code}
                if code=="devnet_pump_broadcast_unknown_do_not_retry":
                    await transition_execution(conn,eid,"simulated","unknown",failure_code=code)
                    await append_execution_event(conn,eid,"recovery_observed","dual_rpc",{"status":"submission_unknown","retry_forbidden":True},signature=signature)
                    return {"status":"unknown","execution_id":str(eid),"signature":signature,"broadcasted":"unknown"}
                raise
            phase = "broadcast"
            await append_execution_event(conn,eid,"broadcast_accepted","rpc_a",{"status":result["status"],"broadcasted_now":result["broadcasted_now"]},signature=signature)
            await transition_execution(conn,eid,"simulated","broadcast")
            await wait_finalized_on_two_rpcs(session,rpc_a,rpc_b,signature)
            tx_a,tx_b=await fetch_finalized_transaction_pair(session,rpc_a,rpc_b,signature)
            reconciled=reconcile_dual_finalized_swaps(tx_a,tx_b,expected_signature=signature,expected_wallet=unsigned_plan["wallet"],
              input_mint=unsigned_plan["input_mint"],output_mint=unsigned_plan["output_mint"],
              input_amount_raw=unsigned_plan["input_amount_raw"],minimum_output_raw=unsigned_plan["minimum_output_raw"])
        evidence={"finalized_slot":reconciled["finalized_slot"],"network_fee_lamports":reconciled["network_fee_lamports"],
          "wallet_native_delta_lamports":reconciled["wallet_native_delta_lamports"],"input_amount_raw":str(reconciled["input_amount_raw"]),
          "actual_output_amount_raw":str(reconciled["actual_output_amount_raw"]),"minimum_output_raw":str(reconciled["minimum_output_raw"]),
          "dual_rpc_reconciled":True,"venue":unsigned_plan["venue"],"leg":unsigned_plan["leg"]}
        await append_execution_event(conn,eid,"provider_finalized","rpc_a",{"slot":reconciled["finalized_slot"]},signature=signature,slot=reconciled["finalized_slot"])
        await append_execution_event(conn,eid,"provider_finalized","rpc_b",{"slot":reconciled["finalized_slot"]},signature=signature,slot=reconciled["finalized_slot"])
        await transition_execution(conn,eid,"broadcast","finalized",final_evidence=evidence)
        await append_execution_event(conn,eid,"balances_reconciled","dual_rpc",evidence,signature=signature,slot=reconciled["finalized_slot"])
        await transition_execution(conn,eid,"finalized","reconciled",final_evidence=evidence)
        return {"status":"reconciled","execution_id":str(eid),"signature":signature,"broadcasted":True,**reconciled,"paper_fill_created":False,"live_enabled":False}
    except Exception as exc:
        code=_failure(exc)
        if phase in {"planned","signed","simulated"}:
            try:
                await transition_execution(conn,eid,phase,"failed",failure_code=code)
                await append_execution_event(conn,eid,"execution_failed","runner",{"failure_code":code,"broadcasted":False})
            except Exception: pass
            return {"status":"failed_before_broadcast","execution_id":str(eid),"failure_code":code,"broadcasted":False}
        if phase in {"broadcast","finalized"}:
            try:
                stored=await load_execution(conn,eid); current=stored["status"] if stored else phase
                await append_execution_event(conn,eid,"recovery_observed","runner",{"failure_code":code,"manual_recovery_required":True},signature=signature)
                if current in {"simulated","broadcast","finalized"}: await transition_execution(conn,eid,current,"unknown",failure_code=code)
            except Exception: pass
            return {"status":"unknown_requires_recovery","execution_id":str(eid),"signature":signature,"failure_code":code,"broadcasted":"possibly"}
        raise

async def recover_devnet_pump_execution(conn, execution_id:UUID, *, rpc_a:str, rpc_b:str, timeout_seconds:int=180):
    execution=await load_execution(conn,execution_id)
    if execution is None: raise ValueError("devnet_pump_execution_not_found")
    status=execution["status"]; signature=execution.get("signature")
    if status=="reconciled": return {"status":"reconciled","execution_id":str(execution_id),"signature":signature,"recovered":True,"rebroadcasted":False}
    if not signature or status in {"planned","signed","simulated","failed"}:
        return {"status":"not_submitted_or_not_recoverable","execution_id":str(execution_id),"stored_status":status,"rebroadcasted":False}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        observed=await observe_signature_on_two_rpcs(session,rpc_a,rpc_b,signature)
        if not observed["rpc_a_observed"] and not observed["rpc_b_observed"]:
            return {"status":"not_observed_no_rebroadcast","execution_id":str(execution_id),"signature":signature,"rebroadcasted":False}
        await wait_finalized_on_two_rpcs(session,rpc_a,rpc_b,signature,timeout_seconds=timeout_seconds)
        tx_a,tx_b=await fetch_finalized_transaction_pair(session,rpc_a,rpc_b,signature)
        reconciled=reconcile_dual_finalized_swaps(tx_a,tx_b,expected_signature=signature,expected_wallet=execution["wallet"],
          input_mint=execution["input_mint"],output_mint=execution["output_mint"],input_amount_raw=execution["input_amount_raw"],
          minimum_output_raw=execution["minimum_output_raw"])
    evidence={"finalized_slot":reconciled["finalized_slot"],"network_fee_lamports":reconciled["network_fee_lamports"],
      "wallet_native_delta_lamports":reconciled["wallet_native_delta_lamports"],"input_amount_raw":str(reconciled["input_amount_raw"]),
      "actual_output_amount_raw":str(reconciled["actual_output_amount_raw"]),"minimum_output_raw":str(reconciled["minimum_output_raw"]),
      "dual_rpc_reconciled":True,"recovered_after_restart":True}
    if status not in {"broadcast","unknown","finalized"}: return {"status":"recovery_state_not_supported","stored_status":status,"rebroadcasted":False}
    await append_execution_event(conn,execution_id,"recovery_observed","dual_rpc",{"status":"finalized_and_reconciled","slot":reconciled["finalized_slot"]},signature=signature,slot=reconciled["finalized_slot"])
    await append_execution_event(conn,execution_id,"provider_finalized","rpc_a",{"slot":reconciled["finalized_slot"]},signature=signature,slot=reconciled["finalized_slot"])
    await append_execution_event(conn,execution_id,"provider_finalized","rpc_b",{"slot":reconciled["finalized_slot"]},signature=signature,slot=reconciled["finalized_slot"])
    if status in {"broadcast","unknown"}: await transition_execution(conn,execution_id,status,"finalized",final_evidence=evidence)
    await append_execution_event(conn,execution_id,"balances_reconciled","dual_rpc",evidence,signature=signature,slot=reconciled["finalized_slot"])
    await transition_execution(conn,execution_id,"finalized","reconciled",final_evidence=evidence)
    return {"status":"reconciled","execution_id":str(execution_id),"signature":signature,"recovered":True,"rebroadcasted":False,**reconciled,"paper_fill_created":False,"live_enabled":False}
