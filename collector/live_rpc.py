"""Mainnet-only signed transaction lifecycle primitives.

This is the Mainnet counterpart of ``devnet_orca_execution``: same dual-RPC
discipline (two independent providers must agree on genesis, simulation,
finality and finalized metadata), but bound to the mainnet-beta genesis hash
and to the LIVE broadcast approval flag. It is deliberately separate from the
Devnet primitives: no Devnet helper, constant or error type is reused here,
so a cluster mix-up fails loudly instead of silently.

Broadcasting requires both an explicit caller confirmation and the
deploy-time ``PUMPPILOT_LIVE_BROADCAST_APPROVED=true`` flag, on top of the
gate checks in ``live_gates``. Ambiguous transport results become
``unknown`` and are never retried.

Pacing (2026-12-23, batch 4): every call through ``_rpc`` claims a
slot from the shared per-provider limiter (``collector/rpc_rate_limit``,
including the cross-process PostgreSQL claim of migration 144) BEFORE
anything is sent, so LIVE traffic can no longer multiply the
free-tier ceiling that decode/evidence/background already share.
Priority only orders access inside that unchanged ceiling:
blockhash-window-critical methods (send/simulate/isBlockhashValid)
are born aged in the evidence class and jump the queue, execution
reads are share-bounded evidence, and finalized-transaction fetches
are background. A pacing failure fails closed with
``LiveRpcPacingUnavailable`` and the request is provably never sent,
which broadcast treats distinctly from an ambiguous transport error.
HTTP 429 records the shared cooldown like every other caller.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
from datetime import datetime, timezone
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .rpc_rate_limit import (
    BACKGROUND_PRIORITY,
    EVIDENCE_PRIORITY,
    record_rpc_rate_limit,
    wait_for_rpc_url,
)

MAINNET_GENESIS_HASH = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
WSOL_MINT = "So11111111111111111111111111111111111111112"
MAX_TRANSACTION_BYTES = 1232


class LiveExecutionError(RuntimeError):
    pass


class LiveRpcPacingUnavailable(LiveExecutionError):
    """Pacing slot could not be claimed; the RPC was never sent."""


# Blockhash-window-critical: a queued slot wait can expire the exact
# transaction being simulated/broadcast, so these are born aged in
# the evidence class (jump the queue, same per-provider ceiling).
_LIVE_CRITICAL_METHODS = frozenset({
    "sendTransaction", "simulateTransaction", "isBlockhashValid",
})
# Execution-path reads: dual pairs must sample together, share-bounded
# evidence ordering inside the same ceiling.
_LIVE_EVIDENCE_METHODS = frozenset({
    "getGenesisHash", "getMultipleAccounts", "getSignatureStatuses",
    "getBlockHeight", "getSlot",
})


def live_rpc_pacing(method: str) -> tuple[str, str, bool]:
    """(priority, caller, aged) for one LIVE RPC method.

    Everything else (finalized getTransaction reconciliation and any
    future read) is background: it takes its fair share and can never
    starve decode/evidence, while the aged-evidence bound still
    guarantees critical LIVE calls the next slot under contention.
    """
    if method in _LIVE_CRITICAL_METHODS:
        return EVIDENCE_PRIORITY, "live_critical", True
    if method in _LIVE_EVIDENCE_METHODS:
        return EVIDENCE_PRIORITY, "live_evidence", False
    return BACKGROUND_PRIORITY, "live_background", False


@dataclass(frozen=True)
class RpcEndpoint:
    url: str
    bearer: str = ""


def resolve_mainnet_rpc_endpoints() -> tuple[RpcEndpoint, RpcEndpoint]:
    """Two independent Mainnet HTTPS RPC endpoints from the provider env vars."""
    endpoints = []
    for suffix in ("A", "B"):
        url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        if not url:
            raise LiveExecutionError("live_mainnet_rpc_provider_missing")
        endpoints.append(RpcEndpoint(url=url, bearer=bearer))
    _validate_rpc_pair(endpoints[0].url, endpoints[1].url)
    return endpoints[0], endpoints[1]


def _validate_rpc_pair(rpc_a: str, rpc_b: str) -> None:
    try:
        a, b = urlparse(rpc_a), urlparse(rpc_b)
    except Exception:
        raise LiveExecutionError("live_rpc_url_invalid") from None
    if a.scheme != "https" or b.scheme != "https" or not a.hostname or not b.hostname:
        raise LiveExecutionError("live_rpc_https_required")
    if a.hostname == b.hostname:
        raise LiveExecutionError("live_two_independent_rpcs_required")


def verify_signed_transaction_pair(
    unsigned_transaction_b64: str,
    signed_transaction_b64: str,
    expected_wallet: str,
) -> str:
    """Ensure Turnkey signed the exact inspected message and expected payer."""
    from solders.signature import Signature
    from solders.transaction import VersionedTransaction

    try:
        unsigned_raw = base64.b64decode(unsigned_transaction_b64, validate=True)
        signed_raw = base64.b64decode(signed_transaction_b64, validate=True)
        unsigned = VersionedTransaction.from_bytes(unsigned_raw)
        signed = VersionedTransaction.from_bytes(signed_raw)
    except Exception:
        raise LiveExecutionError("live_signed_transaction_decode_failed") from None
    if not unsigned_raw or not signed_raw or max(len(unsigned_raw), len(signed_raw)) > MAX_TRANSACTION_BYTES:
        raise LiveExecutionError("live_transaction_size_invalid")
    if bytes(unsigned.message) != bytes(signed.message):
        raise LiveExecutionError("live_signed_message_changed")
    if not signed.message.account_keys or str(signed.message.account_keys[0]) != expected_wallet:
        raise LiveExecutionError("live_signed_payer_mismatch")
    if signed.message.header.num_required_signatures != 1 or len(signed.signatures) != 1:
        raise LiveExecutionError("live_signed_signer_count_invalid")
    if signed.signatures[0] == Signature.default():
        raise LiveExecutionError("live_signature_missing")
    return str(signed.signatures[0])


async def _rpc(
    session: aiohttp.ClientSession,
    endpoint: RpcEndpoint,
    method: str,
    params: list[Any],
) -> Any:
    headers: dict[str, str] = {}
    if endpoint.bearer:
        headers["Authorization"] = f"Bearer {endpoint.bearer}"
    priority, caller, aged = live_rpc_pacing(method)
    try:
        await wait_for_rpc_url(
            endpoint.url, priority=priority, caller=caller,
            method=method, aged=aged,
            deadline_seconds=20.0 if priority == EVIDENCE_PRIORITY
            else 45.0)
    except asyncio.CancelledError:
        raise
    except Exception:
        # Fail closed: no slot, no send. Distinct type so broadcast
        # never misclassifies a provably-unsent transaction as
        # unknown/do-not-retry.
        raise LiveRpcPacingUnavailable("live_rpc_pacing_unavailable") from None
    try:
        async with session.post(
            endpoint.url,
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            headers=headers,
        ) as response:
            if response.status == 429:
                record_rpc_rate_limit(
                    endpoint.url,
                    (getattr(response, "headers", None) or {}).get("Retry-After"),
                    method=method)
            if response.status != 200:
                raise LiveExecutionError(f"live_rpc_http_{response.status}")
            payload = await response.json(content_type=None)
    except LiveExecutionError:
        raise
    except Exception:
        raise LiveExecutionError(f"live_rpc_{method}_transport_failed") from None
    if not isinstance(payload, dict) or payload.get("error") or "result" not in payload:
        raise LiveExecutionError(f"live_rpc_{method}_failed")
    return payload["result"]


async def _genesis_pair(
    session: aiohttp.ClientSession, rpc_a: RpcEndpoint, rpc_b: RpcEndpoint,
) -> None:
    genesis_a, genesis_b = await asyncio.gather(
        _rpc(session, rpc_a, "getGenesisHash", []),
        _rpc(session, rpc_b, "getGenesisHash", []),
    )
    if genesis_a != MAINNET_GENESIS_HASH or genesis_b != MAINNET_GENESIS_HASH:
        raise LiveExecutionError("live_genesis_mismatch")


def _simulation_evidence(result: dict[str, Any]) -> dict[str, int]:
    value = result.get("value") if isinstance(result, dict) else None
    context = result.get("context") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    units = value.get("unitsConsumed") if isinstance(value, dict) else None
    if not isinstance(value, dict) or value.get("err") is not None:
        raise LiveExecutionError("live_signed_simulation_failed")
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise LiveExecutionError("live_signed_simulation_slot_missing")
    if isinstance(units, bool) or not isinstance(units, int) or units <= 0:
        raise LiveExecutionError("live_signed_simulation_units_missing")
    return {"slot": slot, "units_consumed": units}


def _snapshot_account_info(info: dict[str, Any] | None) -> dict[str, Any] | None:
    if info is None:
        return None
    if not isinstance(info, dict):
        raise LiveExecutionError("live_unsigned_account_snapshot_invalid")
    owner, lamports, data = info.get("owner"), info.get("lamports"), info.get("data")
    executable = info.get("executable")
    if (not isinstance(owner, str) or isinstance(lamports, bool)
            or not isinstance(lamports, int) or lamports < 0
            or not isinstance(executable, bool)
            or not isinstance(data, list) or len(data) < 1
            or not isinstance(data[0], str)):
        raise LiveExecutionError("live_unsigned_account_snapshot_invalid")
    try:
        raw = base64.b64decode(data[0], validate=True)
    except Exception:
        raise LiveExecutionError("live_unsigned_account_snapshot_data_invalid") from None
    snapshot: dict[str, Any] = {
        "owner": owner, "lamports": lamports, "executable": executable,
        "data_sha256": hashlib.sha256(raw).hexdigest(),
    }
    token_programs = {
        "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    }
    if owner in token_programs and len(raw) >= 165:
        from solders.pubkey import Pubkey
        snapshot.update({
            "token_mint": str(Pubkey.from_bytes(raw[0:32])),
            "token_owner": str(Pubkey.from_bytes(raw[32:64])),
            "token_amount_raw": int.from_bytes(raw[64:72], "little"),
        })
    return snapshot


async def _fetch_account_snapshot_pair(
    session: aiohttp.ClientSession, rpc_a: RpcEndpoint, rpc_b: RpcEndpoint,
    addresses: list[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    result_a, result_b = await asyncio.gather(
        _rpc(session, rpc_a, "getMultipleAccounts", [
            addresses, {"encoding": "base64", "commitment": "confirmed"},
        ]),
        _rpc(session, rpc_b, "getMultipleAccounts", [
            addresses, {"encoding": "base64", "commitment": "confirmed"},
        ]),
    )
    slot_a = (result_a.get("context") or {}).get("slot") if isinstance(result_a, dict) else None
    slot_b = (result_b.get("context") or {}).get("slot") if isinstance(result_b, dict) else None
    values_a = result_a.get("value") if isinstance(result_a, dict) else None
    values_b = result_b.get("value") if isinstance(result_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0
            or abs(slot_a - slot_b) > 2
            or not isinstance(values_a, list) or not isinstance(values_b, list)
            or len(values_a) != len(addresses) or len(values_b) != len(addresses)):
        raise LiveExecutionError("live_unsigned_pre_state_quorum_invalid")
    snapshots_a = [_snapshot_account_info(value) for value in values_a]
    snapshots_b = [_snapshot_account_info(value) for value in values_b]
    if snapshots_a != snapshots_b:
        raise LiveExecutionError("live_unsigned_pre_state_provider_disagreement")
    return (
        {"slot": slot_a, "accounts": snapshots_a},
        {"slot": slot_b, "accounts": snapshots_b},
    )


def _account_state_deltas(
    addresses: list[str], pre_accounts: list[dict[str, Any] | None],
    post_accounts: list[dict[str, Any] | None],
) -> list[dict[str, Any]]:
    deltas = []
    for address, pre, post in zip(addresses, pre_accounts, post_accounts):
        pre_lamports = pre["lamports"] if pre else 0
        post_lamports = post["lamports"] if post else 0
        item: dict[str, Any] = {
            "address": address,
            "pre_lamports": pre_lamports,
            "post_lamports": post_lamports,
            "lamports_delta": post_lamports - pre_lamports,
        }
        token_pre = pre if pre and "token_amount_raw" in pre else None
        token_post = post if post and "token_amount_raw" in post else None
        if token_pre or token_post:
            if token_pre and token_post and (
                token_pre["token_mint"] != token_post["token_mint"]
                or token_pre["token_owner"] != token_post["token_owner"]
            ):
                raise LiveExecutionError("live_unsigned_token_account_identity_changed")
            token_state = token_post or token_pre
            item.update({
                "token_mint": token_state["token_mint"],
                "token_owner": token_state["token_owner"],
                "pre_token_amount_raw": token_pre["token_amount_raw"] if token_pre else 0,
                "post_token_amount_raw": token_post["token_amount_raw"] if token_post else 0,
                "token_amount_delta_raw": (
                    (token_post["token_amount_raw"] if token_post else 0)
                    - (token_pre["token_amount_raw"] if token_pre else 0)
                ),
            })
        deltas.append(item)
    return deltas


_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _decode_base58_account_indexes(value: str) -> list[int]:
    if not isinstance(value, str):
        raise LiveExecutionError("live_unsigned_inner_instruction_accounts_invalid")
    number = 0
    for char in value:
        try:
            digit = _B58_ALPHABET.index(char)
        except ValueError:
            raise LiveExecutionError("live_unsigned_inner_instruction_accounts_invalid") from None
        number = number * 58 + digit
    decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    leading_zeroes = len(value) - len(value.lstrip("1"))
    raw = (b"\x00" * leading_zeroes) + decoded
    return list(raw)



def _decode_base58_instruction_data(value: str) -> bytes:
    if not isinstance(value, str):
        raise LiveExecutionError("live_unsigned_inner_instruction_data_invalid")
    number = 0
    for char in value:
        try:
            digit = _B58_ALPHABET.index(char)
        except ValueError:
            raise LiveExecutionError("live_unsigned_inner_instruction_data_invalid") from None
        number = number * 58 + digit
    decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    leading_zeroes = len(value) - len(value.lstrip("1"))
    return (b"\x00" * leading_zeroes) + decoded

def _inner_instruction_evidence(
    simulation_result: dict[str, Any], account_keys: list[str],
    outer_instruction_count: int,
) -> list[dict[str, Any]]:
    value = simulation_result.get("value") if isinstance(simulation_result, dict) else None
    groups = value.get("innerInstructions") if isinstance(value, dict) else None
    if groups is None:
        return []
    if not isinstance(groups, list):
        raise LiveExecutionError("live_unsigned_inner_instructions_invalid")
    evidence = []
    for group in groups:
        if not isinstance(group, dict):
            raise LiveExecutionError("live_unsigned_inner_instruction_group_invalid")
        outer_index = group.get("index")
        instructions = group.get("instructions")
        if (isinstance(outer_index, bool) or not isinstance(outer_index, int)
                or outer_index < 0 or outer_index >= outer_instruction_count
                or not isinstance(instructions, list)):
            raise LiveExecutionError("live_unsigned_inner_instruction_group_invalid")
        for instruction in instructions:
            if not isinstance(instruction, dict):
                raise LiveExecutionError("live_unsigned_inner_instruction_invalid")
            program_index = instruction.get("programIdIndex")
            if isinstance(program_index, bool) or not isinstance(program_index, int):
                raise LiveExecutionError("live_unsigned_inner_instruction_program_index_invalid")
            if program_index < 0 or program_index >= len(account_keys):
                raise LiveExecutionError("live_unsigned_inner_instruction_program_index_invalid")
            raw_accounts = instruction.get("accounts")
            if isinstance(raw_accounts, str):
                account_indexes = _decode_base58_account_indexes(raw_accounts)
            elif isinstance(raw_accounts, list) and all(
                isinstance(index, int) and not isinstance(index, bool) for index in raw_accounts
            ):
                account_indexes = raw_accounts
            else:
                raise LiveExecutionError("live_unsigned_inner_instruction_accounts_invalid")
            if any(index < 0 or index >= len(account_keys) for index in account_indexes):
                raise LiveExecutionError("live_unsigned_inner_instruction_account_index_invalid")
            data = instruction.get("data", "")
            if not isinstance(data, str):
                raise LiveExecutionError("live_unsigned_inner_instruction_data_invalid")
            evidence.append({
                "outer_instruction_index": outer_index,
                "program_id": account_keys[program_index],
                "account_addresses": [account_keys[index] for index in account_indexes],
                "account_indexes": account_indexes,
                "data_sha256": hashlib.sha256(data.encode()).hexdigest(),
                "data_hex": _decode_base58_instruction_data(data).hex(),
            })
    return evidence


async def simulate_unsigned_on_two_rpcs(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    unsigned_transaction_b64: str,
    account_addresses: list[str] | None = None,
    transaction_account_keys: list[str] | None = None,
) -> dict[str, Any]:
    """Dual-simulate an unsigned message before requesting any wallet signature.

    This is a pre-sign execution sanity check only. It does not prove a
    stateful BUY→SELL round trip, exact post-state deltas, or Mainnet
    execution_ready; those remain separate evidence requirements.
    """
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    await _genesis_pair(session, rpc_a, rpc_b)
    try:
        from solders.transaction import VersionedTransaction
        from solders.signature import Signature
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
        if not tx.signatures or any(sig != Signature.default() for sig in tx.signatures):
            raise ValueError("transaction_already_signed")
        message_sha256 = hashlib.sha256(bytes(tx.message)).hexdigest()
        transaction_sha256 = hashlib.sha256(raw).hexdigest()
    except Exception:
        raise LiveExecutionError("live_unsigned_transaction_invalid_or_signed") from None
    snapshots_before: dict[str, Any] | None = None
    if account_addresses is not None:
        if (not isinstance(account_addresses, list) or not 1 <= len(account_addresses) <= 64
                or any(not isinstance(address, str) for address in account_addresses)
                or len(set(account_addresses)) != len(account_addresses)):
            raise LiveExecutionError("live_unsigned_account_address_list_invalid")
        try:
            from solders.pubkey import Pubkey
            for address in account_addresses:
                Pubkey.from_string(address)
        except Exception:
            raise LiveExecutionError("live_unsigned_account_address_invalid") from None
        before_a, before_b = await _fetch_account_snapshot_pair(
            session, rpc_a, rpc_b, account_addresses,
        )
        snapshots_before = {"rpc_a": before_a, "rpc_b": before_b}
    if transaction_account_keys is not None:
        if (not isinstance(transaction_account_keys, list) or not transaction_account_keys
                or any(not isinstance(key, str) for key in transaction_account_keys)):
            raise LiveExecutionError("live_unsigned_transaction_account_keys_invalid")
        static_keys = [str(key) for key in tx.message.account_keys]
        if (len(transaction_account_keys) < len(static_keys)
                or transaction_account_keys[:len(static_keys)] != static_keys):
            raise LiveExecutionError("live_unsigned_transaction_account_keys_mismatch")
        try:
            from solders.pubkey import Pubkey
            for key in transaction_account_keys:
                Pubkey.from_string(key)
        except Exception:
            raise LiveExecutionError("live_unsigned_transaction_account_keys_invalid") from None
    options = {
        "encoding": "base64", "commitment": "confirmed",
        "sigVerify": False, "replaceRecentBlockhash": False,
        "innerInstructions": transaction_account_keys is not None,
    }
    if account_addresses is not None:
        options["accounts"] = {"encoding": "base64", "addresses": account_addresses}
    sim_a, sim_b = await asyncio.gather(
        _rpc(session, rpc_a, "simulateTransaction", [unsigned_transaction_b64, options]),
        _rpc(session, rpc_b, "simulateTransaction", [unsigned_transaction_b64, options]),
    )
    evidence_a = _simulation_evidence(sim_a)
    evidence_b = _simulation_evidence(sim_b)
    if abs(evidence_a["slot"] - evidence_b["slot"]) > 2:
        raise LiveExecutionError("live_unsigned_simulation_slot_disagreement")
    account_snapshots = None
    if account_addresses is not None:
        value_a = (sim_a.get("value") or {}).get("accounts") if isinstance(sim_a, dict) else None
        value_b = (sim_b.get("value") or {}).get("accounts") if isinstance(sim_b, dict) else None
        if (not isinstance(value_a, list) or not isinstance(value_b, list)
                or len(value_a) != len(account_addresses) or len(value_b) != len(account_addresses)):
            raise LiveExecutionError("live_unsigned_post_state_missing")
        post_a = [_snapshot_account_info(value) for value in value_a]
        post_b = [_snapshot_account_info(value) for value in value_b]
        if post_a != post_b:
            raise LiveExecutionError("live_unsigned_post_state_provider_disagreement")
        if snapshots_before is None:
            raise LiveExecutionError("live_unsigned_pre_state_missing")
        before_accounts = snapshots_before["rpc_a"]["accounts"]
        deltas = _account_state_deltas(account_addresses, before_accounts, post_a)
        state_blob = json.dumps({
            "addresses": account_addresses,
            "pre": before_accounts,
            "post": post_a,
        }, sort_keys=True, separators=(",", ":")).encode()
        pre_post_same_slot = (
            snapshots_before["rpc_a"]["slot"] == evidence_a["slot"]
            and snapshots_before["rpc_b"]["slot"] == evidence_b["slot"]
        )
        account_snapshots = {
            "pre_state_slot_a": snapshots_before["rpc_a"]["slot"],
            "pre_state_slot_b": snapshots_before["rpc_b"]["slot"],
            "post_state_slot_a": evidence_a["slot"],
            "post_state_slot_b": evidence_b["slot"],
            "pre_post_same_slot": pre_post_same_slot,
            "exact_delta_ready": pre_post_same_slot,
            "delta_scope": "observed_pre_snapshot_to_simulated_post_snapshot",
            "accounts": [
                {"address": address, "pre": pre, "post": post}
                for address, pre, post in zip(account_addresses, before_accounts, post_a)
            ],
            "deltas": deltas,
            "state_digest_sha256": hashlib.sha256(state_blob).hexdigest(),
            "provider_state_agreement": True,
        }
    inner_instruction_evidence = None
    if transaction_account_keys is not None:
        outer_instruction_count = len(list(tx.message.instructions))
        inner_a = _inner_instruction_evidence(
            sim_a, transaction_account_keys, outer_instruction_count,
        )
        inner_b = _inner_instruction_evidence(
            sim_b, transaction_account_keys, outer_instruction_count,
        )
        if inner_a != inner_b:
            raise LiveExecutionError("live_unsigned_inner_instruction_provider_disagreement")
        inner_instruction_evidence = inner_a
    return {
        "passed": True, "signature_verified": False,
        "inner_instruction_evidence": inner_instruction_evidence,
        "message_sha256": message_sha256,
        "transaction_sha256": transaction_sha256,
        "rpc_a": evidence_a, "rpc_b": evidence_b,
        "slot_delta": abs(evidence_a["slot"] - evidence_b["slot"]),
        "account_snapshots": account_snapshots,
        "execution_ready": False,
    }


async def simulate_signed_on_two_rpcs(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signed_transaction_b64: str,
) -> dict[str, Any]:
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    await _genesis_pair(session, rpc_a, rpc_b)
    try:
        from solders.transaction import VersionedTransaction
        signed_raw = base64.b64decode(signed_transaction_b64, validate=True)
        signed_tx = VersionedTransaction.from_bytes(signed_raw)
        if not signed_tx.signatures:
            raise ValueError("signature_missing")
        signature = str(signed_tx.signatures[0])
    except Exception:
        raise LiveExecutionError("live_signed_transaction_decode_failed") from None
    sim_a, sim_b = await asyncio.gather(
        _rpc(session, rpc_a, "simulateTransaction", [signed_transaction_b64, {
            "encoding": "base64", "commitment": "confirmed",
            "sigVerify": True, "replaceRecentBlockhash": False,
        }]),
        _rpc(session, rpc_b, "simulateTransaction", [signed_transaction_b64, {
            "encoding": "base64", "commitment": "confirmed",
            "sigVerify": True, "replaceRecentBlockhash": False,
        }]),
    )
    evidence_a = _simulation_evidence(sim_a)
    evidence_b = _simulation_evidence(sim_b)
    if abs(evidence_a["slot"] - evidence_b["slot"]) > 32:
        raise LiveExecutionError("live_signed_simulation_slot_spread")
    return {"rpc_a": evidence_a, "rpc_b": evidence_b, "signature_verified": True,
            "signature": signature}


async def _signature_status(
    session: aiohttp.ClientSession, rpc: RpcEndpoint, signature: str,
) -> dict[str, Any] | None:
    result = await _rpc(
        session, rpc, "getSignatureStatuses",
        [[signature], {"searchTransactionHistory": True}],
    )
    values = result.get("value") if isinstance(result, dict) else None
    if not isinstance(values, list) or not values:
        raise LiveExecutionError("live_signature_status_missing")
    status = values[0]
    if status is not None and not isinstance(status, dict):
        raise LiveExecutionError("live_signature_status_invalid")
    if status is not None and status.get("err") is not None:
        raise LiveExecutionError("live_transaction_failed_on_chain")
    return status


async def confirm_not_landed_on_two_rpcs(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signature: str,
    *,
    last_valid_block_height: int,
    recent_blockhash: str,
) -> dict[str, Any]:
    """Prove non-landing only after expiry and dual finalized history checks."""
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    if not isinstance(signature, str) or not signature.strip():
        raise LiveExecutionError("not_landed_signature_missing")
    if (isinstance(last_valid_block_height, bool)
            or not isinstance(last_valid_block_height, int)
            or last_valid_block_height <= 0):
        raise LiveExecutionError("not_landed_blockhash_expiry_invalid")
    if (not isinstance(recent_blockhash, str)
            or not 32 <= len(recent_blockhash) <= 44):
        raise LiveExecutionError("not_landed_recent_blockhash_invalid")
    await _genesis_pair(session, rpc_a, rpc_b)

    async def observe(rpc: RpcEndpoint) -> tuple[dict[str, Any] | None, int, int]:
        status_result, height, slot = await asyncio.gather(
            _rpc(session, rpc, "getSignatureStatuses",
                 [[signature], {"searchTransactionHistory": True}]),
            _rpc(session, rpc, "getBlockHeight", [{"commitment": "finalized"}]),
            _rpc(session, rpc, "getSlot", [{"commitment": "finalized"}]),
        )
        values = status_result.get("value") if isinstance(status_result, dict) else None
        if not isinstance(values, list) or len(values) != 1:
            raise LiveExecutionError("not_landed_signature_status_invalid")
        status = values[0]
        if status is not None and not isinstance(status, dict):
            raise LiveExecutionError("not_landed_signature_status_invalid")
        if (isinstance(height, bool) or not isinstance(height, int) or height <= 0
                or isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0):
            raise LiveExecutionError("not_landed_finalized_context_invalid")
        return status, height, slot

    (status_a, height_a, slot_a), (status_b, height_b, slot_b) = await asyncio.gather(
        observe(rpc_a), observe(rpc_b),
    )
    if status_a is not None or status_b is not None:
        raise LiveExecutionError("not_landed_signature_observed")
    if height_a <= last_valid_block_height or height_b <= last_valid_block_height:
        raise LiveExecutionError("not_landed_blockhash_not_expired_on_both_rpcs")
    provider_a, provider_b = urlparse(rpc_a.url).hostname, urlparse(rpc_b.url).hostname
    if not provider_a or not provider_b or provider_a == provider_b:
        raise LiveExecutionError("not_landed_provider_identity_invalid")
    checked_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    proof = {
        "provider_a": provider_a, "provider_b": provider_b,
        "signature": signature, "status_a": None, "status_b": None,
        "genesis_hash": MAINNET_GENESIS_HASH,
        "commitment": "finalized", "search_transaction_history": True,
        "last_valid_block_height": last_valid_block_height,
        "recent_blockhash": recent_blockhash,
        "finalized_block_height_a": height_a,
        "finalized_block_height_b": height_b,
        "finalized_slot_a": slot_a, "finalized_slot_b": slot_b,
        "checked_at": checked_at,
    }
    proof_digest = hashlib.sha256(json.dumps(
        proof, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")).hexdigest()
    return {
        "attempt_status": "confirmed_not_landed", "status": "confirmed_not_landed",
        "signature": signature, "recent_blockhash": recent_blockhash,
        "slot": min(slot_a, slot_b), "observed_at": checked_at,
        "provider_count": 2, "provider_agreement": True, "dual_rpc_reconciled": True,
        "attempt_cost_evidence_complete": True,
        "meta_fee_lamports": 0, "priority_fee_lamports": 0,
        "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
        "rent_refund_lamports": 0,
        "not_landed_proof": proof, "not_landed_proof_sha256": proof_digest,
        "rebroadcasted": False,
    }


async def broadcast_idempotently(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signed_transaction_b64: str,
    signature: str,
    *,
    expected_wallet: str,
    simulation_evidence: dict[str, Any],
    execution_status: str,
    confirm_live_execution: bool = False,
) -> dict[str, Any]:
    """Broadcast once only. Ambiguous transport results become unknown, never retried."""
    from solders.transaction import VersionedTransaction
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    if execution_status != "simulated":
        raise LiveExecutionError("live_execution_not_in_simulated_state")
    if (not isinstance(simulation_evidence, dict)
            or simulation_evidence.get("signature") != signature
            or simulation_evidence.get("signature_verified") is not True
            or not isinstance(simulation_evidence.get("rpc_a"), dict)
            or not isinstance(simulation_evidence.get("rpc_b"), dict)):
        raise LiveExecutionError("live_dual_signed_simulation_required")
    slot_a = simulation_evidence["rpc_a"].get("slot")
    slot_b = simulation_evidence["rpc_b"].get("slot")
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int)
            or isinstance(slot_b, bool) or not isinstance(slot_b, int)
            or slot_a <= 0 or slot_b <= 0 or abs(slot_a - slot_b) > 32):
        raise LiveExecutionError("live_dual_signed_simulation_invalid")
    try:
        raw = base64.b64decode(signed_transaction_b64, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise LiveExecutionError("live_broadcast_transaction_decode_failed") from None
    if (not tx.signatures or str(tx.signatures[0]) != signature
            or not tx.message.account_keys
            or str(tx.message.account_keys[0]) != expected_wallet
            or tx.message.header.num_required_signatures != 1):
        raise LiveExecutionError("live_broadcast_signature_binding_mismatch")
    blockhash = str(tx.message.recent_blockhash)
    valid_a, valid_b = await asyncio.gather(
        _rpc(session, rpc_a, "isBlockhashValid", [blockhash, {"commitment": "confirmed"}]),
        _rpc(session, rpc_b, "isBlockhashValid", [blockhash, {"commitment": "confirmed"}]),
    )
    if valid_a.get("value") is not True or valid_b.get("value") is not True:
        raise LiveExecutionError("live_blockhash_not_valid_before_broadcast")
    await _genesis_pair(session, rpc_a, rpc_b)
    if confirm_live_execution is not True:
        raise LiveExecutionError("live_explicit_execution_confirmation_required")
    if os.getenv("PUMPPILOT_LIVE_BROADCAST_APPROVED", "").strip().lower() != "true":
        raise LiveExecutionError("live_broadcast_not_approved")
    statuses = await asyncio.gather(
        _signature_status(session, rpc_a, signature),
        _signature_status(session, rpc_b, signature),
    )
    if any(status is not None for status in statuses):
        return {"status": "already_submitted", "signature": signature, "broadcasted_now": False}
    try:
        returned = await _rpc(
            session, rpc_a, "sendTransaction",
            [signed_transaction_b64, {
                "encoding": "base64", "skipPreflight": False,
                "preflightCommitment": "confirmed", "maxRetries": 0,
            }],
        )
    except LiveRpcPacingUnavailable:
        # No pacing slot was claimed, so sendTransaction provably
        # never left this process: stay in simulated state and let
        # the caller retry later instead of marking unknown.
        raise
    except LiveExecutionError:
        # The request may have reached the cluster despite a transport failure.
        observed = await asyncio.gather(
            _signature_status(session, rpc_a, signature),
            _signature_status(session, rpc_b, signature),
        )
        if any(status is not None for status in observed):
            return {"status": "submission_observed_after_transport_error",
                    "signature": signature, "broadcasted_now": False}
        raise LiveExecutionError("live_broadcast_unknown_do_not_retry") from None
    if returned != signature:
        raise LiveExecutionError("live_broadcast_signature_mismatch")
    return {"status": "broadcast_accepted", "signature": signature, "broadcasted_now": True}


async def wait_finalized_on_two_rpcs(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signature: str,
    *,
    timeout_seconds: int = 180,
    poll_seconds: float = 2.0,
) -> dict[str, Any]:
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    await _genesis_pair(session, rpc_a, rpc_b)
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    last = [None, None]
    while asyncio.get_running_loop().time() < deadline:
        last = await asyncio.gather(
            _signature_status(session, rpc_a, signature),
            _signature_status(session, rpc_b, signature),
        )
        if all(status is not None and status.get("confirmationStatus") == "finalized"
               for status in last):
            slots = [status.get("slot") for status in last]
            if any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0 for slot in slots):
                raise LiveExecutionError("live_finalized_slot_missing")
            if abs(slots[0] - slots[1]) > 32:
                raise LiveExecutionError("live_finality_slot_disagreement")
            return {"status": "finalized_on_both_rpcs", "slot_a": slots[0], "slot_b": slots[1]}
        await asyncio.sleep(poll_seconds)
    raise LiveExecutionError("live_dual_finality_timeout")


def _token_amount_for_owner_mint(balances: list[dict[str, Any]], owner: str, mint: str) -> int:
    total = 0
    for item in balances or []:
        if item.get("owner") != owner or item.get("mint") != mint:
            continue
        amount = (item.get("uiTokenAmount") or {}).get("amount")
        if not isinstance(amount, str) or not amount.isdigit():
            raise LiveExecutionError("live_token_balance_raw_invalid")
        total += int(amount)
    return total


_COMPUTE_BUDGET_PROGRAM = "ComputeBudget111111111111111111111111111111"
_MAX_COMPUTE_UNITS = 1_400_000
_DEFAULT_COMPUTE_UNITS_PER_INSTRUCTION = 200_000


def _decode_base58(value: str) -> bytes:
    if not isinstance(value, str) or not value:
        raise LiveExecutionError("live_compute_budget_instruction_data_invalid")
    try:
        return _decode_base58_instruction_data(value)
    except LiveExecutionError:
        raise LiveExecutionError("live_compute_budget_instruction_data_invalid") from None


def _priority_fee_from_message(message: dict[str, Any], meta: dict[str, Any]) -> dict[str, int] | None:
    """Derive exact priority fee from the finalized message's compute-budget instructions."""
    keys = message.get("accountKeys")
    instructions = message.get("instructions")
    if not isinstance(keys, list) or not isinstance(instructions, list):
        return None
    price_micro_lamports = 0
    has_price_instruction = False
    requested_limit = None
    non_budget_instruction_count = 0
    for instruction in instructions:
        if not isinstance(instruction, dict):
            raise LiveExecutionError("live_compute_budget_instruction_invalid")
        program_id = instruction.get("programId")
        program_index = instruction.get("programIdIndex")
        if program_id is None and isinstance(program_index, int) and not isinstance(program_index, bool):
            if 0 <= program_index < len(keys):
                key = keys[program_index]
                program_id = key.get("pubkey") if isinstance(key, dict) else key
        if not isinstance(program_id, str):
            return None
        if program_id != _COMPUTE_BUDGET_PROGRAM:
            non_budget_instruction_count += 1
            continue
        data = _decode_base58(instruction.get("data"))
        if not data:
            raise LiveExecutionError("live_compute_budget_instruction_data_invalid")
        if data[0] == 2:
            if len(data) != 5 or requested_limit is not None:
                raise LiveExecutionError("live_compute_unit_limit_instruction_invalid")
            requested_limit = int.from_bytes(data[1:5], "little")
        elif data[0] == 3:
            if len(data) != 9 or has_price_instruction:
                raise LiveExecutionError("live_compute_unit_price_instruction_invalid")
            has_price_instruction = True
            price_micro_lamports = int.from_bytes(data[1:9], "little")
        elif data[0] in (1, 4):
            if len(data) != 5:
                raise LiveExecutionError("live_compute_budget_instruction_data_invalid")
        else:
            raise LiveExecutionError("live_compute_budget_instruction_data_invalid")
    if requested_limit is not None and (
        isinstance(requested_limit, bool) or not 1 <= requested_limit <= _MAX_COMPUTE_UNITS
    ):
        raise LiveExecutionError("live_compute_unit_limit_invalid")
    if requested_limit is None:
        requested_limit = min(
            _MAX_COMPUTE_UNITS,
            non_budget_instruction_count * _DEFAULT_COMPUTE_UNITS_PER_INSTRUCTION,
        )
    if isinstance(requested_limit, bool) or not 0 <= requested_limit <= _MAX_COMPUTE_UNITS:
        raise LiveExecutionError("live_compute_unit_limit_invalid")
    consumed = meta.get("computeUnitsConsumed")
    if consumed is not None and (
        isinstance(consumed, bool) or not isinstance(consumed, int)
        or consumed < 0 or consumed > requested_limit
    ):
        raise LiveExecutionError("live_compute_units_consumed_invalid")
    priority = (price_micro_lamports * requested_limit + 999_999) // 1_000_000
    return {
        "priority_fee_lamports": priority,
        "compute_unit_price_micro_lamports": price_micro_lamports,
        "compute_unit_limit": requested_limit,
    }


_JITO_TIP_ACCOUNTS = frozenset({
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
})
_SYSTEM_PROGRAM = "11111111111111111111111111111111"

_ASSOCIATED_TOKEN_PROGRAM = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
_TOKEN_PROGRAMS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
})


def _finalized_instruction_rows(
    message: dict[str, Any], meta: dict[str, Any], account_keys: list[str],
) -> list[dict[str, Any]] | None:
    outer = message.get("instructions")
    inner = meta.get("innerInstructions")
    if not isinstance(outer, list) or not isinstance(inner, list):
        return None
    rows: list[dict[str, Any]] = []
    for instruction in outer:
        if not isinstance(instruction, dict):
            raise LiveExecutionError("live_rent_outer_instruction_invalid")
        program_id = instruction.get("programId")
        program_index = instruction.get("programIdIndex")
        if program_id is None and isinstance(program_index, int) and not isinstance(program_index, bool):
            if program_index < 0 or program_index >= len(account_keys):
                raise LiveExecutionError("live_rent_program_index_invalid")
            program_id = account_keys[program_index]
        if not isinstance(program_id, str):
            raise LiveExecutionError("live_rent_program_id_missing")
        indexes = _instruction_account_indexes(instruction.get("accounts"))
        if any(index >= len(account_keys) for index in indexes):
            raise LiveExecutionError("live_rent_account_index_invalid")
        data = _decode_base58_instruction_data(instruction.get("data"))
        rows.append({
            "program_id": program_id, "account_indexes": indexes,
            "account_addresses": [account_keys[index] for index in indexes],
            "data": data,
        })
    for instruction in _inner_instruction_evidence(
        {"value": {"innerInstructions": inner}}, account_keys, len(outer),
    ):
        rows.append({
            "program_id": instruction["program_id"],
            "account_indexes": instruction["account_indexes"],
            "account_addresses": instruction["account_addresses"],
            "data": bytes.fromhex(instruction["data_hex"]),
        })
    return rows


def _token_balance_index(
    balances: Any, account_count: int, expected_wallet: str,
) -> dict[int, dict[str, Any]]:
    if not isinstance(balances, list):
        raise LiveExecutionError("live_rent_token_balances_invalid")
    result: dict[int, dict[str, Any]] = {}
    for item in balances:
        if not isinstance(item, dict):
            raise LiveExecutionError("live_rent_token_balance_entry_invalid")
        index, owner, mint = item.get("accountIndex"), item.get("owner"), item.get("mint")
        amount_obj = item.get("uiTokenAmount")
        amount = amount_obj.get("amount") if isinstance(amount_obj, dict) else None
        if (isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < account_count
                or not isinstance(owner, str) or not isinstance(mint, str)
                or not isinstance(amount, str) or not amount.isdigit()):
            raise LiveExecutionError("live_rent_token_balance_entry_invalid")
        if index in result:
            raise LiveExecutionError("live_rent_duplicate_token_balance_index")
        if owner == expected_wallet:
            result[index] = {"owner": owner, "mint": mint, "amount": int(amount)}
    return result


def _rent_cashflow_evidence(
    message: dict[str, Any], meta: dict[str, Any], account_keys: list[str],
    pre_lamports: list[int], post_lamports: list[int], expected_wallet: str,
) -> dict[str, Any] | None:
    """Track wallet-funded account creation and observed token-account rent refunds."""
    if meta.get("err") is not None:
        return {
            "rent_deposit_lamports": 0, "rent_refund_lamports": 0,
            "rent_still_locked_lamports": 0, "rent_deposit_accounts": [],
            "rent_refund_accounts": [], "rent_evidence_complete": True,
            "rent_source": "finalized_failed_transaction_atomic_rollback",
        }
    rows = _finalized_instruction_rows(message, meta, account_keys)
    if rows is None:
        return None
    pre_tokens = _token_balance_index(meta.get("preTokenBalances"), len(account_keys), expected_wallet)
    post_tokens = _token_balance_index(meta.get("postTokenBalances"), len(account_keys), expected_wallet)
    close_instruction_indexes = {
        row["account_indexes"][0] for row in rows
        if row["program_id"] in _TOKEN_PROGRAMS
        and row["data"] and row["data"][0] == 9
        and row["account_indexes"]
    }

    deposits = 0
    deposit_accounts: list[dict[str, Any]] = []
    for row in rows:
        if row["program_id"] != _SYSTEM_PROGRAM:
            continue
        data = row["data"]
        if len(data) < 4:
            continue
        discriminator = int.from_bytes(data[:4], "little")
        if discriminator == 0:
            if len(data) != 52 or len(row["account_indexes"]) != 2:
                raise LiveExecutionError("live_rent_create_account_instruction_invalid")
            payer_index, new_account_index = row["account_indexes"]
            if row["account_addresses"][0] != expected_wallet:
                continue
            lamports = int.from_bytes(data[4:12], "little")
            created_owner = _encode_base58_instruction_data(data[20:52])
            if created_owner not in _TOKEN_PROGRAMS:
                return None
            if lamports <= 0 or pre_lamports[new_account_index] != 0:
                raise LiveExecutionError("live_rent_create_account_balance_mismatch")
            if post_lamports[new_account_index] < lamports:
                if new_account_index in close_instruction_indexes and post_lamports[new_account_index] == 0:
                    return None
                raise LiveExecutionError("live_rent_create_account_balance_mismatch")
            deposits += lamports
            deposit_accounts.append({
                "account": row["account_addresses"][1],
                "lamports": lamports,
                "account_index": new_account_index,
            })
        elif discriminator == 3:
            # CreateAccountWithSeed uses bincode:
            # u32 variant, Pubkey base, u64-length-prefixed UTF-8 seed,
            # u64 lamports, u64 space, Pubkey owner.
            # Only count it when the derived address and finalized token-account
            # balance both bind to this exact wallet-funded account.
            if row["account_addresses"] and row["account_addresses"][0] == expected_wallet:
                data = row["data"]
                if len(row["account_indexes"]) != 3 or len(data) < 92:
                    return None
                seed_len = int.from_bytes(data[36:44], "little")
                if seed_len > 32 or len(data) != 92 + seed_len:
                    return None
                try:
                    from solders.pubkey import Pubkey
                    base = Pubkey.from_bytes(data[4:36])
                    seed = data[44:44 + seed_len].decode("utf-8")
                    lamports_offset = 44 + seed_len
                    lamports = int.from_bytes(data[lamports_offset:lamports_offset + 8], "little")
                    space = int.from_bytes(data[lamports_offset + 8:lamports_offset + 16], "little")
                    owner = Pubkey.from_bytes(data[lamports_offset + 16:lamports_offset + 48])
                    derived = Pubkey.create_with_seed(base, seed, owner)
                except Exception:
                    return None
                _payer_index, new_account_index, _base_index = row["account_indexes"]
                if (row["account_addresses"][2] != str(base)
                        or row["account_addresses"][1] != str(derived)
                        or str(owner) not in _TOKEN_PROGRAMS):
                    return None
                if (lamports <= 0 or space <= 0
                        or pre_lamports[new_account_index] != 0
                        or post_lamports[new_account_index] < lamports
                        or new_account_index in close_instruction_indexes):
                    return None
                token = post_tokens.get(new_account_index)
                if (token is None or token["owner"] != expected_wallet
                        or new_account_index in pre_tokens):
                    return None
                deposits += lamports
                deposit_accounts.append({
                    "account": row["account_addresses"][1],
                    "lamports": lamports,
                    "account_index": new_account_index,
                })

    # An ATA create must be backed by a matching wallet-funded SystemProgram CreateAccount.
    for row in rows:
        if row["program_id"] != _ASSOCIATED_TOKEN_PROGRAM:
            continue
        data = row["data"]
        if data not in (b"", b"\x01"):
            continue
        indexes = row["account_indexes"]
        if len(indexes) < 6:
            raise LiveExecutionError("live_rent_ata_create_accounts_invalid")
        payer_index, ata_index, owner_index, mint_index = indexes[:4]
        if (row["account_addresses"][0] != expected_wallet
                or row["account_addresses"][2] != expected_wallet):
            continue
        if pre_lamports[ata_index] == 0 and ata_index not in pre_tokens:
            if ata_index not in post_tokens or post_tokens[ata_index]["mint"] != row["account_addresses"][3]:
                raise LiveExecutionError("live_rent_new_ata_post_balance_missing")
            if not any(item["account_index"] == ata_index for item in deposit_accounts):
                return None

    # Detect token accounts appearing in this transaction without a recognized ATA/system create.
    for index, token in post_tokens.items():
        if index not in pre_tokens and pre_lamports[index] == 0 and post_lamports[index] > 0:
            if not any(item["account_index"] == index for item in deposit_accounts):
                return None

    refunds = 0
    refund_accounts: list[dict[str, Any]] = []
    closed_token_indexes: set[int] = set()
    for row in rows:
        if row["program_id"] not in _TOKEN_PROGRAMS or not row["data"] or row["data"][0] != 9:
            continue
        indexes = row["account_indexes"]
        if len(indexes) < 3:
            raise LiveExecutionError("live_rent_close_account_instruction_invalid")
        account_index, destination_index, authority_index = indexes[:3]
        token = pre_tokens.get(account_index)
        if token is None:
            return None
        if row["account_addresses"][1] != expected_wallet:
            return None
        if account_index in post_tokens:
            raise LiveExecutionError("live_rent_close_account_token_balance_missing")
        if post_lamports[account_index] != 0 or pre_lamports[account_index] <= 0:
            raise LiveExecutionError("live_rent_close_account_balance_mismatch")
        token_amount = token["amount"] if token["mint"] == WSOL_MINT else 0
        if token["mint"] != WSOL_MINT and token["amount"] != 0:
            raise LiveExecutionError("live_rent_non_native_token_account_not_empty")
        if pre_lamports[account_index] < token_amount:
            raise LiveExecutionError("live_rent_native_account_balance_invalid")
        refund = pre_lamports[account_index] - token_amount
        refunds += refund
        closed_token_indexes.add(account_index)
        refund_accounts.append({
            "account": row["account_addresses"][0],
            "lamports": refund,
            "account_index": account_index,
        })

    for index in pre_tokens:
        if (index not in post_tokens and pre_lamports[index] > 0
                and post_lamports[index] == 0 and index not in closed_token_indexes):
            return None

    refunds_by_account = {
        item["account_index"]: item["lamports"] for item in refund_accounts
    }
    deposits_by_account = {
        item["account_index"]: item["lamports"] for item in deposit_accounts
    }
    locked_rent = sum(
        max(0, amount - refunds_by_account.get(index, 0))
        for index, amount in deposits_by_account.items()
    )
    return {
        "rent_deposit_lamports": deposits,
        "rent_refund_lamports": refunds,
        "rent_still_locked_lamports": locked_rent,
        "rent_deposit_accounts": deposit_accounts,
        "rent_refund_accounts": refund_accounts,
        "rent_evidence_complete": True,
        "rent_source": "finalized_system_create_and_token_close_instructions",
    }



def _encode_base58_instruction_data(raw: bytes) -> str:
    number = int.from_bytes(raw, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = _B58_ALPHABET[remainder] + encoded
    leading = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * leading) + encoded


def _instruction_account_indexes(value: Any) -> list[int]:
    if isinstance(value, list) and all(
        isinstance(index, int) and not isinstance(index, bool) and index >= 0
        for index in value
    ):
        return value
    if isinstance(value, str):
        return _decode_base58_account_indexes(value)
    raise LiveExecutionError("live_jito_tip_instruction_accounts_invalid")


def _jito_tip_evidence(
    message: dict[str, Any], meta: dict[str, Any],
    account_keys: list[str], expected_wallet: str,
) -> dict[str, Any] | None:
    """Return observed SystemProgram tip transfers; None means evidence incomplete."""
    if meta.get("err") is not None:
        return {
            "jito_tip_paid_lamports": 0, "jito_tip_transfer_count": 0,
            "jito_tip_transfers": [], "jito_tip_evidence_complete": True,
            "jito_tip_source": "finalized_failed_transaction_atomic_rollback",
        }
    outer = message.get("instructions")
    inner = meta.get("innerInstructions")
    if not isinstance(outer, list) or not isinstance(inner, list):
        return None

    transfers: list[dict[str, Any]] = []

    def inspect(program_id: str, raw_accounts: Any, raw_data: Any, source: str) -> None:
        if program_id != _SYSTEM_PROGRAM:
            return
        data = _decode_base58_instruction_data(raw_data)
        if len(data) < 4:
            return
        discriminator = int.from_bytes(data[:4], "little")
        if discriminator == 11:
            indexes = _instruction_account_indexes(raw_accounts)
            if len(indexes) >= 3 and indexes[2] < len(account_keys):
                if account_keys[indexes[2]] in _JITO_TIP_ACCOUNTS:
                    raise LiveExecutionError("live_jito_tip_transfer_with_seed_unsupported")
            return
        if discriminator != 2:
            return
        if len(data) != 12:
            raise LiveExecutionError("live_jito_tip_transfer_data_invalid")
        indexes = _instruction_account_indexes(raw_accounts)
        if len(indexes) != 2 or any(index >= len(account_keys) for index in indexes):
            raise LiveExecutionError("live_jito_tip_transfer_accounts_invalid")
        source_address, destination = account_keys[indexes[0]], account_keys[indexes[1]]
        if destination not in _JITO_TIP_ACCOUNTS:
            return
        amount = int.from_bytes(data[4:12], "little")
        if amount <= 0 or source_address != expected_wallet:
            raise LiveExecutionError("live_jito_tip_transfer_source_or_amount_ambiguous")
        transfers.append({
            "source": source_address, "destination": destination,
            "lamports": amount, "instruction_source": source,
        })

    for instruction in outer:
        if not isinstance(instruction, dict):
            raise LiveExecutionError("live_jito_tip_outer_instruction_invalid")
        program_id = instruction.get("programId")
        program_index = instruction.get("programIdIndex")
        if program_id is None and isinstance(program_index, int) and not isinstance(program_index, bool):
            if program_index < 0 or program_index >= len(account_keys):
                raise LiveExecutionError("live_jito_tip_program_index_invalid")
            program_id = account_keys[program_index]
        if not isinstance(program_id, str):
            raise LiveExecutionError("live_jito_tip_program_id_missing")
        inspect(program_id, instruction.get("accounts"), instruction.get("data"), "outer")

    inner_evidence = _inner_instruction_evidence(
        {"value": {"innerInstructions": inner}}, account_keys, len(outer),
    )
    for instruction in inner_evidence:
        raw = bytes.fromhex(instruction["data_hex"])
        inspect(
            instruction["program_id"], instruction["account_indexes"],
            _encode_base58_instruction_data(raw), "inner",
        )

    return {
        "jito_tip_paid_lamports": sum(item["lamports"] for item in transfers),
        "jito_tip_transfer_count": len(transfers),
        "jito_tip_transfers": transfers,
        "jito_tip_evidence_complete": True,
        "jito_tip_source": "finalized_system_program_transfer_instructions",
    }


def reconcile_finalized_attempt(
    transaction: dict[str, Any],
    *,
    expected_signature: str,
    expected_wallet: str,
) -> dict[str, Any]:
    """Reconcile a landed attempt, including failed swaps that still pay meta.fee.

    This records exact meta.fee, priority attribution, finalized Jito tip
    transfers and supported token-account rent cashflows. Unsupported or
    incomplete instruction evidence remains unknown and keeps the entry gate
    fail-closed.
    """
    meta = transaction.get("meta") if isinstance(transaction, dict) else None
    tx = transaction.get("transaction") if isinstance(transaction, dict) else None
    slot = transaction.get("slot") if isinstance(transaction, dict) else None
    if not isinstance(meta, dict) or not isinstance(tx, dict):
        raise LiveExecutionError("live_finalized_attempt_metadata_invalid")
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise LiveExecutionError("live_finalized_attempt_slot_missing")
    message = tx.get("message") or {}
    account_keys = message.get("accountKeys")
    signatures = tx.get("signatures")
    if not isinstance(account_keys, list) or not account_keys:
        raise LiveExecutionError("live_finalized_attempt_account_keys_missing")
    payer = account_keys[0].get("pubkey") if isinstance(account_keys[0], dict) else account_keys[0]
    if payer != expected_wallet or not isinstance(signatures, list) or not signatures or signatures[0] != expected_signature:
        raise LiveExecutionError("live_finalized_attempt_signature_binding_mismatch")
    fee = meta.get("fee")
    if isinstance(fee, bool) or not isinstance(fee, int) or fee < 0:
        raise LiveExecutionError("live_finalized_attempt_network_fee_missing")
    pre_lamports, post_lamports = meta.get("preBalances"), meta.get("postBalances")
    if (
        not isinstance(pre_lamports, list) or not isinstance(post_lamports, list)
        or not pre_lamports or len(pre_lamports) != len(post_lamports)
        or any(isinstance(x, bool) or not isinstance(x, int) or x < 0
               for x in pre_lamports + post_lamports)
    ):
        raise LiveExecutionError("live_finalized_attempt_lamport_balances_invalid")
    loaded = meta.get("loadedAddresses") or {}
    if not isinstance(loaded, dict):
        raise LiveExecutionError("live_finalized_attempt_loaded_addresses_invalid")
    loaded_writable = loaded.get("writable") or []
    loaded_readonly = loaded.get("readonly") or []
    if (
        not isinstance(loaded_writable, list) or not isinstance(loaded_readonly, list)
        or any(not isinstance(key, str) for key in loaded_writable + loaded_readonly)
    ):
        raise LiveExecutionError("live_finalized_attempt_loaded_addresses_invalid")
    normalized_keys = [
        key.get("pubkey") if isinstance(key, dict) else key
        for key in account_keys
    ]
    if any(not isinstance(key, str) for key in normalized_keys):
        raise LiveExecutionError("live_finalized_attempt_account_keys_invalid")
    all_account_keys = normalized_keys + loaded_writable + loaded_readonly
    if len(pre_lamports) != len(all_account_keys):
        raise LiveExecutionError("live_finalized_attempt_balance_account_count_mismatch")
    error = meta.get("err")
    status = "confirmed_success" if error is None else "confirmed_failure"
    block_time = transaction.get("blockTime")
    try:
        observed_at = (
            datetime.fromtimestamp(block_time, timezone.utc).isoformat().replace("+00:00", "Z")
            if isinstance(block_time, int) and not isinstance(block_time, bool) and block_time > 0
            else None
        )
    except (OverflowError, OSError, ValueError):
        raise LiveExecutionError("live_finalized_attempt_block_time_invalid") from None
    priority_message = {**message, "accountKeys": all_account_keys}
    priority = _priority_fee_from_message(priority_message, meta)
    priority_fee = None if priority is None else priority["priority_fee_lamports"]
    if priority_fee is not None and priority_fee > fee:
        raise LiveExecutionError("live_priority_fee_exceeds_meta_fee")
    if status == "confirmed_failure":
        # Solana transactions are atomic: instruction transfers and account
        # creation/closure are rolled back. Only meta.fee is charged, so do not
        # parse attempted state changes as paid tips or committed rent.
        jito = {
            "jito_tip_paid_lamports": 0, "jito_tip_transfer_count": 0,
            "jito_tip_transfers": [], "jito_tip_evidence_complete": True,
            "jito_tip_source": "finalized_failed_transaction_atomic_rollback",
        }
        rent = {
            "rent_deposit_lamports": 0, "rent_refund_lamports": 0,
            "rent_still_locked_lamports": 0, "rent_deposit_accounts": [],
            "rent_refund_accounts": [], "rent_evidence_complete": True,
            "rent_source": "finalized_failed_transaction_atomic_rollback",
        }
    else:
        jito = _jito_tip_evidence(message, meta, all_account_keys, expected_wallet)
        rent = _rent_cashflow_evidence(
            message, meta, all_account_keys, pre_lamports, post_lamports, expected_wallet,
        )
    attempt_cost_complete = (
        priority is not None
        and jito is not None and jito.get("jito_tip_evidence_complete") is True
        and rent is not None and rent.get("rent_evidence_complete") is True
    )
    return {
        "attempt_status": status,
        "status": status,
        "signature": expected_signature,
        "slot": slot,
        "finalized_slot": slot,
        "observed_at": observed_at,
        "meta_fee_lamports": fee,
        "meta_fee_source": "finalized_transaction_meta",
        "network_fee_lamports": fee,
        "wallet_native_delta_lamports": post_lamports[0] - pre_lamports[0],
        "transaction_error": error,
        "priority_fee_lamports": priority_fee,
        "priority_fee_source": "finalized_compute_budget_message" if priority is not None else None,
        "compute_unit_price_micro_lamports": None if priority is None else priority["compute_unit_price_micro_lamports"],
        "compute_unit_limit": None if priority is None else priority["compute_unit_limit"],
        "jito_tip_paid_lamports": None if jito is None else jito["jito_tip_paid_lamports"],
        "jito_tip_transfer_count": None if jito is None else jito["jito_tip_transfer_count"],
        "jito_tip_transfers": None if jito is None else jito["jito_tip_transfers"],
        "jito_tip_evidence_complete": False if jito is None else jito["jito_tip_evidence_complete"],
        "jito_tip_source": None if jito is None else jito["jito_tip_source"],
        "rent_deposit_lamports": None if rent is None else rent["rent_deposit_lamports"],
        "rent_refund_lamports": None if rent is None else rent["rent_refund_lamports"],
        "rent_still_locked_lamports": None if rent is None else rent["rent_still_locked_lamports"],
        "rent_deposit_accounts": None if rent is None else rent["rent_deposit_accounts"],
        "rent_refund_accounts": None if rent is None else rent["rent_refund_accounts"],
        "rent_evidence_complete": False if rent is None else rent["rent_evidence_complete"],
        "rent_source": None if rent is None else rent["rent_source"],
        "attempt_cost_evidence_complete": attempt_cost_complete,
        "dual_rpc_reconciled": False,
    }


def reconcile_dual_finalized_attempts(
    transaction_a: dict[str, Any],
    transaction_b: dict[str, Any],
    *,
    expected_signature: str,
    expected_wallet: str,
) -> dict[str, Any]:
    """Require identical finalized metadata from both RPCs for every landed attempt."""
    slot_a = transaction_a.get("slot") if isinstance(transaction_a, dict) else None
    slot_b = transaction_b.get("slot") if isinstance(transaction_b, dict) else None
    if slot_a != slot_b:
        raise LiveExecutionError("live_finalized_attempt_slot_disagreement")
    meta_a = transaction_a.get("meta") if isinstance(transaction_a, dict) else None
    meta_b = transaction_b.get("meta") if isinstance(transaction_b, dict) else None
    if not isinstance(meta_a, dict) or not isinstance(meta_b, dict) or meta_a != meta_b:
        raise LiveExecutionError("live_finalized_attempt_provider_metadata_disagreement")
    result_a = reconcile_finalized_attempt(
        transaction_a, expected_signature=expected_signature, expected_wallet=expected_wallet,
    )
    result_b = reconcile_finalized_attempt(
        transaction_b, expected_signature=expected_signature, expected_wallet=expected_wallet,
    )
    message_a = ((transaction_a.get("transaction") or {}).get("message"))
    message_b = ((transaction_b.get("transaction") or {}).get("message"))
    if message_a != message_b:
        raise LiveExecutionError("live_finalized_attempt_provider_message_disagreement")
    if result_a != result_b:
        raise LiveExecutionError("live_finalized_attempt_provider_disagreement")
    return {
        **result_a, "dual_rpc_reconciled": True,
        "provider_count": 2, "provider_agreement": True,
    }



def _validate_rent_history_coverage(
    attempts: list[dict[str, Any]], coverage: Any,
) -> dict[str, Any]:
    """Validate a dual-provider, fully paginated wallet-history coverage manifest.

    This checks internal consistency only. The producer must obtain the provider
    fields from independent HTTPS RPCs and retain the original responses; this
    manifest is not a cryptographic attestation from either RPC operator.
    """
    if not isinstance(coverage, dict) or coverage.get("schema_version") != 1:
        raise LiveExecutionError("live_rent_history_coverage_unproven")
    wallet = coverage.get("wallet_address")
    try:
        from solders.pubkey import Pubkey
        Pubkey.from_string(wallet)
    except Exception:
        raise LiveExecutionError("live_rent_history_coverage_wallet_invalid") from None
    if coverage.get("source") != "getSignaturesForAddress_full_pagination":
        raise LiveExecutionError("live_rent_history_coverage_source_invalid")
    if coverage.get("pagination_complete") is not True:
        raise LiveExecutionError("live_rent_history_pagination_incomplete")
    signatures = coverage.get("signatures")
    if (not isinstance(signatures, list) or not signatures or len(signatures) > 1_000_000
            or any(not isinstance(value, str) or not value for value in signatures)
            or len(set(signatures)) != len(signatures)):
        raise LiveExecutionError("live_rent_history_coverage_signatures_invalid")
    signature_digest = hashlib.sha256("\n".join(sorted(signatures)).encode("utf-8")).hexdigest()
    if coverage.get("signature_digest") != signature_digest:
        raise LiveExecutionError("live_rent_history_coverage_digest_mismatch")
    unique_attempts: dict[str, dict[str, Any]] = {}
    for attempt in attempts:
        if not isinstance(attempt, dict):
            raise LiveExecutionError("live_rent_history_attempt_invalid")
        signature = attempt.get("signature")
        slot = attempt.get("finalized_slot", attempt.get("slot"))
        if not isinstance(signature, str) or not signature:
            raise LiveExecutionError("live_rent_history_binding_invalid")
        if attempt.get("wallet_address") != wallet:
            raise LiveExecutionError("live_rent_history_wallet_binding_mismatch")
        if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
            raise LiveExecutionError("live_rent_history_binding_invalid")
        previous = unique_attempts.get(signature)
        if previous is not None and previous.get("finalized_slot", previous.get("slot")) != slot:
            raise LiveExecutionError("live_rent_history_duplicate_signature_conflict")
        unique_attempts[signature] = attempt
    if set(signatures) != set(unique_attempts):
        raise LiveExecutionError("live_rent_history_coverage_signature_set_mismatch")
    first_seen_slot = coverage.get("first_seen_slot")
    finalized_through_slot = coverage.get("finalized_through_slot")
    if (isinstance(first_seen_slot, bool) or not isinstance(first_seen_slot, int)
            or isinstance(finalized_through_slot, bool) or not isinstance(finalized_through_slot, int)
            or first_seen_slot <= 0 or finalized_through_slot < first_seen_slot):
        raise LiveExecutionError("live_rent_history_coverage_slot_range_invalid")
    attempt_slots = [int(item.get("finalized_slot", item.get("slot"))) for item in unique_attempts.values()]
    if min(attempt_slots) != first_seen_slot or max(attempt_slots) > finalized_through_slot:
        raise LiveExecutionError("live_rent_history_coverage_slot_range_mismatch")
    providers = coverage.get("providers")
    if not isinstance(providers, list) or len(providers) != 2:
        raise LiveExecutionError("live_rent_history_coverage_dual_rpc_required")
    provider_ids: set[str] = set()
    for provider in providers:
        if not isinstance(provider, dict):
            raise LiveExecutionError("live_rent_history_provider_attestation_invalid")
        provider_id = provider.get("provider_id")
        if not isinstance(provider_id, str) or not provider_id.strip() or provider_id in provider_ids:
            raise LiveExecutionError("live_rent_history_provider_identity_not_independent")
        provider_ids.add(provider_id)
        if provider.get("genesis_hash") != MAINNET_GENESIS_HASH:
            raise LiveExecutionError("live_rent_history_provider_genesis_mismatch")
        if provider.get("pagination_complete") is not True:
            raise LiveExecutionError("live_rent_history_provider_pagination_incomplete")
        if (provider.get("first_seen_slot") != first_seen_slot
                or provider.get("finalized_through_slot") != finalized_through_slot
                or provider.get("signature_count") != len(signatures)
                or provider.get("signature_digest") != signature_digest):
            raise LiveExecutionError("live_rent_history_provider_coverage_disagreement")
    return {"wallet_address": wallet, "first_seen_slot": first_seen_slot,
            "finalized_through_slot": finalized_through_slot,
            "signature_digest": signature_digest, "provider_ids": sorted(provider_ids)}


def reconcile_rent_account_history(
    attempts: list[dict[str, Any]],
    *,
    history_coverage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Aggregate rent lifecycle events by public account address across finalized attempts.

    The caller supplies a dual-provider, fully paginated wallet-history manifest.
    Every wallet transaction must be present and have complete rent evidence;
    each attempt must already be reconciled against two finalized RPC providers.
    Account indexes are deliberately ignored across transactions. Coverage
    fields are consistency-checked, not cryptographically authenticated here.
    """
    if not isinstance(attempts, list) or not attempts:
        raise LiveExecutionError("live_rent_history_attempts_missing")
    coverage = _validate_rent_history_coverage(attempts, history_coverage)

    # A replay of an identical finalized signature is idempotent. Conflicting
    # copies of the same signature indicate corrupt or mixed evidence.
    unique: dict[str, dict[str, Any]] = {}
    for attempt in attempts:
        if not isinstance(attempt, dict):
            raise LiveExecutionError("live_rent_history_attempt_invalid")
        signature = attempt.get("signature")
        slot = attempt.get("finalized_slot", attempt.get("slot"))
        if (not isinstance(signature, str) or not signature
                or isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0):
            raise LiveExecutionError("live_rent_history_binding_invalid")
        if attempt.get("dual_rpc_reconciled") is not True:
            raise LiveExecutionError("live_rent_history_dual_rpc_required")
        if attempt.get("rent_evidence_complete") is not True:
            raise LiveExecutionError("live_rent_history_rent_evidence_incomplete")
        status = attempt.get("attempt_status", attempt.get("status"))
        if status not in ("confirmed_success", "confirmed_failure"):
            raise LiveExecutionError("live_rent_history_finalized_status_invalid")
        deposits = attempt.get("rent_deposit_accounts")
        refunds = attempt.get("rent_refund_accounts")
        if not isinstance(deposits, list) or not isinstance(refunds, list):
            raise LiveExecutionError("live_rent_history_account_events_missing")
        if status == "confirmed_failure" and (deposits or refunds):
            raise LiveExecutionError("live_rent_history_failed_attempt_has_rent_events")
        normalized = {
            "signature": signature, "slot": slot, "status": status,
            "deposits": deposits, "refunds": refunds,
        }
        previous = unique.get(signature)
        if previous is not None and previous != normalized:
            raise LiveExecutionError("live_rent_history_duplicate_signature_conflict")
        unique[signature] = normalized

    events_by_account: dict[str, list[dict[str, Any]]] = {}
    for record in unique.values():
        slot, signature = record["slot"], record["signature"]
        deposits_by_address: dict[str, dict[str, Any]] = {}
        refunds_by_address: dict[str, dict[str, Any]] = {}
        for kind, entries in (("deposit", record["deposits"]), ("refund", record["refunds"])):
            seen_in_attempt: set[str] = set()
            for item in entries:
                if not isinstance(item, dict):
                    raise LiveExecutionError("live_rent_history_account_event_invalid")
                address, amount = item.get("account"), item.get("lamports")
                account_index = item.get("account_index")
                if (not isinstance(address, str) or not address
                        or isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0
                        or isinstance(account_index, bool)
                        or not isinstance(account_index, int) or account_index < 0):
                    raise LiveExecutionError("live_rent_history_account_event_invalid")
                try:
                    from solders.pubkey import Pubkey
                    Pubkey.from_string(address)
                except Exception:
                    raise LiveExecutionError("live_rent_history_account_address_invalid") from None
                if address in seen_in_attempt:
                    raise LiveExecutionError("live_rent_history_duplicate_account_event")
                seen_in_attempt.add(address)
                same_kind = deposits_by_address if kind == "deposit" else refunds_by_address
                same_kind[address] = item
                events_by_account.setdefault(address, []).append({
                    "slot": slot, "signature": signature, "kind": kind,
                    "lamports": amount, "account_index": account_index,
                })
        for address in deposits_by_address.keys() & refunds_by_address.keys():
            if deposits_by_address[address]["account_index"] != refunds_by_address[address]["account_index"]:
                raise LiveExecutionError("live_rent_history_same_transaction_account_index_disagreement")
            if deposits_by_address[address]["lamports"] != refunds_by_address[address]["lamports"]:
                raise LiveExecutionError("live_rent_history_same_transaction_amount_mismatch")

    account_results: list[dict[str, Any]] = []
    total_deposits = total_refunds = total_locked = 0
    for address, events in sorted(events_by_account.items()):
        # Transaction indexes are not comparable across signatures. If the
        # same address changes in multiple transactions at one slot, ordering
        # cannot be proven from getTransaction metadata alone.
        by_slot: dict[int, set[str]] = {}
        for event in events:
            by_slot.setdefault(event["slot"], set()).add(event["signature"])
        if any(len(signatures) > 1 for signatures in by_slot.values()):
            raise LiveExecutionError("live_rent_history_same_slot_order_ambiguous")
        events.sort(key=lambda event: (
            event["slot"], 0 if event["kind"] == "deposit" else 1,
        ))
        locked: int | None = None
        account_deposits = account_refunds = 0
        for event in events:
            amount = event["lamports"]
            if event["kind"] == "deposit":
                if locked is not None:
                    raise LiveExecutionError("live_rent_history_duplicate_open_deposit")
                locked = amount
                account_deposits += amount
            else:
                if locked is None:
                    raise LiveExecutionError("live_rent_history_refund_without_deposit")
                if amount != locked:
                    raise LiveExecutionError("live_rent_history_refund_amount_mismatch")
                locked = None
                account_refunds += amount
        account_locked = locked or 0
        total_deposits += account_deposits
        total_refunds += account_refunds
        total_locked += account_locked
        account_results.append({
            "account": address,
            "rent_deposit_lamports": account_deposits,
            "rent_refund_lamports": account_refunds,
            "rent_still_locked_lamports": account_locked,
            "lifecycle_complete": True,
        })

    return {
        "rent_history_manifest_consistent": True,
        "rent_history_complete": False,
        "rent_history_source": "dual_rpc_finalized_attempts_by_public_account_address",
        "rent_history_wallet": coverage["wallet_address"],
        "rent_history_first_seen_slot": coverage["first_seen_slot"],
        "rent_history_finalized_through_slot": coverage["finalized_through_slot"],
        "rent_history_signature_digest": coverage["signature_digest"],
        "rent_history_provider_ids": coverage["provider_ids"],
        "attempt_count": len(unique),
        "rent_deposit_lamports": total_deposits,
        "rent_refund_lamports": total_refunds,
        "rent_still_locked_lamports": total_locked,
        "rent_accounts": account_results,
        "duplicate_replay_count": len(attempts) - len(unique),
    }

def reconcile_finalized_swap(
    transaction: dict[str, Any],
    *,
    expected_signature: str,
    expected_wallet: str,
    input_mint: str,
    output_mint: str,
    input_amount_raw: int | str,
    minimum_output_raw: int | str,
) -> dict[str, Any]:
    """Reconcile the finalized transaction metadata against exact raw input/minimum output."""
    meta = transaction.get("meta") if isinstance(transaction, dict) else None
    tx = transaction.get("transaction") if isinstance(transaction, dict) else None
    if not isinstance(meta, dict) or not isinstance(tx, dict) or meta.get("err") is not None:
        raise LiveExecutionError("live_finalized_transaction_metadata_invalid")
    message = tx.get("message") or {}
    account_keys = message.get("accountKeys")
    signatures = tx.get("signatures")
    if not isinstance(account_keys, list) or not account_keys:
        raise LiveExecutionError("live_finalized_account_keys_missing")
    payer = account_keys[0].get("pubkey") if isinstance(account_keys[0], dict) else account_keys[0]
    if payer != expected_wallet or not isinstance(signatures, list) or not signatures or signatures[0] != expected_signature:
        raise LiveExecutionError("live_finalized_signature_binding_mismatch")
    fee = meta.get("fee")
    pre_lamports = meta.get("preBalances")
    post_lamports = meta.get("postBalances")
    if isinstance(fee, bool) or not isinstance(fee, int) or fee <= 0:
        raise LiveExecutionError("live_network_fee_missing")
    if not isinstance(pre_lamports, list) or not isinstance(post_lamports, list) or not pre_lamports or len(pre_lamports) != len(post_lamports):
        raise LiveExecutionError("live_lamport_balances_missing")
    if any(isinstance(x, bool) or not isinstance(x, int) or x < 0 for x in pre_lamports + post_lamports):
        raise LiveExecutionError("live_lamport_balance_invalid")
    native_delta = post_lamports[0] - pre_lamports[0]
    pre_tokens = meta.get("preTokenBalances") or []
    post_tokens = meta.get("postTokenBalances") or []
    input_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, input_mint)
    input_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, input_mint)
    output_before = _token_amount_for_owner_mint(pre_tokens, expected_wallet, output_mint)
    output_after = _token_amount_for_owner_mint(post_tokens, expected_wallet, output_mint)
    expected_input = int(input_amount_raw)
    minimum_output = int(minimum_output_raw)

    if input_mint == WSOL_MINT:
        if output_after - output_before < minimum_output:
            raise LiveExecutionError("live_output_token_delta_below_minimum")
        token_input_delta = input_before - input_after
        if token_input_delta != expected_input and -native_delta < expected_input + fee:
            raise LiveExecutionError("live_input_and_fee_delta_mismatch")
        actual_output = output_after - output_before
    elif output_mint == WSOL_MINT:
        if input_before - input_after != expected_input:
            raise LiveExecutionError("live_exact_token_input_delta_mismatch")
        wrapped_sol_delta = output_after - output_before
        if wrapped_sol_delta >= minimum_output:
            actual_output = wrapped_sol_delta
        elif native_delta + fee >= minimum_output:
            actual_output = native_delta + fee
        else:
            raise LiveExecutionError("live_native_or_wrapped_output_below_minimum")
    else:
        raise LiveExecutionError("live_swap_pair_must_include_wsol")

    return {
        "reconciled": True,
        "signature": expected_signature,
        "network_fee_lamports": fee,
        "wallet_native_delta_lamports": native_delta,
        "input_amount_raw": expected_input,
        "actual_output_amount_raw": actual_output,
        "minimum_output_raw": minimum_output,
        "paper_fill_created": False,
        "live_enabled": False,
    }


def reconcile_dual_finalized_swaps(
    transaction_a: dict[str, Any],
    transaction_b: dict[str, Any],
    **expected: Any,
) -> dict[str, Any]:
    """Require two finalized providers to agree before accepting wallet deltas."""
    slot_a = transaction_a.get("slot") if isinstance(transaction_a, dict) else None
    slot_b = transaction_b.get("slot") if isinstance(transaction_b, dict) else None
    if (isinstance(slot_a, bool) or not isinstance(slot_a, int) or slot_a <= 0
            or isinstance(slot_b, bool) or not isinstance(slot_b, int) or slot_b <= 0):
        raise LiveExecutionError("live_finalized_slot_missing")
    if slot_a != slot_b:
        raise LiveExecutionError("live_finalized_slot_disagreement")
    meta_a = transaction_a.get("meta") or {}
    meta_b = transaction_b.get("meta") or {}
    for key in ("fee", "preBalances", "postBalances", "preTokenBalances", "postTokenBalances", "err"):
        if meta_a.get(key) != meta_b.get(key):
            raise LiveExecutionError("live_finalized_provider_metadata_disagreement")
    result_a = reconcile_finalized_swap(transaction_a, **expected)
    result_b = reconcile_finalized_swap(transaction_b, **expected)
    if result_a != result_b:
        raise LiveExecutionError("live_reconciliation_provider_disagreement")
    return {**result_a, "finalized_slot": slot_a, "dual_rpc_reconciled": True}


async def fetch_finalized_transaction_pair(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signature: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch finalized transaction metadata from both providers after dual finality."""
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    tx_a, tx_b = await asyncio.gather(
        _rpc(session, rpc_a, "getTransaction", [signature, {
            "encoding": "json", "commitment": "finalized",
            "maxSupportedTransactionVersion": 0,
        }]),
        _rpc(session, rpc_b, "getTransaction", [signature, {
            "encoding": "json", "commitment": "finalized",
            "maxSupportedTransactionVersion": 0,
        }]),
    )
    if not isinstance(tx_a, dict) or not isinstance(tx_b, dict):
        raise LiveExecutionError("live_finalized_transaction_missing")
    if tx_a.get("slot") != tx_b.get("slot"):
        raise LiveExecutionError("live_finalized_slot_disagreement")
    if tx_a.get("meta") != tx_b.get("meta"):
        raise LiveExecutionError("live_finalized_provider_metadata_disagreement")
    return tx_a, tx_b


async def observe_signature_on_two_rpcs(
    session: aiohttp.ClientSession,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    signature: str,
) -> dict[str, Any]:
    """Read-only recovery check; this helper never submits or rebroadcasts."""
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    await _genesis_pair(session, rpc_a, rpc_b)
    status_a, status_b = await asyncio.gather(
        _signature_status(session, rpc_a, signature),
        _signature_status(session, rpc_b, signature),
    )
    return {
        "rpc_a_observed": status_a is not None,
        "rpc_b_observed": status_b is not None,
        "rpc_a_status": status_a,
        "rpc_b_status": status_b,
        "rebroadcasted": False,
    }