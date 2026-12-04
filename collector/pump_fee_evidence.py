"""Dual-RPC, same-slot-window retrieval for Pump fee and Token-2022 account evidence.

Addresses must be derived by the caller from the pinned venue IDL/PDA rules.
This module only retrieves and decodes accounts; it does not calculate quotes,
claim execution readiness, sign, or submit transactions.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .pump_account_decoders import (
    PUMP_FEES_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    decode_pump_fee_config,
    decode_pump_global_fees,
    decode_pumpswap_global_config,
    decode_token2022_transfer_fee_config,
)


class PumpFeeEvidenceError(ValueError):
    pass


@dataclass(frozen=True)
class RpcAccountEvidence:
    address: str
    owner: str
    data: bytes
    slot: int


@dataclass(frozen=True)
class DualRpcFeeEvidence:
    kind: str
    address: str
    provider_a_slot: int
    provider_b_slot: int
    conservative_slot: int
    account_digest: str
    decoded: Any


def _validate_rpc_pair(rpc_a: str, rpc_b: str) -> None:
    a, b = urlparse(rpc_a), urlparse(rpc_b)
    if a.scheme != "https" or b.scheme != "https" or not a.hostname or not b.hostname:
        raise PumpFeeEvidenceError("two_https_rpc_providers_required")
    if a.hostname == b.hostname:
        raise PumpFeeEvidenceError("independent_rpc_hosts_required")


async def _rpc_post_json(
    session: aiohttp.ClientSession,
    *,
    url: str,
    bearer: str,
    payload: dict[str, Any],
    http_error_prefix: str,
    transport_error: str,
) -> dict[str, Any]:
    """Bounded retry for provider throttling/transient HTTP without weakening quorum."""
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    for attempt in range(3):
        try:
            async with session.post(url, headers=headers, json=payload) as response:
                if response.status == 200:
                    result = await response.json(content_type=None)
                    if not isinstance(result, dict):
                        raise PumpFeeEvidenceError(f"{http_error_prefix}_response_invalid")
                    return result
                status = response.status
                if status != 429 and status < 500:
                    raise PumpFeeEvidenceError(f"{http_error_prefix}_http_{status}")
                if attempt == 2:
                    raise PumpFeeEvidenceError(f"{http_error_prefix}_http_{status}")
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after is not None else 0.5 * (2 ** attempt)
                except (TypeError, ValueError):
                    delay = 0.5 * (2 ** attempt)
                await asyncio.sleep(min(5.0, max(0.25, delay)))
        except PumpFeeEvidenceError:
            raise
        except Exception:
            if attempt == 2:
                raise PumpFeeEvidenceError(transport_error) from None
            await asyncio.sleep(0.5 * (2 ** attempt))
    raise PumpFeeEvidenceError(f"{http_error_prefix}_retry_exhausted")


async def _rpc_account(
    session: aiohttp.ClientSession, url: str, bearer: str, address: str
) -> RpcAccountEvidence:
    payload = await _rpc_post_json(
        session, url=url, bearer=bearer,
        payload={"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
                 "params": [address, {"encoding": "base64", "commitment": "confirmed"}]},
        http_error_prefix="rpc", transport_error="rpc_account_transport_failed",
    )
    if not isinstance(payload, dict) or payload.get("error"):
        raise PumpFeeEvidenceError("rpc_account_response_invalid")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise PumpFeeEvidenceError("rpc_account_slot_invalid")
    if not isinstance(value, dict):
        raise PumpFeeEvidenceError("rpc_account_missing")
    owner, data = value.get("owner"), value.get("data")
    if not isinstance(owner, str) or not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
        raise PumpFeeEvidenceError("rpc_account_encoding_invalid")
    try:
        raw = base64.b64decode(data[0], validate=True)
    except Exception:
        raise PumpFeeEvidenceError("rpc_account_base64_invalid") from None
    if not raw:
        raise PumpFeeEvidenceError("rpc_account_empty")
    return RpcAccountEvidence(address, owner, raw, slot)


async def fetch_dual_rpc_fee_evidence(
    session: aiohttp.ClientSession,
    *,
    kind: str,
    address: str,
    rpc_a: str,
    rpc_b: str,
    bearer_a: str = "",
    bearer_b: str = "",
    max_slot_gap: int = 2,
) -> DualRpcFeeEvidence:
    """Fetch one account independently twice, require byte-identical data and owners."""
    _validate_rpc_pair(rpc_a, rpc_b)
    if not isinstance(address, str) or not address or max_slot_gap < 0:
        raise PumpFeeEvidenceError("fee_account_request_invalid")
    a, b = await asyncio.gather(
        _rpc_account(session, rpc_a, bearer_a, address),
        _rpc_account(session, rpc_b, bearer_b, address),
    )
    if a.owner != b.owner or a.data != b.data:
        raise PumpFeeEvidenceError("fee_account_provider_state_conflict")
    if abs(a.slot - b.slot) > max_slot_gap:
        raise PumpFeeEvidenceError("fee_account_provider_slot_gap")
    expected = {
        "pump_global": PUMP_PROGRAM_ID,
        "pump_fee_config": PUMP_FEES_PROGRAM_ID,
        "pumpswap_global_config": PUMPSWAP_PROGRAM_ID,
        "token_2022_mint": TOKEN_2022_PROGRAM_ID,
    }.get(kind)
    if expected is None:
        raise PumpFeeEvidenceError("fee_account_kind_unsupported")
    if a.owner != expected:
        raise PumpFeeEvidenceError("fee_account_owner_mismatch")
    if kind == "pump_global":
        decoded = decode_pump_global_fees(a.data, actual_owner=a.owner)
    elif kind == "pump_fee_config":
        decoded = decode_pump_fee_config(a.data, actual_owner=a.owner)
    elif kind == "pumpswap_global_config":
        decoded = decode_pumpswap_global_config(a.data, actual_owner=a.owner)
    else:
        if len(a.data) == 82 and a.data[45] == 1:
            decoded = None
        else:
            try:
                decoded = decode_token2022_transfer_fee_config(a.data, actual_owner=a.owner)
            except Exception as exc:
                if "extension_missing" not in str(exc):
                    raise
                decoded = None  # valid Token-2022 mint without TransferFeeConfig
    import hashlib
    digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
    return DualRpcFeeEvidence(
        kind, address, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
    )


def derive_pump_fee_account_addresses(mint: str) -> dict[str, str]:
    """Derive the pinned Pump Global and Pump FeeConfig PDAs for a bonding curve."""
    from solders.pubkey import Pubkey
    try:
        pump = Pubkey.from_string(PUMP_PROGRAM_ID)
        fee_program = Pubkey.from_string(PUMP_FEES_PROGRAM_ID)
        mint_key = Pubkey.from_string(mint)
    except Exception:
        raise PumpFeeEvidenceError("pump_fee_pda_input_invalid") from None
    global_address = Pubkey.find_program_address([b"global"], pump)[0]
    fee_config = Pubkey.find_program_address([b"fee_config", bytes(pump)], fee_program)[0]
    return {"global": str(global_address), "fee_config": str(fee_config), "mint": str(mint_key)}


async def fetch_dual_rpc_epoch(
    session: aiohttp.ClientSession, *, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "",
) -> int:
    """Require both providers to report the same current Solana epoch."""
    _validate_rpc_pair(rpc_a, rpc_b)

    async def read(url: str, bearer: str) -> int:
        payload = await _rpc_post_json(
            session, url=url, bearer=bearer,
            payload={"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo", "params": []},
            http_error_prefix="rpc_epoch", transport_error="rpc_epoch_transport_failed",
        )
        result = payload.get("result") if isinstance(payload, dict) else None
        epoch = result.get("epoch") if isinstance(result, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise PumpFeeEvidenceError("rpc_epoch_response_invalid")
        return epoch

    epoch_a, epoch_b = await asyncio.gather(read(rpc_a, bearer_a), read(rpc_b, bearer_b))
    if epoch_a != epoch_b:
        raise PumpFeeEvidenceError("rpc_epoch_provider_disagreement")
    return epoch_a


async def fetch_dual_rpc_mint_fee_evidence(
    session: aiohttp.ClientSession, *, mint: str, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", max_slot_gap: int = 2,
) -> tuple[str, DualRpcFeeEvidence | None]:
    """Verify mint owner/data on both RPCs; decode Token-2022 transfer fees when present."""
    _validate_rpc_pair(rpc_a, rpc_b)
    a, b = await asyncio.gather(
        _rpc_account(session, rpc_a, bearer_a, mint),
        _rpc_account(session, rpc_b, bearer_b, mint),
    )
    if a.owner != b.owner or a.data != b.data:
        raise PumpFeeEvidenceError("mint_provider_state_conflict")
    if abs(a.slot - b.slot) > max_slot_gap:
        raise PumpFeeEvidenceError("mint_provider_slot_gap")
    if a.owner == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA":
        if len(a.data) != 82 or a.data[45] != 1:
            raise PumpFeeEvidenceError("spl_mint_layout_invalid")
        import hashlib
        digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
        decoded = {
            "supply_raw": int.from_bytes(a.data[36:44], "little"),
            "decimals": a.data[44],
            "initialized": True,
            "account_data_len": len(a.data),
        }
        evidence = DualRpcFeeEvidence(
            "spl_token_mint", mint, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
        )
        return a.owner, evidence
    if a.owner != TOKEN_2022_PROGRAM_ID:
        raise PumpFeeEvidenceError("mint_token_program_unknown")
    if len(a.data) < 82 or a.data[45] != 1 or a.data[44] > 18:
        raise PumpFeeEvidenceError("token_2022_mint_base_layout_invalid")
    if len(a.data) == 82 and a.data[45] == 1:
        decoded = None  # base-length Token-2022 mint has no transfer-fee extension
    else:
        try:
            decoded = decode_token2022_transfer_fee_config(a.data, actual_owner=a.owner)
        except Exception as exc:
            if "extension_missing" not in str(exc):
                raise
            decoded = None  # extension-bearing mint without TransferFeeConfig
    import hashlib
    digest = hashlib.sha256(a.owner.encode() + b"\\0" + a.data).hexdigest()
    evidence = DualRpcFeeEvidence(
        "token_2022_mint", mint, a.slot, b.slot, min(a.slot, b.slot), digest, decoded
    )
    return a.owner, evidence
