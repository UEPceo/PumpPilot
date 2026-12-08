"""Three-RPC 2-of-3, same-slot-window retrieval for Pump fee and Token-2022 account evidence.

Addresses must be derived by the caller from the pinned venue IDL/PDA rules.
This module only retrieves and decodes accounts; it does not calculate quotes,
claim execution readiness, sign, or submit transactions.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .rpc_rate_limit import wait_for_rpc_url, record_rpc_rate_limit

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
    provider_id: str | None = None


@dataclass(frozen=True)
class DualRpcFeeEvidence:
    kind: str
    address: str
    provider_a_slot: int
    provider_b_slot: int
    conservative_slot: int
    account_digest: str
    decoded: Any
    provider_ids: tuple[str, str] = ("", "")


def _validate_rpc_pair(rpc_a: str, rpc_b: str) -> None:
    a, b = urlparse(rpc_a), urlparse(rpc_b)
    if a.scheme != "https" or b.scheme != "https" or not a.hostname or not b.hostname:
        raise PumpFeeEvidenceError("two_https_rpc_providers_required")
    if a.hostname == b.hostname:
        raise PumpFeeEvidenceError("independent_rpc_hosts_required")


async def _post_rpc_json(session, url: str, headers: dict, body: dict, error_prefix: str):
    """Bounded retry for transient provider throttling; never relax the 2-of-3 RPC quorum."""
    last_status = None
    for attempt in range(3):
        try:
            await wait_for_rpc_url(url)
            async with session.post(url, headers=headers, json=body) as response:
                if response.status == 200:
                    return await response.json(content_type=None)
                last_status = response.status
                if response.status == 429:
                    record_rpc_rate_limit(url, response.headers.get("Retry-After"))
                if response.status not in {429, 500, 502, 503, 504}:
                    raise PumpFeeEvidenceError(f"{error_prefix}_http_{response.status}")
                retry_after = response.headers.get("Retry-After", "")
                try:
                    delay = min(1.5, max(0.0, float(retry_after)))
                except (TypeError, ValueError):
                    delay = 0.25 * (attempt + 1)
        except PumpFeeEvidenceError:
            raise
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if attempt == 2:
                raise PumpFeeEvidenceError(f"{error_prefix}_transport_failed") from None
            delay = 0.25 * (attempt + 1)
        if attempt < 2:
            await asyncio.sleep(delay)
    raise PumpFeeEvidenceError(f"{error_prefix}_http_{last_status or 503}")


async def _rpc_account(
    session: aiohttp.ClientSession, url: str, bearer: str, address: str
) -> RpcAccountEvidence:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    try:
        payload = await _post_rpc_json(
            session, url, headers,
            {"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
             "params": [address, {"encoding": "base64", "commitment": "confirmed"}]},
            "rpc",
        )
    except PumpFeeEvidenceError:
        raise
    except Exception:
        raise PumpFeeEvidenceError("rpc_account_transport_failed") from None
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


async def _rpc_multiple_accounts(
    session: aiohttp.ClientSession, url: str, bearer: str,
    addresses: list[str], min_context_slot: int | None = None,
) -> list[RpcAccountEvidence]:
    """Fetch a bounded account set at one provider context slot."""
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    config = {"encoding": "base64", "commitment": "confirmed"}
    if min_context_slot is not None:
        config["minContextSlot"] = min_context_slot
    try:
        payload = await _post_rpc_json(
            session, url, headers,
            {"jsonrpc": "2.0", "id": 1, "method": "getMultipleAccounts",
             "params": [addresses, config]},
            "rpc_multiple_accounts",
        )
    except PumpFeeEvidenceError:
        raise
    except Exception:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_transport_failed") from None
    if not isinstance(payload, dict) or payload.get("error"):
        raise PumpFeeEvidenceError("rpc_multiple_accounts_response_invalid")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    values = result.get("value") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_slot_invalid")
    if min_context_slot is not None and slot < min_context_slot:
        raise PumpFeeEvidenceError("rpc_multiple_accounts_context_behind_minimum")
    if not isinstance(values, list) or len(values) != len(addresses):
        raise PumpFeeEvidenceError("rpc_multiple_accounts_value_invalid")
    rows = []
    for address, value in zip(addresses, values):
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
        rows.append(RpcAccountEvidence(address, owner, raw, slot))
    return rows


async def fetch_dual_rpc_account_batch(
    session: aiohttp.ClientSession, *, addresses: list[str], rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", min_context_slot: int | None = None,
    max_slot_gap: int = 2,
) -> dict[str, tuple[RpcAccountEvidence, RpcAccountEvidence]]:
    """Fetch one account batch from each independent RPC and require byte-identical quorum."""
    _validate_rpc_pair(rpc_a, rpc_b)
    if (not isinstance(addresses, list) or not addresses or len(addresses) > 100
            or any(not isinstance(address, str) or not address for address in addresses)
            or len(set(addresses)) != len(addresses)
            or isinstance(max_slot_gap, bool) or not isinstance(max_slot_gap, int) or max_slot_gap < 0
            or (min_context_slot is not None and (
                isinstance(min_context_slot, bool) or not isinstance(min_context_slot, int)
                or min_context_slot <= 0
            ))):
        raise PumpFeeEvidenceError("rpc_account_batch_request_invalid")
    rows_a, rows_b = await asyncio.gather(
        _rpc_multiple_accounts(session, rpc_a, bearer_a, addresses, min_context_slot),
        _rpc_multiple_accounts(session, rpc_b, bearer_b, addresses, min_context_slot),
    )
    if abs(rows_a[0].slot - rows_b[0].slot) > max_slot_gap:
        raise PumpFeeEvidenceError("rpc_account_batch_provider_slot_gap")
    result = {}
    for address, account_a, account_b in zip(addresses, rows_a, rows_b):
        if account_a.owner != account_b.owner or account_a.data != account_b.data:
            raise PumpFeeEvidenceError("fee_account_provider_state_conflict")
        result[address] = (account_a, account_b)
    return result


async def fetch_three_rpc_account_batch(
    session: aiohttp.ClientSession, *, addresses: list[str],
    providers: list[tuple[str, str, str]], min_context_slot: int | None = None,
    max_slot_gap: int = 2, required_provider_ids: tuple[str, str] | list[str] | None = None,
) -> dict[str, tuple[RpcAccountEvidence, RpcAccountEvidence]]:
    """Read three RPCs and return one coherent, same-provider-pair 2-of-3 account snapshot."""
    if len(providers) != 3:
        raise PumpFeeEvidenceError("three_rpc_providers_required")
    ids = [item[0] for item in providers]
    parsed = [urlparse(item[1]) for item in providers]
    hosts = [item.hostname.lower() if item.hostname else None for item in parsed]
    if (len(set(ids)) != 3 or any(item.scheme != "https" or not item.hostname
            or item.username or item.password or item.query or item.fragment for item in parsed)
            or len(set(hosts)) != 3):
        raise PumpFeeEvidenceError("three_independent_rpc_providers_required")
    if (not addresses or len(addresses) > 100 or len(set(addresses)) != len(addresses)
            or any(not isinstance(address, str) or not address for address in addresses)):
        raise PumpFeeEvidenceError("rpc_account_batch_request_invalid")
    required = tuple(required_provider_ids) if required_provider_ids is not None else None
    if required is not None and (len(required) != 2 or len(set(required)) != 2
                                 or not set(required).issubset(set(ids))):
        raise PumpFeeEvidenceError("rpc_account_quorum_provider_pair_invalid")

    async def read(provider):
        _, url, bearer = provider
        return await _rpc_multiple_accounts(session, url, bearer, addresses, min_context_slot)

    results = await asyncio.gather(*(read(provider) for provider in providers), return_exceptions=True)
    successful = [
        (provider, result) for provider, result in zip(providers, results)
        if not isinstance(result, Exception)
    ]
    if len(successful) < 2:
        raise PumpFeeEvidenceError("rpc_account_batch_quorum_unavailable")

    pairs = []
    for left_index in range(len(successful)):
        for right_index in range(left_index + 1, len(successful)):
            left_provider, left_rows = successful[left_index]
            right_provider, right_rows = successful[right_index]
            if required is not None and {left_provider[0], right_provider[0]} != set(required):
                continue
            coherent = True
            for index in range(len(addresses)):
                left, right = left_rows[index], right_rows[index]
                if left.owner != right.owner or left.data != right.data:
                    coherent = False
                    break
                if abs(left.slot - right.slot) > max_slot_gap:
                    coherent = False
                    break
            if coherent:
                pairs.append((left_provider, left_rows, right_provider, right_rows))
    if not pairs:
        raise PumpFeeEvidenceError("rpc_account_batch_provider_quorum_conflict")

    selected = pairs[0]
    left_provider, left_rows, right_provider, right_rows = selected
    output = {}
    for index, address in enumerate(addresses):
        left = replace(left_rows[index], provider_id=left_provider[0])
        right = replace(right_rows[index], provider_id=right_provider[0])
        output[address] = (left, right)
    return output

async def fetch_three_rpc_epoch(
    session: aiohttp.ClientSession, *, providers: list[tuple[str, str, str]],
    required_provider_ids: tuple[str, str] | list[str] | None = None,
) -> int:
    """Require the same selected two providers to agree on the current epoch."""
    if len(providers) != 3 or len({p[0] for p in providers}) != 3:
        raise PumpFeeEvidenceError("three_rpc_providers_required")
    parsed = [urlparse(p[1]) for p in providers]
    hosts = [item.hostname.lower() if item.hostname else None for item in parsed]
    if (any(item.scheme != "https" or not item.hostname or item.username or item.password
            or item.query or item.fragment for item in parsed) or len(set(hosts)) != 3):
        raise PumpFeeEvidenceError("three_independent_rpc_providers_required")
    required = tuple(required_provider_ids) if required_provider_ids is not None else None
    if required is not None and (len(required) != 2 or len(set(required)) != 2
                                 or not set(required).issubset({p[0] for p in providers})):
        raise PumpFeeEvidenceError("rpc_epoch_quorum_provider_pair_invalid")

    async def read(provider):
        _, url, bearer = provider
        headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
        payload = await _post_rpc_json(
            session, url, headers,
            {"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo", "params": []},
            "rpc_epoch",
        )
        result = payload.get("result") if isinstance(payload, dict) else None
        epoch = result.get("epoch") if isinstance(result, dict) else None
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise PumpFeeEvidenceError("rpc_epoch_response_invalid")
        return provider[0], epoch

    results = await asyncio.gather(*(read(p) for p in providers), return_exceptions=True)
    observed = {provider_id: epoch for result in results
                if not isinstance(result, Exception) for provider_id, epoch in [result]}
    if required is not None:
        if not set(required).issubset(observed) or observed[required[0]] != observed[required[1]]:
            raise PumpFeeEvidenceError("rpc_epoch_provider_pair_disagreement")
        return observed[required[0]]
    groups = {}
    for provider_id, epoch in observed.items():
        groups.setdefault(epoch, []).append(provider_id)
    matching = max(groups.values(), key=len) if groups else []
    if len(matching) < 2:
        raise PumpFeeEvidenceError("rpc_epoch_provider_disagreement")
    return next(epoch for epoch, provider_ids in groups.items() if len(provider_ids) == len(matching))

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
        kind, address, a.slot, b.slot, min(a.slot, b.slot), digest, decoded,
        (a.provider_id or "", b.provider_id or ""),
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
        headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
        try:
            payload = await _post_rpc_json(
                session, url, headers,
                {"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo", "params": []},
                "rpc_epoch",
            )
        except PumpFeeEvidenceError:
            raise
        except Exception:
            raise PumpFeeEvidenceError("rpc_epoch_transport_failed") from None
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
