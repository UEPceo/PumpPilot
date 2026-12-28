"""Dynamic dual-RPC ATA rent-reserve evidence (recovered PR #690).

The quote producers are wallet-agnostic: they cannot know whether a
particular trader's ATA already exists. This module derives the exact
rent-exempt minimum for a *missing* ATA from first principles:

- the token-account data length is computed from the mint's owner
  program and its Token-2022 TLV extensions (the ATA program's
  automatic ``ImmutableOwner`` plus the account extensions the mint
  requires), rejecting malformed or unsupported layouts instead of
  guessing a size;
- the lamport value comes from ``getMinimumBalanceForRentExemption``
  queried independently through both configured RPC providers, and
  the two values must agree exactly.

Rent is a recoverable capital reserve, never a cost: the evidence is
labelled ``maximum_required_if_ata_missing`` and the actual deposit /
recoverable amounts stay unknown (``None``) until a wallet-scoped
observation proves them.

Optimisation over the original #690 draft: the rent-exempt minimum is
a pure function of the account data length and the network rent
sysvar, so dual-RPC values are cached per data length (few distinct
sizes exist) for ``PUMP_ATA_RENT_CACHE_TTL_SECONDS`` (default 3600).
A cache refresh always re-queries both providers and re-checks their
agreement; a failed or disagreeing refresh raises and never serves a
stale value. This keeps the dual-RPC guarantee while reducing the
extra RPC calls from two per quote to two per distinct size per TTL.
"""
from __future__ import annotations

import asyncio
import os
import time
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .pump_account_decoders import TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID
from .pump_fee_evidence import PumpFeeEvidenceError, _post_rpc_json, _validate_rpc_pair

MINT_BASE_SIZE = 82
TOKEN_ACCOUNT_BASE_SIZE = 165
MINT_ACCOUNT_TYPE = 1

# spl-token-2022 ExtensionType discriminants (mint side -> required
# token-account extension (type, payload length)). Mirrors the
# canonical numbering used by collector/token2022_extensions.py.
# These are the mint extensions that force extra ATA storage.
_REQUIRED_ACCOUNT_EXTENSIONS = {
    1: (2, 8),    # TransferFeeConfig -> TransferFeeAmount
    9: (13, 0),   # NonTransferable -> NonTransferableAccount
    14: (15, 1),  # TransferHook -> TransferHookAccount
}
# Known mint extensions which add no token-account storage. Their TLV
# payload lengths are *not* asserted: the payload cannot change the
# ATA size, so strictness there would only lose exactness on real
# mints (metadata/group layouts vary). Malformed TLV framing still
# fails closed in the walker below.
_NO_ACCOUNT_SIZE_EXTENSIONS = frozenset({
    3,   # MintCloseAuthority
    6,   # DefaultAccountState
    10,  # InterestBearingConfig
    12,  # PermanentDelegate
    18,  # MetadataPointer
    19,  # TokenMetadata
    20,  # GroupPointer
    21,  # TokenGroup
    22,  # GroupMemberPointer
    23,  # TokenGroupMember
})


class AtaRentEvidenceError(ValueError):
    pass


def token_account_data_len_for_mint(
    owner_program: str, mint_data: bytes,
) -> tuple[int, tuple[int, ...]]:
    """Return the exact ATA data length for a supported mint layout.

    Raises AtaRentEvidenceError on malformed or unsupported input:
    unknown extensions fail closed rather than under-sizing the
    account (and therefore the reserve).
    """
    if not isinstance(mint_data, bytes) or len(mint_data) < MINT_BASE_SIZE:
        raise AtaRentEvidenceError("ata_rent_mint_data_invalid")
    if mint_data[45] != 1 or mint_data[44] > 18:
        raise AtaRentEvidenceError(
            "ata_rent_mint_not_initialized_or_decimals_invalid")
    if owner_program == TOKEN_PROGRAM_ID:
        if len(mint_data) != MINT_BASE_SIZE:
            raise AtaRentEvidenceError("ata_rent_spl_mint_layout_invalid")
        return TOKEN_ACCOUNT_BASE_SIZE, ()
    if owner_program != TOKEN_2022_PROGRAM_ID:
        raise AtaRentEvidenceError("ata_rent_mint_program_unsupported")
    if len(mint_data) == MINT_BASE_SIZE:
        # The ATA program initializes Token-2022 ATAs with ImmutableOwner.
        return TOKEN_ACCOUNT_BASE_SIZE + 1 + 4, (7,)
    if len(mint_data) < 166 or any(mint_data[82:165]) or mint_data[165] != MINT_ACCOUNT_TYPE:
        raise AtaRentEvidenceError("ata_rent_token2022_mint_layout_invalid")

    offset = 166
    seen: dict[int, bytes] = {}
    while offset < len(mint_data):
        if offset + 4 > len(mint_data):
            if not any(mint_data[offset:]):
                break
            raise AtaRentEvidenceError("ata_rent_mint_tlv_header_truncated")
        extension_type = int.from_bytes(mint_data[offset:offset + 2], "little")
        length = int.from_bytes(mint_data[offset + 2:offset + 4], "little")
        offset += 4
        if extension_type == 0:
            # TLV sentinel: end of extensions (repo convention:
            # token2022_extensions._walk_tlv stops here too).
            break
        if offset + length > len(mint_data) or extension_type in seen:
            raise AtaRentEvidenceError("ata_rent_mint_tlv_bounds_invalid")
        payload = mint_data[offset:offset + length]
        seen[extension_type] = payload
        offset += length

    # ATA program adds ImmutableOwner to Token-2022 associated accounts.
    account_extensions: dict[int, int] = {7: 0}
    for extension_type, payload in seen.items():
        required = _REQUIRED_ACCOUNT_EXTENSIONS.get(extension_type)
        if required is not None:
            account_type, expected_payload_len = required
            if extension_type == 1 and len(payload) != 108:
                raise AtaRentEvidenceError(
                    "ata_rent_transfer_fee_config_length_invalid")
            if extension_type == 9 and len(payload) != 0:
                raise AtaRentEvidenceError(
                    "ata_rent_non_transferable_length_invalid")
            if extension_type == 14 and len(payload) < 64:
                raise AtaRentEvidenceError(
                    "ata_rent_transfer_hook_length_invalid")
            account_extensions[account_type] = expected_payload_len
        elif extension_type in _NO_ACCOUNT_SIZE_EXTENSIONS:
            continue
        else:
            raise AtaRentEvidenceError("ata_rent_mint_extension_unrecognized")

    size = TOKEN_ACCOUNT_BASE_SIZE + 1
    for _extension_type, payload_len in sorted(account_extensions.items()):
        size += 4 + payload_len
    return size, tuple(sorted(account_extensions))


def _cache_ttl_seconds() -> float:
    try:
        ttl = float(os.getenv("PUMP_ATA_RENT_CACHE_TTL_SECONDS", "3600"))
    except (TypeError, ValueError):
        return 3600.0
    return ttl if ttl > 0 else 3600.0


# data_len -> (rent_lamports, provider_a_host, provider_b_host, expires_at)
_rent_cache: dict[int, tuple[int, str, str, float]] = {}
_rent_cache_lock = asyncio.Lock()


def clear_rent_cache() -> None:
    """Test hook: drop every cached dual-RPC rent value."""
    _rent_cache.clear()


async def _rent_minimum(
    session: aiohttp.ClientSession, url: str, bearer: str, data_len: int,
    *, priority: str,
) -> int:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    payload = await _post_rpc_json(
        session, url, headers,
        {"jsonrpc": "2.0", "id": 1, "method": "getMinimumBalanceForRentExemption",
         "params": [data_len, {"commitment": "confirmed"}]},
        "ata_rent", priority=priority, caller="pump_ata_rent",
    )
    result = payload.get("result") if isinstance(payload, dict) else None
    if isinstance(result, bool) or not isinstance(result, int) or result <= 0:
        raise AtaRentEvidenceError("ata_rent_rpc_result_invalid")
    return result


async def _dual_rpc_rent_for_size(
    session: aiohttp.ClientSession, data_len: int, *,
    rpc_a: str, rpc_b: str, bearer_a: str, bearer_b: str, priority: str,
) -> tuple[int, str, str, str]:
    """Dual-RPC rent for one account size, cached per size.

    Returns (lamports, provider_a_host, provider_b_host, cache_state).
    A refresh requires exact provider agreement; failures raise and
    leave the cache untouched (no stale value is ever served).
    """
    now = time.monotonic()
    entry = _rent_cache.get(data_len)
    if entry is not None and entry[3] > now:
        return entry[0], entry[1], entry[2], "hit"
    async with _rent_cache_lock:
        now = time.monotonic()
        entry = _rent_cache.get(data_len)
        if entry is not None and entry[3] > now:
            return entry[0], entry[1], entry[2], "hit"
        rent_a, rent_b = await asyncio.gather(
            _rent_minimum(session, rpc_a, bearer_a, data_len, priority=priority),
            _rent_minimum(session, rpc_b, bearer_b, data_len, priority=priority),
        )
        if rent_a != rent_b:
            raise AtaRentEvidenceError("ata_rent_provider_value_conflict")
        host_a = urlparse(rpc_a).hostname or ""
        host_b = urlparse(rpc_b).hostname or ""
        _rent_cache[data_len] = (
            rent_a, host_a, host_b, time.monotonic() + _cache_ttl_seconds())
        return rent_a, host_a, host_b, "refreshed"


def account_extensions_for_data_len(
    owner_program: str, data_len: int,
) -> tuple[int, ...]:
    """Invert the ATA sizing: the account extensions a size implies.

    Among the supported size-bearing extensions every subset yields a
    distinct total length, so the inversion is unique; an unmatched
    length fails closed. Used by producers that kept the sized
    length but not the mint bytes (PumpSwap snapshots).
    """
    if isinstance(data_len, bool) or not isinstance(data_len, int) or data_len <= 0:
        raise AtaRentEvidenceError("ata_rent_data_len_invalid")
    if owner_program == TOKEN_PROGRAM_ID:
        if data_len != TOKEN_ACCOUNT_BASE_SIZE:
            raise AtaRentEvidenceError("ata_rent_data_len_unmatched")
        return ()
    if owner_program != TOKEN_2022_PROGRAM_ID:
        raise AtaRentEvidenceError("ata_rent_mint_program_unsupported")
    # (account extension, 4-byte TLV header + payload) beyond the
    # always-present ImmutableOwner entry (4 + 0).
    options = ((2, 12), (13, 4), (15, 5))
    for mask in range(1 << len(options)):
        total = TOKEN_ACCOUNT_BASE_SIZE + 1 + 4
        chosen = [7]
        for index, (extension, entry_len) in enumerate(options):
            if mask & (1 << index):
                total += entry_len
                chosen.append(extension)
        if total == data_len:
            return tuple(sorted(chosen))
    raise AtaRentEvidenceError("ata_rent_data_len_unmatched")


async def _reserve_for_size(
    session: aiohttp.ClientSession, *, token_program: str, data_len: int,
    account_extensions: tuple[int, ...],
    rpc_a: str, rpc_b: str, bearer_a: str, bearer_b: str, priority: str,
) -> dict[str, Any]:
    rent, host_a, host_b, cache_state = await _dual_rpc_rent_for_size(
        session, data_len, rpc_a=rpc_a, rpc_b=rpc_b,
        bearer_a=bearer_a, bearer_b=bearer_b, priority=priority,
    )
    return {
        "status": "verified_dual_rpc",
        "rent_reserve_lamports": rent,
        "account_data_len": data_len,
        "token_program": token_program,
        "account_extensions": list(account_extensions),
        "ata_existence": "unknown_assume_missing",
        "reserve_semantics": "maximum_required_if_ata_missing",
        "actual_deposit_lamports": None,
        "recoverable_rent_lamports": None,
        "provider_values_match": True,
        "provider_a_host": host_a,
        "provider_b_host": host_b,
        "rent_method": "getMinimumBalanceForRentExemption",
        "commitment": "confirmed",
        "cache_state": cache_state,
    }


async def fetch_dual_rpc_ata_rent_reserve(
    session: aiohttp.ClientSession, *, mint_owner: str, mint_data: bytes,
    rpc_a: str, rpc_b: str, bearer_a: str = "", bearer_b: str = "",
    priority: str = "background",
) -> dict[str, Any]:
    """Get the dual-RPC-agreed rent-exempt minimum for a missing ATA.

    No wallet is supplied, so ATA existence is intentionally unknown
    and the reserve assumes it must be created. This is a conservative
    capital requirement, not an observed deposit or realized expense.
    """
    _validate_rpc_pair(rpc_a, rpc_b)
    data_len, account_extensions = token_account_data_len_for_mint(
        mint_owner, mint_data)
    return await _reserve_for_size(
        session, token_program=mint_owner, data_len=data_len,
        account_extensions=account_extensions,
        rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        priority=priority,
    )


async def fetch_dual_rpc_rent_reserve_for_size(
    session: aiohttp.ClientSession, *, token_program: str, data_len: int,
    rpc_a: str, rpc_b: str, bearer_a: str = "", bearer_b: str = "",
    priority: str = "background",
) -> dict[str, Any]:
    """Same evidence as :func:`fetch_dual_rpc_ata_rent_reserve` when
    the caller already sized the ATA from the mint bytes and kept
    only the length (PumpSwap snapshot path)."""
    _validate_rpc_pair(rpc_a, rpc_b)
    account_extensions = account_extensions_for_data_len(
        token_program, data_len)
    return await _reserve_for_size(
        session, token_program=token_program, data_len=data_len,
        account_extensions=account_extensions,
        rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        priority=priority,
    )
