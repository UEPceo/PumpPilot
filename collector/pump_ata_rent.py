"""Conservative dual-RPC rent-reserve evidence for user ATAs.

The quote producer is wallet-agnostic: it cannot know whether a particular
trader's ATA already exists. It therefore reserves the exact rent-exempt
minimum for a *missing* ATA and explicitly does not claim that rent was
actually deposited or is recoverable. Unknown Token-2022 extensions fail
closed rather than under-sizing the account.
"""
from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import urlparse

import aiohttp

from .pump_account_decoders import TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID
from .pump_fee_evidence import PumpFeeEvidenceError, _post_rpc_json, _validate_rpc_pair

MINT_BASE_SIZE = 82
TOKEN_ACCOUNT_BASE_SIZE = 165
MINT_ACCOUNT_TYPE = 1

# Mint extension -> required token-account extension (type, payload length).
# These are the currently supported extensions relevant to Pump mints.
_REQUIRED_ACCOUNT_EXTENSIONS = {
    1: (2, 8),    # TransferFeeConfig -> TransferFeeAmount
    9: (13, 0),   # NonTransferable -> NonTransferableAccount
    14: (15, 1),  # TransferHook -> TransferHookAccount
}
# Known mint extensions which do not add token-account storage.
_NO_ACCOUNT_SIZE_EXTENSIONS = frozenset({
    3,   # MintCloseAuthority
    6,   # DefaultAccountState
    10,  # InterestBearingConfig
    12,  # PermanentDelegate
    17,  # MetadataPointer
    18,  # TokenMetadata
    19,  # GroupPointer
    21,  # GroupMemberPointer
})


class AtaRentEvidenceError(ValueError):
    pass


def token_account_data_len_for_mint(owner_program: str, mint_data: bytes) -> tuple[int, tuple[int, ...]]:
    """Return exact ATA data length for supported SPL/Token-2022 mint layouts."""
    if not isinstance(mint_data, bytes) or len(mint_data) < MINT_BASE_SIZE:
        raise AtaRentEvidenceError("ata_rent_mint_data_invalid")
    if mint_data[45] != 1 or mint_data[44] > 18:
        raise AtaRentEvidenceError("ata_rent_mint_not_initialized_or_decimals_invalid")
    if owner_program == TOKEN_PROGRAM_ID:
        if len(mint_data) != MINT_BASE_SIZE:
            raise AtaRentEvidenceError("ata_rent_spl_mint_layout_invalid")
        return TOKEN_ACCOUNT_BASE_SIZE, ()
    if owner_program != TOKEN_2022_PROGRAM_ID:
        raise AtaRentEvidenceError("ata_rent_mint_program_unsupported")
    if len(mint_data) == MINT_BASE_SIZE:
        # The ATA program initializes Token-2022 ATAs with ImmutableOwner.
        extensions = {7: 0}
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
            if length != 0 or any(mint_data[offset:]):
                raise AtaRentEvidenceError("ata_rent_mint_tlv_padding_invalid")
            break
        if length == 0 and extension_type not in {9}:
            raise AtaRentEvidenceError("ata_rent_mint_tlv_length_invalid")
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
            if len(payload) == 0 and extension_type != 9:
                raise AtaRentEvidenceError("ata_rent_mint_extension_payload_invalid")
            if extension_type == 1 and len(payload) != 108:
                raise AtaRentEvidenceError("ata_rent_transfer_fee_config_length_invalid")
            if extension_type == 9 and len(payload) != 0:
                raise AtaRentEvidenceError("ata_rent_non_transferable_length_invalid")
            if extension_type == 14 and len(payload) < 64:
                raise AtaRentEvidenceError("ata_rent_transfer_hook_length_invalid")
            account_extensions[account_type] = expected_payload_len
        elif extension_type in _NO_ACCOUNT_SIZE_EXTENSIONS:
            expected_lengths = {
                3: {32}, 6: {1}, 10: {52}, 12: {32},
                17: {64}, 18: None, 19: {64}, 21: {64},
            }
            allowed_lengths = expected_lengths[extension_type]
            if (allowed_lengths is not None and len(payload) not in allowed_lengths) or (
                extension_type == 18 and len(payload) < 1
            ):
                raise AtaRentEvidenceError("ata_rent_mint_extension_payload_invalid")
        else:
            raise AtaRentEvidenceError("ata_rent_mint_extension_unrecognized")

    size = TOKEN_ACCOUNT_BASE_SIZE + 1
    for _extension_type, payload_len in sorted(account_extensions.items()):
        size += 4 + payload_len
    return size, tuple(sorted(account_extensions))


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


async def fetch_dual_rpc_ata_rent_reserve(
    session: aiohttp.ClientSession, *, mint_owner: str, mint_data: bytes,
    rpc_a: str, rpc_b: str, bearer_a: str = "", bearer_b: str = "",
    priority: str = "background",
) -> dict[str, Any]:
    """Get matching rent-exempt minimum from independent providers.

    No wallet is supplied, so ATA existence is intentionally unknown and the
    reserve assumes it must be created. This is a conservative capital
    requirement, not an observed deposit or realized expense.
    """
    _validate_rpc_pair(rpc_a, rpc_b)
    host_a = urlparse(rpc_a).hostname
    host_b = urlparse(rpc_b).hostname
    data_len, account_extensions = token_account_data_len_for_mint(mint_owner, mint_data)
    rent_a, rent_b = await asyncio.gather(
        _rent_minimum(session, rpc_a, bearer_a, data_len, priority=priority),
        _rent_minimum(session, rpc_b, bearer_b, data_len, priority=priority),
    )
    if rent_a != rent_b:
        raise AtaRentEvidenceError("ata_rent_provider_value_conflict")
    return {
        "status": "verified_dual_rpc",
        "rent_reserve_lamports": rent_a,
        "account_data_len": data_len,
        "token_program": mint_owner,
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
    }
