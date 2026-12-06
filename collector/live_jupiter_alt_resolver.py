"""Dual-RPC resolution of Jupiter v0 address lookup tables.

Lookup table addresses are accepted only when both configured Solana providers
return byte-identical active tables at closely aligned confirmed slots.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import hashlib

import aiohttp
from .rpc_rate_limit import wait_for_rpc_url, record_rpc_rate_limit


ALT_PROGRAM_ID = "AddressLookupTab1e1111111111111111111111111"
U64_MAX = (1 << 64) - 1
MAX_LOOKUP_ACCOUNT_BYTES = 56 + 256 * 32


class LookupTableResolutionError(ValueError):
    pass


async def _fetch_lookup_table_account(
    session: aiohttp.ClientSession, *, url: str, bearer: str, table_key: str,
) -> dict:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
        "params": [table_key, {"encoding": "base64", "commitment": "confirmed"}],
    }
    await wait_for_rpc_url(url)
    async with session.post(url, json=request, headers=headers) as response:
        if response.status == 429:
            record_rpc_rate_limit(url, response.headers.get("Retry-After"))
            raise LookupTableResolutionError("lookup_table_rpc_transient_http")
        if response.status >= 500:
            raise LookupTableResolutionError("lookup_table_rpc_transient_http")
        response.raise_for_status()
        raw = await response.content.read(256_001)
        if len(raw) > 256_000:
            raise LookupTableResolutionError("lookup_table_rpc_response_too_large")
        payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("error"):
        raise LookupTableResolutionError("lookup_table_rpc_response_invalid")
    result = payload.get("result")
    context = result.get("context") if isinstance(result, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    slot = context.get("slot") if isinstance(context, dict) else None
    if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
        raise LookupTableResolutionError("lookup_table_context_slot_invalid")
    if not isinstance(value, dict):
        raise LookupTableResolutionError("lookup_table_account_missing")
    owner = value.get("owner")
    encoded = value.get("data")
    if owner != ALT_PROGRAM_ID:
        raise LookupTableResolutionError("lookup_table_owner_program_mismatch")
    if not isinstance(encoded, list) or len(encoded) != 2 or encoded[1] != "base64":
        raise LookupTableResolutionError("lookup_table_account_encoding_invalid")
    try:
        data = base64.b64decode(encoded[0], validate=True)
    except Exception:
        raise LookupTableResolutionError("lookup_table_account_base64_invalid") from None
    if len(data) < 56 or len(data) > MAX_LOOKUP_ACCOUNT_BYTES:
        raise LookupTableResolutionError("lookup_table_account_size_invalid")
    return {"slot": slot, "owner": owner, "data": data}


def _decode_active_lookup_table(data: bytes, *, current_slot: int) -> list[str]:
    try:
        from solders.address_lookup_table_account import AddressLookupTable
        table = AddressLookupTable.deserialize(data)
        meta = table.meta
        addresses = [str(address) for address in table.addresses]
    except Exception:
        raise LookupTableResolutionError("lookup_table_account_decode_failed") from None
    if len(addresses) > 256:
        raise LookupTableResolutionError("lookup_table_address_count_invalid")
    if meta.deactivation_slot != U64_MAX:
        raise LookupTableResolutionError("lookup_table_deactivated_or_deactivating")
    if meta.last_extended_slot >= current_slot:
        raise LookupTableResolutionError("lookup_table_recent_extension_not_warmed")
    if meta.last_extended_slot_start_index > len(addresses):
        raise LookupTableResolutionError("lookup_table_extension_index_invalid")
    return addresses


async def resolve_jupiter_lookup_tables(
    session: aiohttp.ClientSession, lookups,
) -> tuple[dict[str, list[str]], list[dict]]:
    """Resolve all referenced tables from both RPCs; never infer missing addresses."""
    lookups = list(lookups or ())
    if not lookups:
        return {}, []
    configs = []
    for suffix in ("A", "B"):
        url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        if not url.startswith("https://"):
            raise LookupTableResolutionError("two_https_solana_rpc_providers_required")
        configs.append((url, bearer))
    if configs[0][0] == configs[1][0]:
        raise LookupTableResolutionError("independent_solana_rpc_providers_required")

    resolved: dict[str, list[str]] = {}
    evidence: list[dict] = []
    for lookup in lookups:
        table_key = str(lookup.account_key)
        a, b = await asyncio.gather(
            _fetch_lookup_table_account(
                session, url=configs[0][0], bearer=configs[0][1], table_key=table_key,
            ),
            _fetch_lookup_table_account(
                session, url=configs[1][0], bearer=configs[1][1], table_key=table_key,
            ),
        )
        if a["owner"] != b["owner"] or a["data"] != b["data"]:
            raise LookupTableResolutionError("lookup_table_provider_account_conflict")
        if abs(a["slot"] - b["slot"]) > 2:
            raise LookupTableResolutionError("lookup_table_provider_slot_disagreement")
        current_slot = min(a["slot"], b["slot"])
        addresses = _decode_active_lookup_table(a["data"], current_slot=current_slot)
        requested_indexes = list(bytes(lookup.writable_indexes)) + list(bytes(lookup.readonly_indexes))
        if any(index >= len(addresses) for index in requested_indexes):
            raise LookupTableResolutionError("lookup_table_requested_index_out_of_bounds")
        resolved[table_key] = addresses
        evidence.append({
            "table": table_key,
            "provider_a_slot": a["slot"],
            "provider_b_slot": b["slot"],
            "slot_delta": abs(a["slot"] - b["slot"]),
            "address_count": len(addresses),
            "account_sha256": hashlib.sha256(a["data"]).hexdigest(),
            "dual_provider_agreement": True,
        })
    return resolved, evidence
