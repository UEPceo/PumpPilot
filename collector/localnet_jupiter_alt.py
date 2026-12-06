"""Bind dual-RPC verified Jupiter ALTs to the exact accounts cloned in localnet.

This module never sends transactions. It resolves unsigned v0 message lookups from
independent HTTPS RPCs, then proves the loopback validator holds byte-identical
ALT account data before the caller may pass expanded addresses to PAPER guards.
"""
from __future__ import annotations

import base64
import hashlib
from typing import Any

import aiohttp
from solders.address_lookup_table_account import AddressLookupTable
from solders.transaction import VersionedTransaction

from .live_jupiter_alt_resolver import (
    ALT_PROGRAM_ID,
    LookupTableResolutionError,
    resolve_jupiter_lookup_tables,
)
from .local_validator_paper import LocalValidatorError, _transaction_programs


def _decode_unsigned_transaction(encoded: str, expected_signer: str):
    try:
        raw = base64.b64decode(encoded, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
        message = tx.message
        static_keys = [str(key) for key in message.account_keys]
        if (message.header.num_required_signatures != 1
                or not static_keys or static_keys[0] != expected_signer
                or len(tx.signatures) != 1):
            raise ValueError()
        from solders.signature import Signature
        if tx.signatures[0] != Signature.default() or any(tx.verify_with_results()):
            raise ValueError()
        return list(getattr(message, "address_table_lookups", ()) or ())
    except Exception:
        raise LocalValidatorError("jupiter_alt_transaction_unsigned_identity_invalid") from None


def _verify_local_alt_payload(
    *, table_key: str, account_value: dict[str, Any],
    expected_sha256: str, expected_addresses: list[str],
) -> dict[str, Any]:
    if not isinstance(account_value, dict):
        raise LocalValidatorError("localnet_alt_account_missing")
    if account_value.get("owner") != ALT_PROGRAM_ID:
        raise LocalValidatorError("localnet_alt_owner_mismatch")
    data_field = account_value.get("data")
    if not isinstance(data_field, list) or len(data_field) != 2 or data_field[1] != "base64":
        raise LocalValidatorError("localnet_alt_encoding_invalid")
    try:
        raw = base64.b64decode(data_field[0], validate=True)
    except Exception:
        raise LocalValidatorError("localnet_alt_base64_invalid") from None
    digest = hashlib.sha256(raw).hexdigest()
    if digest != expected_sha256:
        raise LocalValidatorError("localnet_alt_bytes_do_not_match_dual_rpc_evidence")
    try:
        table = AddressLookupTable.deserialize(raw)
        addresses = [str(address) for address in table.addresses]
    except Exception:
        raise LocalValidatorError("localnet_alt_decode_failed") from None
    if addresses != expected_addresses:
        raise LocalValidatorError("localnet_alt_addresses_do_not_match_dual_rpc_evidence")
    return {
        "table": table_key,
        "account_sha256": digest,
        "address_count": len(addresses),
        "localnet_bytes_match": True,
    }


async def resolve_and_attest_localnet_jupiter_alts(
    *, encoded_transaction: str, expected_signer: str, localnet_rpc_url: str,
    timeout_seconds: float = 10.0,
) -> tuple[dict[str, list[str]], list[dict[str, Any]]]:
    """Resolve all message ALTs over dual RPC and attest their cloned local bytes."""
    if not localnet_rpc_url.startswith(("http://127.0.0.1:", "http://localhost:")):
        raise LocalValidatorError("local_validator_loopback_url_required")
    if timeout_seconds <= 0:
        raise LocalValidatorError("local_validator_timeout_invalid")
    lookups = _decode_unsigned_transaction(encoded_transaction, expected_signer)
    if not lookups:
        _transaction_programs(encoded_transaction, expected_signer)
        return {}, []

    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        resolved, evidence = await resolve_jupiter_lookup_tables(session, lookups)
        evidence_by_table = {item.get("table"): item for item in evidence}
        if set(resolved) != set(evidence_by_table):
            raise LookupTableResolutionError("lookup_table_evidence_set_mismatch")
        local_evidence = []
        for table_key, addresses in resolved.items():
            item = evidence_by_table[table_key]
            if item.get("dual_provider_agreement") is not True:
                raise LookupTableResolutionError("lookup_table_dual_provider_evidence_missing")
            expected_sha = item.get("account_sha256")
            if not isinstance(expected_sha, str) or len(expected_sha) != 64:
                raise LookupTableResolutionError("lookup_table_evidence_hash_invalid")
            request = {
                "jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
                "params": [table_key, {"encoding": "base64", "commitment": "confirmed"}],
            }
            async with session.post(localnet_rpc_url, json=request) as response:
                response.raise_for_status()
                payload = await response.json()
            if not isinstance(payload, dict) or payload.get("error"):
                raise LocalValidatorError("localnet_alt_rpc_response_invalid")
            result = payload.get("result")
            value = result.get("value") if isinstance(result, dict) else None
            local_evidence.append(_verify_local_alt_payload(
                table_key=table_key, account_value=value,
                expected_sha256=expected_sha, expected_addresses=addresses,
            ))
    # The existing structural guard independently binds every compiled writable
    # and readonly index to the exact addresses just attested against localnet.
    _transaction_programs(
        encoded_transaction, expected_signer, resolved_lookup_tables=resolved,
    )
    by_table = {item["table"]: item for item in local_evidence}
    combined = []
    for item in evidence:
        combined.append({**item, **by_table[item["table"]]})
    return resolved, combined
