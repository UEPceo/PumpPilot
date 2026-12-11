"""Structural integrity checks for unsigned Jupiter swap-v2 transactions.

This validates transaction framing and wallet/signature binding only. It does not
approve programs, resolve lookup-table contents, sign, submit, or claim LIVE readiness.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any


class JupiterTransactionGuardError(ValueError):
    pass


def validate_jupiter_unsigned_transaction(
    raw: bytes, *, expected_taker: str, allowed_program_ids: set[str],
    resolved_lookup_tables: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """Decode and bind an unsigned transaction to the taker and explicit program allowlist.

    Address lookup tables must be supplied as exact resolved address arrays from the
    dual-RPC resolver. Counting unresolved indexes is not sufficient evidence.
    """
    from solders.pubkey import Pubkey
    from solders.signature import Signature
    from solders.transaction import VersionedTransaction

    if not isinstance(raw, bytes) or not raw or len(raw) > 1232:
        raise JupiterTransactionGuardError("jupiter_transaction_size_invalid")
    try:
        Pubkey.from_string(expected_taker)
    except Exception:
        raise JupiterTransactionGuardError("jupiter_expected_taker_invalid") from None
    try:
        transaction = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise JupiterTransactionGuardError("jupiter_transaction_decode_failed") from None

    message = transaction.message
    keys = list(message.account_keys)
    if not keys or str(keys[0]) != expected_taker:
        raise JupiterTransactionGuardError("jupiter_fee_payer_mismatch")
    header = message.header
    if header.num_required_signatures != 1 or len(transaction.signatures) != 1:
        raise JupiterTransactionGuardError("jupiter_signer_count_invalid")
    if transaction.signatures[0] != Signature.default():
        raise JupiterTransactionGuardError("jupiter_transaction_must_be_unsigned")

    lookups = list(getattr(message, "address_table_lookups", ()) or ())
    resolved_lookup_tables = resolved_lookup_tables or {}
    loaded_writable = []
    loaded_readonly = []
    for lookup in lookups:
        table_key = str(lookup.account_key)
        addresses = resolved_lookup_tables.get(table_key)
        if not isinstance(addresses, list):
            raise JupiterTransactionGuardError("jupiter_address_lookup_table_not_resolved")
        for address in addresses:
            try:
                Pubkey.from_string(address)
            except Exception:
                raise JupiterTransactionGuardError("jupiter_address_lookup_table_address_invalid") from None
        writable_indexes = list(bytes(lookup.writable_indexes))
        readonly_indexes = list(bytes(lookup.readonly_indexes))
        if any(index >= len(addresses) for index in writable_indexes + readonly_indexes):
            raise JupiterTransactionGuardError("jupiter_address_lookup_index_out_of_bounds")
        loaded_writable.extend(addresses[index] for index in writable_indexes)
        loaded_readonly.extend(addresses[index] for index in readonly_indexes)
    all_keys = [str(key) for key in keys] + loaded_writable + loaded_readonly
    if not isinstance(allowed_program_ids, set) or not allowed_program_ids:
        raise JupiterTransactionGuardError("jupiter_program_allowlist_missing")
    for program_id in allowed_program_ids:
        try:
            Pubkey.from_string(program_id)
        except Exception:
            raise JupiterTransactionGuardError("jupiter_program_allowlist_invalid") from None
    instructions = list(message.instructions)
    invoked_program_ids = []
    if not instructions:
        raise JupiterTransactionGuardError("jupiter_transaction_instructions_missing")
    if len(all_keys) > 64:
        raise JupiterTransactionGuardError("jupiter_transaction_account_key_limit_exceeded")
    required_signers = header.num_required_signatures
    readonly_signed = header.num_readonly_signed_accounts
    readonly_unsigned = header.num_readonly_unsigned_accounts
    static_count = len(keys)
    loaded_writable_end = static_count + len(loaded_writable)

    def account_meta(index: int) -> dict[str, Any]:
        if index < static_count:
            is_signer = index < required_signers
            if is_signer:
                is_writable = index < required_signers - readonly_signed
            else:
                is_writable = index < static_count - readonly_unsigned
        elif index < loaded_writable_end:
            is_signer, is_writable = False, True
        else:
            is_signer, is_writable = False, False
        return {
            "address": all_keys[index],
            "is_signer": is_signer,
            "is_writable": is_writable,
        }

    instruction_evidence = []
    for instruction in instructions:
        if instruction.program_id_index >= len(keys):
            raise JupiterTransactionGuardError("jupiter_program_id_not_static_or_resolved")
        if any(index >= len(all_keys) for index in bytes(instruction.accounts)):
            raise JupiterTransactionGuardError("jupiter_account_index_not_static_or_resolved")
        program_id = str(keys[instruction.program_id_index])
        if program_id not in allowed_program_ids:
            raise JupiterTransactionGuardError("jupiter_instruction_program_not_allowlisted")
        program_meta = account_meta(instruction.program_id_index)
        if program_meta["is_writable"] or program_meta["is_signer"]:
            raise JupiterTransactionGuardError("jupiter_invoked_program_account_must_be_readonly")
        invoked_program_ids.append(program_id)
        metas = [account_meta(index) for index in bytes(instruction.accounts)]
        instruction_evidence.append({
            "program_id": program_id,
            "program_account": program_meta,
            "accounts": metas,
            "account_addresses": [meta["address"] for meta in metas],
        })

    account_identity_sha256 = hashlib.sha256(json.dumps({
        "all_account_keys": all_keys,
        "instruction_account_evidence": instruction_evidence,
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {
        "decoded": True,
        "fee_payer": expected_taker,
        "required_signers": required_signers,
        "instruction_count": len(instructions),
        "address_lookup_table_count": len(lookups),
        "loaded_writable_account_count": len(loaded_writable),
        "loaded_readonly_account_count": len(loaded_readonly),
        "resolved_lookup_table_count": len(lookups),
        "invoked_program_ids": sorted(set(invoked_program_ids)),
        "all_account_keys": all_keys,
        "instruction_account_evidence": instruction_evidence,
        "account_identity_sha256": account_identity_sha256,
        "account_identity_bound_to_unsigned_message": True,
        "program_allowlist_enforced": True,
        "unsigned": True,
        "signing_permitted": False,
    }
