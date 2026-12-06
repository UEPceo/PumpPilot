"""Structural integrity checks for unsigned Jupiter swap-v2 transactions.

This validates transaction framing and wallet/signature binding only. It does not
approve programs, resolve lookup-table contents, sign, submit, or claim LIVE readiness.
"""
from __future__ import annotations

from typing import Any


class JupiterTransactionGuardError(ValueError):
    pass


def validate_jupiter_unsigned_transaction(
    raw: bytes, *, expected_taker: str, allowed_program_ids: set[str],
) -> dict[str, Any]:
    """Decode and bind an unsigned transaction to the taker and explicit program allowlist.

    Address lookup tables are rejected until their contents can be resolved and
    independently verified against both RPC providers. Counting unresolved indexes
    is not sufficient evidence of the accounts/programs a transaction will invoke.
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
    if lookups:
        raise JupiterTransactionGuardError("jupiter_address_lookup_tables_not_resolved")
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
    for instruction in instructions:
        if instruction.program_id_index >= len(keys):
            raise JupiterTransactionGuardError("jupiter_program_id_not_static_or_resolved")
        if any(index >= len(keys) for index in bytes(instruction.accounts)):
            raise JupiterTransactionGuardError("jupiter_account_index_not_static_or_resolved")
        program_id = str(keys[instruction.program_id_index])
        if program_id not in allowed_program_ids:
            raise JupiterTransactionGuardError("jupiter_instruction_program_not_allowlisted")
        invoked_program_ids.append(program_id)

    return {
        "decoded": True,
        "fee_payer": expected_taker,
        "required_signers": 1,
        "instruction_count": len(instructions),
        "address_lookup_table_count": len(lookups),
        "invoked_program_ids": sorted(set(invoked_program_ids)),
        "program_allowlist_enforced": True,
        "unsigned": True,
        "signing_permitted": False,
    }
