"""Structural integrity checks for unsigned Jupiter swap-v2 transactions.

This validates transaction framing and wallet/signature binding only. It does not
approve programs, resolve lookup-table contents, sign, submit, or claim LIVE readiness.
"""
from __future__ import annotations

from typing import Any


class JupiterTransactionGuardError(ValueError):
    pass


def validate_jupiter_unsigned_transaction(raw: bytes, *, expected_taker: str) -> dict[str, Any]:
    """Decode and bind a Jupiter transaction to one unsigned taker fee-payer."""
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
    loaded_count = sum(
        len(lookup.writable_indexes) + len(lookup.readonly_indexes)
        for lookup in lookups
    )
    total_key_count = len(keys) + loaded_count
    instructions = list(message.instructions)
    if not instructions:
        raise JupiterTransactionGuardError("jupiter_transaction_instructions_missing")
    for instruction in instructions:
        if instruction.program_id_index >= total_key_count:
            raise JupiterTransactionGuardError("jupiter_program_index_out_of_bounds")
        if any(index >= total_key_count for index in bytes(instruction.accounts)):
            raise JupiterTransactionGuardError("jupiter_account_index_out_of_bounds")

    return {
        "decoded": True,
        "fee_payer": expected_taker,
        "required_signers": 1,
        "instruction_count": len(instructions),
        "address_lookup_table_count": len(lookups),
        "unsigned": True,
        "signing_permitted": False,
    }
