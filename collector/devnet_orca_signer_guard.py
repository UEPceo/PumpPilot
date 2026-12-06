"""Fail-closed inspection for a single Orca SwapV2 Devnet transaction.

This module never signs or broadcasts. It is intended to run immediately before the
Devnet-only Turnkey signer is called.
"""
from __future__ import annotations

import base64
from typing import Any

ORCA_PROGRAM_ID = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
COMPUTE_BUDGET_PROGRAM_ID = "ComputeBudget111111111111111111111111111111"
MEMO_PROGRAM_ID = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
SWAP_V2_DISCRIMINATOR = bytes((43, 4, 237, 11, 26, 201, 30, 98))
MAX_TRANSACTION_BYTES = 1232
MAX_COMPUTE_UNITS = 1_400_000
MAX_COMPUTE_UNIT_PRICE_MICROLAMPORTS = 200_000


def _safe_int(value: Any, code: str) -> int:
    if isinstance(value, bool):
        raise ValueError(code)
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(code) from None
    if result < 0:
        raise ValueError(code)
    return result


def parse_swap_v2_data(data: bytes) -> dict[str, int | bool]:
    """Decode the fixed prefix of Orca SwapV2 instruction data."""
    if not isinstance(data, bytes) or len(data) < 43:
        raise ValueError("orca_swap_v2_data_truncated")
    if data[:8] != SWAP_V2_DISCRIMINATOR:
        raise ValueError("orca_swap_v2_discriminator_mismatch")
    if data[40] not in (0, 1) or data[41] not in (0, 1):
        raise ValueError("orca_swap_v2_boolean_invalid")
    option_tag = data[42]
    if option_tag not in (0, 1):
        raise ValueError("orca_swap_v2_remaining_accounts_option_invalid")
    return {
        "amount": int.from_bytes(data[8:16], "little"),
        "other_amount_threshold": int.from_bytes(data[16:24], "little"),
        "sqrt_price_limit": int.from_bytes(data[24:40], "little"),
        "amount_specified_is_input": data[40] == 1,
        "a_to_b": data[41] == 1,
        "remaining_accounts_option": option_tag,
    }


def _associated_token_address(owner: str, mint: str) -> str:
    from solders.pubkey import Pubkey

    owner_key = Pubkey.from_string(owner)
    mint_key = Pubkey.from_string(mint)
    token_program = Pubkey.from_string(TOKEN_PROGRAM_ID)
    associated_program = Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID)
    ata, _bump = Pubkey.find_program_address(
        [bytes(owner_key), bytes(token_program), bytes(mint_key)],
        associated_program,
    )
    return str(ata)


def validate_orca_swap_v2_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_wallet: str,
    expected_pool: str,
    expected_input_mint: str,
    expected_output_mint: str,
    expected_input_amount: int | str,
    expected_min_output: int | str,
    expected_token_mint_a: str,
    expected_token_mint_b: str,
    expected_token_vault_a: str,
    expected_token_vault_b: str,
    expected_tick_arrays: list[str] | tuple[str, str, str],
    expected_oracle: str,
    expected_recent_blockhash: str,
) -> dict[str, Any]:
    """Validate a compiled transaction before Devnet Turnkey signing.

    Rejects address lookup tables, multiple signers, non-Orca programs outside a
    narrow setup/cleanup allowlist, extra swap instructions, wrong pool/mints/vaults,
    and any change to exact input/minimum output.
    """
    from solders.transaction import VersionedTransaction
    from solders.signature import Signature

    if not isinstance(unsigned_transaction_b64, str) or not unsigned_transaction_b64:
        raise ValueError("orca_unsigned_transaction_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
        transaction = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise ValueError("orca_unsigned_transaction_decode_failed") from None
    if not raw or len(raw) > MAX_TRANSACTION_BYTES:
        raise ValueError("orca_unsigned_transaction_size_invalid")

    try:
        from solders.pubkey import Pubkey
        for public_key in (
            expected_wallet, expected_pool, expected_input_mint, expected_output_mint,
            expected_token_mint_a, expected_token_mint_b,
            expected_token_vault_a, expected_token_vault_b,
            expected_oracle, *expected_tick_arrays,
        ):
            Pubkey.from_string(public_key)
    except Exception:
        raise ValueError("orca_expected_public_key_invalid") from None
    input_amount = _safe_int(expected_input_amount, "orca_expected_input_amount_invalid")
    minimum_output = _safe_int(expected_min_output, "orca_expected_min_output_invalid")
    if (not isinstance(expected_tick_arrays, (list, tuple))
            or len(expected_tick_arrays) != 3
            or len(set(expected_tick_arrays)) != 3
            or not expected_oracle):
        raise ValueError("orca_tick_array_and_oracle_bindings_required")
    if input_amount <= 0 or minimum_output <= 0 or minimum_output > 18_446_744_073_709_551_615:
        raise ValueError("orca_expected_amount_out_of_bounds")
    if expected_input_mint == "So11111111111111111111111111111111111111112":
        if input_amount > 5_000_000:
            raise ValueError("orca_wsol_input_exceeds_devnet_cap")
    elif input_amount > 18_446_744_073_709_551_615:
        raise ValueError("orca_token_input_exceeds_u64")
    if expected_input_mint == expected_output_mint:
        raise ValueError("orca_expected_mints_must_differ")

    message = transaction.message
    from solders.hash import Hash
    try:
        expected_hash = Hash.from_string(expected_recent_blockhash)
    except Exception:
        raise ValueError("orca_expected_recent_blockhash_invalid") from None
    if message.recent_blockhash != expected_hash:
        raise ValueError("orca_recent_blockhash_binding_mismatch")
    header = message.header
    account_keys = [str(key) for key in message.account_keys]
    if not account_keys or account_keys[0] != expected_wallet:
        raise ValueError("orca_fee_payer_binding_mismatch")
    if header.num_required_signatures != 1:
        raise ValueError("orca_expected_single_wallet_signer")
    if len(transaction.signatures) != 1:
        raise ValueError("orca_unsigned_signature_count_invalid")
    if transaction.signatures[0] != Signature.default():
        raise ValueError("orca_transaction_must_be_unsigned")
    lookups = getattr(message, "address_table_lookups", ())
    if lookups:
        raise ValueError("orca_address_lookup_tables_not_allowed")

    instructions = list(message.instructions)
    if not instructions or len(instructions) > 12:
        raise ValueError("orca_instruction_count_out_of_bounds")

    def key_at(index: int) -> str:
        if index < 0 or index >= len(account_keys):
            raise ValueError("orca_instruction_account_index_invalid")
        return account_keys[index]

    swap_instructions = []
    referenced_indexes = set()
    compute_limit_seen = False
    compute_price_seen = False
    swap_seen = False
    system_transfer_seen = False
    sync_native_seen = False
    close_native_seen = False
    non_compute_seen = False

    for instruction in instructions:
        program_id = key_at(instruction.program_id_index)
        data = bytes(instruction.data)
        account_indexes = list(bytes(instruction.accounts))
        accounts = [key_at(index) for index in account_indexes]
        referenced_indexes.add(instruction.program_id_index)
        referenced_indexes.update(account_indexes)

        if program_id == ORCA_PROGRAM_ID:
            if swap_seen:
                raise ValueError("orca_multiple_swap_instructions_not_allowed")
            swap_seen = True
            non_compute_seen = True
            swap_instructions.append((data, accounts))
            continue

        if program_id == COMPUTE_BUDGET_PROGRAM_ID:
            if non_compute_seen:
                raise ValueError("orca_compute_budget_must_precede_swap_setup")
            if not data:
                raise ValueError("orca_compute_budget_instruction_empty")
            if data[0] == 2 and len(data) == 5 and not compute_limit_seen:
                units = int.from_bytes(data[1:5], "little")
                if units <= 0 or units > MAX_COMPUTE_UNITS:
                    raise ValueError("orca_compute_unit_limit_out_of_bounds")
                compute_limit_seen = True
            elif data[0] == 3 and len(data) == 9 and not compute_price_seen:
                price = int.from_bytes(data[1:9], "little")
                if price > MAX_COMPUTE_UNIT_PRICE_MICROLAMPORTS:
                    raise ValueError("orca_compute_unit_price_out_of_bounds")
                compute_price_seen = True
            else:
                raise ValueError("orca_compute_budget_instruction_not_allowed")
            continue

        if program_id == ASSOCIATED_TOKEN_PROGRAM_ID:
            if data not in (b"", b"\x01") or len(accounts) != 6:
                raise ValueError("orca_associated_token_instruction_not_allowed")
            payer, ata, owner, mint, system_program, token_program = accounts
            if payer != expected_wallet or owner != expected_wallet:
                raise ValueError("orca_associated_token_owner_mismatch")
            if mint not in (expected_input_mint, expected_output_mint):
                raise ValueError("orca_associated_token_mint_not_in_swap")
            if ata != _associated_token_address(expected_wallet, mint):
                raise ValueError("orca_associated_token_address_mismatch")
            if system_program != SYSTEM_PROGRAM_ID or token_program != TOKEN_PROGRAM_ID:
                raise ValueError("orca_associated_token_program_mismatch")
            continue

        if program_id == SYSTEM_PROGRAM_ID:
            if swap_seen or system_transfer_seen:
                raise ValueError("orca_system_transfer_order_or_duplicate_invalid")
            non_compute_seen = True
            system_transfer_seen = True
            if expected_input_mint != "So11111111111111111111111111111111111111112":
                raise ValueError("orca_system_transfer_not_allowed_for_token_input")
            if len(data) != 12 or int.from_bytes(data[:4], "little") != 2 or len(accounts) != 2:
                raise ValueError("orca_system_instruction_not_allowed")
            lamports = int.from_bytes(data[4:12], "little")
            expected_wsol_ata = _associated_token_address(
                expected_wallet,
                "So11111111111111111111111111111111111111112",
            )
            if accounts != [expected_wallet, expected_wsol_ata]:
                raise ValueError("orca_system_transfer_accounts_not_allowed")
            if lamports != _safe_int(expected_input_amount, "orca_expected_input_amount_invalid"):
                raise ValueError("orca_system_transfer_amount_mismatch")
            continue

        if program_id == TOKEN_PROGRAM_ID:
            if data == b"\x11" and len(accounts) == 1:
                if expected_input_mint != "So11111111111111111111111111111111111111112":
                    raise ValueError("orca_sync_native_not_allowed_for_token_input")
                expected_wsol_ata = _associated_token_address(
                    expected_wallet,
                    "So11111111111111111111111111111111111111112",
                )
                if accounts[0] != expected_wsol_ata:
                    raise ValueError("orca_sync_native_account_mismatch")
                continue
            if data == b"\x09" and len(accounts) == 3:
                expected_wsol_ata = _associated_token_address(
                    expected_wallet,
                    "So11111111111111111111111111111111111111112",
                )
                if accounts != [expected_wsol_ata, expected_wallet, expected_wallet]:
                    raise ValueError("orca_close_native_account_mismatch")
                continue
            raise ValueError("orca_token_instruction_not_allowed")

        raise ValueError("orca_unapproved_top_level_program")

    if referenced_indexes != set(range(len(account_keys))):
        raise ValueError("orca_unreferenced_transaction_account_not_allowed")
    if len(swap_instructions) != 1:
        raise ValueError("orca_exactly_one_swap_v2_required")

    data, accounts = swap_instructions[0]
    parsed = parse_swap_v2_data(data)
    if len(accounts) != 15:
        raise ValueError("orca_swap_v2_account_list_invalid")
    if accounts[11:14] != list(expected_tick_arrays):
        raise ValueError("orca_swap_tick_array_binding_mismatch")
    if accounts[14] != expected_oracle:
        raise ValueError("orca_swap_oracle_binding_mismatch")
    if parsed["amount_specified_is_input"] is not True:
        raise ValueError("orca_swap_must_be_exact_input")
    if parsed["amount"] != _safe_int(expected_input_amount, "orca_expected_input_amount_invalid"):
        raise ValueError("orca_swap_exact_input_mismatch")
    if parsed["other_amount_threshold"] != _safe_int(
        expected_min_output, "orca_expected_min_output_invalid"
    ):
        raise ValueError("orca_swap_min_output_mismatch")
    if parsed["sqrt_price_limit"] != 0:
        raise ValueError("orca_swap_price_limit_not_default")
    if parsed["remaining_accounts_option"] != 0:
        raise ValueError("orca_swap_remaining_accounts_not_allowed")

    # SwapV2 fixed account order from Orca's generated IDL.
    token_program_a, token_program_b, memo_program = accounts[0:3]
    authority, pool = accounts[3:5]
    mint_a, mint_b = accounts[5:7]
    owner_account_a, vault_a, owner_account_b, vault_b = accounts[7:11]
    if authority != expected_wallet or pool != expected_pool:
        raise ValueError("orca_swap_pool_or_authority_mismatch")
    if {mint_a, mint_b} != {expected_token_mint_a, expected_token_mint_b}:
        raise ValueError("orca_swap_pool_mint_accounts_mismatch")
    if vault_a != expected_token_vault_a or vault_b != expected_token_vault_b:
        raise ValueError("orca_swap_pool_vault_accounts_mismatch")
    if token_program_a != TOKEN_PROGRAM_ID or token_program_b != TOKEN_PROGRAM_ID:
        raise ValueError("orca_swap_token_program_not_classic_spl")
    if memo_program != MEMO_PROGRAM_ID:
        raise ValueError("orca_swap_memo_program_mismatch")
    if owner_account_a != _associated_token_address(expected_wallet, mint_a):
        raise ValueError("orca_swap_owner_ata_a_mismatch")
    if owner_account_b != _associated_token_address(expected_wallet, mint_b):
        raise ValueError("orca_swap_owner_ata_b_mismatch")

    if expected_input_mint == mint_a:
        expected_a_to_b = True
    elif expected_input_mint == mint_b:
        expected_a_to_b = False
    else:
        raise ValueError("orca_swap_input_mint_not_in_pool")
    if expected_output_mint not in (mint_a, mint_b) or expected_output_mint == expected_input_mint:
        raise ValueError("orca_swap_output_mint_not_in_pool")
    if parsed["a_to_b"] is not expected_a_to_b:
        raise ValueError("orca_swap_direction_mismatch")

    return {
        "status": "validated_for_devnet_signing",
        "cluster": "devnet",
        "wallet": expected_wallet,
        "pool": expected_pool,
        "input_mint": expected_input_mint,
        "output_mint": expected_output_mint,
        "input_amount_raw": str(parsed["amount"]),
        "minimum_output_raw": str(parsed["other_amount_threshold"]),
        "instruction_count": len(instructions),
        "swap_instruction_count": 1,
        "address_lookup_tables": 0,
        "mainnet_access": False,
        "broadcasted": False,
    }
