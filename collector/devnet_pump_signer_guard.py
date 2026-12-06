"""Fail-closed pre-signing guard for Pump bonding-curve and PumpSwap Devnet swaps.

This validates a single, exact, already-built unsigned transaction. It does not
build instructions, simulate, sign or broadcast. Only the two current instruction
families listed below are accepted; all extra top-level instructions are rejected.
"""
from __future__ import annotations

import base64
from typing import Any

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMP_FEE_PROGRAM_ID = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
BUYBACK_FEE_RECIPIENTS = (
    "5YxQFdt3Tr9zJLvkFccqXVUwhdTWJQc1fFg2YPbxvxeD",
    "9M4giFFMxmFGXtc3feFzRai56WbBqehoSeRE5GK7gf7",
    "GXPFM2caqTtQYC2cJ5yJRi9VDkpsYZXzYdwYpGnLmtDL",
    "3BpXnfJaUTiwXnJNe7Ej1rcbzqTTQUvLShZaWazebsVR",
    "5cjcW9wExnJJiqgLjq7DEG75Pm6JBgE1hNv4B2vHXUW6",
    "EHAAiTxcdDwQ3U4bU6YcMsQGaekdzLS3B5SmYo46kJtL",
    "5eHhjP8JaYkz83CWwvGU2uMUXefd3AazWGx4gpcuEEYD",
    "A7hAgCzFw14fejgCp387JUJRMNyz4j89JKnhtKU8piqW",
)
WSOL_MINT = "So11111111111111111111111111111111111111112"


def _pda(seeds: list[bytes], program_id: str) -> str:
    from solders.pubkey import Pubkey
    return str(Pubkey.find_program_address(seeds, Pubkey.from_string(program_id))[0])


def _ata(owner: str, mint: str, token_program: str) -> str:
    from solders.pubkey import Pubkey
    associated_program = Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID)
    return str(Pubkey.find_program_address(
        [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(token_program)),
         bytes(Pubkey.from_string(mint))],
        associated_program,
    )[0])
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"

# Discriminators are pinned from the official Pump and PumpSwap IDLs.
SWAPS = {
    ("pump", "buy"): bytes((7, 5, 29, 196, 245, 23, 101, 80)),       # buy_v3
    ("pump", "sell"): bytes((28, 146, 222, 119, 38, 196, 105, 213)), # sell_v3
    ("pumpswap", "buy"): bytes((184, 23, 238, 97, 103, 197, 211, 61)), # buy_v2
    ("pumpswap", "sell"): bytes((93, 246, 130, 60, 231, 233, 64, 178)), # sell_v2
}


class PumpDevnetGuardError(ValueError):
    pass


def _positive_u64(value: int | str, code: str) -> int:
    if isinstance(value, bool):
        raise PumpDevnetGuardError(code)
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        raise PumpDevnetGuardError(code) from None
    if parsed <= 0 or parsed > 18_446_744_073_709_551_615:
        raise PumpDevnetGuardError(code)
    return parsed


def validate_pump_swap_data(
    data: bytes,
    *,
    venue: str,
    leg: str,
    expected_amount: int | str,
    expected_limit_amount: int | str,
) -> dict[str, Any]:
    """Bind the swap discriminator and exact amount/limit fields."""
    if venue not in ("pump", "pumpswap") or leg not in ("buy", "sell"):
        raise PumpDevnetGuardError("pump_swap_venue_or_leg_invalid")
    discriminator = SWAPS[(venue, leg)]
    expected_amount_raw = _positive_u64(expected_amount, "pump_expected_amount_invalid")
    expected_limit_raw = _positive_u64(expected_limit_amount, "pump_expected_limit_invalid")
    expected_length = 25 if (venue, leg) == ("pump", "buy") else 24
    if not isinstance(data, bytes) or len(data) != expected_length:
        raise PumpDevnetGuardError("pump_swap_instruction_data_length_invalid")
    if data[:8] != discriminator:
        raise PumpDevnetGuardError("pump_swap_instruction_discriminator_mismatch")
    amount = int.from_bytes(data[8:16], "little")
    limit = int.from_bytes(data[16:24], "little")
    if amount != expected_amount_raw or limit != expected_limit_raw:
        raise PumpDevnetGuardError("pump_swap_amount_or_limit_mismatch")
    if (venue, leg) == ("pump", "buy") and data[24] not in (0, 1):
        raise PumpDevnetGuardError("pump_partial_fill_flag_invalid")
    return {"venue": venue, "leg": leg, "amount": amount, "limit_amount": limit}


def validate_pump_devnet_transaction(
    unsigned_transaction_b64: str,
    *,
    expected_wallet: str,
    expected_mint: str,
    expected_quote_mint: str,
    expected_curve_or_pool: str,
    expected_amount: int | str,
    expected_limit_amount: int | str,
    venue: str,
    leg: str,
    expected_pool_base_vault: str | None = None,
    expected_pool_quote_vault: str | None = None,
    expected_base_token_program: str | None = None,
    expected_quote_token_program: str | None = None,
) -> dict[str, Any]:
    """Validate one unsigned transaction with exactly one top-level swap instruction."""
    from solders.pubkey import Pubkey
    from solders.signature import Signature
    from solders.transaction import VersionedTransaction

    if not isinstance(unsigned_transaction_b64, str) or not unsigned_transaction_b64:
        raise PumpDevnetGuardError("pump_unsigned_transaction_missing")
    try:
        raw = base64.b64decode(unsigned_transaction_b64, validate=True)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception:
        raise PumpDevnetGuardError("pump_unsigned_transaction_decode_failed") from None
    if not raw or len(raw) > 1232:
        raise PumpDevnetGuardError("pump_unsigned_transaction_size_invalid")
    if venue not in ("pump", "pumpswap") or leg not in ("buy", "sell"):
        raise PumpDevnetGuardError("pump_swap_venue_or_leg_invalid")
    try:
        for key in (expected_wallet, expected_mint, expected_quote_mint, expected_curve_or_pool):
            Pubkey.from_string(key)
    except Exception:
        raise PumpDevnetGuardError("pump_expected_public_key_invalid") from None

    message = tx.message
    keys = [str(key) for key in message.account_keys]
    if not keys or keys[0] != expected_wallet:
        raise PumpDevnetGuardError("pump_fee_payer_binding_mismatch")
    if message.header.num_required_signatures != 1 or len(tx.signatures) != 1:
        raise PumpDevnetGuardError("pump_expected_single_wallet_signer")
    if tx.signatures[0] != Signature.default():
        raise PumpDevnetGuardError("pump_transaction_must_be_unsigned")
    if getattr(message, "address_table_lookups", ()):
        raise PumpDevnetGuardError("pump_address_lookup_tables_not_allowed")

    instructions = list(message.instructions)
    if len(instructions) != 1:
        raise PumpDevnetGuardError("pump_only_one_swap_instruction_allowed")
    instruction = instructions[0]
    program_id = PUMP_PROGRAM_ID if venue == "pump" else PUMPSWAP_PROGRAM_ID
    if instruction.program_id_index >= len(keys) or keys[instruction.program_id_index] != program_id:
        raise PumpDevnetGuardError("pump_swap_program_id_mismatch")

    accounts = list(instruction.accounts)
    expected_account_count = 17
    if len(accounts) != expected_account_count:
        raise PumpDevnetGuardError("pump_swap_account_count_mismatch")
    account_keys = [keys[index] if index < len(keys) else None for index in accounts]
    if any(value is None for value in account_keys):
        raise PumpDevnetGuardError("pump_swap_account_index_invalid")
    referenced_indexes = {instruction.program_id_index, *accounts}
    if referenced_indexes != set(range(len(keys))):
        raise PumpDevnetGuardError("pump_unreferenced_transaction_account_not_allowed")

    if venue == "pump":
        derived_curve = Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(expected_mint))],
            Pubkey.from_string(PUMP_PROGRAM_ID),
        )[0]
        if str(derived_curve) != expected_curve_or_pool:
            raise PumpDevnetGuardError("pump_bonding_curve_pda_mismatch")
        # Pump buy_v3/sell_v3 IDL: base mint=1, quote mint=2,
        # bonding curve=5, user=8, base token program=3, quote token program=4.
        expected = {
            0: str(Pubkey.find_program_address([b"global"], Pubkey.from_string(PUMP_PROGRAM_ID))[0]),
            1: expected_mint, 2: expected_quote_mint,
            5: expected_curve_or_pool, 8: expected_wallet,
            3: expected_base_token_program,
            4: expected_quote_token_program,
            6: _ata(expected_curve_or_pool, expected_mint, account_keys[3]),
            7: _ata(expected_curve_or_pool, expected_quote_mint, account_keys[4]),
            9: _ata(expected_wallet, expected_mint, account_keys[3]),
            10: _ata(expected_wallet, expected_quote_mint, account_keys[4]),
            11: _pda([b"user_volume_accumulator", bytes(Pubkey.from_string(expected_wallet))], PUMP_PROGRAM_ID),
            12: str(Pubkey.find_program_address(
                [b"fee_config", bytes(Pubkey.from_string(PUMP_PROGRAM_ID))],
                Pubkey.from_string(PUMP_FEE_PROGRAM_ID),
            )[0]),
            13: tuple(
                recipient if expected_quote_mint == WSOL_MINT
                else _ata(recipient, expected_quote_mint, keys[4])
                for recipient in BUYBACK_FEE_RECIPIENTS
            ),
            14: SYSTEM_PROGRAM_ID,
            15: str(Pubkey.find_program_address(
                [b"__event_authority"], Pubkey.from_string(PUMP_PROGRAM_ID)
            )[0]),
            16: PUMP_PROGRAM_ID,
        }
    else:
        # PumpSwap buy_v2/sell_v2 IDL: pool=0, user=1, base mint=3,
        # quote mint=4, base/quote token programs=9/10.
        expected = {
            0: expected_curve_or_pool, 1: expected_wallet,
            2: str(Pubkey.find_program_address([b"global_config"], Pubkey.from_string(PUMPSWAP_PROGRAM_ID))[0]),
            3: expected_mint, 4: expected_quote_mint,
            5: _ata(expected_wallet, expected_mint, account_keys[9]),
            6: _ata(expected_wallet, expected_quote_mint, account_keys[10]),
            7: expected_pool_base_vault,
            8: expected_pool_quote_vault,
            9: expected_base_token_program,
            10: expected_quote_token_program,
            11: SYSTEM_PROGRAM_ID,
            12: _pda([b"user_volume_accumulator", bytes(Pubkey.from_string(expected_wallet))], PUMPSWAP_PROGRAM_ID),
            13: str(Pubkey.find_program_address(
                [b"fee_config", bytes(Pubkey.from_string(PUMPSWAP_PROGRAM_ID))],
                Pubkey.from_string(PUMP_FEE_PROGRAM_ID),
            )[0]),
            14: tuple(_ata(recipient, expected_quote_mint, account_keys[10]) for recipient in BUYBACK_FEE_RECIPIENTS),
            15: str(Pubkey.find_program_address(
                [b"__event_authority"], Pubkey.from_string(PUMPSWAP_PROGRAM_ID)
            )[0]),
            16: PUMPSWAP_PROGRAM_ID,
        }
    if venue == "pumpswap" and (not expected_pool_base_vault or not expected_pool_quote_vault):
        raise PumpDevnetGuardError("pump_pool_vault_bindings_required")
    if not expected_base_token_program or not expected_quote_token_program:
        raise PumpDevnetGuardError("pump_token_program_bindings_required")
    if expected_base_token_program not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID) or expected_quote_token_program not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID):
        raise PumpDevnetGuardError("pump_token_program_bindings_invalid")
    if venue == "pump" and (expected_pool_base_vault is not None or expected_pool_quote_vault is not None):
        raise PumpDevnetGuardError("pump_curve_must_not_include_pool_vault_bindings")
    for index, value in expected.items():
        actual = account_keys[index]
        if isinstance(value, tuple):
            if actual not in value:
                raise PumpDevnetGuardError("pump_token_program_mismatch")
        elif actual != value:
            raise PumpDevnetGuardError(f"pump_swap_account_binding_mismatch_{index}")

    if venue == "pump":
        writable_positions = {5, 6, 7, 8, 9, 10, 11, 13}
    else:
        writable_positions = {0, 1, 5, 6, 7, 8, 12, 14}
    header = message.header
    writable_static = set(range(
        header.num_required_signatures - header.num_readonly_signed_accounts
    )) | set(range(
        header.num_required_signatures,
        len(keys) - header.num_readonly_unsigned_accounts,
    ))
    for position, account_index in enumerate(accounts):
        should_be_writable = position in writable_positions
        if (account_index in writable_static) != should_be_writable:
            raise PumpDevnetGuardError("pump_swap_account_writable_flags_mismatch")

    policy = validate_pump_swap_data(
        bytes(instruction.data), venue=venue, leg=leg,
        expected_amount=expected_amount, expected_limit_amount=expected_limit_amount,
    )
    return {
        **policy,
        "cluster": "devnet",
        "program_id": program_id,
        "wallet": expected_wallet,
        "mint": expected_mint,
        "quote_mint": expected_quote_mint,
        "curve_or_pool": expected_curve_or_pool,
        "broadcasted": False,
        "signing_performed": False,
    }
