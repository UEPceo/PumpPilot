"""Pinned Pump/PumpSwap v3/v2 swap instruction builder for localnet PAPER tests.

This module builds unsigned instructions only. It never signs, submits, or
claims execution. Callers must pass the complete account map and subsequently
run the unsigned transaction through the fail-closed Pump signer guard and
loopback-only LocalValidatorExecutionBackend.
"""
from __future__ import annotations

import base64
from typing import Mapping

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import Message
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

PUMP_PROGRAM_ID = Pubkey.from_string("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")
PUMPSWAP_PROGRAM_ID = Pubkey.from_string("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA")
PUMP_FEE_PROGRAM_ID = Pubkey.from_string("pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV")
TOKEN_PROGRAM_ID = Pubkey.from_string("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
TOKEN_2022_PROGRAM_ID = Pubkey.from_string("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
SYSTEM_PROGRAM_ID = Pubkey.default()
ASSOCIATED_TOKEN_PROGRAM_ID = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")

BUYBACK_FEE_RECIPIENT_WALLETS = tuple(Pubkey.from_string(value) for value in (
    "5YxQFdt3Tr9zJLvkFccqXVUwhdTWJQc1fFg2YPbxvxeD",
    "9M4giFFMxmFGXtc3feFzRai56WbBqehoSeRE5GK7gf7",
    "GXPFM2caqTtQYC2cJ5yJRi9VDkpsYZXzYdwYpGnLmtDL",
    "3BpXnfJaUTiwXnJNe7Ej1rcbzqTTQUvLShZaWazebsVR",
    "5cjcW9wExnJJiqgLjq7DEG75Pm6JBgE1hNv4B2vHXUW6",
    "EHAAiTxcdDwQ3U4bU6YcMsQGaekdzLS3B5SmYo46kJtL",
    "5eHhjP8JaYkz83CWwvGU2uMUXefd3AazWGx4gpcuEEYD",
    "A7hAgCzFw14fejgCp387JUJRMNyz4j89JKnhtKU8piqW",
))
WSOL_MINT = Pubkey.from_string("So11111111111111111111111111111111111111112")

PUMP_ACCOUNTS = (
    "global", "base_mint", "quote_mint", "base_token_program",
    "quote_token_program", "bonding_curve", "associated_base_bonding_curve",
    "associated_quote_bonding_curve", "user", "associated_base_user",
    "associated_quote_user", "user_volume_accumulator", "fee_config",
    "buyback_fee_recipient", "system_program", "event_authority", "program",
)
PUMPSWAP_ACCOUNTS = (
    "pool", "user", "global_config", "base_mint", "quote_mint",
    "user_base_token_account", "user_quote_token_account",
    "pool_base_token_account", "pool_quote_token_account",
    "base_token_program", "quote_token_program", "system_program",
    "user_volume_accumulator", "fee_config", "buyback_fee_recipient",
    "event_authority", "program",
)
WRITABLE = {
    ("pump", 5), ("pump", 6), ("pump", 7), ("pump", 8),
    ("pump", 9), ("pump", 10), ("pump", 11), ("pump", 13),
    ("pumpswap", 0), ("pumpswap", 1), ("pumpswap", 5),
    ("pumpswap", 6), ("pumpswap", 7), ("pumpswap", 8),
    ("pumpswap", 12), ("pumpswap", 14),
}
DISCRIMINATORS = {
    ("pump", "buy"): bytes((7, 5, 29, 196, 245, 23, 101, 80)),   # buy_v3
    ("pump", "sell"): bytes((28, 146, 222, 119, 38, 196, 105, 213)),  # sell_v3
    ("pumpswap", "buy"): bytes((184, 23, 238, 97, 103, 197, 211, 61)), # buy_v2
    ("pumpswap", "sell"): bytes((93, 246, 130, 60, 231, 233, 64, 178)), # sell_v2
}


class PumpInstructionBuildError(ValueError):
    pass


def _u64(value: int, field: str) -> bytes:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= 0xFFFFFFFFFFFFFFFF:
        raise PumpInstructionBuildError(f"invalid_{field}")
    return value.to_bytes(8, "little")


def _pubkey(value: str, field: str) -> Pubkey:
    try:
        return Pubkey.from_string(value)
    except Exception:
        raise PumpInstructionBuildError(f"invalid_{field}") from None


def _ata(owner: Pubkey, mint: Pubkey, token_program: Pubkey) -> Pubkey:
    return Pubkey.find_program_address(
        [bytes(owner), bytes(token_program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]


def _validate_accounts(venue: str, accounts: Mapping[str, str]) -> tuple[list[Pubkey], Pubkey]:
    names = PUMP_ACCOUNTS if venue == "pump" else PUMPSWAP_ACCOUNTS
    if set(accounts) != set(names):
        raise PumpInstructionBuildError("account_map_must_match_pinned_idl_exactly")
    keys = [_pubkey(accounts[name], name) for name in names]
    program = PUMP_PROGRAM_ID if venue == "pump" else PUMPSWAP_PROGRAM_ID
    if keys[-1] != program:
        raise PumpInstructionBuildError("swap_program_id_mismatch")
    if keys[14 if venue == "pump" else 11] != SYSTEM_PROGRAM_ID:
        raise PumpInstructionBuildError("system_program_mismatch")
    token_positions = (3, 4) if venue == "pump" else (9, 10)
    if any(keys[i] not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID) for i in token_positions):
        raise PumpInstructionBuildError("token_program_mismatch")
    if venue == "pump":
        mint = keys[1]
        curve, _ = Pubkey.find_program_address([b"bonding-curve", bytes(mint)], PUMP_PROGRAM_ID)
        global_pda, _ = Pubkey.find_program_address([b"global"], PUMP_PROGRAM_ID)
        fee_config, _ = Pubkey.find_program_address([b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID)
        event, _ = Pubkey.find_program_address([b"__event_authority"], PUMP_PROGRAM_ID)
        user = keys[8]
        user_volume, _ = Pubkey.find_program_address(
            [b"user_volume_accumulator", bytes(user)], PUMP_PROGRAM_ID,
        )
        if (keys[5] != curve or keys[0] != global_pda or keys[11] != user_volume
                or keys[12] != fee_config or keys[14] != SYSTEM_PROGRAM_ID or keys[15] != event):
            raise PumpInstructionBuildError("pump_pda_binding_mismatch")
        expected_atas = {
            6: _ata(curve, keys[1], keys[3]),
            7: _ata(curve, keys[2], keys[4]),
            9: _ata(user, keys[1], keys[3]),
            10: _ata(user, keys[2], keys[4]),
        }
        if any(keys[index] != expected for index, expected in expected_atas.items()):
            raise PumpInstructionBuildError("pump_associated_token_account_mismatch")
        valid_buyback = set(BUYBACK_FEE_RECIPIENT_WALLETS) if keys[2] == WSOL_MINT else {
            _ata(wallet, keys[2], keys[4]) for wallet in BUYBACK_FEE_RECIPIENT_WALLETS
        }
        if keys[13] not in valid_buyback:
            raise PumpInstructionBuildError("pump_buyback_fee_recipient_mismatch")
    else:
        global_config, _ = Pubkey.find_program_address([b"global_config"], PUMPSWAP_PROGRAM_ID)
        fee_config, _ = Pubkey.find_program_address([b"fee_config", bytes(PUMPSWAP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID)
        event, _ = Pubkey.find_program_address([b"__event_authority"], PUMPSWAP_PROGRAM_ID)
        if keys[2] != global_config or keys[13] != fee_config or keys[15] != event:
            raise PumpInstructionBuildError("pumpswap_pda_binding_mismatch")
        pool, user = keys[0], keys[1]
        expected_atas = {
            5: _ata(user, keys[3], keys[9]),
            6: _ata(user, keys[4], keys[10]),
            7: _ata(pool, keys[3], keys[9]),
            8: _ata(pool, keys[4], keys[10]),
        }
        user_volume, _ = Pubkey.find_program_address(
            [b"user_volume_accumulator", bytes(user)], PUMPSWAP_PROGRAM_ID,
        )
        if any(keys[index] != expected for index, expected in expected_atas.items()) or keys[12] != user_volume:
            raise PumpInstructionBuildError("pumpswap_associated_account_mismatch")
        valid_buyback = {
            _ata(wallet, keys[4], keys[10]) for wallet in BUYBACK_FEE_RECIPIENT_WALLETS
        }
        if keys[14] not in valid_buyback:
            raise PumpInstructionBuildError("pumpswap_buyback_fee_recipient_mismatch")
    return keys, program


def build_swap_instruction(
    *, venue: str, leg: str, accounts: Mapping[str, str],
    amount_raw: int, limit_amount_raw: int, allow_partial_fill: bool = False,
) -> Instruction:
    """Build one unsigned exact-amount Pump buy_v3/sell_v3 or PumpSwap buy_v2/sell_v2."""
    if venue not in ("pump", "pumpswap") or leg not in ("buy", "sell"):
        raise PumpInstructionBuildError("unsupported_venue_or_leg")
    if not isinstance(allow_partial_fill, bool) or (venue == "pumpswap" and allow_partial_fill):
        raise PumpInstructionBuildError("partial_fill_policy_unsupported")
    data = DISCRIMINATORS[(venue, leg)] + _u64(amount_raw, "amount") + _u64(limit_amount_raw, "limit_amount")
    if venue == "pump" and leg == "buy":
        data += bytes((1 if allow_partial_fill else 0,))
    keys, program = _validate_accounts(venue, accounts)
    metas = [
        AccountMeta(key, index == (8 if venue == "pump" else 1),
                    (venue, index) in WRITABLE)
        for index, key in enumerate(keys)
    ]
    return Instruction(program, data, metas)


def build_unsigned_swap_transaction(
    *, venue: str, leg: str, accounts: Mapping[str, str],
    amount_raw: int, limit_amount_raw: int, recent_blockhash: str,
    allow_partial_fill: bool = False,
) -> str:
    """Compile the pinned swap instruction into a legacy unsigned transaction.

    Address lookup tables and extra top-level instructions are intentionally
    absent; the existing Pump guard requires exactly one swap instruction.
    """
    ix = build_swap_instruction(
        venue=venue, leg=leg, accounts=accounts,
        amount_raw=amount_raw, limit_amount_raw=limit_amount_raw,
        allow_partial_fill=allow_partial_fill,
    )
    try:
        blockhash = Hash.from_string(recent_blockhash)
        payer = _pubkey(accounts["user"], "user")
        message = Message.new_with_blockhash([ix], payer, blockhash)
        tx = VersionedTransaction.populate(message, [Signature.default()])
        return base64.b64encode(bytes(tx)).decode("ascii")
    except PumpInstructionBuildError:
        raise
    except Exception:
        raise PumpInstructionBuildError("unsigned_transaction_compile_failed") from None
