"""Pinned Pump/PumpSwap v3/v2 swap instruction builder for localnet PAPER tests.

This module builds unsigned instructions only. It never signs, submits, or
claims execution. Callers must pass the complete account map and subsequently
run the unsigned transaction through the fail-closed Pump signer guard and
loopback-only LocalValidatorExecutionBackend.

Hot-path precomputation (ULL speed program, PR 4): everything invariant per
(venue, account map) -- PDA derivations, account metas, signer/writable flags,
discriminators -- is validated and computed once, then reused from bounded
in-process LRU caches. Only the variable fields (amounts, partial-fill flag,
recent blockhash) are filled in per build. Cache keys are the exact account
strings, so a cached template is by construction the one the uncached path
validated; entries are content-addressed and need no invalidation, only the
size bound. Construction semantics and error behavior are unchanged.
"""
from __future__ import annotations

import base64
import threading
from collections import OrderedDict
from dataclasses import dataclass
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


# Bounded LRU caches. Sizes cap memory on a long-lived process seeing many
# mints; eviction only costs a re-derivation/re-validation, never correctness.
PDA_CACHE_MAX_ENTRIES = 4096
TEMPLATE_CACHE_MAX_ENTRIES = 256
_cache_lock = threading.Lock()
_pda_cache: "OrderedDict[tuple[tuple[bytes, ...], bytes], Pubkey]" = OrderedDict()
_template_cache: "OrderedDict[tuple[str, tuple[str, ...]], SwapInstructionTemplate]" = OrderedDict()


def _derive_pda(seeds: tuple[bytes, ...], program: Pubkey) -> Pubkey:
    """find_program_address through the bounded cache (pure function of seeds)."""
    key = (seeds, bytes(program))
    with _cache_lock:
        cached = _pda_cache.get(key)
        if cached is not None:
            _pda_cache.move_to_end(key)
            return cached
    derived = Pubkey.find_program_address(list(seeds), program)[0]
    with _cache_lock:
        _pda_cache[key] = derived
        _pda_cache.move_to_end(key)
        while len(_pda_cache) > PDA_CACHE_MAX_ENTRIES:
            _pda_cache.popitem(last=False)
    return derived


def clear_hot_path_caches() -> None:
    """Drop all precomputed PDAs/templates (tests, operator reset)."""
    with _cache_lock:
        _pda_cache.clear()
        _template_cache.clear()


def hot_path_cache_sizes() -> dict[str, int]:
    with _cache_lock:
        return {"pda": len(_pda_cache), "template": len(_template_cache)}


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
    return _derive_pda(
        (bytes(owner), bytes(token_program), bytes(mint)),
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )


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
        curve = _derive_pda((b"bonding-curve", bytes(mint)), PUMP_PROGRAM_ID)
        global_pda = _derive_pda((b"global",), PUMP_PROGRAM_ID)
        fee_config = _derive_pda((b"fee_config", bytes(PUMP_PROGRAM_ID)), PUMP_FEE_PROGRAM_ID)
        event = _derive_pda((b"__event_authority",), PUMP_PROGRAM_ID)
        user = keys[8]
        user_volume = _derive_pda(
            (b"user_volume_accumulator", bytes(user)), PUMP_PROGRAM_ID,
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
        global_config = _derive_pda((b"global_config",), PUMPSWAP_PROGRAM_ID)
        fee_config = _derive_pda((b"fee_config", bytes(PUMPSWAP_PROGRAM_ID)), PUMP_FEE_PROGRAM_ID)
        event = _derive_pda((b"__event_authority",), PUMPSWAP_PROGRAM_ID)
        if keys[2] != global_config or keys[13] != fee_config or keys[15] != event:
            raise PumpInstructionBuildError("pumpswap_pda_binding_mismatch")
        pool, user = keys[0], keys[1]
        expected_atas = {
            5: _ata(user, keys[3], keys[9]),
            6: _ata(user, keys[4], keys[10]),
            7: _ata(pool, keys[3], keys[9]),
            8: _ata(pool, keys[4], keys[10]),
        }
        user_volume = _derive_pda(
            (b"user_volume_accumulator", bytes(user)), PUMPSWAP_PROGRAM_ID,
        )
        if any(keys[index] != expected for index, expected in expected_atas.items()) or keys[12] != user_volume:
            raise PumpInstructionBuildError("pumpswap_associated_account_mismatch")
        valid_buyback = {
            _ata(wallet, keys[4], keys[10]) for wallet in BUYBACK_FEE_RECIPIENT_WALLETS
        }
        if keys[14] not in valid_buyback:
            raise PumpInstructionBuildError("pumpswap_buyback_fee_recipient_mismatch")
    return keys, program


@dataclass(frozen=True)
class SwapInstructionTemplate:
    """Prevalidated, precomputed swap instruction skeleton for one account map.

    Created only after the full pinned-IDL + PDA-binding validation in
    ``_validate_accounts`` passes, so reusing it cannot skip a check the
    uncached path would have run for the identical account strings. Building
    fills in only the variable fields: leg discriminator, amounts,
    partial-fill flag, and (for transactions) the recent blockhash.
    """

    venue: str
    program: Pubkey
    payer: Pubkey
    metas: tuple[AccountMeta, ...]

    def build_instruction(
        self, *, leg: str, amount_raw: int, limit_amount_raw: int,
        allow_partial_fill: bool = False,
    ) -> Instruction:
        if leg not in ("buy", "sell"):
            raise PumpInstructionBuildError("unsupported_venue_or_leg")
        if not isinstance(allow_partial_fill, bool) or (self.venue == "pumpswap" and allow_partial_fill):
            raise PumpInstructionBuildError("partial_fill_policy_unsupported")
        data = (DISCRIMINATORS[(self.venue, leg)]
                + _u64(amount_raw, "amount") + _u64(limit_amount_raw, "limit_amount"))
        if self.venue == "pump" and leg == "buy":
            data += bytes((1 if allow_partial_fill else 0,))
        return Instruction(self.program, data, list(self.metas))

    def build_unsigned_transaction(
        self, *, leg: str, amount_raw: int, limit_amount_raw: int,
        recent_blockhash: str, allow_partial_fill: bool = False,
    ) -> str:
        ix = self.build_instruction(
            leg=leg, amount_raw=amount_raw, limit_amount_raw=limit_amount_raw,
            allow_partial_fill=allow_partial_fill,
        )
        try:
            blockhash = Hash.from_string(recent_blockhash)
            message = Message.new_with_blockhash([ix], self.payer, blockhash)
            tx = VersionedTransaction.populate(message, [Signature.default()])
            return base64.b64encode(bytes(tx)).decode("ascii")
        except PumpInstructionBuildError:
            raise
        except Exception:
            raise PumpInstructionBuildError("unsigned_transaction_compile_failed") from None


def get_swap_template(*, venue: str, accounts: Mapping[str, str]) -> SwapInstructionTemplate:
    """Return the cached template for (venue, account map), validating on miss.

    Callers on the hot path can pre-warm this when a mint/account map first
    becomes a candidate, so the entry/exit build itself is only data packing
    plus message compilation.
    """
    if venue not in ("pump", "pumpswap"):
        raise PumpInstructionBuildError("unsupported_venue_or_leg")
    names = PUMP_ACCOUNTS if venue == "pump" else PUMPSWAP_ACCOUNTS
    if set(accounts) != set(names):
        raise PumpInstructionBuildError("account_map_must_match_pinned_idl_exactly")
    values = tuple(accounts[name] for name in names)
    key = None
    if all(isinstance(value, str) for value in values):
        key = (venue, values)
        with _cache_lock:
            cached = _template_cache.get(key)
            if cached is not None:
                _template_cache.move_to_end(key)
                return cached
    keys, program = _validate_accounts(venue, accounts)
    template = SwapInstructionTemplate(
        venue=venue,
        program=program,
        payer=keys[8 if venue == "pump" else 1],
        metas=tuple(
            AccountMeta(key_, index == (8 if venue == "pump" else 1),
                        (venue, index) in WRITABLE)
            for index, key_ in enumerate(keys)
        ),
    )
    if key is not None:
        with _cache_lock:
            _template_cache[key] = template
            _template_cache.move_to_end(key)
            while len(_template_cache) > TEMPLATE_CACHE_MAX_ENTRIES:
                _template_cache.popitem(last=False)
    return template


def build_swap_instruction(
    *, venue: str, leg: str, accounts: Mapping[str, str],
    amount_raw: int, limit_amount_raw: int, allow_partial_fill: bool = False,
) -> Instruction:
    """Build one unsigned exact-amount Pump buy_v3/sell_v3 or PumpSwap buy_v2/sell_v2."""
    if venue not in ("pump", "pumpswap") or leg not in ("buy", "sell"):
        raise PumpInstructionBuildError("unsupported_venue_or_leg")
    if not isinstance(allow_partial_fill, bool) or (venue == "pumpswap" and allow_partial_fill):
        raise PumpInstructionBuildError("partial_fill_policy_unsupported")
    # Validate amounts before the account map, as the uncached path did.
    _u64(amount_raw, "amount")
    _u64(limit_amount_raw, "limit_amount")
    return get_swap_template(venue=venue, accounts=accounts).build_instruction(
        leg=leg, amount_raw=amount_raw, limit_amount_raw=limit_amount_raw,
        allow_partial_fill=allow_partial_fill,
    )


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
