"""Token-2022 mint-extension controls parsed from getAccountInfo bytes.

Classic SPL mints cannot carry these extensions, so a base-sized Token-program
account is positive evidence of absence. A truncated or inconsistent buffer
stays unknown. Nothing here invents a safe default for data that did not parse.
"""
from __future__ import annotations

import base64

TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
MINT_BASE_SIZE = 82
# Token-2022 pads every extensible account to the token-account length
# (165) before the account-type byte, so mint TLV entries start at 166,
# not right after the 82-byte base mint. Reading at 83 made every real
# Pump mint (400+ bytes) "unparsed" and its controls permanently unknown
# (2026-12-17 hot set).
ACCOUNT_BASE_LENGTH = 165
MINT_ACCOUNT_TYPE = 1

# spl-token-2022 ExtensionType discriminants.
EXTENSION_TRANSFER_FEE_CONFIG = 1
EXTENSION_DEFAULT_ACCOUNT_STATE = 6
EXTENSION_NON_TRANSFERABLE = 9
EXTENSION_PERMANENT_DELEGATE = 12
EXTENSION_TRANSFER_HOOK = 14

TRANSFER_FEE_CONFIG_LEN = 108
ACCOUNT_STATE_FROZEN = 2
MAX_TRANSFER_FEE_BPS = 10_000


def _unknown() -> dict:
    return {
        "permanent_delegate": None,
        "transfer_hook_present": None,
        "default_frozen": None,
        "non_transferable": None,
        "transfer_fee_bps": None,
        "extensions_parse_status": "unparsed",
    }


def _absent(status: str) -> dict:
    return {
        "permanent_delegate": False,
        "transfer_hook_present": False,
        "default_frozen": False,
        "non_transferable": False,
        "transfer_fee_bps": 0,
        "extensions_parse_status": status,
    }


def _walk_tlv(raw: bytes, offset: int) -> tuple[dict[int, bytes], bool]:
    found: dict[int, bytes] = {}
    while offset < len(raw):
        if offset + 4 > len(raw):
            if raw[offset:] == bytes(len(raw) - offset):
                return found, True
            return {}, False
        extension_type = int.from_bytes(raw[offset:offset + 2], "little")
        length = int.from_bytes(raw[offset + 2:offset + 4], "little")
        offset += 4
        if extension_type == 0:
            return found, True
        if length < 0 or offset + length > len(raw) or extension_type in found:
            return {}, False
        found[extension_type] = raw[offset:offset + length]
        offset += length
    return found, True


def _fee_bps(config: bytes) -> int | None:
    """Return the basis points in force, or None when the epoch makes them ambiguous."""
    if len(config) < TRANSFER_FEE_CONFIG_LEN:
        return None
    older = config[72:90]
    newer = config[90:108]
    older_bps = int.from_bytes(older[16:18], "little")
    newer_epoch = int.from_bytes(newer[0:8], "little")
    newer_bps = int.from_bytes(newer[16:18], "little")
    if older_bps > MAX_TRANSFER_FEE_BPS or newer_bps > MAX_TRANSFER_FEE_BPS:
        return None
    if newer_epoch == 0 or older_bps == newer_bps:
        return newer_bps
    return None


def _interpret(extensions: dict[int, bytes]) -> dict:
    result = _absent("parsed")
    permanent = extensions.get(EXTENSION_PERMANENT_DELEGATE)
    if permanent is not None:
        if len(permanent) != 32:
            return _unknown()
        result["permanent_delegate"] = permanent != bytes(32)
    hook = extensions.get(EXTENSION_TRANSFER_HOOK)
    if hook is not None:
        if len(hook) < 64:
            return _unknown()
        result["transfer_hook_present"] = hook[32:64] != bytes(32)
    default_state = extensions.get(EXTENSION_DEFAULT_ACCOUNT_STATE)
    if default_state is not None:
        if len(default_state) < 1 or default_state[0] not in (0, 1, ACCOUNT_STATE_FROZEN):
            return _unknown()
        result["default_frozen"] = default_state[0] == ACCOUNT_STATE_FROZEN
    if EXTENSION_NON_TRANSFERABLE in extensions:
        if len(extensions[EXTENSION_NON_TRANSFERABLE]) != 0:
            return _unknown()
        result["non_transferable"] = True
    fee = extensions.get(EXTENSION_TRANSFER_FEE_CONFIG)
    if fee is not None:
        parsed_fee = _fee_bps(fee)
        if parsed_fee is None and len(fee) < TRANSFER_FEE_CONFIG_LEN:
            return _unknown()
        result["transfer_fee_bps"] = parsed_fee
    return result


def parse_mint_extensions(owner_program: str, raw: bytes) -> dict:
    """Parse permanent delegate, transfer hook, freeze default, non-transferable and fee."""
    if not isinstance(raw, (bytes, bytearray)):
        return _unknown()
    raw = bytes(raw)
    if owner_program == TOKEN_PROGRAM:
        if len(raw) == MINT_BASE_SIZE:
            return _absent("spl_no_extensions")
        return _unknown()
    if owner_program != TOKEN_2022_PROGRAM or len(raw) < MINT_BASE_SIZE:
        return _unknown()
    if len(raw) == MINT_BASE_SIZE:
        return _absent("token2022_no_extensions")
    if len(raw) <= ACCOUNT_BASE_LENGTH:
        return _unknown()
    if raw[MINT_BASE_SIZE:ACCOUNT_BASE_LENGTH] != bytes(
        ACCOUNT_BASE_LENGTH - MINT_BASE_SIZE
    ):
        return _unknown()
    if raw[ACCOUNT_BASE_LENGTH] != MINT_ACCOUNT_TYPE:
        return _unknown()
    extensions, ok = _walk_tlv(raw, ACCOUNT_BASE_LENGTH + 1)
    if not ok:
        return _unknown()
    return _interpret(extensions)


def parse_mint_extensions_from_rpc(body: dict) -> dict:
    """Parse a getAccountInfo JSON-RPC body. Transport or shape errors stay unknown."""
    try:
        value = body["result"]["value"]
        encoded = value["data"]
        if not isinstance(encoded, list) or len(encoded) < 2 or encoded[1] != "base64":
            return _unknown()
        raw = base64.b64decode(encoded[0], validate=True)
        owner = value.get("owner")
        if not isinstance(owner, str):
            return _unknown()
    except (KeyError, TypeError, ValueError):
        return _unknown()
    return parse_mint_extensions(owner, raw)
