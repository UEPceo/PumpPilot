"""Conservative decoder for direct SOL and SPL Token/Token-2022 transfers.

Only compiled transfer instructions with exact account indices and amounts are
accepted. This is transfer provenance evidence, never beneficial-ownership proof.
"""
from __future__ import annotations

from typing import Any

SYSTEM_PROGRAM = "11111111111111111111111111111111"
TOKEN_PROGRAMS = {
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
}
NATIVE_SOL = "native:SOL"


def _b58decode(value: str) -> bytes | None:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    if not isinstance(value, str) or not value:
        return None
    number = 0
    for char in value:
        digit = alphabet.find(char)
        if digit < 0:
            return None
        number = number * 58 + digit
    body = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\x00" * (len(value) - len(value.lstrip("1"))) + body


def _account_keys(transaction: dict[str, Any]) -> list[str]:
    message = ((transaction.get("transaction") or {}).get("message") or {})
    meta = transaction.get("meta") or {}
    keys = message.get("accountKeys") or []
    resolved = [item.get("pubkey") if isinstance(item, dict) else item for item in keys]
    # Compiled v0 instruction indices address static keys followed by loaded writable
    # and readonly keys. json encoding exposes the latter under meta.loadedAddresses.
    loaded = meta.get("loadedAddresses") or {}
    for address in (loaded.get("writable") or []) + (loaded.get("readonly") or []):
        if isinstance(address, str):
            resolved.append(address)
    return resolved


def _token_accounts(transaction: dict[str, Any]) -> dict[int, tuple[str, str, int]]:
    meta = transaction.get("meta") or {}
    result: dict[int, tuple[str, str, int]] = {}
    for field in ("preTokenBalances", "postTokenBalances"):
        for row in meta.get(field) or []:
            try:
                index = int(row["accountIndex"])
                owner = row.get("owner")
                mint = row["mint"]
                decimals = int((row.get("uiTokenAmount") or {})["decimals"])
                if owner and mint and 0 <= decimals <= 18:
                    previous = result.get(index)
                    if previous is not None and previous != (owner, mint, decimals):
                        result.pop(index, None)
                    else:
                        result[index] = (owner, mint, decimals)
            except (KeyError, TypeError, ValueError):
                continue
    return result


def decode_direct_transfers(transaction: dict[str, Any]) -> list[dict[str, Any]]:
    """Decode System transfer and SPL transfer/transferChecked instructions."""
    keys = _account_keys(transaction)
    if not keys:
        return []
    token_accounts = _token_accounts(transaction)
    message = ((transaction.get("transaction") or {}).get("message") or {})
    meta = transaction.get("meta") or {}
    instructions: list[tuple[int, dict[str, Any]]] = []
    for outer_index, instruction in enumerate(message.get("instructions") or []):
        instructions.append((outer_index * 10000, instruction))
    for group in meta.get("innerInstructions") or []:
        try:
            outer_index = int(group["index"])
        except (KeyError, TypeError, ValueError):
            continue
        for inner_index, instruction in enumerate(group.get("instructions") or [], start=1):
            instructions.append((outer_index * 10000 + inner_index, instruction))

    decoded: list[dict[str, Any]] = []
    for event_index, instruction in instructions:
        try:
            program_index = int(instruction["programIdIndex"])
            program_id = keys[program_index]
            accounts = [int(value) for value in instruction.get("accounts") or []]
            data = _b58decode(instruction.get("data", ""))
            if data is None:
                continue
            if program_id == SYSTEM_PROGRAM:
                if len(data) != 12 or int.from_bytes(data[:4], "little") != 2 or len(accounts) < 2:
                    continue
                source, destination = keys[accounts[0]], keys[accounts[1]]
                amount = int.from_bytes(data[4:12], "little")
                if source == destination or amount <= 0:
                    continue
                decoded.append({
                    "event_index": event_index, "program_id": program_id,
                    "source_wallet": source, "destination_wallet": destination,
                    "asset_mint": NATIVE_SOL, "amount_raw": str(amount), "decimals": 9,
                    "transfer_kind": "system_sol", "evidence_status": "direct_transfer",
                })
            elif program_id in TOKEN_PROGRAMS:
                if not accounts:
                    continue
                tag = data[0]
                if tag == 3 and len(data) == 9 and len(accounts) >= 2:
                    amount = int.from_bytes(data[1:9], "little")
                    source_index, destination_index = accounts[0], accounts[1]
                elif tag == 12 and len(data) == 10 and len(accounts) >= 3:
                    amount = int.from_bytes(data[1:9], "little")
                    source_index, destination_index = accounts[0], accounts[2]
                else:
                    continue
                source_info = token_accounts.get(source_index)
                destination_info = token_accounts.get(destination_index)
                if not source_info or not destination_info or source_info[1] != destination_info[1]:
                    continue
                source, mint, decimals = source_info
                destination = destination_info[0]
                if source == destination or amount <= 0:
                    continue
                decoded.append({
                    "event_index": event_index, "program_id": program_id,
                    "source_wallet": source, "destination_wallet": destination,
                    "asset_mint": mint, "amount_raw": str(amount), "decimals": decimals,
                    "transfer_kind": "spl_token", "evidence_status": "direct_transfer",
                })
        except (KeyError, TypeError, ValueError, IndexError, OverflowError):
            continue
    return decoded
