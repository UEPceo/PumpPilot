"""Conservative instruction decoder pinned to checked-in official Pump IDL snapshots."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

DECODER_VERSION = "pump-public-docs@e244b35ba70864c029411e81ed1bbd4dee4d2926"
SUPPORTED_RELATIONS = {
    "create": "created",
    "buy": "bought",
    "buy_v2": "bought",
    "buy_exact_quote_in_v2": "bought",
    "sell": "sold",
    "sell_v2": "sold",
}


def b58decode(value: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    indexes = {char: index for index, char in enumerate(alphabet)}
    number = 0
    for char in value:
        if char not in indexes:
            raise ValueError("invalid base58 character")
        number = number * 58 + indexes[char]
    raw = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\\x00" * (len(value) - len(value.lstrip("1"))) + raw


def load_registry(directory: Path | None = None) -> dict[str, dict[str, Any]]:
    root = directory or Path(__file__).with_name("idl")
    registry: dict[str, dict[str, Any]] = {}
    for filename in ("pump.instructions.json", "pump_amm.instructions.json"):
        document = json.loads((root / filename).read_text(encoding="utf-8"))
        program_id = document["address"]
        for instruction in document["instructions"]:
            key = bytes(instruction["discriminator"])
            registry[f"{program_id}:{key.hex()}"] = {
                "program_id": program_id,
                "name": instruction["name"],
                "accounts": instruction["accounts"],
            }
    return registry


def _account_keys(transaction: dict[str, Any]) -> list[str]:
    result = transaction.get("result") or transaction
    tx = result.get("transaction") or {}
    message = tx.get("message") or {}
    keys = []
    for item in message.get("accountKeys") or []:
        keys.append(item if isinstance(item, str) else item.get("pubkey", ""))
    meta = result.get("meta") or {}
    loaded = meta.get("loadedAddresses") or {}
    keys.extend(loaded.get("writable") or [])
    keys.extend(loaded.get("readonly") or [])
    return keys


def _instructions(transaction: dict[str, Any]):
    result = transaction.get("result") or transaction
    tx = result.get("transaction") or {}
    message = tx.get("message") or {}
    meta = result.get("meta") or {}
    ordinal = 0
    for instruction in message.get("instructions") or []:
        yield ordinal, instruction
        ordinal += 1
    for group in meta.get("innerInstructions") or []:
        for instruction in group.get("instructions") or []:
            yield ordinal, instruction
            ordinal += 1


def decode_transaction(transaction: dict[str, Any], registry: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Return only supported Pump create/buy/sell instructions with IDL-named accounts.

    Unknown discriminators, parsed instructions without raw data, and incomplete account
    lists are intentionally ignored. Their original transaction remains in raw storage.
    """
    result = transaction.get("result") or transaction
    meta = result.get("meta") or {}
    if meta.get("err") is not None:
        return []
    keys = _account_keys(transaction)
    events = []
    for event_index, instruction in _instructions(transaction):
        program_id = instruction.get("programId")
        if not program_id:
            program_index = instruction.get("programIdIndex")
            if not isinstance(program_index, int) or program_index >= len(keys):
                continue
            program_id = keys[program_index]
        data = instruction.get("data")
        if not isinstance(data, str):
            continue
        try:
            raw = b58decode(data)
        except ValueError:
            continue
        if len(raw) < 8:
            continue
        definition = registry.get(f"{program_id}:{raw[:8].hex()}")
        if not definition:
            continue
        name = definition["name"]
        relation = SUPPORTED_RELATIONS.get(name)
        if relation is None:
            continue
        account_indexes = instruction.get("accounts") or []
        account_names = definition["accounts"]
        if len(account_indexes) < len(account_names):
            continue
        account_map = {}
        for account_name, account_index in zip(account_names, account_indexes):
            if isinstance(account_index, int) and 0 <= account_index < len(keys):
                account_map[account_name] = keys[account_index]
            elif isinstance(account_index, str):
                account_map[account_name] = account_index
        actor_key = "user"
        mint_key = "mint" if name == "create" else ("mint" if "mint" in account_map else "base_mint")
        actor = account_map.get(actor_key)
        mint = account_map.get(mint_key)
        if not actor or not mint:
            continue
        events.append({
            "event_index": event_index,
            "program_id": program_id,
            "instruction_name": name,
            "relation": relation,
            "actor_wallet": actor,
            "mint": mint,
            "account_map": account_map,
            "decoder_version": DECODER_VERSION,
        })
    return events
