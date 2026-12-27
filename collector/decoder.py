"""Conservative instruction decoder pinned to checked-in official Pump IDL snapshots."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

DECODER_VERSION = "pump-public-docs@e244b35ba70864c029411e81ed1bbd4dee4d2926+create_v2-pumpswap-side-v6-pump-exact-quote-in"
SUPPORTED_RELATIONS = {
    "create": "created",
    "create_v2": "created",
    "create_pool": "created",
    "buy": "bought",
    "buy_v2": "bought",
    "buy_exact_quote_in_v2": "bought",
    # Observed on-chain 2026-12-19 (hot mint: 146 sells vs 4 buys
    # decoded while buys_m5>1000): PumpSwap buy_exact_quote_in is
    # absent from the pinned IDL snapshot, so every such buy was
    # silently skipped and unique_buyers_5m stayed 0 with
    # dual_flow>0. Account prefix matches buy; trailing accounts
    # are unpinned and unused.
    "buy_exact_quote_in": "bought",
    "sell": "sold",
    "sell_v2": "sold",
}

# Known quote assets. PumpSwap's base/quote labels are pool-specific and may
# place wrapped SOL on either side; never assume base_mint is the traded token.
KNOWN_QUOTE_MINTS = {
    "So11111111111111111111111111111111111111112",  # wrapped/native SOL mint
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
}
QUOTE_MINT_DECIMALS = {
    "So11111111111111111111111111111111111111112": 9,
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": 6,
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB": 6,
}


def _exact_quote_in_argument(instruction_data: bytes, definition: dict[str, Any]) -> int | None:
    """Decode only Pump's exact quote-in argument; max-cost/min-output caps are not fills."""
    if definition.get("name") not in {"buy_exact_quote_in_v2", "buy_exact_quote_in"}:
        return None
    args = definition.get("args") or []
    # Batch 30: Pump curve buy_exact_quote_in_v2 is
    # spendable_quote_in/min_tokens_out/partial_fill(OptionBool),
    # while PumpSwap is spendable_quote_in/min_base_amount_out.
    # Requiring only the PumpSwap layout meant curve exact buys
    # never emitted instruction quote and blocked flow coverage.
    pumpswap_layout = (
        len(args) == 2
        and args[0].get("name") == "spendable_quote_in" and args[0].get("type") == "u64"
        and args[1].get("name") == "min_base_amount_out" and args[1].get("type") == "u64")
    pump_layout = (
        len(args) == 3
        and args[0].get("name") == "spendable_quote_in" and args[0].get("type") == "u64"
        and args[1].get("name") == "min_tokens_out" and args[1].get("type") == "u64"
        and args[2].get("name") == "partial_fill"
        and args[2].get("type") == {"defined": {"name": "OptionBool"}})
    if not (pumpswap_layout or pump_layout):
        return None
    if pumpswap_layout:
        if len(instruction_data) != 24:
            raise ValueError("invalid exact quote-in instruction length")
    else:
        # OptionBool: tag 0 = None (25 bytes total), tag 1 + bool
        # byte (26 bytes). Anything else is not the pinned layout.
        if len(instruction_data) == 25:
            valid = instruction_data[24] == 0
        elif len(instruction_data) == 26:
            valid = instruction_data[24] == 1 and instruction_data[25] in (0, 1)
        else:
            valid = False
        if not valid:
            raise ValueError("invalid exact quote-in instruction length")
    amount = int.from_bytes(instruction_data[8:16], "little")
    return amount if amount > 0 else None




def _resolve_trade_and_quote_mints(account_map: dict[str, str], instruction_name: str) -> tuple[str | None, str | None]:
    base_mint = account_map.get("base_mint")
    quote_mint = account_map.get("quote_mint")
    if not base_mint or not quote_mint or base_mint == quote_mint:
        return None, None
    base_is_quote = base_mint in KNOWN_QUOTE_MINTS
    quote_is_quote = quote_mint in KNOWN_QUOTE_MINTS
    if base_is_quote != quote_is_quote:
        return (quote_mint, base_mint) if base_is_quote else (base_mint, quote_mint)
    # Pump.fun launch mints conventionally carry the "pump" suffix. This is
    # only a fallback when neither side is a known quote asset; ambiguity fails closed.
    base_is_launch = base_mint.endswith("pump")
    quote_is_launch = quote_mint.endswith("pump")
    if base_is_launch != quote_is_launch:
        return (base_mint, quote_mint) if base_is_launch else (quote_mint, base_mint)
    return None, None


def b58decode(value: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    indexes = {char: index for index, char in enumerate(alphabet)}
    number = 0
    for char in value:
        if char not in indexes:
            raise ValueError("invalid base58 character")
        number = number * 58 + indexes[char]
    raw = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\x00" * (len(value) - len(value.lstrip("1"))) + raw


def b58encode(raw: bytes) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    zeros = len(raw) - len(raw.lstrip(b"\x00"))
    number = int.from_bytes(raw, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * zeros + encoded


def _read_borsh_string(data: bytes, offset: int) -> int:
    if offset + 4 > len(data):
        raise ValueError("truncated Borsh string length")
    length = int.from_bytes(data[offset:offset + 4], "little")
    end = offset + 4 + length
    if end > len(data):
        raise ValueError("truncated Borsh string")
    data[offset + 4:end].decode("utf-8")
    return end


def _create_pool_coin_creator_argument(instruction_data: bytes, definition: dict[str, Any]) -> str | None:
    """Decode PumpSwap create_pool coin_creator at its pinned IDL offset."""
    args = definition.get("args") or []
    expected = [
        ("index", "u16"),
        ("base_amount_in", "u64"),
        ("quote_amount_in", "u64"),
        ("coin_creator", "pubkey"),
        ("is_mayhem_mode", "bool"),
    ]
    if [(arg.get("name"), arg.get("type")) for arg in args[:5]] != expected:
        raise ValueError("unexpected create_pool argument layout")
    offset = 8 + 2 + 8 + 8
    creator = instruction_data[offset:offset + 32]
    if len(creator) != 32 or len(instruction_data) <= offset + 32:
        raise ValueError("truncated create_pool coin creator")
    if instruction_data[offset + 32] not in (0, 1):
        raise ValueError("invalid create_pool mayhem flag")
    return b58encode(creator) if any(creator) else None


def _create_creator_argument(instruction_data: bytes, definition: dict[str, Any]) -> str:
    """Read creator from legacy create or current create_v2 without decoding trade amounts."""
    args = definition.get("args") or []
    names = [arg.get("name") for arg in args]
    if names[:4] != ["name", "symbol", "uri", "creator"]:
        raise ValueError("unexpected create argument prefix")
    name = definition.get("name")
    if name == "create" and len(names) != 4:
        raise ValueError("unexpected legacy create argument layout")
    if name == "create_v2" and names[4:] != [
        "is_mayhem_mode", "is_cashback_enabled", "creator_fee_bps", "is_holder_reward",
    ]:
        raise ValueError("unexpected create_v2 argument layout")
    if name not in {"create", "create_v2"}:
        raise ValueError("unsupported create instruction")

    offset = 8
    for _ in ("name", "symbol", "uri"):
        offset = _read_borsh_string(instruction_data, offset)
    creator = instruction_data[offset:offset + 32]
    if len(creator) != 32:
        raise ValueError("truncated creator public key")
    offset += 32

    if name == "create":
        if offset != len(instruction_data):
            raise ValueError("unexpected trailing create instruction bytes")
        return b58encode(creator)

    # create_v2 has a required mayhem bool followed by EOF-tolerant wrapper
    # arguments: cashback bool, creator_fee_bps u64, holder-reward bool.
    # Accept only complete trailing fields; never infer absent values.
    if offset >= len(instruction_data):
        raise ValueError("missing create_v2 mayhem flag")
    if instruction_data[offset] not in (0, 1):
        raise ValueError("invalid create_v2 mayhem flag")
    offset += 1
    if offset < len(instruction_data):
        if instruction_data[offset] not in (0, 1):
            raise ValueError("invalid create_v2 cashback flag")
        offset += 1
    if offset < len(instruction_data):
        if len(instruction_data) - offset < 8:
            raise ValueError("truncated create_v2 creator fee")
        offset += 8
    if offset < len(instruction_data):
        if instruction_data[offset] not in (0, 1):
            raise ValueError("invalid create_v2 holder reward flag")
        offset += 1
    if offset != len(instruction_data):
        raise ValueError("unexpected trailing create_v2 instruction bytes")
    return b58encode(creator)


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
                "discriminator": list(key),
                "name": instruction["name"],
                "accounts": instruction["accounts"],
                "args": instruction.get("args", []),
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


def _instructions_with_context(transaction: dict[str, Any]):
    """Yield instructions with their outer/inner location and execution stack depth."""
    result = transaction.get("result") or transaction
    tx = result.get("transaction") or {}
    message = tx.get("message") or {}
    meta = result.get("meta") or {}
    inner_by_outer = {
        group.get("index"): group.get("instructions") or []
        for group in (meta.get("innerInstructions") or [])
        if isinstance(group.get("index"), int)
    }
    ordinal = 0
    for outer_index, instruction in enumerate(message.get("instructions") or []):
        stack_height = instruction.get("stackHeight")
        yield ordinal, instruction, outer_index, None, stack_height if isinstance(stack_height, int) and stack_height >= 0 else None
        ordinal += 1
        for inner_index, inner in enumerate(inner_by_outer.get(outer_index, [])):
            stack_height = inner.get("stackHeight")
            yield ordinal, inner, outer_index, inner_index, stack_height if isinstance(stack_height, int) and stack_height >= 0 else None
            ordinal += 1


def _instructions(transaction: dict[str, Any]):
    """Backward-compatible flattened instruction iterator in execution order."""
    for ordinal, instruction, _, _, _ in _instructions_with_context(transaction):
        yield ordinal, instruction


def decode_transaction(transaction: dict[str, Any], registry: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Return supported Pump instructions with exact instruction and invocation provenance.

    This decodes instruction identity and account roles only. Instruction arguments are not
    treated as executed swap amounts. Unknown layouts, failed transactions, parsed
    instructions without raw data, and incomplete account lists are intentionally ignored.
    """
    result = transaction.get("result") or transaction
    meta = result.get("meta") or {}
    if meta.get("err") is not None:
        return []
    keys = _account_keys(transaction)
    events = []
    for event_index, instruction, outer_index, inner_index, stack_height in _instructions_with_context(transaction):
        program_id = instruction.get("programId")
        if not program_id:
            program_index = instruction.get("programIdIndex")
            if not isinstance(program_index, int) or program_index < 0 or program_index >= len(keys):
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
        quote_mint = None
        if name in {"create", "create_v2"}:
            mint = account_map.get("mint")
        elif "mint" in account_map:
            mint = account_map.get("mint")
        elif "base_mint" in account_map and "quote_mint" in account_map:
            mint, quote_mint = _resolve_trade_and_quote_mints(account_map, name)
            if mint is None:
                continue
            # PumpSwap buy/sell instructions are expressed from the pool's BASE
            # side. The traded launch token can be either base_mint or quote_mint.
            # When the launch token is quote_mint, invert the wallet-facing
            # relation; otherwise buys were recorded as sells (and vice versa).
            if mint == account_map.get("quote_mint"):
                relation = {"bought": "sold", "sold": "bought"}.get(relation, relation)
        else:
            mint = account_map.get("base_mint")
        if quote_mint:
            account_map["resolved_quote_mint"] = quote_mint
        if name in {"create", "create_v2"}:
            try:
                actor = _create_creator_argument(raw, definition)
            except (ValueError, UnicodeDecodeError):
                continue
            account_map["creator_argument"] = actor
        elif name == "create_pool":
            actor = account_map.get("creator")
            try:
                coin_creator = _create_pool_coin_creator_argument(raw, definition)
            except (ValueError, UnicodeDecodeError):
                continue
            if coin_creator:
                account_map["coin_creator_argument"] = coin_creator
        else:
            actor = account_map.get("user")
        if not actor or not mint:
            continue
        try:
            exact_quote_amount = _exact_quote_in_argument(raw, definition)
        except ValueError:
            # A malformed exact quote-in argument skips only this
            # instruction, exactly like a malformed creator argument: one
            # bad instruction must not abort the whole transaction decode.
            continue
        # PumpSwap's exact quote-in amount is the pool quote-side input. It is
        # only the traded token's buy notional when the target mint is base_mint.
        # If the target token is quote_mint, this instruction is wallet-facing
        # sell flow and the argument is token input, not quote notional.
        exact_quote_is_quote_asset = not (
            program_id == "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
            and mint == account_map.get("quote_mint")
        )
        if not exact_quote_is_quote_asset:
            exact_quote_amount = None
        exact_quote_source = (
            f"pumpswap_idl_{name}"
            if exact_quote_amount is not None
            and program_id == "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
            else "pump_idl_buy_exact_quote_in_v2"
            if exact_quote_amount is not None else None
        )
        events.append({
            "event_index": event_index,
            "outer_instruction_index": outer_index,
            "inner_instruction_index": inner_index,
            "stack_height": stack_height,
            "instruction_data_hex": raw.hex(),
            "program_id": program_id,
            "instruction_name": name,
            "relation": relation,
            "actor_wallet": actor,
            "mint": mint,
            "quote_mint": quote_mint,
            "instruction_quote_amount_raw": (
                str(exact_quote_amount)
                if exact_quote_amount is not None and quote_mint in QUOTE_MINT_DECIMALS else None
            ),
            "instruction_quote_decimals": (
                QUOTE_MINT_DECIMALS.get(quote_mint)
                if exact_quote_amount is not None else None
            ),
            "instruction_quote_source": (
                exact_quote_source if exact_quote_amount is not None
                and quote_mint in QUOTE_MINT_DECIMALS else None
            ),
            "account_map": account_map,
            "decoder_version": DECODER_VERSION,
        })
    return events
