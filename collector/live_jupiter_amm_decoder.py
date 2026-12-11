"""Fail-closed semantic decoder for Jupiter CPI hops backed by pinned Pump IDLs.

Only Pump bonding-curve and PumpSwap instructions are decoded here. Other AMMs
remain unsupported until their exact upstream IDL/account layouts are pinned.
This module validates instruction identity and account roles; it does not claim
that simulation deltas or a stateful BUY->SELL round trip are complete.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from solders.pubkey import Pubkey

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
FEE_PROGRAM_ID = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojZV"
SUPPORTED_SWAP_NAMES = {
    "buy", "buy_v2", "buy_exact_quote_in_v2", "sell", "sell_v2",
}
IDL_SOURCE_COMMIT = "e244b35ba70864c029411e81ed1bbd4dee4d2926"


class AmmInstructionDecodeError(ValueError):
    """Raised when a Jupiter CPI cannot be proven to match a supported AMM IDL."""


def _load_idl_registry(directory: Path | None = None) -> dict[tuple[str, bytes], dict[str, Any]]:
    root = directory or Path(__file__).with_name("idl")
    registry: dict[tuple[str, bytes], dict[str, Any]] = {}
    for filename in ("pump.instructions.json", "pump_amm.instructions.json"):
        document = json.loads((root / filename).read_text(encoding="utf-8"))
        source = document.get("source") or {}
        if source.get("commit") != IDL_SOURCE_COMMIT:
            raise AmmInstructionDecodeError("amm_idl_source_commit_mismatch")
        program_id = document.get("address")
        if program_id not in {PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_idl_program_id_unrecognized")
        for instruction in document.get("instructions", []):
            discriminator = instruction.get("discriminator")
            if not isinstance(discriminator, list) or len(discriminator) != 8:
                raise AmmInstructionDecodeError("amm_idl_discriminator_invalid")
            key = (program_id, bytes(discriminator))
            if key in registry:
                raise AmmInstructionDecodeError("amm_idl_discriminator_duplicate")
            registry[key] = {
                "program_id": program_id,
                "name": instruction["name"],
                "accounts": instruction["accounts"],
                "args": instruction.get("args", []),
            }
    return registry


_IDL_REGISTRY = _load_idl_registry()



def _validate_instruction_arguments(raw: bytes, args: list[dict[str, Any]]) -> None:
    offset = 8
    for argument in args:
        kind = argument.get("type")
        if kind == "u64":
            if offset + 8 > len(raw):
                raise AmmInstructionDecodeError("amm_cpi_instruction_args_truncated")
            offset += 8
        elif kind == "u16":
            if offset + 2 > len(raw):
                raise AmmInstructionDecodeError("amm_cpi_instruction_args_truncated")
            offset += 2
        elif kind == "pubkey":
            if offset + 32 > len(raw):
                raise AmmInstructionDecodeError("amm_cpi_instruction_args_truncated")
            offset += 32
        elif kind == "bool":
            if offset >= len(raw) or raw[offset] not in (0, 1):
                raise AmmInstructionDecodeError("amm_cpi_instruction_bool_invalid")
            offset += 1
        elif kind == "string":
            if offset + 4 > len(raw):
                raise AmmInstructionDecodeError("amm_cpi_instruction_string_truncated")
            size = int.from_bytes(raw[offset:offset + 4], "little")
            offset += 4
            if offset + size > len(raw):
                raise AmmInstructionDecodeError("amm_cpi_instruction_string_truncated")
            try:
                raw[offset:offset + size].decode("utf-8")
            except UnicodeDecodeError:
                raise AmmInstructionDecodeError("amm_cpi_instruction_string_invalid") from None
            offset += size
        elif isinstance(kind, dict) and isinstance(kind.get("defined"), dict):
            defined = kind["defined"].get("name")
            if defined == "OptionBool":
                if offset >= len(raw) or raw[offset] not in (0, 1):
                    raise AmmInstructionDecodeError("amm_cpi_instruction_option_bool_invalid")
                tag = raw[offset]
                offset += 1
                if tag == 1:
                    if offset >= len(raw) or raw[offset] not in (0, 1):
                        raise AmmInstructionDecodeError("amm_cpi_instruction_option_bool_invalid")
                    offset += 1
            elif defined == "OptionU64":
                if offset >= len(raw) or raw[offset] not in (0, 1):
                    raise AmmInstructionDecodeError("amm_cpi_instruction_option_u64_invalid")
                tag = raw[offset]
                offset += 1
                if tag == 1:
                    if offset + 8 > len(raw):
                        raise AmmInstructionDecodeError("amm_cpi_instruction_option_u64_truncated")
                    offset += 8
            else:
                raise AmmInstructionDecodeError("amm_cpi_instruction_arg_type_unsupported")
        else:
            raise AmmInstructionDecodeError("amm_cpi_instruction_arg_type_unsupported")
    if offset != len(raw):
        raise AmmInstructionDecodeError("amm_cpi_instruction_args_trailing_bytes")


def _snapshot_pair(
    snapshots: dict[str, dict[str, Any]], address: str, role: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    snapshot = snapshots.get(address)
    pre = snapshot.get("pre") if isinstance(snapshot, dict) else None
    post = snapshot.get("post") if isinstance(snapshot, dict) else None
    if not isinstance(pre, dict) or not isinstance(post, dict):
        raise AmmInstructionDecodeError("amm_" + role + "_snapshot_missing")
    return pre, post

def _token_account_identity(
    snapshots: dict[str, dict[str, Any]], address: str, *, expected_mint: str,
    expected_owner: str, role: str,
) -> None:
    snapshot = snapshots.get(address)
    pre = snapshot.get("pre") if isinstance(snapshot, dict) else None
    post = snapshot.get("post") if isinstance(snapshot, dict) else None
    if not isinstance(pre, dict) or not isinstance(post, dict):
        raise AmmInstructionDecodeError("amm_" + role + "_snapshot_missing")
    for state in (pre, post):
        if (state.get("owner") not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}
                or state.get("executable") is not False
                or state.get("token_mint") != expected_mint
                or state.get("token_owner") != expected_owner):
            raise AmmInstructionDecodeError("amm_" + role + "_token_identity_mismatch")



def _program_account_identity(
    snapshots: dict[str, dict[str, Any]], address: str, expected_owner: str, role: str,
) -> None:
    pre, post = _snapshot_pair(snapshots, address, role)
    for state in (pre, post):
        if state.get("owner") != expected_owner or state.get("executable") is not False:
            raise AmmInstructionDecodeError("amm_" + role + "_program_owner_mismatch")

def _mint_identity(
    snapshots: dict[str, dict[str, Any]], address: str, expected_program: str, role: str,
) -> None:
    snapshot = snapshots.get(address)
    pre = snapshot.get("pre") if isinstance(snapshot, dict) else None
    post = snapshot.get("post") if isinstance(snapshot, dict) else None
    if not isinstance(pre, dict) or not isinstance(post, dict):
        raise AmmInstructionDecodeError("amm_" + role + "_snapshot_missing")
    for state in (pre, post):
        if state.get("owner") != expected_program or state.get("executable") is not False:
            raise AmmInstructionDecodeError("amm_" + role + "_token_program_mismatch")



def _associated_token_address(owner: str, mint: str, token_program: str) -> str:
    try:
        address, _bump = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(token_program)),
             bytes(Pubkey.from_string(mint))],
            Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID),
        )
        return str(address)
    except Exception:
        raise AmmInstructionDecodeError("amm_ata_derivation_input_invalid") from None


def _require_ata(actual: str, *, owner: str, mint: str, token_program: str, role: str) -> None:
    expected = _associated_token_address(owner, mint, token_program)
    if actual != expected:
        raise AmmInstructionDecodeError("amm_" + role + "_ata_derivation_mismatch")



def _require_pda(actual: str, seeds: list[bytes], program_id: str, reason: str) -> None:
    try:
        expected, _bump = Pubkey.find_program_address(
            seeds, Pubkey.from_string(program_id),
        )
    except Exception:
        raise AmmInstructionDecodeError(reason + "_derivation_failed") from None
    if actual != str(expected):
        raise AmmInstructionDecodeError(reason + "_pda_mismatch")


def _require_pool_program_owner(
    snapshots: dict[str, dict[str, Any]], pool: str, program_id: str,
) -> None:
    pre, post = _snapshot_pair(snapshots, pool, "route_pool")
    for state in (pre, post):
        if state.get("owner") != program_id or state.get("executable") is not False:
            raise AmmInstructionDecodeError("amm_route_pool_owner_or_executable_mismatch")

def _require_event_authority(account_map: dict[str, str], program_id: str) -> None:
    actual = account_map.get("event_authority")
    try:
        expected, _bump = Pubkey.find_program_address(
            [b"__event_authority"], Pubkey.from_string(program_id),
        )
    except Exception:
        raise AmmInstructionDecodeError("amm_event_authority_derivation_failed") from None
    if actual != str(expected):
        raise AmmInstructionDecodeError("amm_event_authority_pda_mismatch")

def _validate_optional_quote_ata_roles(
    account_map: dict[str, str], *, quote_mint: str, quote_program: str,
    snapshots: dict[str, dict[str, Any]],
) -> None:
    pairs = (
        ("protocol_fee_recipient_token_account", "protocol_fee_recipient", "protocol_fee_recipient"),
        ("coin_creator_vault_ata", "coin_creator_vault_authority", "coin_creator_vault"),
        ("associated_quote_fee_recipient", "fee_recipient", "quote_fee_recipient"),
        ("associated_quote_buyback_fee_recipient", "buyback_fee_recipient", "quote_buyback_fee_recipient"),
        ("associated_creator_vault", "creator_vault", "associated_creator_vault"),
    )
    for token_account_field, authority_field, role in pairs:
        token_account = account_map.get(token_account_field)
        authority = account_map.get(authority_field)
        if token_account is None:
            continue
        if not authority:
            raise AmmInstructionDecodeError("amm_" + role + "_account_pair_incomplete")
        _token_account_identity(
            snapshots, token_account, expected_mint=quote_mint,
            expected_owner=authority, role=role,
        )
        _require_ata(
            token_account, owner=authority, mint=quote_mint,
            token_program=quote_program, role=role,
        )


def _decode_one(
    instruction: dict[str, Any], *, hop: dict[str, str], taker: str,
    snapshots: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    program_id = instruction.get("program_id")
    pool = hop["amm_key"]
    if program_id not in {PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID}:
        if pool in instruction.get("account_addresses", []):
            raise AmmInstructionDecodeError("amm_program_has_no_pinned_semantic_decoder")
        return None
    raw_hex, accounts = instruction.get("data_hex"), instruction.get("account_addresses")
    if (not isinstance(raw_hex, str) or not isinstance(accounts, list)
            or any(not isinstance(item, str) for item in accounts)):
        raise AmmInstructionDecodeError("amm_cpi_raw_instruction_evidence_missing")
    try:
        raw = bytes.fromhex(raw_hex)
    except ValueError:
        raise AmmInstructionDecodeError("amm_cpi_instruction_data_invalid") from None
    if len(raw) < 8:
        raise AmmInstructionDecodeError("amm_cpi_instruction_data_truncated")
    definition = _IDL_REGISTRY.get((program_id, raw[:8]))
    if definition is None:
        if pool in accounts:
            raise AmmInstructionDecodeError("amm_cpi_discriminator_not_in_pinned_idl")
        return None
    name, account_names = definition["name"], definition["accounts"]
    if name not in SUPPORTED_SWAP_NAMES:
        if pool in accounts:
            raise AmmInstructionDecodeError("amm_cpi_instruction_is_not_supported_swap")
        return None
    _validate_instruction_arguments(raw, definition.get("args", []))
    if len(accounts) != len(account_names):
        raise AmmInstructionDecodeError("amm_cpi_account_count_does_not_match_idl")
    account_map = dict(zip(account_names, accounts))
    pool_role = "pool" if program_id == PUMPSWAP_PROGRAM_ID else "bonding_curve"
    if account_map.get(pool_role) != pool:
        raise AmmInstructionDecodeError("amm_cpi_route_pool_role_mismatch")
    if account_map.get("user") != taker:
        raise AmmInstructionDecodeError("amm_cpi_user_does_not_match_taker")
    if account_map.get("program") != program_id:
        raise AmmInstructionDecodeError("amm_cpi_program_account_mismatch")
    if account_map.get("system_program") not in (None, SYSTEM_PROGRAM_ID):
        raise AmmInstructionDecodeError("amm_cpi_system_program_mismatch")
    if account_map.get("associated_token_program") not in (None, ASSOCIATED_TOKEN_PROGRAM_ID):
        raise AmmInstructionDecodeError("amm_cpi_associated_token_program_mismatch")
    if account_map.get("fee_program") not in (None, FEE_PROGRAM_ID):
        raise AmmInstructionDecodeError("amm_cpi_fee_program_mismatch")
    _require_event_authority(account_map, program_id)
    _require_pool_program_owner(snapshots, pool, program_id)

    base_mint = account_map.get("base_mint") or account_map.get("mint")
    quote_mint = account_map.get("quote_mint") or "So11111111111111111111111111111111111111112"
    if ({base_mint, quote_mint} != {hop["input_mint"], hop["output_mint"]}
            or base_mint == quote_mint):
        raise AmmInstructionDecodeError("amm_cpi_route_hop_mint_pair_mismatch")

    if program_id == PUMPSWAP_PROGRAM_ID:
        _require_pda(
            account_map.get("global_config", ""), [b"global_config"],
            program_id, "amm_global_config",
        )
        _require_pda(
            account_map.get("fee_config", ""),
            [b"fee_config", bytes(Pubkey.from_string(program_id))],
            FEE_PROGRAM_ID, "amm_fee_config",
        )
        _program_account_identity(
            snapshots, account_map["global_config"], program_id, "global_config",
        )
        _program_account_identity(
            snapshots, account_map["fee_config"], FEE_PROGRAM_ID, "fee_config",
        )
        base_program, quote_program = (
            account_map.get("base_token_program"), account_map.get("quote_token_program"),
        )
        if base_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_cpi_base_token_program_unsupported")
        if quote_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_cpi_quote_token_program_unsupported")
        _mint_identity(snapshots, base_mint, base_program, "base_mint")
        _mint_identity(snapshots, quote_mint, quote_program, "quote_mint")
        roles = (
            ("pool_base_token_account", base_mint, pool, "pool_base_vault"),
            ("pool_quote_token_account", quote_mint, pool, "pool_quote_vault"),
            ("user_base_token_account", base_mint, taker, "user_base_account"),
            ("user_quote_token_account", quote_mint, taker, "user_quote_account"),
        )
        for field, expected_mint, expected_owner, role in roles:
            address = account_map.get(field)
            if not address:
                raise AmmInstructionDecodeError("amm_cpi_required_account_missing")
            _token_account_identity(
                snapshots, address, expected_mint=expected_mint,
                expected_owner=expected_owner, role=role,
            )
            expected_program = base_program if expected_mint == base_mint else quote_program
            _require_ata(
                address, owner=expected_owner, mint=expected_mint,
                token_program=expected_program, role=role,
            )
        _validate_optional_quote_ata_roles(
            account_map, quote_mint=quote_mint, quote_program=quote_program,
            snapshots=snapshots,
        )
        return {
            "program_id": program_id, "instruction_name": name,
            "instruction_discriminator_hex": raw[:8].hex(), "pool": pool,
            "pool_role": pool_role, "user": taker, "base_mint": base_mint,
            "quote_mint": quote_mint, "base_token_program": base_program,
            "quote_token_program": quote_program,
            "pool_base_vault": account_map["pool_base_token_account"],
            "pool_quote_vault": account_map["pool_quote_token_account"],
            "user_base_token_account": account_map["user_base_token_account"],
            "user_quote_token_account": account_map["user_quote_token_account"],
            "account_layout": "pumpswap_pinned_idl@" + IDL_SOURCE_COMMIT,
        }

    _require_pda(account_map.get("global", ""), [b"global"], program_id, "amm_global")
    _require_pda(
        account_map.get("fee_config", ""),
        [b"fee_config", bytes(Pubkey.from_string(program_id))],
        FEE_PROGRAM_ID, "amm_fee_config",
    )
    _program_account_identity(snapshots, account_map["global"], program_id, "global")
    _program_account_identity(snapshots, account_map["fee_config"], FEE_PROGRAM_ID, "fee_config")
    _require_pda(
        pool, [b"bonding-curve", bytes(Pubkey.from_string(base_mint))],
        program_id, "amm_bonding_curve",
    )
    token_program = account_map.get("token_program") or account_map.get("base_token_program")
    if token_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise AmmInstructionDecodeError("amm_cpi_token_program_unsupported")
    _mint_identity(snapshots, base_mint, token_program, "base_mint")
    user_token = account_map.get("associated_base_user") or account_map.get("associated_user")
    curve_token = (
        account_map.get("associated_base_bonding_curve")
        or account_map.get("associated_bonding_curve")
    )
    if not user_token or not curve_token:
        raise AmmInstructionDecodeError("amm_cpi_required_account_missing")
    _token_account_identity(
        snapshots, user_token, expected_mint=base_mint, expected_owner=taker,
        role="user_base_account",
    )
    _token_account_identity(
        snapshots, curve_token, expected_mint=base_mint, expected_owner=pool,
        role="curve_base_vault",
    )
    _require_ata(
        user_token, owner=taker, mint=base_mint, token_program=token_program,
        role="user_base_account",
    )
    _require_ata(
        curve_token, owner=pool, mint=base_mint, token_program=token_program,
        role="curve_base_vault",
    )
    if account_map.get("quote_mint"):
        quote_program = account_map.get("quote_token_program")
        quote_user = account_map.get("associated_quote_user")
        quote_curve = account_map.get("associated_quote_bonding_curve")
        if quote_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_cpi_quote_token_program_unsupported")
        if not quote_user or not quote_curve:
            raise AmmInstructionDecodeError("amm_cpi_quote_account_missing")
        _mint_identity(snapshots, quote_mint, quote_program, "quote_mint")
        _token_account_identity(
            snapshots, quote_user, expected_mint=quote_mint, expected_owner=taker,
            role="user_quote_account",
        )
        _token_account_identity(
            snapshots, quote_curve, expected_mint=quote_mint, expected_owner=pool,
            role="curve_quote_vault",
        )
        _require_ata(
            quote_user, owner=taker, mint=quote_mint, token_program=quote_program,
            role="user_quote_account",
        )
        _require_ata(
            quote_curve, owner=pool, mint=quote_mint, token_program=quote_program,
            role="curve_quote_vault",
        )
        _validate_optional_quote_ata_roles(
            account_map, quote_mint=quote_mint, quote_program=quote_program,
            snapshots=snapshots,
        )
    return {
        "program_id": program_id, "instruction_name": name,
        "instruction_discriminator_hex": raw[:8].hex(), "pool": pool,
        "pool_role": pool_role, "user": taker, "base_mint": base_mint,
        "quote_mint": quote_mint, "base_token_program": token_program,
        "curve_token_account": curve_token, "user_token_account": user_token,
        "account_layout": "pump_pinned_idl@" + IDL_SOURCE_COMMIT,
    }


def validate_jupiter_amm_cpi_semantics(
    *, inner_instruction_evidence: list[dict[str, Any]], route_hops: list[dict[str, str]],
    taker: str, account_snapshots: dict[str, Any],
) -> list[dict[str, Any]]:
    """Decode each Jupiter route hop and validate its exact IDL account roles."""
    if not isinstance(route_hops, list) or not route_hops:
        raise AmmInstructionDecodeError("amm_route_hop_evidence_missing")
    pools = [hop.get("amm_key") for hop in route_hops if isinstance(hop, dict)]
    if (len(pools) != len(route_hops) or any(not isinstance(pool, str) for pool in pools)
            or len(set(pools)) != len(pools)):
        raise AmmInstructionDecodeError("amm_route_pool_invalid_or_duplicate")
    for hop in route_hops:
        if any(not isinstance(hop.get(key), str) or not hop[key] for key in
               ("amm_key", "input_mint", "output_mint")):
            raise AmmInstructionDecodeError("amm_route_hop_identity_missing")
        if hop["input_mint"] == hop["output_mint"]:
            raise AmmInstructionDecodeError("amm_route_hop_mint_pair_invalid")
    if not isinstance(inner_instruction_evidence, list) or not inner_instruction_evidence:
        raise AmmInstructionDecodeError("amm_cpi_evidence_missing")
    if not isinstance(account_snapshots, dict) or not isinstance(account_snapshots.get("accounts"), list):
        raise AmmInstructionDecodeError("amm_account_snapshots_missing")
    snapshots = {}
    for item in account_snapshots["accounts"]:
        if not isinstance(item, dict) or not isinstance(item.get("address"), str):
            raise AmmInstructionDecodeError("amm_account_snapshot_invalid")
        if item["address"] in snapshots:
            raise AmmInstructionDecodeError("amm_account_snapshot_duplicate")
        snapshots[item["address"]] = item
    decoded = []
    for instruction in inner_instruction_evidence:
        if (not isinstance(instruction, dict)
                or not isinstance(instruction.get("program_id"), str)
                or not isinstance(instruction.get("account_addresses"), list)
                or any(not isinstance(address, str) for address in instruction["account_addresses"])):
            raise AmmInstructionDecodeError("amm_cpi_evidence_invalid")
    for hop in route_hops:
        matches = []
        for instruction in inner_instruction_evidence:
            if hop["amm_key"] not in instruction["account_addresses"]:
                continue
            result = _decode_one(instruction, hop=hop, taker=taker, snapshots=snapshots)
            if result is not None:
                matches.append(result)
        if len(matches) != 1:
            raise AmmInstructionDecodeError("amm_route_hop_requires_exactly_one_semantic_cpi_match")
        decoded.append(matches[0])
    return decoded
