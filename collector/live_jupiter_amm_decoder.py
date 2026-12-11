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


def _decode_one(
    instruction: dict[str, Any], *, route_pools: set[str], mint: str, taker: str,
    snapshots: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    program_id = instruction.get("program_id")
    if program_id not in {PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID}:
        # Non-Pump AMMs are deliberately not guessed from labels or owner IDs.
        if route_pools.intersection(instruction.get("account_addresses", [])):
            raise AmmInstructionDecodeError("amm_program_has_no_pinned_semantic_decoder")
        return None

    raw_hex = instruction.get("data_hex")
    accounts = instruction.get("account_addresses")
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
        if route_pools.intersection(accounts):
            raise AmmInstructionDecodeError("amm_cpi_discriminator_not_in_pinned_idl")
        return None
    name = definition["name"]
    if name not in SUPPORTED_SWAP_NAMES:
        if route_pools.intersection(accounts):
            raise AmmInstructionDecodeError("amm_cpi_instruction_is_not_supported_swap")
        return None
    account_names = definition["accounts"]
    if len(accounts) != len(account_names):
        raise AmmInstructionDecodeError("amm_cpi_account_count_does_not_match_idl")
    account_map = dict(zip(account_names, accounts))
    pool_role = "pool" if program_id == PUMPSWAP_PROGRAM_ID else "bonding_curve"
    pool = account_map.get(pool_role)
    if not pool or pool not in route_pools:
        raise AmmInstructionDecodeError("amm_cpi_route_pool_role_mismatch")
    if account_map.get("user") != taker:
        raise AmmInstructionDecodeError("amm_cpi_user_does_not_match_taker")
    if program_id == PUMPSWAP_PROGRAM_ID:
        base_mint, quote_mint = account_map.get("base_mint"), account_map.get("quote_mint")
        if not base_mint or not quote_mint or base_mint == quote_mint or mint not in {base_mint, quote_mint}:
            raise AmmInstructionDecodeError("amm_cpi_mint_pair_mismatch")
        base_token_program = account_map.get("base_token_program")
        quote_token_program = account_map.get("quote_token_program")
        if base_token_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_cpi_base_token_program_unsupported")
        if quote_token_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise AmmInstructionDecodeError("amm_cpi_quote_token_program_unsupported")
        _mint_identity(snapshots, base_mint, base_token_program, "base_mint")
        _mint_identity(snapshots, quote_mint, quote_token_program, "quote_mint")
        _token_account_identity(
            snapshots, account_map["pool_base_token_account"],
            expected_mint=base_mint, expected_owner=pool, role="pool_base_vault",
        )
        _token_account_identity(
            snapshots, account_map["pool_quote_token_account"],
            expected_mint=quote_mint, expected_owner=pool, role="pool_quote_vault",
        )
        _token_account_identity(
            snapshots, account_map["user_base_token_account"],
            expected_mint=base_mint, expected_owner=taker, role="user_base_account",
        )
        _token_account_identity(
            snapshots, account_map["user_quote_token_account"],
            expected_mint=quote_mint, expected_owner=taker, role="user_quote_account",
        )
        if account_map.get("program") != PUMPSWAP_PROGRAM_ID:
            raise AmmInstructionDecodeError("amm_cpi_program_account_mismatch")
        for role in ("pool_base_token_account", "pool_quote_token_account",
                     "user_base_token_account", "user_quote_token_account"):
            if not account_map.get(role):
                raise AmmInstructionDecodeError("amm_cpi_required_account_missing")
        return {
            "program_id": program_id, "instruction_name": name,
            "instruction_discriminator_hex": raw[:8].hex(), "pool": pool,
            "pool_role": pool_role, "user": taker, "base_mint": base_mint,
            "quote_mint": quote_mint, "base_token_program": base_token_program,
            "quote_token_program": quote_token_program,
            "pool_base_vault": account_map["pool_base_token_account"],
            "pool_quote_vault": account_map["pool_quote_token_account"],
            "user_base_token_account": account_map["user_base_token_account"],
            "user_quote_token_account": account_map["user_quote_token_account"],
            "account_layout": "pumpswap_pinned_idl@" + IDL_SOURCE_COMMIT,
        }

    # Pump bonding-curve instructions use one traded mint and a bonding-curve PDA.
    traded_mint = account_map.get("mint") or account_map.get("base_mint")
    if traded_mint != mint:
        raise AmmInstructionDecodeError("amm_cpi_mint_pair_mismatch")
    token_program = account_map.get("token_program") or account_map.get("base_token_program")
    if token_program not in {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise AmmInstructionDecodeError("amm_cpi_token_program_unsupported")
    if account_map.get("program") != PUMP_PROGRAM_ID:
        raise AmmInstructionDecodeError("amm_cpi_program_account_mismatch")
    if name in {"buy", "buy_v2", "buy_exact_quote_in_v2"}:
        user_token = account_map.get("associated_base_user") or account_map.get("associated_user")
        curve_token = account_map.get("associated_base_bonding_curve") or account_map.get("associated_bonding_curve")
    else:
        user_token = account_map.get("associated_base_user") or account_map.get("associated_user")
        curve_token = account_map.get("associated_base_bonding_curve") or account_map.get("associated_bonding_curve")
    if not user_token or not curve_token:
        raise AmmInstructionDecodeError("amm_cpi_required_account_missing")
    _mint_identity(snapshots, traded_mint, token_program, "base_mint")
    _token_account_identity(
        snapshots, user_token, expected_mint=traded_mint, expected_owner=taker,
        role="user_base_account",
    )
    _token_account_identity(
        snapshots, curve_token, expected_mint=traded_mint, expected_owner=pool,
        role="curve_base_vault",
    )
    return {
        "program_id": program_id, "instruction_name": name,
        "instruction_discriminator_hex": raw[:8].hex(), "pool": pool,
        "pool_role": pool_role, "user": taker, "base_mint": traded_mint,
        "base_token_program": token_program, "curve_token_account": curve_token,
        "user_token_account": user_token,
        "account_layout": "pump_pinned_idl@" + IDL_SOURCE_COMMIT,
    }


def validate_jupiter_amm_cpi_semantics(
    *, inner_instruction_evidence: list[dict[str, Any]], route_pools: list[str],
    mint: str, taker: str, account_snapshots: dict[str, Any],
) -> list[dict[str, Any]]:
    """Decode every route pool's invoked AMM CPI and validate its account roles."""
    if not isinstance(route_pools, list) or not route_pools:
        raise AmmInstructionDecodeError("amm_route_pool_evidence_missing")
    if len(set(route_pools)) != len(route_pools):
        raise AmmInstructionDecodeError("amm_route_pool_duplicate")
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
        item = _decode_one(
            instruction, route_pools=set(route_pools), mint=mint, taker=taker,
            snapshots=snapshots,
        )
        if item is not None:
            decoded.append(item)
    decoded_pools = {item["pool"] for item in decoded}
    missing = set(route_pools) - decoded_pools
    if missing:
        raise AmmInstructionDecodeError("amm_route_pool_has_no_decoded_swap_cpi")
    if len(decoded_pools) != len(route_pools):
        raise AmmInstructionDecodeError("amm_decoded_route_pool_set_mismatch")
    return decoded
