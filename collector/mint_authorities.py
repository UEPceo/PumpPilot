"""Dual-provider SPL mint authority observation (read-only, confirmed commitment)."""
from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from .rpc_rate_limit import wait_for_provider_slot, record_provider_rate_limit

TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
MINT_BASE_SIZE = 82


class MintAccountError(ValueError):
    pass


def _safe_failure_reason(error: Exception) -> str:
    if isinstance(error, MintAccountError):
        return str(error)[:96]
    status = getattr(error, "status", None)
    if isinstance(status, int) and 100 <= status <= 599:
        return f"http_{status}"
    return type(error).__name__


@dataclass(frozen=True)
class MintAuthority:
    owner_program: str
    mint_authority: str | None
    freeze_authority: str | None
    supply_raw: int
    decimals: int
    initialized: bool


def _coption_pubkey(data: bytes, offset: int) -> str | None:
    tag = int.from_bytes(data[offset:offset + 4], "little")
    if tag not in (0, 1):
        raise MintAccountError("invalid_coption_tag")
    key = data[offset + 4:offset + 36]
    if tag == 0:
        return None
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(key, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    leading_zeroes = len(key) - len(key.lstrip(b"\x00"))
    return ("1" * leading_zeroes) + (encoded or ("" if leading_zeroes else "1"))


def parse_mint_account(owner_program: str, raw: bytes) -> MintAuthority:
    if owner_program not in (TOKEN_PROGRAM, TOKEN_2022_PROGRAM):
        raise MintAccountError("unsupported_token_program_owner")
    if len(raw) < MINT_BASE_SIZE:
        raise MintAccountError("mint_account_too_short")
    mint_authority = _coption_pubkey(raw, 0)
    supply = int.from_bytes(raw[36:44], "little")
    decimals = raw[44]
    initialized = raw[45]
    if initialized not in (0, 1):
        raise MintAccountError("invalid_initialized_flag")
    freeze_authority = _coption_pubkey(raw, 46)
    return MintAuthority(owner_program, mint_authority, freeze_authority, supply, decimals, bool(initialized))


async def fetch_mint_account(session, provider, mint: str) -> dict:
    request = {"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
               "params": [mint, {"encoding": "base64", "commitment": "confirmed"}]}
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    await wait_for_provider_slot(provider.provider_id)
    async with session.post(provider.http_url, json=request, headers=headers) as response:
        if response.status == 429:
            record_provider_rate_limit(provider.provider_id, response.headers.get("Retry-After"))
        response.raise_for_status()
        body = await response.json(content_type=None)
    if body.get("error"):
        raise MintAccountError("rpc_getAccountInfo_error")
    result = body.get("result")
    value = result.get("value") if isinstance(result, dict) else None
    context = result.get("context") if isinstance(result, dict) else None
    if not isinstance(value, dict) or not isinstance(context, dict) or not isinstance(context.get("slot"), int):
        raise MintAccountError("missing_account_or_slot")
    encoded = value.get("data")
    if not isinstance(encoded, list) or len(encoded) < 2 or encoded[1] != "base64":
        raise MintAccountError("unexpected_account_encoding")
    raw = base64.b64decode(encoded[0], validate=True)
    parsed = parse_mint_account(value.get("owner", ""), raw)
    return {"provider_id": provider.provider_id, "mint": mint, "slot": context["slot"],
            "observed_at": datetime.now(timezone.utc), "owner_program": parsed.owner_program,
            "mint_authority": parsed.mint_authority, "freeze_authority": parsed.freeze_authority,
            "supply_raw": str(parsed.supply_raw), "decimals": parsed.decimals,
            "initialized": parsed.initialized, "account_data_len": len(raw),
            "token_2022_extensions_present": len(raw) > MINT_BASE_SIZE}


async def persist_mint_observation(pool, observation: dict) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_mint_authority_observations
               (mint,provider_id,slot,observed_at,owner_program,mint_authority,
                freeze_authority,supply_raw,decimals,initialized,account_data_len,
                token_2022_extensions_present)
               VALUES($1,$2,$3,$4,$5,$6,$7,$8::numeric,$9,$10,$11,$12)
               ON CONFLICT(mint,provider_id) DO UPDATE SET
                 slot=EXCLUDED.slot,observed_at=EXCLUDED.observed_at,
                 owner_program=EXCLUDED.owner_program,mint_authority=EXCLUDED.mint_authority,
                 freeze_authority=EXCLUDED.freeze_authority,supply_raw=EXCLUDED.supply_raw,
                 decimals=EXCLUDED.decimals,initialized=EXCLUDED.initialized,
                 account_data_len=EXCLUDED.account_data_len,
                 token_2022_extensions_present=EXCLUDED.token_2022_extensions_present""",
            observation["mint"], observation["provider_id"], observation["slot"],
            observation["observed_at"], observation["owner_program"],
            observation["mint_authority"], observation["freeze_authority"],
            observation["supply_raw"], observation["decimals"], observation["initialized"],
            observation["account_data_len"], observation["token_2022_extensions_present"],
        )


async def observe_mint_with_quorum(pool, session, providers, mint: str) -> dict:
    import asyncio
    results = await asyncio.gather(
        *(fetch_mint_account(session, provider, mint) for provider in providers),
        return_exceptions=True,
    )
    observations = []
    failures = []
    for provider, result in zip(providers, results):
        if isinstance(result, Exception):
            reason = _safe_failure_reason(result)
            failures.append({"provider_id": provider.provider_id, "reason": reason})
            continue
        await persist_mint_observation(pool, result)
        observations.append(result)
    fields = ("owner_program", "mint_authority", "freeze_authority", "supply_raw", "decimals", "initialized")
    groups = {}
    for item in observations:
        groups.setdefault(tuple(item[key] for key in fields), []).append(item)
    matching = max(groups.values(), key=len) if groups else []
    # With three configured vendors, at least two matching independent responses
    # are sufficient. A dissenting third response is retained as diagnostic data
    # but never averaged or allowed to override the matching pair.
    slot_spread = (max(x["slot"] for x in matching) - min(x["slot"] for x in matching)) if matching else None
    agreement = len(matching) >= 2 and slot_spread <= 32
    selected = matching if agreement else []
    reference = selected[0] if selected else {}
    return {"status": "available" if agreement else "partial",
            "provider_count": len(selected), "observed_provider_count": len(observations),
            "agreement": agreement, "slot_spread": slot_spread,
            "mint_authority": reference.get("mint_authority"),
            "freeze_authority": reference.get("freeze_authority"),
            "owner_program": reference.get("owner_program"),
            "supply_raw": reference.get("supply_raw"),
            "decimals": reference.get("decimals"),
            "initialized": reference.get("initialized"),
            "token_2022_extensions_present": any(x["token_2022_extensions_present"] for x in selected),
            "failure_reasons": failures}
