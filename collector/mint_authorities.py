"""Dual-provider SPL mint authority observation (read-only, confirmed commitment)."""
from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from .rpc_rate_limit import wait_for_provider_slot, record_provider_rate_limit
from .token2022_extensions import parse_mint_extensions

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


MAX_SLOT_SPREAD = 32


async def fetch_mint_account(session, provider, mint: str, *,
                             priority: str = "background",
                             min_context_slot: int | None = None,
                             aged: bool = False) -> dict:
    config = {"encoding": "base64", "commitment": "confirmed"}
    if min_context_slot is not None:
        if (isinstance(min_context_slot, bool)
                or not isinstance(min_context_slot, int)
                or min_context_slot <= 0):
            raise MintAccountError("min_context_slot_invalid")
        config["minContextSlot"] = min_context_slot
    request = {"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
               "params": [mint, config]}
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    # Batch 24: background deadline 30 s, inside the token-risk
    # per-mint timeout (35 s). At 45 s the caller cancelled the
    # waiter before its deadline whenever the background queue
    # ran long (production 2026-12-24: repeated 35 s token-risk
    # timeouts on the same mints), so the pair never completed
    # and the mint was re-selected oldest-due forever. Expiring
    # cleanly at 30 s consumes no grant and lets the cycle move
    # on; pacing ceilings unchanged.
    await wait_for_provider_slot(provider.provider_id, priority=priority, caller="mint_authorities", aged=aged, deadline_seconds=20.0 if priority == "evidence" else 30.0)
    async with session.post(provider.http_url, json=request, headers=headers) as response:
        if response.status == 429:
            record_provider_rate_limit(provider.provider_id, response.headers.get("Retry-After"))
        response.raise_for_status()
        body = await response.json(content_type=None)
    if body.get("error"):
        raise MintAccountError("rpc_getAccountInfo_error")
    # minContextSlot is a request, not proof: a provider answering
    # behind it must not silently re-create the dispersion.
    result = body.get("result")
    value = result.get("value") if isinstance(result, dict) else None
    context = result.get("context") if isinstance(result, dict) else None
    if not isinstance(value, dict) or not isinstance(context, dict) or not isinstance(context.get("slot"), int):
        raise MintAccountError("missing_account_or_slot")
    if min_context_slot is not None and context["slot"] < min_context_slot:
        raise MintAccountError("rpc_context_behind_minimum")
    encoded = value.get("data")
    if not isinstance(encoded, list) or len(encoded) < 2 or encoded[1] != "base64":
        raise MintAccountError("unexpected_account_encoding")
    raw = base64.b64decode(encoded[0], validate=True)
    parsed = parse_mint_account(value.get("owner", ""), raw)
    extensions = parse_mint_extensions(parsed.owner_program, raw)
    return {"provider_id": provider.provider_id, "mint": mint, "slot": context["slot"],
            "observed_at": datetime.now(timezone.utc), "owner_program": parsed.owner_program,
            "mint_authority": parsed.mint_authority, "freeze_authority": parsed.freeze_authority,
            "supply_raw": str(parsed.supply_raw), "decimals": parsed.decimals,
            "initialized": parsed.initialized, "account_data_len": len(raw),
            "token_2022_extensions_present": len(raw) > MINT_BASE_SIZE,
            "permanent_delegate": extensions["permanent_delegate"],
            "transfer_hook_present": extensions["transfer_hook_present"],
            "default_frozen": extensions["default_frozen"],
            "non_transferable": extensions["non_transferable"],
            "transfer_fee_bps": extensions["transfer_fee_bps"],
            "extensions_parse_status": extensions["extensions_parse_status"]}


async def persist_mint_observation(pool, observation: dict) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_mint_authority_observations
               (mint,provider_id,slot,observed_at,owner_program,mint_authority,
                freeze_authority,supply_raw,decimals,initialized,account_data_len,
                token_2022_extensions_present,permanent_delegate,transfer_hook_present,
                default_frozen,non_transferable,transfer_fee_bps,extensions_parse_status)
               VALUES($1,$2,$3,$4,$5,$6,$7,$8::numeric,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
               ON CONFLICT(mint,provider_id) DO UPDATE SET
                 slot=EXCLUDED.slot,observed_at=EXCLUDED.observed_at,
                 owner_program=EXCLUDED.owner_program,mint_authority=EXCLUDED.mint_authority,
                 freeze_authority=EXCLUDED.freeze_authority,supply_raw=EXCLUDED.supply_raw,
                 decimals=EXCLUDED.decimals,initialized=EXCLUDED.initialized,
                 account_data_len=EXCLUDED.account_data_len,
                 token_2022_extensions_present=EXCLUDED.token_2022_extensions_present,
                 permanent_delegate=EXCLUDED.permanent_delegate,
                 transfer_hook_present=EXCLUDED.transfer_hook_present,
                 default_frozen=EXCLUDED.default_frozen,
                 non_transferable=EXCLUDED.non_transferable,
                 transfer_fee_bps=EXCLUDED.transfer_fee_bps,
                 extensions_parse_status=EXCLUDED.extensions_parse_status""",
            observation["mint"], observation["provider_id"], observation["slot"],
            observation["observed_at"], observation["owner_program"],
            observation["mint_authority"], observation["freeze_authority"],
            observation["supply_raw"], observation["decimals"], observation["initialized"],
            observation["account_data_len"], observation["token_2022_extensions_present"],
            observation.get("permanent_delegate"), observation.get("transfer_hook_present"),
            observation.get("default_frozen"), observation.get("non_transferable"),
            observation.get("transfer_fee_bps"), observation.get("extensions_parse_status"),
        )


async def observe_mint_with_quorum(pool, session, providers, mint: str, *,
                                   priority: str = "background") -> dict:
    """Dual authority observation with one slot-aligned retry.

    Both sides are requested together, but independent per-provider
    queues granted them 60-90 s apart in production, so fresh agreeing
    pairs were rejected on 270-418 slot dispersion alone (2026-12-18).
    Hot callers pass priority="evidence" so the pair lands inside the
    window; when dispersion still exceeds the unchanged 32-slot bar
    and the states agree, the lagging provider is re-read once with
    minContextSlot=<leading slot> (one extra grant on one provider,
    inside the same pacing ceiling) and the new pair is judged by the
    same agreement + spread bar. A state disagreement is never
    retried into agreement, and tolerance is never widened.
    """
    import asyncio
    providers = list(providers)
    results = await asyncio.gather(
        *(fetch_mint_account(session, provider, mint, priority=priority)
          for provider in providers),
        return_exceptions=True,
    )
    observations: list[dict | None] = []
    failures = []
    for provider, result in zip(providers, results):
        if isinstance(result, Exception):
            reason = _safe_failure_reason(result)
            failures.append({"provider_id": provider.provider_id, "reason": reason})
            observations.append(None)
            continue
        await persist_mint_observation(pool, result)
        observations.append(result)
    present = [item for item in observations if item is not None]
    if len(present) != 2:
        return {"status": "partial", "provider_count": len(present), "failure_reasons": failures}
    a, b = present
    agreement = all(a[key] == b[key] for key in (
        "owner_program", "mint_authority", "freeze_authority", "supply_raw", "decimals", "initialized"
    ))
    slot_spread = abs(a["slot"] - b["slot"])
    if slot_spread > 0 and (not agreement or slot_spread > MAX_SLOT_SPREAD) and len(providers) == 2:
        lagging = 0 if a["slot"] <= b["slot"] else 1
        leading_slot = max(a["slot"], b["slot"])
        try:
            retry = await fetch_mint_account(
                session, providers[lagging], mint, priority=priority,
                min_context_slot=leading_slot, aged=True)
        except Exception as exc:
            failures.append({
                "provider_id": providers[lagging].provider_id,
                "reason": _safe_failure_reason(exc)})
        else:
            await persist_mint_observation(pool, retry)
            observations[lagging] = retry
            a, b = observations
            agreement = all(a[key] == b[key] for key in (
                "owner_program", "mint_authority", "freeze_authority",
                "supply_raw", "decimals", "initialized"))
            slot_spread = abs(a["slot"] - b["slot"])
    return {"status": "available" if agreement and slot_spread <= MAX_SLOT_SPREAD else "partial",
            "provider_count": 2, "agreement": agreement, "slot_spread": slot_spread,
            "mint_authority": a["mint_authority"] if agreement else None,
            "freeze_authority": a["freeze_authority"] if agreement else None,
            "owner_program": a["owner_program"] if agreement else None,
            "supply_raw": a["supply_raw"] if agreement else None,
            "decimals": a["decimals"] if agreement else None,
            "initialized": a["initialized"] if agreement else None,
            "token_2022_extensions_present": any(x["token_2022_extensions_present"] for x in observations),
            "failure_reasons": failures}


async def fresh_authority_from_store(pool, mint: str, provider_ids,
                                     max_age_seconds: int = 90) -> dict | None:
    """Reuse a fresh dual-provider authority observation from the store.

    Token-risk already refreshes hot mints every cycle; the route-quote
    loop re-observing quorum per mint doubled background RPC demand
    (2 grants/provider/mint) and saturated the ~8/min/provider
    background budget shared with slot coverage (2026-12-17). Returns
    the same shape as observe_mint_with_quorum, or None when no fresh
    agreeing pair exists (caller then observes live, fail-closed).
    Batch 21: latest row per provider; picking an arbitrary row
    from the window made reuse fail (extra quorum grants) or
    agree on stale authority fields.
    """
    ids = list(provider_ids)
    if len(ids) != 2 or ids[0] == ids[1]:
        return None
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT DISTINCT ON (provider_id)
                      provider_id,slot,owner_program,mint_authority,
                      freeze_authority,supply_raw::text AS supply_raw,decimals,
                      initialized,token_2022_extensions_present
               FROM collector_mint_authority_observations
               WHERE mint=$1 AND provider_id=ANY($2::text[])
                 AND observed_at >= now() - ($3::int * interval '1 second')
               ORDER BY provider_id,observed_at DESC""",
            mint, ids, max_age_seconds)
    by_provider = {row["provider_id"]: dict(row) for row in rows}
    if set(by_provider) != set(ids):
        return None
    a, b = by_provider[ids[0]], by_provider[ids[1]]
    agreement = all(a[key] == b[key] for key in (
        "owner_program", "mint_authority", "freeze_authority",
        "supply_raw", "decimals", "initialized"))
    slot_spread = abs(int(a["slot"]) - int(b["slot"]))
    if not agreement or slot_spread > MAX_SLOT_SPREAD:
        return None
    return {"status": "available", "provider_count": 2, "agreement": True,
            "slot_spread": slot_spread,
            "mint_authority": a["mint_authority"],
            "freeze_authority": a["freeze_authority"],
            "owner_program": a["owner_program"],
            "supply_raw": a["supply_raw"], "decimals": a["decimals"],
            "initialized": a["initialized"],
            "token_2022_extensions_present": any(
                x["token_2022_extensions_present"] for x in (a, b)),
            "failure_reasons": [], "source": "fresh_store_reuse"}
