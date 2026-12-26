"""Dual-provider top-account sample and token-account owner mapping.

The RPC method returns only the 20 largest token accounts, not a complete holder
set. Results are deliberately labelled as a sample and never as full holder
distribution or a rug-safety verdict.
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from .funding_links_sql import creator_funding_links_sql, near_gate_sql
from .provider_pair import configured_holder_providers, holder_provider_gap_reasons
from .rpc_rate_limit import (
    provider_method_cooldown_remaining,
    record_provider_rate_limit,
    wait_for_provider_slot,
)

LOG = logging.getLogger("pumppilot.collector")

# Dual external holder providers (operator decision 2026-12-17):
# getTokenLargestAccounts is not offered by the free A/B pair
# (publicnode 403, solana-public 429), so the hot set's holder sample
# comes from Alchemy (provider C, already the tiebreaker) + Helius
# (provider D), both free tiers, hot mints only.
# Per-sample cost: Alchemy getTokenLargestAccounts 20 CU +
# getMultipleAccounts 20 CU = 40 CU; Helius 1 + 1 = 2 credits.
# At 2 hot mints refreshed every 90 s that is ~2.30M CU/month and
# ~115k credits/month, inside the caps below and the shared Alchemy
# monthly budget (SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET, default 5M).
HOLDER_METHOD_COSTS = {
    "alchemy": {"getTokenLargestAccounts": 20, "getMultipleAccounts": 20},
    "helius": {"getTokenLargestAccounts": 1, "getMultipleAccounts": 1},
    # Ankr free: 500 credits per Solana call, 200M credits/month.
    # (Solana mainnet turned out Premium-only in the Ankr panel,
    # 403 verified 2026-12-17; kept for completeness.)
    "ankr": {"getTokenLargestAccounts": 500, "getMultipleAccounts": 500},
    # SolanaTracker free: 500k credits/month, 5 req/s, standard calls
    # 1 credit; getTokenLargestAccounts shares a 1/s method bucket.
    "solanatracker": {"getTokenLargestAccounts": 1, "getMultipleAccounts": 1},
    # OrbitFlare free: mainnet 10 RPS, no card, no monthly cap;
    # internal units (1 per call) with a prudent self-imposed cap.
    "orbitflare": {"getTokenLargestAccounts": 1, "getMultipleAccounts": 1},
}
# Census (operator decision 2026-12-18): one getProgramAccounts per
# provider, hot set only, only when top-20 accounted <=75% of supply.
# Alchemy getProgramAccounts 20 CU; OrbitFlare/Helius/SolanaTracker
# 1 unit/credit; Ankr 500. At 2 hot mints per ~80 s cycle worst case
# that is ~65k censuses/month/provider: Alchemy +1.3M CU (inside the
# 3M holders cap and 5M shared), OrbitFlare +65k units (cap 400k).
HOLDER_CENSUS_COSTS = {
    "alchemy": {"getProgramAccounts": 20},
    "helius": {"getProgramAccounts": 1},
    "ankr": {"getProgramAccounts": 500},
    "solanatracker": {"getProgramAccounts": 1},
    "orbitflare": {"getProgramAccounts": 1},
    # Census fallback witness (provider B): a named kind with its
    # own cap, charged before the call like every other fallback.
    # An unknown kind never falls back uncharged (2026-12-18).
    "solana-public": {"getProgramAccounts": 1},
}
HOLDER_CENSUS_ACCOUNT_CAP = 20000
HOLDER_CAP_ENV = {
    "alchemy": ("HOLDERS_ALCHEMY_MONTHLY_CU_CAP", 3_000_000),
    "helius": ("HOLDERS_HELIUS_MONTHLY_CREDIT_CAP", 200_000),
    "ankr": ("HOLDERS_ANKR_MONTHLY_CREDIT_CAP", 100_000_000),
    "solanatracker": ("HOLDERS_SOLANATRACKER_MONTHLY_CREDIT_CAP", 400_000),
    "orbitflare": ("HOLDERS_ORBITFLARE_MONTHLY_UNIT_CAP", 400_000),
    # ~1 census fallback per hot cycle worst case is ~65k/month;
    # 100k bounds it without touching the decode pair's own budget.
    "solana-public": ("HOLDERS_SOLANA_PUBLIC_MONTHLY_UNIT_CAP", 100_000),
}
# Agreement tolerance: the two samples are taken seconds apart and the
# bonding-curve vault (usually the largest account) changes balance on
# every trade, so exact account equality would reject honest samples.
# Agreement = same owner program and supply, slot spread <= 32,
# top10 pct within 0.50 percentage points, and at least 18 of the 20
# sampled token accounts in common. The reported top10 is the larger
# (more conservative) of the two. Anything else is a named
# disagreement gap, fail-closed.
HOLDER_SLOT_SPREAD_MAX = 32
HOLDER_TOP10_TOLERANCE_PCT = Decimal("0.50")
HOLDER_ACCOUNT_OVERLAP_MIN = 18
# Holder/census reads are hot-set evidence by construction (the
# external sample is reserved for awaiting_engine_input mints and the
# census is queued only from a hot sample, revalidated hot at
# dequeue), so they take the bounded evidence pacing class with the
# same 20 s slot deadline as authority/quote/coverage evidence
# (2026-12-23 batch 5). As background they queued behind decode on
# the substituted solana-public census witness and aged past the
# 120 s adapter bound. The evidence class is share-bounded inside
# the unchanged per-provider ceiling; no rate or quota rises.
HOLDER_EVIDENCE_DEADLINE_SECONDS = 20.0
_holder_budget_warning_month: dict[str, str] = {}


@dataclass(frozen=True)
class HolderProvider:
    provider_id: str
    http_url: str
    kind: str
    bearer_token: str | None = None


def holder_monthly_cap(kind: str) -> int:
    env_name, default = HOLDER_CAP_ENV[kind]
    try:
        return max(0, int(os.getenv(env_name, str(default))))
    except (TypeError, ValueError):
        return default


def holder_sample_cost(kind: str) -> int:
    return sum(HOLDER_METHOD_COSTS[kind].values())


def _account_addresses(accounts) -> set:
    if isinstance(accounts, str):
        try:
            accounts = json.loads(accounts)
        except ValueError:
            return set()
    if not isinstance(accounts, list):
        return set()
    return {
        item.get("token_account") for item in accounts
        if isinstance(item, dict) and isinstance(item.get("token_account"), str)
    }


def holder_agreement(first: dict, second: dict) -> dict:
    """Dual-sample agreement verdict with documented tolerance.

    Works for producer samples and persisted API rows alike (accounts may
    be a list or a JSON string, top10 a Decimal-compatible string).
    """
    slot_spread = abs(int(first["slot"]) - int(second["slot"]))
    try:
        top10_first = Decimal(str(first["top10_account_balance_pct"]))
        top10_second = Decimal(str(second["top10_account_balance_pct"]))
    except (InvalidOperation, KeyError, TypeError, ValueError):
        return {"agreement": False, "reason": "holders_top10_unparseable",
                "slot_spread": slot_spread, "top10_account_balance_pct": None,
                "account_overlap": 0}
    first_accounts = _account_addresses(first.get("accounts"))
    second_accounts = _account_addresses(second.get("accounts"))
    overlap = len(first_accounts & second_accounts)
    reasons = []
    if first.get("owner_program") != second.get("owner_program"):
        reasons.append("owner_program")
    if str(first.get("supply_raw")) != str(second.get("supply_raw")):
        reasons.append("supply")
    if slot_spread > HOLDER_SLOT_SPREAD_MAX:
        reasons.append("slot_spread")
    if abs(top10_first - top10_second) > HOLDER_TOP10_TOLERANCE_PCT:
        reasons.append("top10_tolerance")
    # Small complete sets (batch 42, 2026-12-26): when both providers
    # return the same number of accounts below the top-20 overlap
    # floor, the samples enumerate the ENTIRE holder set (a mint with
    # fewer than 18 token accounts in total), so the absolute floor
    # is unreachable by construction and holder evidence stayed
    # missing for the whole class (248/360 hot envelopes in one
    # measured hour, every one a 1-account mint whose two samples
    # were identical). Full-set equality is the strongest agreement
    # possible there -- stricter than the 18/20 boundary-churn
    # tolerance -- so it satisfies the overlap check; differing
    # counts or any missing account still disagrees.
    small_complete_set = (
        0 < len(first_accounts) == len(second_accounts)
        < HOLDER_ACCOUNT_OVERLAP_MIN)
    if small_complete_set:
        if overlap != len(first_accounts):
            reasons.append("account_overlap")
    elif overlap < HOLDER_ACCOUNT_OVERLAP_MIN:
        reasons.append("account_overlap")
    agreement = not reasons
    return {
        "agreement": agreement,
        "reason": None if agreement else "holders_dual_disagreement:" + ",".join(reasons),
        "slot_spread": slot_spread,
        "top10_account_balance_pct": str(max(top10_first, top10_second).quantize(Decimal("0.0001"))) if agreement else None,
        "account_overlap": overlap,
    }



class HolderSampleError(ValueError):
    pass


_HOLDER_PROVIDER_FORBIDDEN_UNTIL: dict[str, float] = {}
_HOLDER_PROVIDER_FORBIDDEN_FAILURES: dict[str, int] = {}
_HOLDER_PROVIDER_COOLDOWN_REASON: dict[str, str] = {}
# Per-mint failure backoff: a sample that keeps failing for the same
# reason must not re-charge both providers every token-risk cycle.
# 60 s, 120 s, 240 s, capped 300 s; success clears it. The pre-charge
# cooldown check below means a provider in method cooldown costs zero.
_HOLDER_MINT_BACKOFF_UNTIL: dict[str, float] = {}
_HOLDER_MINT_BACKOFF_FAILURES: dict[str, int] = {}
_HOLDER_MINT_BACKOFF_REASON: dict[str, str] = {}
# 403 and 429 are different failures and need different budgets
# (2026-12-17 production, hot set of 2): publicnode answers
# getTokenLargestAccounts with 403 on every probe and has never produced
# a holder row, while solana-public answers 429 at a probe rate of only
# ~1/120 s. A 403/-32601 means the endpoint does not offer the method to
# these credentials: probing it every 120 s cannot create freshness, it
# only spends a background slot (and occasionally flips to a 429). Probe
# a forbidden method rarely so a policy/credential change is still
# detected. A 429 is a transient method limit: keep the short 120-600 s
# backoff so a recovered provider can re-enter the 120 s freshness
# window on the next observer cycles.
_HOLDER_PROVIDER_FORBIDDEN_BASE_SECONDS = 900
_HOLDER_PROVIDER_FORBIDDEN_MAX_SECONDS = 3600
_HOLDER_PROVIDER_RATE_LIMITED_BASE_SECONDS = 120
_HOLDER_PROVIDER_RATE_LIMITED_MAX_SECONDS = 240
_HOLDER_PROVIDER_FAILURE_DECAY_SECONDS = 1800
_HOLDER_PROVIDER_LAST_FAILURE_AT: dict[str, float] = {}
_HOLDER_SCAN_LOCKS: dict[str, asyncio.Lock] = {}
_HOLDER_LARGEST_LAST_AT: dict[str, float] = {}


def _record_holder_provider_forbidden(provider_id: str, *, rate_limited: bool = False,
                                      reason: str = "unknown", retry_after: float | None = None) -> None:
    last_failure = _HOLDER_PROVIDER_LAST_FAILURE_AT.get(provider_id)
    if last_failure is not None and time.monotonic() - last_failure > _HOLDER_PROVIDER_FAILURE_DECAY_SECONDS:
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES.pop(provider_id, None)
    _HOLDER_PROVIDER_LAST_FAILURE_AT[provider_id] = time.monotonic()
    failures = min(_HOLDER_PROVIDER_FORBIDDEN_FAILURES.get(provider_id, 0) + 1, 3)
    _HOLDER_PROVIDER_FORBIDDEN_FAILURES[provider_id] = failures
    if rate_limited:
        base = _HOLDER_PROVIDER_RATE_LIMITED_BASE_SECONDS
        cap = _HOLDER_PROVIDER_RATE_LIMITED_MAX_SECONDS
    else:
        base = _HOLDER_PROVIDER_FORBIDDEN_BASE_SECONDS
        cap = _HOLDER_PROVIDER_FORBIDDEN_MAX_SECONDS
    delay = min(cap, base * (2 ** (failures - 1)))
    if retry_after is not None and retry_after > delay:
        delay = min(cap, retry_after)
    _HOLDER_PROVIDER_FORBIDDEN_UNTIL[provider_id] = time.monotonic() + delay
    _HOLDER_PROVIDER_COOLDOWN_REASON[provider_id] = reason
    LOG.warning(
        "holders_provider_cooldown provider=%s reason=%s delay_seconds=%s failures=%s",
        provider_id, reason, int(delay), failures,
    )


def _safe_failure_reason(error: Exception) -> str:
    if isinstance(error, HolderSampleError):
        return str(error)[:96]
    status = getattr(error, "status", None)
    if isinstance(status, int) and 100 <= status <= 599:
        return f"http_{status}"
    return type(error).__name__


def _b58encode(raw: bytes) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(raw, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    zeros = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * zeros) + encoded


def _b58decode(value: str) -> bytes:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = 0
    for char in value:
        try:
            digit = alphabet.index(char)
        except ValueError as exc:
            raise HolderSampleError("invalid_base58_pubkey") from exc
        number = number * 58 + digit
    body = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    zeros = len(value) - len(value.lstrip("1"))
    result = (b"\x00" * zeros) + body
    if len(result) != 32:
        raise HolderSampleError("invalid_pubkey_length")
    return result


def parse_token_account(mint: str, expected_program: str, account_address: str, value: dict) -> dict:
    from .mint_authorities import TOKEN_PROGRAM, TOKEN_2022_PROGRAM
    if expected_program not in (TOKEN_PROGRAM, TOKEN_2022_PROGRAM):
        raise HolderSampleError("unsupported_token_program")
    if not isinstance(value, dict) or value.get("owner") != expected_program:
        raise HolderSampleError("token_account_owner_program_mismatch")
    encoded = value.get("data")
    if not isinstance(encoded, list) or len(encoded) < 2 or encoded[1] != "base64":
        raise HolderSampleError("unexpected_token_account_encoding")
    raw = base64.b64decode(encoded[0], validate=True)
    if len(raw) < 165:
        raise HolderSampleError("token_account_data_too_short")
    if raw[108] not in (1, 2):
        raise HolderSampleError("token_account_not_initialized")
    if raw[0:32] != _b58decode(mint):
        raise HolderSampleError("token_account_mint_mismatch")
    amount = int.from_bytes(raw[64:72], "little")
    owner = _b58encode(raw[32:64])
    return {"token_account": account_address, "owner": owner, "amount_raw": str(amount)}


async def _rpc(session, provider, method: str, params: list,
               aged: bool = False) -> dict:
    now = time.monotonic()
    denied_until = (
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL.get(provider.provider_id)
        if method == "getTokenLargestAccounts" else None
    )
    if denied_until is not None:
        if now < denied_until:
            cause = _HOLDER_PROVIDER_COOLDOWN_REASON.get(provider.provider_id, "unknown")
            raise HolderSampleError(f"holder_provider_method_cooldown:{cause}")
        _HOLDER_PROVIDER_FORBIDDEN_UNTIL.pop(provider.provider_id, None)
        _HOLDER_PROVIDER_COOLDOWN_REASON.pop(provider.provider_id, None)
    # Global Alchemy gate: a method on its 429 circuit is not called
    # at all (census getProgramAccounts was retried every hot cycle);
    # the caller falls back / fails closed with a named reason.
    if provider_method_cooldown_remaining(provider.provider_id, method) > 0:
        raise HolderSampleError(f"holder_provider_method_circuit_open:{method}")
    request = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    kind = getattr(provider, "kind", provider.provider_id)
    cu_cost = (
        HOLDER_METHOD_COSTS.get(kind, {}).get(method)
        or HOLDER_CENSUS_COSTS.get(kind, {}).get(method)
        or 0)
    try:
        await wait_for_provider_slot(
            provider.provider_id, priority="evidence",
            caller="holder_samples", cu_cost=cu_cost, method=method,
            aged=aged,
            deadline_seconds=HOLDER_EVIDENCE_DEADLINE_SECONDS)
    except TimeoutError as exc:
        # A grant that cannot land inside the evidence deadline is a
        # named fail-closed gap, never a late unpaced call.
        raise HolderSampleError(
            f"holder_rpc_slot_deadline_expired:{method}") from exc
    if method == "getTokenLargestAccounts":
        # Re-check after the pacing wait: a sibling mint may have hit
        # the method limit while this call queued, and firing anyway
        # double-increments the cooldown in the same cycle.
        denied_until = _HOLDER_PROVIDER_FORBIDDEN_UNTIL.get(provider.provider_id)
        if denied_until is not None and time.monotonic() < denied_until:
            cause = _HOLDER_PROVIDER_COOLDOWN_REASON.get(provider.provider_id, "unknown")
            raise HolderSampleError(f"holder_provider_method_cooldown:{cause}")
    async with session.post(provider.http_url, json=request, headers=headers) as response:
        if response.status in (401, 403):
            if method == "getTokenLargestAccounts":
                _record_holder_provider_forbidden(
                    provider.provider_id, reason=f"http_{response.status}")
            raise HolderSampleError(f"holder_provider_http_{response.status}")
        if response.status == 429:
            if getattr(provider, "kind", provider.provider_id) == "alchemy":
                # Throughput 429 on the free tier (2026-12-18 email):
                # back off the whole Alchemy gate exponentially and
                # open this method's circuit, whatever the method.
                record_provider_rate_limit(
                    provider.provider_id,
                    response.headers.get("Retry-After"), method=method)
                if method == "getTokenLargestAccounts":
                    _record_holder_provider_forbidden(
                        provider.provider_id, rate_limited=True,
                        reason="http_429")
                LOG.warning(
                    "holders_provider_http_429 provider=%s method=%s",
                    provider.provider_id, method)
            elif method == "getTokenLargestAccounts":
                # Method-specific limit, not a provider limit: authority
                # and decode calls on the same provider keep succeeding in
                # the same cycle (2026-12-17 production). Recording the
                # shared provider cooldown here froze every other caller
                # (decode included) for 60 s after each holder probe,
                # recurring every probe cycle. Back off only this method;
                # if the limit really is provider-wide, the affected
                # callers record the shared cooldown when they hit it.
                retry_after = response.headers.get("Retry-After")
                try:
                    retry_after_seconds = float(retry_after) if retry_after else None
                except (TypeError, ValueError):
                    retry_after_seconds = None
                _record_holder_provider_forbidden(
                    provider.provider_id, rate_limited=True, reason="http_429",
                    retry_after=retry_after_seconds)
                try:
                    detail = (await response.text())[:200]
                except Exception:
                    detail = ""
                LOG.warning(
                    "holders_provider_http_429 provider=%s retry_after=%s detail=%s",
                    provider.provider_id, retry_after, detail.replace("\n", " "))
            else:
                record_provider_rate_limit(
                    provider.provider_id,
                    response.headers.get("Retry-After"), method=method)
            raise HolderSampleError("holder_provider_http_429")
        body = await response.json(content_type=None)
    if body.get("error"):
        error = body.get("error")
        code = error.get("code") if isinstance(error, dict) else None
        if code == -32601:
            if method == "getTokenLargestAccounts":
                _record_holder_provider_forbidden(provider.provider_id, reason="rpc_-32601")
            raise HolderSampleError("holder_provider_method_unsupported")
        if code in (429, -32005, -32029):
            if getattr(provider, "kind", provider.provider_id) == "alchemy":
                record_provider_rate_limit(
                    provider.provider_id, None, method=method)
                if method == "getTokenLargestAccounts":
                    _record_holder_provider_forbidden(
                        provider.provider_id, rate_limited=True,
                        reason=f"rpc_{code}")
            elif method == "getTokenLargestAccounts":
                _record_holder_provider_forbidden(
                    provider.provider_id, rate_limited=True, reason=f"rpc_{code}")
            else:
                record_provider_rate_limit(
                    provider.provider_id, None, method=method)
            raise HolderSampleError("holder_provider_http_429")
        raise HolderSampleError("rpc_" + method + "_error")
    result = body.get("result")
    if not isinstance(result, dict) or not isinstance(result.get("context"), dict):
        raise HolderSampleError("missing_rpc_context")
    if method == "getTokenLargestAccounts":
        _HOLDER_PROVIDER_FORBIDDEN_FAILURES.pop(provider.provider_id, None)
        _HOLDER_PROVIDER_COOLDOWN_REASON.pop(provider.provider_id, None)
    return result


def holder_retry_wait_seconds(provider_id: str,
                              now: float | None = None) -> float:
    """Predicted wait for the largest-accounts min interval.

    Batch 20: the slot-spread/overlap retry re-read the lagging
    provider, but fetch_holder_sample sleeps out the 20 s minimum
    interval first, so the retry landed ~50 slots after its
    sibling sample, violated spread <=32 again, burned monthly
    charge and triggered backoff. Callers skip a retry whose
    predicted wait makes agreement arithmetically impossible.
    """
    min_interval = max(
        0.0, float(os.getenv("HOLDERS_LARGEST_MIN_INTERVAL_SECONDS", "20")))
    last = _HOLDER_LARGEST_LAST_AT.get(provider_id)
    if last is None or min_interval <= 0:
        return 0.0
    current = time.monotonic() if now is None else now
    return max(0.0, min_interval - (current - last))


async def fetch_holder_sample(session, provider, mint: str, owner_program: str, supply_raw: str) -> dict:
    # One scan in flight per provider: pacing grants are consumed before
    # the HTTP connector is acquired, so two mints' scans could otherwise
    # leave together and trip a concurrency limit on the largest method.
    lock = _HOLDER_SCAN_LOCKS.setdefault(provider.provider_id, asyncio.Lock())
    async with lock:
        min_interval = max(0.0, float(os.getenv("HOLDERS_LARGEST_MIN_INTERVAL_SECONDS", "20")))
        last = _HOLDER_LARGEST_LAST_AT.get(provider.provider_id)
        if last is not None and min_interval > 0:
            wait = min_interval - (time.monotonic() - last)
            if wait > 0:
                await asyncio.sleep(wait)
        _HOLDER_LARGEST_LAST_AT[provider.provider_id] = time.monotonic()
        return await _fetch_holder_sample_locked(session, provider, mint, owner_program, supply_raw)


async def _fetch_holder_sample_locked(session, provider, mint: str, owner_program: str, supply_raw: str) -> dict:
    largest = await _rpc(session, provider, "getTokenLargestAccounts",
                         [mint, {"commitment": "confirmed"}])
    slot = largest["context"].get("slot")
    values = largest.get("value")
    if not isinstance(slot, int) or not isinstance(values, list) or not values:
        raise HolderSampleError("largest_accounts_unavailable")
    # Alchemy's enhanced variant may return far more than 20 accounts;
    # the sample is the 20 largest by amount, sorted here defensively
    # instead of trusting provider order.
    def _amount_key(item):
        amount = item.get("amount") if isinstance(item, dict) else None
        return int(amount) if isinstance(amount, str) and amount.isdigit() else -1
    values = sorted(values, key=_amount_key, reverse=True)
    rows = []
    for item in values[:20]:
        if not isinstance(item, dict) or not isinstance(item.get("address"), str):
            raise HolderSampleError("invalid_largest_account_item")
        amount = item.get("amount")
        if not isinstance(amount, str) or not amount.isdigit():
            raise HolderSampleError("invalid_largest_account_amount")
        rows.append({"address": item["address"], "amount_raw": amount})
    addresses = [row["address"] for row in rows]
    if len(set(addresses)) != len(addresses):
        raise HolderSampleError("duplicate_largest_account")
    # Batch 46: the mapping call is the second leg of THIS sample, an
    # aligned re-read of the largest snapshot -- the same logical
    # operation that already waited in the limiter queue. Born aged
    # (like mint_authorities / pump_fee_evidence / curve quotes) it
    # is granted next instead of queueing a full evidence wait behind
    # unrelated callers. Measured in production: a fresh queue wait
    # between the two legs lands the mapping 21-26 slots after the
    # largest snapshot (tolerance 32), so any single interposed call
    # pushed the pair past tolerance, the whole dual sample was
    # discarded and the mint fell into backoff while its holder
    # evidence aged past the 120 s bound. Pacing ceiling and the
    # 32-slot tolerance itself are unchanged.
    mapped = await _rpc(session, provider, "getMultipleAccounts",
                        [addresses, {"encoding": "base64", "commitment": "confirmed"}],
                        aged=True)
    mapped_slot = mapped["context"].get("slot")
    accounts = mapped.get("value")
    if not isinstance(mapped_slot, int) or abs(mapped_slot - slot) > 32:
        LOG.warning(
            "holders_mapping_slot_mismatch provider=%s largest_slot=%s "
            "mapped_slot=%s diff=%s",
            provider.provider_id, slot, mapped_slot,
            (abs(mapped_slot - slot)
             if isinstance(mapped_slot, int) and isinstance(slot, int)
             else None))
        raise HolderSampleError("holder_mapping_slot_mismatch")
    if not isinstance(accounts, list) or len(accounts) != len(rows):
        raise HolderSampleError("holder_mapping_count_mismatch")
    # The largest-accounts response is the single-slot snapshot and its
    # amounts are authoritative for top10. getMultipleAccounts lands a
    # few slots later, and the bonding-curve vault (usually the largest
    # account) changes balance on every trade, so exact balance
    # equality rejected honest samples in production
    # (largest_account_balance_mismatch, 2026-12-17). The mapping call
    # only has to prove owner, mint and program for each sampled
    # account; drift is recorded, never silently substituted.
    parsed = []
    drift_accounts = 0
    for row, account in zip(rows, accounts):
        parsed_row = parse_token_account(mint, owner_program, row["address"], account)
        if parsed_row["amount_raw"] != row["amount_raw"]:
            drift_accounts += 1
            parsed_row["mapped_amount_raw"] = parsed_row["amount_raw"]
        parsed_row["amount_raw"] = row["amount_raw"]
        parsed.append(parsed_row)
    supply = int(supply_raw)
    if supply <= 0:
        raise HolderSampleError("invalid_mint_supply")
    top10_raw = sum(int(row["amount_raw"]) for row in parsed[:10])
    owner_totals = {}
    for row in parsed:
        owner_totals[row["owner"]] = owner_totals.get(row["owner"], 0) + int(row["amount_raw"])
    observed_at = datetime.now(timezone.utc)
    return {
        "provider_id": provider.provider_id, "mint": mint, "slot": slot,
        "observed_at": observed_at, "owner_program": owner_program,
        "supply_raw": str(supply), "account_count": len(parsed),
        "top10_account_balance_pct": str((Decimal(top10_raw) * Decimal(100) / Decimal(supply)).quantize(Decimal("0.0001"))),
        "mapped_owner_count": len(owner_totals), "mapped_account_count": len(parsed),
        "owner_mapping_coverage_pct": "100.0000",
        "accounts": parsed,
        "balance_drift_accounts": drift_accounts,
        "mapping_slot": mapped_slot,
    }


_HOLDER_PAIR_LOCK_SEED = 731984214


async def _upsert_holder_sample(conn, sample: dict) -> None:
    # Census columns are deliberately NOT touched (2026-12-19): the
    # census is independent evidence with its own <=120 s freshness
    # and supply proof judged in the API. Nulling it on every sample
    # refresh annulled a still-fresh dual census whenever the sample
    # cycle landed first, so the accounted bound oscillated between
    # census-proven and arithmetic with no new information.
    await conn.execute(
        """INSERT INTO collector_holder_sample_observations
           (mint,provider_id,slot,observed_at,owner_program,supply_raw,
            account_count,top10_account_balance_pct,mapped_owner_count,
            mapped_account_count,owner_mapping_coverage_pct,accounts)
           VALUES($1,$2,$3,$4,$5,$6::numeric,$7,$8::numeric,$9,$10,$11::numeric,$12::jsonb)
           ON CONFLICT(mint,provider_id) DO UPDATE SET
             slot=EXCLUDED.slot,observed_at=EXCLUDED.observed_at,
             owner_program=EXCLUDED.owner_program,supply_raw=EXCLUDED.supply_raw,
             account_count=EXCLUDED.account_count,
             top10_account_balance_pct=EXCLUDED.top10_account_balance_pct,
             mapped_owner_count=EXCLUDED.mapped_owner_count,
             mapped_account_count=EXCLUDED.mapped_account_count,
             owner_mapping_coverage_pct=EXCLUDED.owner_mapping_coverage_pct,
             accounts=EXCLUDED.accounts""",
        sample["mint"], sample["provider_id"], sample["slot"], sample["observed_at"],
        sample["owner_program"], sample["supply_raw"], sample["account_count"],
        sample["top10_account_balance_pct"], sample["mapped_owner_count"],
        sample["mapped_account_count"], sample["owner_mapping_coverage_pct"],
        json.dumps(sample["accounts"]),
    )


async def persist_holder_sample(pool, sample: dict) -> None:
    async with pool.acquire() as conn:
        await _upsert_holder_sample(conn, sample)


async def persist_holder_sample_pair(pool, samples) -> None:
    """Persist both witnesses atomically (2026-12-19).

    One transaction under a per-mint advisory xact lock (shared with
    the census pair persist, so sample and census pairs for a mint
    can never interleave half-written). A partial fetch never reaches
    here: the caller persists neither side, so a lone fresh sample
    cannot overwrite one half of the previous coherent pair and
    manufacture a disagreement (or a false agreement) in the API.
    A fetched pair that disagrees IS persisted: the API revalidates
    agreement and fails closed on the named reason.
    """
    samples = list(samples)
    if len(samples) != 2:
        raise ValueError("holder_sample_pair_requires_two")
    if samples[0]["provider_id"] == samples[1]["provider_id"]:
        raise ValueError("holder_sample_pair_requires_distinct_providers")
    mint = samples[0]["mint"]
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock("
                "hashtextextended($1, $2))",
                f"holder_pair:{mint}", _HOLDER_PAIR_LOCK_SEED)
            for sample in samples:
                await _upsert_holder_sample(conn, sample)


async def observe_holder_sample_with_quorum(pool, session, providers, mint: str,
                                            owner_program: str, supply_raw: str,
                                            charge_retry=None) -> dict:
    results = await asyncio.gather(
        *(fetch_holder_sample(session, provider, mint, owner_program, supply_raw)
          for provider in providers), return_exceptions=True)
    samples = []
    failures = []
    for provider, result in zip(providers, results):
        if isinstance(result, Exception):
            # Keep diagnostics useful without ever logging endpoint URLs or credentials.
            reason = _safe_failure_reason(result)
            failures.append({"provider_id": provider.provider_id, "reason": reason})
            continue
        samples.append(result)
    if (len(samples) == 1 and charge_retry is not None
            and len(failures) == 1
            and failures[0]["reason"] == "holder_mapping_slot_mismatch"):
        # Batch 46: a mapping slot mismatch is a timing artifact of
        # one provider's own two legs (see _fetch_holder_sample_locked),
        # not evidence about holders: the surviving sample proves
        # nothing alone and the failed provider may simply have lost
        # its inter-leg race against the limiter queue. Re-read the
        # failed provider once, charged against the same monthly caps
        # exactly like the slot-spread/overlap retry below, and judge
        # the completed pair by the unchanged agreement bar. Any
        # other failure class keeps the fail-closed partial.
        failed_provider = next(
            p for p in providers
            if p.provider_id == failures[0]["provider_id"])
        if await charge_retry(failed_provider):
            try:
                retry = await fetch_holder_sample(
                    session, failed_provider, mint, owner_program,
                    supply_raw)
            except Exception as exc:
                failures.append({
                    "provider_id": failed_provider.provider_id,
                    "reason": _safe_failure_reason(exc),
                })
            else:
                samples.append(retry)
                failures = []
                LOG.info(
                    "holders_mapping_retry mint=%s provider=%s "
                    "recovered=true",
                    mint[:10], failed_provider.provider_id)
    if len(samples) != 2:
        # Partial failure persists NEITHER side (2026-12-19): the
        # previous coherent pair stays intact for the API instead of
        # one half being overwritten by an uncorroborated sample.
        return {"status": "partial", "provider_count": len(samples), "failure_reasons": failures}
    a, b = samples
    verdict = holder_agreement(a, b)
    if (charge_retry is not None
            and verdict["reason"] in (
                "holders_dual_disagreement:slot_spread",
                "holders_dual_disagreement:account_overlap")):
        # Slot spread alone (2026-12-18 production: spread 35-128 from
        # one provider answering an older confirmed slot) and account
        # overlap alone (2026-12-22: top-20 boundary tie churn between
        # providers at spread 0-1, top10/supply agreeing) are timing
        # artifacts, not disagreement about holders: re-read one
        # provider once, charged against the same monthly caps, and
        # judge the new pair by the unchanged agreement bar.
        older = (0 if int(a["slot"]) <= int(b["slot"]) else 1) \
            if verdict["reason"].endswith("slot_spread") else 1
        retry_wait = holder_retry_wait_seconds(providers[older].provider_id)
        if retry_wait > 10.0:
            # Condemned retry (batch 20): do not charge or re-read;
            # persist the disagreement and let backoff re-buy the
            # aligned pair.
            LOG.info(
                "holders_retry_skipped_condemned mint=%s provider=%s "
                "wait_seconds=%.1f reason=%s",
                mint[:10], providers[older].provider_id, retry_wait,
                verdict["reason"])
        elif await charge_retry(providers[older]):
            try:
                retry = await fetch_holder_sample(
                    session, providers[older], mint, owner_program, supply_raw)
            except Exception as exc:
                failures.append({
                    "provider_id": providers[older].provider_id,
                    "reason": _safe_failure_reason(exc),
                })
            else:
                samples[older] = retry
                a, b = samples
                verdict = holder_agreement(a, b)
                LOG.info(
                    "holders_slot_spread_retry mint=%s provider=%s "
                    "slot_spread=%s agreement=%s",
                    mint[:10], providers[older].provider_id,
                    verdict["slot_spread"], verdict["agreement"],
                )
    # Atomic pair persist, disagreement included: both witnesses land
    # together or not at all; the API revalidates the verdict.
    await persist_holder_sample_pair(pool, samples)
    agreement = verdict["agreement"]
    slot_spread = verdict["slot_spread"]
    fresh = all(0 <= (datetime.now(timezone.utc) - x["observed_at"]).total_seconds() <= 120 for x in samples)
    return {
        "status": "available" if agreement and fresh else "partial",
        "provider_count": 2, "agreement": agreement, "slot_spread": slot_spread,
        "disagreement_reason": verdict["reason"],
        "fresh": fresh,
        "top10_account_balance_pct": verdict["top10_account_balance_pct"],
        "account_count": a["account_count"] if agreement else 0,
        "mapped_owner_count": a["mapped_owner_count"] if agreement else 0,
        "owner_mapping_coverage_pct": a["owner_mapping_coverage_pct"] if agreement else None,
        "sample_scope": "top_20_token_accounts_only_not_complete_holder_distribution",
        "accounts": a["accounts"] if agreement else [],
        "failure_reasons": failures,
    }


def _validated_holder_charge(provider: HolderProvider,
                             methods: dict | None):
    """(methods, cost) or None when kind/cost/cap is unknown.

    An unknown kind has no known cost or cap and never charges --
    callers must not fall back uncharged.
    """
    if provider.kind not in HOLDER_CAP_ENV:
        LOG.warning(
            "holders_budget_unknown_kind provider=%s kind=%s",
            provider.provider_id, provider.kind)
        return None
    methods = methods or HOLDER_METHOD_COSTS.get(provider.kind)
    if (not methods or any(
            not isinstance(method, str) or not method
            or isinstance(method_cost, bool)
            or not isinstance(method_cost, int) or method_cost <= 0
            for method, method_cost in methods.items())):
        LOG.warning(
            "holders_budget_unknown_kind provider=%s kind=%s",
            provider.provider_id, provider.kind)
        return None
    return methods, sum(methods.values())


async def _charge_holder_budget_pair(pool, charges) -> HolderProvider | None:
    """Charge a dual-provider read atomically: both witnesses or none.

    ``charges`` is a sequence of ``(provider, methods)`` (methods
    None = the provider kind's sample costs). Returns None when
    every charge landed, else the provider whose cap/unknown kind
    refused -- in which case NOTHING was charged (2026-12-23
    batch 5: sequential charging burned the first provider's
    monthly cap whenever the second was exhausted, with no
    possible dual agreement to show for it).

    One transaction under per-provider/month advisory locks taken
    in provider_id order (pair-vs-pair cannot deadlock; a single
    charge holds one lock and never waits for a second). Every
    cap is checked before any insert, and the shared Alchemy CU
    budget is accounted only after all DB caps pass, so a refused
    pair spends neither DB cap nor shared CU. If an insert fails
    after the in-memory Alchemy accounting, that meter only
    over-counts (conservative, as before). Charges are recorded
    before the calls, so attempted usage is what caps enforce,
    and they survive restarts in
    ``collector_holder_provider_usage`` (migration 109).
    """
    charges = list(charges)
    if not charges:
        raise ValueError("holder_budget_pair_requires_charges")
    if len({provider.provider_id for provider, _ in charges}) != len(charges):
        raise ValueError("holder_budget_pair_requires_distinct_providers")
    prepared = []
    for provider, methods in charges:
        validated = _validated_holder_charge(provider, methods)
        if validated is None:
            return provider
        methods, cost = validated
        prepared.append((provider, methods, cost,
                         holder_monthly_cap(provider.kind)))
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    totals: dict[str, int] = {}
    async with pool.acquire() as conn:
        async with conn.transaction():
            for provider, _methods, _cost, _cap in sorted(
                    prepared, key=lambda item: item[0].provider_id):
                await conn.execute(
                    "SELECT pg_advisory_xact_lock("
                    "hashtextextended($1, 731984213))",
                    f"holder_budget:{provider.provider_id}:{month}")
            for provider, _methods, cost, cap in prepared:
                used = await conn.fetchval(
                    """SELECT COALESCE(SUM(units_spent), 0)
                       FROM collector_holder_provider_usage
                       WHERE provider_id=$1 AND to_char(usage_day, 'YYYY-MM')=$2""",
                    provider.provider_id, month,
                )
                used = int(used or 0)
                totals[provider.provider_id] = used + cost
                if used + cost > cap:
                    LOG.warning(
                        "holders_budget_exhausted provider=%s kind=%s used=%s cap=%s",
                        provider.provider_id, provider.kind, used, cap,
                    )
                    return provider
            alchemy_cost = sum(
                cost for provider, _m, cost, _c in prepared
                if provider.kind == "alchemy")
            if alchemy_cost:
                from .alchemy_tiebreak import try_account_cus
                if not try_account_cus(alchemy_cost):
                    provider = next(
                        provider for provider, _m, _cost, _c in prepared
                        if provider.kind == "alchemy")
                    LOG.warning(
                        "holders_budget_exhausted provider=%s kind=alchemy_shared_cu used=%s cap=%s",
                        provider.provider_id,
                        totals[provider.provider_id] - alchemy_cost,
                        holder_monthly_cap("alchemy"),
                    )
                    return provider
            for provider, methods, _cost, _cap in prepared:
                for method, method_cost in methods.items():
                    await conn.execute(
                        """INSERT INTO collector_holder_provider_usage
                             (usage_day, provider_id, method, units_spent, call_count, updated_at)
                           VALUES (CURRENT_DATE, $1, $2, $3, 1, now())
                           ON CONFLICT (usage_day, provider_id, method) DO UPDATE SET
                             units_spent = collector_holder_provider_usage.units_spent + EXCLUDED.units_spent,
                             call_count = collector_holder_provider_usage.call_count + 1,
                             updated_at = now()""",
                        provider.provider_id, method, method_cost,
                    )
    for provider, methods, cost, cap in prepared:
        if provider.kind == "alchemy":
            # Persistent shared-CU record after the atomic charge
            # commits; a recorder failure only over-counts in
            # memory (conservative).
            from .alchemy_tiebreak import record_tiebreaker_cu
            for method, method_cost in methods.items():
                await record_tiebreaker_cu(method, method_cost)
        total = totals[provider.provider_id]
        if cap > 0 and total >= cap * 0.5 and _holder_budget_warning_month.get(provider.kind) != month:
            _holder_budget_warning_month[provider.kind] = month
            LOG.warning(
                "holders_budget_warning provider=%s kind=%s used=%s cap=%s percent=%s",
                provider.provider_id, provider.kind, total, cap,
                round(100 * total / cap, 1),
            )
        LOG.info(
            "holders_usage provider=%s kind=%s sample_cost=%s month_used=%s cap=%s",
            provider.provider_id, provider.kind, cost, total, cap,
        )
    return None


async def _charge_holder_budget(pool, provider: HolderProvider,
                                methods: dict | None = None) -> bool:
    """Charge one provider read against its monthly cap.

    Single-witness charges (census fallback/retry, slot-coverage
    fallback) keep the same atomic check-and-charge; dual reads
    use :func:`_charge_holder_budget_pair` so a refused second
    witness never burns the first.
    """
    return await _charge_holder_budget_pair(pool, [(provider, methods)]) is None

async def fetch_holder_census(session, provider, mint: str, owner_program: str,
                              supply_raw: str) -> dict:
    """Enumerate the mint's token accounts on one provider.

    dataSlice keeps only mint+owner+amount (72 bytes/account) so a
    dispersed mint stays a bounded response; accounts beyond the cap
    fail closed instead of silently truncating the accounted supply.
    """
    result = await _rpc(session, provider, "getProgramAccounts", [
        owner_program,
        {"encoding": "base64", "commitment": "confirmed", "withContext": True,
         "dataSlice": {"offset": 0, "length": 72},
         "filters": [{"memcmp": {"offset": 0, "bytes": mint}}]},
    ])
    slot = result["context"].get("slot")
    values = result.get("value")
    if not isinstance(slot, int) or not isinstance(values, list):
        raise HolderSampleError("census_unavailable")
    if len(values) > HOLDER_CENSUS_ACCOUNT_CAP:
        raise HolderSampleError("census_account_cap_exceeded")
    supply = int(supply_raw)
    accounted = 0
    owner_amounts: dict[str, int] = {}
    seen = set()
    for item in values:
        if not isinstance(item, dict) or not isinstance(item.get("pubkey"), str):
            raise HolderSampleError("census_invalid_item")
        if item["pubkey"] in seen:
            raise HolderSampleError("census_duplicate_account")
        seen.add(item["pubkey"])
        account = item.get("account") or {}
        if account.get("owner") != owner_program:
            raise HolderSampleError("census_owner_program_mismatch")
        encoded = account.get("data")
        if not isinstance(encoded, list) or len(encoded) < 2 or encoded[1] != "base64":
            raise HolderSampleError("census_unexpected_encoding")
        raw = base64.b64decode(encoded[0], validate=True)
        if len(raw) < 72 or raw[0:32] != _b58decode(mint):
            raise HolderSampleError("census_mint_mismatch")
        amount = int.from_bytes(raw[64:72], "little")
        accounted += amount
        owner = _b58encode(raw[32:64])
        owner_amounts[owner] = owner_amounts.get(owner, 0) + amount
    if accounted > supply:
        raise HolderSampleError("census_accounted_exceeds_supply")
    return {
        "provider_id": provider.provider_id, "mint": mint, "slot": slot,
        "observed_at": datetime.now(timezone.utc),
        "accounted_raw": str(accounted), "account_count": len(values),
        "supply_raw": str(supply), "owner_amounts": owner_amounts,
    }


def census_agreement(first: dict, second: dict) -> dict:
    """Dual census agreement: same supply, slot spread <=32, accounted
    share within 0.50pp. Reported accounted is the smaller (bound
    stays conservative)."""
    slot_spread = abs(int(first["slot"]) - int(second["slot"]))
    supply = int(first["supply_raw"])
    reasons = []
    if str(first.get("supply_raw")) != str(second.get("supply_raw")):
        reasons.append("supply")
    if slot_spread > HOLDER_SLOT_SPREAD_MAX:
        reasons.append("slot_spread")
    pcts = [Decimal(int(x["accounted_raw"])) * 100 / Decimal(supply)
            for x in (first, second)] if supply > 0 else []
    if len(pcts) != 2 or abs(pcts[0] - pcts[1]) > HOLDER_TOP10_TOLERANCE_PCT:
        reasons.append("accounted_tolerance")
    # Owner-aware: both witnesses must have summed the same related
    # set (digest) and agree on its total within tolerance. A census
    # without related proof cannot lower the related bound.
    related = [x.get("related_raw") for x in (first, second)]
    digests = [x.get("related_digest") for x in (first, second)]
    if any(v is None for v in related) or not all(
            isinstance(d, str) and d for d in digests):
        reasons.append("related_missing")
    elif digests[0] != digests[1]:
        reasons.append("related_digest")
    elif supply > 0:
        rpcts = [Decimal(int(v)) * 100 / Decimal(supply) for v in related]
        if abs(rpcts[0] - rpcts[1]) > HOLDER_TOP10_TOLERANCE_PCT:
            reasons.append("related_tolerance")
    agreement = not reasons
    return {
        "agreement": agreement,
        "reason": None if agreement else "census_dual_disagreement:" + ",".join(reasons),
        "slot_spread": slot_spread,
        "accounted_raw": str(min(int(first["accounted_raw"]),
                                 int(second["accounted_raw"]))) if agreement else None,
        "accounted_pct": str(min(pcts).quantize(Decimal("0.0001"))) if agreement else None,
        "related_raw": str(max(int(v) for v in related)) if agreement else None,
        "related_digest": digests[0] if agreement else None,
    }


async def _update_holder_census(conn, census: dict, status: str,
                                reason: str | None) -> None:
    result = await conn.execute(
        """UPDATE collector_holder_sample_observations
           SET census_accounted_raw=$3::numeric,census_account_count=$4,
               census_slot=$5,census_observed_at=$6,census_status=$7,
               census_reason=$8,census_provider_id=$9,
               census_supply_raw=$10::numeric,
               census_related_raw=$11::numeric,
               census_related_digest=$12
           WHERE mint=$1 AND provider_id=$2""",
        census["mint"], census.get("row_provider_id", census["provider_id"]),
        census.get("accounted_raw"), census.get("account_count"),
        census.get("slot"), census.get("observed_at"), status, reason,
        census["provider_id"], census.get("supply_raw"),
        census.get("related_raw"), census.get("related_digest"),
    )
    # A census persisted onto a row that does not exist is silently
    # lost evidence (2026-12-18: substituted solana-public census
    # updated 0 rows, bound stayed arithmetic forever). Fail named.
    if not str(result).endswith(" 1"):
        raise RuntimeError(
            "census_persist_row_missing:"
            f"{census.get('row_provider_id', census['provider_id'])}")


async def _persist_holder_census(pool, census: dict, status: str,
                                 reason: str | None) -> None:
    async with pool.acquire() as conn:
        await _update_holder_census(conn, census, status, reason)


async def _persist_holder_census_pair(pool, censuses, status: str,
                                      reason: str | None) -> None:
    """Persist both census witnesses atomically (2026-12-19).

    One transaction under the same per-mint advisory xact lock as
    the sample pair: a missing row or any failure rolls BOTH sides
    back, so the API can never read a half-updated census pair (one
    fresh witness beside one stale witness judged as dual). A
    disagreement persists as status='failed' on both rows; a partial
    fetch persists neither side (caller returns before here).
    """
    censuses = list(censuses)
    if len(censuses) != 2:
        raise ValueError("holder_census_pair_requires_two")
    if censuses[0]["provider_id"] == censuses[1]["provider_id"]:
        raise ValueError("holder_census_pair_requires_distinct_providers")
    mint = censuses[0]["mint"]
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock("
                "hashtextextended($1, $2))",
                f"holder_pair:{mint}", _HOLDER_PAIR_LOCK_SEED)
            for census in censuses:
                await _update_holder_census(conn, census, status, reason)


async def _load_related_set(pool, mint: str):
    """(creator, related_set, digest) or (None, None, None).

    Same definition as strategy_evidence._related_set: funding links
    agreement>=2 (creator->dest, funder-of-creator->dest) plus
    provider-confirmed graph edges involving the creator. Excluded
    venue wallets are not removed here, so related may overstate
    (conservative), never understate.
    """
    async with pool.acquire() as conn:
        creator = await conn.fetchval(
            "SELECT creator FROM token_launches WHERE mint=$1", mint)
        if not isinstance(creator, str) or not creator:
            return None, None, None
        # Shared index-driven UNION spelling (batch 7); the OR
        # spelling seq-scanned the whole funding table per census.
        links = await conn.fetch(
            creator_funding_links_sql("$1::text") + "\n               LIMIT 2001",
            creator)
        if len(links) > 2000:
            return None, None, None
        edges = await conn.fetch(
            """SELECT from_entity_id, to_entity_id
               FROM wallet_graph_edges e
               WHERE relation IN ('funded_by','cluster_candidate')
                 AND (from_entity_id=$1 OR to_entity_id=$1)
                 AND (SELECT COUNT(DISTINCT provider_id)
                      FROM wallet_graph_evidence ev
                      WHERE ev.edge_id=e.id) >= 2
               LIMIT 501""", creator)
        if len(edges) > 500:
            return None, None, None
    sources = {r["source_wallet"] for r in links
               if r["destination_wallet"] == creator}
    related = {r["destination_wallet"] for r in links
               if r["source_wallet"] == creator}
    related |= {r["destination_wallet"] for r in links
                if r["source_wallet"] in sources}
    for edge in edges:
        related |= {edge["from_entity_id"], edge["to_entity_id"]}
    related = {w for w in related if isinstance(w, str) and w != creator}
    from collector.strategy_evidence import related_set_digest
    return creator, related, related_set_digest(creator, related)


async def _census_fresh_existing(pool, mint, row_provider_ids, supply_raw):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT provider_id, census_status, census_observed_at,
                      census_supply_raw::text AS census_supply_raw,
                      census_related_digest
               FROM collector_holder_sample_observations
               WHERE mint=$1 AND provider_id = ANY($2::text[])""",
            mint, list(row_provider_ids))
    if len(rows) != 2:
        return False
    now = datetime.now(timezone.utc)
    return all(
        r["census_status"] == "available"
        and r["census_observed_at"] is not None
        and 0 <= (now - r["census_observed_at"]).total_seconds() < 60
        and r["census_supply_raw"] == str(supply_raw)
        and r["census_related_digest"]
        for r in rows)


async def _observe_holder_census(pool, session, providers, mint, owner_program,
                                 supply_raw, sample_accounts) -> dict:
    """Census only when the top-20 bound cannot pass (accounted <=75%).

    Charged before calling, both providers or neither; any failure
    keeps the top-20 bound intact with a named reason.
    """
    supply = int(supply_raw)
    top20 = sum(int(a["amount_raw"]) for a in sample_accounts)
    if supply <= 0 or top20 * 4 > supply * 3:
        return {"status": "not_needed_top20_accounted_above_75"}
    # Alchemy free 429s getProgramAccounts: substitute solana-public
    # upfront instead of burning a charged 429 every hot cycle. The
    # census still persists onto the *sample row* of the provider it
    # substitutes (row_providers), with census_provider_id recording
    # who actually enumerated; substituting the row identity too made
    # the UPDATE hit 0 rows and silently lost every census
    # (2026-12-18 production: bound stayed arithmetic at 80%).
    # Parallel census (2026-12-22): the two witnesses are distinct
    # providers, each call still passes its own per-provider pacing
    # gate in _rpc, and both charges are taken upfront, so quota
    # spend is unchanged. Sequential enumeration added the first
    # call's full latency to the slot spread judged at <=32 slots
    # (~12.8 s), making agreement a latency race on dispersed
    # mints; firing both together aligns the context slots.
    pairs = [
        (provider,
         HolderProvider("solana-public",
                        os.getenv("SOLANA_PROVIDER_B_HTTP",
                                  "https://api.mainnet-beta.solana.com"),
                        "solana-public")
         if provider.kind == "alchemy" else provider)
        for provider in providers]
    pairs.sort(key=lambda pair: 0 if pair[1].kind == "solana-public" else 1)
    row_providers = [row for row, _actual in pairs]
    actual_providers = [actual for _row, actual in pairs]
    # A fresh dual census (<60 s, same supply) is not re-spent: the
    # gate allows 120 s, so re-enumerating every sample cycle only
    # burns quota and risks overwriting valid evidence with a
    # transient failure.
    if await _census_fresh_existing(
            pool, mint, [p.provider_id for p in row_providers], supply_raw):
        return {"status": "available_fresh_existing"}
    creator, related, digest = await _load_related_set(pool, mint)
    if related is None:
        return {"status": "failed", "reason": "census_related_set_unknown"}
    for provider in actual_providers:
        if provider.kind not in HOLDER_CENSUS_COSTS:
            # No known census cost/cap: never charge sample costs
            # for a census, never call uncharged.
            return {"status": "failed",
                    "reason": f"census_provider_kind_unknown:{provider.kind}"}
    # A witness on its getProgramAccounts 429 circuit cannot agree,
    # so charging either provider would burn monthly cap with no
    # possible progress (the census-due retry cadence makes this
    # the common failure loop). Fail named, charge neither.
    for provider in actual_providers:
        if provider_method_cooldown_remaining(
                provider.provider_id, "getProgramAccounts") > 0:
            return {"status": "failed",
                    "reason": "census_provider_method_circuit_open:"
                              f"{provider.provider_id}"}
    # Both witnesses charged atomically or neither (batch 5).
    refused = await _charge_holder_budget_pair(pool, [
        (provider, HOLDER_CENSUS_COSTS.get(provider.kind))
        for provider in actual_providers])
    if refused is not None:
        return {"status": "failed",
                "reason": f"census_monthly_cap_exhausted:{refused.kind}"}
    censuses, failures = [], []
    census_providers, census_actual = [], []
    attempted_ids = {provider.provider_id for provider in actual_providers}
    results = await asyncio.gather(*(
        fetch_holder_census(session, provider, mint, owner_program, supply_raw)
        for provider in actual_providers
    ), return_exceptions=True)
    for row_provider, provider, result in zip(
            row_providers, actual_providers, results):
        if isinstance(result, Exception):
            failures.append({"provider_id": provider.provider_id,
                             "reason": _safe_failure_reason(result)})
        else:
            censuses.append(result)
            census_providers.append(row_provider)
            census_actual.append(provider)
    actual_providers = census_actual
    if len(censuses) == 1:
        # Alchemy free tier 429s getProgramAccounts (2026-12-18
        # production); solana-public (provider B) serves it inside
        # its free method budget at census cadence. Dual agreement
        # still required, provenance recorded per row.
        fallback = HolderProvider(
            "solana-public",
            os.getenv("SOLANA_PROVIDER_B_HTTP",
                      "https://api.mainnet-beta.solana.com"),
            "solana-public",
        )
        # Charged against its own named cap before the call; an
        # exhausted/unknown quota means no fallback, never an
        # uncharged getProgramAccounts on the decode pair. A
        # solana-public census that was already attempted (and
        # failed) is never re-spent as its own fallback.
        if (fallback.provider_id not in attempted_ids
                and not await _charge_holder_budget(
                pool, fallback, HOLDER_CENSUS_COSTS[fallback.kind])):
            failures.append({
                "provider_id": "solana-public",
                "reason": "census_monthly_cap_exhausted:solana-public"})
            censuses = censuses[:1]
            return {"status": "failed",
                    "reason": "census_monthly_cap_exhausted:solana-public",
                    "failure_reasons": failures}
        if fallback.provider_id in attempted_ids:
            # solana-public already attempted (survivor or failure);
            # a second solana-public census would not be dual
            # agreement and would burn quota for no new witness.
            pass
        else:
            try:
                censuses.append(await fetch_holder_census(
                    session, fallback, mint, owner_program, supply_raw))
                failed_row = next(
                    p for p in row_providers
                    if p.provider_id != census_providers[0].provider_id)
                census_providers = [census_providers[0], failed_row]
                actual_providers = [actual_providers[0], fallback]
                failures = []
            except Exception as exc:
                failures.append({"provider_id": "solana-public",
                                 "reason": _safe_failure_reason(exc)})
    if len(censuses) != 2:
        reason = failures[0]["reason"] if failures else "census_partial"
        LOG.warning("holders_census_failed mint=%s failures=%s", mint[:10], failures)
        return {"status": "failed", "reason": reason, "failure_reasons": failures}
    def _stamp(census):
        amounts = census.get("owner_amounts") or {}
        census["related_raw"] = str(
            sum(amounts.get(w, 0) for w in related))
        census["related_digest"] = digest
        return census
    for census in censuses:
        _stamp(census)
    verdict = census_agreement(censuses[0], censuses[1])
    if verdict["reason"] == "census_dual_disagreement:slot_spread":
        # Same timing artifact as the holder sample (spread 35 > 32 in
        # production left the related bound at 42-80% with observed
        # 0): one charged re-read of the older-slot census, judged by
        # the unchanged dual-agreement bar. Cap-exhausted = no retry,
        # top-20 bound stays, fail-closed.
        older = 0 if int(censuses[0]["slot"]) <= int(censuses[1]["slot"]) else 1
        retry_provider = actual_providers[older]
        # Unknown kind = no known cost/cap = no retry (never an
        # uncharged fallback re-read).
        charged = (
            retry_provider.kind in HOLDER_CENSUS_COSTS
            and await _charge_holder_budget(
                pool, retry_provider, HOLDER_CENSUS_COSTS[retry_provider.kind]))
        if charged:
            try:
                censuses[older] = _stamp(await fetch_holder_census(
                    session, retry_provider, mint, owner_program, supply_raw))
                verdict = census_agreement(censuses[0], censuses[1])
                LOG.info(
                    "holders_census_slot_spread_retry mint=%s provider=%s "
                    "slot_spread=%s agreement=%s",
                    mint[:10], retry_provider.provider_id,
                    verdict["slot_spread"], verdict["agreement"],
                )
            except Exception as exc:
                LOG.warning(
                    "holders_census_slot_spread_retry_failed mint=%s reason=%s",
                    mint[:10], _safe_failure_reason(exc))
    fresh = all(0 <= (datetime.now(timezone.utc) - c["observed_at"]).total_seconds() <= 120
                for c in censuses)
    status = "available" if verdict["agreement"] and fresh else "failed"
    reason = verdict["reason"] or (None if fresh else "census_stale")
    if status != "available" and await _census_fresh_existing(
            pool, mint, [p.provider_id for p in census_providers],
            supply_raw):
        # Never overwrite a still-fresh dual census with a failed
        # re-read; the fresh pair remains the evidence.
        return {"status": "available_fresh_existing", "reason": reason,
                **verdict}
    await _persist_holder_census_pair(
        pool,
        [{**census, "row_provider_id": provider.provider_id}
         for census, provider in zip(censuses, census_providers)],
        status, reason)
    LOG.info(
        "holders_census mint=%s status=%s accounted_pct=%s accounts=%s slot_spread=%s reason=%s",
        mint[:10], status, verdict["accounted_pct"],
        [c["account_count"] for c in censuses], verdict["slot_spread"], reason,
    )
    return {"status": status, "reason": reason, **verdict,
            "account_counts": [c["account_count"] for c in censuses]}

# Census queue (batch 5 rework): the queue carries mint ids and
# _CENSUS_PENDING maps mint -> freshest payload, so a duplicate
# enqueue REPLACES the queued payload (supply/accounts from the
# newest sample) instead of being dropped behind the stale one.
# The worker revalidates the mint is still hot at dequeue (a mint
# that left the hot set while queued must not spend census quota)
# and the whole queued+running census is bounded by a total
# deadline from the freshest enqueue: past it the payload's
# sample is too old to anchor a census inside the 120 s evidence
# bound, so it is dropped named and the token-risk census-due
# SQL re-triggers from persisted state. 60 s matches the census
# refresh age the due SQL uses.
# Batch 20: 60 -> 90 s. One serial census worker with a 60 s
# total deadline made the second hot mint's census expire behind
# the first, and census-due SQL then re-bought the holder pair
# only to re-enqueue. Freshness/digest are still judged in the
# API at <=120 s; the deadline is self-imposed, not the gate's.
# Batch 47: the dequeue revalidation (_census_mint_still_hot)
# uses the batch-39 spend predicate (hot state OR near-gate),
# not the hot state alone: near-gate censuses enqueued on a
# proven spend were skipped at dequeue and re-bought in a loop.
CENSUS_TOTAL_DEADLINE_SECONDS = 90.0
_CENSUS_QUEUE: asyncio.Queue | None = None
_CENSUS_PENDING: dict[str, tuple] = {}
_CENSUS_WORKER: asyncio.Task | None = None


def _enqueue_holder_census(pool, session, providers, mint, owner_program,
                           supply_raw, sample_accounts) -> dict:
    global _CENSUS_QUEUE, _CENSUS_WORKER
    supply = int(supply_raw)
    top20 = sum(int(a["amount_raw"]) for a in sample_accounts)
    if supply <= 0 or top20 * 4 > supply * 3:
        return {"status": "not_needed_top20_accounted_above_75"}
    payload = (pool, session, providers, mint, owner_program,
               supply_raw, sample_accounts, time.monotonic())
    if mint in _CENSUS_PENDING:
        _CENSUS_PENDING[mint] = payload
        return {"status": "queued_duplicate_replaced"}
    if _CENSUS_QUEUE is None:
        _CENSUS_QUEUE = asyncio.Queue(maxsize=8)
    try:
        _CENSUS_QUEUE.put_nowait(mint)
    except asyncio.QueueFull:
        return {"status": "failed", "reason": "census_queue_full"}
    _CENSUS_PENDING[mint] = payload
    if _CENSUS_WORKER is None or _CENSUS_WORKER.done():
        _CENSUS_WORKER = asyncio.create_task(_holder_census_worker())
    return {"status": "queued"}


async def _census_mint_still_hot(pool, mint: str) -> bool:
    """Census eligibility revalidation at dequeue; any doubt fails closed.

    Batch 47: the predicate is the spend gate itself. Batch 39
    extended holder/census spend to near-gate tier 1, re-proven at
    spend time against the shared near_gate_sql (worker
    _holder_spend_allowed), but this revalidation kept the pre-39
    bar -- candidate_state exactly 'awaiting_engine_input' at the
    dequeue instant. Only one mint holds that state at a time, so a
    near-gate census was enqueued on a fresh dual sample and then
    skipped, census-due re-bought the sample pair, and the loop
    repeated without the census ever running (production
    2026-12-26 post-batch-46: 18 of 51 census worker lines
    skipped_not_hot, every one an awaiting_evidence mint). Judge
    dequeue by the same definition that authorized the spend --
    hot state OR near_gate_sql on the live queue row -- so a mint
    that decayed out of both still skips, fail-closed, and a mint
    still rising toward the gate gets its census completed before
    promotion instead of starting it there.
    """
    try:
        async with pool.acquire() as conn:
            allowed = await conn.fetchval(
                f"""SELECT c.candidate_state='awaiting_engine_input'
                          OR ({near_gate_sql('c')})
                     FROM paper_candidate_queue c WHERE c.mint=$1""",
                mint)
    except Exception:
        return False
    return allowed is True


async def _holder_census_worker() -> None:
    while True:
        mint = await _CENSUS_QUEUE.get()
        payload = _CENSUS_PENDING.pop(mint, None)
        try:
            if payload is None:
                continue
            (pool, session, providers, _mint, owner, supply,
             accounts, enqueued_at) = payload
            remaining = CENSUS_TOTAL_DEADLINE_SECONDS - (
                time.monotonic() - enqueued_at)
            if remaining <= 0:
                LOG.warning(
                    "holders_census mint=%s status=failed "
                    "reason=census_queue_deadline_expired", mint[:10])
                continue
            if not await _census_mint_still_hot(pool, mint):
                LOG.info(
                    "holders_census mint=%s status=skipped_not_hot "
                    "reason=census_mint_left_hot_set", mint[:10])
                continue
            remaining = CENSUS_TOTAL_DEADLINE_SECONDS - (
                time.monotonic() - enqueued_at)
            if remaining <= 0:
                LOG.warning(
                    "holders_census mint=%s status=failed "
                    "reason=census_queue_deadline_expired", mint[:10])
                continue
            census = await asyncio.wait_for(
                _observe_holder_census(
                    pool, session, providers, mint, owner, supply,
                    accounts),
                timeout=remaining)
            LOG.info("holders_census mint=%s status=%s reason=%s",
                     mint[:10], census.get("status"),
                     census.get("reason"))
        except asyncio.TimeoutError:
            # Total deadline spent (charges already taken stay
            # charged; attempted usage is what caps enforce). The
            # census-due SQL re-triggers while the mint stays hot.
            LOG.warning(
                "holders_census mint=%s status=failed "
                "reason=census_total_deadline_expired", mint[:10])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # census must never kill token-risk
            LOG.warning("holders_census_failed mint=%s error_type=%s",
                        mint[:10], type(exc).__name__)
        finally:
            _CENSUS_QUEUE.task_done()


def _reset_census_queue_for_tests() -> None:
    global _CENSUS_QUEUE, _CENSUS_WORKER
    if _CENSUS_WORKER is not None and not _CENSUS_WORKER.done():
        _CENSUS_WORKER.cancel()
    _CENSUS_QUEUE = None
    _CENSUS_PENDING.clear()
    _CENSUS_WORKER = None

async def observe_holder_sample_external(pool, session, mint: str,
                                         owner_program: str, supply_raw: str) -> dict:
    """Hot-set holder sample from Alchemy + Helius with dual agreement.

    Exactly two configured providers are required: a missing key is a
    named gap (``holder_provider_not_configured:<kind>``), never a
    silent single-provider sample. Both samples are persisted with
    their provider provenance even on disagreement; the verdict is
    fail-closed (``partial``) unless :func:`holder_agreement` passes
    and both samples are fresh (<=120 s).
    """
    configured = configured_holder_providers()
    if len(configured) != 2:
        failures = holder_provider_gap_reasons()
        LOG.warning(
            "holders_dual_unavailable mint=%s failures=%s", mint[:10], failures,
        )
        return {"status": "partial", "provider_count": 0, "failure_reasons": failures}
    providers = [HolderProvider(pid, url, kind) for pid, url, kind in configured]
    now = time.monotonic()
    backoff_until = _HOLDER_MINT_BACKOFF_UNTIL.get(mint)
    if backoff_until is not None and now < backoff_until:
        reason = _HOLDER_MINT_BACKOFF_REASON.get(mint, "unknown")
        backoff_provider, _, backoff_reason = reason.partition(":")
        return {"status": "partial", "provider_count": 0,
                "failure_reasons": [{"provider_id": backoff_provider or providers[0].provider_id,
                                     "reason": f"holders_sample_backoff:{backoff_reason or reason}"}]}
    # A provider in method cooldown cannot agree, so charging either
    # provider would burn budget with no possible progress.
    cooldown_failures = []
    for provider in providers:
        denied_until = _HOLDER_PROVIDER_FORBIDDEN_UNTIL.get(provider.provider_id)
        if denied_until is not None and now < denied_until:
            cause = _HOLDER_PROVIDER_COOLDOWN_REASON.get(provider.provider_id, "unknown")
            cooldown_failures.append({
                "provider_id": provider.provider_id,
                "reason": f"holder_provider_method_cooldown:{cause}",
            })
    if cooldown_failures:
        return {"status": "partial", "provider_count": 0,
                "failure_reasons": cooldown_failures}
    # Both witnesses charged atomically or neither (batch 5): a
    # refused second provider must not burn the first one's cap.
    refused = await _charge_holder_budget_pair(
        pool, [(provider, None) for provider in providers])
    if refused is not None:
        return {"status": "partial", "provider_count": 0,
                "failure_reasons": [{
                    "provider_id": refused.provider_id,
                    "reason": f"holders_monthly_cap_exhausted:{refused.kind}",
                }]}
    result = await observe_holder_sample_with_quorum(
        pool, session, providers, mint, owner_program, supply_raw,
        charge_retry=lambda provider: _charge_holder_budget(pool, provider),
    )
    if result.get("status") == "available":
        # Census queued, not awaited (2026-12-19): getProgramAccounts
        # is the slowest holder read and blocking the token-risk
        # cycle on it aged authority/holder evidence past 120 s.
        # The queue dedups per mint and the census still only runs
        # when top-20 accounted <=75% (checked inside), charged
        # before calling, dual agreement unchanged.
        result["census"] = _enqueue_holder_census(
            pool, session, providers, mint, owner_program, supply_raw,
            result.get("accounts") or [])
    if result.get("status") == "available":
        _HOLDER_MINT_BACKOFF_UNTIL.pop(mint, None)
        _HOLDER_MINT_BACKOFF_FAILURES.pop(mint, None)
        _HOLDER_MINT_BACKOFF_REASON.pop(mint, None)
    else:
        failure_count = min(_HOLDER_MINT_BACKOFF_FAILURES.get(mint, 0) + 1, 4)
        _HOLDER_MINT_BACKOFF_FAILURES[mint] = failure_count
        # 30/60 s: the sample freshness bound is 120 s, so a 60-120 s
        # mint backoff guaranteed a stale window after any transient
        # disagreement (2026-12-18). Monthly caps still bound spend.
        delay = min(60, 30 * (2 ** (failure_count - 1)))
        _HOLDER_MINT_BACKOFF_UNTIL[mint] = time.monotonic() + delay
        reasons = result.get("failure_reasons") or []
        _HOLDER_MINT_BACKOFF_REASON[mint] = (
            f"{reasons[0].get('provider_id', 'unknown')}:{reasons[0].get('reason', 'disagreement')}"
            if reasons else (result.get("disagreement_reason") or "disagreement")
        )
        LOG.warning(
            "holders_sample_backoff mint=%s reason=%s delay_seconds=%s failures=%s",
            mint[:10], _HOLDER_MINT_BACKOFF_REASON[mint], delay, failure_count,
        )
    if result.get("provider_count") == 2:
        if result.get("status") == "available":
            LOG.info(
                "holders_dual_agreement mint=%s providers=%s slot_spread=%s top10=%s",
                mint[:10], [p.provider_id for p in providers],
                result.get("slot_spread"), result.get("top10_account_balance_pct"),
            )
        else:
            LOG.warning(
                "holders_dual_disagreement mint=%s providers=%s reason=%s slot_spread=%s",
                mint[:10], [p.provider_id for p in providers],
                result.get("disagreement_reason"), result.get("slot_spread"),
            )
    return result
