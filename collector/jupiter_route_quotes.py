"""Read-only Jupiter Swap API v2 route quotes for fixed-size buy/sell pairs.

No taker is supplied, so the API returns quote data only (transaction=null).
These quotes are size-specific route indications, not signed/simulated fills.
Priority fees, rent/ATA, token transfer taxes and landing costs remain unknown;
the StrategyInput component therefore stays partial and cannot authorize entries.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode

import aiohttp
import asyncpg

from .jupiter_gateway import (
    PRIORITY_BACKGROUND, PRIORITY_ENTRY, PRIORITY_ROUTE,
    JupiterGateway, JupiterGatewayError, JupiterRateLimited,
)
from .candidate_discovery import activity_buys_m5_sql, maturity_reachable_sql
from .mint_authorities import (
    TOKEN_PROGRAM, fresh_authority_from_store, observe_mint_with_quorum,
)

LOG = logging.getLogger("pumppilot.jupiter_route_quotes")
JUPITER_ORDER_URL = "https://api.jup.ag/swap/v2/order"
SOL_MINT = "So11111111111111111111111111111111111111112"
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
QUOTEABLE_LAUNCH_PROGRAM_IDS = (PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID)
QUOTE_SIZE_SOL = Decimal(os.getenv("JUPITER_QUOTE_SIZE_SOL", "0.03"))
POLL_SECONDS = max(15, int(os.getenv("JUPITER_QUOTE_POLL_SECONDS", "60")))
# Hot set is 3 mints; a larger batch spends most Jupiter turns on
# candidates that cannot validate evidence this cycle and delays the
# next hot refresh past the 120 s route-quote bound.
BATCH_LIMIT = max(1, min(25, int(os.getenv("JUPITER_QUOTE_BATCH", "4"))))
KEYLESS_INTERVAL_SECONDS = 2.1
API_KEY_INTERVAL_SECONDS = max(0.1, float(os.getenv("JUPITER_REQUEST_INTERVAL_SECONDS", "1.1")))
JUPITER_PAIR_LOCK = asyncio.Lock()
_JUPITER_PACING_LOCK = asyncio.Lock()
_JUPITER_NEXT_REQUEST_AT = 0.0


def _request_interval() -> float:
    return API_KEY_INTERVAL_SECONDS if os.getenv("JUPITER_API_KEY", "").strip() else KEYLESS_INTERVAL_SECONDS


async def wait_for_jupiter_request_turn() -> None:
    """Reserve the next Jupiter request start without unconditional sleeps.

    The previous code slept a full interval before the first request of
    every pair/ladder and again between legs, even when the previous
    request was long ago or itself took most of the interval. Reserving
    start times preserves at least the configured spacing between request
    starts while removing idle latency when no pacing wait is due.
    """
    global _JUPITER_NEXT_REQUEST_AT
    interval = _request_interval()
    async with _JUPITER_PACING_LOCK:
        now = time.monotonic()
        start_at = max(now, _JUPITER_NEXT_REQUEST_AT)
        _JUPITER_NEXT_REQUEST_AT = start_at + interval
        delay = start_at - now
    if delay > 0:
        await asyncio.sleep(delay)


def next_quote_poll_delay(batch_count: int, batch_limit: int, poll_seconds: int,
                          *, rate_limited: bool = False,
                          cycle_failed: bool = False) -> int:
    """Drain a saturated backlog sooner without shortening provider request pacing.

    Any failed cycle (including 429) keeps the configured cooldown; only a
    fully successful full batch schedules the next cycle after 15 seconds.
    """
    if rate_limited or cycle_failed or batch_count < batch_limit:
        return poll_seconds
    return min(poll_seconds, 15)


def next_quote_cycle_period(batch_count: int, batch_limit: int,
                            poll_seconds: int, *, hot_seen: bool = False,
                            hot_failed: bool = False,
                            cycle_failed: bool = False,
                            rate_limited: bool = False) -> int:
    """Period (cycle start to cycle start) for the next quote cycle.

    Hot mints retry on their 15 s durable backoff even after a
    failure: the old rule slept the full poll interval after any hot
    failure, so one transient error excluded the hot set for 60 s+
    of its lease although its backoff had already expired. A 429
    still keeps the configured cooldown for everyone, and without
    hot rows the previous pacing is unchanged. Gateway pacing and
    per-mint backoffs bound the actual request rate either way.
    """
    if rate_limited:
        return poll_seconds
    if hot_seen:
        return min(poll_seconds, 15)
    return next_quote_poll_delay(
        batch_count, batch_limit, poll_seconds,
        cycle_failed=cycle_failed or hot_failed)


def quote_cycle_sleep_seconds(period_seconds: float,
                              elapsed_seconds: float) -> float:
    """Anchor the period at cycle start, like slot coverage.

    Sleeping the full period after processing made the effective
    hot refresh period processing+15 s, ageing route quotes past
    the adapter bound while the loop believed it polled at 15 s.
    """
    return max(0.0, period_seconds - max(0.0, elapsed_seconds))


class JupiterQuoteError(ValueError):
    """Quote failure with the sanitized upstream errorCode attached.

    The errorCode was discarded, so a week with zero persisted Jupiter
    rows (since 2026-12-09) had no named cause in logs or DB. Only a
    bounded character-allowlist code is carried; payloads, messages
    and URLs never are.
    """

    def __init__(self, message: str, *, error_code: str | None = None):
        super().__init__(message)
        self.error_code = sanitize_error_code(error_code)


_ERROR_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")


def sanitize_error_code(value) -> str | None:
    """Upstream errorCode through a character allowlist, or None."""
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if isinstance(value, str) and _ERROR_CODE_RE.match(value.strip()):
        return value.strip()
    return None


_BASE58_ALPHABET = frozenset("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")


def paper_taker_pubkey() -> str | None:
    """Return the PAPER-only taker pubkey for Jupiter quotes, or None.

    Audit §6 F6: PAPER quotes were bound to the real Turnkey wallet pubkey
    (``PUMPPILOT_PAPER_TAKER_PUBKEY`` defaulted to
    ``TURNKEY_SOLANA_PUBLIC_KEY``), sharing one identity between PAPER
    simulation and the live-capable wallet. The taker is only a label Jupiter
    uses to assemble an unsigned order — no private key, signing or broadcast
    happens here — so PAPER uses its own dedicated pubkey. Fail closed when
    the configured PAPER taker equals the Turnkey pubkey; unset means quotes
    are requested without a taker.
    """
    taker = os.getenv("PUMPPILOT_PAPER_TAKER_PUBKEY", "").strip() or None
    if taker is None:
        return None
    if not 32 <= len(taker) <= 44 or any(char not in _BASE58_ALPHABET for char in taker):
        raise JupiterQuoteError("paper_taker_public_key_invalid")
    turnkey_pubkey = os.getenv("TURNKEY_SOLANA_PUBLIC_KEY", "").strip()
    if turnkey_pubkey and taker == turnkey_pubkey:
        raise JupiterQuoteError("paper_taker_must_differ_from_turnkey_pubkey")
    return taker


def _impact_pct(value) -> str | None:
    if value is None:
        return None
    try:
        fraction = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise JupiterQuoteError("invalid_price_impact")
    if not fraction.is_finite() or fraction < 0 or fraction > 1:
        raise JupiterQuoteError("price_impact_out_of_range")
    return str(fraction * Decimal(100))


def _price_impact(payload: dict) -> str | None:
    # V2 priceImpact is already percentage points; priceImpactPct is a deprecated 0..1 ratio.
    if payload.get("priceImpact") is not None:
        try:
            value = Decimal(str(payload["priceImpact"]))
        except (InvalidOperation, ValueError, TypeError):
            raise JupiterQuoteError("invalid_price_impact")
        if not value.is_finite() or value < -100 or value > 100:
            raise JupiterQuoteError("price_impact_out_of_range")
        return str(value)
    return _impact_pct(payload.get("priceImpactPct"))


def _optional_lamports(payload: dict, key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if isinstance(value, bool):
        raise JupiterQuoteError("invalid_" + key)
    try:
        decimal_value = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise JupiterQuoteError("invalid_" + key) from None
    if not decimal_value.is_finite() or decimal_value < 0 or decimal_value != decimal_value.to_integral_value():
        raise JupiterQuoteError("invalid_" + key)
    return int(decimal_value)


def _route_labels(route_plan) -> list[str]:
    if not isinstance(route_plan, list) or not route_plan:
        raise JupiterQuoteError("route_plan_missing")
    labels = []
    for item in route_plan:
        info = item.get("swapInfo") if isinstance(item, dict) else None
        label = info.get("label") if isinstance(info, dict) else None
        if not isinstance(label, str) or not label.strip():
            raise JupiterQuoteError("route_label_missing")
        labels.append(label.strip())
    return labels


def parse_order_quote(payload: dict, expected_input: str, *, require_transaction: bool = False) -> dict:
    if not isinstance(payload, dict):
        raise JupiterQuoteError("quote_payload_invalid")
    transaction_sha256 = None
    request_id = payload.get("requestId")
    transaction = payload.get("transaction")
    transaction_build_error_code = sanitize_error_code(payload.get("errorCode")) if require_transaction else None
    if require_transaction:
        if transaction not in (None, ""):
            if not isinstance(transaction, str):
                raise JupiterQuoteError("order_transaction_invalid_type")
            if not isinstance(request_id, str) or not request_id.strip():
                raise JupiterQuoteError("order_request_id_missing")
            try:
                raw_transaction = base64.b64decode(transaction, validate=True)
            except (ValueError, TypeError):
                raise JupiterQuoteError("order_transaction_invalid_base64") from None
            # Solana transactions are single-packet messages; reject oversized or empty payloads.
            if not raw_transaction or len(raw_transaction) > 1232:
                raise JupiterQuoteError("order_transaction_size_invalid")
            transaction_sha256 = hashlib.sha256(raw_transaction).hexdigest()
        elif transaction not in (None, ""):
            raise JupiterQuoteError("order_transaction_invalid_type")
    elif transaction is not None:
        raise JupiterQuoteError("unexpected_transaction_without_taker")
    in_amount = payload.get("inAmount")
    out_amount = payload.get("outAmount")
    if not isinstance(in_amount, str) or not in_amount.isdigit() or in_amount != expected_input:
        raise JupiterQuoteError("quote_input_amount_mismatch")
    if not isinstance(out_amount, str) or not out_amount.isdigit() or int(out_amount) <= 0:
        raise JupiterQuoteError("quote_output_amount_invalid")
    router = payload.get("router")
    if not isinstance(router, str) or not router:
        raise JupiterQuoteError("quote_router_missing")
    labels = _route_labels(payload.get("routePlan"))
    fee_bps = payload.get("feeBps")
    if fee_bps is not None and (isinstance(fee_bps, bool) or not isinstance(fee_bps, (int, float)) or not 0 <= fee_bps <= 10000):
        raise JupiterQuoteError("quote_fee_bps_invalid")
    fee_mint = payload.get("feeMint")
    if fee_mint is not None and not isinstance(fee_mint, str):
        raise JupiterQuoteError("quote_fee_mint_invalid")
    return {
        "in_amount": in_amount, "out_amount": out_amount, "router": router,
        "route_labels": labels, "price_impact_pct": _price_impact(payload),
        "fee_bps": fee_bps, "fee_mint": fee_mint,
        "platform_fee": payload.get("platformFee"),
        "signature_fee_lamports": _optional_lamports(payload, "signatureFeeLamports"),
        "priority_fee_lamports": _optional_lamports(payload, "prioritizationFeeLamports"),
        "rent_fee_lamports": _optional_lamports(payload, "rentFeeLamports"),
        # PAPER never routes Jito bundles; declare the policy zero
        # explicitly instead of leaving the tip unknown (silent zero in
        # entry, permanently incomplete exit network fees).
        "jito_tip_lamports": 0,
        "jito_policy": "not_routed_in_paper",
        "gasless": payload.get("gasless") if isinstance(payload.get("gasless"), bool) else None,
        "signature_fee_payer": payload.get("signatureFeePayer"),
        "priority_fee_payer": payload.get("prioritizationFeePayer"),
        "rent_fee_payer": payload.get("rentFeePayer"),
        "transaction_sha256": transaction_sha256,
        "transaction_build_error_code": transaction_build_error_code,
        "request_id_present": bool(request_id),
    }


async def fetch_order_quote(session: aiohttp.ClientSession, input_mint: str,
                            output_mint: str, amount: str, *,
                            taker: str | None = None,
                            throttle_after: bool = True,
                            pace_request: bool = True,
                            gateway: JupiterGateway | None = None,
                            priority: int = PRIORITY_BACKGROUND,
                            caller: str = "route_quote") -> dict:
    if not amount.isdigit() or int(amount) <= 0:
        raise JupiterQuoteError("quote_amount_invalid")
    params = {"inputMint": input_mint, "outputMint": output_mint, "amount": amount}
    if taker:
        if not 32 <= len(taker) <= 44 or any(
            char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
            for char in taker
        ):
            raise JupiterQuoteError("paper_taker_public_key_invalid")
        params["taker"] = taker
    headers = {}
    api_key = os.getenv("JUPITER_API_KEY", "").strip()
    if api_key:
        headers["x-api-key"] = api_key
    url = JUPITER_ORDER_URL + "?" + urlencode(params)
    if pace_request:
        if gateway is not None:
            await gateway.acquire(priority, caller)
        else:
            await wait_for_jupiter_request_turn()
    async with session.get(url, headers=headers) as response:
        if response.status == 429:
            retry_after = None
            raw_retry = response.headers.get("Retry-After")
            if raw_retry:
                try:
                    retry_after = float(raw_retry)
                except ValueError:
                    retry_after = None
            if gateway is not None:
                await gateway.record_rate_limit(retry_after)
            raise JupiterRateLimited(retry_after)
        if response.status >= 500:
            raise JupiterQuoteError("jupiter_upstream_unavailable")
        if response.status >= 400:
            error_code = None
            try:
                body = await response.json(content_type=None)
                if isinstance(body, dict):
                    error_code = sanitize_error_code(body.get("errorCode"))
            except Exception:
                error_code = None
            raise JupiterQuoteError(
                "jupiter_no_route_or_quote_error", error_code=error_code)
        payload = await response.json(content_type=None)
    if payload.get("error") or (
        payload.get("errorCode") and not (
            isinstance(payload.get("inAmount"), str)
            and isinstance(payload.get("outAmount"), str)
            and payload.get("routePlan")
        )
    ):
        raise JupiterQuoteError(
            "jupiter_no_route_or_quote_error",
            error_code=sanitize_error_code(
                payload.get("errorCode") if isinstance(payload, dict) else None))
    # Some /order response versions omit inputMint/outputMint. When present,
    # bind them strictly to the request; the exact input amount is always checked
    # by parse_order_quote and the request itself fixes the pair.
    if (
        payload.get("inputMint") not in (None, input_mint)
        or payload.get("outputMint") not in (None, output_mint)
    ):
        raise JupiterQuoteError("jupiter_quote_mint_pair_mismatch")
    quote = parse_order_quote(payload, amount, require_transaction=bool(taker))
    # throttle_after is retained for call-site compatibility; pacing is now
    # reserved before request starts, so there is no post-request sleep.
    _ = throttle_after
    return quote


def apply_mint_authority_assessment(observation: dict, authority: dict) -> dict:
    """Only classic SPL Token mints with fresh dual-provider agreement have known zero transfer tax."""
    verified = (
        authority.get("status") == "available"
        and isinstance(authority.get("provider_count"), int)
        and authority.get("provider_count") >= 2
        and authority.get("agreement") is True
        and authority.get("initialized") is True
        and isinstance(authority.get("decimals"), int)
        and 0 <= authority["decimals"] <= 18
    )
    classic_spl_without_extensions = (
        verified
        and authority.get("owner_program") == TOKEN_PROGRAM
        and authority.get("token_2022_extensions_present") is False
    )
    observation["token_decimals"] = authority.get("decimals") if verified else None
    observation["token_decimals_verified"] = verified
    observation["transfer_fee_complete"] = classic_spl_without_extensions
    if classic_spl_without_extensions:
        observation["missing"] = [
            item for item in observation["missing"]
            if item != "token_2022_transfer_fee_verification"
        ]
    else:
        if "token_2022_transfer_fee_verification" not in observation["missing"]:
            observation["missing"].append("token_2022_transfer_fee_verification")
    return observation


def _round_trip_observation(mint, quote_size_lamports, buy, sell, observed_at):
    sell_out = int(sell["out_amount"])
    round_trip_return = (Decimal(sell_out) / Decimal(quote_size_lamports) - 1) * Decimal(100)
    network_fee_fields = ("signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports", "jito_tip_lamports")
    network_fees_complete = all(buy[key] is not None and sell[key] is not None for key in network_fee_fields)
    network_fee_total = (
        sum(buy[key] + sell[key] for key in network_fee_fields)
        if network_fees_complete else None
    )
    transactions_built = bool(buy.get("transaction_sha256") and sell.get("transaction_sha256"))
    missing = ["transaction_simulation", "landing_confirmation"]
    if not transactions_built:
        missing.append("buy_sell_unsigned_transaction_pair_incomplete")
    missing.append("token_2022_transfer_fee_verification")
    if not network_fees_complete:
        missing.append("network_fee_estimates")
    return {
        "mint": mint, "quote_provider": "jupiter_swap_v2_order",
        "observed_at": observed_at, "quote_size_lamports": quote_size_lamports,
        "buy": buy, "sell": sell, "round_trip_route_return_pct": str(round_trip_return),
        "quote_only": True, "transaction_built": transactions_built, "simulated": False,
        "network_fees_complete": network_fees_complete,
        "network_fee_total_lamports": network_fee_total,
        "transfer_fee_complete": False, "execution_ready": False,
        "status": "partial", "missing": missing,
    }


async def fetch_round_trip_quote(session: aiohttp.ClientSession, mint: str,
                                 quote_size_lamports: int, *,
                                 gateway: JupiterGateway | None = None,
                                 priority: int = PRIORITY_BACKGROUND) -> dict:
    # Serialize quote pairs in this process and wait before starting the next
    # pair. The wait is outside observed_at, so the 3-second freshness budget
    # measures the actual BUY/SELL acquisition rather than rate-limit spacing.
    # A public key is sufficient to ask Jupiter to assemble an unsigned order.
    # No private key, signing, /execute call or broadcast is performed here.
    taker = paper_taker_pubkey()
    # With the shared gateway each leg reserves its own turn by priority
    # and exit quotes can interleave between legs; without it the legacy
    # in-process pair lock serializes the pair.
    if gateway is not None:
        buy = await fetch_order_quote(
            session, SOL_MINT, mint, str(quote_size_lamports), taker=taker,
            gateway=gateway, priority=priority, caller="round_trip_buy",
        )
        sell = await fetch_order_quote(
            session, mint, SOL_MINT, buy["out_amount"],
            taker=taker, throttle_after=False,
            gateway=gateway, priority=priority, caller="round_trip_sell",
        )
        observed_at = datetime.now(timezone.utc)
        return _round_trip_observation(mint, quote_size_lamports, buy, sell, observed_at)
    async with JUPITER_PAIR_LOCK:
        await wait_for_jupiter_request_turn()
        buy = await fetch_order_quote(
            session, SOL_MINT, mint, str(quote_size_lamports), taker=taker,
            pace_request=False,
        )
        sell = await fetch_order_quote(
            session, mint, SOL_MINT, buy["out_amount"],
            taker=taker, throttle_after=False,
        )
        # Freshness gates judge exitability, so age is measured from the
        # sell leg response. Timestamping at buy start made every keyless
        # pair older than the 1.5 s rugpull gate by construction (2.1 s
        # pacing between legs), regardless of how fresh the sell quote was.
        observed_at = datetime.now(timezone.utc)
    return _round_trip_observation(mint, quote_size_lamports, buy, sell, observed_at)


async def persist_round_trip_quote(pool: asyncpg.Pool, observation: dict) -> int:
    buy, sell = observation["buy"], observation["sell"]
    buy_network_fees = {key: buy.get(key) for key in (
        "signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports", "jito_tip_lamports", "jito_policy",
        "gasless", "signature_fee_payer", "priority_fee_payer", "rent_fee_payer",
    )}
    sell_network_fees = {key: sell.get(key) for key in (
        "signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports", "jito_tip_lamports", "jito_policy",
        "gasless", "signature_fee_payer", "priority_fee_payer", "rent_fee_payer",
    )}
    async with pool.acquire() as conn:
        quote_id = await conn.fetchval(
            """INSERT INTO collector_jupiter_route_quotes
               (mint,quote_provider,observed_at,quote_size_lamports,
                buy_in_amount_raw,buy_out_amount_raw,buy_router,buy_route_labels,
                buy_price_impact_pct,buy_fee_bps,buy_fee_mint,buy_platform_fee,buy_network_fees,
                sell_in_amount_raw,sell_out_amount_raw,sell_router,sell_route_labels,
                sell_price_impact_pct,sell_fee_bps,sell_fee_mint,sell_platform_fee,sell_network_fees,
                round_trip_route_return_pct,quote_only,transaction_built,simulated,
                buy_transaction_sha256,sell_transaction_sha256,
                signature_fee_lamports,priority_fee_estimate_lamports,rent_and_ata_cost_lamports,
                network_fee_total_lamports,network_fees_complete,
                transfer_fee_complete,execution_ready,missing)
               VALUES($1,$2,$3,$4,$5::numeric,$6::numeric,$7,$8::jsonb,
                      $9::numeric,$10,$11,$12::jsonb,$13::jsonb,
                      $14::numeric,$15::numeric,$16,$17::jsonb,$18::numeric,$19,$20,$21::jsonb,$22::jsonb,
                      $23::numeric,TRUE,$24,FALSE,$25,$26,$27,$28,$29,$30,$31,$32,FALSE,$33::jsonb)
               RETURNING quote_id""",
            observation["mint"], observation["quote_provider"], observation["observed_at"],
            observation["quote_size_lamports"], buy["in_amount"], buy["out_amount"],
            buy["router"], json.dumps(buy["route_labels"]), buy["price_impact_pct"],
            buy["fee_bps"], buy["fee_mint"], json.dumps(buy["platform_fee"]), json.dumps(buy_network_fees),
            sell["in_amount"], sell["out_amount"], sell["router"],
            json.dumps(sell["route_labels"]), sell["price_impact_pct"], sell["fee_bps"],
            sell["fee_mint"], json.dumps(sell["platform_fee"]), json.dumps(sell_network_fees),
            observation["round_trip_route_return_pct"],
            bool(observation.get("transaction_built")),
            buy.get("transaction_sha256"), sell.get("transaction_sha256"),
            (
                observation["network_fee_total_lamports"]
                - buy["priority_fee_lamports"] - sell["priority_fee_lamports"]
                - buy["rent_fee_lamports"] - sell["rent_fee_lamports"]
                if observation["network_fees_complete"] else None
            ),
            (
                buy["priority_fee_lamports"] + sell["priority_fee_lamports"]
                if observation["network_fees_complete"] else None
            ),
            (
                buy["rent_fee_lamports"] + sell["rent_fee_lamports"]
                if observation["network_fees_complete"] else None
            ),
            observation["network_fee_total_lamports"], observation["network_fees_complete"],
            observation.get("transfer_fee_complete", False), json.dumps(observation["missing"]),
        )
    return int(quote_id)


def validate_quote_size_config() -> None:
    """Fail fast unless JUPITER_QUOTE_SIZE_SOL is a finite 0.001-5 SOL size.

    The quote size is deterministic env config: a bad value can never become
    good by retrying, so validate it at collector startup (worker.py) instead
    of letting the background-task supervisor log and recreate this loop
    every few seconds forever. The loop still calls this first, as
    defence-in-depth for direct callers.
    """
    if not QUOTE_SIZE_SOL.is_finite() or not Decimal("0.001") <= QUOTE_SIZE_SOL <= Decimal("5"):
        raise RuntimeError("JUPITER_QUOTE_SIZE_SOL_must_be_between_0.001_and_5")


_QUOTE_FAILURE_BACKOFF: dict[str, float] = {}


async def record_jupiter_quote_poll_result(
    pool, mint: str, outcome: str, *, error_code: str | None = None,
    hot: bool = False,
) -> None:
    """Persist per-mint Jupiter outcome/backoff (migration 110).

    Durable across restarts, unlike the in-memory backoff dict: a
    known no-route mint must not re-spend keyless gateway turns after
    every deploy, and the sanitized upstream errorCode names why no
    route row persisted. Success clears failures; failure backs off
    60 s doubling (hot: 15 s doubling capped at 30 s, 2026-12-23
    batch 3 -- the uncapped hot exponential reached 240 s and
    parked a hot mint for half its lease on transient failures,
    while the candidate due-override then had to defeat the
    backoff to compensate).
    """
    safe_outcome = outcome if re.fullmatch(r"[a-z0-9_]{1,96}", outcome or "") else "unknown_error"
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_jupiter_quote_poll_state
                 (mint,last_attempt_at,next_attempt_at,
                  consecutive_failures,last_outcome,last_error_code)
               VALUES ($1,now(),
                 now()+(CASE WHEN $2='ok' THEN 30
                             WHEN $4 THEN 15 ELSE 60 END)
                       *interval '1 second',
                 CASE WHEN $2='ok' THEN 0 ELSE 1 END,$2,$3)
               ON CONFLICT (mint) DO UPDATE SET
                 last_attempt_at=now(),
                 next_attempt_at=now()+(
                   CASE WHEN $2='ok' THEN 30
                        WHEN $4 THEN LEAST(
                             15 * (1 << LEAST(
                                  collector_jupiter_quote_poll_state.consecutive_failures,
                                  4)), 30)
                        ELSE 60 * (1 << LEAST(
                                  collector_jupiter_quote_poll_state.consecutive_failures,
                                  4))
                   END) * interval '1 second',
                 consecutive_failures=CASE WHEN $2='ok' THEN 0
                   ELSE LEAST(
                     collector_jupiter_quote_poll_state.consecutive_failures+1,
                     1000) END,
                 last_outcome=$2,last_error_code=$3,updated_at=now()""",
            mint, safe_outcome, sanitize_error_code(error_code), hot,
        )


# Hot tier first, then maturity-reachable complete awaiting (the
# intersection the router can promote and validate inside a lease),
# maturity-reachable partial awaiting, complete young awaiting, then
# other awaiting: tiering on completeness alone spent keyless turns
# on young complete mints that cannot reach 35 candles while mature
# partials waited (2026-12-18). Oldest-due-first by last quote age
# within a tier, proven activity as tiebreak: score-first ordering
# kept re-quoting the top-scored mint while the rest of the hot set
# aged past the adapter bound, so the set was never fresh at once.
# Mints with no quote yet are the most overdue. The 30 s NOT EXISTS
# guard, the durable failure backoff and pacing/budgets unchanged.
QUOTE_CANDIDATE_SQL = f"""SELECT COALESCE(l.mint,c.mint) AS mint,
          c.candidate_state AS candidate_state FROM paper_candidate_queue c
   LEFT JOIN token_launches l ON l.mint=c.mint
   LEFT JOIN collector_jupiter_quote_poll_state ps ON ps.mint=c.mint
   LEFT JOIN LATERAL (
     SELECT MAX(q.observed_at) AS latest_quote_at
     FROM collector_jupiter_route_quotes q
     WHERE q.mint=c.mint
   ) latest_quote ON TRUE
   WHERE c.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
     AND (l.mint IS NULL OR (l.completeness<>'invalid' AND l.program_id=ANY($2::text[])))
     AND NOT EXISTS (
       SELECT 1 FROM collector_jupiter_route_quotes q
       WHERE q.mint=c.mint
         AND q.observed_at > now()-interval '30 seconds'
     )
     AND (ps.mint IS NULL OR ps.next_attempt_at<=now()
          -- Hot due-override only with zero failures (2026-12-23
          -- batch 3): it exists to refresh a successful hot quote
          -- at 15 s instead of the stored 30 s, not to defeat the
          -- failure backoff (capped at 30 s hot) after a failure.
          OR (c.candidate_state='awaiting_engine_input'
              AND ps.consecutive_failures=0
              AND ps.last_attempt_at <= now()-interval '15 seconds'))
   ORDER BY CASE WHEN c.candidate_state='awaiting_engine_input' THEN 0
                 -- Batch 27 near-gate pre-warm sub-tier below hot;
                 -- keyless turns unchanged, allocation only.
                 WHEN c.candidate_state='awaiting_evidence'
                      AND c.candles_1m_count>=29
                      AND COALESCE(c.unique_buyers_5m,0)>=20
                      AND c.unique_buyers_as_of
                          >= now()-interval '60 seconds' THEN 1
                 WHEN c.candidate_state='awaiting_evidence'
                      AND l.completeness='complete'
                      AND l.created_slot IS NOT NULL
                      AND l.created_at IS NOT NULL
                      AND {maturity_reachable_sql('c', 'l')} THEN 2
                 WHEN c.candidate_state='awaiting_evidence'
                      AND {maturity_reachable_sql('c', 'l')} THEN 3
                 WHEN c.candidate_state='awaiting_evidence'
                      AND l.completeness='complete'
                      AND l.created_slot IS NOT NULL
                      AND l.created_at IS NOT NULL THEN 4
                 WHEN c.candidate_state='awaiting_evidence' THEN 5
                 ELSE 6 END,
            latest_quote.latest_quote_at ASC NULLS FIRST,
            {activity_buys_m5_sql('c')} DESC NULLS LAST,
            c.preselection_score DESC NULLS LAST,
            c.last_seen_at DESC,c.mint ASC LIMIT $1"""


async def quote_loop(pool: asyncpg.Pool, providers) -> None:
    validate_quote_size_config()
    quote_lamports = int(QUOTE_SIZE_SOL * Decimal(1_000_000_000))
    timeout = aiohttp.ClientTimeout(total=12)
    connector = aiohttp.TCPConnector(limit=4, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        while True:
            cycle_started = time.monotonic()
            cycle_rate_limited = False
            cycle_failed = False
            hot_failed = False
            hot_seen = 0
            background_done = 0
            rows = []
            try:
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        # Hot tier first, oldest quote first (see
                        # QUOTE_CANDIDATE_SQL): the adapter needs a route
                        # quote <=120 s old, and ready candidates must hold
                        # it in the same cycle as their other evidence.
                        QUOTE_CANDIDATE_SQL,
                        BATCH_LIMIT, list(QUOTEABLE_LAUNCH_PROGRAM_IDS),
                    )
                for row in rows:
                    mint = row["mint"]
                    is_hot = row["candidate_state"] == "awaiting_engine_input"
                    if is_hot:
                        hot_seen += 1
                    elif background_done >= 1:
                        # Background route quotes share the keyless
                        # gateway with hot route/ladder turns; more
                        # than one per cycle starves hot freshness
                        # (2026-12-17 budget trace).
                        continue
                    # A mint that failed as background and was promoted
                    # hot inside its 60 s backoff must not be skipped
                    # for the whole minute; hot retries after ~15 s.
                    backoff_until = _QUOTE_FAILURE_BACKOFF.get(mint, 0)
                    if backoff_until > time.monotonic() + (45 if is_hot else 0):
                        continue
                    token_started = time.monotonic()
                    try:
                        stage_started = time.monotonic()
                        # Reuse token-risk's fresh dual observation when
                        # present; re-observing quorum here saturated the
                        # shared background RPC budget (2026-12-17).
                        authority = await fresh_authority_from_store(
                            pool, mint, [p.provider_id for p in providers])
                        if authority is None and is_hot:
                            authority = await observe_mint_with_quorum(
                                pool, session, providers, mint,
                                priority="evidence")
                        elif authority is None:
                            # Background mints never spend RPC quorum
                            # here; partial authority still yields a
                            # partial (not missing) execution component.
                            authority = {"status": "partial", "provider_count": 0,
                                         "failure_reasons": []}
                        authority_ms = (time.monotonic() - stage_started) * 1000
                        stage_started = time.monotonic()
                        observation = await fetch_round_trip_quote(
                            session, mint, quote_lamports,
                            gateway=JupiterGateway(pool),
                            priority=(PRIORITY_ROUTE
                                      if row["candidate_state"] == "awaiting_engine_input"
                                      else PRIORITY_BACKGROUND))
                        quote_ms = (time.monotonic() - stage_started) * 1000
                        apply_mint_authority_assessment(observation, authority)
                        stage_started = time.monotonic()
                        quote_id = await persist_round_trip_quote(pool, observation)
                        try:
                            await record_jupiter_quote_poll_result(
                                pool, mint, "ok", hot=is_hot)
                        except Exception:
                            LOG.warning(
                                "jupiter_quote_poll_state_persist_failed "
                                "mint=%s", mint[:10])
                        persist_ms = (time.monotonic() - stage_started) * 1000
                        if not is_hot:
                            background_done += 1
                        LOG.info(
                            "jupiter_route_quote_completed mint=%s quote_id=%s authority_ms=%.1f "
                            "buy_sell_quote_ms=%.1f persist_ms=%.1f total_ms=%.1f",
                            mint[:10], quote_id, authority_ms, quote_ms, persist_ms,
                            (time.monotonic() - token_started) * 1000,
                        )
                    except asyncio.CancelledError:
                        raise
                    except JupiterRateLimited:
                        # Shared cooldown is recorded in the gateway;
                        # continuing the batch only burns quota.
                        cycle_rate_limited = True
                        cycle_failed = True
                        hot_failed = hot_failed or is_hot
                        break
                    except JupiterGatewayError as exc:
                        # Global cooldown/timeout is not a mint failure:
                        # no per-mint backoff, and background gateway
                        # errors must not delay the next hot refresh.
                        if is_hot:
                            hot_failed = True
                        LOG.warning(
                            "jupiter_route_quote_gateway mint=%s hot=%s error=%s",
                            mint[:10], is_hot, type(exc).__name__)
                    except Exception as exc:
                        # 60 s, not 300: a 5 min backoff excluded a hot mint for
                        # its whole lease after one transient failure.
                        _QUOTE_FAILURE_BACKOFF[mint] = time.monotonic() + 60
                        if is_hot:
                            hot_failed = True
                        else:
                            background_done += 1
                        reason = str(exc).lower()
                        if "429" in reason or "rate_limit" in reason or "rate limited" in reason:
                            cycle_rate_limited = True
                        # Failures were debug-only while no route quote
                        # persisted for a week; name the reason.
                        error_code = sanitize_error_code(
                            getattr(exc, "error_code", None))
                        try:
                            await record_jupiter_quote_poll_result(
                                pool, mint,
                                str(exc)[:96] if re.fullmatch(
                                    r"[a-z0-9_]{1,96}", str(exc))
                                else type(exc).__name__.lower(),
                                error_code=error_code, hot=is_hot)
                        except Exception:
                            LOG.warning(
                                "jupiter_quote_poll_state_persist_failed "
                                "mint=%s", mint[:10])
                        LOG.warning(
                            "jupiter_route_quote_unavailable mint=%s hot=%s "
                            "error=%s reason=%s error_code=%s",
                            mint[:10], is_hot, type(exc).__name__,
                            str(exc)[:96], error_code)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                cycle_failed = True
                LOG.warning("jupiter_route_quote_cycle_failed error=%s", type(exc).__name__)
            cycle_ms = (time.monotonic() - cycle_started) * 1000
            # Hot period is 15 s from cycle start, success or
            # transient failure (durable per-mint backoff is also
            # 15 s hot); only a 429 keeps the full cooldown.
            # Without hot rows keep the old pacing.
            next_period = next_quote_cycle_period(
                len(rows), BATCH_LIMIT, POLL_SECONDS,
                hot_seen=bool(hot_seen), hot_failed=hot_failed,
                cycle_failed=cycle_failed,
                rate_limited=cycle_rate_limited)
            next_delay = quote_cycle_sleep_seconds(
                next_period, time.monotonic() - cycle_started)
            LOG.info(
                "jupiter_route_quote_cycle batch=%s batch_limit=%s rate_limited=%s "
                "duration_ms=%.1f next_poll_seconds=%.1f",
                len(rows), BATCH_LIMIT, cycle_rate_limited, cycle_ms, next_delay,
            )
            await asyncio.sleep(next_delay)


async def start_quote_task(pool: asyncpg.Pool, providers) -> asyncio.Task:
    return asyncio.create_task(quote_loop(pool, providers), name="jupiter-route-quotes")
