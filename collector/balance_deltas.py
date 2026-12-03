"""Exact integer balance-delta extraction; deliberately not a PnL calculator."""
from __future__ import annotations

from typing import Any

QUOTE_MINTS = {
    "So11111111111111111111111111111111111111112": "wSOL",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": "USDC",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB": "USDT",
}


def _keys(transaction: dict[str, Any]) -> list[str]:
    message = ((transaction.get("transaction") or {}).get("message") or {})
    raw = message.get("accountKeys") or []
    keys = []
    for item in raw:
        if isinstance(item, str):
            keys.append(item)
        elif isinstance(item, dict) and isinstance(item.get("pubkey"), str):
            keys.append(item["pubkey"])
        else:
            keys.append("")
    loaded = ((transaction.get("meta") or {}).get("loadedAddresses") or {})
    for item in loaded.get("writable", []) + loaded.get("readonly", []):
        keys.append(item if isinstance(item, str) else "")
    return keys


def _sum_owner_mint(rows: Any, owner: str, mint: str) -> tuple[int, int] | None:
    if not isinstance(rows, list):
        return None
    amounts: list[int] = []
    decimals: set[int] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("mint") != mint:
            continue
        if not isinstance(row.get("owner"), str) or not row.get("owner"):
            raise ValueError("owner missing for matching mint balance row")
        if row.get("owner") != owner:
            continue
        token_amount = row.get("uiTokenAmount") or {}
        raw = token_amount.get("amount")
        scale = token_amount.get("decimals")
        if not isinstance(raw, str) or not raw.isdigit():
            raise ValueError("invalid raw token balance amount")
        if isinstance(scale, bool) or not isinstance(scale, int) or not 0 <= scale <= 18:
            raise ValueError("invalid token decimals")
        amounts.append(int(raw))
        decimals.add(scale)
    if not amounts:
        return None
    if len(decimals) != 1:
        raise ValueError("token decimals disagree for owner/mint")
    return sum(amounts), next(iter(decimals))


def _exact_nonnegative_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"invalid {field}")
    return value


def _wallet_lamport_delta(transaction: dict[str, Any], owner: str) -> tuple[int | None, int | None, int | None, str | None]:
    meta = transaction.get("meta") or {}
    keys = _keys(transaction)
    try:
        index = keys.index(owner)
    except ValueError:
        index = -1
    pre = meta.get("preBalances") or []
    post = meta.get("postBalances") or []
    delta = None
    if index >= 0 and index < len(pre) and index < len(post):
        pre_value = _exact_nonnegative_int(pre[index], "pre lamport balance")
        post_value = _exact_nonnegative_int(post[index], "post lamport balance")
        delta = post_value - pre_value
    fee = meta.get("fee")
    fee_value = _exact_nonnegative_int(fee, "transaction fee") if fee is not None else None
    fee_payer = keys[0] if keys else None
    actor_fee = None if fee_value is None else (fee_value if fee_payer == owner else 0)
    return delta, fee_value, actor_fee, fee_payer


def _extract_event_balance_deltas(transaction: dict[str, Any], event: dict[str, Any]) -> dict[str, Any] | None:
    """Return owner-level transaction deltas for a decoded buy/sell instruction.

    Quote deltas are net wallet balance changes in the same transaction, not a
    guaranteed per-instruction swap amount. Native SOL deltas include rent and
    other transfers; they are never promoted to quote amounts here.
    """
    relation = event.get("relation")
    if relation not in {"bought", "sold"}:
        return None
    actor = event["actor_wallet"]
    mint = event["mint"]
    meta = transaction.get("meta")
    if not isinstance(meta, dict):
        return {
            "token_delta_raw": None, "token_decimals": None,
            "quote_mint": None, "quote_delta_raw": None, "quote_decimals": None,
            "wallet_lamport_delta_raw": None, "transaction_fee_lamports": None,
            "actor_paid_fee_lamports": None, "fee_payer_wallet": None,
            "direction_consistent": None, "quote_direction_consistent": None,
            "quote_delta_attribution": None, "balance_status": "meta_missing",
            "details": {"source": "pre_post_token_balances"},
        }

    pre_token = meta.get("preTokenBalances") or []
    post_token = meta.get("postTokenBalances") or []
    pre = _sum_owner_mint(pre_token, actor, mint)
    post = _sum_owner_mint(post_token, actor, mint)
    token_delta = None
    token_decimals = None
    if pre is not None or post is not None:
        pre_amount, pre_decimals = pre if pre is not None else (0, post[1])
        post_amount, post_decimals = post if post is not None else (0, pre[1])
        if pre_decimals != post_decimals:
            raise ValueError("token decimals changed within transaction")
        token_delta = post_amount - pre_amount
        token_decimals = post_decimals

    quote_candidates = []
    event_quote_mint = event.get("quote_mint")
    quote_mints = set(QUOTE_MINTS)
    if isinstance(event_quote_mint, str) and event_quote_mint and event_quote_mint != mint:
        quote_mints.add(event_quote_mint)
    for quote_mint in sorted(quote_mints):
        q_pre = _sum_owner_mint(pre_token, actor, quote_mint)
        q_post = _sum_owner_mint(post_token, actor, quote_mint)
        if q_pre is not None or q_post is not None:
            q_pre_amount, q_pre_decimals = q_pre if q_pre is not None else (0, q_post[1])
            q_post_amount, q_post_decimals = q_post if q_post is not None else (0, q_pre[1])
            if q_pre_decimals != q_post_decimals:
                raise ValueError("quote token decimals changed within transaction")
            delta = q_post_amount - q_pre_amount
            if delta != 0:
                quote_candidates.append((quote_mint, delta, q_post_decimals))

    quote_mint = quote_delta = quote_decimals = None
    if len(quote_candidates) == 1:
        quote_mint, quote_delta, quote_decimals = quote_candidates[0]

    lamport_delta, fee, actor_fee, fee_payer = _wallet_lamport_delta(transaction, actor)
    direction_ok = None if token_delta is None else (
        token_delta > 0 if relation == "bought" else token_delta < 0
    )
    quote_direction_ok = None if quote_delta is None else (
        quote_delta < 0 if relation == "bought" else quote_delta > 0
    )

    if token_delta is None:
        status = "token_delta_missing"
    elif not direction_ok:
        status = "direction_mismatch"
    elif len(quote_candidates) > 1:
        status = "quote_delta_ambiguous"
    elif quote_delta is None:
        status = "quote_delta_missing"
    elif not quote_direction_ok:
        status = "quote_direction_mismatch"
    else:
        status = "complete"

    return {
        "token_delta_raw": token_delta,
        "token_decimals": token_decimals,
        "quote_mint": quote_mint,
        "quote_delta_raw": quote_delta,
        "quote_decimals": quote_decimals,
        "wallet_lamport_delta_raw": lamport_delta,
        "transaction_fee_lamports": fee,
        "actor_paid_fee_lamports": actor_fee,
        "fee_payer_wallet": fee_payer,
        "direction_consistent": direction_ok,
        "quote_direction_consistent": quote_direction_ok,
        "quote_delta_attribution": "owner_net_transaction_delta_not_instruction_amount" if quote_delta is not None else None,
        "balance_status": status,
        "details": {
            "source": "pre_post_token_balances",
            "token_delta_attribution": "owner_net_transaction_delta_not_instruction_amount",
            "quote_mints_considered": sorted(quote_mints),
            "quote_candidates_with_nonzero_delta": len(quote_candidates),
            "native_sol_is_not_quote": True,
            "network_fee_is_not_priority_fee_breakdown": True,
        },
    }


def extract_event_balance_deltas(
    transaction: dict[str, Any], event: dict[str, Any]
) -> dict[str, Any] | None:
    try:
        return _extract_event_balance_deltas(transaction, event)
    except (ValueError, TypeError, KeyError, IndexError) as exc:
        if event.get("relation") not in {"bought", "sold"}:
            return None
        return {
            "token_delta_raw": None, "token_decimals": None,
            "quote_mint": None, "quote_delta_raw": None, "quote_decimals": None,
            "wallet_lamport_delta_raw": None, "transaction_fee_lamports": None,
            "actor_paid_fee_lamports": None, "fee_payer_wallet": None,
            "direction_consistent": None, "quote_direction_consistent": None,
            "quote_delta_attribution": None, "balance_status": "invalid_balances",
            "details": {"source": "pre_post_token_balances", "error": str(exc)[:160]},
        }
