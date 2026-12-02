"""Conservative reconciliation of decoded swap instructions with transaction token balances.

Only the token side is reconciled. Quote/SOL amounts are never inferred from
lamport deltas, instruction limits, USD snapshots, or fees. Results are partial
evidence and are never eligible for OHLCV.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any


def _token_balance_totals(
    balances: Any, *, mint: str, owner: str,
) -> tuple[int, int | None] | None:
    if not isinstance(balances, list):
        return None
    total = 0
    decimals: int | None = None
    found = False
    for item in balances:
        if not isinstance(item, dict) or item.get("mint") != mint or item.get("owner") != owner:
            continue
        token_amount = item.get("uiTokenAmount")
        if not isinstance(token_amount, dict):
            return None
        amount = token_amount.get("amount")
        scale = token_amount.get("decimals")
        if not isinstance(amount, str) or not amount.isdigit():
            return None
        if isinstance(scale, bool) or not isinstance(scale, int) or not 0 <= scale <= 18:
            return None
        if decimals is not None and decimals != scale:
            return None
        decimals = scale
        total += int(amount)
        found = True
    if not found:
        return (0, None)
    return total, decimals


def reconcile_token_side(
    transaction: dict[str, Any], decoded_swaps: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach partial token-side reconciliation to decoded swaps.

    Missing owner/mint on one side means zero only if the other side establishes
    that owner/mint pair. Multiple swaps of the same mint are quarantined because
    transaction-level balances cannot attribute their individual fills.
    """
    result = transaction.get("result") or transaction
    meta = result.get("meta")
    if not isinstance(meta, dict) or meta.get("err") is not None:
        return [{**event, "reconciliation_status": "rejected_failed_transaction"}
                for event in decoded_swaps]

    pre = meta.get("preTokenBalances")
    post = meta.get("postTokenBalances")
    if not isinstance(pre, list) or not isinstance(post, list):
        return [{**event, "reconciliation_status": "rejected_missing_token_balance_evidence"}
                for event in decoded_swaps]

    counts: dict[str, int] = defaultdict(int)
    for event in decoded_swaps:
        mint = event.get("mint")
        if isinstance(mint, str) and mint:
            counts[mint] += 1

    reconciled = []
    for event in decoded_swaps:
        mint = event.get("mint")
        actor = event.get("actor_wallet")
        relation = event.get("relation")
        if not isinstance(mint, str) or not mint or not isinstance(actor, str) or not actor:
            reconciled.append({**event, "reconciliation_status": "rejected_missing_identity"})
            continue
        if counts[mint] != 1:
            reconciled.append({**event, "reconciliation_status": "rejected_ambiguous_multiple_swaps_same_mint"})
            continue
        before = _token_balance_totals(pre, mint=mint, owner=actor)
        after = _token_balance_totals(post, mint=mint, owner=actor)
        if before is None or after is None:
            reconciled.append({**event, "reconciliation_status": "rejected_invalid_token_balance"})
            continue
        before_raw, before_decimals = before
        after_raw, after_decimals = after
        if before_decimals is None and after_decimals is None:
            reconciled.append({**event, "reconciliation_status": "rejected_missing_owner_mint_balances"})
            continue
        if (before_decimals is not None and after_decimals is not None
                and before_decimals != after_decimals):
            reconciled.append({**event, "reconciliation_status": "rejected_decimal_scale_mismatch"})
            continue
        decimals = before_decimals if before_decimals is not None else after_decimals
        delta = after_raw - before_raw
        if delta == 0:
            reconciled.append({**event, "reconciliation_status": "rejected_zero_token_delta"})
            continue
        if relation == "bought" and delta < 0:
            reconciled.append({**event, "reconciliation_status": "rejected_direction_mismatch"})
            continue
        if relation == "sold" and delta > 0:
            reconciled.append({**event, "reconciliation_status": "rejected_direction_mismatch"})
            continue
        if relation not in ("bought", "sold"):
            reconciled.append({**event, "reconciliation_status": "rejected_non_swap_relation"})
            continue
        reconciled.append({
            **event,
            "reconciliation_status": "token_side_reconciled_quote_unavailable",
            "token_delta_raw": str(delta),
            "token_amount_raw": str(abs(delta)),
            "token_decimals": decimals,
            "quote_amount_raw": None,
            "ohlcv_eligible": False,
        })
    return reconciled
