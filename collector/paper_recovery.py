"""Crash/restart recovery and fill-ledger reconciliation for paper positions.

Recovery is read-only and fail-closed: persisted snapshots are accepted only when
they reconcile to the immutable ordered fill history.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from .paper_ledger import PaperAccountUnavailable

ZERO = Decimal("0")
TOLERANCE = Decimal("0.000000000001")


class PaperLedgerCorruption(RuntimeError):
    """Persisted position state cannot be reconciled to its fill history."""


def _decimal(value: Any, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise PaperLedgerCorruption(f"{field}_invalid") from None
    if not result.is_finite():
        raise PaperLedgerCorruption(f"{field}_not_finite")
    return result


def _close_enough(actual: Decimal, expected: Decimal) -> bool:
    return abs(actual - expected) <= TOLERANCE


def _recover_position(position: Any, fills: list[Any]) -> dict[str, Any]:
    quantity = ZERO
    cost_basis = ZERO
    realized_pnl = ZERO
    buy_count = 0
    sell_count = 0

    if not fills:
        raise PaperLedgerCorruption(f"position_without_fills:{position['position_id']}")

    for fill in fills:
        side = fill["side"]
        fill_quantity = _decimal(fill["token_quantity"], "fill_token_quantity")
        fill_size = _decimal(fill["filled_size_sol"], "fill_size_sol")
        fee = _decimal(fill["fee_sol"], "fill_fee_sol")
        pnl = _decimal(fill["realized_net_pnl_sol"], "fill_realized_net_pnl")
        if fill_quantity <= ZERO or fill_size < ZERO or fee < ZERO:
            raise PaperLedgerCorruption(f"invalid_fill_amount:{position['position_id']}")

        if side == "buy":
            quantity += fill_quantity
            cost_basis += fill_size + fee
            buy_count += 1
        elif side == "sell":
            if fill_quantity > quantity + TOLERANCE or quantity <= ZERO:
                raise PaperLedgerCorruption(f"sell_exceeds_recovered_quantity:{position['position_id']}")
            allocated_basis = cost_basis * (fill_quantity / quantity)
            quantity -= fill_quantity
            cost_basis -= allocated_basis
            realized_pnl += pnl
            sell_count += 1
            if quantity <= TOLERANCE:
                quantity = ZERO
                cost_basis = ZERO
        else:
            raise PaperLedgerCorruption(f"unknown_fill_side:{position['position_id']}")

    stored_quantity = _decimal(position["remaining_token_quantity"], "stored_remaining_quantity")
    stored_basis = _decimal(position["remaining_cost_basis_sol"], "stored_remaining_cost_basis")
    stored_pnl = _decimal(position["realized_net_pnl_sol"], "stored_realized_net_pnl")
    is_closed = position["status"] == "closed"

    if not _close_enough(quantity, stored_quantity):
        raise PaperLedgerCorruption(f"remaining_quantity_mismatch:{position['position_id']}")
    if not _close_enough(cost_basis, stored_basis):
        raise PaperLedgerCorruption(f"remaining_cost_basis_mismatch:{position['position_id']}")
    if not _close_enough(realized_pnl, stored_pnl):
        raise PaperLedgerCorruption(f"realized_pnl_mismatch:{position['position_id']}")
    if is_closed != (quantity == ZERO):
        raise PaperLedgerCorruption(f"closed_state_mismatch:{position['position_id']}")

    return {
        "position_id": position["position_id"],
        "mint": position["mint"],
        "position_mode": position["position_mode"],
        "status": position["status"],
        "remaining_token_quantity": str(quantity),
        "remaining_cost_basis_sol": str(cost_basis),
        "realized_net_pnl_sol": str(realized_pnl),
        "requested_reduction_bps": int(position["requested_reduction_bps"]),
        "exit_review_required": bool(position["exit_review_required"]),
        # Entry learner bucket; None for positions opened before migration 069
        # (supervision falls back to the pooled regime bucket).
        "entry_regime": position["entry_regime"],
        "entry_setup": position["entry_setup"],
        "version": int(position["version"]),
        "opened_at": position["opened_at"].isoformat(),
        "closed_at": position["closed_at"].isoformat() if position["closed_at"] else None,
        "fill_count": len(fills),
        "buy_fill_count": buy_count,
        "sell_fill_count": sell_count,
        "last_fill_at": fills[-1]["occurred_at"].isoformat(),
        "recovered_from_fill_history": True,
    }


async def recover_account_snapshot(pool, account_id: UUID) -> dict[str, Any]:
    """Load a consistent account snapshot and verify every position against fills.

    The repeatable-read transaction prevents a concurrent fill from being observed
    without its corresponding position update (or vice versa).
    """
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            account = await conn.fetchrow(
                """SELECT account_id,account_mode,label,paused,entries_frozen,
                          entry_freeze_cause,created_at,
                          starting_capital_sol::text,reserve_fraction::text,
                          risk_fraction::text,stop_distance_fraction::text,
                          max_single_position_fraction::text,
                          max_aggregate_exposure_fraction::text,max_open_positions,
                          max_positions_per_mint
                   FROM paper_accounts WHERE account_id=$1""",
                account_id,
            )
            if account is None:
                raise PaperAccountUnavailable("paper_account_unavailable")
            positions = await conn.fetch(
                """SELECT position_id,mint,position_mode,status,remaining_token_quantity,
                          remaining_cost_basis_sol,realized_net_pnl_sol,
                          requested_reduction_bps,exit_review_required,version,
                          entry_regime,entry_setup,
                          opened_at,closed_at
                   FROM paper_positions WHERE account_id=$1
                   ORDER BY opened_at,position_id""",
                account_id,
            )
            fills = await conn.fetch(
                """SELECT f.fill_id,f.idempotency_key,f.position_id,f.side,
                          f.filled_size_sol,f.token_quantity,f.effective_price,
                          f.fee_sol,f.slippage_fraction,f.realized_net_pnl_sol,f.occurred_at
                   FROM paper_fills f
                   JOIN paper_positions p ON p.position_id=f.position_id
                   WHERE p.account_id=$1
                   ORDER BY f.position_id,f.occurred_at,f.fill_id""",
                account_id,
            )
            order_keys = await conn.fetch(
                """SELECT idempotency_key FROM paper_order_requests
                   WHERE account_id=$1 ORDER BY created_at,idempotency_key""",
                account_id,
            )
            daily_realized_pnl = await conn.fetchval(
                """SELECT COALESCE(SUM(f.realized_net_pnl_sol),0)::text
                   FROM paper_fills f
                   JOIN paper_positions p ON p.position_id=f.position_id
                   WHERE p.account_id=$1 AND f.side='sell'
                     AND f.occurred_at >= now()-interval '24 hours'""",
                account_id,
            )

    fills_by_position: dict[str, list[Any]] = {}
    for fill in fills:
        fills_by_position.setdefault(fill["position_id"], []).append(fill)

    recovered = [
        _recover_position(position, fills_by_position.get(position["position_id"], []))
        for position in positions
    ]
    starting_capital = _decimal(account["starting_capital_sol"], "starting_capital")
    realized_total = sum((_decimal(item["realized_net_pnl_sol"], "realized_pnl") for item in recovered), ZERO)
    open_exposure = sum((
        _decimal(item["remaining_cost_basis_sol"], "remaining_cost_basis")
        for item in recovered if item["status"] == "open"
    ), ZERO)
    equity_realized_only = starting_capital + realized_total
    reserve_amount = equity_realized_only * _decimal(account["reserve_fraction"], "reserve_fraction")
    recent_closed = sorted(
        (item for item in recovered if item["status"] == "closed"),
        key=lambda item: item["closed_at"] or "", reverse=True,
    )
    consecutive_losses = 0
    for item in recent_closed:
        if _decimal(item["realized_net_pnl_sol"], "realized_pnl") < ZERO:
            consecutive_losses += 1
        else:
            break
    return {
        "account": {
            "account_id": str(account["account_id"]),
            "account_mode": account["account_mode"],
            "label": account["label"],
            "paused": bool(account["paused"]),
            "entries_frozen": bool(account["entries_frozen"]),
            "entry_freeze_cause": account["entry_freeze_cause"],
            "created_at": account["created_at"].isoformat(),
            "starting_capital_sol": str(starting_capital),
            "reserve_fraction": str(account["reserve_fraction"]),
            "risk_fraction": str(account["risk_fraction"]),
            "stop_distance_fraction": str(account["stop_distance_fraction"]),
            "max_single_position_fraction": str(account["max_single_position_fraction"]),
            "max_aggregate_exposure_fraction": str(account["max_aggregate_exposure_fraction"]),
            "max_open_positions": int(account["max_open_positions"]),
            "max_positions_per_mint": int(account["max_positions_per_mint"]),
        },
        "risk": {
            "realized_net_pnl_total_sol": str(realized_total),
            "equity_realized_only_sol": str(equity_realized_only),
            "open_cost_basis_exposure_sol": str(open_exposure),
            "reserve_amount_sol": str(reserve_amount),
            "estimated_available_capital_sol": str(max(ZERO, equity_realized_only - open_exposure - reserve_amount)),
            "daily_realized_pnl_24h_sol": str(_decimal(daily_realized_pnl or "0", "daily_realized_pnl")),
            "risk_fraction": str(account["risk_fraction"]),
            "stop_distance_fraction": str(account["stop_distance_fraction"]),
            "max_single_position_fraction": str(account["max_single_position_fraction"]),
            "max_aggregate_exposure_fraction": str(account["max_aggregate_exposure_fraction"]),
            "consecutive_losing_closed_positions": consecutive_losses,
            "open_position_count": sum(item["status"] == "open" for item in recovered),
            "mark_to_market_available": False,
            "risk_snapshot_completeness": "partial",
        },
        "positions": recovered,
        "position_count": len(recovered),
        "open_position_count": sum(item["status"] == "open" for item in recovered),
        "closed_position_count": sum(item["status"] == "closed" for item in recovered),
        "fill_count": len(fills),
        "seen_idempotency_keys": [row["idempotency_key"] for row in order_keys],
        "reconciliation": "passed",
        "source": "postgresql_fill_ledger",
    }
