"""LIVE calibration risk limits: the authoritative PostgreSQL layer.

Approved by the user 2026-12-09: two months of LIVE calibration, $50-$100
initial capital, moderate-aggressive appetite. The numbers (fractions of
initial capital; USD at the $100 design point) are:

    per-trade notional                10%  ($10.00 at $100, $5.00 at $50)
    max open positions                1    (same real maximum as PAPER, PR #373)
    max aggregate open exposure       10%  ($10.00 / $5.00)
    open exposure per bucket          10%  ($10.00 / $5.00)
    cumulative realized loss / bucket 20%  ($20.00 / $10.00)
    daily loss limit                  10%  ($10.00 / $5.00)
    total loss limit (automatic halt) 50%  ($50.00 / $25.00)
    calibration window                60 days

Full reasoning lives in docs/LIVE_CALIBRATION_RISK.md. The Rust gate
(engine/src/live_risk.rs) mirrors these limits for the decision layer;
this module persists the same policy and state (migration 064) and owns
the halt latch.

Fail-closed rules:

* No risk-state row means no entries. State is created only by the
  explicit operator ``initialize`` step, never automatically.
* Every entry is re-validated under the account-row lock in
  :func:`record_live_open`; a preflight :func:`check_live_entry` that
  passes is not an authorization to open.
* Open exposure is counted from ``live_calibration_positions`` rows, never
  trusted from a caller-supplied figure.
* The total-loss halt is a latch: only :func:`rearm_live_risk` clears it,
  only with an operator and a recorded reason, and re-arming re-baselines
  the loss limits at the realized loss to date. The cumulative realized
  PnL is kept for the record and never reset.
* The daily loss block clears at the next UTC day on its own; the
  per-bucket loss block clears only on re-arm.
* Any database error propagates: the caller must treat it as "do not
  enter". Nothing here arms LIVE, signs, broadcasts, or moves funds, and
  nothing weakens any PAPER gate.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation

import asyncpg

# Approved calibration numbers. Keep in sync with engine/src/live_risk.rs.
CALIBRATION_CAPITAL_USD = Decimal("100")
MIN_CALIBRATION_CAPITAL_USD = Decimal("50")
MAX_CALIBRATION_CAPITAL_USD = Decimal("100")
CALIBRATION_WINDOW_DAYS = 60
MAX_TRADE_NOTIONAL_FRACTION = Decimal("0.10")
MAX_OPEN_POSITIONS = 1
MAX_AGGREGATE_EXPOSURE_FRACTION = Decimal("0.10")
MAX_BUCKET_OPEN_EXPOSURE_FRACTION = Decimal("0.10")
MAX_BUCKET_REALIZED_LOSS_FRACTION = Decimal("0.20")
DAILY_LOSS_LIMIT_FRACTION = Decimal("0.10")
TOTAL_LOSS_LIMIT_FRACTION = Decimal("0.50")
MAX_BUCKET_LEN = 128
CENT = Decimal("0.01")


class LiveRiskBlocked(ValueError):
    """A LIVE calibration risk limit refused an entry. ``reason`` is the code."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def calibration_policy(capital_usd: Decimal | float | int | str = CALIBRATION_CAPITAL_USD) -> dict:
    """Build the approved calibration policy for ``capital_usd`` ($50-$100).

    Returns USD amounts as Decimals. Anything outside the approved range
    is rejected, never clamped: widening the range is a deliberate policy
    change, not a runtime knob.
    """
    capital = _money(capital_usd, "capital_usd")
    if capital < MIN_CALIBRATION_CAPITAL_USD or capital > MAX_CALIBRATION_CAPITAL_USD:
        raise ValueError("live_risk_capital_outside_calibration_range")
    policy = {
        "initial_capital_usd": capital,
        "max_trade_notional_usd": _cents(capital * MAX_TRADE_NOTIONAL_FRACTION),
        "max_open_positions": MAX_OPEN_POSITIONS,
        "max_aggregate_exposure_usd": _cents(capital * MAX_AGGREGATE_EXPOSURE_FRACTION),
        "max_bucket_open_exposure_usd": _cents(capital * MAX_BUCKET_OPEN_EXPOSURE_FRACTION),
        "max_bucket_realized_loss_usd": _cents(capital * MAX_BUCKET_REALIZED_LOSS_FRACTION),
        "daily_loss_limit_usd": _cents(capital * DAILY_LOSS_LIMIT_FRACTION),
        "total_loss_limit_usd": _cents(capital * TOTAL_LOSS_LIMIT_FRACTION),
        "calibration_window_days": CALIBRATION_WINDOW_DAYS,
    }
    validate_policy(policy)
    return policy


def validate_policy(policy: dict) -> None:
    """Invariant check for a policy dict. Fails closed, never repairs.

    The policy is not a runtime knob: capital must stay inside the
    approved $50-$100 range and every limit must equal the approved
    fraction of that capital (trade/aggregate/bucket exposure and daily
    loss 10%, bucket realized loss 20%, total loss 50%, exactly one open
    position, 60-day window). A persisted row edited by hand to widen
    any limit therefore refuses every entry instead of being honoured.
    Widening a fraction is a deliberate policy change in code, reviewed
    with the numbers table above, never a database edit.
    """
    if not isinstance(policy, dict):
        raise ValueError("live_risk_policy_invalid")
    try:
        amounts = {
            "initial_capital_usd": policy["initial_capital_usd"],
            "max_trade_notional_usd": policy["max_trade_notional_usd"],
            "max_aggregate_exposure_usd": policy["max_aggregate_exposure_usd"],
            "max_bucket_open_exposure_usd": policy["max_bucket_open_exposure_usd"],
            "max_bucket_realized_loss_usd": policy["max_bucket_realized_loss_usd"],
            "daily_loss_limit_usd": policy["daily_loss_limit_usd"],
            "total_loss_limit_usd": policy["total_loss_limit_usd"],
        }
        max_open_positions = policy["max_open_positions"]
        window_days = policy["calibration_window_days"]
    except KeyError as exc:
        raise ValueError("live_risk_policy_invalid") from exc
    if any(
        not isinstance(v, Decimal) or not v.is_finite() or v <= 0
        for v in amounts.values()
    ):
        raise ValueError("live_risk_policy_amount_invalid")
    capital = amounts["initial_capital_usd"]
    if capital < MIN_CALIBRATION_CAPITAL_USD or capital > MAX_CALIBRATION_CAPITAL_USD:
        raise ValueError("live_risk_policy_capital_outside_calibration_range")
    if (
        not isinstance(max_open_positions, int)
        or isinstance(max_open_positions, bool)
        or max_open_positions != MAX_OPEN_POSITIONS
    ):
        raise ValueError("live_risk_policy_max_open_positions_invalid")
    if (
        not isinstance(window_days, int)
        or isinstance(window_days, bool)
        or window_days != CALIBRATION_WINDOW_DAYS
    ):
        raise ValueError("live_risk_policy_window_invalid")
    approved = {
        "max_trade_notional_usd": _cents(capital * MAX_TRADE_NOTIONAL_FRACTION),
        "max_aggregate_exposure_usd": _cents(capital * MAX_AGGREGATE_EXPOSURE_FRACTION),
        "max_bucket_open_exposure_usd": _cents(
            capital * MAX_BUCKET_OPEN_EXPOSURE_FRACTION),
        "max_bucket_realized_loss_usd": _cents(
            capital * MAX_BUCKET_REALIZED_LOSS_FRACTION),
        "daily_loss_limit_usd": _cents(capital * DAILY_LOSS_LIMIT_FRACTION),
        "total_loss_limit_usd": _cents(capital * TOTAL_LOSS_LIMIT_FRACTION),
    }
    if any(amounts[field] != expected for field, expected in approved.items()):
        raise ValueError("live_risk_policy_not_approved_fractions")


def validate_bucket(bucket: str) -> None:
    """Learner bucket keys look like ``regime=2/setup=5``: printable ASCII
    without whitespace, 1..=128 chars. Anything else is rejected, never
    normalized into a different bucket."""
    if (
        not isinstance(bucket, str)
        or not 1 <= len(bucket) <= MAX_BUCKET_LEN
        or any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in bucket)
    ):
        raise LiveRiskBlocked("live_risk_bucket_invalid")


def validate_operator_reason(operator: str, reason: str) -> None:
    """Operator/reason rules, mirroring the PAPER unpause and risk-review tools."""
    if (
        not isinstance(operator, str)
        or not 1 <= len(operator) <= 64
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in operator)
    ):
        raise ValueError("live_risk_operator_invalid")
    if (
        not isinstance(reason, str)
        or not 8 <= len(reason) <= 160
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in reason)
    ):
        raise ValueError("live_risk_rearm_reason_required")


def _money(value, field: str) -> Decimal:
    try:
        amount = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"live_risk_{field}_invalid") from exc
    if not amount.is_finite():
        raise ValueError(f"live_risk_{field}_invalid")
    return amount


def _cents(value: Decimal) -> Decimal:
    return value.quantize(CENT)


def _today_utc() -> date:
    return datetime.now(timezone.utc).date()


def decide_live_entry(
    policy: dict,
    *,
    armed: bool,
    halted: bool,
    days_elapsed: int,
    notional_usd,
    bucket: str,
    open_positions: int,
    open_exposure_usd,
    bucket_open_exposure_usd,
    bucket_realized_loss_usd,
    daily_loss_usd,
) -> str:
    """Return ``"allow"`` or raise :class:`LiveRiskBlocked`. Pure: no I/O.

    Check order is deliberate: arming, halt latch, calibration window,
    then the size and exposure caps, then the loss blocks. Any failure is
    a refusal to open.
    """
    validate_policy(policy)
    if not armed:
        raise LiveRiskBlocked("live_risk_not_armed")
    if halted:
        raise LiveRiskBlocked("live_risk_total_loss_halted")
    if days_elapsed < 0:
        raise LiveRiskBlocked("live_risk_calibration_day_invalid")
    if days_elapsed >= policy["calibration_window_days"]:
        raise LiveRiskBlocked("live_risk_calibration_window_expired")
    notional = _money(notional_usd, "notional_usd")
    if notional <= 0:
        raise LiveRiskBlocked("live_risk_notional_invalid")
    validate_bucket(bucket)
    if notional > policy["max_trade_notional_usd"]:
        raise LiveRiskBlocked("live_risk_trade_notional_exceeds_cap")
    if open_positions >= policy["max_open_positions"]:
        raise LiveRiskBlocked("live_risk_max_open_positions")
    if _money(open_exposure_usd, "open_exposure_usd") + notional > policy["max_aggregate_exposure_usd"]:
        raise LiveRiskBlocked("live_risk_aggregate_exposure")
    if _money(bucket_open_exposure_usd, "bucket_open_exposure_usd") + notional > policy["max_bucket_open_exposure_usd"]:
        raise LiveRiskBlocked("live_risk_bucket_open_exposure")
    if _money(bucket_realized_loss_usd, "bucket_realized_loss_usd") >= policy["max_bucket_realized_loss_usd"]:
        raise LiveRiskBlocked("live_risk_bucket_realized_loss")
    if _money(daily_loss_usd, "daily_loss_usd") >= policy["daily_loss_limit_usd"]:
        raise LiveRiskBlocked("live_risk_daily_loss_limit")
    return "allow"


def decide_live_rearm(*, halted: bool, operator: str, reason: str) -> str:
    """Return ``"rearm"`` or ``"already_clear"``. Any other state fails closed."""
    validate_operator_reason(operator, reason)
    if not halted:
        return "already_clear"
    return "rearm"


def close_events(
    policy: dict,
    *,
    realized_net_pnl_usd,
    bucket_realized_loss_after_usd,
    daily_loss_after_usd,
    loss_vs_baseline_after_usd,
    already_halted: bool,
) -> list[str]:
    """Which limits a close trips, in evaluation order. Pure: no I/O."""
    validate_policy(policy)
    events: list[str] = []
    pnl = _money(realized_net_pnl_usd, "realized_net_pnl_usd")
    if pnl < 0 and _money(bucket_realized_loss_after_usd, "bucket_realized_loss_usd") >= policy["max_bucket_realized_loss_usd"]:
        events.append("bucket_loss_limit_hit")
    if _money(daily_loss_after_usd, "daily_loss_after_usd") >= policy["daily_loss_limit_usd"]:
        events.append("daily_loss_limit_hit")
    if not already_halted and _money(loss_vs_baseline_after_usd, "loss_vs_baseline_after_usd") >= policy["total_loss_limit_usd"]:
        events.append("total_loss_halt")
    return events


# --- PostgreSQL layer -------------------------------------------------------

def _policy_from_row(row) -> dict:
    policy = {
        "initial_capital_usd": _money(row["initial_capital_usd"], "initial_capital_usd"),
        "max_trade_notional_usd": _money(row["max_trade_notional_usd"], "max_trade_notional_usd"),
        "max_open_positions": int(row["max_open_positions"]),
        "max_aggregate_exposure_usd": _money(row["max_aggregate_exposure_usd"], "max_aggregate_exposure_usd"),
        "max_bucket_open_exposure_usd": _money(row["max_bucket_open_exposure_usd"], "max_bucket_open_exposure_usd"),
        "max_bucket_realized_loss_usd": _money(row["max_bucket_realized_loss_usd"], "max_bucket_realized_loss_usd"),
        "daily_loss_limit_usd": _money(row["daily_loss_limit_usd"], "daily_loss_limit_usd"),
        "total_loss_limit_usd": _money(row["total_loss_limit_usd"], "total_loss_limit_usd"),
        "calibration_window_days": int(row["calibration_window_days"]),
    }
    validate_policy(policy)
    return policy


def _state_from_row(row) -> dict:
    policy = _policy_from_row(row)
    realized = _money(row["realized_net_pnl_usd"], "realized_net_pnl_usd")
    baseline = _money(row["loss_baseline_usd"], "loss_baseline_usd")
    return {
        "policy": policy,
        "realized_net_pnl_usd": realized,
        "loss_baseline_usd": baseline,
        "loss_vs_baseline_usd": _cents(max(Decimal("0"), baseline - realized)),
        "realized_net_pnl_usd_day": _money(row["realized_net_pnl_usd_day"], "realized_net_pnl_usd_day"),
        "pnl_day": row["pnl_day"],
        "closed_trades": int(row["closed_trades"]),
        "halted": bool(row["halted"]),
        "halt_reason": row["halt_reason"],
        "halted_at": row["halted_at"],
        "rearmed_by": row["rearmed_by"],
        "rearmed_at": row["rearmed_at"],
        "rearm_reason": row["rearm_reason"],
        "calibration_started_at": row["calibration_started_at"],
        "created_at": row["created_at"],
    }


async def _fetch_state(conn, account_id: uuid.UUID, *, for_update: bool):
    row = await conn.fetchrow(
        """SELECT * FROM live_calibration_risk_state WHERE account_id=$1"""
        + (" FOR UPDATE" if for_update else ""),
        account_id,
    )
    if row is None:
        raise ValueError("live_risk_not_initialized")
    return _state_from_row(row)


async def _fetch_live_mode(conn, account_id: uuid.UUID) -> str | None:
    return await conn.fetchval(
        "SELECT mode FROM live_execution_controls WHERE account_id=$1",
        account_id,
    )


async def _fetch_open_state(conn, account_id: uuid.UUID):
    """Open exposure counted from persisted position rows. Never trusted
    from a caller-supplied figure."""
    rows = await conn.fetch(
        """SELECT bucket, COUNT(*) AS open_count,
                  COALESCE(SUM(notional_usd), 0) AS exposure
           FROM live_calibration_positions
           WHERE account_id=$1 AND status='open' GROUP BY bucket""",
        account_id,
    )
    open_positions = 0
    open_exposure = Decimal("0")
    by_bucket: dict[str, Decimal] = {}
    for row in rows:
        open_positions += int(row["open_count"])
        exposure = _money(row["exposure"], "open_exposure_usd")
        open_exposure += exposure
        by_bucket[row["bucket"]] = exposure
    return open_positions, open_exposure, by_bucket


async def _fetch_bucket_loss(conn, account_id: uuid.UUID, bucket: str) -> Decimal:
    value = await conn.fetchval(
        """SELECT realized_loss_usd FROM live_calibration_bucket_state
           WHERE account_id=$1 AND bucket=$2""",
        account_id, bucket,
    )
    return Decimal("0") if value is None else _money(value, "bucket_realized_loss_usd")


def _days_elapsed(started_at: datetime, today: date) -> int:
    return (today - started_at.astimezone(timezone.utc).date()).days


def _effective_daily_loss(state: dict, today: date) -> Decimal:
    if state["pnl_day"] is None or state["pnl_day"] != today:
        return Decimal("0")
    return max(Decimal("0"), -state["realized_net_pnl_usd_day"])


def _status_payload(account_id: uuid.UUID, state: dict, open_positions: int,
                    open_exposure: Decimal, by_bucket: dict, today: date) -> dict:
    policy = state["policy"]
    return {
        "status": "halted" if state["halted"] else "active",
        "account_id": str(account_id),
        "initial_capital_usd": str(policy["initial_capital_usd"]),
        "max_trade_notional_usd": str(policy["max_trade_notional_usd"]),
        "max_open_positions": policy["max_open_positions"],
        "daily_loss_limit_usd": str(policy["daily_loss_limit_usd"]),
        "total_loss_limit_usd": str(policy["total_loss_limit_usd"]),
        "calibration_window_days": policy["calibration_window_days"],
        "calibration_days_elapsed": _days_elapsed(state["calibration_started_at"], today),
        "realized_net_pnl_usd": str(state["realized_net_pnl_usd"]),
        "loss_vs_baseline_usd": str(state["loss_vs_baseline_usd"]),
        "remaining_daily_loss_budget_usd": str(_cents(max(
            Decimal("0"), policy["daily_loss_limit_usd"] - _effective_daily_loss(state, today)))),
        "remaining_total_loss_budget_usd": str(_cents(max(
            Decimal("0"), policy["total_loss_limit_usd"] - state["loss_vs_baseline_usd"]))),
        "open_positions": open_positions,
        "open_exposure_usd": str(open_exposure),
        "open_exposure_by_bucket_usd": {k: str(v) for k, v in sorted(by_bucket.items())},
        "closed_trades": state["closed_trades"],
        "halted": state["halted"],
        "halt_reason": state["halt_reason"],
        "halted_at": state["halted_at"].isoformat() if state["halted_at"] else None,
        "rearmed_by": state["rearmed_by"],
        "rearmed_at": state["rearmed_at"].isoformat() if state["rearmed_at"] else None,
    }


async def initialize_live_calibration_risk(
    pool,
    account_id: uuid.UUID,
    *,
    operator: str,
    reason: str,
    capital_usd: Decimal | float | int | str = CALIBRATION_CAPITAL_USD,
    calibration_started_at: datetime | None = None,
) -> dict:
    """Create the risk-state row for one account. Operator-audited, once only.

    This does not arm LIVE: ``live_execution_controls.mode`` is untouched
    and stays ``disabled`` until the separate arming decision. Without this
    row no LIVE entry is possible anywhere.
    """
    validate_operator_reason(operator, reason)
    policy = calibration_policy(capital_usd)
    started_at = calibration_started_at or datetime.now(timezone.utc)
    if started_at.tzinfo is None:
        raise ValueError("live_risk_calibration_started_at_naive")
    async with pool.acquire() as conn:
        async with conn.transaction():
            account_mode = await conn.fetchval(
                "SELECT account_mode FROM paper_accounts WHERE account_id=$1",
                account_id,
            )
            if account_mode is None:
                raise ValueError("paper_account_not_found")
            if account_mode not in {"research", "validated"}:
                raise ValueError("paper_account_mode_required")
            existing = await conn.fetchval(
                "SELECT account_id FROM live_calibration_risk_state WHERE account_id=$1",
                account_id,
            )
            if existing is not None:
                raise ValueError("live_risk_already_initialized")
            await conn.execute(
                """INSERT INTO live_calibration_risk_state
                   (account_id, initial_capital_usd, max_trade_notional_usd,
                    max_open_positions, max_aggregate_exposure_usd,
                    max_bucket_open_exposure_usd, max_bucket_realized_loss_usd,
                    daily_loss_limit_usd, total_loss_limit_usd,
                    calibration_window_days, calibration_started_at)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)""",
                account_id,
                policy["initial_capital_usd"],
                policy["max_trade_notional_usd"],
                policy["max_open_positions"],
                policy["max_aggregate_exposure_usd"],
                policy["max_bucket_open_exposure_usd"],
                policy["max_bucket_realized_loss_usd"],
                policy["daily_loss_limit_usd"],
                policy["total_loss_limit_usd"],
                policy["calibration_window_days"],
                started_at,
            )
            await conn.execute(
                """INSERT INTO live_calibration_risk_events
                   (account_id, event_type, operator, reason, amount_usd)
                   VALUES($1, 'initialized', $2, $3, $4)""",
                account_id, operator, reason, policy["initial_capital_usd"],
            )
    return await live_risk_status(pool, account_id)


async def live_risk_status(pool, account_id: uuid.UUID) -> dict:
    """Read-only point-in-time risk status for one account."""
    today = _today_utc()
    async with pool.acquire() as conn:
        state = await _fetch_state(conn, account_id, for_update=False)
        open_positions, open_exposure, by_bucket = await _fetch_open_state(conn, account_id)
    return _status_payload(account_id, state, open_positions, open_exposure, by_bucket, today)


async def check_live_entry(pool, account_id: uuid.UUID, *, notional_usd, bucket: str) -> dict:
    """Preflight: would an entry of this size in this bucket be allowed now?

    Read-only and advisory: the committing gate is :func:`record_live_open`,
    which re-validates under lock. A passing preflight is not an
    authorization to open.
    """
    today = _today_utc()
    async with pool.acquire() as conn:
        state = await _fetch_state(conn, account_id, for_update=False)
        live_mode = await _fetch_live_mode(conn, account_id)
        open_positions, open_exposure, by_bucket = await _fetch_open_state(conn, account_id)
        bucket_loss = await _fetch_bucket_loss(conn, account_id, bucket)
    decide_live_entry(
        state["policy"],
        armed=(live_mode == "armed"),
        halted=state["halted"],
        days_elapsed=_days_elapsed(state["calibration_started_at"], today),
        notional_usd=notional_usd,
        bucket=bucket,
        open_positions=open_positions,
        open_exposure_usd=open_exposure,
        bucket_open_exposure_usd=by_bucket.get(bucket, Decimal("0")),
        bucket_realized_loss_usd=bucket_loss,
        daily_loss_usd=_effective_daily_loss(state, today),
    )
    payload = _status_payload(account_id, state, open_positions, open_exposure, by_bucket, today)
    payload["status"] = "allow"
    payload["live_mode"] = live_mode
    return payload


async def record_live_open_conn(
    conn,
    account_id: uuid.UUID,
    *,
    position_id: str,
    idempotency_key: str,
    notional_usd,
    bucket: str,
) -> dict:
    """Commit an open position after re-validating every limit under lock.

    A repeated call with the same idempotency key replays the stored
    position instead of opening twice. Any limit refusal or database error
    means the position was not opened.

    Runs on the caller's connection inside a transaction (a savepoint
    when the caller already holds one), so the executor can reserve the
    journal row and this risk position atomically: either both commit
    or neither does. A per-account advisory lock serializes concurrent
    opens/closes for the account before any state is read, on top of the
    risk-state row lock, so two racing BUYs cannot both pass the
    one-position check.
    """
    if not isinstance(position_id, str) or not 1 <= len(position_id) <= 128:
        raise ValueError("live_risk_position_id_invalid")
    if not isinstance(idempotency_key, str) or not 1 <= len(idempotency_key) <= 128:
        raise ValueError("live_risk_idempotency_key_invalid")
    notional = _cents(_money(notional_usd, "notional_usd"))
    if notional <= 0:
        raise LiveRiskBlocked("live_risk_notional_invalid")
    validate_bucket(bucket)
    today = _today_utc()
    async with conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", idempotency_key)
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            f"live-risk-account:{account_id}")
        replay = await conn.fetchrow(
            """SELECT position_id, account_id, bucket, notional_usd, status
               FROM live_calibration_positions WHERE idempotency_key=$1""",
            idempotency_key,
        )
        if replay is not None:
            if (
                replay["position_id"] != position_id
                or replay["account_id"] != account_id
                or replay["bucket"] != bucket
                or _money(replay["notional_usd"], "notional_usd") != notional
            ):
                raise ValueError("live_risk_idempotency_key_conflict")
            return {
                "status": "replayed",
                "position_id": replay["position_id"],
                "account_id": str(account_id),
                "bucket": replay["bucket"],
                "notional_usd": str(_money(replay["notional_usd"], "notional_usd")),
                "position_status": replay["status"],
            }
        state = await _fetch_state(conn, account_id, for_update=True)
        live_mode = await _fetch_live_mode(conn, account_id)
        open_positions, open_exposure, by_bucket = await _fetch_open_state(conn, account_id)
        bucket_loss = await _fetch_bucket_loss(conn, account_id, bucket)
        decide_live_entry(
            state["policy"],
            armed=(live_mode == "armed"),
            halted=state["halted"],
            days_elapsed=_days_elapsed(state["calibration_started_at"], today),
            notional_usd=notional,
            bucket=bucket,
            open_positions=open_positions,
            open_exposure_usd=open_exposure,
            bucket_open_exposure_usd=by_bucket.get(bucket, Decimal("0")),
            bucket_realized_loss_usd=bucket_loss,
            daily_loss_usd=_effective_daily_loss(state, today),
        )
        await conn.execute(
            """INSERT INTO live_calibration_positions
               (position_id, account_id, bucket, notional_usd, status, idempotency_key)
               VALUES($1,$2,$3,$4,'open',$5)""",
            position_id, account_id, bucket, notional, idempotency_key,
        )
        await conn.execute(
            """INSERT INTO live_calibration_risk_events
               (account_id, event_type, amount_usd, bucket, position_id, idempotency_key)
               VALUES($1, 'position_opened', $2, $3, $4, $5)""",
            account_id, notional, bucket, position_id, f"open:{idempotency_key}",
        )
    return {
        "status": "opened",
        "position_id": position_id,
        "account_id": str(account_id),
        "bucket": bucket,
        "notional_usd": str(notional),
        "position_status": "open",
    }


async def record_live_close_conn(
    conn,
    account_id: uuid.UUID,
    *,
    position_id: str,
    idempotency_key: str,
    realized_net_pnl_usd,
) -> dict:
    """Commit a close: release exposure, fold net PnL into the totals, and
    trip whatever limits the close breaches.

    ``realized_net_pnl_usd`` is net of all measured costs. A repeated call
    with the same idempotency key replays the stored outcome instead of
    double-counting realized PnL. A close that trips the total-loss limit
    latches the halt in the same transaction. Runs on the caller's
    connection (savepoint inside a caller transaction) under the same
    per-account advisory lock as :func:`record_live_open_conn`.
    """
    if not isinstance(position_id, str) or not 1 <= len(position_id) <= 128:
        raise ValueError("live_risk_position_id_invalid")
    if not isinstance(idempotency_key, str) or not 1 <= len(idempotency_key) <= 128:
        raise ValueError("live_risk_idempotency_key_invalid")
    pnl = _cents(_money(realized_net_pnl_usd, "realized_net_pnl_usd"))
    today = _today_utc()
    async with conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", idempotency_key)
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            f"live-risk-account:{account_id}")
        replay = await conn.fetchrow(
            """SELECT account_id, event_type, amount_usd, bucket, position_id
               FROM live_calibration_risk_events
               WHERE idempotency_key=$1""",
            idempotency_key,
        )
        if replay is not None:
            if (replay["event_type"] != "position_closed"
                    or replay["account_id"] != account_id
                    or replay["position_id"] != position_id):
                raise ValueError("live_risk_idempotency_key_conflict")
            return {
                "status": "replayed",
                "position_id": replay["position_id"],
                "account_id": str(account_id),
                "bucket": replay["bucket"],
                "realized_net_pnl_usd": str(_money(replay["amount_usd"], "realized_net_pnl_usd")),
            }
        state = await _fetch_state(conn, account_id, for_update=True)
        position = await conn.fetchrow(
            """SELECT account_id, bucket, notional_usd, status
               FROM live_calibration_positions
               WHERE position_id=$1 FOR UPDATE""",
            position_id,
        )
        if position is None or position["account_id"] != account_id \
                or position["status"] != "open":
            raise ValueError("live_risk_position_not_open")
        bucket = position["bucket"]
        # UTC-day rollover: a new day starts with a fresh daily PnL.
        daily_before = Decimal("0") if state["pnl_day"] != today else state["realized_net_pnl_usd_day"]
        daily_after = daily_before + pnl
        daily_loss_after = max(Decimal("0"), -daily_after)
        realized_after = state["realized_net_pnl_usd"] + pnl
        loss_vs_baseline_after = max(
            Decimal("0"), state["loss_baseline_usd"] - realized_after)
        bucket_loss_before = await _fetch_bucket_loss(conn, account_id, bucket)
        bucket_loss_after = bucket_loss_before + (-pnl if pnl < 0 else Decimal("0"))
        events = close_events(
            state["policy"],
            realized_net_pnl_usd=pnl,
            bucket_realized_loss_after_usd=bucket_loss_after,
            daily_loss_after_usd=daily_loss_after,
            loss_vs_baseline_after_usd=loss_vs_baseline_after,
            already_halted=state["halted"],
        )
        halt_now = "total_loss_halt" in events
        if pnl < 0:
            await conn.execute(
                """INSERT INTO live_calibration_bucket_state
                   (account_id, bucket, realized_loss_usd)
                   VALUES($1,$2,$3)
                   ON CONFLICT(account_id, bucket)
                   DO UPDATE SET realized_loss_usd=EXCLUDED.realized_loss_usd,
                                 updated_at=now()""",
                account_id, bucket, bucket_loss_after,
            )
        await conn.execute(
            """UPDATE live_calibration_positions
               SET status='closed', realized_net_pnl_usd=$2, closed_at=now()
               WHERE position_id=$1""",
            position_id, pnl,
        )
        await conn.execute(
            """UPDATE live_calibration_risk_state
               SET realized_net_pnl_usd=$2,
                   realized_net_pnl_usd_day=$3, pnl_day=$4,
                   closed_trades=closed_trades+1,
                   halted=$5, halt_reason=$6, halted_at=$7, updated_at=now()
               WHERE account_id=$1""",
            account_id, realized_after, daily_after, today,
            state["halted"] or halt_now,
            "total_loss_limit" if (state["halted"] or halt_now) else None,
            state["halted_at"] if state["halted"] else (
                datetime.now(timezone.utc) if halt_now else None),
        )
        await conn.execute(
            """INSERT INTO live_calibration_risk_events
               (account_id, event_type, amount_usd, bucket, position_id, idempotency_key)
               VALUES($1, 'position_closed', $2, $3, $4, $5)""",
            account_id, pnl, bucket, position_id, idempotency_key,
        )
        for event_type in events:
            if event_type == "position_closed":
                continue
            await conn.execute(
                """INSERT INTO live_calibration_risk_events
                   (account_id, event_type, amount_usd, bucket, position_id)
                   VALUES($1, $2, $3, $4, $5)""",
                account_id, event_type, pnl, bucket, position_id,
            )
    return {
        "status": "closed",
        "position_id": position_id,
        "account_id": str(account_id),
        "bucket": bucket,
        "realized_net_pnl_usd": str(pnl),
        "events": events,
        "halted": state["halted"] or halt_now,
        "realized_net_pnl_total_usd": str(realized_after),
        "remaining_total_loss_budget_usd": str(_cents(max(
        Decimal("0"),
        state["policy"]["total_loss_limit_usd"] - loss_vs_baseline_after))),
    }


async def record_live_open(pool, account_id: uuid.UUID, **kwargs) -> dict:
    """Pool wrapper over :func:`record_live_open_conn` (operator CLI)."""
    async with pool.acquire() as conn:
        return await record_live_open_conn(conn, account_id, **kwargs)


async def record_live_close(pool, account_id: uuid.UUID, **kwargs) -> dict:
    """Pool wrapper over :func:`record_live_close_conn` (operator CLI)."""
    async with pool.acquire() as conn:
        return await record_live_close_conn(conn, account_id, **kwargs)


async def load_live_risk_policy_conn(conn, account_id: uuid.UUID) -> dict | None:
    """The validated USD calibration policy for an account, or None.

    None means the operator ``initialize`` step never ran: arming and
    entries must refuse, never invent a policy. A present row is run
    through :func:`validate_policy`, so a hand-widened row raises
    instead of being honoured.
    """
    row = await conn.fetchrow(
        "SELECT * FROM live_calibration_risk_state WHERE account_id=$1",
        account_id,
    )
    if row is None:
        return None
    return _policy_from_row(row)


async def rearm_live_risk(pool, account_id: uuid.UUID, *, operator: str, reason: str) -> dict:
    """Clear the total-loss halt. Only this function clears it, only with
    an operator and a recorded reason, and only while halted.

    Re-arming re-baselines every loss limit at the realized loss to date:
    the operator accepts the loss so far and risks at most one more total
    limit from the new baseline. It also resets the daily PnL and the
    per-bucket loss tallies. It never resets the cumulative realized PnL.
    The halt does not rewrite ``live_execution_controls.mode``: arming stays
    a separate decision, and a re-armed account trades again only if its
    mode is still ``armed``.
    """
    validate_operator_reason(operator, reason)
    today = _today_utc()
    async with pool.acquire() as conn:
        async with conn.transaction():
            state = await _fetch_state(conn, account_id, for_update=True)
            decision = decide_live_rearm(
                halted=state["halted"], operator=operator, reason=reason)
            if decision == "already_clear":
                return {
                    "status": "already_clear",
                    "account_id": str(account_id),
                    "halted": False,
                }
            await conn.execute(
                """UPDATE live_calibration_risk_state
                   SET loss_baseline_usd=realized_net_pnl_usd,
                       realized_net_pnl_usd_day=0, pnl_day=$2,
                       halted=FALSE, halt_reason=NULL, halted_at=NULL,
                       rearmed_by=$3, rearmed_at=now(), rearm_reason=$4,
                       updated_at=now()
                   WHERE account_id=$1""",
                account_id, today, operator, reason,
            )
            await conn.execute(
                "DELETE FROM live_calibration_bucket_state WHERE account_id=$1",
                account_id,
            )
            await conn.execute(
                """INSERT INTO live_calibration_risk_events
                   (account_id, event_type, operator, reason, amount_usd)
                   VALUES($1, 'rearmed', $2, $3, $4)""",
                account_id, operator, reason, state["realized_net_pnl_usd"],
            )
    return {
        "status": "rearmed",
        "account_id": str(account_id),
        "operator": operator,
        "reason": reason,
        "realized_net_pnl_usd_at_rearm": str(state["realized_net_pnl_usd"]),
        "new_loss_baseline_usd": str(state["realized_net_pnl_usd"]),
    }


# --- Operator CLI -----------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status").add_argument("--account-id", required=True)
    init = sub.add_parser("initialize")
    init.add_argument("--account-id", required=True)
    init.add_argument("--operator", required=True)
    init.add_argument("--reason", required=True)
    init.add_argument("--capital-usd", default="100")
    check = sub.add_parser("check")
    check.add_argument("--account-id", required=True)
    check.add_argument("--notional-usd", required=True)
    check.add_argument("--bucket", required=True)
    open_cmd = sub.add_parser("open")
    open_cmd.add_argument("--account-id", required=True)
    open_cmd.add_argument("--position-id", required=True)
    open_cmd.add_argument("--idempotency-key", required=True)
    open_cmd.add_argument("--notional-usd", required=True)
    open_cmd.add_argument("--bucket", required=True)
    close = sub.add_parser("close")
    close.add_argument("--account-id", required=True)
    close.add_argument("--position-id", required=True)
    close.add_argument("--idempotency-key", required=True)
    close.add_argument("--realized-net-pnl-usd", required=True)
    rearm = sub.add_parser("rearm")
    rearm.add_argument("--account-id", required=True)
    rearm.add_argument("--operator", required=True)
    rearm.add_argument("--reason", required=True)
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    try:
        account_id = uuid.UUID(args.account_id)
    except ValueError as exc:
        raise SystemExit("invalid_account_id") from exc
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1, command_timeout=15)
    try:
        try:
            if args.command == "status":
                result = await live_risk_status(pool, account_id)
            elif args.command == "initialize":
                result = await initialize_live_calibration_risk(
                    pool, account_id,
                    operator=args.operator, reason=args.reason,
                    capital_usd=args.capital_usd,
                )
            elif args.command == "check":
                result = await check_live_entry(
                    pool, account_id,
                    notional_usd=args.notional_usd, bucket=args.bucket,
                )
            elif args.command == "open":
                result = await record_live_open(
                    pool, account_id,
                    position_id=args.position_id,
                    idempotency_key=args.idempotency_key,
                    notional_usd=args.notional_usd, bucket=args.bucket,
                )
            elif args.command == "close":
                result = await record_live_close(
                    pool, account_id,
                    position_id=args.position_id,
                    idempotency_key=args.idempotency_key,
                    realized_net_pnl_usd=args.realized_net_pnl_usd,
                )
            elif args.command == "rearm":
                result = await rearm_live_risk(
                    pool, account_id,
                    operator=args.operator, reason=args.reason,
                )
            else:  # pragma: no cover - argparse enforces the choices
                raise SystemExit("unknown_command")
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    asyncio.run(main())
