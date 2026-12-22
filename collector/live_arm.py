"""Arm, observe-only, or disarm LIVE execution for one paper account.

This is the only audited arming path (audit 2026-12-09 §6 F2). Arming was
previously possible only by manual SQL, with no operator, reason, capital
or limits recorded, and cluster silently defaulted to mainnet-beta. This
CLI records every state change in live_arming_events (append-only) and on
the live_execution_controls row itself.

Fail-closed rules, decided in decide_arm() so they are unit-testable:
- LIVE is disabled by default: a new account gets mode='disabled' with no
  cluster chosen (NULL), and arming refuses without an explicit --cluster.
- Arming refuses without calibration limits: capital, max trade, max daily
  loss and max open positions are all required. The approved LIVE
  calibration shape is enforced in SOL terms too: exactly one open
  position, and max trade and max daily loss each at most 10% of the
  deployed capital (the same fractions the USD policy in
  collector/live_risk.py enforces at the executor).
- Arming refuses without an initialized USD calibration policy
  (live_calibration_risk_state, validated by live_risk.validate_policy):
  the SOL limits above are not a substitute for the $50-$100 policy, and
  no account may reach mode='armed' in a state where the executor would
  have to invent one. Observe-only and disarm need no policy.
- Arming refuses while the paper account is paused/frozen or the
  two-provider quorum is unhealthy: LIVE must never start from
  unreconciled state.
- Re-arming an already-armed account with different parameters is refused;
  disarm first, so no limit ever changes silently. An identical re-arm is
  a no-op and writes no audit event.
- Disarm is a safety action: it is never blocked by provider health or by
  a paused/frozen paper account.

Arming this control row enables no execution by itself: the executor
additionally requires the kill switch released, the deploy-time env
approvals, a fresh bucket + SOL/USD price on every BUY, and a risk
reservation against the USD policy, and activation remains a separate
explicit operator decision. Nothing here weakens the PAPER gates: the operator unpause and
the risk review still refuse any account whose live mode is not
'disabled'.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import asyncpg

from .live_risk import load_live_risk_policy_conn
from .paper_account_unpause import _provider_quorum_healthy

# Approved LIVE calibration shape (2026-12-09, docs/LIVE_CALIBRATION_RISK.md):
# exactly one open position, per-trade and daily-loss limits each at most
# 10% of deployed capital. Mirrors collector/live_risk.py fractions.
LIVE_MAX_OPEN_POSITIONS = 1
LIVE_MAX_TRADE_FRACTION = Decimal("0.10")
LIVE_MAX_DAILY_LOSS_FRACTION = Decimal("0.10")

CLUSTERS = ("mainnet-beta", "devnet")
ACTIONS = ("armed", "observe_only", "disabled")


def _require_text(value: str | None, *, min_len: int, max_len: int, code: str) -> str:
    if (
        not isinstance(value, str)
        or any(ch in value for ch in "\n\r")
        or not min_len <= len(value) <= max_len
    ):
        raise ValueError(code)
    return value


def _to_decimal(value: Decimal | int | float | str | None, *, code: str) -> Decimal | None:
    if value is None:
        return None
    try:
        amount = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(code) from exc
    if not amount.is_finite():
        raise ValueError(code)
    return amount


def _require_positive_limit(value: Decimal | int | float | str | None, *, code: str) -> Decimal:
    amount = _to_decimal(value, code=code)
    if amount is None or amount <= 0:
        raise ValueError(code)
    return amount


def decide_arm(
    *,
    account_mode: str,
    paused: bool,
    entries_frozen: bool,
    current_mode: str,
    current_cluster: str | None,
    current_capital_sol: Decimal | None,
    current_max_trade_sol: Decimal | None,
    current_max_daily_loss_sol: Decimal | None,
    current_max_open_positions: int | None,
    action: str,
    operator: str,
    reason: str,
    cluster: str | None,
    capital_sol: Decimal | int | float | str | None,
    max_trade_sol: Decimal | int | float | str | None,
    max_daily_loss_sol: Decimal | int | float | str | None,
    max_open_positions: int | None,
    providers_healthy: bool,
) -> str:
    """Return the action taken, or ``already_<action>`` for an identical no-op.

    Any other state fails closed with a ValueError naming the refusal.
    """
    if account_mode not in {"research", "validated"}:
        raise ValueError("paper_account_mode_required")
    if action not in ACTIONS:
        raise ValueError("live_arm_action_required")
    if current_mode not in ACTIONS:
        raise ValueError("live_control_mode_unknown")
    _require_text(operator, min_len=3, max_len=80, code="live_arm_operator_required")
    _require_text(reason, min_len=8, max_len=160, code="live_arm_reason_required")

    if action == "disabled":
        # Safety action: never blocked by provider health or paper state.
        if current_mode == "disabled":
            return "already_disabled"
        return "disabled"

    # Any escalation needs a clear paper account on a healthy quorum.
    if not providers_healthy:
        raise ValueError("live_arm_provider_quorum_unhealthy")
    if paused or entries_frozen:
        raise ValueError("live_arm_paper_account_not_clear")

    if cluster not in CLUSTERS:
        raise ValueError("live_arm_cluster_required")

    if action == "observe_only":
        if capital_sol is not None or max_trade_sol is not None or max_daily_loss_sol is not None or max_open_positions is not None:
            raise ValueError("live_arm_observe_only_takes_no_limits")
        if current_mode == "observe_only":
            if current_cluster == cluster:
                return "already_observe_only"
            raise ValueError("live_arm_rearm_requires_disarm")
        return "observe_only"

    # action == "armed": every calibration limit is required, and the
    # approved fractions bind in SOL terms: trade and daily loss each at
    # most 10% of the capital actually deployed.
    capital = _require_positive_limit(capital_sol, code="live_arm_capital_required")
    trade = _require_positive_limit(max_trade_sol, code="live_arm_trade_limit_required")
    daily_loss = _require_positive_limit(
        max_daily_loss_sol, code="live_arm_daily_loss_limit_required"
    )
    if trade > capital:
        raise ValueError("live_arm_trade_limit_exceeds_capital")
    if trade > capital * LIVE_MAX_TRADE_FRACTION:
        raise ValueError("live_arm_trade_limit_exceeds_calibration_fraction")
    if daily_loss > capital:
        raise ValueError("live_arm_daily_loss_limit_exceeds_capital")
    if daily_loss > capital * LIVE_MAX_DAILY_LOSS_FRACTION:
        raise ValueError("live_arm_daily_loss_limit_exceeds_calibration_fraction")
    if (
        not isinstance(max_open_positions, int)
        or isinstance(max_open_positions, bool)
        or not 1 <= max_open_positions <= LIVE_MAX_OPEN_POSITIONS
    ):
        raise ValueError("live_arm_position_limit_required")
    if current_mode == "armed":
        if (
            current_cluster == cluster
            and current_capital_sol == capital
            and current_max_trade_sol == trade
            and current_max_daily_loss_sol == daily_loss
            and current_max_open_positions == max_open_positions
        ):
            return "already_armed"
        raise ValueError("live_arm_rearm_requires_disarm")
    return "armed"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", required=True)
    parser.add_argument("--action", required=True, choices=ACTIONS)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--cluster", choices=CLUSTERS)
    parser.add_argument("--capital-sol", type=Decimal)
    parser.add_argument("--max-trade-sol", type=Decimal)
    parser.add_argument("--max-daily-loss-sol", type=Decimal)
    parser.add_argument("--max-open-positions", type=int)
    return parser.parse_args()


def _decimal_json(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


async def arm_account(
    pool: asyncpg.Pool,
    account_id: uuid.UUID,
    *,
    action: str,
    operator: str,
    reason: str,
    cluster: str | None,
    capital_sol: Decimal | None,
    max_trade_sol: Decimal | None,
    max_daily_loss_sol: Decimal | None,
    max_open_positions: int | None,
) -> dict:
    # Disarm never waits on the provider preflight: a safety action must
    # stay available exactly when the feeds are unhealthy.
    providers_healthy = True
    if action != "disabled":
        async with pool.acquire() as conn:
            providers_healthy = await _provider_quorum_healthy(conn)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """SELECT a.account_mode,a.paused,a.entries_frozen,
                          c.mode AS live_mode,c.cluster AS live_cluster,
                          c.capital_sol AS live_capital,
                          c.max_trade_sol AS live_max_trade,
                          c.max_daily_loss_sol AS live_max_daily_loss,
                          c.max_open_positions AS live_max_positions,
                          c.armed_by AS live_armed_by,
                          c.armed_at AS live_armed_at
                   FROM paper_accounts a
                   LEFT JOIN live_execution_controls c ON c.account_id=a.account_id
                   WHERE a.account_id=$1
                   FOR UPDATE OF a""",
                account_id,
            )
            if row is None:
                raise ValueError("paper_account_not_found")
            current_mode = row["live_mode"] or "disabled"
            decision = decide_arm(
                account_mode=row["account_mode"],
                paused=bool(row["paused"]),
                entries_frozen=bool(row["entries_frozen"]),
                current_mode=current_mode,
                current_cluster=row["live_cluster"],
                current_capital_sol=row["live_capital"],
                current_max_trade_sol=row["live_max_trade"],
                current_max_daily_loss_sol=row["live_max_daily_loss"],
                current_max_open_positions=row["live_max_positions"],
                action=action,
                operator=operator,
                reason=reason,
                cluster=cluster,
                capital_sol=capital_sol,
                max_trade_sol=max_trade_sol,
                max_daily_loss_sol=max_daily_loss_sol,
                max_open_positions=max_open_positions,
                providers_healthy=providers_healthy,
            )
            if action == "armed":
                # No USD calibration policy, no arming: the executor
                # reserves every BUY against live_calibration_risk_state
                # and must never invent the $50-$100 policy at trade
                # time. Checked inside this transaction, and also on an
                # identical re-arm, so a deleted/widened policy row
                # cannot hide behind an already-armed no-op.
                policy = await load_live_risk_policy_conn(conn, account_id)
                if policy is None:
                    raise ValueError("live_arm_usd_policy_required")
            if decision.startswith("already_"):
                return _payload(
                    status=decision,
                    account_id=account_id,
                    account_mode=row["account_mode"],
                    live_mode=current_mode,
                    cluster=row["live_cluster"],
                    capital_sol=row["live_capital"],
                    max_trade_sol=row["live_max_trade"],
                    max_daily_loss_sol=row["live_max_daily_loss"],
                    max_open_positions=row["live_max_positions"],
                    armed_by=row["live_armed_by"],
                    armed_at=row["live_armed_at"],
                )
            armed_at = datetime.now(timezone.utc) if decision == "armed" else None
            await conn.execute(
                """INSERT INTO live_execution_controls
                     (account_id,mode,cluster,max_trade_sol,max_daily_loss_sol,
                      max_open_positions,require_wallet_confirmation,
                      armed_by_user,armed_at,armed_by,armed_reason,capital_sol)
                   VALUES($1,$2,$3,$4,$5,$6,TRUE,$7,$8,$9,$10,$11)
                   ON CONFLICT(account_id) DO UPDATE SET
                     mode=EXCLUDED.mode,cluster=EXCLUDED.cluster,
                     max_trade_sol=EXCLUDED.max_trade_sol,
                     max_daily_loss_sol=EXCLUDED.max_daily_loss_sol,
                     max_open_positions=EXCLUDED.max_open_positions,
                     require_wallet_confirmation=TRUE,
                     armed_by_user=EXCLUDED.armed_by_user,
                     armed_at=EXCLUDED.armed_at,
                     armed_by=EXCLUDED.armed_by,
                     armed_reason=EXCLUDED.armed_reason,
                     capital_sol=EXCLUDED.capital_sol,
                     updated_at=now()""",
                account_id,
                decision,
                cluster if decision in {"armed", "observe_only"} else None,
                max_trade_sol if decision == "armed" else Decimal(0),
                max_daily_loss_sol if decision == "armed" else Decimal(0),
                max_open_positions if decision == "armed" else 0,
                decision == "armed",
                armed_at,
                operator if decision == "armed" else None,
                reason if decision == "armed" else None,
                capital_sol if decision == "armed" else None,
            )
            await conn.execute(
                """INSERT INTO live_arming_events
                     (account_id,action,operator,reason,cluster,capital_sol,
                      max_trade_sol,max_daily_loss_sol,max_open_positions)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)""",
                account_id,
                decision,
                operator,
                reason,
                cluster if decision in {"armed", "observe_only"} else None,
                capital_sol if decision == "armed" else None,
                max_trade_sol if decision == "armed" else Decimal(0),
                max_daily_loss_sol if decision == "armed" else Decimal(0),
                max_open_positions if decision == "armed" else 0,
            )
    return _payload(
        status=decision,
        account_id=account_id,
        account_mode=row["account_mode"],
        live_mode=decision,
        cluster=cluster if decision in {"armed", "observe_only"} else None,
        capital_sol=capital_sol if decision == "armed" else None,
        max_trade_sol=max_trade_sol if decision == "armed" else Decimal(0),
        max_daily_loss_sol=max_daily_loss_sol if decision == "armed" else Decimal(0),
        max_open_positions=max_open_positions if decision == "armed" else 0,
        armed_by=operator if decision == "armed" else None,
        armed_at=armed_at,
    )


def _payload(
    *,
    status: str,
    account_id: uuid.UUID,
    account_mode: str,
    live_mode: str,
    cluster: str | None,
    capital_sol: Decimal | None,
    max_trade_sol: Decimal | None,
    max_daily_loss_sol: Decimal | None,
    max_open_positions: int | None,
    armed_by: str | None,
    armed_at: datetime | None,
) -> dict:
    return {
        "status": status,
        "account_id": str(account_id),
        "account_mode": account_mode,
        "live_mode": live_mode,
        "cluster": cluster,
        "capital_sol": _decimal_json(capital_sol),
        "max_trade_sol": _decimal_json(max_trade_sol),
        "max_daily_loss_sol": _decimal_json(max_daily_loss_sol),
        "max_open_positions": max_open_positions,
        "armed_by": armed_by,
        "armed_at": armed_at.isoformat() if armed_at is not None else None,
        "signing_enabled": live_mode == "armed",
        "broadcast_enabled": live_mode == "armed",
    }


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
            result = await arm_account(
                pool,
                account_id,
                action=args.action,
                operator=args.operator,
                reason=args.reason,
                cluster=args.cluster,
                capital_sol=args.capital_sol,
                max_trade_sol=args.max_trade_sol,
                max_daily_loss_sol=args.max_daily_loss_sol,
                max_open_positions=args.max_open_positions,
            )
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
