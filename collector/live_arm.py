"""Audited arming path for Mainnet LIVE execution (audit §6 F2).

This CLI is the only supported way to arm, disarm, or move the kill switch.
It never signs, builds, or broadcasts a transaction, and it never arms on
its own: every mutation requires an explicit operator name and reason, and
writes an append-only row to ``live_execution_audit`` in the same transaction
as the state change.

Order of operations to enable LIVE for an account:
  1. ``set-limits`` (max trade / max daily loss / max open positions, all > 0)
  2. ``release-kill`` (global kill switch; engaged by default since migration 064)
  3. ``arm`` (fails while the kill switch is engaged or limits are unset)
Arming alone does not enable signing or broadcast: the deploy-time flags
``PUMPPILOT_LIVE_SIGNING_APPROVED`` / ``PUMPPILOT_LIVE_BROADCAST_APPROVED``
and ``PUMPPILOT_EXECUTION_CLUSTER=mainnet-beta`` are checked by the gate at
execution time. ``engage-kill`` is the immediate full stop: it engages the
kill switch and disarms every armed account in the same transaction.

Usage: python -m collector.live_arm <command> [--account-id ...] --operator NAME --reason TEXT
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from decimal import Decimal, InvalidOperation
from typing import Any

import asyncpg

from .live_gates import (
    MAINNET_CLUSTER,
    LiveGateState,
    append_live_audit,
    evaluate_live_gate,
    load_live_gate_state,
)


class LiveArmError(RuntimeError):
    pass


def _require_text(value: str | None, field: str, *, max_length: int) -> str:
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= max_length:
        raise LiveArmError(f"live_arm_{field}_invalid")
    return value.strip()


def _positive_decimal(value: str, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveArmError(f"live_arm_{field}_invalid") from None
    if not result.is_finite() or result <= 0:
        raise LiveArmError(f"live_arm_{field}_invalid")
    return result


def _positive_int(value: str, field: str) -> int:
    try:
        result = int(str(value), 10)
    except (ValueError, TypeError):
        raise LiveArmError(f"live_arm_{field}_invalid") from None
    if result <= 0 or str(value).strip() != str(result):
        raise LiveArmError(f"live_arm_{field}_invalid")
    return result


async def _kill_switch_row(conn, *, for_update: bool = False) -> dict[str, Any]:
    suffix = " FOR UPDATE" if for_update else ""
    row = await conn.fetchrow(
        f"SELECT engaged,reason,engaged_by,engaged_at,released_by,released_at"
        f" FROM live_kill_switch WHERE switch_id=1{suffix}"
    )
    if row is None:
        raise LiveArmError("live_arm_kill_switch_row_missing")
    return dict(row)


async def _status(conn, account_id: str | None) -> dict[str, Any]:
    kill = await _kill_switch_row(conn)
    result: dict[str, Any] = {
        "kill_switch_engaged": bool(kill["engaged"]),
        "kill_switch_reason": kill["reason"],
        "kill_switch_engaged_by": kill["engaged_by"],
        "kill_switch_engaged_at": kill["engaged_at"].isoformat() if kill["engaged_at"] else None,
        "kill_switch_released_by": kill["released_by"],
        "kill_switch_released_at": kill["released_at"].isoformat() if kill["released_at"] else None,
    }
    if account_id:
        state = await load_live_gate_state(conn, account_id)
        if state is None:
            raise LiveArmError("live_arm_account_missing")
        gate = evaluate_live_gate(state)
        result["account"] = {
            "account_id": state.account_id,
            "mode": state.mode,
            "cluster": state.cluster,
            "armed_by_user": state.armed_by_user,
            "armed_at": state.armed_at,
            "max_trade_sol": str(state.max_trade_sol),
            "max_daily_loss_sol": str(state.max_daily_loss_sol),
            "max_open_positions": state.max_open_positions,
            "gate_allowed": gate["allowed"],
            "gate_reason": gate["reason"],
        }
    return result


async def _set_limits(conn, *, account_id: str, operator: str, reason: str,
                      max_trade_sol: Decimal, max_daily_loss_sol: Decimal,
                      max_open_positions: int) -> dict[str, Any]:
    async with conn.transaction():
        updated = await conn.execute(
            """UPDATE live_execution_controls
               SET max_trade_sol=$2, max_daily_loss_sol=$3, max_open_positions=$4,
                   updated_at=now()
               WHERE account_id=$1""",
            account_id, max_trade_sol, max_daily_loss_sol, max_open_positions,
        )
        if updated != "UPDATE 1":
            raise LiveArmError("live_arm_account_missing")
        await append_live_audit(
            conn, actor=operator, action="limits_set", reason=reason,
            account_id=account_id,
            details={
                "max_trade_sol": str(max_trade_sol),
                "max_daily_loss_sol": str(max_daily_loss_sol),
                "max_open_positions": max_open_positions,
            },
        )
    return {"status": "limits_set", "account_id": account_id}


async def _arm(conn, *, account_id: str, operator: str, reason: str) -> dict[str, Any]:
    async with conn.transaction():
        kill = await _kill_switch_row(conn, for_update=True)
        if kill["engaged"]:
            raise LiveArmError("live_arm_kill_switch_engaged")
        state = await load_live_gate_state(conn, account_id)
        if state is None:
            raise LiveArmError("live_arm_account_missing")
        if state.cluster != MAINNET_CLUSTER:
            raise LiveArmError("live_arm_cluster_not_mainnet")
        if not (state.max_trade_sol > 0 and state.max_daily_loss_sol > 0
                and state.max_open_positions > 0):
            raise LiveArmError("live_arm_limits_missing")
        updated = await conn.execute(
            """UPDATE live_execution_controls
               SET mode='armed', armed_by_user=TRUE, armed_at=now(), updated_at=now()
               WHERE account_id=$1""",
            account_id,
        )
        if updated != "UPDATE 1":
            raise LiveArmError("live_arm_account_missing")
        await append_live_audit(
            conn, actor=operator, action="armed", reason=reason, account_id=account_id,
            details={"cluster": MAINNET_CLUSTER},
        )
    return {"status": "armed", "account_id": account_id}


async def _disarm(conn, *, account_id: str, operator: str, reason: str) -> dict[str, Any]:
    async with conn.transaction():
        updated = await conn.execute(
            """UPDATE live_execution_controls
               SET mode='disabled', armed_by_user=FALSE, armed_at=NULL, updated_at=now()
               WHERE account_id=$1""",
            account_id,
        )
        if updated != "UPDATE 1":
            raise LiveArmError("live_arm_account_missing")
        await append_live_audit(
            conn, actor=operator, action="disarmed", reason=reason, account_id=account_id,
            details={},
        )
    return {"status": "disarmed", "account_id": account_id}


async def _engage_kill(conn, *, operator: str, reason: str) -> dict[str, Any]:
    async with conn.transaction():
        await conn.execute(
            """UPDATE live_kill_switch
               SET engaged=TRUE, reason=$1, engaged_by=$2, engaged_at=now(),
                   released_by=NULL, released_at=NULL, updated_at=now()
               WHERE switch_id=1""",
            reason, operator,
        )
        disarmed = await conn.fetch(
            """UPDATE live_execution_controls
               SET mode='disabled', armed_by_user=FALSE, armed_at=NULL, updated_at=now()
               WHERE mode='armed' RETURNING account_id"""
        )
        await append_live_audit(
            conn, actor=operator, action="kill_switch_engaged", reason=reason,
            details={"disarmed_accounts": len(disarmed)},
        )
        for row in disarmed:
            await append_live_audit(
                conn, actor=operator, action="disarmed", reason=reason,
                account_id=str(row["account_id"]),
                details={"cause": "kill_switch_engaged"},
            )
    return {"status": "kill_switch_engaged", "disarmed_accounts": len(disarmed)}


async def _release_kill(conn, *, operator: str, reason: str) -> dict[str, Any]:
    async with conn.transaction():
        kill = await _kill_switch_row(conn, for_update=True)
        if not kill["engaged"]:
            raise LiveArmError("live_arm_kill_switch_already_released")
        await conn.execute(
            """UPDATE live_kill_switch
               SET engaged=FALSE, released_by=$1, released_at=now(), updated_at=now()
               WHERE switch_id=1""",
            operator,
        )
        await append_live_audit(
            conn, actor=operator, action="kill_switch_released", reason=reason,
            details={"previous_reason": kill["reason"]},
        )
    return {"status": "kill_switch_released"}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="live_arm", description="Audited arming path for Mainnet LIVE execution.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    status = sub.add_parser("status", help="Show kill-switch and account arming state.")
    status.add_argument("--account-id", default=None)
    limits = sub.add_parser("set-limits", help="Set per-account LIVE risk limits.")
    limits.add_argument("--account-id", required=True)
    limits.add_argument("--operator", required=True)
    limits.add_argument("--reason", required=True)
    limits.add_argument("--max-trade-sol", required=True)
    limits.add_argument("--max-daily-loss-sol", required=True)
    limits.add_argument("--max-open-positions", required=True)
    arm = sub.add_parser("arm", help="Arm one account for LIVE (kill switch must be released).")
    arm.add_argument("--account-id", required=True)
    arm.add_argument("--operator", required=True)
    arm.add_argument("--reason", required=True)
    disarm = sub.add_parser("disarm", help="Disarm one account (LIVE disabled).")
    disarm.add_argument("--account-id", required=True)
    disarm.add_argument("--operator", required=True)
    disarm.add_argument("--reason", required=True)
    engage = sub.add_parser("engage-kill", help="Engage the global kill switch and disarm all accounts.")
    engage.add_argument("--operator", required=True)
    engage.add_argument("--reason", required=True)
    release = sub.add_parser("release-kill", help="Release the global kill switch (does not re-arm).")
    release.add_argument("--operator", required=True)
    release.add_argument("--reason", required=True)
    return parser


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    database_url = os.environ.get("DATABASE_URL", "").strip()
    if not database_url:
        raise LiveArmError("live_arm_database_url_missing")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            if args.command == "status":
                account_id = _require_text(args.account_id, "account_id", max_length=64) if args.account_id else None
                return await _status(conn, account_id)
            operator = _require_text(args.operator, "operator", max_length=128)
            reason = _require_text(args.reason, "reason", max_length=280)
            if args.command in {"engage-kill", "release-kill"}:
                if args.command == "engage-kill":
                    return await _engage_kill(conn, operator=operator, reason=reason)
                return await _release_kill(conn, operator=operator, reason=reason)
            account_id = _require_text(args.account_id, "account_id", max_length=64)
            if args.command == "set-limits":
                return await _set_limits(
                    conn, account_id=account_id, operator=operator, reason=reason,
                    max_trade_sol=_positive_decimal(args.max_trade_sol, "max_trade_sol"),
                    max_daily_loss_sol=_positive_decimal(args.max_daily_loss_sol, "max_daily_loss_sol"),
                    max_open_positions=_positive_int(args.max_open_positions, "max_open_positions"),
                )
            if args.command == "arm":
                return await _arm(conn, account_id=account_id, operator=operator, reason=reason)
            if args.command == "disarm":
                return await _disarm(conn, account_id=account_id, operator=operator, reason=reason)
            raise LiveArmError("live_arm_command_invalid")
    finally:
        await pool.close()


async def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        result = await _run(args)
    except LiveArmError as exc:
        print(json.dumps({"status": "blocked", "reason": str(exc)}, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
