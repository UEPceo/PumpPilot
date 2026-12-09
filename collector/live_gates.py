"""Fail-closed gates for Mainnet LIVE execution (audit §6 F1/F2).

Every Mainnet step (build, sign, broadcast, reconcile) must pass
``evaluate_live_gate`` immediately before it runs. The gate reads durable
state only: ``live_execution_controls`` (migration 027) for the arming state
and ``live_kill_switch`` (migration 064) for the global kill switch, plus the
deploy-time environment approval flags. There is no in-memory or default-allow
path: a missing row, a missing flag, or an engaged kill switch denies.

Dynamic limits (daily loss, open positions) are enforced by the executor
against the live journal; this gate enforces the static preconditions
(armed mode, cluster, configured limits, kill switch released, env flags).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

MAINNET_CLUSTER = "mainnet-beta"
MAINNET_GENESIS_HASH = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2"
LAMPORTS_PER_SOL = 1_000_000_000

# Stable denial codes, in evaluation order. The first failing check wins so
# the reason is deterministic and auditable.
GATE_DENIAL_CODES = (
    "live_gate_account_missing",
    "live_gate_mode_not_armed",
    "live_gate_not_armed_by_user",
    "live_gate_cluster_not_mainnet",
    "live_gate_limits_missing",
    "live_gate_amount_exceeds_max_trade",
    "live_gate_kill_switch_engaged",
    "live_gate_cluster_env_not_mainnet",
    "live_gate_signing_not_approved",
    "live_gate_broadcast_not_approved",
    "live_gate_turnkey_mainnet_account_missing",
)


class LiveGateError(RuntimeError):
    """Raised when a Mainnet gate denies execution; the code is the reason."""

    def __init__(self, code: str):
        if code not in GATE_DENIAL_CODES:
            raise ValueError("live_gate_error_code_invalid")
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class LiveGateState:
    """Durable arming + kill-switch state for one account, as read from the DB."""

    account_id: str
    mode: str
    cluster: str
    armed_by_user: bool
    armed_at: str | None
    max_trade_sol: Decimal
    max_daily_loss_sol: Decimal
    max_open_positions: int
    kill_switch_engaged: bool
    kill_switch_reason: str | None

    def max_trade_lamports(self) -> int:
        return int(self.max_trade_sol * LAMPORTS_PER_SOL)


def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() == "true"


def _env_cluster_is_mainnet() -> bool:
    return os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() == "mainnet-beta"


def evaluate_live_gate(
    state: LiveGateState | None,
    *,
    amount_lamports: int | None = None,
    require_signing: bool = False,
    require_broadcast: bool = False,
) -> dict[str, Any]:
    """Pure gate evaluation. Returns {"allowed": bool, "reason": str, "checks": {...}}.

    ``reason`` is "live_gate_allowed" when allowed, otherwise the first denial
    code. No check consults the network; callers re-evaluate immediately
    before signing and before broadcast so a kill-switch engagement mid-flight
    aborts the run.
    """
    checks: dict[str, bool] = {}
    reason = "live_gate_allowed"
    if state is None:
        checks["account_present"] = False
        return {"allowed": False, "reason": "live_gate_account_missing", "checks": checks}
    checks["account_present"] = True
    checks["mode_armed"] = state.mode == "armed"
    if not checks["mode_armed"]:
        reason = "live_gate_mode_not_armed"
    elif not state.armed_by_user or not state.armed_at:
        checks["armed_by_user"] = False
        reason = "live_gate_not_armed_by_user"
    else:
        checks["armed_by_user"] = True
    if reason == "live_gate_allowed":
        checks["cluster_mainnet"] = state.cluster == MAINNET_CLUSTER
        if not checks["cluster_mainnet"]:
            reason = "live_gate_cluster_not_mainnet"
    if reason == "live_gate_allowed":
        checks["limits_configured"] = (
            state.max_trade_sol > 0
            and state.max_daily_loss_sol > 0
            and state.max_open_positions > 0
        )
        if not checks["limits_configured"]:
            reason = "live_gate_limits_missing"
    if reason == "live_gate_allowed" and amount_lamports is not None:
        if isinstance(amount_lamports, bool) or not isinstance(amount_lamports, int) or amount_lamports <= 0:
            checks["amount_within_max_trade"] = False
            reason = "live_gate_amount_exceeds_max_trade"
        else:
            checks["amount_within_max_trade"] = amount_lamports <= state.max_trade_lamports()
            if not checks["amount_within_max_trade"]:
                reason = "live_gate_amount_exceeds_max_trade"
    if reason == "live_gate_allowed":
        checks["kill_switch_released"] = not state.kill_switch_engaged
        if state.kill_switch_engaged:
            reason = "live_gate_kill_switch_engaged"
    if reason == "live_gate_allowed" and (require_signing or require_broadcast):
        checks["cluster_env_mainnet"] = _env_cluster_is_mainnet()
        if not checks["cluster_env_mainnet"]:
            reason = "live_gate_cluster_env_not_mainnet"
    if reason == "live_gate_allowed" and require_signing:
        checks["signing_approved"] = _env_flag("PUMPPILOT_LIVE_SIGNING_APPROVED")
        if not checks["signing_approved"]:
            reason = "live_gate_signing_not_approved"
    if reason == "live_gate_allowed" and require_broadcast:
        checks["broadcast_approved"] = _env_flag("PUMPPILOT_LIVE_BROADCAST_APPROVED")
        if not checks["broadcast_approved"]:
            reason = "live_gate_broadcast_not_approved"
    if reason == "live_gate_allowed" and require_signing:
        checks["turnkey_mainnet_account_configured"] = bool(
            os.getenv("TURNKEY_MAINNET_ACCOUNT_ID", "").strip()
        )
        if not checks["turnkey_mainnet_account_configured"]:
            reason = "live_gate_turnkey_mainnet_account_missing"
    return {"allowed": reason == "live_gate_allowed", "reason": reason, "checks": checks}


def _decimal(value: Any, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise LiveGateError("live_gate_limits_missing") from None
    if not result.is_finite():
        raise LiveGateError("live_gate_limits_missing") from None
    return result


async def load_live_gate_state(conn, account_id: str) -> LiveGateState | None:
    """Read arming state + kill switch from the DB. Returns None without a control row."""
    if not isinstance(account_id, str) or not account_id.strip():
        raise ValueError("live_gate_account_id_invalid")
    row = await conn.fetchrow(
        """SELECT account_id,mode,cluster,armed_by_user,armed_at,
                  max_trade_sol,max_daily_loss_sol,max_open_positions
           FROM live_execution_controls WHERE account_id=$1""",
        account_id,
    )
    if row is None:
        return None
    kill = await conn.fetchrow(
        "SELECT engaged,reason FROM live_kill_switch WHERE switch_id=1"
    )
    # The migration seeds the row engaged; if it is absent, fail closed.
    kill_engaged = True if kill is None else bool(kill["engaged"])
    kill_reason = None if kill is None else kill["reason"]
    armed_at = row["armed_at"]
    return LiveGateState(
        account_id=str(row["account_id"]),
        mode=str(row["mode"]),
        cluster=str(row["cluster"]),
        armed_by_user=bool(row["armed_by_user"]),
        armed_at=armed_at.isoformat() if armed_at is not None and hasattr(armed_at, "isoformat") else armed_at,
        max_trade_sol=_decimal(row["max_trade_sol"], "max_trade_sol"),
        max_daily_loss_sol=_decimal(row["max_daily_loss_sol"], "max_daily_loss_sol"),
        max_open_positions=int(row["max_open_positions"]),
        kill_switch_engaged=kill_engaged,
        kill_switch_reason=kill_reason,
    )


async def append_live_audit(
    conn, *, actor: str, action: str, reason: str,
    account_id: str | None = None, details: dict[str, Any] | None = None,
) -> None:
    """Append one row to the append-only audit trail (same transaction as the mutation)."""
    import json

    allowed_actions = {
        "limits_set", "armed", "disarmed",
        "kill_switch_engaged", "kill_switch_released",
        "execution_allowed", "execution_denied",
    }
    if action not in allowed_actions:
        raise ValueError("live_audit_action_invalid")
    if not isinstance(actor, str) or not 1 <= len(actor) <= 128:
        raise ValueError("live_audit_actor_invalid")
    if not isinstance(reason, str) or not 1 <= len(reason) <= 280:
        raise ValueError("live_audit_reason_invalid")
    if details is not None and (not isinstance(details, dict)):
        raise ValueError("live_audit_details_invalid")
    await conn.execute(
        """INSERT INTO live_execution_audit(account_id,actor,action,reason,details)
           VALUES($1,$2,$3,$4,$5::jsonb)""",
        account_id, actor, action, reason,
        json.dumps(details or {}, separators=(",", ":"), ensure_ascii=False),
    )


async def require_live_gate(
    conn, account_id: str, *, amount_lamports: int | None = None,
    require_signing: bool = False, require_broadcast: bool = False,
) -> LiveGateState:
    """Load state, evaluate, and raise LiveGateError unless allowed.

    This function does not write audit rows: the caller audits the decision
    at its own decision point (the executor records execution_allowed /
    execution_denied with the execution id), so a denial is never lost to a
    rolled-back transaction.
    """
    state = await load_live_gate_state(conn, account_id)
    result = evaluate_live_gate(
        state, amount_lamports=amount_lamports,
        require_signing=require_signing, require_broadcast=require_broadcast,
    )
    if not result["allowed"]:
        raise LiveGateError(result["reason"])
    return state
