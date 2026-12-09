"""Global LIVE kill switch (audit 2026-12-09 §6 F1).

A single durable latch that halts LIVE entries immediately, even mid-cycle.
Engaging it, in one transaction:

- latches ``live_kill_switch`` engaged with operator + reason,
- appends an ``engaged`` event to ``live_kill_switch_events``,
- disarms every ``live_execution_controls`` row (mode ``disabled``),
- freezes every paper account through the existing
  :func:`collector.paper_ledger.freeze_paper_account` machinery, so the Rust
  paper daemon — which re-reads account freeze state every cycle — stops
  evaluating entries on its next read. A ``risk_limit`` cause is preserved,
  never relabelled, exactly as the underlying freeze does.

Releasing the switch requires an explicit operator, a reason and
``confirm=True``. Release clears only the latch itself: it does NOT unfreeze
paper accounts (each needs its own audited unpause / risk review) and does
NOT re-arm live controls (arming is a separate, not yet implemented audited
path). Resuming trading therefore always needs two explicit operator steps,
never one silent toggle.

Engage never refuses: a kill switch that can fail to engage is not one.
Release is idempotent, engage is idempotent; repeat calls report
``already_engaged`` / ``already_released`` without writing a second event.

Nothing here signs, broadcasts, moves funds or arms LIVE. The gate
:func:`assert_live_entries_allowed` is the check any future LIVE entry path
must call before signing or broadcasting; while the switch is engaged it
fails closed.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from .paper_ledger import freeze_paper_account_on_connection

logger = logging.getLogger(__name__)

SWITCH_ID = 1
# Marker recorded as the per-account supervisor_freeze reason when the kill
# switch freezes paper accounts. The operator's own reason lives on the
# kill-switch row and its audit event, not in the 160-char freeze reason.
KILL_SWITCH_FREEZE_REASON = "kill_switch_engaged"


class KillSwitchUnavailableError(Exception):
    """The kill-switch row is missing: migration 064 was not applied."""


class KillSwitchEngagedError(Exception):
    """LIVE entries are blocked while the kill switch is engaged."""


def validate_kill_switch_operator(operator_id: str) -> str:
    """Return the operator id or refuse it. Operators are audit identity."""
    if (
        not isinstance(operator_id, str)
        or not 1 <= len(operator_id) <= 64
        or any(ch in operator_id for ch in "\n\r")
    ):
        raise ValueError("kill_switch_operator_required")
    return operator_id


def validate_kill_switch_reason(reason: str) -> str:
    """Return the reason or refuse it. Same 8..160 bound as unpause/review."""
    if (
        not isinstance(reason, str)
        or any(ch in reason for ch in "\n\r")
        or not 8 <= len(reason) <= 160
    ):
        raise ValueError("kill_switch_reason_required")
    return reason


def decide_engage(*, engaged: bool, operator_id: str, reason: str) -> str:
    """Return ``engage`` or ``already_engaged``. Engage never refuses."""
    validate_kill_switch_operator(operator_id)
    validate_kill_switch_reason(reason)
    return "already_engaged" if engaged else "engage"


def decide_release(
    *, engaged: bool, operator_id: str, reason: str, confirm: bool,
) -> str:
    """Return ``release`` or ``already_released``.

    Re-arm is explicit: releasing an engaged switch without ``confirm=True``
    fails. An already-released switch reports idempotently without needing
    a second confirmation, because there is nothing to re-arm.
    """
    validate_kill_switch_operator(operator_id)
    validate_kill_switch_reason(reason)
    if not engaged:
        return "already_released"
    if confirm is not True:
        raise ValueError("kill_switch_release_requires_explicit_confirmation")
    return "release"


def _status_dict(row: dict[str, Any], status: str) -> dict[str, Any]:
    def _iso(value: datetime | None) -> str | None:
        return value.isoformat() if isinstance(value, datetime) else None

    return {
        "status": status,
        "engaged": bool(row["engaged"]),
        "engaged_at": _iso(row["engaged_at"]),
        "engaged_by": row["engaged_by"],
        "reason": row["reason"],
        "released_at": _iso(row["released_at"]),
        "released_by": row["released_by"],
        "release_reason": row["release_reason"],
        "updated_at": _iso(row["updated_at"]),
    }


async def _lock_switch_row(conn) -> dict[str, Any]:
    row = await conn.fetchrow(
        """SELECT engaged,engaged_at,engaged_by,reason,
                  released_at,released_by,release_reason,updated_at
           FROM live_kill_switch WHERE switch_id=$1 FOR UPDATE""",
        SWITCH_ID,
    )
    if row is None:
        raise KillSwitchUnavailableError("live_kill_switch_row_missing")
    return dict(row)


async def get_kill_switch_status(pool) -> dict[str, Any]:
    """Return the current latch state. Fails closed if the row is missing."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT engaged,engaged_at,engaged_by,reason,
                      released_at,released_by,release_reason,updated_at
               FROM live_kill_switch WHERE switch_id=$1""",
            SWITCH_ID,
        )
    if row is None:
        raise KillSwitchUnavailableError("live_kill_switch_row_missing")
    return _status_dict(dict(row), "engaged" if row["engaged"] else "released")


async def is_kill_switch_engaged(conn) -> bool:
    """Read the latch on the caller's connection (no pool acquire)."""
    row = await conn.fetchrow(
        "SELECT engaged FROM live_kill_switch WHERE switch_id=$1", SWITCH_ID,
    )
    if row is None:
        raise KillSwitchUnavailableError("live_kill_switch_row_missing")
    return bool(row["engaged"])


async def assert_live_entries_allowed(conn) -> None:
    """Fail closed while the kill switch is engaged.

    Any future LIVE entry path must call this inside its own transaction,
    immediately before signing or broadcasting, and refuse to proceed on
    :class:`KillSwitchEngagedError`. A missing row is also a refusal: an
    unknown kill-switch state is not a clear state.
    """
    if await is_kill_switch_engaged(conn):
        row = await conn.fetchrow(
            """SELECT engaged_at,engaged_by,reason
               FROM live_kill_switch WHERE switch_id=$1""",
            SWITCH_ID,
        )
        detail = dict(row) if row is not None else {}
        raise KillSwitchEngagedError(
            "live_kill_switch_engaged"
            + (f" since {detail.get('engaged_at')}" if detail.get("engaged_at") else "")
            + (f" by {detail.get('engaged_by')}" if detail.get("engaged_by") else "")
            + (f": {detail.get('reason')}" if detail.get("reason") else "")
        )


async def engage_kill_switch(pool, *, operator_id: str, reason: str) -> dict[str, Any]:
    """Engage the kill switch: disarm LIVE controls, freeze all paper accounts.

    One transaction, so the latch, the disarm and the freeze commit together
    or not at all. Idempotent: a second engage reports ``already_engaged``
    and writes nothing. Logs at CRITICAL: an engaged kill switch must be
    impossible to miss in the server log.
    """
    decision = decide_engage(engaged=False, operator_id=operator_id, reason=reason)
    del decision
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await _lock_switch_row(conn)
            decision = decide_engage(
                engaged=bool(row["engaged"]), operator_id=operator_id, reason=reason,
            )
            if decision == "already_engaged":
                logger.warning(
                    "LIVE kill switch engage ignored: already engaged since %s by %s",
                    row["engaged_at"], row["engaged_by"],
                )
                return {**_status_dict(row, "already_engaged")}
            now = datetime.now(timezone.utc)
            await conn.execute(
                """UPDATE live_kill_switch
                   SET engaged=TRUE,engaged_at=$2,engaged_by=$3,reason=$4,
                       released_at=NULL,released_by=NULL,release_reason=NULL,
                       updated_at=$2
                   WHERE switch_id=$1""",
                SWITCH_ID, now, operator_id, reason,
            )
            await conn.execute(
                """INSERT INTO live_kill_switch_events(event_type,operator_id,reason)
                   VALUES('engaged',$1,$2)""",
                operator_id, reason,
            )
            disarmed = await conn.execute(
                """UPDATE live_execution_controls
                   SET mode='disabled',armed_by_user=FALSE,armed_at=NULL,
                       updated_at=now()
                   WHERE mode <> 'disabled'""",
            )
            account_rows = await conn.fetch(
                "SELECT account_id FROM paper_accounts ORDER BY account_id",
            )
            frozen = 0
            for account_row in account_rows:
                await freeze_paper_account_on_connection(
                    conn, account_row["account_id"], KILL_SWITCH_FREEZE_REASON,
                )
                frozen += 1
            logger.critical(
                "LIVE KILL SWITCH ENGAGED operator=%s reason=%s "
                "live_controls_disarmed=%s paper_accounts_frozen=%d",
                operator_id, reason, disarmed.split()[-1], frozen,
            )
            row = await conn.fetchrow(
                """SELECT engaged,engaged_at,engaged_by,reason,
                          released_at,released_by,release_reason,updated_at
                   FROM live_kill_switch WHERE switch_id=$1""",
                SWITCH_ID,
            )
            result = _status_dict(dict(row), "engaged")
            result["live_controls_disarmed"] = int(disarmed.split()[-1])
            result["paper_accounts_frozen"] = frozen
            return result


async def release_kill_switch(
    pool, *, operator_id: str, reason: str, confirm: bool,
) -> dict[str, Any]:
    """Release the kill switch. Explicit re-arm only; resumes nothing by itself.

    Paper accounts stay frozen (operator unpause / risk review per account)
    and live controls stay ``disabled`` (separate audited arming path).
    Idempotent: a second release reports ``already_released`` and writes
    nothing. Logs at CRITICAL: a released kill switch must be as visible
    as an engaged one.
    """
    decision = decide_release(
        engaged=False, operator_id=operator_id, reason=reason, confirm=confirm,
    )
    del decision
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await _lock_switch_row(conn)
            decision = decide_release(
                engaged=bool(row["engaged"]),
                operator_id=operator_id, reason=reason, confirm=confirm,
            )
            if decision == "already_released":
                logger.warning("LIVE kill switch release ignored: already released")
                return {**_status_dict(row, "already_released")}
            now = datetime.now(timezone.utc)
            await conn.execute(
                """UPDATE live_kill_switch
                   SET engaged=FALSE,engaged_at=NULL,engaged_by=NULL,reason=NULL,
                       released_at=$2,released_by=$3,release_reason=$4,updated_at=$2
                   WHERE switch_id=$1""",
                SWITCH_ID, now, operator_id, reason,
            )
            await conn.execute(
                """INSERT INTO live_kill_switch_events(event_type,operator_id,reason)
                   VALUES('released',$1,$2)""",
                operator_id, reason,
            )
            logger.critical(
                "LIVE KILL SWITCH RELEASED operator=%s reason=%s "
                "paper_accounts_remain_frozen=true live_controls_remain_disabled=true",
                operator_id, reason,
            )
            row = await conn.fetchrow(
                """SELECT engaged,engaged_at,engaged_by,reason,
                          released_at,released_by,release_reason,updated_at
                   FROM live_kill_switch WHERE switch_id=$1""",
                SWITCH_ID,
            )
            return _status_dict(dict(row), "released")
