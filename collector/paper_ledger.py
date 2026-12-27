"""Transactional PostgreSQL persistence for the paper execution ledger.

Internal runtime adapter only. It never accepts or creates wallet signatures.
All numeric execution measurements are supplied by the trusted Rust paper engine.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from .trade_scoring import score_closed_trade


class PaperLedgerError(Exception):
    """Base class for fail-closed paper ledger errors."""


class IdempotencyConflict(PaperLedgerError):
    """An idempotency key was reused with a different request."""


class PaperAccountUnavailable(PaperLedgerError):
    """The paper account is paused, frozen, missing or mode-incompatible."""


def _canonical(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _fingerprint(account_id: UUID, payload: dict[str, Any]) -> str:
    canonical = _canonical({"account_id": str(account_id), "request": payload})
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"{field}_invalid")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field}_invalid") from None
    if not number.is_finite():
        raise ValueError(f"{field}_not_finite")
    return number


def _number(
    value: Any, field: str, *, allow_zero: bool = False, allow_negative: bool = False
) -> str:
    number = _decimal(value, field)
    if (number < 0 and not allow_negative) or (number == 0 and not allow_zero):
        raise ValueError(f"{field}_out_of_range")
    return str(value)


def _matches(actual: Decimal, expected: Decimal) -> bool:
    return abs(actual - expected) <= Decimal("0.000000000001")


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


# PAPER calibration mode (D1): the singleton row is the authoritative gate.
# The daemon only pre-checks the mode from the calibration payload; this
# module enforces it in the same transaction as the entry insert, so a race
# between the daemon's view and the ledger state fails closed here.
_CALIBRATION_MODE_COLUMNS = (
    "enabled,enabled_at,enabled_by,enable_reason,expires_at,max_trades,"
    "trades_opened,max_notional_sol,notional_opened_sol,max_loss_sol,"
    "realized_loss_sol,disabled_at,disabled_reason"
)


async def _calibration_mode_row(conn):
    """Fetch the singleton calibration-mode row, locked for the transaction."""
    return await conn.fetchrow(
        f"SELECT {_CALIBRATION_MODE_COLUMNS} FROM paper_calibration_mode WHERE id=1 FOR UPDATE",
    )


def calibration_mode_rejection(row, *, now: datetime, committed_cost=None) -> str | None:
    """Fail-closed entry verdict for the calibration mode row.

    Returns None when an entry may proceed, otherwise the error code the
    ledger raises. A missing or disabled row, an expired window, and every
    exhausted budget all reject; the notional cap is checked against this
    trade too, so a trade that would cross it is rejected, not partially
    counted.
    """
    if row is None or not row["enabled"]:
        return "calibration_mode_disabled"
    if row["expires_at"] is None or now >= row["expires_at"]:
        return "calibration_mode_disabled"
    if int(row["trades_opened"]) >= int(row["max_trades"]):
        return "calibration_budget_exhausted"
    if committed_cost is not None and _decimal(
        row["notional_opened_sol"], "notional_opened_sol"
    ) + committed_cost > _decimal(row["max_notional_sol"], "max_notional_sol"):
        return "calibration_budget_exhausted"
    if _decimal(row["realized_loss_sol"], "realized_loss_sol") >= _decimal(
        row["max_loss_sol"], "max_loss_sol"
    ):
        return "calibration_budget_exhausted"
    return None


def calibration_mode_is_active(row, *, now: datetime) -> bool:
    """Effective enablement: enabled, unexpired, and within every budget."""
    return calibration_mode_rejection(row, now=now) is None


async def _calibration_mode_disable(conn, *, reason: str) -> None:
    """Latch the mode off with a reason. Re-enabling is a new operator decision."""
    await conn.execute(
        """UPDATE paper_calibration_mode
           SET enabled=FALSE, disabled_at=now(), disabled_reason=$1, updated_at=now()
           WHERE id=1""",
        reason,
    )


# PAPER cohort bootstrap (P1-P3, proposal 2026-12-27): a bounded lane
# inside calibration mode for entries whose only blocking reasons are
# the two unproven-edge annotations. The singleton row ships DISABLED
# (migration 159); activation is phase P4, a separate operator decision
# this module never takes. The lane inherits the calibration window and
# caps from paper_calibration_mode (enforced by the calibration gate in
# the same transaction); its own row carries the fixed size, the kill
# thresholds and the bootstrap-only counters for the three accounting
# views. Notional here is GROSS, accumulated at entry and never
# recycled by closes, exactly like the calibration accumulator.
_BOOTSTRAP_MODE_COLUMNS = (
    "enabled,enabled_at,enabled_by,enable_reason,size_sol,"
    "kill_max_realized_loss_sol,max_consecutive_losses,trades_opened,"
    "notional_opened_sol,realized_loss_sol,consecutive_losses,"
    "disabled_at,disabled_reason"
)

BOOTSTRAP_EDGE_EXCEPTION = "bootstrap_no_cohort"
BOOTSTRAP_KILL_REALIZED_LOSS = "bootstrap_kill:realized_loss_limit"
BOOTSTRAP_KILL_CONSECUTIVE_LOSSES = "bootstrap_kill:consecutive_losses"


async def _bootstrap_mode_row(conn):
    """Fetch the singleton bootstrap-mode row, locked for the transaction."""
    return await conn.fetchrow(
        f"SELECT {_BOOTSTRAP_MODE_COLUMNS} FROM paper_bootstrap_mode WHERE id=1 FOR UPDATE",
    )


def bootstrap_mode_rejection(row, *, committed_cost=None) -> str | None:
    """Fail-closed entry verdict for the bootstrap mode row.

    Returns None when a bootstrap entry may proceed, otherwise the
    error code the ledger raises. A missing or disabled row rejects:
    the lane is off until an operator enables it (phase P4). Kill
    thresholds already reached also reject even if the latch has not
    run yet, so a counter that crossed its threshold can never admit
    one more trade. The calibration window and budgets are NOT
    re-checked here: a bootstrap entry is a calibration entry, and the
    calibration gate in the same transaction owns them.
    """
    if row is None or not row["enabled"]:
        return "bootstrap_mode_disabled"
    if _decimal(row["realized_loss_sol"], "bootstrap_realized_loss_sol") >= _decimal(
        row["kill_max_realized_loss_sol"], "bootstrap_kill_max_realized_loss_sol"
    ):
        return "bootstrap_kill_criterion_reached"
    if int(row["consecutive_losses"]) >= int(row["max_consecutive_losses"]):
        return "bootstrap_kill_criterion_reached"
    return None


async def _bootstrap_mode_disable(conn, *, reason: str) -> None:
    """Latch the lane off with a reason. Re-enabling is a new operator decision."""
    await conn.execute(
        """UPDATE paper_bootstrap_mode
           SET enabled=FALSE, disabled_at=now(), disabled_reason=$1, updated_at=now()
           WHERE id=1""",
        reason,
    )


async def latch_bootstrap_mode_off(pool, *, reason: str) -> bool:
    """Latch the bootstrap lane off from outside the ledger transaction.

    Used for the kill criteria that are detective rather than
    transactional (evidence-integrity failure, a bootstrap trade found
    on review to have missed a gate) and for graduation (the learner
    produced its first non-None edge, so the lane has no purpose).
    Returns True when this call actually latched an enabled lane.
    """
    if not isinstance(reason, str) or not 1 <= len(reason) <= 280:
        raise ValueError("invalid_bootstrap_disable_reason")
    async with pool.acquire() as conn:
        result = await conn.execute(
            """UPDATE paper_bootstrap_mode
               SET enabled=FALSE, disabled_at=now(), disabled_reason=$1, updated_at=now()
               WHERE id=1 AND enabled=TRUE""",
            reason,
        )
    return result.endswith(" 1")


async def create_paper_account(pool, account_mode: str, label: str = "PumpPilot paper account") -> UUID:
    if account_mode not in {"research", "validated"}:
        raise ValueError("invalid_account_mode")
    if not isinstance(label, str) or not 1 <= len(label) <= 120:
        raise ValueError("invalid_account_label")
    async with pool.acquire() as conn:
        return await conn.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES($1,$2) RETURNING account_id""",
            account_mode, label,
        )


async def _existing_request(conn, key: str, fingerprint: str):
    row = await conn.fetchrow(
        """SELECT request_fingerprint,status,position_id
           FROM paper_order_requests WHERE idempotency_key=$1 FOR UPDATE""",
        key,
    )
    if row is None:
        return None
    if row["request_fingerprint"] != fingerprint:
        raise IdempotencyConflict("idempotency_key_conflict")
    fills = await conn.fetch(
        """SELECT fill_index,position_id,side,filled_size_sol,token_quantity,
                  effective_price,fee_sol,slippage_fraction,realized_net_pnl_sol,exit_reason,exit_context,occurred_at
           FROM paper_fills WHERE idempotency_key=$1 ORDER BY fill_index""",
        key,
    )
    trade_score = None
    if row["position_id"] and row["status"] == "filled":
        score_row = await conn.fetchrow(
            """SELECT profit_score,grade,net_return_fraction,scoring_version
               FROM paper_trade_scores WHERE position_id=$1""",
            row["position_id"],
        )
        trade_score = dict(score_row) if score_row else None
    return {
        "replayed": True,
        "status": row["status"],
        "position_id": row["position_id"],
        "fills": [dict(fill) for fill in fills],
        "trade_score": trade_score,
    }


async def record_entry(
    pool,
    *,
    account_id: UUID,
    decision: dict[str, Any],
    evidence: dict[str, Any],
    request: dict[str, Any],
    fill: dict[str, Any],
    position: dict[str, Any],
    engine_version: str,
    observed_at: datetime | None = None,
) -> dict[str, Any]:
    """Atomically persist decision, open position, idempotency request and entry fill."""
    key = request.get("idempotency_key")
    if not isinstance(key, str) or not 1 <= len(key) <= 128:
        raise ValueError("invalid_idempotency_key")
    action = decision.get("action")
    research = decision.get("research_mode")
    if action not in {"EnterPaper", "EnterPaperResearch"} or research != (action == "EnterPaperResearch"):
        raise ValueError("decision_not_authorized_for_paper_entry")
    calibration_mode = decision.get("calibration_mode", False)
    if not isinstance(calibration_mode, bool):
        raise ValueError("invalid_calibration_mode")
    if calibration_mode and not research:
        # Calibration entries are research-only by construction; the ledger
        # CHECKs on paper_decisions/paper_positions enforce the same rule.
        raise ValueError("calibration_mode_research_account_only")
    # Cohort bootstrap labels (P1): the cohort source and the edge
    # exception are inseparable, and a bootstrap entry is a calibration
    # research entry by construction (the schema CHECKs enforce the
    # same). Older engines omit both fields and stay 'normal'.
    cohort_source = decision.get("cohort_source", "normal")
    edge_exception = decision.get("edge_exception")
    if cohort_source not in {"normal", "bootstrap"}:
        raise ValueError("invalid_cohort_source")
    if edge_exception not in {None, BOOTSTRAP_EDGE_EXCEPTION}:
        raise ValueError("invalid_edge_exception")
    bootstrap = cohort_source == "bootstrap"
    if bootstrap != (edge_exception is not None):
        raise ValueError("bootstrap_labels_unpaired")
    if bootstrap and not calibration_mode:
        raise ValueError("bootstrap_requires_calibration_mode")
    if not isinstance(evidence, dict) or not isinstance(position, dict) or not isinstance(fill, dict):
        raise ValueError("invalid_paper_payload")
    # Every persisted position must carry an immutable learner cohort key.
    # Otherwise a later close can be scored financially but silently omitted
    # from paper_edge_outcomes, leaving the adaptive learner blind to the trade.
    adaptive_edge = evidence.get("adaptive_edge")
    if not isinstance(adaptive_edge, dict):
        raise ValueError("adaptive_edge_metadata_missing")
    regime = adaptive_edge.get("regime")
    setup = adaptive_edge.get("setup")
    if (not isinstance(regime, int) or isinstance(regime, bool)
            or not 0 <= regime <= 255
            or not isinstance(setup, int) or isinstance(setup, bool)
            or not 0 <= setup <= 65535):
        raise ValueError("adaptive_edge_metadata_invalid")
    # The engine also carries the bucket on the position payload; when it is
    # present it must agree with the evidence cohort key, otherwise the
    # persisted row would supervise a different bucket than the entry used.
    # Older engines omit the fields entirely and still store the evidence
    # bucket below.
    for field, expected in (("entry_regime", regime), ("entry_setup", setup)):
        present = position.get(field)
        if present is not None and present != expected:
            raise ValueError("position_entry_bucket_mismatch")
    if not isinstance(engine_version, str) or not 1 <= len(engine_version) <= 64:
        raise ValueError("invalid_engine_version")
    _number(fill.get("filled_size_sol"), "filled_size_sol")
    _number(fill.get("token_quantity"), "token_quantity")
    _number(fill.get("effective_price"), "effective_price")
    _number(fill.get("fee_sol"), "fee_sol", allow_zero=True)
    _number(fill.get("slippage_fraction"), "slippage_fraction", allow_zero=True)
    _number(position.get("remaining_token_quantity"), "remaining_token_quantity")
    _number(position.get("remaining_cost_basis_sol"), "remaining_cost_basis_sol", allow_zero=True)
    _number(position.get("realized_net_pnl_sol", 0), "realized_net_pnl_sol", allow_zero=True, allow_negative=True)
    if not _matches(_decimal(position["remaining_token_quantity"], "remaining_token_quantity"),
                    _decimal(fill["token_quantity"], "token_quantity")):
        raise ValueError("entry_position_quantity_mismatch")
    expected_basis = _decimal(fill["filled_size_sol"], "filled_size_sol") + _decimal(fill["fee_sol"], "fee_sol")
    if not _matches(_decimal(position["remaining_cost_basis_sol"], "remaining_cost_basis_sol"), expected_basis):
        raise ValueError("entry_position_cost_basis_mismatch")
    if _decimal(position.get("realized_net_pnl_sol", 0), "realized_net_pnl_sol") != 0:
        raise ValueError("entry_position_realized_pnl_must_be_zero")
    fingerprint = _fingerprint(account_id, {
        "request": request, "decision": decision, "evidence": evidence,
        "fill": fill, "position": position, "engine_version": engine_version,
    })
    observed_at = observed_at or datetime.now(timezone.utc)
    position_id = position.get("position_id")
    mint = request.get("mint")
    if not isinstance(position_id, str) or not 1 <= len(position_id) <= 128:
        raise ValueError("invalid_position_id")
    if not isinstance(mint, str) or not 1 <= len(mint) <= 64:
        raise ValueError("invalid_mint")
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", key)
            replay = await _existing_request(conn, key, fingerprint)
            if replay is not None:
                return replay
            account = await conn.fetchrow(
                """SELECT account_mode,paused,entries_frozen,starting_capital_sol,
                          max_open_positions,max_positions_per_mint,
                          max_single_position_fraction,max_aggregate_exposure_fraction,
                          reserve_fraction
                   FROM paper_accounts WHERE account_id=$1 FOR UPDATE""",
                account_id,
            )
            expected_mode = "research" if research else "validated"
            if (account is None or account["paused"] or account["entries_frozen"]
                    or account["account_mode"] != expected_mode):
                raise PaperAccountUnavailable("paper_account_unavailable")

            # The account row lock serializes all entries for this account, so two
            # concurrent requests cannot both spend the same remaining paper capital.
            committed_cost = (
                _decimal(fill["filled_size_sol"], "filled_size_sol")
                + _decimal(fill["fee_sol"], "fee_sol")
            )
            if calibration_mode:
                # Authoritative calibration gate: the mode row is locked here,
                # in the same transaction as the insert, so the daemon's
                # 60 s payload view can never authorize an entry the ledger
                # would reject. Expiry is judged against server time, never
                # the client-supplied observed_at: a backdated observation
                # must not outlive the mode window.
                mode = await _calibration_mode_row(conn)
                rejection = calibration_mode_rejection(
                    mode, now=datetime.now(timezone.utc), committed_cost=committed_cost
                )
                if rejection is not None:
                    raise ValueError(rejection)
            bmode = None
            if bootstrap:
                # Authoritative bootstrap gate, same pattern: lane must
                # be enabled (phase P4 operator decision), no kill
                # threshold may already be reached, and the fill itself
                # may not exceed the lane's fixed size. The daemon sizes
                # bootstrap entries at exactly the lane size; the ledger
                # cap is the hard bound if it ever sized more.
                bmode = await _bootstrap_mode_row(conn)
                brejection = bootstrap_mode_rejection(bmode)
                if brejection is not None:
                    raise ValueError(brejection)
                if _decimal(fill["filled_size_sol"], "filled_size_sol") > _decimal(
                    bmode["size_sol"], "bootstrap_size_sol"
                ):
                    raise ValueError("bootstrap_size_exceeded")
            starting_capital = _decimal(account["starting_capital_sol"], "starting_capital_sol")
            realized = await conn.fetchval(
                "SELECT COALESCE(SUM(realized_net_pnl_sol),0) FROM paper_positions WHERE account_id=$1",
                account_id,
            )
            equity = starting_capital + _decimal(realized, "realized_pnl")
            open_state = await conn.fetchrow(
                """SELECT COUNT(*) FILTER (WHERE status='open') AS open_count,
                          COUNT(*) FILTER (WHERE status='open' AND mint=$2) AS mint_count,
                          COALESCE(SUM(remaining_cost_basis_sol) FILTER (WHERE status='open'),0) AS exposure
                   FROM paper_positions WHERE account_id=$1""",
                account_id, mint,
            )
            open_count = int(open_state["open_count"])
            mint_count = int(open_state["mint_count"])
            exposure = _decimal(open_state["exposure"], "open_exposure")
            single_cap = equity * _decimal(account["max_single_position_fraction"], "max_single_position_fraction")
            aggregate_cap = equity * _decimal(account["max_aggregate_exposure_fraction"], "max_aggregate_exposure_fraction")
            reserve = equity * _decimal(account["reserve_fraction"], "reserve_fraction")
            if equity <= 0:
                raise PaperAccountUnavailable("paper_equity_depleted")
            if open_count >= int(account["max_open_positions"]):
                raise PaperAccountUnavailable("portfolio_max_open_positions_reached")
            if mint_count >= int(account["max_positions_per_mint"]):
                raise PaperAccountUnavailable("portfolio_max_positions_per_mint_reached")
            if committed_cost > single_cap:
                raise PaperAccountUnavailable("portfolio_single_position_cap_exceeded")
            if exposure + committed_cost > aggregate_cap:
                raise PaperAccountUnavailable("portfolio_aggregate_exposure_cap_exceeded")
            if exposure + committed_cost > equity - reserve:
                raise PaperAccountUnavailable("portfolio_reserve_would_be_breached")

            decision_id = await conn.fetchval(
                """INSERT INTO paper_decisions
                   (account_id,mint,action,score,research_mode,calibration_mode,stages_passed,stages_total,
                    reasons,evidence,engine_version,observed_at,cohort_source,edge_exception)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11,$12,$13,$14)
                   RETURNING decision_id""",
                account_id, mint, action, int(decision["score"]), research, calibration_mode,
                int(decision["stages_passed"]), int(decision["stages_total"]),
                _json({"items": decision.get("reasons", [])}), _json(evidence),
                engine_version, observed_at, cohort_source, edge_exception,
            )
            await conn.execute(
                """INSERT INTO paper_positions
                   (position_id,account_id,decision_id,mint,position_mode,status,
                    remaining_token_quantity,remaining_cost_basis_sol,realized_net_pnl_sol,
                    requested_reduction_bps,exit_review_required,calibration_mode,
                    entry_regime,entry_setup,cohort_source)
                   VALUES($1,$2,$3,$4,$5,'open',$6,$7,$8,0,FALSE,$9,$10,$11,$12)""",
                position_id, account_id, decision_id, mint, expected_mode,
                str(position["remaining_token_quantity"]),
                str(position["remaining_cost_basis_sol"]),
                str(position.get("realized_net_pnl_sol", 0)),
                calibration_mode, regime, setup, cohort_source,
            )
            await conn.execute(
                """INSERT INTO paper_order_requests
                   (idempotency_key,account_id,position_id,side,request_fingerprint,
                    request_payload,status)
                   VALUES($1,$2,$3,'buy',$4,$5::jsonb,$6)""",
                key, account_id, position_id, fingerprint, _json(request),
                "partially_filled" if fill.get("partial") else "filled",
            )
            await conn.execute(
                """INSERT INTO paper_fills
                   (idempotency_key,fill_index,position_id,side,filled_size_sol,
                    token_quantity,effective_price,fee_sol,slippage_fraction,realized_net_pnl_sol)
                   VALUES($1,0,$2,'buy',$3,$4,$5,$6,$7,0)""",
                key, position_id, str(fill["filled_size_sol"]), str(fill["token_quantity"]),
                str(fill["effective_price"]), str(fill["fee_sol"]),
                str(fill["slippage_fraction"]),
            )
            if calibration_mode:
                # Counters move in the same transaction as the entry. A bound
                # reached by this trade latches the mode off right here; the
                # counters are monotonic within one calibration window and are
                # never reset automatically.
                new_trades = int(mode["trades_opened"]) + 1
                new_notional = _decimal(mode["notional_opened_sol"], "notional_opened_sol") + committed_cost
                await conn.execute(
                    """UPDATE paper_calibration_mode
                       SET trades_opened=$1, notional_opened_sol=$2, updated_at=now()
                       WHERE id=1""",
                    new_trades, str(new_notional),
                )
                if new_trades >= int(mode["max_trades"]):
                    await _calibration_mode_disable(conn, reason="budget_exhausted:max_trades")
                elif new_notional >= _decimal(mode["max_notional_sol"], "max_notional_sol"):
                    await _calibration_mode_disable(conn, reason="budget_exhausted:max_notional_sol")
            if bootstrap:
                # Bootstrap counters move in the same transaction as the
                # entry, mirroring the calibration counters above. The
                # notional is gross: closes never recycle it (the
                # conservative reading of the shared 1.0 SOL cap).
                new_btrades = int(bmode["trades_opened"]) + 1
                new_bnotional = _decimal(
                    bmode["notional_opened_sol"], "bootstrap_notional_opened_sol"
                ) + committed_cost
                await conn.execute(
                    """UPDATE paper_bootstrap_mode
                       SET trades_opened=$1, notional_opened_sol=$2, updated_at=now()
                       WHERE id=1""",
                    new_btrades, str(new_bnotional),
                )
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT fill_index,position_id,side,filled_size_sol,token_quantity,
                      effective_price,fee_sol,slippage_fraction,realized_net_pnl_sol,exit_reason,exit_context,occurred_at
               FROM paper_fills WHERE idempotency_key=$1 ORDER BY fill_index""",
            key,
        )
    return {"replayed": False, "status": "filled", "position_id": position_id,
            "fills": [dict(row) for row in rows]}


async def record_exit(
    pool,
    *,
    account_id: UUID,
    position_id: str,
    request: dict[str, Any],
    fill: dict[str, Any],
    position: dict[str, Any],
) -> dict[str, Any]:
    """Atomically persist a partial/full exit and reconcile the position snapshot."""
    key = request.get("idempotency_key")
    if not isinstance(key, str) or not 1 <= len(key) <= 128:
        raise ValueError("invalid_idempotency_key")
    for field in ("filled_size_sol", "token_quantity", "effective_price", "fee_sol",
                  "slippage_fraction", "realized_net_pnl_sol"):
        _number(fill.get(field), field, allow_zero=(field in {"fee_sol", "slippage_fraction", "realized_net_pnl_sol"}), allow_negative=(field == "realized_net_pnl_sol"))
    for field in ("remaining_token_quantity", "remaining_cost_basis_sol", "realized_net_pnl_sol"):
        _number(position.get(field), field, allow_zero=True, allow_negative=(field == "realized_net_pnl_sol"))
    closed = position.get("closed")
    if not isinstance(closed, bool):
        raise ValueError("invalid_closed_state")
    exit_reason = request.get("exit_reason")
    allowed_exit_reasons = {
        "stop_loss", "take_profit", "trailing_stop", "time_stop",
        "signal_reversal", "liquidity_risk", "risk_limit", "manual", "unknown",
    }
    if exit_reason is not None and (
        not isinstance(exit_reason, str) or exit_reason not in allowed_exit_reasons
    ):
        raise ValueError("invalid_exit_reason")
    exit_context = request.get("exit_context", {})
    if not isinstance(exit_context, dict):
        raise ValueError("invalid_exit_context")
    exit_context_json = _json(exit_context)
    if len(exit_context_json.encode("utf-8")) > 8192:
        raise ValueError("exit_context_too_large")
    fingerprint = _fingerprint(account_id, {
        "position_id": position_id, "request": request, "fill": fill, "position": position,
    })
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", key)
            replay = await _existing_request(conn, key, fingerprint)
            if replay is not None:
                return replay
            # Serialize closes with entries on the account row. This keeps
            # realized equity and available-capital calculations transactionally ordered.
            account = await conn.fetchrow(
                "SELECT account_id FROM paper_accounts WHERE account_id=$1 FOR UPDATE",
                account_id,
            )
            if account is None:
                raise PaperAccountUnavailable("paper_account_unavailable")
            current = await conn.fetchrow(
                """SELECT account_id,status,calibration_mode,cohort_source FROM paper_positions
                   WHERE position_id=$1 FOR UPDATE""",
                position_id,
            )
            if current is None or current["account_id"] != account_id or current["status"] != "open":
                raise PaperAccountUnavailable("paper_position_unavailable")
            current_state = await conn.fetchrow(
                """SELECT remaining_token_quantity,remaining_cost_basis_sol,realized_net_pnl_sol
                   FROM paper_positions WHERE position_id=$1""",
                position_id,
            )
            current_quantity = _decimal(current_state["remaining_token_quantity"], "current_quantity")
            current_basis = _decimal(current_state["remaining_cost_basis_sol"], "current_cost_basis")
            current_pnl = _decimal(current_state["realized_net_pnl_sol"], "current_realized_pnl")
            sold_quantity = _decimal(fill["token_quantity"], "fill_token_quantity")
            if sold_quantity > current_quantity or sold_quantity <= 0:
                raise ValueError("exit_fill_exceeds_position")
            expected_quantity = current_quantity - sold_quantity
            allocated_basis = current_basis * sold_quantity / current_quantity
            expected_basis = current_basis - allocated_basis
            expected_pnl = current_pnl + _decimal(fill["realized_net_pnl_sol"], "fill_realized_net_pnl")
            if expected_quantity <= Decimal("0.000000000001"):
                expected_quantity = Decimal("0")
                expected_basis = Decimal("0")
            if not _matches(_decimal(position["remaining_token_quantity"], "remaining_token_quantity"), expected_quantity):
                raise ValueError("exit_position_quantity_mismatch")
            if not _matches(_decimal(position["remaining_cost_basis_sol"], "remaining_cost_basis_sol"), expected_basis):
                raise ValueError("exit_position_cost_basis_mismatch")
            if not _matches(_decimal(position["realized_net_pnl_sol"], "realized_net_pnl_sol"), expected_pnl):
                raise ValueError("exit_position_realized_pnl_mismatch")
            if closed != (expected_quantity == 0):
                raise ValueError("exit_closed_state_mismatch")
            await conn.execute(
                """UPDATE paper_positions SET status=$2,remaining_token_quantity=$3,
                   remaining_cost_basis_sol=$4,realized_net_pnl_sol=$5,
                   requested_reduction_bps=$6,exit_review_required=$7,
                   version=version+1,closed_at=CASE WHEN $2='closed' THEN now() ELSE NULL END,
                   updated_at=now() WHERE position_id=$1""",
                position_id, "closed" if closed else "open",
                str(position["remaining_token_quantity"]),
                str(position["remaining_cost_basis_sol"]),
                str(position["realized_net_pnl_sol"]),
                int(position.get("requested_reduction_bps", 0)),
                bool(position.get("exit_review_required", False)),
            )
            await conn.execute(
                """INSERT INTO paper_order_requests
                   (idempotency_key,account_id,position_id,side,request_fingerprint,
                    request_payload,status)
                   VALUES($1,$2,$3,'sell',$4,$5::jsonb,$6)""",
                key, account_id, position_id, fingerprint, _json(request),
                "filled" if closed else "partially_filled",
            )
            await conn.execute(
                """INSERT INTO paper_fills
                   (idempotency_key,fill_index,position_id,side,filled_size_sol,
                    token_quantity,effective_price,fee_sol,slippage_fraction,realized_net_pnl_sol,
                    exit_reason,exit_context)
                   VALUES($1,0,$2,'sell',$3,$4,$5,$6,$7,$8,$9,$10::jsonb)""",
                key, position_id, str(fill["filled_size_sol"]), str(fill["token_quantity"]),
                str(fill["effective_price"]), str(fill["fee_sol"]),
                str(fill["slippage_fraction"]), str(fill["realized_net_pnl_sol"]),
                exit_reason, exit_context_json,
            )
            # Advance the durable exit intent in this transaction
            # (audit 2.2): fill and intent commit together.
            from .exit_intents import advance_intent_on_fill
            _mint = await conn.fetchval(
                "SELECT mint FROM paper_positions WHERE position_id=$1",
                position_id)
            await advance_intent_on_fill(
                conn, account_id=account_id, position_id=position_id,
                mint=_mint, idempotency_key=key, reason=exit_reason,
                close_fraction=request.get("close_fraction", 1),
                position_closed=closed)
            if current["calibration_mode"]:
                # Fold only the incremental realized PnL of this exit fill
                # into the loss budget, and only when it is a loss: gains
                # never extend the budget, so the accumulator is monotonic.
                # This runs on every exit (partial or full), never twice for
                # the same fill: the idempotency replay above returns early.
                incremental_pnl = _decimal(fill["realized_net_pnl_sol"], "fill_realized_net_pnl")
                if incremental_pnl < 0:
                    mode = await _calibration_mode_row(conn)
                    if mode is not None:
                        new_loss = _decimal(mode["realized_loss_sol"], "realized_loss_sol") - incremental_pnl
                        await conn.execute(
                            """UPDATE paper_calibration_mode
                               SET realized_loss_sol=$1, updated_at=now() WHERE id=1""",
                            str(new_loss),
                        )
                        if new_loss >= _decimal(mode["max_loss_sol"], "max_loss_sol"):
                            await _calibration_mode_disable(conn, reason="budget_exhausted:max_loss_sol")
            if current["cohort_source"] == "bootstrap":
                # Bootstrap close accounting (proposal section 5.2), in
                # the same transaction as the exit fill. The realized-loss
                # accumulator folds every exit fill monotonically, like
                # the calibration one; the consecutive-loss streak is a
                # per-TRADE verdict, so it moves only at full close on
                # the position's total realized PnL (a scratch close,
                # PnL exactly zero, neither extends nor breaks it: the
                # criterion is five losses with no positive close).
                # Reaching either kill threshold latches the lane off
                # here; re-enabling is a new operator decision.
                bmode = await _bootstrap_mode_row(conn)
                if bmode is not None:
                    incremental_pnl = _decimal(
                        fill["realized_net_pnl_sol"], "fill_realized_net_pnl")
                    new_bloss = _decimal(
                        bmode["realized_loss_sol"], "bootstrap_realized_loss_sol")
                    if incremental_pnl < 0:
                        new_bloss = new_bloss - incremental_pnl
                    new_streak = int(bmode["consecutive_losses"])
                    if closed:
                        if expected_pnl < 0:
                            new_streak += 1
                        elif expected_pnl > 0:
                            new_streak = 0
                    await conn.execute(
                        """UPDATE paper_bootstrap_mode
                           SET realized_loss_sol=$1, consecutive_losses=$2, updated_at=now()
                           WHERE id=1""",
                        str(new_bloss), new_streak,
                    )
                    if new_bloss >= _decimal(
                        bmode["kill_max_realized_loss_sol"],
                        "bootstrap_kill_max_realized_loss_sol",
                    ):
                        await _bootstrap_mode_disable(
                            conn, reason=BOOTSTRAP_KILL_REALIZED_LOSS)
                    elif new_streak >= int(bmode["max_consecutive_losses"]):
                        await _bootstrap_mode_disable(
                            conn, reason=BOOTSTRAP_KILL_CONSECUTIVE_LOSSES)
            if closed:
                # Serialize final-close outcome sequence per account so the BIGSERIAL
                # cursor cannot skip a transaction that commits after a later ID.
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,1))", str(account_id)
                )
                learning = await conn.fetchrow(
                    """SELECT d.evidence->'adaptive_edge' AS adaptive_edge,
                              d.evidence->'indicator_intelligence' AS indicator_features,
                              d.evidence->'onchain_intelligence' AS onchain_evidence,
                              p.realized_net_pnl_sol,
                              COALESCE(SUM(f.filled_size_sol + f.fee_sol)
                                FILTER (WHERE f.side='buy'),0) AS entry_notional,
                              p.closed_at
                       FROM paper_positions p
                       JOIN paper_decisions d ON d.decision_id=p.decision_id
                       JOIN paper_fills f ON f.position_id=p.position_id
                       WHERE p.position_id=$1
                       GROUP BY d.evidence,p.realized_net_pnl_sol,p.closed_at""",
                    position_id,
                )
                if learning is None:
                    raise ValueError("closed_trade_score_source_missing")
                entry_notional = _decimal(learning["entry_notional"], "entry_notional")
                score_result = score_closed_trade(learning["realized_net_pnl_sol"], entry_notional)
                # Sealed cost manifest (outcome v2): PAPER modelled
                # fills are the attempt set; success cost is total
                # fill fees, failed/rent-loss are proven zero in the
                # model (no landed failures, no ATA rent). Learning
                # consumes only outcomes carrying this digest.
                _fees = await conn.fetchrow(
                    """SELECT COALESCE(SUM(fee_sol),0) AS fees, COUNT(*) AS fills
                       FROM paper_fills WHERE position_id=$1""", position_id)
                _net_lamports = int((_decimal(learning["realized_net_pnl_sol"], "net")
                                     * Decimal(1_000_000_000)).to_integral_value())
                _success_lamports = int((_decimal(_fees["fees"], "fees")
                                         * Decimal(1_000_000_000)).to_integral_value())
                _notional_lamports = int((entry_notional
                                          * Decimal(1_000_000_000)).to_integral_value())
                from .all_in_cost_model import canonical_sha256 as _sha
                _sealed = {
                    "schema_version": 2, "trade_id": position_id,
                    "source": "paper_model_fills",
                    "attempt_count": int(_fees["fills"]),
                    "gross_lamports": _net_lamports + _success_lamports,
                    "success_cost_lamports": _success_lamports,
                    "failed_cost_lamports": 0, "rent_loss_lamports": 0,
                    "net_lamports": _net_lamports,
                    "entry_notional_lamports": _notional_lamports,
                }
                _sealed["manifest_digest"] = _sha(_sealed)
                await conn.execute(
                    """INSERT INTO trade_cost_manifests
                         (trade_id,account_id,manifest_digest,manifest,attempt_count,
                          gross_lamports,success_cost_lamports,failed_cost_lamports,
                          rent_loss_lamports,net_lamports,entry_notional_lamports)
                       VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,0,0,$8,$9)
                       ON CONFLICT(trade_id) DO NOTHING""",
                    position_id, account_id, _sealed["manifest_digest"],
                    _json(_sealed), _sealed["attempt_count"],
                    _sealed["gross_lamports"], _success_lamports,
                    _net_lamports, _notional_lamports)
                onchain_evidence = learning["onchain_evidence"]
                if isinstance(onchain_evidence, str):
                    try:
                        onchain_evidence = json.loads(onchain_evidence)
                    except (ValueError, TypeError):
                        raise ValueError("onchain_score_evidence_invalid") from None
                if onchain_evidence is None:
                    onchain_evidence = {}
                if not isinstance(onchain_evidence, dict):
                    raise ValueError("onchain_score_evidence_invalid")
                await conn.execute(
                    """INSERT INTO paper_trade_scores
                       (position_id,account_id,net_pnl_sol,entry_notional_sol,
                        net_return_fraction,profit_score,grade,scoring_version,
                        onchain_evidence,closed_at)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10)
                       ON CONFLICT(position_id) DO NOTHING""",
                    position_id, account_id, score_result["net_pnl_sol"],
                    score_result["entry_notional_sol"], score_result["net_return_fraction"],
                    score_result["profit_score"], score_result["grade"],
                    score_result["scoring_version"], _json(onchain_evidence), learning["closed_at"],
                )
                metadata = learning["adaptive_edge"] if learning else None
                if isinstance(metadata, str):
                    try:
                        metadata = json.loads(metadata)
                    except (ValueError, TypeError):
                        raise ValueError("adaptive_edge_metadata_invalid") from None
                if metadata is not None:
                    if not isinstance(metadata, dict):
                        raise ValueError("adaptive_edge_metadata_invalid")
                    regime = metadata.get("regime")
                    setup = metadata.get("setup")
                    if (not isinstance(regime, int) or isinstance(regime, bool)
                            or not 0 <= regime <= 255
                            or not isinstance(setup, int) or isinstance(setup, bool)
                            or not 0 <= setup <= 65535):
                        raise ValueError("adaptive_edge_key_invalid")
                    notional = _decimal(learning["entry_notional"], "entry_notional")
                    if notional <= 0:
                        raise ValueError("adaptive_edge_entry_notional_invalid")
                    net_return = _decimal(learning["realized_net_pnl_sol"], "realized_net_pnl") / notional
                    if not net_return.is_finite() or not Decimal("-1") <= net_return <= Decimal("10"):
                        raise ValueError("closed_trade_net_return_out_of_range")
                    indicator_features = learning["indicator_features"]
                    if isinstance(indicator_features, str):
                        try:
                            indicator_features = json.loads(indicator_features)
                        except (ValueError, TypeError):
                            raise ValueError("indicator_features_invalid") from None
                    if indicator_features is not None:
                        if (not isinstance(indicator_features, dict)
                                or indicator_features.get("version") != 1
                                or not isinstance(indicator_features.get("values"), list)
                                or len(indicator_features["values"]) != 16):
                            raise ValueError("indicator_features_invalid")
                        for value in indicator_features["values"]:
                            parsed = _decimal(value, "indicator_feature")
                            if parsed < Decimal("-1") or parsed > Decimal("1"):
                                raise ValueError("indicator_feature_out_of_range")
                    await conn.execute(
                        """INSERT INTO paper_edge_outcomes
                           (position_id,account_id,regime,setup,net_return_fraction,closed_at,indicator_features,profit_score,
                            outcome_version,manifest_digest,gross_lamports,success_cost_lamports,
                            failed_cost_lamports,rent_loss_lamports,net_lamports,cohort_source)
                           VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8,2,$9,$10,$11,0,0,$12,$13)
                           ON CONFLICT(position_id) DO NOTHING""",
                        position_id, account_id, regime, setup, score_result["net_return_fraction"], learning["closed_at"],
                        _json(indicator_features) if indicator_features is not None else None,
                        score_result["profit_score"], _sealed["manifest_digest"],
                        _sealed["gross_lamports"], _success_lamports, _net_lamports,
                        current["cohort_source"],
                    )
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT fill_index,position_id,side,filled_size_sol,token_quantity,
                      effective_price,fee_sol,slippage_fraction,realized_net_pnl_sol,exit_reason,exit_context,occurred_at
               FROM paper_fills WHERE idempotency_key=$1 ORDER BY fill_index""",
            key,
        )
        score_row = await conn.fetchrow(
            """SELECT profit_score,grade,net_return_fraction,scoring_version
               FROM paper_trade_scores WHERE position_id=$1""",
            position_id,
        ) if closed else None
    return {"replayed": False, "status": "closed" if closed else "partially_filled",
            "position_id": position_id, "fills": [dict(row) for row in rows],
            "trade_score": dict(score_row) if score_row else None}


async def apply_entry_freeze_on_connection(conn, account_id: UUID, command: str) -> dict:
    """Apply one freeze transition on the caller's locked transaction."""
    from .entry_freeze import next_entry_freeze_state

    if command not in {"latch_stale", "latch_risk", "latch_pause", "release_stale"}:
        raise ValueError("entry_freeze_command_rejected")
    row = await conn.fetchrow(
        """SELECT paused,entries_frozen,entry_freeze_cause
           FROM paper_accounts WHERE account_id=$1 FOR UPDATE""",
        account_id,
    )
    if row is None:
        raise PaperAccountUnavailable("paper_account_unavailable")
    paused, frozen, cause = next_entry_freeze_state(
        bool(row["paused"]), bool(row["entries_frozen"]),
        row["entry_freeze_cause"], command,
    )
    await conn.execute(
        """UPDATE paper_accounts
           SET paused=$2,entries_frozen=$3,entry_freeze_cause=$4
           WHERE account_id=$1""",
        account_id, paused, frozen, cause,
    )
    if command == "release_stale":
        await conn.execute(
            """INSERT INTO paper_integrity_events(account_id,event_type,reason)
               VALUES($1,'stale_input_freeze_released','stale_or_missing_inputs_recovered')""",
            account_id,
        )
    return {"paused": paused, "entries_frozen": frozen, "entry_freeze_cause": cause}


async def apply_entry_freeze_command(pool, account_id: UUID, command: str) -> dict:
    """Persist one entry-freeze transition. Release refuses a risk or integrity latch."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            return await apply_entry_freeze_on_connection(conn, account_id, command)


async def freeze_paper_account(pool, account_id: UUID, reason: str) -> None:
    """Durably latch paper account pause/freeze after any integrity or supervisor fault.

    An existing risk_limit latch is preserved, never relabelled to integrity:
    a risk freeze has its own audited recovery path (operator risk review with
    pre-checks) and must not become clearable by a plain operator unpause.
    The integrity fault itself is still recorded in paper_integrity_events.
    """
    if not isinstance(reason, str) or not 1 <= len(reason) <= 160:
        raise ValueError("invalid_freeze_reason")
    async with pool.acquire() as conn:
        async with conn.transaction():
            result = await conn.execute(
                """UPDATE paper_accounts SET paused=TRUE,entries_frozen=TRUE,
                          entry_freeze_cause=CASE WHEN entry_freeze_cause='risk_limit'
                            THEN 'risk_limit' ELSE 'integrity' END
                   WHERE account_id=$1""",
                account_id,
            )
            if result.endswith(" 0"):
                raise PaperAccountUnavailable("paper_account_unavailable")
            await conn.execute(
                """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                   VALUES($1,'supervisor_freeze',$2)""",
                account_id, reason,
            )
