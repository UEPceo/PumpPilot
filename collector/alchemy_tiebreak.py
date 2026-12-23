"""Alchemy tiebreaker for decode disputes (PR 2).

When the two configured providers (A/B) disagree about one signature — one
does not return it, their slots differ, their failure states differ, or
their raw payloads differ — a single ``getTransaction`` to Alchemy decides
which A/B view is right. The resolved pair is ``[(matching A/B provider,
its tx), (alchemy, alchemy tx)]``; Alchemy is persisted as its own source so
provenance stays honest. Downstream agreement queries filter by the A/B
pair, so a tiebreak-resolved event decodes and stops burning retries but
still does not count as A/B quorum downstream.

Fail-closed everywhere: no C configured, no response from Alchemy, a
mismatching slot, or an Alchemy view that matches neither side all leave
the signature exactly as it was (the caller keeps its ``pending`` path).
Alchemy never votes alone and never invents terminality.

Budget (free tier: 30M CU/month): one ``getTransaction`` costs 40 CU, at
most 20 tiebreaks per minute and a configurable monthly CU budget
(``SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET``, default 5,000,000). The same
shared meter also charges Alchemy holder samples, census
``getProgramAccounts`` (20 CU) and slot-coverage fallback ``getBlock``
(40 CU) through ``try_account_cus``/``record_tiebreaker_cu``; every
method charged in memory must be recordable in
``collector/tiebreaker_cu_usage.py`` or the persistent meter and the
post-restart hydration floor undercount it. Usage is
counted in memory per UTC month and logged per call; since PR 4 it is
also recorded persistently per method and day in
``collector_tiebreaker_cu_usage`` (``collector/tiebreaker_cu_usage.py``)
when a recorder is installed, and the in-memory counter re-hydrates from
that table after a restart. The Alchemy dashboard remains the
authoritative meter. A warning is logged once per month at 50% of the
budget and once when the budget is exhausted; at the cap Alchemy stops
being called and the system falls back to the A/B pair. PR 3 shares the
same budget through ``try_account_cus`` for the reconcile witness (20 CU
per ``getSlot``).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import aiohttp

from .decoder import decode_transaction
from .provider_pair import configured_tiebreaker_id
from .rpc_rate_limit import (
    DECODE_PRIORITY,
    record_rpc_rate_limit,
    wait_for_rpc_url,
)

LOG = logging.getLogger("pumppilot.collector")

GET_TRANSACTION_CU = 40
GET_SLOT_CU = 20
# Shared-meter costs for the other Alchemy callers (holder census and
# slot-coverage fallback witness); kept here so the meter's method/cost
# surface is documented in one place. Charging stays with the callers.
GET_PROGRAM_ACCOUNTS_CU = 20
GET_BLOCK_CU = 40
TIEBREAK_MAX_PER_MINUTE = 20
TIEBREAK_WINDOW_SECONDS = 60.0
TIEBREAK_REQUEST_TIMEOUT_SECONDS = 5.0
DEFAULT_MONTHLY_CU_BUDGET = 5_000_000
BUDGET_WARNING_FRACTION = 0.5


@dataclass(frozen=True)
class TiebreakerProvider:
    """Minimal provider identity for the tiebreaker source.

    Only ``provider_id`` is read downstream (provenance on persisted
    events/observations). There is no websocket: C is HTTPS-only.
    """

    provider_id: str
    http_url: str
    ws_url: str = ""


# In-memory usage accounting, reset on restart (see module docstring).
_tiebreak_call_times: deque[float] = deque()
_tiebreak_month: str | None = None
_tiebreak_cumulative_cu: int = 0
# Optional persistent recorder installed by the worker / reconcile
# command (PR 4); None keeps the PR 2/3 in-memory-only behaviour.
_cu_recorder: Callable[[str, int], Awaitable[None]] | None = None
# Once-per-month guards: hydration floor, 50% warning, budget exhausted.
_hydrated_month: str | None = None
_budget_warning_month: str | None = None
_budget_exhausted_month: str | None = None


def reset_tiebreak_state_for_tests() -> None:
    """Clear the in-memory call/budget state. Tests only."""
    _tiebreak_call_times.clear()
    global _tiebreak_month, _tiebreak_cumulative_cu, _cu_recorder
    global _hydrated_month, _budget_warning_month, _budget_exhausted_month
    _tiebreak_month = None
    _tiebreak_cumulative_cu = 0
    _cu_recorder = None
    _hydrated_month = None
    _budget_warning_month = None
    _budget_exhausted_month = None


def set_cu_recorder(recorder: Callable[[str, int], Awaitable[None]] | None) -> None:
    """Install the optional persistent CU recorder (PR 4).

    The recorder is called best-effort after every accepted charge with
    ``(method, cost)``; see ``record_tiebreaker_cu``. ``None`` uninstalls
    it and restores the in-memory-only behaviour.
    """
    global _cu_recorder
    _cu_recorder = recorder


async def record_tiebreaker_cu(method: str, cost: int) -> None:
    """Best-effort persistent record of one charged call.

    No-op without a recorder. A recording failure never breaks the
    decode/witness flow that charged the call; it only logs
    ``alchemy_tiebreak_cu_record_failed``.
    """
    if _cu_recorder is None:
        return
    try:
        await _cu_recorder(method, cost)
    except Exception as exc:
        # Never silent: a recording failure means the persistent meter
        # and hydration floor undercount this charge until reconciled.
        LOG.warning(
            "alchemy_tiebreak_cu_record_failed method=%s error_type=%s",
            method, type(exc).__name__,
        )


def cu_hydration_needed() -> bool:
    """True when the in-memory CU floor has not been hydrated this UTC month."""
    return _hydrated_month != _current_month()


def hydrate_monthly_cu_floor(db_total: int) -> None:
    """Raise the in-memory monthly CU floor from the persisted total.

    Called once per UTC month by the DB recorder (PR 4). After a restart
    the in-memory counter starts at 0; the persisted total restores the
    floor so the budget gate does not forget usage from before the
    restart. Never lowers the counter: charges already counted in this
    process stay counted. A floor that crosses the 50% warning threshold
    logs the warning here.
    """
    global _tiebreak_month, _tiebreak_cumulative_cu, _hydrated_month
    month = _current_month()
    if _hydrated_month == month:
        return
    _hydrated_month = month
    if _tiebreak_month != month:
        _tiebreak_month = month
        _tiebreak_cumulative_cu = 0
    if db_total > _tiebreak_cumulative_cu:
        _tiebreak_cumulative_cu = db_total
    _maybe_log_budget_warning()


def _maybe_log_budget_warning() -> None:
    """Log the 50%-of-budget warning once per UTC month, if crossed."""
    global _budget_warning_month
    budget = monthly_cu_budget()
    if budget <= 0:
        return
    month = _current_month()
    if (
        _budget_warning_month != month
        and _tiebreak_cumulative_cu >= budget * BUDGET_WARNING_FRACTION
    ):
        _budget_warning_month = month
        LOG.warning(
            "alchemy_tiebreak_budget_warning cumulative_cu=%s budget=%s percent=%s",
            _tiebreak_cumulative_cu, budget,
            round(100 * _tiebreak_cumulative_cu / budget, 1),
        )


def _monthly_cu_budget() -> int:
    try:
        return max(
            0,
            int(os.getenv(
                "SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET",
                str(DEFAULT_MONTHLY_CU_BUDGET),
            )),
        )
    except (TypeError, ValueError):
        return DEFAULT_MONTHLY_CU_BUDGET


def monthly_cu_budget() -> int:
    """Configured monthly CU budget for the tiebreaker (PR 3 shares it)."""
    return _monthly_cu_budget()


def cumulative_monthly_cu() -> int:
    """CUs charged to the tiebreaker so far this UTC month (0 after rollover)."""
    global _tiebreak_month, _tiebreak_cumulative_cu
    month = _current_month()
    if _tiebreak_month != month:
        _tiebreak_month = month
        _tiebreak_cumulative_cu = 0
    return _tiebreak_cumulative_cu


def try_account_cus(cost: int) -> bool:
    """Charge ``cost`` CUs to the shared monthly budget; False when it would exceed.

    Shared by the decode tiebreak (40 CU per getTransaction) and the
    reconcile witness (20 CU per getSlot). The charge happens before the
    call, so a failed call still counts: the budget caps attempted usage,
    not only successful calls. Crossing 50% of the budget logs
    ``alchemy_tiebreak_budget_warning`` once per month; a rejected charge
    logs ``alchemy_tiebreak_budget_exhausted`` once per month.
    """
    global _tiebreak_cumulative_cu, _budget_exhausted_month
    if cumulative_monthly_cu() + cost > monthly_cu_budget():
        month = _current_month()
        if _budget_exhausted_month != month:
            _budget_exhausted_month = month
            LOG.warning(
                "alchemy_tiebreak_budget_exhausted cumulative_cu=%s budget=%s",
                _tiebreak_cumulative_cu, monthly_cu_budget(),
            )
        return False
    _tiebreak_cumulative_cu += cost
    _maybe_log_budget_warning()
    return True


def _current_month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


def _prune_call_times(now: float) -> None:
    while _tiebreak_call_times and _tiebreak_call_times[0] <= now - TIEBREAK_WINDOW_SECONDS:
        _tiebreak_call_times.popleft()


def _decision_key(transaction: dict, registry: dict) -> tuple | None:
    """Canonical key of one provider view, or ``None`` when undecodable.

    ``(slot, failed, fingerprint)`` where the fingerprint is the canonical
    projection of the decoded events. ``decode_transaction`` returns ``[]``
    for failed transactions, so two failed views share a key.
    """
    result = transaction.get("result") or transaction
    meta = result.get("meta") or {}
    failed = meta.get("err") is not None
    slot = transaction.get("slot")
    try:
        events = decode_transaction(transaction, registry)
    except Exception:
        return None
    return (
        slot if isinstance(slot, int) else None,
        failed,
        json.dumps(events, sort_keys=True, separators=(",", ":")),
    )


async def _fetch_tiebreaker_transaction(
    session: aiohttp.ClientSession, url: str, signature: str,
) -> dict | None:
    """One getTransaction to the tiebreaker, no retries. ``None`` on any failure."""
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getTransaction",
        "params": [signature, {
            "encoding": "json", "commitment": "confirmed",
            "maxSupportedTransactionVersion": 1,
        }],
    }
    try:
        await wait_for_rpc_url(url, priority=DECODE_PRIORITY, caller="alchemy_tiebreak",
                               cu_cost=GET_TRANSACTION_CU, method="getTransaction")
        timeout = aiohttp.ClientTimeout(total=TIEBREAK_REQUEST_TIMEOUT_SECONDS)
        async with session.post(url, json=request, timeout=timeout) as response:
            if response.status == 429:
                record_rpc_rate_limit(url, response.headers.get("Retry-After"),
                                      method="getTransaction")
                LOG.info(
                    "alchemy_tiebreak_unresolved signature=%s reason=http_429",
                    signature[:10],
                )
                return None
            if response.status in (401, 403):
                LOG.warning(
                    "alchemy_tiebreak_unresolved signature=%s reason=http_%s_forbidden fail_closed=true",
                    signature[:10], response.status,
                )
                return None
            if response.status != 200:
                LOG.info(
                    "alchemy_tiebreak_unresolved signature=%s reason=http_%s",
                    signature[:10], response.status,
                )
                return None
            body = await response.json(content_type=None)
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        LOG.info(
            "alchemy_tiebreak_unresolved signature=%s reason=%s",
            signature[:10], type(exc).__name__,
        )
        return None
    if not isinstance(body, dict) or body.get("error"):
        LOG.info(
            "alchemy_tiebreak_unresolved signature=%s reason=rpc_error",
            signature[:10],
        )
        return None
    result = body.get("result")
    if result is None:
        LOG.info(
            "alchemy_tiebreak_unresolved signature=%s reason=result_null_or_not_indexed",
            signature[:10],
        )
        return None
    return result


async def resolve_decode_dispute(
    session: aiohttp.ClientSession, signature: str, slot: int,
    provider_transactions: list[tuple[Any, dict]], *, registry: dict,
) -> list[tuple[Any, dict]] | None:
    """Resolve an A/B decode dispute with one Alchemy getTransaction.

    Returns the resolved pair ``[(matching A/B provider, tx),
    (tiebreaker, alchemy tx)]`` or ``None`` (fail-closed): C absent, caps
    reached, Alchemy silent, slot mismatch, or no A/B view matching
    Alchemy. ``None`` means the caller keeps its current flow untouched.
    """
    tiebreaker = configured_tiebreaker_id()
    if tiebreaker is None or not provider_transactions:
        return None
    provider_id, http_url = tiebreaker

    now = time.monotonic()
    _prune_call_times(now)
    if len(_tiebreak_call_times) >= TIEBREAK_MAX_PER_MINUTE:
        LOG.info(
            "alchemy_tiebreak_skipped signature=%s reason=per_minute_cap cumulative_cu=%s",
            signature[:10], _tiebreak_cumulative_cu,
        )
        return None
    if not try_account_cus(GET_TRANSACTION_CU):
        LOG.info(
            "alchemy_tiebreak_skipped signature=%s reason=monthly_budget cumulative_cu=%s",
            signature[:10], _tiebreak_cumulative_cu,
        )
        return None
    await record_tiebreaker_cu("getTransaction", GET_TRANSACTION_CU)

    _tiebreak_call_times.append(now)

    alchemy_tx = await _fetch_tiebreaker_transaction(session, http_url, signature)
    if alchemy_tx is None:
        return None
    alchemy_slot = alchemy_tx.get("slot")
    if isinstance(alchemy_slot, int) and alchemy_slot != slot:
        LOG.info(
            "alchemy_tiebreak_unresolved signature=%s reason=alchemy_slot_mismatch",
            signature[:10],
        )
        return None

    alchemy_key = _decision_key(alchemy_tx, registry)
    if alchemy_key is None:
        LOG.info(
            "alchemy_tiebreak_unresolved signature=%s reason=alchemy_undecodable",
            signature[:10],
        )
        return None
    for source, transaction in provider_transactions:
        if _decision_key(transaction, registry) == alchemy_key:
            LOG.info(
                "alchemy_tiebreak_resolved signature=%s provider=%s cumulative_cu=%s",
                signature[:10], source.provider_id, _tiebreak_cumulative_cu,
            )
            return [
                (source, transaction),
                (TiebreakerProvider(provider_id=provider_id, http_url=http_url), alchemy_tx),
            ]
    LOG.info(
        "alchemy_tiebreak_unresolved signature=%s reason=alchemy_no_match",
        signature[:10],
    )
    return None
