"""Shared Jupiter pacing gateway (audit 2.5).

Api and collector each paced Jupiter keyless at 2.1 s in-process,
doubling the aggregate rate against the assumed 0.5 rps keyless budget,
with no priority between exit quotes, fresh entry quotes, sell-depth
ladders and background polling, and no shared 429 cooldown.

This module reserves request turns in Postgres so both processes share
one rate, one priority order (exit > fresh entry > hot route quote > ladder > background)
and one 429 cooldown. Grants are decided at slot time among waiting
tickets, never reserved far ahead, so an exit quote arriving while
background sleeps still wins the next slot. Without a pool (CLI
preflights) it falls back to local pacing with the same interval and
cooldown; it never leaves a caller unpaced.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time

LOG = logging.getLogger("pumppilot.jupiter_gateway")

PRIORITY_EXIT = 0
PRIORITY_ENTRY = 1
# Hot route quotes are entry evidence with a 120 s freshness bound;
# sell-depth ladders for the whole candidate list previously outranked
# them and starved execution_readiness (2026-12-17).
PRIORITY_ROUTE = 2
PRIORITY_LADDER = 3
PRIORITY_BACKGROUND = 4

KEYLESS_INTERVAL_SECONDS = 2.1
DEFAULT_DEADLINES = {
    PRIORITY_EXIT: 15.0,
    PRIORITY_ENTRY: 15.0,
    PRIORITY_ROUTE: 20.0,
    PRIORITY_LADDER: 20.0,
    PRIORITY_BACKGROUND: 30.0,
}
# Anti-starvation: effective priority improves one class per 30 s in
# queue, floored at entry so nothing ever overtakes an exit quote.
AGING_SECONDS = 30.0


class JupiterGatewayError(RuntimeError):
    pass


class JupiterRateLimited(JupiterGatewayError):
    def __init__(self, retry_after_seconds: float | None = None):
        super().__init__("jupiter_rate_limited")
        self.retry_after_seconds = retry_after_seconds


def request_interval_seconds() -> float:
    if os.getenv("JUPITER_API_KEY", "").strip():
        raw = float(os.getenv("JUPITER_REQUEST_INTERVAL_SECONDS", "1.1"))
        if not 0.1 <= raw <= 10.0:
            raise JupiterGatewayError("jupiter_request_interval_out_of_range")
        return raw
    return KEYLESS_INTERVAL_SECONDS


def cooldown_seconds(retry_after: float | None) -> float:
    base = float(os.getenv("JUPITER_429_COOLDOWN_SECONDS", "60"))
    if not 1.0 <= base <= 600.0:
        raise JupiterGatewayError("jupiter_429_cooldown_out_of_range")
    if retry_after is None:
        return base
    return max(base, min(float(retry_after), 300.0))


def effective_priority(priority: int, waited_seconds: float) -> int:
    aged = priority - int(waited_seconds // AGING_SECONDS)
    return max(PRIORITY_ENTRY if priority > PRIORITY_EXIT else PRIORITY_EXIT, aged)


class JupiterGateway:
    """Turn reservation backed by Postgres when a pool is available."""

    def __init__(self, pool=None):
        self.pool = pool
        self._local_lock = asyncio.Lock()
        self._local_next_at = 0.0
        self._local_cooldown_until = 0.0

    async def acquire(self, priority: int, caller: str,
                      deadline_seconds: float | None = None) -> None:
        if priority not in DEFAULT_DEADLINES:
            raise JupiterGatewayError("jupiter_gateway_priority_invalid")
        deadline = deadline_seconds or DEFAULT_DEADLINES[priority]
        if self.pool is None:
            await self._acquire_local(priority, deadline)
            return
        await self._acquire_postgres(priority, caller, deadline)

    async def _acquire_local(self, priority: int, deadline: float) -> None:
        interval = request_interval_seconds()
        async with self._local_lock:
            now = time.monotonic()
            start_at = max(now, self._local_next_at, self._local_cooldown_until)
            if start_at - now > deadline:
                raise JupiterGatewayError("jupiter_gateway_cooldown")
            self._local_next_at = start_at + interval
            delay = start_at - now
        if delay > 0:
            await asyncio.sleep(delay)

    async def _acquire_postgres(self, priority: int, caller: str,
                                deadline: float) -> None:
        interval = request_interval_seconds()
        started = time.monotonic()
        ticket_id = None
        try:
            while True:
                remaining = deadline - (time.monotonic() - started)
                if remaining <= 0:
                    raise JupiterGatewayError("jupiter_gateway_timeout")
                async with self.pool.acquire() as conn:
                    async with conn.transaction():
                        state = await conn.fetchrow(
                            "SELECT extract(epoch FROM next_slot_at) AS next_slot_epoch,"
                            " extract(epoch FROM cooldown_until) AS cooldown_epoch,"
                            " extract(epoch FROM now()) AS now_epoch"
                            " FROM jupiter_gateway_state WHERE id=1 FOR UPDATE")
                        if state is None:
                            raise JupiterGatewayError("jupiter_gateway_state_missing")
                        await conn.execute(
                            "DELETE FROM jupiter_gateway_queue WHERE expires_at < now()")
                        if ticket_id is None:
                            ticket_id = await conn.fetchval(
                                "INSERT INTO jupiter_gateway_queue"
                                " (priority, caller, expires_at)"
                                " VALUES ($1,$2, now() + ($3::double precision"
                                " * interval '1 second')) RETURNING ticket_id",
                                priority, caller, deadline + 30.0)
                        else:
                            await conn.execute(
                                "UPDATE jupiter_gateway_queue"
                                " SET expires_at = now() + ($2::double precision"
                                " * interval '1 second') WHERE ticket_id=$1",
                                ticket_id, remaining + 30.0)
                        now_epoch = float(state["now_epoch"])
                        cooldown_until = float(state["cooldown_epoch"])
                        next_slot_at = float(state["next_slot_epoch"])
                        if cooldown_until > now_epoch + remaining:
                            raise JupiterGatewayError("jupiter_gateway_cooldown")
                        if now_epoch >= next_slot_at and now_epoch >= cooldown_until:
                            best = await conn.fetchrow(
                                "SELECT ticket_id, priority,"
                                " extract(epoch FROM now() - enqueued_at) AS waited"
                                " FROM jupiter_gateway_queue"
                                " ORDER BY GREATEST(CASE WHEN priority=0 THEN 0 ELSE 1 END,"
                                " priority - floor(extract(epoch FROM now() - enqueued_at)"
                                " / $1::double precision)::int), enqueued_at"
                                " LIMIT 1",
                                AGING_SECONDS)
                            if best is not None and int(best["ticket_id"]) == int(ticket_id):
                                await conn.execute(
                                    "UPDATE jupiter_gateway_state SET"
                                    " next_slot_at = now() + ($1::double precision"
                                    " * interval '1 second'), updated_at=now(),"
                                    " grants_exit = grants_exit + ($2=0)::int,"
                                    " grants_entry = grants_entry + ($2=1)::int,"
                                    " grants_route = grants_route + ($2=2)::int,"
                                    " grants_ladder = grants_ladder + ($2=3)::int,"
                                    " grants_background = grants_background + ($2=4)::int"
                                    " WHERE id=1",
                                    interval, priority)
                                await conn.execute(
                                    "DELETE FROM jupiter_gateway_queue WHERE ticket_id=$1",
                                    ticket_id)
                                return
                        wait_until = max(next_slot_at, cooldown_until)
                        sleep_for = min(max(wait_until - now_epoch, 0.05), remaining)
                await asyncio.sleep(min(sleep_for, 2.0))
        finally:
            if ticket_id is not None:
                try:
                    async with self.pool.acquire() as conn:
                        await conn.execute(
                            "DELETE FROM jupiter_gateway_queue WHERE ticket_id=$1",
                            ticket_id)
                except Exception:
                    LOG.debug("jupiter gateway ticket cleanup failed", exc_info=True)

    async def record_rate_limit(self, retry_after: float | None = None) -> None:
        seconds = cooldown_seconds(retry_after)
        self._local_cooldown_until = max(
            self._local_cooldown_until, time.monotonic() + seconds)
        if self.pool is None:
            return
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "UPDATE jupiter_gateway_state SET"
                    " cooldown_until = GREATEST(cooldown_until,"
                    " now() + ($1::double precision * interval '1 second')),"
                    " rate_limit_events = rate_limit_events + 1, updated_at=now()"
                    " WHERE id=1",
                    seconds)
        except Exception:
            LOG.warning("jupiter gateway cooldown record failed", exc_info=True)
