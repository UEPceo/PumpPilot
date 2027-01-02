"""Shared per-provider HTTP RPC pacing and 429 cooldown.

All collector subsystems use the same limiter so independent observers cannot
accidentally multiply the request rate against one provider. Provider quorum
requirements remain unchanged.

Traffic classes
---------------
The limiter does not raise the total rate: one slot per provider per
``COLLECTOR_RPC_MIN_INTERVAL_SECONDS`` regardless of class. It only orders
access to that slot:

- ``"decode"`` — ``getTransaction`` hydration (live intake and pending retry).
  Decode is the bottleneck for learning signal: every signature needs one slot
  per provider, and background loops (curves, fees, mint/holder evidence,
  Jupiter mint checks) can otherwise saturate the shared budget (~39 of 40
  calls/min/provider at full tilt) and starve it.
- ``"evidence"`` — hot-set evidence only (dual authority/quote/coverage/
  activity reads for awaiting_engine_input mints). It jumps the decode
  queue so both providers sample inside the unchanged 32-slot quorum
  window instead of 60-90 s apart in independent background queues
  (2026-12-18: authority dispersion 270-418 slots, quote slot_gap
  100%), but it is share-bounded: at most one evidence grant per two
  other grants under contention, so decode keeps the majority and the
  total ceiling is unchanged. Within evidence, grants are fair by
  caller like background.
- ``"background"`` — everything else. Under contention decode receives a
  bounded weighted share (default four decode grants per background
  grant). The ratio itself guarantees background one grant in every
  ratio+1, so background age no longer overrides it while decode is
  waiting: with 1.5 s pacing a 5 s defer cap fired after ~3 grants and
  annulled the 4:1 ratio, giving background >50% under backlog
  (2026-12-18). ``COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS`` remains
  validated config but no longer reorders grants. Within background,
  grants are fair by caller (fewest grants in the last minute, FIFO
  tiebreak) so one caller's queue (pump_fee_evidence) cannot make
  another caller (slot_coverage) wait behind all of its waiters.

Global (cross-process) pacing
------------------------------
The in-process scheduler above only orders callers inside one
process: api and collector each granting 40 slots/min/provider
would double the free-tier ceiling. When a PostgreSQL pool is
configured (worker and api startup), every locally granted slot
must additionally claim the provider's row in
``rpc_provider_pacing`` (migration 144) with one atomic
conditional upsert: the claim succeeds only when both the shared
``next_request_at`` and the shared 429 ``cooldown_until`` are due,
and it pushes ``next_request_at`` one interval out. A caller that
loses the claim sleeps until the shared slot is due and retries,
so no far-future reservation queue can build up and stale work
never burns a slot. Any database error fails closed (the RPC is
not sent): silently falling back to per-process pacing would
multiply the rate against free providers. With no pool configured
(tests, one-shot CLIs) the local limiter alone applies.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import uuid
from collections import deque
from dataclasses import dataclass
from urllib.parse import urlparse

# Code defaults match the deployed Compose/.env.example values, so running
# outside Compose can never silently multiply the request rate against free
# providers (previously 1.0 s / 30 s here vs 1.5 s / 60 s deployed).
DEFAULT_MIN_INTERVAL_SECONDS = 1.5
DEFAULT_429_COOLDOWN_SECONDS = 60.0
DEFAULT_BACKGROUND_MAX_DEFER_SECONDS = 5.0
DEFAULT_DECODE_BACKGROUND_RATIO = 4
BACKGROUND_FAIRNESS_WINDOW_SECONDS = 60.0
# Batch 15: equal-by-caller fairness starved launch repair. Its
# offered rate is already hard-clamped to 4 signature pages/min,
# but ~7 background callers on provider B split ~8 background
# grants/min equally, so repair got ~1/min and one fairness round
# (~45 s) exactly equalled its slot deadline: slot_wait_timeout
# in production with pages_total=0. Weighted fairness reorders
# only inside the existing background share; total ceiling and
# hot/evidence/decode shares are unchanged.
BACKGROUND_CALLER_WEIGHTS = {
    "launch_repair_signatures": 4.0,
    "slot_coverage": 0.5,
}
_CALLER_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
LOG = logging.getLogger("pumppilot.rpc_rate_limit")
# Bound on acquiring a pooled connection + the pacing statement.
# Pacing must never hang an RPC caller behind a saturated pool, and
# exceeding the bound fails closed instead of sending unpaced.
GLOBAL_PACING_DB_TIMEOUT_SECONDS = 5.0

DECODE_PRIORITY = "decode"
EVIDENCE_PRIORITY = "evidence"
BACKGROUND_PRIORITY = "background"
PRIORITIES = frozenset({DECODE_PRIORITY, EVIDENCE_PRIORITY, BACKGROUND_PRIORITY})
# Other (decode/background) grants required between evidence grants
# under contention: evidence share <= 1/(1+2) of the same 40/min
# ceiling, decode keeps >= 2/3 when it is waiting.
EVIDENCE_OTHER_GRANTS_BETWEEN = 2
# A dual pair must sample inside the 32-slot (~12.8 s) quorum window.
# Caller-fair evidence ordering diverged between providers (A granted
# caller X while B granted Y), and the 1-per-2 share made a re-read
# wait 13-16 s, so slot_gap dominated while states agreed
# (2026-12-18). Evidence is therefore oldest-first (both sides of a
# pair were requested together, so both providers pick the same
# waiter), and an evidence waiter aged past this bound jumps the
# share bound. The per-provider interval ceiling is unchanged, so
# total free-tier rate does not rise; decode only yields ordering.
EVIDENCE_MAX_WAIT_SECONDS = 6.0
# Hot-activity temporal priority (2026-12-19): organic_buyers_30s is
# judged on blockTime in a 30 s window, while evidence components stay
# valid 120 s. The old 12/min cap split 6+6 across two hot mints in
# 60 s bursts made >=8 distinct buyers/30 s mathematically
# unreachable and the burst persisted after the window expired
# (production cycle 37-69 s, organic=0 sustained). Hot activity
# concentrates on one focus mint, reallocating generic-decode grants
# inside the same 40/min/provider ceiling. Aggressive coincidence
# (2026-12-20, operator order: more entries without lowering any
# safety filter): cap 24 -> 30/min (7 signatures/15 s offered,
# rolling cap binds at 30), still inside the unchanged 40/min
# ceiling, so evidence/background keep >=10 grants/min/provider
# under contention and aged evidence (pair completion) still jumps
# first. No threshold, quorum or freshness bar changes: this only
# decodes more of the hot mint's real buyers inside the window the
# gate already judges. Under contention at most 6 hot grants land
# per other-class grant (2026-12-19, was 3: the focus cycle must
# land inside the 30 s organic window, and 3:1 stretched it past
# the window), so evidence/background keep a floor.
HOT_ACTIVITY_CAP_PER_MINUTE = 30
HOT_ACTIVITY_GRANTS_PER_OTHER = 6
HOT_ACTIVITY_CALLERS = frozenset(
    {"hot_activity_decode", "hot_activity_signatures"})
# Only decode grants count toward the 30/min hot cap: the signature
# page (4/min on provider B) also counting throttled B's hot
# decodes/min while A did 24, and dual completion is B-limited
# (audit 2026-12-19). Total per-provider ceiling is unchanged.
HOT_DECODE_CALLERS = frozenset({"hot_activity_decode"})
DEFAULT_PRIORITY = BACKGROUND_PRIORITY

# Origin-fetch priority for live launch-repair candidates
# (2027-01-02, operator order: same total consumption, only the
# relative order inside the ceiling changes). The launch repair
# loop's origin decode -- caller "launch_repair_decode", produced
# ONLY by _launch_repair_attempt's decode_and_persist call, so
# caller == launch_repair_decode is exactly "origin fetch of a
# candidate the repair selection already proved live" -- fetches
# the missing provider view of that candidate's origin
# transaction. It used to compete as plain decode: locally behind
# the live-intake FIFO and globally at ticket rank 1, behind an
# unbounded rank-0 evidence stream fed by two processes, so its
# 45 s deadline expired in queue (rpc_slot_deadline_expired on
# publicnode, whose queue the evidence consumers saturate) while
# ~15 live mints waited on exactly that view; the repair path has
# completed 0 launches/day since 2026-12-29 while the live path
# completes ~42/day. The lever reorders INSIDE the unchanged
# per-provider ceiling: a bounded priority turn in the local
# scheduler (see _choose_waiter) plus ticket rank 0 in the global
# queue, hard-capped per minute and share-bounded against other
# grants, so the displaced classes keep every floor they already
# had. No interval, cap, pacing or quota value changes: total
# consumption is identical by construction, and the switch below
# restores the exact previous ordering in one deploy.
LAUNCH_REPAIR_ORIGIN_CALLER = "launch_repair_decode"
ORIGIN_PRIORITY_DEFAULT_CAP_PER_MINUTE = 4
ORIGIN_PRIORITY_DEFAULT_SHARE_DIVISOR = 2


def origin_fetch_priority_enabled() -> bool:
    """Kill switch for the origin-fetch priority (default on).

    Off restores the pre-2027-01-02 ordering exactly: the origin
    fetch is plain decode locally and ticket rank 1 globally.
    """
    raw = os.getenv("COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY")
    if raw is None:
        return True
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _origin_priority_cap_per_minute() -> int:
    raw = os.getenv(
        "COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_PER_MINUTE")
    try:
        cap = int(raw) if raw is not None and raw.strip() else \
            ORIGIN_PRIORITY_DEFAULT_CAP_PER_MINUTE
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_origin_priority_cap_invalid") from exc
    if not 1 <= cap <= 40:
        raise ValueError("rpc_origin_priority_cap_out_of_range")
    return cap


def _origin_priority_share_divisor() -> int:
    raw = os.getenv("COLLECTOR_RPC_LAUNCH_REPAIR_ORIGIN_PRIORITY_SHARE")
    try:
        divisor = int(raw) if raw is not None and raw.strip() else \
            ORIGIN_PRIORITY_DEFAULT_SHARE_DIVISOR
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_origin_priority_share_invalid") from exc
    if not 1 <= divisor <= 64:
        raise ValueError("rpc_origin_priority_share_out_of_range")
    return divisor

# Alchemy free-tier global gate (operator notice 2026-12-18 13:05 CET:
# first throughput rate-limit email, ~62k/3M monthly CU, so the limit
# hit was CU/second, not the monthly cap; no upgrade). Every Alchemy
# caller in this process -- holders, census, tiebreak getTransaction,
# witness getSlot, slot-coverage getBlock -- shares ONE canonical
# state regardless of the id/host spelling it arrived with, paced at
# most one request per ALCHEMY_MIN_INTERVAL_SECONDS and at most
# ALCHEMY_MAX_CU_PER_SECOND of declared CU cost: with the dearest
# known method at 40 CU that is <=8 CU/s sustained, far below the
# 300 CU/s free ceiling, and no two Alchemy requests can leave in a
# simultaneous burst. Env pacing may only slow Alchemy further.
ALCHEMY_PROVIDER_ID = "alchemy"
ALCHEMY_MIN_INTERVAL_SECONDS = 5.0
# Holder provider D (OrbitFlare free tier in production) pacing floor,
# in code like Alchemy's: Compose defaults _D to 5 s, but an env
# override or a process started outside Compose must not be able to
# pace D faster than the reviewed free-tier spacing. Env may only
# slow D further; this never raises any quota.
PROVIDER_D_MIN_INTERVAL_SECONDS = 5.0
ORBITFLARE_PROVIDER_ID = "orbitflare"
ALCHEMY_MAX_CU_PER_SECOND = 50.0
ALCHEMY_DEFAULT_CU_COST = 40
# 429 backoff: exponential per consecutive event, capped; a method
# that 429s (e.g. census getProgramAccounts) additionally gets its
# own longer circuit so it is not retried every hot cycle.
RATE_LIMIT_BACKOFF_CAP_SECONDS = 900.0
METHOD_COOLDOWN_BASE_SECONDS = 300.0
METHOD_COOLDOWN_CAP_SECONDS = 3600.0
RATE_LIMIT_STREAK_RESET_SECONDS = 3600.0


def canonical_provider_id(provider_id: str) -> str:
    """Collapse every Alchemy spelling to the one global gate state."""
    lowered = provider_id.strip().lower()
    if lowered == ALCHEMY_PROVIDER_ID or lowered.endswith(".alchemy.com") \
            or lowered == "alchemy.com":
        return ALCHEMY_PROVIDER_ID
    return provider_id


@dataclass
class ProviderRateState:
    lock: asyncio.Lock
    next_request_at: float = 0.0
    cooldown_until: float = 0.0
    # Decode callers currently waiting for (or holding) a slot. Background
    # callers check this counter without holding the lock so a decode caller
    # that is queued behind background work still jumps the queue.
    decode_waiters: int = 0
    evidence_waiters: int = 0
    waiters: deque = None
    scheduler_task: asyncio.Task | None = None
    decode_grants_since_background: int = 0
    # (granted_at, caller) for recent background grants; the fairness
    # window that decides which background caller goes next.
    background_grant_history: deque = None
    evidence_grant_history: deque = None
    hot_decode_grant_history: deque = None
    hot_signature_grant_history: deque = None
    # Starts saturated so the first hot evidence grant is immediate;
    # afterwards two other grants must land before the next one while
    # anyone else is waiting.
    other_grants_since_evidence: int = EVIDENCE_OTHER_GRANTS_BETWEEN
    hot_grants_since_other: int = 0
    origin_grant_history: deque = None
    # Starts saturated like other_grants_since_evidence: the first
    # origin grant under contention is immediate; afterwards the
    # share divisor bounds origin to <= 1/(1+divisor) of grants.
    other_grants_since_origin: int = ORIGIN_PRIORITY_DEFAULT_SHARE_DIVISOR
    caller_slot_grants: dict = None
    caller_wait_seconds_total: dict = None
    caller_wait_seconds_max: dict = None
    slot_grants: int = 0
    decode_slot_grants: int = 0
    evidence_slot_grants: int = 0
    background_slot_grants: int = 0
    deadline_expired: int = 0
    caller_deadline_expired: dict = None
    slot_wait_seconds_total: float = 0.0
    # Observational count of HTTP 429 responses recorded for this provider;
    # the evidence required before anyone lowers pacing. Reset with the
    # other slot counters by the diagnostics snapshot.
    rate_limit_429_events: int = 0
    consecutive_429_events: int = 0
    last_429_at: float = 0.0
    method_cooldown_until: dict = None
    method_429_events: dict = None
    # Cross-process (PostgreSQL) pacing observability: claims won,
    # time spent waiting for another process's slot/cooldown, and
    # fail-closed database errors.
    global_reservations: int = 0
    global_wait_seconds_total: float = 0.0
    global_pacing_failures: int = 0

    def __post_init__(self):
        if self.waiters is None:
            self.waiters = deque()
        if self.background_grant_history is None:
            self.background_grant_history = deque()
        if self.evidence_grant_history is None:
            self.evidence_grant_history = deque()
        if self.hot_decode_grant_history is None:
            self.hot_decode_grant_history = deque()
        if self.hot_signature_grant_history is None:
            self.hot_signature_grant_history = deque()
        if self.origin_grant_history is None:
            self.origin_grant_history = deque()
        if self.caller_deadline_expired is None:
            self.caller_deadline_expired = {}
        if self.caller_slot_grants is None:
            self.caller_slot_grants = {}
        if self.caller_wait_seconds_total is None:
            self.caller_wait_seconds_total = {}
        if self.caller_wait_seconds_max is None:
            self.caller_wait_seconds_max = {}
        if self.method_cooldown_until is None:
            self.method_cooldown_until = {}
        if self.method_429_events is None:
            self.method_429_events = {}


_PROVIDER_RATE_STATES: dict[str, ProviderRateState] = {}


def _provider_rate_state(provider_id: str) -> ProviderRateState:
    provider_id = canonical_provider_id(provider_id)
    state = _PROVIDER_RATE_STATES.get(provider_id)
    if state is None:
        state = ProviderRateState(asyncio.Lock())
        _PROVIDER_RATE_STATES[provider_id] = state
    return state


# --- Global (PostgreSQL) pacing -------------------------------------------
# One pool per process, wired at worker/api startup. ``None`` means the
# local limiter alone applies (tests, one-shot CLIs without a database);
# a configured pool that errors fails closed, never silently local-only.
_GLOBAL_PACING_POOL = None
_GLOBAL_COOLDOWN_TASKS: set = set()


def configure_global_rpc_pacing_pool(pool) -> None:
    """Wire (or clear, with ``None``) the shared PostgreSQL pacing pool."""
    global _GLOBAL_PACING_POOL
    if pool is not None and not callable(getattr(pool, "acquire", None)):
        raise ValueError("rpc_global_pacing_pool_invalid")
    _GLOBAL_PACING_POOL = pool


# Atomic claim-if-due: insert the provider row, or update it only when
# both the shared next slot and the shared 429 cooldown are due. The
# row lock serializes api vs collector; a losing claim returns how
# long to sleep before retrying instead of reserving a far-future
# slot, so contention can never build an unbounded reservation queue.
# Batch 12 ticket queue: cross-process priority with aging. The
# local scheduler orders inside one process, but api background
# could still win the shared claim ahead of collector hot decode
# purely by timing. Each global claim now takes a ticket; only
# the head ticket (effective rank = priority - 1 per 10 s waited,
# FIFO tiebreak) may claim the pacing row. Ceiling unchanged:
# tickets only order access to the same slot. Expired tickets
# (deadline passed or >120 s old) are reaped in the same statement
# so a crashed process cannot head-block the provider.
_GLOBAL_CLAIM_SQL = """
WITH reaped AS (
    DELETE FROM rpc_slot_tickets
    WHERE provider_id = $1 AND ticket_id <> $3
      AND ((deadline_at IS NOT NULL AND deadline_at <= now())
           OR enqueued_at < now() - interval '120 seconds')
    RETURNING ticket_id
), ticket AS (
    INSERT INTO rpc_slot_tickets
        (ticket_id, provider_id, priority_rank, caller, deadline_at)
    VALUES ($3, $1, $4, $5,
            now() + make_interval(secs => LEAST(120.0,
                COALESCE($6::double precision, 120.0))))
    ON CONFLICT (ticket_id) DO NOTHING
    RETURNING ticket_id
), head AS (
    -- WITH sub-statements share one snapshot: the just-inserted
    -- ticket is invisible to a plain SELECT, so union it in
    -- synthetically (dedupe keeps the persisted row on retries).
    SELECT ticket_id FROM (
        SELECT ticket_id, MIN(priority_rank) AS priority_rank,
               MIN(enqueued_at) AS enqueued_at,
               MIN(deadline_at) AS deadline_at
        FROM (
            SELECT ticket_id, priority_rank, enqueued_at, deadline_at
            FROM rpc_slot_tickets WHERE provider_id = $1
            UNION ALL
            SELECT $3, $4, now(),
                   now() + make_interval(secs => LEAST(120.0,
                       COALESCE($6::double precision, 120.0)))
        ) queued
        GROUP BY ticket_id
    ) deduped
    -- Batch 15: aging never crosses a class boundary. A
    -- background ticket aged 20 s used to reach effective rank
    -- 0 and beat fresh hot/evidence from another process by
    -- FIFO, undoing the local scheduler's class protection.
    ORDER BY GREATEST(priority_rank - 0.5, priority_rank
                 - FLOOR(EXTRACT(EPOCH FROM (now() - enqueued_at)) / 10.0)),
             -- Batch 17 EDF: inside the hot/evidence class the
             -- earliest deadline claims first; FIFO alone let a
             -- fresh 10 s ticket head-block a hot buy with 3 s of
             -- organic window left from the other process.
             (CASE WHEN priority_rank = 0 THEN deadline_at END)
                 ASC NULLS LAST,
             enqueued_at, ticket_id
    LIMIT 1
), claim AS (
    INSERT INTO rpc_provider_pacing (provider_id, next_request_at, updated_at)
    SELECT $1, now() + make_interval(secs => $2::double precision), now()
    WHERE EXISTS (SELECT 1 FROM head WHERE ticket_id = $3)
    ON CONFLICT (provider_id) DO UPDATE
        SET next_request_at =
                now() + make_interval(secs => $2::double precision),
            updated_at = now()
        WHERE GREATEST(rpc_provider_pacing.next_request_at,
                       rpc_provider_pacing.cooldown_until) <= now()
          AND EXISTS (SELECT 1 FROM head WHERE ticket_id = $3)
    RETURNING provider_id
)
SELECT EXISTS (SELECT 1 FROM claim) AS claimed,
       EXISTS (SELECT 1 FROM head WHERE ticket_id = $3) AS is_head,
       COALESCE((
           SELECT GREATEST(0, EXTRACT(EPOCH FROM (
               GREATEST(next_request_at, cooldown_until) - now())))
           FROM rpc_provider_pacing WHERE provider_id = $1
       ), 0) AS wait_seconds
"""

_GLOBAL_TICKET_DELETE_SQL = (
    "DELETE FROM rpc_slot_tickets WHERE ticket_id = $1")


def _ticket_priority_rank(priority: str, caller: str) -> int:
    if caller in HOT_ACTIVITY_CALLERS:
        return 0
    if caller == LAUNCH_REPAIR_ORIGIN_CALLER \
            and origin_fetch_priority_enabled():
        # Origin fetch of a live candidate joins the top class in
        # the cross-process queue. Inside rank 0 its real 45 s
        # deadline wins the batch-17 EDF ordering against the
        # 120 s default tickets, and the local per-minute cap
        # bounds how many such tickets this process can create.
        # Aging still never crosses class boundaries (batch 15),
        # so nothing else's rank changes.
        return 0
    return {EVIDENCE_PRIORITY: 0, DECODE_PRIORITY: 1}.get(priority, 2)


# Shared 429 cooldown: the streak is counted in the database so
# consecutive 429s seen by different processes still double the
# cooldown (capped like the local one); Retry-After/local delay is a
# floor, never a reduction, and an existing longer cooldown stands.
_GLOBAL_COOLDOWN_SQL = """
INSERT INTO rpc_provider_pacing (
    provider_id, cooldown_until, consecutive_429_events,
    last_429_at, updated_at)
VALUES ($1, now() + make_interval(secs => $2::double precision),
        1, now(), now())
ON CONFLICT (provider_id) DO UPDATE
    SET cooldown_until = GREATEST(
            rpc_provider_pacing.cooldown_until,
            now() + make_interval(secs => GREATEST(
                $2::double precision,
                LEAST(900.0, $3::double precision * power(2.0, LEAST(10,
                    (CASE WHEN rpc_provider_pacing.last_429_at IS NULL
                               OR rpc_provider_pacing.last_429_at
                                  < now() - interval '1 hour'
                          THEN 1
                          ELSE rpc_provider_pacing.consecutive_429_events + 1
                     END - 1)::double precision)))))),
        consecutive_429_events =
            CASE WHEN rpc_provider_pacing.last_429_at IS NULL
                      OR rpc_provider_pacing.last_429_at
                         < now() - interval '1 hour'
                 THEN 1
                 ELSE rpc_provider_pacing.consecutive_429_events + 1
            END,
        last_429_at = now(),
        updated_at = now()
"""


def _effective_interval_seconds(provider_id: str, cu_cost: int = 0) -> float:
    interval = _minimum_interval_seconds(provider_id)
    if canonical_provider_id(provider_id) == ALCHEMY_PROVIDER_ID:
        cost = cu_cost or ALCHEMY_DEFAULT_CU_COST
        interval = max(interval, cost / ALCHEMY_MAX_CU_PER_SECOND)
    return interval


async def _reserve_global_provider_slot(
    provider_id: str, *, interval: float, caller: str,
    deadline_at: float | None, state: ProviderRateState,
    priority: str = DEFAULT_PRIORITY,
) -> None:
    """Claim the shared slot after the local grant; fail closed on DB error."""
    pool = _GLOBAL_PACING_POOL
    if pool is None:
        return
    canonical = canonical_provider_id(provider_id)
    loop = asyncio.get_running_loop()
    ticket_id = uuid.uuid4().hex
    rank = _ticket_priority_rank(priority, caller)
    try:
        return await _reserve_global_ticket(
            pool, canonical, interval=interval, caller=caller,
            deadline_at=deadline_at, state=state,
            ticket_id=ticket_id, rank=rank)
    except BaseException:
        # Never leave a dead ticket head-blocking the provider.
        try:
            async with pool.acquire(
                    timeout=GLOBAL_PACING_DB_TIMEOUT_SECONDS) as conn:
                await conn.execute(
                    _GLOBAL_TICKET_DELETE_SQL, ticket_id,
                    timeout=GLOBAL_PACING_DB_TIMEOUT_SECONDS)
        except Exception:
            pass
        raise


async def _reserve_global_ticket(
    pool, canonical: str, *, interval: float, caller: str,
    deadline_at: float | None, state: ProviderRateState,
    ticket_id: str, rank: int,
) -> None:
    loop = asyncio.get_running_loop()
    for _attempt in range(10_000):
        remaining = None
        if deadline_at is not None:
            remaining = deadline_at - loop.time()
            if remaining <= 0:
                state.deadline_expired += 1
                state.caller_deadline_expired[caller] = (
                    state.caller_deadline_expired.get(caller, 0) + 1)
                raise TimeoutError("rpc_slot_deadline_expired")
        timeout = GLOBAL_PACING_DB_TIMEOUT_SECONDS
        if remaining is not None:
            timeout = min(timeout, remaining)
        try:
            async with pool.acquire(timeout=timeout) as conn:
                deadline_seconds = (
                    None if deadline_at is None
                    else max(0.0, deadline_at - loop.time()))
                row = await conn.fetchrow(
                    _GLOBAL_CLAIM_SQL, canonical, interval, ticket_id,
                    rank, caller, deadline_seconds, timeout=timeout)
            if row is None:
                raise ValueError("rpc_global_pacing_empty_result")
            claimed = bool(row["claimed"])
            is_head = bool(row["is_head"])
            wait = float(row["wait_seconds"])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            state.global_pacing_failures += 1
            LOG.warning(
                "rpc_global_pacing_unavailable provider_id=%s caller=%s "
                "error_type=%s", canonical, caller, type(exc).__name__)
            raise RuntimeError("rpc_global_pacing_unavailable") from exc
        if claimed:
            state.global_reservations += 1
            # Remove the granted ticket before sending so it cannot
            # head-block the next slot; failure is bounded by the
            # 120 s ticket expiry/reaper and must not lose the grant.
            try:
                async with pool.acquire(timeout=timeout) as conn:
                    await conn.execute(
                        _GLOBAL_TICKET_DELETE_SQL, ticket_id,
                        timeout=timeout)
            except Exception:
                state.global_pacing_failures += 1
            return
        if not math.isfinite(wait) or wait < 0:
            state.global_pacing_failures += 1
            raise RuntimeError("rpc_global_pacing_unavailable")
        if deadline_at is not None and loop.time() + wait > deadline_at:
            state.deadline_expired += 1
            state.caller_deadline_expired[caller] = (
                state.caller_deadline_expired.get(caller, 0) + 1)
            raise TimeoutError("rpc_slot_deadline_expired")
        # Sleep until the shared slot/cooldown is due, then re-claim.
        # Poll at most 0.5 s so ticket priority/aging/deadline are
        # re-judged. Batch 15: a non-head ticket with pacing due
        # read wait=0 and busy-polled the full claim SQL at ~1 ms
        # against the shared pool; floor non-head polls at 0.25 s.
        floor = 0.001 if is_head else 0.25
        sleep_for = min(max(wait, floor), 0.5)
        state.global_wait_seconds_total += sleep_for
        await asyncio.sleep(sleep_for)
    state.global_pacing_failures += 1
    raise RuntimeError("rpc_global_pacing_unavailable")


async def _persist_global_cooldown(
    pool, provider_id: str, delay: float, base: float,
) -> None:
    try:
        async with pool.acquire(
                timeout=GLOBAL_PACING_DB_TIMEOUT_SECONDS) as conn:
            await conn.execute(
                _GLOBAL_COOLDOWN_SQL, provider_id, delay, base,
                timeout=GLOBAL_PACING_DB_TIMEOUT_SECONDS)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        # The local cooldown already binds this process, and other
        # processes fail closed on their next claim while the DB is
        # unreachable, so a lost cooldown write cannot raise the rate.
        state = _PROVIDER_RATE_STATES.get(provider_id)
        if state is not None:
            state.global_pacing_failures += 1
        LOG.warning(
            "rpc_global_cooldown_persist_failed provider_id=%s "
            "error_type=%s", provider_id, type(exc).__name__)


def _schedule_global_cooldown(provider_id: str, delay: float, base: float) -> None:
    pool = _GLOBAL_PACING_POOL
    if pool is None:
        return
    task = asyncio.get_running_loop().create_task(
        _persist_global_cooldown(
            pool, canonical_provider_id(provider_id), delay, base))
    _GLOBAL_COOLDOWN_TASKS.add(task)
    task.add_done_callback(_GLOBAL_COOLDOWN_TASKS.discard)


def _normalize_provider_url(url: str) -> str:
    """Endpoint identity spelling: trimmed, no trailing slash.

    The same configured endpoint spelled with or without a trailing
    slash (``https://host`` vs ``https://host/``, ``.../v2/key`` vs
    ``.../v2/key/``) is one provider: an exact-string miss fell back
    to a hostname-keyed second limiter state and doubled that
    provider's pacing budget. Only the trailing slash is normalized;
    path and query (which may carry the key) stay case-sensitive.
    """
    normalized = url.strip()
    while normalized.endswith("/") and not normalized.endswith("://"):
        normalized = normalized[:-1]
    return normalized


def provider_id_for_url(url: str) -> str:
    """Resolve configured provider identity; use hostname only for unknown endpoints."""
    host = (urlparse(url).hostname or "").lower()
    if host == "alchemy.com" or host.endswith(".alchemy.com"):
        # Canonical even when the configured URL spelling differs
        # (trailing slash, rotated key): a hostname-keyed second
        # state would double the Alchemy rate.
        return ALCHEMY_PROVIDER_ID
    normalized = _normalize_provider_url(url)
    for suffix in ("A", "B", "C", "D"):
        configured = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "")
        if configured.strip() and _normalize_provider_url(configured) == normalized:
            return canonical_provider_id(
                os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", suffix.lower()).strip()
                or suffix.lower())
    return host or "unknown-provider"


def _minimum_interval_seconds(provider_id: str) -> float:
    """Resolve an optional per-provider interval, falling back to the shared default."""
    suffix = next((item for item in ("A", "B", "C", "D")
                   if os.getenv(f"SOLANA_PROVIDER_{item}_ID", "").strip() == provider_id), None)
    raw = os.getenv(f"COLLECTOR_RPC_MIN_INTERVAL_SECONDS_{suffix}") if suffix else None
    if raw is None:
        raw = os.getenv("COLLECTOR_RPC_MIN_INTERVAL_SECONDS",
                        str(DEFAULT_MIN_INTERVAL_SECONDS))
    try:
        interval = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_min_interval_invalid") from exc
    if not 0.05 <= interval <= 60.0:
        raise ValueError("rpc_min_interval_out_of_range")
    if canonical_provider_id(provider_id) == ALCHEMY_PROVIDER_ID:
        interval = max(interval, ALCHEMY_MIN_INTERVAL_SECONDS)
    # Provider D / OrbitFlare floor (see PROVIDER_D_MIN_INTERVAL_SECONDS):
    # the configured D id, the bare "d"/"orbitflare" spellings, and a D
    # whose kind is orbitflare all keep >=5 s spacing whatever env says.
    lowered = provider_id.strip().lower()
    d_kind = os.getenv("SOLANA_PROVIDER_D_KIND", "").strip().lower()
    if (suffix == "D" or lowered in ("d", ORBITFLARE_PROVIDER_ID)
            or (d_kind == ORBITFLARE_PROVIDER_ID
                and lowered == os.getenv(
                    "SOLANA_PROVIDER_D_ID", "").strip().lower()
                and lowered)):
        interval = max(interval, PROVIDER_D_MIN_INTERVAL_SECONDS)
    return interval


def _429_cooldown_seconds() -> float:
    raw = os.getenv("COLLECTOR_RPC_429_COOLDOWN_SECONDS",
                    str(DEFAULT_429_COOLDOWN_SECONDS))
    try:
        delay = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_429_cooldown_invalid") from exc
    if not 1.0 <= delay <= 3600.0:
        raise ValueError("rpc_429_cooldown_out_of_range")
    return delay


def _background_max_defer_seconds() -> float:
    raw = os.getenv("COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS",
                    str(DEFAULT_BACKGROUND_MAX_DEFER_SECONDS))
    try:
        defer = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_background_max_defer_invalid") from exc
    if not 0.0 <= defer <= 60.0:
        raise ValueError("rpc_background_max_defer_out_of_range")
    return defer


def _decode_background_ratio() -> int:
    raw = os.getenv("COLLECTOR_RPC_DECODE_BACKGROUND_RATIO",
                    str(DEFAULT_DECODE_BACKGROUND_RATIO))
    try:
        ratio = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_decode_background_ratio_invalid") from exc
    if not 1 <= ratio <= 16:
        raise ValueError("rpc_decode_background_ratio_out_of_range")
    return ratio


def validate_provider_rate_limit_config() -> None:
    """Validate shared and configured A/B/C/D pacing values before tasks start."""
    _minimum_interval_seconds("__unconfigured_provider__")
    for suffix in ("A", "B", "C", "D"):
        provider_id = os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", "").strip()
        if provider_id:
            _minimum_interval_seconds(provider_id)
    _429_cooldown_seconds()
    _background_max_defer_seconds()
    _decode_background_ratio()
    _origin_priority_cap_per_minute()
    _origin_priority_share_divisor()


def provider_rate_metrics_snapshot(reset: bool = False) -> list[dict]:
    """Return bounded in-memory slot/wait counters for periodic diagnostics."""
    now = asyncio.get_running_loop().time()
    result = []
    for provider_id, state in sorted(_PROVIDER_RATE_STATES.items()):
        interval = _minimum_interval_seconds(provider_id)
        result.append({
            "provider_id": provider_id,
            "slot_grants": state.slot_grants,
            "decode_slot_grants": state.decode_slot_grants,
            "evidence_slot_grants": state.evidence_slot_grants,
            "background_slot_grants": state.background_slot_grants,
            "deadline_expired": state.deadline_expired,
            "caller_deadline_expired": dict(sorted(state.caller_deadline_expired.items())),
            "slot_wait_seconds_total": round(state.slot_wait_seconds_total, 3),
            "decode_waiters": state.decode_waiters,
            "evidence_waiters": state.evidence_waiters,
            "cooldown_remaining_seconds": round(max(0.0, state.cooldown_until - now), 2),
            "minimum_interval_seconds": interval,
            "rate_limit_429_events": state.rate_limit_429_events,
            "caller_slot_grants": dict(sorted(state.caller_slot_grants.items())),
            "caller_wait_seconds_total": {
                k: round(v, 3) for k, v in sorted(
                    state.caller_wait_seconds_total.items())},
            "caller_wait_seconds_max": {
                k: round(v, 3) for k, v in sorted(
                    state.caller_wait_seconds_max.items())},
            # Hot activity share cap (30/min/provider) usage, so the
            # cap binding is observable in rpc_capacity (audit v2).
            "hot_decode_grants_last_60s": len(state.hot_decode_grant_history),
            "hot_decode_cap_per_minute": HOT_ACTIVITY_CAP_PER_MINUTE,
            # Origin-fetch priority usage (2027-01-02): grants in
            # the last 60 s against the cap, so a binding cap and
            # the class's deadline expiries (caller_deadline_
            # expired["launch_repair_decode"] above) are readable
            # from the same rpc_capacity line.
            "origin_priority_enabled": origin_fetch_priority_enabled(),
            "origin_priority_grants_last_60s": len(
                state.origin_grant_history),
            "origin_priority_cap_per_minute":
                _origin_priority_cap_per_minute(),
            "global_pacing_configured": _GLOBAL_PACING_POOL is not None,
            "global_reservations": state.global_reservations,
            "global_wait_seconds_total": round(
                state.global_wait_seconds_total, 3),
            "global_pacing_failures": state.global_pacing_failures,
            "decode_background_ratio": _decode_background_ratio(),
        })
        if reset:
            state.slot_grants = 0
            state.decode_slot_grants = 0
            state.evidence_slot_grants = 0
            state.background_slot_grants = 0
            state.deadline_expired = 0
            state.caller_deadline_expired.clear()
            state.slot_wait_seconds_total = 0.0
            state.rate_limit_429_events = 0
            state.caller_slot_grants.clear()
            state.caller_wait_seconds_total.clear()
            state.caller_wait_seconds_max.clear()
            state.global_reservations = 0
            state.global_wait_seconds_total = 0.0
            state.global_pacing_failures = 0
    return result



@dataclass
class _SlotWaiter:
    priority: str
    caller: str
    requested_at: float
    future: asyncio.Future
    cu_cost: int = 0
    method: str | None = None
    deadline_at: float | None = None


def _fairest_background(state: ProviderRateState,
                        background: list, now: float,
                        history: deque | None = None) -> _SlotWaiter:
    """Background waiter whose caller got fewest recent grants.

    FIFO within a caller and as tiebreak. Without this, background
    was pure FIFO across callers: a caller queueing many waiters at
    once (pump_fee_evidence) held every background turn while
    slot_coverage's single waiter aged behind the whole queue, so
    its effective batch was 1-1.5 slots/min instead of 4.
    """
    if history is None:
        history = state.background_grant_history
    cutoff = now - BACKGROUND_FAIRNESS_WINDOW_SECONDS
    while history and history[0][0] < cutoff:
        history.popleft()
    recent: dict[str, int] = {}
    for _granted_at, caller in history:
        recent[caller] = recent.get(caller, 0) + 1
    return min(
        background,
        key=lambda waiter: (
            recent.get(waiter.caller, 0)
            / BACKGROUND_CALLER_WEIGHTS.get(waiter.caller, 1.0),
            waiter.requested_at),
    )


def _origin_priority_waiter(state: ProviderRateState,
                            live: list, now: float) -> _SlotWaiter | None:
    """Oldest origin-fetch waiter when its bounded priority turn is due.

    Due only when the rolling per-minute cap has room AND at least
    the share divisor's worth of other grants landed since the last
    origin grant (the counter starts saturated, so the first origin
    grant under contention is immediate). Not due -> the waiter
    keeps its plain decode FIFO place below: the priority is a
    bounded boost inside the same ceiling, never a second queue
    that could starve or be starved.
    """
    if not origin_fetch_priority_enabled():
        return None
    origin_waiters = [
        w for w in live
        if w.priority == DECODE_PRIORITY
        and w.caller == LAUNCH_REPAIR_ORIGIN_CALLER]
    if not origin_waiters:
        return None
    while state.origin_grant_history and \
            state.origin_grant_history[0] < now - 60:
        state.origin_grant_history.popleft()
    if len(state.origin_grant_history) \
            >= _origin_priority_cap_per_minute():
        return None
    if state.other_grants_since_origin \
            < _origin_priority_share_divisor():
        return None
    return min(origin_waiters, key=lambda w: w.requested_at)


def _choose_waiter(state: ProviderRateState, now: float) -> _SlotWaiter | None:
    live = [waiter for waiter in state.waiters if not waiter.future.done()]
    if not live:
        return None
    decode_waiters = [w for w in live if w.priority == DECODE_PRIORITY]
    while state.hot_decode_grant_history and \
            state.hot_decode_grant_history[0] < now - 60:
        state.hot_decode_grant_history.popleft()
    # Batch 17 EDF: earliest deadline first among hot decode
    # waiters (age-derived deadlines, worker.hot_decode_deadline_
    # seconds); FIFO served a fresh signature while an older buy
    # expired in queue. No deadline sorts last, FIFO tiebreak.
    hot_waiters = [w for w in decode_waiters
                   if w.caller in HOT_DECODE_CALLERS]
    hot_decode = min(
        hot_waiters,
        key=lambda w: (w.deadline_at is None,
                       w.deadline_at or 0.0, w.requested_at),
        default=None)
    hot_within_cap = (
        hot_decode is not None
        and len(state.hot_decode_grant_history)
        < HOT_ACTIVITY_CAP_PER_MINUTE)
    while state.hot_signature_grant_history and \
            state.hot_signature_grant_history[0] < now - 60:
        state.hot_signature_grant_history.popleft()
    signature_capped = len(state.hot_signature_grant_history) >= 4
    nonhot_decode = next(
        (w for w in decode_waiters
         if w.caller not in HOT_DECODE_CALLERS
         and not (signature_capped
                  and w.caller == "hot_activity_signatures")), None)
    # Hard bounds (audit 2026-12-19): when hot is cap-blocked or
    # 6:1-blocked and anyone else waits, hot must not re-enter via
    # the generic decode fallback. Uncontended hot still proceeds.
    hot_blocked = hot_decode is not None and (
        not hot_within_cap
        or state.hot_grants_since_other >= HOT_ACTIVITY_GRANTS_PER_OTHER)
    decode = (nonhot_decode if hot_blocked
              else hot_decode if hot_within_cap
              else nonhot_decode)
    evidence_waiters = [w for w in live if w.priority == EVIDENCE_PRIORITY]
    # Priority-fee evidence completes before the pricing snapshot it
    # prices (2026-12-19): sampled_at starts at snapshot reception,
    # so granting the snapshot first made the quote wait a full
    # pacing interval for priority and miss the 1.5 s rugpull gate
    # (median served age 1,587 ms, only 12% <=1,500 ms). Same grants
    # and ceiling, only ordering inside evidence; aged evidence
    # below still jumps first so a snapshot cannot starve.
    priority_fee_waiters = [
        w for w in evidence_waiters if w.caller == "priority_fee"]
    evidence = (min(priority_fee_waiters or evidence_waiters,
                    key=lambda w: w.requested_at)
                if evidence_waiters else None)
    background_waiters = [w for w in live if w.priority == BACKGROUND_PRIORITY]
    background = (_fairest_background(state, background_waiters, now)
                  if background_waiters else None)
    # Background's ratio turn is guaranteed even against evidence:
    # evidence must not become a second way to starve it.
    aged_evidence = [
        w for w in evidence_waiters
        if now - w.requested_at >= EVIDENCE_MAX_WAIT_SECONDS]
    if aged_evidence:
        return min(aged_evidence, key=lambda w: w.requested_at)
    # Signature page keeps temporal priority (it starts the hot
    # cycle) without consuming the decode cap: treating it as
    # generic decode made it wait 16-19 s behind hot decodes and
    # stretched the cycle to ~30 s (production 2026-12-19).
    signature_waiter = next(
        (w for w in decode_waiters
         if w.caller == "hot_activity_signatures"), None)
    while state.hot_signature_grant_history and \
            state.hot_signature_grant_history[0] < now - 60:
        state.hot_signature_grant_history.popleft()
    # Batch 11 envelope: hard cap 4 signature pages/min/provider
    # (hot decode cap 30 + pages 4 <= 34 of the 40/min ceiling,
    # whatever the poll env says). Cap-blocked pages drop at
    # their 6 s deadline without consuming a grant.
    if signature_waiter is not None and \
            len(state.hot_signature_grant_history) < 4:
        return signature_waiter
    # Time-critical hot activity before non-aged evidence/background,
    # bounded 6:1 under contention so other classes keep their floor.
    if hot_within_cap and (
            (evidence is None and background is None)
            or state.hot_grants_since_other
            < HOT_ACTIVITY_GRANTS_PER_OTHER):
        return hot_decode
    if (background is not None and decode is not None
            and state.decode_grants_since_background
            >= _decode_background_ratio()):
        return background
    # Origin-fetch priority turn (2027-01-02): placed AFTER every
    # hard floor the displaced classes already had -- aged evidence
    # (pair completion), the signature page, hot decode, and
    # background's guaranteed ratio turn just above -- and BEFORE
    # the evidence share turn and the generic decode FIFO, the two
    # queues the origin fetch used to die behind. Origin grants
    # count as decode for the background ratio and as "other" for
    # the evidence share, so both floors keep accruing exactly as
    # with any other decode grant; evidence additionally keeps its
    # aged jump ahead of origin, so a starving evidence waiter
    # still completes first.
    origin = _origin_priority_waiter(state, live, now)
    if origin is not None:
        return origin
    # Hot evidence jumps decode/background so a dual-provider pair
    # samples inside the quorum slot window, share-bounded to one
    # grant per EVIDENCE_OTHER_GRANTS_BETWEEN other grants while
    # anyone else waits. Uncontended evidence is never delayed.
    if evidence is not None and (
            (decode is None and background is None)
            or state.other_grants_since_evidence
            >= EVIDENCE_OTHER_GRANTS_BETWEEN):
        return evidence
    if decode is not None:
        return decode
    if background is not None:
        return background
    if evidence is not None:
        return evidence
    # Only hot waits (possibly cap/6:1-blocked): uncontended, proceed
    # rather than idle the provider slot.
    return hot_decode


async def _run_slot_scheduler(provider_id: str, state: ProviderRateState) -> None:
    loop = asyncio.get_running_loop()
    try:
        while True:
            # Drop cancelled waiters before selecting; cancellation of one
            # caller must not consume a provider slot.
            while state.waiters and state.waiters[0].future.done():
                state.waiters.popleft()
            # Deadline-expired waiters are dropped before granting
            # (2026-12-22): stale work queued through a 429 cooldown
            # must not consume pacing. No grant is accounted.
            for waiter in list(state.waiters):
                if (waiter.deadline_at is not None
                        and loop.time() >= waiter.deadline_at
                        and not waiter.future.done()):
                    state.deadline_expired += 1
                    state.caller_deadline_expired[waiter.caller] = (
                        state.caller_deadline_expired.get(waiter.caller, 0) + 1)
                    waiter.future.set_exception(
                        TimeoutError("rpc_slot_deadline_expired"))
            state.waiters = deque(
                waiter for waiter in state.waiters if not waiter.future.done()
            )
            state.decode_waiters = sum(
                waiter.priority == DECODE_PRIORITY for waiter in state.waiters
            )
            state.evidence_waiters = sum(
                waiter.priority == EVIDENCE_PRIORITY
                for waiter in state.waiters)
            waiter = _choose_waiter(state, loop.time())
            if waiter is None:
                return
            wait = max(state.next_request_at, state.cooldown_until) - loop.time()
            if wait > 0:
                deadlines = [w.deadline_at for w in state.waiters
                             if w.deadline_at is not None]
                if deadlines:
                    wait = min(wait, max(0.0, min(deadlines) - loop.time()))
                await asyncio.sleep(wait)
                continue
            # Re-choose after sleeping: a decode caller may have arrived while
            # a background caller was selected, and a 429 may have extended
            # the cooldown. This is the priority inversion the old lock queue
            # could not avoid.
            waiter = _choose_waiter(state, loop.time())
            if waiter is None:
                return
            if max(state.next_request_at, state.cooldown_until) > loop.time():
                continue
            state.waiters.remove(waiter)
            interval = _minimum_interval_seconds(provider_id)
            if canonical_provider_id(provider_id) == ALCHEMY_PROVIDER_ID:
                cu_cost = waiter.cu_cost or ALCHEMY_DEFAULT_CU_COST
                interval = max(interval, cu_cost / ALCHEMY_MAX_CU_PER_SECOND)
            granted_at = loop.time()
            state.next_request_at = granted_at + interval
            state.slot_grants += 1
            state.slot_wait_seconds_total += max(0.0, granted_at - waiter.requested_at)
            state.caller_slot_grants[waiter.caller] = (
                state.caller_slot_grants.get(waiter.caller, 0) + 1
            )
            caller_wait = max(0.0, granted_at - waiter.requested_at)
            state.caller_wait_seconds_total[waiter.caller] = (
                state.caller_wait_seconds_total.get(waiter.caller, 0.0)
                + caller_wait)
            state.caller_wait_seconds_max[waiter.caller] = max(
                state.caller_wait_seconds_max.get(waiter.caller, 0.0),
                caller_wait)
            if waiter.caller in HOT_DECODE_CALLERS:
                state.hot_grants_since_other += 1
            else:
                state.hot_grants_since_other = 0
            if waiter.priority == DECODE_PRIORITY:
                if waiter.caller in HOT_DECODE_CALLERS:
                    state.hot_decode_grant_history.append(granted_at)
                if waiter.caller == "hot_activity_signatures":
                    state.hot_signature_grant_history.append(granted_at)
                if waiter.caller == LAUNCH_REPAIR_ORIGIN_CALLER \
                        and origin_fetch_priority_enabled():
                    state.origin_grant_history.append(granted_at)
                    state.other_grants_since_origin = 0
                else:
                    state.other_grants_since_origin += 1
                state.decode_slot_grants += 1
                state.decode_grants_since_background += 1
                state.other_grants_since_evidence += 1
            elif waiter.priority == EVIDENCE_PRIORITY:
                state.evidence_slot_grants += 1
                state.other_grants_since_evidence = 0
                state.other_grants_since_origin += 1
                state.evidence_grant_history.append(
                    (granted_at, waiter.caller))
            else:
                state.background_slot_grants += 1
                state.decode_grants_since_background = 0
                state.other_grants_since_evidence += 1
                state.other_grants_since_origin += 1
                state.background_grant_history.append(
                    (granted_at, waiter.caller))
            state.decode_waiters = sum(
                item.priority == DECODE_PRIORITY for item in state.waiters
                if not item.future.done()
            )
            state.evidence_waiters = sum(
                item.priority == EVIDENCE_PRIORITY for item in state.waiters
                if not item.future.done())
            if not waiter.future.done():
                waiter.future.set_result(None)
    finally:
        state.scheduler_task = None
        state.decode_waiters = sum(
            item.priority == DECODE_PRIORITY for item in state.waiters
            if not item.future.done()
        )
        state.evidence_waiters = sum(
            item.priority == EVIDENCE_PRIORITY for item in state.waiters
            if not item.future.done())
        # A waiter may have arrived just as the scheduler decided to exit.
        if any(not item.future.done() for item in state.waiters):
            state.scheduler_task = asyncio.create_task(
                _run_slot_scheduler(provider_id, state)
            )


async def wait_for_provider_slot(
    provider_id: str, priority: str = DEFAULT_PRIORITY, caller: str = "unknown",
    cu_cost: int = 0, method: str | None = None, aged: bool = False,
    deadline_seconds: float | None = None,
) -> None:
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    if priority not in PRIORITIES:
        raise ValueError("rpc_priority_unknown")
    if not _CALLER_RE.fullmatch(caller):
        raise ValueError("rpc_caller_invalid")
    if deadline_seconds is not None and (
            isinstance(deadline_seconds, bool)
            or not isinstance(deadline_seconds, (int, float))
            or not math.isfinite(deadline_seconds)
            or deadline_seconds <= 0):
        raise ValueError("rpc_deadline_invalid")
    # Validate deterministic config before queueing so invalid values fail
    # closed at the caller instead of inside the scheduler task.
    _minimum_interval_seconds(provider_id)
    _background_max_defer_seconds()
    _decode_background_ratio()
    state = _provider_rate_state(provider_id)
    loop = asyncio.get_running_loop()
    # An aligned re-read is the same logical operation that already
    # waited in this queue; born aged past the evidence bound it is
    # granted next instead of overshooting the slot it must match by
    # a whole queue wait (2026-12-18). Pacing ceiling unchanged.
    requested_at = loop.time() - (EVIDENCE_MAX_WAIT_SECONDS if aged else 0.0)
    waiter = _SlotWaiter(
        priority, caller, requested_at, loop.create_future(),
        cu_cost=max(0, int(cu_cost or 0)), method=method,
        deadline_at=(loop.time() + deadline_seconds
                     if deadline_seconds is not None else None))
    state.waiters.append(waiter)
    state.decode_waiters = sum(
        item.priority == DECODE_PRIORITY for item in state.waiters
        if not item.future.done()
    )
    state.evidence_waiters = sum(
        item.priority == EVIDENCE_PRIORITY for item in state.waiters
        if not item.future.done())
    if state.scheduler_task is None or state.scheduler_task.done():
        state.scheduler_task = asyncio.create_task(
            _run_slot_scheduler(provider_id, state)
        )
    try:
        await asyncio.shield(waiter.future)
    except asyncio.CancelledError:
        waiter.future.cancel()
        raise
    # Local ordering/priority is decided; the shared PostgreSQL claim
    # is what makes the ceiling global across api + collector. It
    # runs after the local slot so cross-process contention never
    # reorders this process's priority queue, and it fails closed.
    await _reserve_global_provider_slot(
        provider_id,
        interval=_effective_interval_seconds(provider_id, waiter.cu_cost),
        caller=caller, deadline_at=waiter.deadline_at, state=state,
        priority=priority)


def record_provider_rate_limit(
    provider_id: str, retry_after: str | None = None,
    method: str | None = None,
) -> float:
    """Record a 429: shared exponential cooldown plus a method circuit.

    Consecutive 429s double the shared cooldown (60 s base by
    default, capped at 900 s); the streak resets after an hour
    without one. When the method is named it also gets its own
    circuit (300 s doubling to 3600 s) so a method the free tier
    rejects is not retried every cycle while other methods recover
    sooner. Retry-After is honoured as a floor, never a reduction.
    """
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    base = _429_cooldown_seconds()
    state = _provider_rate_state(provider_id)
    now = asyncio.get_running_loop().time()
    if now - state.last_429_at > RATE_LIMIT_STREAK_RESET_SECONDS:
        state.consecutive_429_events = 0
    state.consecutive_429_events += 1
    state.last_429_at = now
    delay = min(
        RATE_LIMIT_BACKOFF_CAP_SECONDS,
        base * (2 ** (state.consecutive_429_events - 1)),
    )
    if retry_after:
        try:
            delay = max(delay, min(3600.0, float(retry_after)))
        except (TypeError, ValueError):
            pass
    state.rate_limit_429_events += 1
    state.cooldown_until = max(state.cooldown_until, now + delay)
    if method:
        events = state.method_429_events.get(method, 0) + 1
        state.method_429_events[method] = events
        method_delay = min(
            METHOD_COOLDOWN_CAP_SECONDS,
            METHOD_COOLDOWN_BASE_SECONDS * (2 ** (events - 1)),
        )
        state.method_cooldown_until[method] = max(
            state.method_cooldown_until.get(method, 0.0), now + method_delay)
    # Share the cooldown with every other process: their next global
    # claim observes cooldown_until and waits it out. Fire-and-forget
    # because this recorder is synchronous at every call site; the
    # local cooldown above already binds this process meanwhile.
    _schedule_global_cooldown(provider_id, delay, base)
    return delay


def provider_method_cooldown_remaining(
    provider_id: str, method: str,
) -> float:
    """Seconds left on a method's 429 circuit (0 when it may be called)."""
    state = _PROVIDER_RATE_STATES.get(canonical_provider_id(provider_id))
    if state is None:
        return 0.0
    return max(
        0.0,
        state.method_cooldown_until.get(method, 0.0)
        - asyncio.get_running_loop().time(),
    )


async def wait_for_rpc_url(
    url: str, priority: str = DEFAULT_PRIORITY, caller: str = "unknown",
    cu_cost: int = 0, method: str | None = None, aged: bool = False,
    deadline_seconds: float | None = None,
) -> str:
    provider_id = provider_id_for_url(url)
    await wait_for_provider_slot(
        provider_id, priority=priority, caller=caller,
        cu_cost=cu_cost, method=method, aged=aged,
        deadline_seconds=deadline_seconds)
    return provider_id


def record_rpc_rate_limit(
    url: str, retry_after: str | None = None, method: str | None = None,
) -> float:
    return record_provider_rate_limit(
        provider_id_for_url(url), retry_after, method=method)


def reset_provider_rate_limits_for_tests() -> None:
    _PROVIDER_RATE_STATES.clear()
    configure_global_rpc_pacing_pool(None)
    for task in list(_GLOBAL_COOLDOWN_TASKS):
        task.cancel()
