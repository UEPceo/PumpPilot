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
"""
from __future__ import annotations

import asyncio
import math
import os
import re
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
_CALLER_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")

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
    # Starts saturated so the first hot evidence grant is immediate;
    # afterwards two other grants must land before the next one while
    # anyone else is waiting.
    other_grants_since_evidence: int = EVIDENCE_OTHER_GRANTS_BETWEEN
    hot_grants_since_other: int = 0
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

    def __post_init__(self):
        if self.waiters is None:
            self.waiters = deque()
        if self.background_grant_history is None:
            self.background_grant_history = deque()
        if self.evidence_grant_history is None:
            self.evidence_grant_history = deque()
        if self.hot_decode_grant_history is None:
            self.hot_decode_grant_history = deque()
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


def provider_id_for_url(url: str) -> str:
    """Resolve configured provider identity; use hostname only for unknown endpoints."""
    host = (urlparse(url).hostname or "").lower()
    if host == "alchemy.com" or host.endswith(".alchemy.com"):
        # Canonical even when the configured URL spelling differs
        # (trailing slash, rotated key): a hostname-keyed second
        # state would double the Alchemy rate.
        return ALCHEMY_PROVIDER_ID
    for suffix in ("A", "B", "C", "D"):
        configured = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        if configured and configured == url:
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
        key=lambda waiter: (recent.get(waiter.caller, 0),
                            waiter.requested_at),
    )


def _choose_waiter(state: ProviderRateState, now: float) -> _SlotWaiter | None:
    live = [waiter for waiter in state.waiters if not waiter.future.done()]
    if not live:
        return None
    decode_waiters = [w for w in live if w.priority == DECODE_PRIORITY]
    while state.hot_decode_grant_history and \
            state.hot_decode_grant_history[0] < now - 60:
        state.hot_decode_grant_history.popleft()
    hot_decode = next(
        (w for w in decode_waiters if w.caller in HOT_DECODE_CALLERS),
        None)
    hot_within_cap = (
        hot_decode is not None
        and len(state.hot_decode_grant_history)
        < HOT_ACTIVITY_CAP_PER_MINUTE)
    nonhot_decode = next(
        (w for w in decode_waiters
         if w.caller not in HOT_DECODE_CALLERS), None)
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
    if signature_waiter is not None:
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
                state.decode_slot_grants += 1
                state.decode_grants_since_background += 1
                state.other_grants_since_evidence += 1
            elif waiter.priority == EVIDENCE_PRIORITY:
                state.evidence_slot_grants += 1
                state.other_grants_since_evidence = 0
                state.evidence_grant_history.append(
                    (granted_at, waiter.caller))
            else:
                state.background_slot_grants += 1
                state.decode_grants_since_background = 0
                state.other_grants_since_evidence += 1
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
