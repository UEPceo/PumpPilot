"""Provider-pair desync episodes: instrumentation + single-feed shadow.

Why this exists (2026-12-28): solana-public's subscription service
delivered slots ~8.500 behind its own HTTP head for hours while
publicnode stayed exact. The pair gate (``provider_pair``: both feeds
fresh AND slot dispersion <= 32) correctly held readiness false --
the bot stayed closed, as designed -- but nothing durable recorded
the episode: its duration, its cause, which provider lagged, or how
long a hypothetical single-healthy-feed mode would have been ready.
Deciding anything about degraded operation without that data would
be guessing; this module collects the data.

What it does:

- One cheap read per cycle (default 60 s) of the two configured A/B
  rows of ``collector_feeds`` -- a two-row table -- classified with
  the canonical rules in ``provider_pair`` (the per-row health rule
  is imported, not reimplemented, so the shadow can never drift from
  the rule it shadows).
- Maintains ``provider_desync_episodes`` (migration 170): an episode
  opens when the pair stops being healthy, is updated in place while
  it lasts (one UPDATE per cycle, only while an episode is open or
  transitioning; a healthy pair with no open episode writes nothing),
  and closes when the pair is healthy again. Each episode records
  the cause (``slot_dispersion`` / ``feed_unhealthy`` /
  ``pair_unprovable``), the lagging provider, the peak and last
  dispersion, per-provider slots, and the shadow counters below.

The shadow (design: docs/FEED_DESYNC_DEGRADED_MODE.md): while the
pair gate fails, the episode counts a ``shadow_ready_samples`` tick
for every cycle where one *individually* healthy feed (connected,
not integrity-blocked, fresh heartbeat) holds the strictly highest
valid slot, and names it in ``shadow_provider_id``. That feed is
the one a single-feed degraded mode would have lived on -- in the
2026-12-28 failure both heartbeats were fresh and only the leader
was a sane single feed. The counterfactual is measured, persisted,
and never executed. ``shadow_authorizes`` is pinned FALSE by a
database CHECK, no code path reads these tables to decide anything,
and readiness, quorum (2-of-2) and the 32-slot bound are untouched.
Any future activation is an operator decision on accumulated
episode data, under the promotion discipline of RELAXED_SHADOW.

Cost accounting: one indexed SELECT per cycle on a two-row table,
zero writes in the healthy steady state, one UPDATE per cycle
during an episode. No RPC calls of any kind.

Micro-regime degraded mode (operator decision 2026-12-29,
``COLLECTOR_FEED_DEGRADED_MICRO_ENABLED``, default off; migration
173): the bounded variant of the design in
docs/FEED_DESYNC_DEGRADED_MODE.md. While an episode stays inside
the micro envelope -- cause ``slot_dispersion``, max dispersion
<= 64 slots (2x the pair bound), total duration <= 10 min, one
unique shadow feed for >= 5 consecutive cycles, and no integrity
block on either feed in the whole episode -- the episode row marks
``degraded_active`` so the API can prepare PAPER *observation*
readiness from the single shadow feed. That is the only effect:
``shadow_authorizes`` stays pinned FALSE, the 2-of-2 evidence
quorum (candidate evidence, confirmations, execution evidence,
holder quorum) is untouched, and no single-feed observation feeds
an authorization. Every exit is permanent for the episode
(``degraded_barred``): pair recovery closes the episode, and
dispersion > 64, duration > 10 min, any integrity block, loss or
change of the shadow feed, or a frozen shadow slot (>= 3 cycles
without advance) end the mode at once. An episode that ever leaves
the envelope is reclassified as collapse for degraded purposes and
can never enter. At close, an episode that lived in degraded gets
a reconciliation verdict (``degraded_reconciliation``) contrasting
the shadow feed's last in-episode slot against the recovered
pair's slots.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import os
from typing import Any, Mapping, Sequence

from .provider_pair import (
    MAX_PAIR_SLOT_DISPERSION,
    _feed_row_healthy,
    configured_provider_ids,
    pair_slot_dispersion,
)

LOG = logging.getLogger(__name__)

DEFAULT_CYCLE_SECONDS = 60.0
MIN_CYCLE_SECONDS = 15.0
MAX_CYCLE_SECONDS = 600.0

CAUSE_HEALTHY = "healthy"
CAUSE_SLOT_DISPERSION = "slot_dispersion"
CAUSE_FEED_UNHEALTHY = "feed_unhealthy"
CAUSE_PAIR_UNPROVABLE = "pair_unprovable"

# Micro-regime degraded envelope (docs/FEED_DESYNC_DEGRADED_MODE.md,
# bounded micro proposal; operator activation 2026-12-29). Values
# are the document's, fixed in code like the 720 h retention: an
# episode is micro only while its dispersion stays within 2x the
# pair bound and its total duration within 10 min; entry needs the
# unique shadow feed sustained for 5 consecutive cycles; a shadow
# slot that does not advance for 3 consecutive cycles is frozen.
DEGRADED_MICRO_MAX_SLOT_DISPERSION = 2 * MAX_PAIR_SLOT_DISPERSION
DEGRADED_MICRO_ENTRY_CYCLES = 5
DEGRADED_MICRO_MAX_EPISODE_SECONDS = 600.0
DEGRADED_MICRO_SLOT_FREEZE_CYCLES = 3
# The API trusts a persisted degraded_active only while the episode
# row is fresh: the loop updates it every cycle, so 2.5 cycles of
# silence means the writer is gone and readiness fails closed.
DEGRADED_STATE_MAX_AGE_SECONDS = 150.0
# Reconciliation tolerance: the recovered pair confirms the single
# feed's last position within the pair's own agreement bound.
RECONCILIATION_SLOT_TOLERANCE = MAX_PAIR_SLOT_DISPERSION

DEGRADED_EXIT_PAIR_RECOVERED = "pair_recovered"
DEGRADED_EXIT_DISPERSION = "dispersion_over_limit"
DEGRADED_EXIT_DURATION = "episode_over_duration"
DEGRADED_EXIT_SHADOW_LOST = "shadow_lost"
DEGRADED_EXIT_SHADOW_CHANGED = "shadow_changed"
DEGRADED_EXIT_SHADOW_FROZEN = "shadow_slot_frozen"
DEGRADED_EXIT_SHADOW_INTEGRITY = "shadow_integrity_block"
DEGRADED_EXIT_INTEGRITY_SEEN = "integrity_block_seen"
DEGRADED_EXIT_MODE_DISABLED = "mode_disabled"
DEGRADED_BARRED_INTEGRITY = "integrity_block_seen"

FEEDS_SQL = """
SELECT provider_id, enabled, connected, integrity_blocked,
       last_heartbeat_at, last_slot
  FROM collector_feeds
 WHERE provider_id = ANY($1::text[])
"""

OPEN_EPISODE_SQL = """
SELECT id, started_at, cause, lagging_provider_id, shadow_provider_id,
       samples, shadow_ready_samples, max_slot_dispersion,
       last_slot_dispersion,
       degraded_active, degraded_provider_id, degraded_entered_at,
       degraded_exited_at, degraded_exit_reason, degraded_barred,
       degraded_barred_reason, degraded_cycles, degraded_shadow_streak,
       degraded_last_shadow_slot, degraded_frozen_cycles,
       degraded_reconciliation
  FROM provider_desync_episodes
 WHERE ended_at IS NULL
 ORDER BY started_at DESC
 LIMIT 1
"""

INSERT_EPISODE_SQL = """
INSERT INTO provider_desync_episodes
    (started_at, cause, lagging_provider_id, shadow_provider_id,
     samples, shadow_ready_samples, max_slot_dispersion,
     last_slot_dispersion, lagging_last_slot, healthy_last_slot,
     degraded_barred, degraded_barred_reason, degraded_shadow_streak,
     degraded_last_shadow_slot)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
RETURNING id
"""

UPDATE_EPISODE_SQL = """
UPDATE provider_desync_episodes
   SET samples = $2, shadow_ready_samples = $3,
       max_slot_dispersion = $4, last_slot_dispersion = $5,
       lagging_provider_id = $6, shadow_provider_id = $7,
       lagging_last_slot = $8, healthy_last_slot = $9,
       degraded_active = $10, degraded_provider_id = $11,
       degraded_entered_at = $12, degraded_exited_at = $13,
       degraded_exit_reason = $14, degraded_barred = $15,
       degraded_barred_reason = $16, degraded_cycles = $17,
       degraded_shadow_streak = $18, degraded_last_shadow_slot = $19,
       degraded_frozen_cycles = $20,
       updated_at = now()
 WHERE id = $1
"""

CLOSE_EPISODE_SQL = """
UPDATE provider_desync_episodes
   SET ended_at = $2, samples = $3, shadow_ready_samples = $4,
       max_slot_dispersion = $5, last_slot_dispersion = $6,
       degraded_active = $7, degraded_exited_at = $8,
       degraded_exit_reason = $9, degraded_reconciliation = $10,
       updated_at = now()
 WHERE id = $1
"""

DEGRADED_STATE_SQL = """
SELECT id, degraded_provider_id, degraded_entered_at, updated_at
  FROM provider_desync_episodes
 WHERE ended_at IS NULL AND degraded_active IS TRUE
 ORDER BY started_at DESC
 LIMIT 1
"""


def load_feed_desync_config(environ: dict | None = None):
    """Env config, fail-closed like the other collector loops.

    Returns (enabled, cycle_seconds). Default off; the operator
    enables it as a deployment step, like the perps collector.
    """
    env = environ or os.environ
    raw = env.get("COLLECTOR_FEED_DESYNC_ENABLED", "false").strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("feed_desync_enabled_invalid")
    enabled = raw in {"true", "1"}
    try:
        cycle = float(env.get(
            "COLLECTOR_FEED_DESYNC_CYCLE_SECONDS",
            str(DEFAULT_CYCLE_SECONDS)))
    except ValueError:
        raise RuntimeError("feed_desync_cycle_seconds_invalid") from None
    if not MIN_CYCLE_SECONDS <= cycle <= MAX_CYCLE_SECONDS:
        raise RuntimeError("feed_desync_cycle_seconds_out_of_range")
    return enabled, cycle


def load_feed_degraded_micro_enabled(environ: dict | None = None) -> bool:
    """Micro-regime degraded switch, fail-closed like the loop's own.

    Default off. The operator turned it on 2026-12-29 for the
    bounded micro regime only; the state machine in this module
    enforces the envelope regardless of the switch.
    """
    env = environ or os.environ
    raw = env.get(
        "COLLECTOR_FEED_DEGRADED_MICRO_ENABLED", "false").strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("feed_degraded_micro_enabled_invalid")
    return raw in {"true", "1"}


@dataclass(frozen=True)
class FeedSample:
    """One classified look at the configured provider pair."""

    observed_at: datetime
    pair_healthy: bool
    cause: str
    dispersion: int | None
    slots: tuple[tuple[str, int | None], ...]
    individually_healthy: tuple[str, ...]
    integrity_blocked_ids: tuple[str, ...]
    lagging_provider_id: str | None
    shadow_provider_id: str | None
    shadow_would_be_ready: bool


def classify_feed_sample(
    feeds: Sequence[Mapping[str, Any]],
    provider_ids: Sequence[str],
    *,
    now: datetime,
    max_age_seconds: int = 30,
) -> FeedSample:
    """Classify the pair with provider_pair's canonical rules.

    Pair health is exactly ``provider_pair``'s verdict (both rows
    individually healthy AND dispersion provable and <= 32). The
    shadow fields use per-row health only: the counterfactual is
    "this one feed alone was fine while the pair gate failed".
    """
    rows: dict[str, Mapping[str, Any]] = {}
    for row in feeds:
        row = dict(row) if not isinstance(row, dict) else row
        if row.get("provider_id") in set(provider_ids):
            rows[row["provider_id"]] = row
    slots = tuple(
        (provider_id, rows.get(provider_id, {}).get("last_slot")
         if isinstance(rows.get(provider_id, {}).get("last_slot"), int)
         and not isinstance(rows.get(provider_id, {}).get("last_slot"), bool)
         else None)
        for provider_id in provider_ids
    )
    slot_by_id = dict(slots)
    individually_healthy = tuple(
        provider_id for provider_id in provider_ids
        if provider_id in rows and _feed_row_healthy(
            rows[provider_id], now=now, max_age_seconds=max_age_seconds)
    )
    integrity_blocked_ids = tuple(
        provider_id for provider_id in provider_ids
        if provider_id in rows
        and rows[provider_id].get("integrity_blocked") is True
    )
    dispersion = pair_slot_dispersion(feeds, provider_ids)
    pair_healthy = (
        len(provider_ids) == 2
        and set(individually_healthy) == set(provider_ids)
        and dispersion is not None
        and dispersion <= MAX_PAIR_SLOT_DISPERSION
    )
    if pair_healthy:
        return FeedSample(
            observed_at=now, pair_healthy=True, cause=CAUSE_HEALTHY,
            dispersion=dispersion, slots=slots,
            individually_healthy=individually_healthy,
            integrity_blocked_ids=integrity_blocked_ids,
            lagging_provider_id=None, shadow_provider_id=None,
            shadow_would_be_ready=False)
    if dispersion is not None and dispersion > MAX_PAIR_SLOT_DISPERSION:
        cause = CAUSE_SLOT_DISPERSION
        lagging = min(
            provider_ids,
            key=lambda pid: slot_by_id.get(pid)
            if slot_by_id.get(pid) is not None else float("inf"))
    elif len(individually_healthy) == 1:
        cause = CAUSE_FEED_UNHEALTHY
        lagging = next(
            pid for pid in provider_ids if pid not in individually_healthy)
    elif dispersion is None:
        cause = CAUSE_PAIR_UNPROVABLE
        lagging = None
    else:
        # Dispersion fine but at least one row individually unhealthy
        # (stale heartbeat / disconnected / integrity-blocked).
        cause = CAUSE_FEED_UNHEALTHY
        unhealthy = [
            pid for pid in provider_ids if pid not in individually_healthy]
        lagging = unhealthy[0] if len(unhealthy) == 1 else None
    # Shadow rule: the degraded mode would have lived on the one
    # individually healthy feed holding the strictly highest valid
    # slot. Tonight's failure is the second case below: both rows
    # heartbeat-fresh, one subscription stream thousands of slots
    # behind -- the leader is the only sane single feed. A tie or no
    # valid slot at all means no counterfactual readiness.
    shadow_provider = None
    healthy_with_slots = [
        pid for pid in individually_healthy
        if slot_by_id.get(pid) is not None]
    if healthy_with_slots:
        top_slot = max(slot_by_id[pid] for pid in healthy_with_slots)
        leaders = [
            pid for pid in healthy_with_slots
            if slot_by_id[pid] == top_slot]
        if len(leaders) == 1:
            shadow_provider = leaders[0]
    return FeedSample(
        observed_at=now, pair_healthy=False, cause=cause,
        dispersion=dispersion, slots=slots,
        individually_healthy=individually_healthy,
        integrity_blocked_ids=integrity_blocked_ids,
        lagging_provider_id=lagging,
        shadow_provider_id=shadow_provider,
        shadow_would_be_ready=shadow_provider is not None)


_DEGRADED_DEFAULTS: dict[str, Any] = {
    "degraded_active": False,
    "degraded_provider_id": None,
    "degraded_entered_at": None,
    "degraded_exited_at": None,
    "degraded_exit_reason": None,
    "degraded_barred": False,
    "degraded_barred_reason": None,
    "degraded_cycles": 0,
    "degraded_shadow_streak": 0,
    "degraded_last_shadow_slot": None,
    "degraded_frozen_cycles": 0,
    "degraded_reconciliation": None,
}


def _degraded_prev(
    open_episode: Mapping[str, Any] | None,
) -> dict[str, Any]:
    if open_episode is None:
        return dict(_DEGRADED_DEFAULTS)
    return {key: open_episode.get(key, default)
            for key, default in _DEGRADED_DEFAULTS.items()}


def _plan_degraded_unhealthy(
    prev: dict[str, Any],
    open_episode: Mapping[str, Any] | None,
    sample: FeedSample,
    *,
    enabled: bool,
    episode_cause: str,
    episode_started_at: datetime,
    max_dispersion: int | None,
) -> tuple[dict[str, Any], tuple[str, str] | None]:
    """One unhealthy cycle of the micro-degraded state machine.

    Pure: returns (degraded fields, event), event being None,
    ("entered", provider) or ("exited", reason). The envelope is
    the document's: entry only inside the micro regime, every exit
    permanent for the episode, and leaving the envelope bars the
    episode (reclassified as collapse for degraded purposes).
    """
    fields = dict(prev)
    event: tuple[str, str] | None = None
    now = sample.observed_at
    age_seconds = (now - episode_started_at).total_seconds()
    slot_by_id = dict(sample.slots)
    integrity_now = bool(sample.integrity_blocked_ids)

    if not enabled:
        if fields["degraded_active"]:
            fields["degraded_active"] = False
            fields["degraded_exited_at"] = now
            fields["degraded_exit_reason"] = DEGRADED_EXIT_MODE_DISABLED
            event = ("exited", DEGRADED_EXIT_MODE_DISABLED)
        return fields, event

    # Envelope breaches bar the episode permanently; first reason
    # recorded wins, so the record keeps the original cause.
    barred_reason = None
    if integrity_now:
        barred_reason = DEGRADED_BARRED_INTEGRITY
    elif (max_dispersion is not None
          and max_dispersion > DEGRADED_MICRO_MAX_SLOT_DISPERSION):
        barred_reason = DEGRADED_EXIT_DISPERSION
    elif age_seconds > DEGRADED_MICRO_MAX_EPISODE_SECONDS:
        barred_reason = DEGRADED_EXIT_DURATION
    if barred_reason is not None and not fields["degraded_barred"]:
        fields["degraded_barred"] = True
        fields["degraded_barred_reason"] = barred_reason

    if fields["degraded_active"]:
        provider = fields["degraded_provider_id"]
        shadow_slot = slot_by_id.get(provider)
        exit_reason = None
        if provider in sample.integrity_blocked_ids:
            exit_reason = DEGRADED_EXIT_SHADOW_INTEGRITY
        elif integrity_now:
            exit_reason = DEGRADED_EXIT_INTEGRITY_SEEN
        elif sample.dispersion is None:
            # The micro envelope is a dispersion claim; unprovable
            # dispersion cannot sustain it.
            exit_reason = DEGRADED_EXIT_SHADOW_LOST
        elif sample.dispersion > DEGRADED_MICRO_MAX_SLOT_DISPERSION:
            exit_reason = DEGRADED_EXIT_DISPERSION
        elif age_seconds > DEGRADED_MICRO_MAX_EPISODE_SECONDS:
            exit_reason = DEGRADED_EXIT_DURATION
        elif not sample.shadow_would_be_ready:
            exit_reason = DEGRADED_EXIT_SHADOW_LOST
        elif sample.shadow_provider_id != provider:
            exit_reason = DEGRADED_EXIT_SHADOW_CHANGED
        else:
            frozen = (
                fields["degraded_frozen_cycles"] + 1
                if shadow_slot is not None
                and fields["degraded_last_shadow_slot"] is not None
                and shadow_slot <= fields["degraded_last_shadow_slot"]
                else 0)
            fields["degraded_frozen_cycles"] = frozen
            if frozen >= DEGRADED_MICRO_SLOT_FREEZE_CYCLES:
                exit_reason = DEGRADED_EXIT_SHADOW_FROZEN
        if exit_reason is None:
            fields["degraded_cycles"] += 1
            if shadow_slot is not None:
                fields["degraded_last_shadow_slot"] = shadow_slot
        else:
            fields["degraded_active"] = False
            fields["degraded_exited_at"] = now
            fields["degraded_exit_reason"] = exit_reason
            if not fields["degraded_barred"]:
                fields["degraded_barred"] = True
                fields["degraded_barred_reason"] = exit_reason
            event = ("exited", exit_reason)
        return fields, event

    if (fields["degraded_entered_at"] is not None
            or fields["degraded_barred"]):
        # Entered once and left, or barred: permanent for this
        # episode; the fields carry through unchanged.
        return fields, event

    # Not entered yet: track the consecutive unique-shadow streak.
    prev_shadow = (
        open_episode.get("shadow_provider_id")
        if open_episode is not None else None)
    if (sample.shadow_would_be_ready
            and sample.shadow_provider_id is not None):
        if prev_shadow == sample.shadow_provider_id:
            fields["degraded_shadow_streak"] += 1
        else:
            fields["degraded_shadow_streak"] = 1
        fields["degraded_last_shadow_slot"] = slot_by_id.get(
            sample.shadow_provider_id)
    else:
        fields["degraded_shadow_streak"] = 0
    if (
        episode_cause == CAUSE_SLOT_DISPERSION
        and fields["degraded_shadow_streak"] >= DEGRADED_MICRO_ENTRY_CYCLES
        and sample.dispersion is not None
        and sample.dispersion <= DEGRADED_MICRO_MAX_SLOT_DISPERSION
        and (max_dispersion is None
             or max_dispersion <= DEGRADED_MICRO_MAX_SLOT_DISPERSION)
        and age_seconds <= DEGRADED_MICRO_MAX_EPISODE_SECONDS
        and not integrity_now
    ):
        fields["degraded_active"] = True
        fields["degraded_provider_id"] = sample.shadow_provider_id
        fields["degraded_entered_at"] = now
        fields["degraded_exited_at"] = None
        fields["degraded_exit_reason"] = None
        fields["degraded_cycles"] = 1
        fields["degraded_frozen_cycles"] = 0
        fields["degraded_last_shadow_slot"] = slot_by_id.get(
            sample.shadow_provider_id)
        event = ("entered", sample.shadow_provider_id)
    return fields, event


def _degraded_reconciliation(
    prev: dict[str, Any], sample: FeedSample,
) -> str | None:
    """Verdict for an episode that lived in degraded, at recovery.

    Confirmed when the recovered pair confirms the shadow feed's
    last in-episode position within the pair bound: the other
    provider, once caught up, reports a slot within
    RECONCILIATION_SLOT_TOLERANCE of the shadow feed's last slot,
    and the shadow feed's own slot did not regress materially
    across the boundary. Missing slots are unprovable; a mismatch
    is diverged and invalidates the episode for future promotion.
    """
    if prev["degraded_entered_at"] is None:
        return prev["degraded_reconciliation"]
    if prev["degraded_reconciliation"] is not None:
        return prev["degraded_reconciliation"]
    provider = prev["degraded_provider_id"]
    last_shadow_slot = prev["degraded_last_shadow_slot"]
    slot_by_id = dict(sample.slots)
    shadow_now = slot_by_id.get(provider) if provider else None
    others = [slot for pid, slot in sample.slots if pid != provider]
    other_now = others[0] if len(others) == 1 else None
    if last_shadow_slot is None or shadow_now is None or other_now is None:
        return "unprovable"
    if shadow_now < last_shadow_slot - RECONCILIATION_SLOT_TOLERANCE:
        return "diverged"
    if abs(other_now - last_shadow_slot) > RECONCILIATION_SLOT_TOLERANCE:
        return "diverged"
    return "confirmed"


def plan_episode_write(
    open_episode: Mapping[str, Any] | None, sample: FeedSample,
    *, degraded_micro_enabled: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Pure episode state machine: (action, fields) for one sample.

    Actions: "none" (healthy, nothing open), "open", "update",
    "close". The episode keeps its opening cause: an episode is one
    continuous pair failure, however its flavour evolves. The
    degraded fields ride along under their own keys, plus a
    ``_degraded_event`` marker the caller pops for logging.
    """
    slot_by_id = dict(sample.slots)
    lagging_slot = (
        slot_by_id.get(sample.lagging_provider_id)
        if sample.lagging_provider_id else None)
    healthy_slot = (
        slot_by_id.get(sample.shadow_provider_id)
        if sample.shadow_provider_id else None)
    if healthy_slot is None and sample.slots:
        known = [slot for _pid, slot in sample.slots if slot is not None]
        healthy_slot = max(known) if known else None
    if sample.pair_healthy:
        if open_episode is None:
            return "none", {}
        prev = _degraded_prev(open_episode)
        degraded_event = None
        degraded_exited_at = prev["degraded_exited_at"]
        degraded_exit_reason = prev["degraded_exit_reason"]
        if prev["degraded_active"]:
            degraded_exited_at = sample.observed_at
            degraded_exit_reason = DEGRADED_EXIT_PAIR_RECOVERED
            degraded_event = ("exited", DEGRADED_EXIT_PAIR_RECOVERED)
        return "close", {
            "id": open_episode["id"],
            "ended_at": sample.observed_at,
            "samples": open_episode["samples"],
            "shadow_ready_samples": open_episode["shadow_ready_samples"],
            "max_slot_dispersion": open_episode["max_slot_dispersion"],
            "last_slot_dispersion": open_episode["last_slot_dispersion"],
            "degraded_active": False,
            "degraded_exited_at": degraded_exited_at,
            "degraded_exit_reason": degraded_exit_reason,
            "degraded_reconciliation": _degraded_reconciliation(
                prev, sample),
            "_degraded_event": degraded_event,
        }
    shadow_tick = 1 if sample.shadow_would_be_ready else 0
    if open_episode is None:
        degraded, degraded_event = _plan_degraded_unhealthy(
            _degraded_prev(None), None, sample,
            enabled=degraded_micro_enabled,
            episode_cause=sample.cause,
            episode_started_at=sample.observed_at,
            max_dispersion=sample.dispersion)
        return "open", {
            "started_at": sample.observed_at,
            "cause": sample.cause,
            "lagging_provider_id": sample.lagging_provider_id,
            "shadow_provider_id": sample.shadow_provider_id,
            "samples": 1,
            "shadow_ready_samples": shadow_tick,
            "max_slot_dispersion": sample.dispersion,
            "last_slot_dispersion": sample.dispersion,
            "lagging_last_slot": lagging_slot,
            "healthy_last_slot": healthy_slot,
            "degraded_barred": degraded["degraded_barred"],
            "degraded_barred_reason": degraded["degraded_barred_reason"],
            "degraded_shadow_streak": degraded["degraded_shadow_streak"],
            "degraded_last_shadow_slot":
                degraded["degraded_last_shadow_slot"],
            "_degraded_event": degraded_event,
        }
    max_dispersion = open_episode["max_slot_dispersion"]
    if sample.dispersion is not None:
        max_dispersion = (
            sample.dispersion if max_dispersion is None
            else max(max_dispersion, sample.dispersion))
    degraded, degraded_event = _plan_degraded_unhealthy(
        _degraded_prev(open_episode), open_episode, sample,
        enabled=degraded_micro_enabled,
        episode_cause=open_episode["cause"],
        episode_started_at=open_episode["started_at"],
        max_dispersion=max_dispersion)
    return "update", {
        "id": open_episode["id"],
        "samples": open_episode["samples"] + 1,
        "shadow_ready_samples":
            open_episode["shadow_ready_samples"] + shadow_tick,
        "max_slot_dispersion": max_dispersion,
        "last_slot_dispersion": sample.dispersion,
        "lagging_provider_id": sample.lagging_provider_id,
        "shadow_provider_id": sample.shadow_provider_id,
        "lagging_last_slot": lagging_slot,
        "healthy_last_slot": healthy_slot,
        "degraded_active": degraded["degraded_active"],
        "degraded_provider_id": degraded["degraded_provider_id"],
        "degraded_entered_at": degraded["degraded_entered_at"],
        "degraded_exited_at": degraded["degraded_exited_at"],
        "degraded_exit_reason": degraded["degraded_exit_reason"],
        "degraded_barred": degraded["degraded_barred"],
        "degraded_barred_reason": degraded["degraded_barred_reason"],
        "degraded_cycles": degraded["degraded_cycles"],
        "degraded_shadow_streak": degraded["degraded_shadow_streak"],
        "degraded_last_shadow_slot": degraded["degraded_last_shadow_slot"],
        "degraded_frozen_cycles": degraded["degraded_frozen_cycles"],
        "_degraded_event": degraded_event,
    }


async def feed_desync_cycle(
    conn, provider_ids, *, now: datetime,
    degraded_micro_enabled: bool = False,
) -> str:
    """One instrumentation cycle on an acquired connection.

    Returns the episode action taken ("none"/"open"/"update"/"close")
    so callers and tests can observe the effect without log scraping.
    Degraded-micro transitions are logged as they are persisted.
    """
    feeds = await conn.fetch(FEEDS_SQL, list(provider_ids))
    sample = classify_feed_sample(
        [dict(row) for row in feeds], provider_ids, now=now)
    open_episode = await conn.fetchrow(OPEN_EPISODE_SQL)
    action, fields = plan_episode_write(
        dict(open_episode) if open_episode is not None else None, sample,
        degraded_micro_enabled=degraded_micro_enabled)
    degraded_event = fields.pop("_degraded_event", None)
    episode_id = fields.get("id")
    if action == "open":
        episode_id = await conn.fetchval(
            INSERT_EPISODE_SQL,
            fields["started_at"], fields["cause"],
            fields["lagging_provider_id"], fields["shadow_provider_id"],
            fields["samples"], fields["shadow_ready_samples"],
            fields["max_slot_dispersion"], fields["last_slot_dispersion"],
            fields["lagging_last_slot"], fields["healthy_last_slot"],
            fields["degraded_barred"], fields["degraded_barred_reason"],
            fields["degraded_shadow_streak"],
            fields["degraded_last_shadow_slot"])
        LOG.warning(
            "feed_desync_episode_opened cause=%s lagging=%s shadow=%s "
            "dispersion=%s shadow_only=true authorizes=false",
            fields["cause"], fields["lagging_provider_id"],
            fields["shadow_provider_id"], fields["last_slot_dispersion"])
    elif action == "update":
        await conn.execute(
            UPDATE_EPISODE_SQL,
            fields["id"], fields["samples"], fields["shadow_ready_samples"],
            fields["max_slot_dispersion"], fields["last_slot_dispersion"],
            fields["lagging_provider_id"], fields["shadow_provider_id"],
            fields["lagging_last_slot"], fields["healthy_last_slot"],
            fields["degraded_active"], fields["degraded_provider_id"],
            fields["degraded_entered_at"], fields["degraded_exited_at"],
            fields["degraded_exit_reason"], fields["degraded_barred"],
            fields["degraded_barred_reason"], fields["degraded_cycles"],
            fields["degraded_shadow_streak"],
            fields["degraded_last_shadow_slot"],
            fields["degraded_frozen_cycles"])
    elif action == "close":
        await conn.execute(
            CLOSE_EPISODE_SQL,
            fields["id"], fields["ended_at"], fields["samples"],
            fields["shadow_ready_samples"], fields["max_slot_dispersion"],
            fields["last_slot_dispersion"], fields["degraded_active"],
            fields["degraded_exited_at"], fields["degraded_exit_reason"],
            fields["degraded_reconciliation"])
        LOG.warning(
            "feed_desync_episode_closed episode_id=%s samples=%s "
            "shadow_ready_samples=%s degraded_reconciliation=%s",
            fields["id"], fields["samples"],
            fields["shadow_ready_samples"],
            fields["degraded_reconciliation"])
    if degraded_event is not None:
        kind, detail = degraded_event
        if kind == "entered":
            LOG.warning(
                "feed_degraded_micro_entered episode_id=%s provider=%s "
                "dispersion=%s scope=observation_readiness_only "
                "authorizes_evidence=false",
                episode_id, detail, fields.get("last_slot_dispersion"))
        else:
            LOG.warning(
                "feed_degraded_micro_exited episode_id=%s reason=%s",
                episode_id, detail)
    return action


async def read_degraded_micro_state(
    conn, *, now: datetime,
    max_age_seconds: float = DEGRADED_STATE_MAX_AGE_SECONDS,
) -> dict[str, Any]:
    """Current micro-degraded state for the readiness surface.

    Active only while an open episode row carries degraded_active
    with a fresh ``updated_at``: the loop rewrites the row every
    cycle, so a stale row means the writer is gone and the state
    fails closed. This is the one read the degraded mode exists
    for; it prepares observation readiness and authorizes no
    evidence.
    """
    inactive: dict[str, Any] = {
        "active": False, "provider_id": None,
        "episode_id": None, "entered_at": None}
    row = await conn.fetchrow(DEGRADED_STATE_SQL)
    if row is None:
        return inactive
    row = dict(row) if not isinstance(row, dict) else row
    provider_id = row.get("degraded_provider_id")
    updated_at = row.get("updated_at")
    if (not provider_id or not isinstance(updated_at, datetime)
            or updated_at.tzinfo is None):
        return inactive
    age_seconds = (now - updated_at).total_seconds()
    if age_seconds < -30 or age_seconds > max_age_seconds:
        return inactive
    return {
        "active": True, "provider_id": provider_id,
        "episode_id": row.get("id"),
        "entered_at": row.get("degraded_entered_at")}


async def feed_desync_loop(
    pool, *, cycle_seconds: float, degraded_micro_enabled: bool = False,
) -> None:
    """Episode instrumentation loop.

    With the micro-degraded switch off this loop decides nothing,
    exactly as before. With it on, the loop additionally runs the
    bounded micro state machine whose only consumer is PAPER
    observation readiness; it never decides evidence or execution.

    A failed cycle is logged and the loop continues: this observer
    must never take the collector down, and a gap in the episode
    record is visible as missing samples, never fabricated.
    """
    provider_ids = configured_provider_ids()
    LOG.warning(
        "feed_desync_started cycle_seconds=%s providers=%s "
        "shadow_only=true authorizes=false degraded_micro=%s",
        cycle_seconds, provider_ids, degraded_micro_enabled)
    if len(provider_ids) != 2:
        LOG.error(
            "feed_desync_pair_not_configured; loop inert "
            "(no quorum change, instrumentation only)")
    while True:
        try:
            if len(provider_ids) == 2:
                async with pool.acquire() as conn:
                    await feed_desync_cycle(
                        conn, provider_ids,
                        now=datetime.now(timezone.utc),
                        degraded_micro_enabled=degraded_micro_enabled)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # observer must not kill the worker
            LOG.warning(
                "feed_desync_cycle_failed error=%s", type(exc).__name__)
        await asyncio.sleep(cycle_seconds)
