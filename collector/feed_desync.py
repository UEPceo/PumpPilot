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

FEEDS_SQL = """
SELECT provider_id, enabled, connected, integrity_blocked,
       last_heartbeat_at, last_slot
  FROM collector_feeds
 WHERE provider_id = ANY($1::text[])
"""

OPEN_EPISODE_SQL = """
SELECT id, started_at, cause, lagging_provider_id, shadow_provider_id,
       samples, shadow_ready_samples, max_slot_dispersion,
       last_slot_dispersion
  FROM provider_desync_episodes
 WHERE ended_at IS NULL
 ORDER BY started_at DESC
 LIMIT 1
"""

INSERT_EPISODE_SQL = """
INSERT INTO provider_desync_episodes
    (started_at, cause, lagging_provider_id, shadow_provider_id,
     samples, shadow_ready_samples, max_slot_dispersion,
     last_slot_dispersion, lagging_last_slot, healthy_last_slot)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
RETURNING id
"""

UPDATE_EPISODE_SQL = """
UPDATE provider_desync_episodes
   SET samples = $2, shadow_ready_samples = $3,
       max_slot_dispersion = $4, last_slot_dispersion = $5,
       lagging_provider_id = $6, shadow_provider_id = $7,
       lagging_last_slot = $8, healthy_last_slot = $9,
       updated_at = now()
 WHERE id = $1
"""

CLOSE_EPISODE_SQL = """
UPDATE provider_desync_episodes
   SET ended_at = $2, samples = $3, shadow_ready_samples = $4,
       max_slot_dispersion = $5, last_slot_dispersion = $6,
       updated_at = now()
 WHERE id = $1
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


@dataclass(frozen=True)
class FeedSample:
    """One classified look at the configured provider pair."""

    observed_at: datetime
    pair_healthy: bool
    cause: str
    dispersion: int | None
    slots: tuple[tuple[str, int | None], ...]
    individually_healthy: tuple[str, ...]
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
        lagging_provider_id=lagging,
        shadow_provider_id=shadow_provider,
        shadow_would_be_ready=shadow_provider is not None)


def plan_episode_write(
    open_episode: Mapping[str, Any] | None, sample: FeedSample,
) -> tuple[str, dict[str, Any]]:
    """Pure episode state machine: (action, fields) for one sample.

    Actions: "none" (healthy, nothing open), "open", "update",
    "close". The episode keeps its opening cause: an episode is one
    continuous pair failure, however its flavour evolves.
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
        return "close", {
            "id": open_episode["id"],
            "ended_at": sample.observed_at,
            "samples": open_episode["samples"],
            "shadow_ready_samples": open_episode["shadow_ready_samples"],
            "max_slot_dispersion": open_episode["max_slot_dispersion"],
            "last_slot_dispersion": open_episode["last_slot_dispersion"],
        }
    shadow_tick = 1 if sample.shadow_would_be_ready else 0
    if open_episode is None:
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
        }
    max_dispersion = open_episode["max_slot_dispersion"]
    if sample.dispersion is not None:
        max_dispersion = (
            sample.dispersion if max_dispersion is None
            else max(max_dispersion, sample.dispersion))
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
    }


async def feed_desync_cycle(conn, provider_ids, *, now: datetime) -> str:
    """One instrumentation cycle on an acquired connection.

    Returns the episode action taken ("none"/"open"/"update"/"close")
    so callers and tests can observe the effect without log scraping.
    """
    feeds = await conn.fetch(FEEDS_SQL, list(provider_ids))
    sample = classify_feed_sample(
        [dict(row) for row in feeds], provider_ids, now=now)
    open_episode = await conn.fetchrow(OPEN_EPISODE_SQL)
    action, fields = plan_episode_write(
        dict(open_episode) if open_episode is not None else None, sample)
    if action == "open":
        await conn.execute(
            INSERT_EPISODE_SQL,
            fields["started_at"], fields["cause"],
            fields["lagging_provider_id"], fields["shadow_provider_id"],
            fields["samples"], fields["shadow_ready_samples"],
            fields["max_slot_dispersion"], fields["last_slot_dispersion"],
            fields["lagging_last_slot"], fields["healthy_last_slot"])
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
            fields["lagging_last_slot"], fields["healthy_last_slot"])
    elif action == "close":
        await conn.execute(
            CLOSE_EPISODE_SQL,
            fields["id"], fields["ended_at"], fields["samples"],
            fields["shadow_ready_samples"], fields["max_slot_dispersion"],
            fields["last_slot_dispersion"])
        LOG.warning(
            "feed_desync_episode_closed episode_id=%s samples=%s "
            "shadow_ready_samples=%s",
            fields["id"], fields["samples"],
            fields["shadow_ready_samples"])
    return action


async def feed_desync_loop(pool, *, cycle_seconds: float) -> None:
    """Episode instrumentation loop; never decides anything.

    A failed cycle is logged and the loop continues: this observer
    must never take the collector down, and a gap in the episode
    record is visible as missing samples, never fabricated.
    """
    provider_ids = configured_provider_ids()
    LOG.warning(
        "feed_desync_started cycle_seconds=%s providers=%s "
        "shadow_only=true authorizes=false",
        cycle_seconds, provider_ids)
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
                        now=datetime.now(timezone.utc))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # observer must not kill the worker
            LOG.warning(
                "feed_desync_cycle_failed error=%s", type(exc).__name__)
        await asyncio.sleep(cycle_seconds)
