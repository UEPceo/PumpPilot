"""Persistent, paper-only Solana observation worker.

Requires two independent RPC providers and a pre-applied PostgreSQL migration.
Raw logs are durably inserted before getTransaction or instruction decoding.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import hashlib
import random
import re
import signal
import uuid
import time
from collections.abc import Callable, Coroutine
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import aiohttp
import asyncpg
import websockets

from .decoder import DECODER_VERSION, SUPPORTED_RELATIONS, b58encode, decode_transaction, load_registry
from .publicnode_yellowstone import (
    ConfirmedSignatureConflictTracker,
    fallback_notification_from_yellowstone,
    ProcessedSignalCache,
    load_publicnode_yellowstone_config,
    matching_program_ids,
    notification_from_yellowstone,
    publicnode_yellowstone_updates,
    transaction_to_rpc_json,
    validate_publicnode_provider_binding,
)
from .balance_deltas import QUOTE_MINTS, extract_event_balance_deltas
from .demand_shadow import shadow_floors
from .onchain_flows import classify_capital_flow_event
from .onchain_transfers import decode_direct_transfers
from .pump_trade_events import (
    persist_trade_events, queue_bounded_trade_events_enabled,
    trade_events_enabled,
)
from .curve_market_observations import curve_market_observation_loop
from .graduated_shadow import (
    UNIVERSE_SNAPSHOT_MAX_AGE_MINUTES,
    graduated_shadow_enabled, graduated_shadow_loop, min_volume_h1_usd,
)
from .reception_attribution import (
    M3_CLAIM_SQL, M3_CLAIM_SQL_NO_WATCHLIST,
    attribution_rows as reception_attribution_rows,
    m3_claim_enabled, persist_attribution_rows, prune_attributions,
    reception_attribution_enabled, watchlist_table_present,
)
from .graduated_shadow_outcomes import (
    graduated_shadow_outcomes_enabled, graduated_shadow_outcomes_loop,
)
from .strategy_quality import monitor_loop
from .graduated_watchlist import (
    graduated_watchlist_enabled, graduated_watchlist_loop,
)
from .candidate_discovery import (
    ACTIVITY_BUYS_M5_SQL, COVERAGE_COMPLETE_EXISTS_SQL,
    EXCLUDED_QUOTE_MINTS,
    KNOWN_IRRECOVERABLE_SQL, KNOWN_NONQUOTABLE_EXISTS_SQL,
    MATURITY_CANDLES_1M, MATURITY_NEAR_CANDLES_1M,
    QUOTABLE_EXISTS_SQL, demand_flow_lateral_sql, discovery_loop,
    emit_candidate_wakeup, emit_trade_event_wakeup, maturity_reachable_sql,
    near_gate_sql,
)
from .database_url_guard import validated_database_url
from .launch_checkpoints import run_with_pool as launch_checkpoint_loop
from .slot_coverage import run_with_pool as slot_coverage_loop
from .market_observer import run_with_pool as market_observer_loop

from .pumpfun_readonly import pumpfun_readonly_loop, validate_readonly_config
from .pumpfun_curve_quotes import (
    quote_loop as pump_curve_quote_loop,
    validate_quote_size_config as validate_pump_curve_quote_size_config,
)
from .mint_authorities import observe_mint_with_quorum
from .holder_samples import observe_holder_sample_external
from .jupiter_route_quotes import (
    quote_loop as jupiter_quote_loop,
    validate_quote_size_config as validate_jupiter_quote_size_config,
)
from .pumpswap_quotes import (
    pumpswap_quote_loop,
    validate_quote_size_config as validate_pumpswap_quote_size_config,
)
from .derived_retention import (
    derived_retention_loop,
    derived_retention_policy_from_env,
)
from .raw_payload_policy import stored_payload
from .raw_retention import (
    pending_expiry_settings_from_env,
    retention_loop,
    retention_policy_from_env,
    retention_settings_from_env,
)
from .migrate import assert_required_schema
from .provider_pair import (
    TIEBREAKER_ENDPOINT_LABEL,
    configured_holder_provider_ids,
    configured_holder_providers,
    configured_provider_ids,
    configured_tiebreaker_id,
)
from .yellowstone_stream_metrics import YELLOWSTONE_STREAM_METRICS, YellowstoneStreamWindow
from .jito_region_probe import load_jito_region_probe_config, probe_jito_regions
from .perps_collector import (
    load_perps_collector_config, perps_collector_loop,
)
from .perps_shadow import load_perps_shadow_config, perps_shadow_loop
from .feed_desync import (
    feed_desync_loop, load_feed_degraded_micro_enabled,
    load_feed_desync_config,
)
from .jito_experiment_collector import (
    jito_experiment_scheduler_loop,
    load_jito_experiment_scheduler_config,
)
from .jito_tip_policy import (
    fetch_jito_tip_floor,
    load_jito_tip_floor_probe_config,
    persist_jito_tip_floor_snapshot,
)
from .tiebreaker_cu_usage import make_db_cu_recorder
from .alchemy_tiebreak import resolve_decode_dispute, set_cu_recorder
from .decode_config import (
    load_decode_throughput_config, validate_collector_commitment)
from .provider_b_block_hydration import (
    block_hydration_metrics_snapshot as _block_hydration_metrics_snapshot,
    fetch_block_transaction as _fetch_block_transaction,
    load_block_hydration_config,
)
from .rpc_rate_limit import (
    wait_for_provider_slot as _wait_for_provider_slot,
    record_provider_rate_limit as _record_provider_rate_limit,
    provider_rate_metrics_snapshot as _provider_rate_metrics_snapshot,
    validate_provider_rate_limit_config as _validate_provider_rate_limit_config,
    configure_global_rpc_pacing_pool as _configure_global_rpc_pacing_pool,
)

def _read_host_boot_id() -> str | None:
    try:
        with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as handle:
            value = handle.read().strip()
            return value or None
    except OSError:
        return None


def _read_time_namespace_id() -> str | None:
    try:
        return os.readlink("/proc/self/ns/time")
    except OSError:
        return None


HOST_BOOT_ID = _read_host_boot_id()
HOST_TIME_NAMESPACE_ID = _read_time_namespace_id()

LOG = logging.getLogger("pumppilot.collector")
COMMITMENT = validate_collector_commitment(
    os.getenv("COLLECTOR_COMMITMENT", "confirmed"))
# Decode throughput levers, range-validated fail-closed (defaults 2/200/120
# unchanged; see collector/decode_config.py and docs/COLLECTOR_RPC_CAPACITY.md).
_DECODE_THROUGHPUT = load_decode_throughput_config()
MAX_HTTP_CONCURRENCY = _DECODE_THROUGHPUT.max_http_concurrency
MAX_PENDING_DECODE = _DECODE_THROUGHPUT.max_pending_decode
DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS = (
    _DECODE_THROUGHPUT.decode_queue_freshness_max_age_seconds
)
DECODE_QUEUE_FRESH_PER_OLDEST = _DECODE_THROUGHPUT.decode_queue_fresh_per_oldest
HTTP_TIMEOUT_SECONDS = float(os.getenv("COLLECTOR_HTTP_TIMEOUT_SECONDS", "8"))
COLLECTOR_RUN_SECONDS = int(os.getenv("COLLECTOR_RUN_SECONDS", "0"))
# 2026-12-19: 180 s drain meant every deploy left ~3 min without a
# collector (background loops kept the saturated queue from draining).
# Queued rows are already persisted as pending and recovered by the
# retry loop, so a short drain loses nothing.
SHUTDOWN_GRACE_SECONDS = float(os.getenv("COLLECTOR_SHUTDOWN_GRACE_SECONDS", "25"))
# Backoff before the background-task supervisor recreates a task that failed.
BACKGROUND_TASK_RESTART_DELAY_SECONDS = float(
    os.getenv("COLLECTOR_TASK_RESTART_DELAY_SECONDS", "5")
)
PENDING_RETRY_BATCH_SIZE = int(os.getenv("COLLECTOR_PENDING_RETRY_BATCH_SIZE", "20"))
PENDING_RETRY_INTERVAL_SECONDS = float(os.getenv("COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS", "15"))
PENDING_RETRY_MAX_CONSECUTIVE_YIELDS = int(os.getenv("COLLECTOR_PENDING_RETRY_MAX_CONSECUTIVE_YIELDS", "3"))
PENDING_RETRY_QUEUE_HIGH_WATERMARK = float(os.getenv("COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK", "0.60"))
PENDING_RETRY_QUEUE_LOW_WATERMARK = float(os.getenv("COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK", "0.25"))
PENDING_MAX_AGE_SECONDS = int(os.getenv("COLLECTOR_PENDING_MAX_AGE_SECONDS", "900"))
# Batch 58: fresh-create claim phase sizing. Bounded and
# yield-exempt like the coverage-pair and hot-sibling phases;
# validated with the rest of the pending-retry configuration.
# 2026-12-29 (latency block, objective 1; census proposal P-1 taken
# on its own gate): claimed create-evidence rows waited p50 151 s /
# p90 430 s for a first claim and the phase claimed its 6-row cap in
# every cycle -- saturated, not idle -- so the cap doubles to 12.
# Same gates, same 300 s window; the extra claims are carved out of
# the shared decode budget the general claim's last tier would have
# spent on generic rows.
FRESH_CREATE_CLAIM_BATCH = int(os.getenv("COLLECTOR_FRESH_CREATE_CLAIM_BATCH", "12"))
FRESH_CREATE_CLAIM_WINDOW_SECONDS = int(os.getenv("COLLECTOR_FRESH_CREATE_CLAIM_WINDOW_SECONDS", "300"))
FRESH_CREATE_CLAIM_PREFILTER = int(os.getenv("COLLECTOR_FRESH_CREATE_CLAIM_PREFILTER", "1200"))
# Batch 61: reception attribution index + M3-guided claim phase
# sizing. The claim batch is carved out of the general claim's
# budget in unpaused cycles and yield-exempt (bounded, like the
# coverage/fresh-create phases) under backpressure; validated
# with the rest of the pending-retry configuration.
M3_CLAIM_BATCH = int(os.getenv("COLLECTOR_M3_CLAIM_BATCH", "6"))
M3_CLAIM_WINDOW_SECONDS = int(os.getenv("COLLECTOR_M3_CLAIM_WINDOW_SECONDS", "900"))
M3_CLAIM_PREFILTER = int(os.getenv("COLLECTOR_M3_CLAIM_PREFILTER", "1200"))
RECEPTION_ATTRIBUTION_RETENTION_HOURS = int(os.getenv("COLLECTOR_RECEPTION_ATTRIBUTION_RETENTION_HOURS", "48"))
GET_TRANSACTION_MAX_ATTEMPTS = max(1, min(3, int(os.getenv("COLLECTOR_GET_TRANSACTION_MAX_ATTEMPTS", "2"))))
# Provider-B getBlock hydration (rebuild of draft #450): disabled by default,
# fail-closed config. When enabled, provider B's decode view may come from one
# bounded getBlock per slot instead of one getTransaction per signature; any
# doubt falls back to getTransaction. See docs/COLLECTOR_RPC_CAPACITY.md.
_BLOCK_HYDRATION_CONFIG = load_block_hydration_config()
RECONNECT_MAX_SECONDS = 30
# A slotNotification a few slots below the high-water mark is normal on a
# public RPC: reconnects land on a different load-balanced backend node, and
# a skipped slot or a minor fork choice can report a tip behind the max ever
# seen. Latching integrity on ANY backwards step (the old behaviour) blocked
# both providers on 1- and 5-slot regressions that carried no fork evidence.
# Only a deficit larger than the tolerance latches. 32 matches the slot-spread
# the rest of the collector already treats as agreement (mint-authority
# quorum, reconcile max_slot_gap). A real fork still latches, and dual-provider
# agreement gates still apply to the data itself; this only stops the
# heartbeat from crying wolf.
SLOT_REGRESSION_TOLERANCE_SLOTS = max(
    0, min(256, int(os.getenv("COLLECTOR_SLOT_REGRESSION_TOLERANCE_SLOTS", "32")))
)
PROVIDER_IDLE_TIMEOUT_SECONDS = max(15, float(os.getenv("COLLECTOR_PROVIDER_IDLE_TIMEOUT_SECONDS", "30")) )
# A provider can keep sending slot heartbeats while its logsSubscribe stream
# goes silent: observed on publicnode, hours with zero logs while heartbeats
# stayed at 0 s and provider_pair_healthy still passed it (it checks
# connected/blocked/heartbeat only, never log delivery). The quorum then has
# data from a single provider in practice. After this long without any
# logsNotification, force a reconnect: re-subscribing revives log flow.
PROVIDER_LOG_STALENESS_SECONDS = max(
    60.0, float(os.getenv("COLLECTOR_PROVIDER_LOG_STALENESS_SECONDS", "300"))
)
# Mirror image (2026-12-21): a provider can keep sending logs while its
# slotSubscribe stream goes silent. The idle timeout never fires (every
# log resets it) and the log watchdog above is satisfied, so the slot
# heartbeat froze for 17+ minutes with connected=true, slot dispersion
# grew past 3,400 slots and dual_feeds_healthy stayed false until the
# collector was restarted by hand. Slot notifications normally arrive
# every ~400 ms and feed health already requires a heartbeat <=30 s
# old, so after this long without one, force a reconnect:
# re-subscribing revives slot flow.
PROVIDER_SLOT_STALENESS_SECONDS = max(
    15.0, float(os.getenv("COLLECTOR_PROVIDER_SLOT_STALENESS_SECONDS", "30"))
)
TOKEN_RISK_REFRESH_SECONDS = max(30, int(os.getenv("TOKEN_RISK_REFRESH_SECONDS", "180")))
# Authority/holder evidence must be <=120 s old at the adapter. A cycle
# that sleeps the full refresh interval *after* spending ~45 s of
# background RPC grants has a ~105 s period, and a 90 s due threshold
# then quantizes re-selection to every other cycle, so samples age past
# 120 s between refreshes. Bound the cycle period to 90 s and mark
# evidence due at 55 s: a due hot mint is re-selected on the next cycle
# and its replacement sample lands while the previous one is still
# inside the freshness window. RPC spend stays bounded by the due
# threshold (2 hot mints x 3 grants/provider per ~90 s), not by the
# polling period.
TOKEN_RISK_MAX_CYCLE_PERIOD_SECONDS = max(20.0, float(os.getenv("TOKEN_RISK_MAX_CYCLE_PERIOD_SECONDS", "40")))
TOKEN_RISK_DUE_AGE_SECONDS = 55
# Census refresh age (2026-12-23 batch 5): a hot mint whose top-20
# accounts for <=75% of supply needs the dual census for the
# related bound, and the census is only enqueued after a fresh
# holder sample. With due judged on authority/holders alone, a
# failed/absent census waited for the next 55 s holder due (and a
# sample disagreement skipped the enqueue entirely), so the bound
# stayed arithmetic while every other evidence was fresh. Census
# absent/failed/supply- or digest-mismatched, or oldest witness
# >=60 s (half the 120 s adapter bound, matching the producer's
# fresh-existing window), makes the hot mint due again. No
# threshold changes: top20<=75 is the producer's own census
# trigger, judged on BOTH witnesses so a straddling disagreement
# cannot loop sample spend every cycle.
TOKEN_RISK_CENSUS_DUE_AGE_SECONDS = 60
TOKEN_RISK_BATCH_SIZE = max(1, min(10, int(os.getenv("TOKEN_RISK_BATCH_SIZE", "2"))))
# Per-mint bound inside the token-risk gather (2026-12-23 batch 3):
# the gather had no timeout, so one mint queued on paced grants
# (or a hung provider read) held the whole cycle and the other hot
# mint's authority/holder evidence aged past the 120 s adapter
# bound. A timed-out mint is cancelled and re-selected next cycle
# by the same due-age SQL; partial observations already persisted
# stay valid. Sized inside the 40 s cycle-period bound.
TOKEN_RISK_MINT_TIMEOUT_SECONDS = max(
    10.0, float(os.getenv("TOKEN_RISK_MINT_TIMEOUT_SECONDS", "35")))
# Deferred mint/holder enrichment for freshly decoded `created` events. The
# decode hot path only enqueues the mint (never awaits RPC); a dedicated
# background loop drains the queue with its own retry budget, so a slow or
# failing provider can delay enrichment but never stalls a decode worker.
# The token-risk observer loop remains the backstop: it re-selects any mint
# with a recent decoded event that still lacks dual-provider authority or
# holders, so a dropped queue entry is still covered.
DEFERRED_TOKEN_RISK_QUEUE_SIZE = max(1, int(os.getenv("DEFERRED_TOKEN_RISK_QUEUE_SIZE", "200")))
DEFERRED_TOKEN_RISK_MAX_ATTEMPTS = max(1, min(10, int(os.getenv("DEFERRED_TOKEN_RISK_MAX_ATTEMPTS", "3"))))
DEFERRED_TOKEN_RISK_RETRY_DELAY_SECONDS = max(
    0.0, float(os.getenv("DEFERRED_TOKEN_RISK_RETRY_DELAY_SECONDS", "30"))
)



@dataclass(frozen=True)
class Provider:
    provider_id: str
    ws_url: str
    http_url: str
    bearer_token: str = ""

    @property
    def label(self) -> str:
        return urlparse(self.ws_url).hostname or "configured-provider"


def is_slot_regression(
    previous_slot: int, current_slot: int,
    tolerance_slots: int = SLOT_REGRESSION_TOLERANCE_SLOTS,
) -> bool:
    """True only when the slot falls back by more than the tolerance.

    A heartbeat a few slots behind the high-water mark is out-of-order /
    stale-backend noise, not evidence of a fork. A deficit of exactly the
    tolerance is still tolerated; anything larger latches.
    """
    if previous_slot <= 0:
        return False
    return current_slot < previous_slot - tolerance_slots


def provider_log_delivery_stale(
    last_logs_at: float, now: float,
    *, staleness_seconds: float = PROVIDER_LOG_STALENESS_SECONDS,
) -> bool:
    """True when no logsNotification arrived for longer than the threshold.

    The clock starts at connect (or at the last logsNotification). A provider
    whose slot heartbeats flow but whose log stream is silent is not healthy
    for quorum purposes, even though the idle timeout never fires for it.
    """
    return now - last_logs_at > staleness_seconds


def provider_slot_delivery_stale(
    last_slot_at: float, now: float,
    *, staleness_seconds: float = PROVIDER_SLOT_STALENESS_SECONDS,
) -> bool:
    """True when no slot notification arrived for longer than the threshold.

    The clock starts at connect (or at the last slot notification). A
    provider whose logs flow but whose slot stream is silent freezes
    its heartbeat and fails dual-feed health forever, even though the
    idle timeout and the log watchdog never fire for it.
    """
    return now - last_slot_at > staleness_seconds


def authorization_failure_reason(status: int) -> str | None:
    """401 and 403 are external authorization or plan failures, not transient errors."""
    if status in (401, 403):
        return f"http_{status}_forbidden"
    return None


def provider_disconnect_reason(exc: Exception) -> str:
    """Return a credential-safe transport reason, including HTTP handshake status."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(response, "status", None)
    if isinstance(status, int) and 100 <= status <= 599:
        return f"{type(exc).__name__}_{status}"
    return type(exc).__name__


def provider_reconnect_delay(
    exc: Exception, provider_id: str, fallback_delay: float,
) -> float:
    """Honor provider Retry-After on WebSocket handshake throttling."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(response, "status", None)
    if status != 429:
        return fallback_delay
    headers = getattr(response, "headers", None)
    retry_after = headers.get("Retry-After") if headers is not None else None
    return _record_provider_rate_limit(provider_id, retry_after)


def load_providers() -> list[Provider]:
    providers = []
    for suffix in ("A", "B"):
        ws_url = os.getenv(f"SOLANA_PROVIDER_{suffix}_WS", "").strip()
        http_url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        if not ws_url and not http_url:
            continue
        if not ws_url.startswith("wss://") or not http_url.startswith("https://"):
            raise RuntimeError(f"Provider {suffix} must use WSS and HTTPS endpoints")
        provider_id = os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", "").strip()
        if not provider_id:
            raise RuntimeError(f"Provider {suffix} ID is empty")
        bearer_token = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        providers.append(Provider(provider_id, ws_url, http_url, bearer_token))
    if len(providers) != 2:
        raise RuntimeError("Exactly two independently configured Solana providers are required")
    ws_hosts = {urlparse(p.ws_url).hostname for p in providers}
    http_hosts = {urlparse(p.http_url).hostname for p in providers}
    if len(ws_hosts) != 2 or len(http_hosts) != 2:
        raise RuntimeError("Provider A and B must use different WSS and HTTPS hostnames")
    if providers[0].provider_id == providers[1].provider_id:
        raise RuntimeError("Provider IDs must be unique")
    return providers


async def register_provider(pool: asyncpg.Pool, provider: Provider) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_feeds(provider_id, endpoint_label, enabled)
               VALUES($1,$2,TRUE)
               ON CONFLICT(provider_id) DO UPDATE SET
                 endpoint_label=EXCLUDED.endpoint_label, enabled=TRUE, updated_at=now()""",
            provider.provider_id, provider.label,
        )
        await conn.execute(
            """INSERT INTO collector_provider_checkpoints(provider_id)
               VALUES($1) ON CONFLICT(provider_id) DO NOTHING""",
            provider.provider_id,
        )


async def register_tiebreaker_provider(pool: asyncpg.Pool, provider_id: str) -> None:
    """Record the optional tiebreaker provider (Alchemy) in collector_feeds.

    Only the feed row is registered, with endpoint_label
    'alchemy-tiebreaker' and enabled=TRUE, so the row is visible and its
    integrity_blocked flag can be consulted. No checkpoint row and no
    heartbeat: C has no live websocket subscription in PR 1, so its
    `connected` flag only reflects the last on-demand call. C never joins
    the A/B quorum pair.
    """
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_feeds(provider_id, endpoint_label, enabled)
               VALUES($1,$2,TRUE)
               ON CONFLICT(provider_id) DO UPDATE SET
                 endpoint_label=EXCLUDED.endpoint_label, enabled=TRUE, updated_at=now()""",
            provider_id, TIEBREAKER_ENDPOINT_LABEL,
        )


async def mark_provider_connected(pool: asyncpg.Pool, provider_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_feeds SET connected=TRUE,
               last_error=CASE WHEN integrity_blocked THEN last_error ELSE NULL END,
               updated_at=now() WHERE provider_id=$1""",
            provider_id,
        )


async def mark_provider_disconnected(pool: asyncpg.Pool, provider_id: str, error_type: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_feeds SET connected=FALSE,
               last_error=CASE WHEN integrity_blocked THEN last_error ELSE $2 END,
               updated_at=now() WHERE provider_id=$1""",
            provider_id, error_type,
        )


async def update_heartbeat(pool: asyncpg.Pool, provider_id: str, slot: int,
                           received_at: datetime | None = None,
                           lowest_slot: int | None = None) -> None:
    """Persist one (possibly coalesced) heartbeat.

    ``last_heartbeat_at`` is the reception time, never the writer's
    now() (2026-12-19): a delayed flush must age honestly against
    the 30 s health bound instead of looking fresh. Regression /
    latch logic is unchanged and judges ``lowest_slot`` (the lowest
    slot seen since the last flush) so coalescing cannot hide a
    fork step that recovered inside the flush window.
    """
    received = received_at or datetime.now(timezone.utc)
    judged_slot = slot if lowest_slot is None else min(slot, lowest_slot)
    async with pool.acquire() as conn:
        async with conn.transaction():
            checkpoint = await conn.fetchrow(
                """SELECT latest_seen_slot FROM collector_provider_checkpoints
                   WHERE provider_id=$1 FOR UPDATE""",
                provider_id,
            )
            previous_slot = int(checkpoint["latest_seen_slot"]) if checkpoint else 0
            regression = is_slot_regression(previous_slot, judged_slot)
            if not regression and previous_slot > 0 and judged_slot < previous_slot:
                # Benign out-of-order heartbeat: visible in logs, no alert,
                # no latch. The high-water mark stays put (GREATEST below).
                LOG.warning(
                    "provider_slot_regression_tolerated provider_id=%s "
                    "observed_slot=%s high_water_slot=%s tolerance_slots=%s",
                    provider_id, judged_slot, previous_slot,
                    SLOT_REGRESSION_TOLERANCE_SLOTS,
                )
            if regression:
                unresolved = await conn.fetchval(
                    """SELECT EXISTS(SELECT 1 FROM collector_integrity_alerts
                       WHERE provider_id=$1 AND alert_type='provider_slot_regression'
                         AND resolved_at IS NULL)""",
                    provider_id,
                )
                if not unresolved:
                    await conn.execute(
                        """INSERT INTO collector_integrity_alerts
                           (provider_id,alert_type,observed_slot,expected_min_slot)
                           VALUES($1,'provider_slot_regression',$2,$3)""",
                        provider_id, judged_slot, previous_slot,
                    )
            await conn.execute(
                """UPDATE collector_feeds SET
                   last_heartbeat_at=GREATEST(
                     COALESCE(last_heartbeat_at,$4),$4),
                   last_slot=GREATEST(COALESCE(last_slot,0),$2),
                   connected=TRUE,
                   integrity_blocked=integrity_blocked OR $3,
                   last_error=CASE
                     WHEN integrity_blocked OR $3 THEN 'provider_integrity_blocked'
                     ELSE NULL END,
                   updated_at=now() WHERE provider_id=$1""",
                provider_id, slot, regression, received,
            )
            await conn.execute(
                """UPDATE collector_provider_checkpoints SET
                   latest_seen_slot=GREATEST(latest_seen_slot,$2),
                   last_observed_slot=$2,
                   last_notification_at=GREATEST(
                     COALESCE(last_notification_at,$3),$3),
                   updated_at=now()
                   WHERE provider_id=$1""",
                provider_id, slot, received,
            )


# --- Feed reception/persistence separation (2026-12-19) -------------
# Slot heartbeats and log notifications used to persist inline on
# the websocket/gRPC reception loop: a slow DB write stalled intake,
# slot notifications queued behind log inserts, and heartbeat age
# measured writer time. Reception now only offers to bounded
# in-memory structures; dedicated writers persist.
HEARTBEAT_FLUSH_INTERVAL_SECONDS = 1.0
LOG_PERSIST_QUEUE_SIZE = max(
    64, int(os.getenv("COLLECTOR_LOG_PERSIST_QUEUE_SIZE", "2048")))
LOG_PERSIST_WORKERS = max(
    1, min(8, int(os.getenv("COLLECTOR_LOG_PERSIST_WORKERS", "4"))))
LOG_PERSIST_BATCH_SIZE = 128
# Load shedding (2026-12-19 saturation incident): reception classifies
# before enqueueing. A conclusively prefiltered (terminal) item is
# shed with a counter instead of disconnecting both feeds in a 1 s
# reconnect loop; its terminal row is not evidence any gate can
# authorize on, and slot-coverage backfill recreates the exact
# mint-scoped pair row from the dual-verified block if a launch slot
# needs it, so shedding fails closed, never open. Production after
# #640 measured ~225 raw inserts/s of which ~43% were terminal rows
# competing with pending evidence for the same queue/Postgres, so
# terminal items shed unconditionally (watermark 0): persisting them
# was the unnecessary load. Pending
# (decode-candidate) items are never shed: saturation still
# disconnects the feed, but the reconnect backoff no longer resets on
# a bare resubscribe -- it clears only once the queue drains below
# the low watermark.
LOG_PERSIST_SHED_HIGH_WATERMARK = 0.0
LOG_PERSIST_DRAIN_LOW_WATERMARK = 0.25
LOG_PERSIST_SATURATION_BACKOFF_MIN_SECONDS = 5.0
LOG_PERSIST_SATURATION_BACKOFF_MAX_SECONDS = 30.0

# Generic buy/sell admission sampling (2026-12-19): feed admission
# ~14,000 pending/min vs decode ~36/min; Postgres paid insert+index+
# retention for rows never decoded (64% of exec, load >10/4 vCPU,
# feed queue saturations disconnecting both providers). Create/
# create_pool and any unknown/truncated log are always admitted;
# conclusively buy/sell-only items are admitted deterministically
# 1-in-N by signature hash (same signature = same decision on both
# providers, preserving dual pairs). Hot/awaiting evidence does not
# depend on this lane: hot activity fetches signatures directly and
# slot-coverage backfill recreates launch-slot pair rows from the
# dual-verified block. Shed items fabricate nothing: fail-closed.
#
# Attribution fix (2026-12-19 evening): the first version required
# EVERY "Instruction:" log line in the transaction to be buy/sell,
# but real trades always carry ancillary instructions from other
# programs (TransferChecked, InitializeAccount3, GetFeesWithQuoteMint,
# Jupiter Route, ...), so sampling never fired in production (0 sheds
# in 30 min; 1.27M pending admitted in 1 h vs 1,738 decoded; queue
# saturation disconnects 65/2 h, slot dispersion >32, ready flapping).
# Names are now attributed to the watched program's invocation stack
# frames only, exactly like classify_notification_before_hydration;
# ancillary instructions of other programs neither qualify nor
# disqualify. Any watched create/create_pool/unknown instruction,
# truncated or malformed stack keeps the item (fail-open admission).
GENERIC_TRADE_SAMPLE_DENOMINATOR = max(1, int(os.getenv(
    "COLLECTOR_GENERIC_TRADE_SAMPLE_DENOMINATOR", "200")))
_TRADE_ONLY_INSTRUCTIONS = {
    "buy", "buy_v2", "buy_v3",
    "buy_exact_quote_in", "buy_exact_quote_in_v2",
    "buy_exact_quote_in_v3",
    "sell", "sell_v2", "sell_v3",
}


def generic_trade_sample_shed(notification: dict, signature: str,
                              program_ids) -> bool:
    """True only when every watched program conclusively only traded.

    ``program_ids`` is the watched program (websocket lane) or the
    matched programs (Yellowstone lane); each must have at least one
    invocation and every attributed instruction must be a generic
    buy/sell variant. Anything inconclusive is admitted.
    """
    if GENERIC_TRADE_SAMPLE_DENOMINATOR <= 1:
        return False
    params = notification.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict) or value.get("err") is not None:
        return False
    program_ids = list(program_ids or ())
    if not program_ids:
        return False
    return _trade_sample_shed_from_scans(
        [_scan_watched_instructions(notification, program_id)
         for program_id in program_ids], signature)


def _trade_sample_shed_from_scans(scans, signature: str) -> bool:
    """Sample verdict from precomputed scans (batch 17).

    Reception used to scan the same log stack three times per
    notification (classify, sample, admission in the persist
    worker); at firehose rates that was collector CPU competing
    with decode. One scan now feeds all three verdicts.
    """
    if GENERIC_TRADE_SAMPLE_DENOMINATOR <= 1 or not scans:
        return False
    for scanned in scans:
        if scanned is None:
            return False
        names, _invocations, _nameless_ancillary = scanned
        if not names:
            return False
        if any(name not in _TRADE_ONLY_INSTRUCTIONS for name in names):
            return False
    digest = hashlib.sha256(signature.encode()).digest()
    return int.from_bytes(digest[:8], "big") % GENERIC_TRADE_SAMPLE_DENOMINATOR != 0


# Admission classes (batch 10): decode-queue admission used to be
# pure arrival order, so a burst of unknown/sampled rows could fill
# all 200 slots and defer a later create or hot sibling past the
# 30 s organic window. Classes rank create > conclusive trade >
# unknown; a higher-class arrival evicts the oldest lowest-class
# queued item (its DB row stays pending for persistent retry).
ADMISSION_CLASS_RANK = {"unknown": 1, "trade": 2, "create": 3}

# Batch 18 anti-drift: create instructions are exactly the decoder's
# 'created' relations. The hardcoded ("create", "create_pool") pair
# missed create_v2 (the current Pump launch instruction), so every
# create_v2 fell to unknown rank 1 and was evictable by anything.
_CREATE_INSTRUCTIONS = frozenset(
    name for name, relation in SUPPORTED_RELATIONS.items()
    if relation == "created")

# Unknown-admission saturation shed (batch 18): production deferred
# ~455/min and stale-evicted ~354/min while dequeuing ~6.5/min; the
# churn was unknown rows evicting stale unknown rows. Only when the
# decode queue is full, an unknown arrival is deterministically
# sampled by signature hash (same decision on both providers): 1-in-N
# may still queue/stale-evict, the rest are shed from the in-memory
# queue only -- their DB rows stay pending, so pending-retry,
# coverage-pair and hot paths can still claim a create hiding inside
# an inconclusive scan. Create/trade are never shed; an arrival with
# create evidence on either provider carries admission='create' on
# that row and is never shed. Denominator 1 disables the shed.
UNKNOWN_SATURATION_SHED_DENOMINATOR = max(1, min(1024, int(os.getenv(
    "COLLECTOR_UNKNOWN_SATURATION_SHED_DENOMINATOR", "16"))))


def _unknown_saturation_shed(signature: str) -> bool:
    if UNKNOWN_SATURATION_SHED_DENOMINATOR <= 1:
        return False
    digest = hashlib.sha256(signature.encode()).digest()
    return (int.from_bytes(digest[:8], "big")
            % UNKNOWN_SATURATION_SHED_DENOMINATOR != 0)


def admission_class(notification: dict, program_id) -> str:
    return _admission_class_from_scan(
        _scan_watched_instructions(notification, program_id))


def _admission_class_from_scan(scanned) -> str:
    # "unknown" covers both a conclusive scan with mixed/other
    # instructions and an inconclusive scan (None). Batch 59: the
    # distinction travels separately (scan_inconclusive) to the
    # payload policy, because only the inconclusive case may hide a
    # create the scan never read; the queue class stays "unknown"
    # either way.
    if scanned is None:
        return "unknown"
    names, _invocations, _nameless = scanned
    if any(name in _CREATE_INSTRUCTIONS for name in names):
        return "create"
    if names and all(name in _TRADE_ONLY_INSTRUCTIONS
                     for name in names):
        return "trade"
    return "unknown"


class FeedPersistenceHub:
    """Coalescing heartbeat cells + bounded log persistence queue.

    Heartbeats: one cell per provider holding the latest slot with
    its received_at (plus the lowest slot since the last flush for
    regression judgement); a writer flushes at most once per
    second per provider. Logs: a bounded queue drained by workers
    in batches; persistence is idempotent (raw upserts), duplicate
    in-flight items are deduped, and saturation of pending evidence
    returns False so the caller disconnects the feed (not healthy)
    instead of silently dropping evidence or blocking reception.
    Conclusively prefiltered items may be shed above the high
    watermark (counted, fail-closed; see constants above).
    """

    def __init__(self, pool, *, queue_size: int = LOG_PERSIST_QUEUE_SIZE,
                 workers: int = LOG_PERSIST_WORKERS,
                 flush_interval: float = HEARTBEAT_FLUSH_INTERVAL_SECONDS):
        self.pool = pool
        self.flush_interval = flush_interval
        self._cells: dict[str, dict] = {}
        self._generations: dict[str, int] = {}
        self._last_flush: dict[str, float] = {}
        self._log_queue: asyncio.Queue = asyncio.Queue(maxsize=queue_size)
        self._log_pending: set = set()
        # Batch 11 fairness: per-provider occupancy so one
        # provider's firehose cannot fill the whole queue and
        # disconnect the innocent peer.
        self._provider_queued: dict[str, int] = {}
        self._workers = workers
        self._tasks: list[asyncio.Task] = []
        self.saturation_count = 0
        self.shed_prefiltered_count = 0
        self.shed_sampled_count = 0
        self._saturated = False
        self._saturation_backoff_seconds = 0.0

    # -- lifecycle ---------------------------------------------------
    def ensure_started(self) -> None:
        self._tasks = [task for task in self._tasks if not task.done()]
        if any(task.get_name() == "feed-heartbeat-writer"
               for task in self._tasks):
            return
        self._tasks.append(asyncio.create_task(
            self._heartbeat_writer(), name="feed-heartbeat-writer"))
        for index in range(self._workers):
            self._tasks.append(asyncio.create_task(
                self._log_worker(), name=f"feed-log-persist-{index}"))

    async def aclose(self, *, drain_timeout: float = 10.0) -> None:
        try:
            await asyncio.wait_for(self._log_queue.join(),
                                   timeout=drain_timeout)
        except asyncio.TimeoutError:
            LOG.warning("feed_log_persist_drain_timeout remaining=%s",
                        self._log_queue.qsize())
        await self.flush_heartbeats(force=True)
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    def invalidate(self, provider_id: str) -> None:
        """Drop pending heartbeat state on disconnect.

        A flush after disconnect must not resurrect connected=TRUE
        with a pre-disconnect received_at.
        """
        self._generations[provider_id] = \
            self._generations.get(provider_id, 0) + 1
        self._cells.pop(provider_id, None)

    # -- heartbeats --------------------------------------------------
    def offer_heartbeat(self, provider_id: str, slot: int,
                        received_at: datetime) -> None:
        self.ensure_started()
        cell = self._cells.get(provider_id)
        generation = self._generations.get(provider_id, 0)
        if cell is None or cell["generation"] != generation:
            self._cells[provider_id] = {
                "slot": slot, "lowest_slot": slot,
                "received_at": received_at, "generation": generation,
            }
            return
        cell["slot"] = slot
        cell["lowest_slot"] = min(cell["lowest_slot"], slot)
        if received_at > cell["received_at"]:
            cell["received_at"] = received_at

    async def flush_heartbeats(self, *, force: bool = False) -> int:
        # Providers flush in parallel (2026-12-19): sequential
        # awaits made provider B's heartbeat land a full DB round
        # trip after A's, inflating apparent slot dispersion.
        # Selection (interval bound, generation check, cell pop,
        # last-flush stamp) stays synchronous before the gather, so
        # coalescing/invalidate semantics are unchanged; each
        # provider writes its own feed row independently.
        now = time.monotonic()
        due = []
        for provider_id, cell in list(self._cells.items()):
            if not force and now - self._last_flush.get(
                    provider_id, 0.0) < self.flush_interval:
                continue
            if cell["generation"] != self._generations.get(provider_id, 0):
                self._cells.pop(provider_id, None)
                continue
            self._cells.pop(provider_id, None)
            self._last_flush[provider_id] = now
            due.append((provider_id, cell))
        if not due:
            return 0
        results = await asyncio.gather(
            *(update_heartbeat(
                self.pool, provider_id, cell["slot"],
                received_at=cell["received_at"],
                lowest_slot=cell["lowest_slot"])
              for provider_id, cell in due),
            return_exceptions=True)
        flushed = 0
        for (provider_id, _cell), result in zip(due, results):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, BaseException):
                LOG.warning(
                    "feed_heartbeat_flush_failed provider_id=%s "
                    "error_type=%s", provider_id, type(result).__name__)
            else:
                flushed += 1
        return flushed

    async def _heartbeat_writer(self) -> None:
        while True:
            await asyncio.sleep(min(0.25, self.flush_interval))
            await self.flush_heartbeats()

    # -- logs --------------------------------------------------------
    def queue_fraction(self) -> float:
        capacity = self._log_queue.maxsize
        if capacity <= 0:
            return 0.0
        return self._log_queue.qsize() / capacity

    def _refresh_saturation(self) -> None:
        if (self._saturated
                and self.queue_fraction()
                <= LOG_PERSIST_DRAIN_LOW_WATERMARK):
            self._saturated = False
            self._saturation_backoff_seconds = 0.0
            LOG.info(
                "feed_log_persist_drained queue=%s "
                "shed_prefiltered=%s saturations=%s",
                self._log_queue.qsize(), self.shed_prefiltered_count,
                self.saturation_count)

    def note_saturation(self) -> float:
        """Record saturation; return the reconnect backoff to use.

        The backoff doubles per saturation episode and is cleared
        only by draining below the low watermark, never by a bare
        resubscribe (the 1 s reconnect loop of 2026-12-19).
        """
        self._saturated = True
        if self._saturation_backoff_seconds <= 0:
            self._saturation_backoff_seconds = (
                LOG_PERSIST_SATURATION_BACKOFF_MIN_SECONDS)
        else:
            self._saturation_backoff_seconds = min(
                LOG_PERSIST_SATURATION_BACKOFF_MAX_SECONDS,
                self._saturation_backoff_seconds * 2)
        return self._saturation_backoff_seconds

    def saturation_backoff_seconds(self) -> float:
        self._refresh_saturation()
        return self._saturation_backoff_seconds if self._saturated else 0.0

    def reconnect_delay_reset_allowed(self) -> bool:
        """True only when no saturation is outstanding (drained)."""
        self._refresh_saturation()
        return not self._saturated

    def _shed_prefiltered(self, item: dict) -> bool:
        self.shed_prefiltered_count += 1
        # Every 5000, not 500: at production shed rates (~1,600/s)
        # the 500 cadence emitted ~3 warnings/s of pure log load.
        if (self.shed_prefiltered_count == 1
                or self.shed_prefiltered_count % 5000 == 0):
            LOG.warning(
                "feed_log_persist_shed_prefiltered provider_id=%s "
                "queue=%s shed_total=%s recovery=slot_coverage_backfill",
                item.get("provider_id"), self._log_queue.qsize(),
                self.shed_prefiltered_count)
        return True

    def enqueue_log(self, item: dict, *, sheddable: bool = False,
                    sample_shed: bool = False) -> bool:
        """Queue one log item; False on pending saturation.

        ``sheddable`` is set only for items reception already
        classified conclusively terminal (failed/no-matching):
        above the shed watermark they are shed with a counter
        instead of disconnecting the feed. Pending evidence is
        never shed.
        """
        self.ensure_started()
        self._refresh_saturation()
        key = item.get("dedup_key")
        if key is not None and key in self._log_pending:
            return True  # idempotent duplicate already in flight
        if sample_shed:
            self.shed_sampled_count += 1
            if (self.shed_sampled_count == 1
                    or self.shed_sampled_count % 5000 == 0):
                LOG.info(
                    "feed_log_persist_shed_sampled provider_id=%s "
                    "shed_total=%s denominator=%s",
                    item.get("provider_id"), self.shed_sampled_count,
                    GENERIC_TRADE_SAMPLE_DENOMINATOR)
            return True
        if (sheddable
                and self.queue_fraction()
                >= LOG_PERSIST_SHED_HIGH_WATERMARK):
            return self._shed_prefiltered(item)
        provider_id = str(item.get("provider_id") or "unknown")
        capacity = self._log_queue.maxsize
        if (capacity >= 512 and not sheddable
                and self._provider_queued.get(provider_id, 0)
                >= max(1, int(capacity * 0.75))
                and self._log_queue.qsize() >= int(capacity * 0.75)):
            # This provider already holds 3/4 of the queue: it
            # saturates alone, the peer keeps its quarter.
            self.saturation_count += 1
            backoff = self.note_saturation()
            LOG.warning(
                "feed_log_persist_provider_quota provider_id=%s "
                "queue=%s provider_queued=%s reconnect_backoff_seconds=%.0f",
                provider_id, self._log_queue.qsize(),
                self._provider_queued.get(provider_id, 0), backoff)
            return False
        try:
            self._log_queue.put_nowait(item)
            self._provider_queued[provider_id] = (
                self._provider_queued.get(provider_id, 0) + 1)
        except asyncio.QueueFull:
            if sheddable:
                return self._shed_prefiltered(item)
            self.saturation_count += 1
            backoff = self.note_saturation()
            LOG.warning(
                "feed_log_persist_saturated provider_id=%s queue=%s "
                "saturations=%s reconnect_backoff_seconds=%.0f "
                "feed_not_healthy=true",
                item.get("provider_id"), self._log_queue.qsize(),
                self.saturation_count, backoff)
            return False
        if key is not None:
            self._log_pending.add(key)
        return True

    async def _log_worker(self) -> None:
        while True:
            first = await self._log_queue.get()
            batch = [first]
            try:
                while len(batch) < LOG_PERSIST_BATCH_SIZE:
                    batch.append(self._log_queue.get_nowait())
            except asyncio.QueueEmpty:
                pass
            try:
                try:
                    await self._persist_log_batch(batch)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # One multi-row statement failed: fall back to
                    # the per-item path so one bad row cannot lose
                    # the whole batch (idempotent upserts make the
                    # retry safe even if the batch partially landed
                    # -- a single statement never partially lands).
                    LOG.warning(
                        "feed_log_persist_batch_failed batch=%s "
                        "error_type=%s fallback=per_item",
                        len(batch), type(exc).__name__)
                    results = await asyncio.gather(
                        *(self._persist_log_item(item) for item in batch),
                        return_exceptions=True)
                    for item, result in zip(batch, results):
                        if isinstance(result, Exception) and not isinstance(
                                result, asyncio.CancelledError):
                            LOG.warning(
                                "feed_log_persist_failed provider_id=%s "
                                "error_type=%s", item.get("provider_id"),
                                type(result).__name__)
            finally:
                for item in batch:
                    key = item.get("dedup_key")
                    if key is not None:
                        self._log_pending.discard(key)
                    pid = str(item.get("provider_id") or "unknown")
                    if self._provider_queued.get(pid, 0) > 0:
                        self._provider_queued[pid] -= 1
                    self._log_queue.task_done()

    async def _persist_log_batch(self, batch: list[dict]) -> None:
        """Persist a whole batch in one multi-row INSERT.

        The old worker gathered up to 16 single-row inserts, each
        acquiring its own pool connection: under the PumpSwap
        firehose that was 87 statements/s plus pool contention
        against the same Postgres serving PAPER evidence. Rows are
        expanded (Yellowstone items carry one row per matched
        program), classified at reception when the caller already
        did, and written by store_raw_notifications_batch in one
        statement; decode enqueue and Yellowstone metrics then run
        per item exactly as before.
        """
        rows: list[dict] = []
        for item in batch:
            provider = item["provider"]
            if item["kind"] == "yellowstone":
                prefilter_by_program = item.get(
                    "prefilter_by_program") or {}
                for program_id in item["matched_programs"]:
                    if program_id in prefilter_by_program:
                        status = prefilter_by_program[program_id]
                    else:
                        status = classify_notification_before_hydration(
                            item["notification"], program_id,
                            item["registry"])
                    rows.append({
                        "item": item, "provider": provider,
                        "program_id": program_id,
                        "signature": item["signature"],
                        "slot": item["slot"],
                        "payload": item["notification"],
                        "transaction": item["transaction"],
                        "prefilter_status": status,
                        "transaction_index": item["transaction_index"],
                        "admission": (item.get(
                            "admission_by_program") or {}).get(
                                program_id),
                        "scan_inconclusive": bool((item.get(
                            "scan_inconclusive_by_program") or {}).get(
                                program_id)),
                    })
            else:
                if "prefilter_status" in item:
                    status = item["prefilter_status"]
                else:
                    status = classify_notification_before_hydration(
                        item["message"], item["program_id"],
                        item["registry"])
                rows.append({
                    "item": item, "provider": provider,
                    "program_id": item["program_id"],
                    "signature": item["signature"],
                    "slot": item["slot"],
                    "payload": item["message"],
                    "transaction": None,
                    "prefilter_status": status,
                    "transaction_index": None,
                    "admission": item.get("admission_class"),
                    "scan_inconclusive": bool(
                        item.get("scan_inconclusive")),
                })
        persist_batch_started = time.monotonic()
        ids = await store_raw_notifications_batch(self.pool, rows)
        persist_batch_ms = (time.monotonic() - persist_batch_started) * 1000.0
        persist_batch_us = max(0, int(persist_batch_ms * 1000.0))
        # Per-item completion: decode enqueue for pending rows and
        # Yellowstone stream metrics, unchanged semantics.
        per_item: dict[int, dict] = {}
        for row in rows:
            item = row["item"]
            stats = per_item.setdefault(id(item), {
                "persisted": 0, "prefiltered": 0, "accepted": 0,
                "queue_dispatch_ms": None})
            raw_id = ids.get((row["provider"].provider_id,
                              row["signature"], row["program_id"]))
            if raw_id is None:
                continue
            stats["persisted"] += 1
            if row["prefilter_status"] is not None:
                stats["prefiltered"] += 1
                continue
            provider = row["provider"]
            if item["kind"] == "yellowstone":
                notification = (
                    provider, raw_id, row["signature"], row["slot"],
                    item["received_at"],
                    item["stream_received_monotonic"],
                    item["stream_received_monotonic_ns"])
            else:
                notification = (
                    provider, raw_id, row["signature"], row["slot"],
                    item["received_at"])
            dispatch_started = time.monotonic()
            accepted = enqueue_persisted_notification(
                item["decode_queue"], notification, provider.provider_id,
                admission=row.get("admission") or admission_class(
                    item.get("message") or item.get("notification") or {},
                    row["program_id"]))
            dispatch_ms = (time.monotonic() - dispatch_started) * 1000.0
            stats["queue_dispatch_ms"] = (
                (stats["queue_dispatch_ms"] or 0.0) + dispatch_ms)
            if accepted:
                stats["accepted"] += 1
        # Persist trace metadata after queue dispatch so the diagnostic write
        # does not add a database round-trip to the ingest-to-queue critical path.
        yellowstone_trace_by_id = {}
        for row in rows:
            if row["item"]["kind"] != "yellowstone":
                continue
            raw_id = ids.get((row["provider"].provider_id,
                              row["signature"], row["program_id"]))
            if raw_id is not None:
                yellowstone_trace_by_id[int(raw_id)] = (
                    row["item"].get("slot_offset"),
                    row["item"].get("stream_received_monotonic_ns"),
                    row["item"].get("host_boot_id"),
                    row["item"].get("time_namespace_id"),
                )
        yellowstone_trace_rows = sorted(yellowstone_trace_by_id.items())
        if yellowstone_trace_rows:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """UPDATE collector_raw_notifications AS raw
                       SET yellowstone_raw_persist_batch_us=$2,
                           yellowstone_raw_persist_batch_size=$3,
                           yellowstone_slot_offset=trace.slot_offset,
                           yellowstone_stream_received_monotonic_ns=trace.received_monotonic_ns,
                           yellowstone_host_boot_id=trace.host_boot_id,
                           yellowstone_time_namespace_id=trace.time_namespace_id
                       FROM unnest($1::bigint[], $4::bigint[], $5::bigint[], $6::text[], $7::text[])
                         AS trace(id, slot_offset, received_monotonic_ns, host_boot_id, time_namespace_id)
                       WHERE raw.id=trace.id""",
                    [row[0] for row in yellowstone_trace_rows],
                    persist_batch_us, len(rows),
                    [row[1][0] for row in yellowstone_trace_rows],
                    [row[1][1] for row in yellowstone_trace_rows],
                    [row[1][2] for row in yellowstone_trace_rows],
                    [row[1][3] for row in yellowstone_trace_rows],
                )
        # Batch 61: reception attribution index for the batch's
        # PumpSwap rows (see _persist_reception_attributions); the
        # raw rows above are already durable, so an attribution
        # failure loses nothing.
        await self._persist_reception_attributions(rows)
        # Batch 57: register stream launches for create items in
        # the batch (see _register_stream_launches_batch); the raw
        # rows above are already durable, so a registration failure
        # loses nothing.
        await self._register_stream_launches_batch(batch)
        for item in batch:
            if item["kind"] != "yellowstone":
                continue
            stats = per_item.get(id(item), {
                "persisted": 0, "prefiltered": 0, "accepted": 0,
                "queue_dispatch_ms": None})
            provider = item["provider"]
            metrics = YELLOWSTONE_STREAM_METRICS
            metrics.record(
                protobuf_bytes=item["protobuf_bytes"],
                complete=item["payload_complete"],
                program_match_confirmed=item["program_match_confirmed"],
                persisted_raw_rows=stats["persisted"],
                prefiltered_raw_rows=stats["prefiltered"],
                queue_accepted_raw_rows=stats["accepted"],
                receive_to_queue_ms=(
                    time.monotonic()
                    - item["stream_received_monotonic"]) * 1000.0,
                slot_offset=item["slot_offset"],
                persist_ms=persist_batch_ms,
                queue_dispatch_ms=stats["queue_dispatch_ms"],
            )
            capacity = metrics.snapshot_if_due(
                queue_depth=item["decode_queue"].qsize(),
                queue_capacity=item["decode_queue"].maxsize)
            if capacity is not None:
                LOG.info(
                    "yellowstone_stream_capacity provider=%s metrics=%s",
                    provider.provider_id,
                    json.dumps(capacity, sort_keys=True))

    async def _persist_log_item(self, item: dict) -> None:
        provider = item["provider"]
        registry = item["registry"]
        decode_queue = item["decode_queue"]
        received_at = item["received_at"]
        if item["kind"] == "yellowstone":
            await self._persist_yellowstone_item(item)
            return
        # Websocket logsNotification for one program.
        if "prefilter_status" in item:
            prefilter_status = item["prefilter_status"]
        else:
            prefilter_status = classify_notification_before_hydration(
                item["message"], item["program_id"], registry)
        admission = item.get("admission_class")
        scan_inconclusive = item.get("scan_inconclusive")
        if not admission or scan_inconclusive is None:
            # Fallback for items enqueued without the reception
            # verdicts: one scan derives both, exactly as reception
            # would have (batch 59: the flag must describe the same
            # scan the admission came from).
            scanned = _scan_watched_instructions(
                item["message"], item["program_id"])
            if not admission:
                admission = _admission_class_from_scan(scanned)
            if scan_inconclusive is None:
                scan_inconclusive = scanned is None
        raw_id = await store_raw_notification(
            self.pool, provider.provider_id, item["signature"],
            item["slot"], item["program_id"], item["message"],
            prefilter_status, admission=admission,
            scan_inconclusive=bool(scan_inconclusive))
        if raw_id is None or prefilter_status is not None:
            return
        # Batch 61: reception attribution for the single-item
        # path, same contract as the batch path (index only,
        # failure loses nothing).
        if reception_attribution_enabled():
            try:
                await persist_attribution_rows(
                    self.pool, reception_attribution_rows(
                        provider_id=provider.provider_id,
                        signature=item["signature"], slot=item["slot"],
                        program_id=item["program_id"],
                        payload=item["message"],
                        received_at=received_at))
            except Exception as exc:  # noqa: BLE001
                LOG.warning(
                    "reception_attribution_persist_failed error_type=%s",
                    type(exc).__name__)
        enqueue_persisted_notification(
            decode_queue,
            (provider, raw_id, item["signature"], item["slot"],
             received_at),
            provider.provider_id,
            admission=admission)

    async def _persist_reception_attributions(
            self, rows: list[dict]) -> None:
        """Batch 61: index PumpSwap mint attributions at reception.

        Parses the AMM events already present in each row's
        in-memory payload (pool from Buy/Sell events, mints from
        CreatePool events) into the light selection index of
        migration 165. Runs after the raw rows are durable and
        never blocks or fails intake: the index only steers a
        later claim phase, and a missing attribution degrades to
        exactly the pre-batch-61 selection.
        """
        if not reception_attribution_enabled():
            return
        attribution_batch: list[tuple] = []
        for row in rows:
            attribution_batch.extend(reception_attribution_rows(
                provider_id=row["provider"].provider_id,
                signature=row["signature"], slot=row["slot"],
                program_id=row["program_id"], payload=row["payload"],
                received_at=row["item"]["received_at"]))
        if not attribution_batch:
            return
        try:
            await persist_attribution_rows(
                self.pool, attribution_batch)
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "reception_attribution_persist_failed error_type=%s rows=%s",
                type(exc).__name__, len(attribution_batch))

    async def _register_stream_launch(self, item: dict) -> None:
        """Batch 52: register the launch from the stream's own
        decoded create event now; the hydration decode of the
        same event remains the reconciliation that completes
        it. A failure here never loses evidence: the raw row
        is already durable and still flows to decode."""
        provider = item["provider"]
        try:
            registered = await persist_stream_launch_records(
                self.pool, provider.provider_id, item["slot"],
                item["transaction"], item["registry"])
            if registered:
                LOG.info(
                    "stream_launch_registered provider=%s signature=%s launches=%s",
                    provider.provider_id, item["signature"][:10],
                    registered)
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "stream_launch_register_failed provider=%s signature=%s reason=%s",
                provider.provider_id, item["signature"][:10],
                type(exc).__name__)

    async def _register_stream_launches_batch(
            self, batch: list[dict]) -> None:
        """Batch 57: stream launch registration for the batch path.

        Batch 52 wired registration only into the per-item
        fallback (_persist_yellowstone_item); production traffic
        flows through _persist_log_batch, so in production the
        registration never ran (0 stream_launch_registered lines
        between the batch-52 deploy and 2026-12-27 16:40 UTC) and
        launches kept waiting for the hydration decode (stage-1
        median ~29 s, registration coverage bounded by decode
        throughput ~5.5k/day against ~50-65k creates/day). The
        batch path now registers every create-admission
        Yellowstone item that carries its transaction inline,
        once per (provider, signature) per batch, after the raw
        rows are durable. Websocket items carry no transaction
        and keep registering through their decode, as before.
        """
        seen: set[tuple[str, str]] = set()
        for item in batch:
            if item.get("kind") != "yellowstone":
                continue
            if item.get("transaction") is None:
                continue
            admissions = (item.get("admission_by_program") or {})
            if not any(value == "create" for value in admissions.values()):
                continue
            key = (item["provider"].provider_id, item["signature"])
            if key in seen:
                continue
            seen.add(key)
            await self._register_stream_launch(item)

    async def _persist_yellowstone_item(self, item: dict) -> None:
        provider = item["provider"]
        registry = item["registry"]
        decode_queue = item["decode_queue"]
        received_at = item["received_at"]
        persisted_rows = prefiltered_rows = queue_accepted_rows = 0
        queue_dispatch_ms = None
        raw_persist_batch_us = 0
        raw_ids: list[int] = []
        saw_create_admission = False
        prefilter_by_program = item.get("prefilter_by_program") or {}
        for program_id in item["matched_programs"]:
            if program_id in prefilter_by_program:
                prefilter_status = prefilter_by_program[program_id]
            else:
                prefilter_status = classify_notification_before_hydration(
                    item["notification"], program_id, registry)
            admission = (item.get("admission_by_program") or {}).get(
                program_id)
            scan_inconclusive = (item.get(
                "scan_inconclusive_by_program") or {}).get(program_id)
            if not admission or scan_inconclusive is None:
                # Fallback: one scan derives both verdicts, exactly
                # as reception would have (batch 59).
                scanned = _scan_watched_instructions(
                    item["notification"], program_id)
                if not admission:
                    admission = _admission_class_from_scan(scanned)
                if scan_inconclusive is None:
                    scan_inconclusive = scanned is None
            if admission == "create":
                saw_create_admission = True
            raw_store_started_ns = time.monotonic_ns()
            if item["transaction"] is not None:
                raw_id = await store_raw_yellowstone_notification(
                    self.pool, provider.provider_id, item["signature"],
                    item["slot"], program_id, item["notification"],
                    item["transaction"], prefilter_status,
                    transaction_index=item["transaction_index"],
                    admission=admission,
                    scan_inconclusive=bool(scan_inconclusive))
            else:
                raw_id = await store_raw_notification(
                    self.pool, provider.provider_id, item["signature"],
                    item["slot"], program_id, item["notification"],
                    prefilter_status,
                    transaction_index=item["transaction_index"],
                    admission=admission,
                    scan_inconclusive=bool(scan_inconclusive))
            raw_persist_batch_us += max(
                0, (time.monotonic_ns() - raw_store_started_ns) // 1000)
            if raw_id is None:
                continue
            raw_ids.append(int(raw_id))
            persisted_rows += 1
            if prefilter_status is not None:
                prefiltered_rows += 1
                continue
            dispatch_started = time.monotonic()
            accepted = enqueue_persisted_notification(
                decode_queue,
                (provider, raw_id, item["signature"], item["slot"],
                 received_at, item["stream_received_monotonic"],
                 item["stream_received_monotonic_ns"]),
                provider.provider_id,
                admission=admission)
            dispatch_ms = (time.monotonic() - dispatch_started) * 1000.0
            queue_dispatch_ms = (queue_dispatch_ms or 0.0) + dispatch_ms
            if accepted:
                queue_accepted_rows += 1
        if raw_ids:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """UPDATE collector_raw_notifications
                       SET yellowstone_raw_persist_batch_us=$2,
                           yellowstone_raw_persist_batch_size=$3,
                           yellowstone_slot_offset=$4,
                           yellowstone_stream_received_monotonic_ns=$5,
                           yellowstone_host_boot_id=$6,
                           yellowstone_time_namespace_id=$7
                       WHERE id=ANY($1::bigint[])""",
                    raw_ids, raw_persist_batch_us, len(raw_ids),
                    item.get("slot_offset"), item.get("stream_received_monotonic_ns"),
                    item.get("host_boot_id"), item.get("time_namespace_id"),
                )
        if item["transaction"] is not None and saw_create_admission:
            await self._register_stream_launch(item)
        metrics = YELLOWSTONE_STREAM_METRICS
        metrics.record(
            protobuf_bytes=item["protobuf_bytes"],
            complete=item["payload_complete"],
            program_match_confirmed=item["program_match_confirmed"],
            persisted_raw_rows=persisted_rows,
            prefiltered_raw_rows=prefiltered_rows,
            queue_accepted_raw_rows=queue_accepted_rows,
            receive_to_queue_ms=(
                time.monotonic() - item["stream_received_monotonic"]) * 1000.0,
            slot_offset=item["slot_offset"],
            persist_ms=raw_persist_batch_us / 1000.0,
            queue_dispatch_ms=queue_dispatch_ms,
        )
        capacity = metrics.snapshot_if_due(
            queue_depth=decode_queue.qsize(),
            queue_capacity=decode_queue.maxsize)
        if capacity is not None:
            LOG.info("yellowstone_stream_capacity provider=%s metrics=%s",
                     provider.provider_id,
                     json.dumps(capacity, sort_keys=True))


async def store_raw_notifications_batch(pool, rows: list[dict]) -> dict:
    """One multi-row upsert for a feed batch; returns {(provider,
    signature, program): raw_id} for rows inserted or enriched.

    Semantics mirror store_raw_notification /
    store_raw_yellowstone_notification exactly: terminal prefilter
    rows store only the payload stub, pending trade/unknown rows
    store the light stub while create/unknown-admission rows keep
    the full payload (batch 18; batch 59: a trade/unknown row whose
    reception scan was inconclusive stores the logs-retained payload
    instead of the stub), a conflict only enriches a
    missing raw_transaction /
    transaction_index (never downgrades status or payload), and a
    conflict that enriches nothing returns no id (the row was
    already persisted and queued/decoded by its first arrival;
    pending-retry remains the recovery path). Duplicate keys inside
    one batch are merged first -- ON CONFLICT DO UPDATE cannot
    affect the same row twice in one statement -- preferring the
    row that carries a transaction and, on classification doubt,
    pending over terminal (fail-open to decode, never to entry).
    """
    merged: dict[tuple, dict] = {}
    for row in rows:
        status = row.get("prefilter_status")
        if status not in {None, "failed_transaction",
                          "no_matching_instruction"}:
            raise ValueError(
                "unsupported_raw_notification_prefilter_status")
        index = row.get("transaction_index")
        if (index is not None
                and (isinstance(index, bool)
                     or not isinstance(index, int)
                     or not 0 <= index <= 2**63 - 1)):
            raise ValueError("raw_notification_transaction_index_invalid")
        key = (row["provider"].provider_id, row["signature"],
               row["program_id"])
        existing = merged.get(key)
        if existing is None:
            merged[key] = dict(row)
            continue
        if existing.get("transaction") is None and row.get("transaction") is not None:
            existing["transaction"] = row["transaction"]
            existing["payload"] = row["payload"]
            # Batch 59: the inconclusive flag describes the stored
            # payload's scan, so it follows the payload on replacement.
            existing["scan_inconclusive"] = row.get("scan_inconclusive")
        if existing.get("transaction_index") is None:
            existing["transaction_index"] = index
        if status is None:
            existing["prefilter_status"] = None
        # Batch 18: on duplicate merge the highest admission class
        # wins, so a create sighting keeps the full payload even if
        # the sibling scan was trade/unknown.
        existing_rank = ADMISSION_CLASS_RANK.get(
            existing.get("admission"), 0)
        row_rank = ADMISSION_CLASS_RANK.get(row.get("admission"), 0)
        if row_rank > existing_rank:
            existing["admission"] = row.get("admission")
    unique = list(merged.values())
    if not unique:
        return {}
    async with pool.acquire() as conn:
        fetched = await conn.fetch(
            """INSERT INTO collector_raw_notifications
               (provider_id,signature,slot,program_id,raw_payload,
                raw_transaction,transaction_fetched_at,decode_status,
                decoder_version,last_decode_attempt_at,transaction_index)
               SELECT u.provider_id,u.signature,u.slot,u.program_id,
                      u.raw_payload,u.raw_transaction,
                      CASE WHEN u.raw_transaction IS NULL
                           THEN NULL ELSE now() END,
                      COALESCE(u.prefilter_status,'pending'),
                      CASE WHEN u.prefilter_status IS NULL
                           THEN NULL ELSE $9 END,
                      -- Batch 10: pending rows are born with no
                      -- attempt; stamping now() imposed a 30 s
                      -- backoff on rows deferred by a full queue
                      -- that never had a real decode attempt.
                      CASE WHEN u.prefilter_status IS NULL
                           THEN NULL ELSE now() END,
                      u.transaction_index
               FROM unnest($1::text[],$2::text[],$3::bigint[],
                           $4::text[],$5::jsonb[],$6::jsonb[],
                           $7::text[],$8::bigint[])
                    AS u(provider_id,signature,slot,program_id,
                         raw_payload,raw_transaction,
                         prefilter_status,transaction_index)
               ON CONFLICT(provider_id,signature,program_id) DO UPDATE SET
                 raw_transaction=COALESCE(
                   collector_raw_notifications.raw_transaction,
                   EXCLUDED.raw_transaction),
                 transaction_fetched_at=COALESCE(
                   collector_raw_notifications.transaction_fetched_at,
                   EXCLUDED.transaction_fetched_at),
                 transaction_index=COALESCE(
                   collector_raw_notifications.transaction_index,
                   EXCLUDED.transaction_index)
               WHERE (EXCLUDED.raw_transaction IS NOT NULL
                      AND collector_raw_notifications.raw_transaction
                          IS NULL)
                  OR (EXCLUDED.transaction_index IS NOT NULL
                      AND collector_raw_notifications.transaction_index
                          IS NULL)
               RETURNING id,provider_id,signature,program_id""",
            [row["provider"].provider_id for row in unique],
            [row["signature"] for row in unique],
            [int(row["slot"]) for row in unique],
            [row["program_id"] for row in unique],
            [json.dumps(stored_payload(
                row["payload"], row.get("prefilter_status"),
                admission=row.get("admission"),
                scan_inconclusive=bool(row.get("scan_inconclusive"))))
             for row in unique],
            [json.dumps(row["transaction"])
             if row.get("transaction") is not None else None
             for row in unique],
            [row.get("prefilter_status") for row in unique],
            [row.get("transaction_index") for row in unique],
            DECODER_VERSION,
        )
    return {
        (row["provider_id"], row["signature"], row["program_id"]):
            int(row["id"])
        for row in fetched
    }


async def store_raw_notification(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    program_id: str, payload: dict, prefilter_status: str | None = None,
    transaction_index: int | None = None,
    return_existing: bool = False,
    admission: str | None = None,
    scan_inconclusive: bool = False,
) -> int | None:
    """Persist raw evidence and any conclusive log-only classification in one write."""
    if prefilter_status not in {None, "failed_transaction", "no_matching_instruction"}:
        raise ValueError("unsupported_raw_notification_prefilter_status")
    if (transaction_index is not None
            and (isinstance(transaction_index, bool)
                 or not isinstance(transaction_index, int)
                 or not 0 <= transaction_index <= 2**63 - 1)):
        raise ValueError("raw_notification_transaction_index_invalid")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """INSERT INTO collector_raw_notifications
               (provider_id,signature,slot,program_id,raw_payload,
                decode_status,decoder_version,last_decode_attempt_at,transaction_index)
               VALUES($1,$2,$3,$4,$5::jsonb,COALESCE($6,'pending'),
                      CASE WHEN $6::text IS NULL THEN NULL ELSE $7 END,
                      CASE WHEN $6::text IS NULL THEN NULL ELSE now() END,$8)
               ON CONFLICT(provider_id,signature,program_id) DO UPDATE SET
                 transaction_index=COALESCE(
                   collector_raw_notifications.transaction_index,
                   EXCLUDED.transaction_index),
                 -- Repair-only requeue (batch 9): an origin already
                 -- known to provider B (live pending/terminal, or a
                 -- first repair decode that settled transient) must
                 -- be decodable again; live ingest dedupe is
                 -- unchanged because return_existing defaults False.
                 -- failed_transaction/decode_error stay terminal.
                 decode_status=CASE
                   WHEN $9::boolean
                        AND collector_raw_notifications.decode_attempts < 20
                        AND collector_raw_notifications.decode_status
                        IN ('decoded','no_matching_instruction','expired',
                            'retry_exhausted','transaction_unavailable')
                   THEN 'pending'
                   ELSE collector_raw_notifications.decode_status END,
                 retry_exhausted=CASE
                   WHEN $9::boolean
                        AND collector_raw_notifications.decode_attempts < 20
                        AND collector_raw_notifications.decode_status
                        IN ('decoded','no_matching_instruction','expired',
                            'retry_exhausted','transaction_unavailable')
                   THEN FALSE ELSE collector_raw_notifications.retry_exhausted END
               WHERE EXCLUDED.transaction_index IS NOT NULL OR $9::boolean
               RETURNING id""",
            provider_id, signature, slot, program_id,
            json.dumps(stored_payload(
                payload, prefilter_status, admission=admission,
                scan_inconclusive=scan_inconclusive)),
            prefilter_status, DECODER_VERSION, transaction_index,
            return_existing,
        )
        return int(row["id"]) if row else None


def _scan_watched_instructions(
    notification: dict, program_id: str,
) -> tuple[list[str], int, int] | None:
    """(names, invocations, nameless_ancillary) for ``program_id``.

    Names are attributed only to the current invocation stack frame,
    so a nested CPI instruction cannot be mistaken for the watched
    program's instruction, and ancillary instructions of other
    programs are ignored. Returns None when the log stack is missing,
    malformed, truncated or structurally incomplete (inconclusive:
    callers fail open).

    A watched frame closing without an instruction name is counted
    as ``nameless_ancillary`` only when nested under a watched frame
    that did name its instruction: production Pump/PumpSwap trades
    self-CPI for event emission (invoke [2] with no Instruction line
    in ~80% of pending rows, 2026-12-19), so treating those frames
    as inconclusive made trade sampling never fire. A nameless
    watched frame anywhere else (top level, or under another
    program) stays inconclusive. Callers that need every invocation
    named (the terminal prefilter) must reject nameless_ancillary.
    """
    params = notification.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict) or value.get("err") is not None:
        return None
    logs = value.get("logs")
    if not isinstance(logs, list) or not logs:
        return None
    if any(not isinstance(line, str) for line in logs):
        return None
    if any("log truncated" in line.lower() for line in logs):
        return None
    if sum(len(line.encode("utf-8")) for line in logs) >= 9000:
        return None

    stack: list[dict[str, Any]] = []
    watched_invocations = 0
    watched_instruction_names: list[str] = []
    nameless_ancillary = 0
    for line in logs:
        if line.startswith("Program ") and " invoke [" in line:
            match = re.fullmatch(r"Program (\S+) invoke \[(\d+)\]", line)
            if match is None:
                return None
            invoked_program, depth_text = match.groups()
            if int(depth_text) != len(stack) + 1:
                return None
            stack.append({"program_id": invoked_program, "instruction": None})
            if invoked_program == program_id:
                watched_invocations += 1
            continue

        instruction_match = re.fullmatch(r"Program log: Instruction: ([A-Za-z0-9_]+)", line)
        if instruction_match is not None:
            if not stack:
                return None
            if stack[-1]["program_id"] == program_id:
                if stack[-1]["instruction"] is not None:
                    return None
                raw_name = instruction_match.group(1)
                name = re.sub(r"(?<!^)(?=[A-Z])", "_", raw_name).lower()
                stack[-1]["instruction"] = name
                watched_instruction_names.append(name)
            continue

        if line.startswith("Program ") and (
            line.endswith(" success") or " failed:" in line
        ):
            match = re.match(r"^Program (\S+) (?:success|failed:.*)$", line)
            if match is None or not stack or stack[-1]["program_id"] != match.group(1):
                return None
            frame = stack.pop()
            if frame["program_id"] == program_id and frame["instruction"] is None:
                if any(ancestor["program_id"] == program_id
                       and ancestor["instruction"] is not None
                       for ancestor in stack):
                    nameless_ancillary += 1
                else:
                    return None

    if stack:
        return None
    return watched_instruction_names, watched_invocations, nameless_ancillary


def classify_notification_before_hydration(
    notification: dict, program_id: str, registry: dict | None = None,
) -> str | None:
    """Prefilter only when every watched invocation is IDL-known and unsupported.

    Missing, malformed, truncated, unknown or structurally incomplete logs fail open.
    Instruction names are attributed only to the current invocation stack frame, so a
    nested CPI instruction cannot be mistaken for the watched program's instruction.
    """
    return _classify_from_scan(
        notification, program_id, registry,
        _scan_watched_instructions(notification, program_id))


def _classify_from_scan(notification: dict, program_id: str,
                        registry: dict | None, scanned) -> str | None:
    params = notification.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict):
        return None
    if value.get("err") is not None:
        return "failed_transaction"
    if scanned is None:
        return None
    (watched_instruction_names, watched_invocations,
     nameless_ancillary) = scanned
    # An intact log stack with no invocation of the watched program is
    # independently conclusive; the IDL is needed only to classify its instructions.
    if watched_invocations == 0:
        return "no_matching_instruction"
    known_names = {
        entry.get("name") for entry in (registry or {}).values()
        if isinstance(entry, dict) and entry.get("program_id") == program_id
        and isinstance(entry.get("name"), str)
    }
    if (not known_names or nameless_ancillary
            or len(watched_instruction_names) != watched_invocations):
        return None
    if any(name not in known_names for name in watched_instruction_names):
        return None
    if any(name in SUPPORTED_RELATIONS for name in watched_instruction_names):
        return None
    return "no_matching_instruction"


async def store_raw_yellowstone_notification(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    program_id: str, payload: dict, transaction: dict,
    prefilter_status: str | None = None,
    transaction_index: int | None = None,
    admission: str | None = None,
    scan_inconclusive: bool = False,
) -> int | None:
    """Persist raw gRPC evidence, block order and any conclusive log classification."""
    if prefilter_status not in {None, "failed_transaction", "no_matching_instruction"}:
        raise ValueError("unsupported_raw_notification_prefilter_status")
    if (transaction_index is not None
            and (isinstance(transaction_index, bool)
                 or not isinstance(transaction_index, int)
                 or not 0 <= transaction_index <= 2**63 - 1)):
        raise ValueError("yellowstone_transaction_index_invalid")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """INSERT INTO collector_raw_notifications
               (provider_id,signature,slot,program_id,raw_payload,raw_transaction,
                transaction_fetched_at,decode_status,decoder_version,last_decode_attempt_at,
                transaction_index)
               VALUES($1,$2,$3,$4,$5::jsonb,$6::jsonb,now(),
                      COALESCE($7,'pending'),CASE WHEN $7::text IS NULL THEN NULL ELSE $8 END,now(),$9)
               ON CONFLICT(provider_id,signature,program_id) DO UPDATE SET
                 raw_transaction=COALESCE(collector_raw_notifications.raw_transaction,
                                           EXCLUDED.raw_transaction),
                 transaction_fetched_at=COALESCE(
                   collector_raw_notifications.transaction_fetched_at,
                   EXCLUDED.transaction_fetched_at),
                 transaction_index=COALESCE(collector_raw_notifications.transaction_index,
                                             EXCLUDED.transaction_index)
               RETURNING id""",
            provider_id, signature, slot, program_id,
            json.dumps(stored_payload(
                payload, prefilter_status, admission=admission,
                scan_inconclusive=scan_inconclusive)),
            json.dumps(transaction), prefilter_status, DECODER_VERSION,
            transaction_index,
        )
        return int(row["id"]) if row else None


async def mark_raw_notification_classified(
    pool: asyncpg.Pool, raw_id: int, decode_status: str,
) -> None:
    if decode_status not in {"failed_transaction", "no_matching_instruction"}:
        raise ValueError("unsupported_raw_notification_prefilter_status")
    async with pool.acquire() as conn:
        # Terminal classification: prune payload/transaction per
        # raw_payload_policy (nothing reads them back; metadata + stub stay).
        await conn.execute(
            """UPDATE collector_raw_notifications
               SET decode_status=$2, decoder_version=$3, last_decode_attempt_at=now(),
                   raw_payload=CASE
                     WHEN raw_payload ? '_pruned' THEN raw_payload
                     ELSE jsonb_build_object(
                       '_pruned', TRUE,
                       'prune_reason', 'terminal_classified:' || $2,
                       'original_bytes', pg_column_size(raw_payload),
                       'payload_md5', md5(raw_payload::text))
                   END,
                   raw_transaction=NULL
               WHERE id=$1 AND decode_status='pending'""",
            raw_id, decode_status, DECODER_VERSION,
        )


async def fetch_transaction(
    session: aiohttp.ClientSession, provider: Provider, signature: str,
    slot: int | None = None, caller: str = "decode_get_transaction",
    deadline_seconds: float | None = None,
):
    # The block attempt below waits with the SAME slot budget the
    # getTransaction loop computes inline per attempt (explicit caller
    # deadline wins, hot callers keep their organic-window budget, launch
    # repair its longer one, generic decode the batch-9 default). The
    # block path used to wait WITHOUT any budget, so enabling it could
    # hold a decode worker in the block queue past the caller's deadline
    # and then queue again for getTransaction (hydration audit
    # 2026-12-28).
    slot_deadline_seconds = (
        deadline_seconds
        if deadline_seconds is not None and deadline_seconds > 0
        else 10.0 if caller == "hot_activity_decode"
        else 45.0 if caller == "launch_repair_decode"
        else 20.0)
    # Only the configured provider B may hydrate via getBlock, and only when
    # the operator enabled it. Provider A remains getTransaction/Yellowstone
    # evidence; provenance and the A/B comparison are unchanged. A None from
    # the block path always falls through to the getTransaction path below,
    # so flag-off and fallback behaviour are identical to before.
    if _BLOCK_HYDRATION_CONFIG.enabled and slot is not None:
        provider_ids = configured_provider_ids()
        if len(provider_ids) == 2 and provider.provider_id == provider_ids[1]:
            block_transaction = await _fetch_block_transaction(
                session, provider, signature, slot,
                wait_for_slot=_wait_for_provider_slot,
                record_rate_limit=_record_provider_rate_limit,
                config=_BLOCK_HYDRATION_CONFIG,
                timeout_seconds=HTTP_TIMEOUT_SECONDS,
                commitment=COMMITMENT,
                deadline_seconds=slot_deadline_seconds,
            )
            if block_transaction is not None:
                LOG.debug(
                    "getBlock hydrated provider=%s slot=%s signature=%s",
                    provider.provider_id, slot, signature[:10],
                )
                return block_transaction
            LOG.info(
                "getBlock fallback to getTransaction provider=%s slot=%s signature=%s",
                provider.provider_id, slot, signature[:10],
            )
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getTransaction",
        "params": [signature, {
            "encoding": "json", "commitment": COMMITMENT,
            "maxSupportedTransactionVersion": 1,
        }],
    }
    last_reason = "unknown"
    for attempt in range(GET_TRANSACTION_MAX_ATTEMPTS):
        retry_delay = min(0.5 * (2 ** attempt), 2.0)
        try:
            # Decode is not deadline-free (batch 9): a 429 cooldown
            # must not hold hot signatures until their organic
            # window expires and then spend grants on them. The
            # limiter drops expired waiters without consuming a
            # grant; the row stays pending for bounded retry.
            # Batch 17: hot callers pass an age-derived deadline
            # (EDF in the limiter); the fixed per-caller values
            # remain the default for every other lane.
            await _wait_for_provider_slot(
                provider.provider_id, priority="decode", caller=caller,
                deadline_seconds=(
                    deadline_seconds
                    if deadline_seconds is not None
                    and deadline_seconds > 0
                    else 10.0 if caller == "hot_activity_decode"
                    else 45.0 if caller == "launch_repair_decode"
                    else 20.0))
            headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
            async with session.post(provider.http_url, json=request, headers=headers) as response:
                forbidden = authorization_failure_reason(response.status)
                if forbidden is not None:
                    last_reason = forbidden
                    LOG.warning(
                        "getTransaction authorization rejected provider=%s status=%s fail_closed=true",
                        provider.provider_id, response.status,
                    )
                    break
                if response.status == 429 or response.status >= 500:
                    last_reason = f"http_{response.status}"
                    retry_after = response.headers.get("Retry-After")
                    if response.status == 429:
                        cooldown = _record_provider_rate_limit(provider.provider_id, retry_after)
                        LOG.info(
                            "getTransaction rate limited provider=%s cooldown=%.2fs deferred_to_pending_retry=true",
                            provider.provider_id, cooldown,
                        )
                        break
                    if retry_after:
                        try:
                            retry_delay = min(max(float(retry_after), 0.25), 2.0)
                        except ValueError:
                            pass
                    if attempt + 1 < GET_TRANSACTION_MAX_ATTEMPTS:
                        LOG.info("getTransaction transient provider=%s status=%s retry_in=%.2fs attempt=%s",
                                 provider.provider_id, response.status, retry_delay, attempt + 1)
                        await asyncio.sleep(retry_delay)
                        continue
                    break
                response.raise_for_status()
                body = await response.json(content_type=None)
                if body.get("error"):
                    error = body["error"]
                    code = error.get("code") if isinstance(error, dict) else "unknown"
                    message = error.get("message", "rpc_error") if isinstance(error, dict) else "rpc_error"
                    last_reason = f"rpc_{code}_{str(message)[:100]}"
                    if attempt + 1 < GET_TRANSACTION_MAX_ATTEMPTS and code in (-32005, -32004, -32002):
                        await asyncio.sleep(retry_delay)
                        continue
                    break
                result = body.get("result")
                if result is None:
                    last_reason = "result_null_or_not_indexed"
                return result
        except aiohttp.ClientResponseError as exc:
            forbidden = authorization_failure_reason(exc.status)
            if forbidden is not None:
                last_reason = forbidden
                LOG.warning(
                    "getTransaction authorization rejected provider=%s status=%s fail_closed=true",
                    provider.provider_id, exc.status,
                )
                break
            last_reason = f"http_{exc.status}"
            if attempt + 1 >= GET_TRANSACTION_MAX_ATTEMPTS:
                break
            LOG.info("getTransaction HTTP error provider=%s status=%s retry_in=%.2fs attempt=%s",
                     provider.provider_id, exc.status, retry_delay, attempt + 1)
            await asyncio.sleep(retry_delay)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            # Batch 33: a slot-deadline expiry is queue admission
            # shedding, not an RPC failure. Retrying it immediately
            # re-queues the same waiter, lengthens the decode queue
            # and expires the next waiters (production 2026-12-25:
            # avg slot wait ~11 s, 15 waiters, both providers
            # "TimeoutError" on the same signature). The row stays
            # pending for durable retry; no grant was consumed.
            if isinstance(exc, TimeoutError) and \
                    str(exc) == "rpc_slot_deadline_expired":
                last_reason = "rpc_slot_deadline_expired"
                break
            last_reason = type(exc).__name__
            if attempt + 1 >= GET_TRANSACTION_MAX_ATTEMPTS:
                break
            LOG.info("getTransaction transient provider=%s reason=%s retry_in=%.2fs attempt=%s",
                     provider.provider_id, last_reason, retry_delay, attempt + 1)
            await asyncio.sleep(retry_delay)
        except Exception as exc:
            last_reason = type(exc).__name__
            break
    LOG.warning("getTransaction unavailable provider=%s signature=%s reason=%s",
                provider.provider_id, signature[:10], last_reason)
    return None


def transaction_observed_at(transaction: dict) -> datetime | None:
    result = transaction.get("result") or transaction
    block_time = result.get("blockTime")
    if isinstance(block_time, (int, float)) and block_time > 0:
        return datetime.fromtimestamp(block_time, tz=timezone.utc)
    return None


async def persist_token_launch_record(
    conn, provider_id: str, slot: int, observed_at: datetime | None, event: dict,
    dual_complete: bool = False,
) -> None:
    """Track token launches separately from PumpSwap pool creation."""
    relation = event.get("relation")
    if relation not in {"created", "bought", "sold"}:
        return
    is_create = relation == "created"
    is_pool_create = is_create and event.get("instruction_name") == "create_pool"
    creator = event.get("actor_wallet") if is_create and not is_pool_create else None
    if is_pool_create:
        creator = (event.get("account_map") or {}).get("coin_creator_argument")
        if creator == "11111111111111111111111111111111":
            creator = None
    # A PumpSwap create_pool creates a pool, not the original token. Preserve
    # coin-creator provenance but never promote pool creation time/slot to launch time.
    created_slot = slot if is_create and not is_pool_create else None
    slot_valid = (
        isinstance(slot, int) and not isinstance(slot, bool) and slot > 0)
    observed_valid = (
        isinstance(observed_at, datetime) and observed_at.tzinfo is not None)
    # Complete is quorum evidence (batch 9): a lone provider view
    # stays partial (creator/slot retained, repairable) until the
    # dual pair agrees; it never promotes itself.
    metadata_complete = bool(
        dual_complete
        and is_create and not is_pool_create
        and event.get("program_id") == "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        and isinstance(creator, str) and creator.strip()
        and slot_valid
        and observed_valid
    )
    # Batch 52: a partial row may carry the creation timestamp the
    # create event itself supplies (the blockTime of its own
    # transaction). Carrying it is not a promotion: completeness
    # still requires the dual quorum above, and a later complete
    # record replaces the whole provenance atomically. A pool
    # creation never supplies a launch timestamp.
    event_created_at = observed_at if (
        is_create and not is_pool_create
        and event.get("program_id") == "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        and slot_valid and observed_valid
    ) else None
    created_at = observed_at if metadata_complete else event_created_at
    completeness = "complete" if metadata_complete else "partial"
    await conn.execute(
        """INSERT INTO token_launches
           (mint,creator,created_slot,created_at,program_id,decoder_version,
            completeness,first_seen_provider)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8)
           ON CONFLICT(mint) DO UPDATE SET
             -- Atomic provenance (batch 9): a dual-complete create
             -- replaces creator/slot/at/program together (a partial
             -- coin_creator argument from create_pool must not
             -- survive into complete); a partial never overwrites
             -- fields of an existing complete.
             creator=CASE WHEN EXCLUDED.completeness='complete'
                          THEN EXCLUDED.creator
                          WHEN token_launches.completeness='complete'
                          THEN token_launches.creator
                          ELSE COALESCE(token_launches.creator,
                                        EXCLUDED.creator) END,
             created_slot=CASE WHEN EXCLUDED.completeness='complete'
                               THEN EXCLUDED.created_slot
                               WHEN token_launches.completeness='complete'
                               THEN token_launches.created_slot
                               ELSE COALESCE(token_launches.created_slot,
                                             EXCLUDED.created_slot) END,
             created_at=CASE WHEN EXCLUDED.completeness='complete'
                             THEN EXCLUDED.created_at
                             WHEN token_launches.completeness='complete'
                             THEN token_launches.created_at
                             -- Batch 52: a partial only fills a
                             -- still-missing timestamp with the one
                             -- its own create event supplied; it
                             -- never overwrites an existing one.
                             ELSE COALESCE(token_launches.created_at,
                                           EXCLUDED.created_at) END,
             program_id=CASE WHEN EXCLUDED.completeness='complete'
                             THEN EXCLUDED.program_id
                             WHEN $9::boolean THEN token_launches.program_id
                             WHEN token_launches.completeness='complete'
                             THEN token_launches.program_id
                             WHEN EXCLUDED.creator IS NOT NULL
                             THEN EXCLUDED.program_id ELSE token_launches.program_id END,
             decoder_version=EXCLUDED.decoder_version,
             completeness=CASE
               WHEN token_launches.completeness='complete'
                 OR EXCLUDED.completeness='complete' THEN 'complete'
               ELSE 'partial' END""",
        event["mint"], creator, created_slot, created_at,
        event["program_id"], event["decoder_version"], completeness, provider_id,
        is_pool_create,
    )


async def persist_stream_launch_records(
    pool, provider_id: str, slot: int, transaction: dict, registry: dict,
) -> int:
    """Batch 52: materialize token_launches from the stream's own payload.

    The Yellowstone feed delivers the full confirmed transaction
    inline, so the launch can be registered at stream time instead
    of waiting for the hydration/retry decode of the same create
    event (measured 2026-12-27: stage-1 median 46.6 s, 12.6 % of
    tokens >30 min, while the stream saw the mint ~3 s after
    creation; preselection and snapshots hang off the launch row).
    This is single-source evidence only: persist_token_launch_record
    keeps the row partial until the dual decode completes it, and
    that decode path stays the reconciliation that fills or
    corrects every field it supplies. A failed or undecodable
    payload registers nothing; the durable raw row still flows
    through hydration exactly as before.
    """
    if (transaction.get("meta") or {}).get("err") is not None:
        return 0
    try:
        events = decode_transaction(transaction, registry)
    except Exception as exc:  # noqa: BLE001
        LOG.warning(
            "stream_launch_decode_failed provider=%s reason=%s",
            provider_id, type(exc).__name__)
        return 0
    created_events = [
        event for event in events if event.get("relation") == "created"]
    if not created_events:
        return 0
    observed_at = transaction_observed_at(transaction)
    async with pool.acquire() as conn:
        for event in created_events:
            await persist_token_launch_record(
                conn, provider_id, slot, observed_at, event)
    return len(created_events)


async def _register_decode_launches(
    pool, provider_id: str, slot: int, observed_at: datetime | None,
    events: list, dual_complete: bool = False,
) -> int:
    """Batch 57b: register token launches at decode time.

    Batch 52/57 registered launches from the stream payload, but
    in the production topology that wiring can never fire: the
    Yellowstone gRPC stream is disabled
    (COLLECTOR_PUBLICNODE_GRPC_ENABLED unset) and the live feed
    is the publicnode websocket plus the decode queue, whose
    items carry no inline transaction (verified 2026-12-27:
    0 stream_launch_registered lines in production). The launch
    row therefore only materialized at the end of
    persist_decoded_event -- inside the globally serialized
    decoded-event transaction (advisory lock 731984206, graph and
    delta writes chained behind it) and only when that call
    actually registered it -- leaving stage 1 (create -> launch
    row) at a ~29-38 s median while the decode itself had the
    hydrated transaction, with its blockTime, in hand seconds
    after creation.

    Registering here, on this attempt's own connection and
    before the per-event persistence loop, makes the launch row
    exist as soon as an agreed decoded view contains the create
    event: preselection, snapshots and the discovery catch-up
    branch hang off that row. persist_token_launch_record keeps
    its exact semantics (batches 9/52): a single-source record
    stays partial, carrying only the created_at its own create
    event supplies; a dual-complete record replaces provenance
    atomically; a partial never overwrites an existing row's
    fields. The call inside persist_decoded_event remains as the
    idempotent reconciliation. A registration failure never
    breaks the decode attempt: the event persistence below (and
    bounded retries) still register the launch as before.
    """
    created_events = [
        event for event in events if event.get("relation") == "created"]
    if not created_events:
        return 0
    registered = 0
    async with pool.acquire() as conn:
        for event in created_events:
            try:
                await persist_token_launch_record(
                    conn, provider_id, slot, observed_at, event,
                    dual_complete=dual_complete)
            except Exception as exc:  # noqa: BLE001
                LOG.warning(
                    "decode_launch_register_failed provider=%s mint=%s "
                    "reason=%s",
                    provider_id, event.get("mint"), type(exc).__name__)
                continue
            registered += 1
            LOG.info(
                "decode_launch_registered provider=%s mint=%s",
                provider_id, event["mint"])
    return registered


# Batch 13: canonical balance delta materializes ONLY on exact
# A=B equality of per-provider views. First-writer canonical rows
# let a single provider (or a stale view after a re-decode) decide
# demand/wash/fee-payer while the peer merely avaled the
# instruction. Single view = pending proof, never canonical;
# >=2 views in dispute revoke canonical + capital-flow rows.
DELTA_VIEW_EQUALITY_FIELDS = (
    "slot", "actor_wallet", "mint", "relation", "token_delta_raw",
    "token_decimals", "quote_mint", "quote_delta_raw",
    "quote_decimals", "quote_delta_attribution",
    "wallet_lamport_delta_raw", "transaction_fee_lamports",
    "actor_paid_fee_lamports", "fee_payer_wallet",
    "direction_consistent", "quote_direction_consistent",
    "balance_status",
)


def delta_views_agree(views) -> bool:
    """True iff >=2 distinct providers report identical deltas."""
    providers = {view["provider_id"] for view in views}
    if len(providers) < 2:
        return False
    projections = {
        tuple(view[field] for field in DELTA_VIEW_EQUALITY_FIELDS)
        for view in views
    }
    return len(projections) == 1


async def persist_decoded_event(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    observed_at: datetime | None, received_at: datetime, event: dict,
    transaction: dict, same_actor_token_swap_count: int = 1,
    dual_complete: bool = False,
) -> bool:
    balance_delta = extract_event_balance_deltas(transaction, event)
    actor = event["actor_wallet"]
    mint = event["mint"]
    relation = event["relation"]
    event_index = event["event_index"]
    evidence_time = observed_at or received_at
    note = "IDL instruction; blockTime unavailable, receive time used" if observed_at is None else "IDL instruction decoded from confirmed transaction"
    confidence = 1.0  # Direct on-chain instruction evidence, not beneficial-ownership confidence.

    async with pool.acquire() as conn:
        async with conn.transaction():
            # Sequence IDs are allocated before commit in PostgreSQL. Serialize the
            # small decoded-event write transaction so a later committed ID can
            # never advance the API cursor past an earlier uncommitted event.
            lock_wait_started = time.monotonic()
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984206)
            YELLOWSTONE_STREAM_METRICS.record_pipeline(
                advisory_lock_ms=max(0.0, (time.monotonic() - lock_wait_started) * 1000.0),
            )
            decoded = await conn.fetchrow(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,received_at,decoder_version,account_map)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb)
                   ON CONFLICT(signature,event_index,program_id) DO UPDATE SET
                     slot=EXCLUDED.slot,instruction_name=EXCLUDED.instruction_name,
                     relation=EXCLUDED.relation,actor_wallet=EXCLUDED.actor_wallet,
                     mint=EXCLUDED.mint,provider_id=EXCLUDED.provider_id,
                     observed_at=COALESCE(EXCLUDED.observed_at,collector_decoded_events.observed_at),
                     received_at=GREATEST(collector_decoded_events.received_at,EXCLUDED.received_at),
                     decoder_version=EXCLUDED.decoder_version,account_map=EXCLUDED.account_map
                   RETURNING id""",
                signature, slot, event_index, event["program_id"], event["instruction_name"],
                relation, actor, mint, provider_id, observed_at, received_at,
                event["decoder_version"], json.dumps(event["account_map"]),
            )
            # Preserve each provider's independent view even when the canonical
            # decoded event already exists from the other feed.
            await conn.execute(
                """INSERT INTO collector_decoded_event_sources
                   (signature,slot,event_index,program_id,provider_id,instruction_name,
                    relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb)
                   ON CONFLICT(provider_id,signature,event_index,program_id) DO UPDATE SET
                     slot=EXCLUDED.slot,instruction_name=EXCLUDED.instruction_name,
                     relation=EXCLUDED.relation,actor_wallet=EXCLUDED.actor_wallet,
                     mint=EXCLUDED.mint,decoder_version=EXCLUDED.decoder_version,
                     observed_at=COALESCE(EXCLUDED.observed_at,collector_decoded_event_sources.observed_at),
                     received_at=GREATEST(collector_decoded_event_sources.received_at,EXCLUDED.received_at),
                     account_map=EXCLUDED.account_map""",
                signature, slot, event_index, event["program_id"], provider_id,
                event["instruction_name"], relation, actor, mint,
                event["decoder_version"], observed_at, received_at,
                json.dumps(event["account_map"]),
            )
            if not decoded:
                return False

            await persist_token_launch_record(
                conn, provider_id, slot, observed_at, event,
                dual_complete=dual_complete)

            for entity_id, kind in ((actor, "wallet"), (mint, "token")):
                await conn.execute(
                    """INSERT INTO wallet_graph_nodes
                       (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                       VALUES($1,$2,$1,$3,$3,'solana-idl')
                       ON CONFLICT(entity_id) DO UPDATE SET
                         last_seen_at=GREATEST(wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),
                         updated_at=now()""",
                    entity_id, kind, evidence_time,
                )
            edge = await conn.fetchrow(
                """INSERT INTO wallet_graph_edges
                   (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,$3,$4,$4,0,$5)
                   ON CONFLICT(from_entity_id,to_entity_id,relation) DO UPDATE SET
                     last_seen_at=GREATEST(wallet_graph_edges.last_seen_at,EXCLUDED.last_seen_at),
                     confidence=GREATEST(wallet_graph_edges.confidence,EXCLUDED.confidence)
                   RETURNING id""",
                actor, mint, relation, evidence_time, confidence,
            )
            # Graph evidence key (2026-12-19, migration 122):
            # (signature,event_index,program_id) per provider. The
            # old single row per (signature,event_index) had its
            # provider_id overwritten by the second writer, so dual
            # A/B confirmation was unprovable from evidence and
            # distinct programs sharing an event index collided.
            # event_count counts events, not provider views: only
            # the first evidence row for the key increments it.
            existing_rows = await conn.fetch(
                """SELECT id,edge_id,provider_id FROM wallet_graph_evidence
                   WHERE signature=$1 AND event_index=$2 AND program_id=$3
                   FOR UPDATE""",
                signature, event_index, event["program_id"],
            )
            mine = next((row for row in existing_rows
                         if row["provider_id"] == provider_id), None)
            if mine is None:
                await conn.execute(
                    """INSERT INTO wallet_graph_evidence
                       (edge_id,provider_id,signature,slot,event_index,program_id,
                        observed_at,confidence,note)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
                       ON CONFLICT(signature,event_index,program_id,provider_id)
                         WHERE program_id IS NOT NULL
                       DO UPDATE SET edge_id=EXCLUDED.edge_id,
                         slot=EXCLUDED.slot,observed_at=EXCLUDED.observed_at,
                         confidence=EXCLUDED.confidence,note=EXCLUDED.note""",
                    edge["id"], provider_id, signature, slot, event_index,
                    event["program_id"], evidence_time, confidence, note,
                )
                if not existing_rows:
                    await conn.execute(
                        """UPDATE wallet_graph_edges SET event_count=event_count+1,
                           last_seen_at=GREATEST(last_seen_at,$2) WHERE id=$1""",
                        edge["id"], evidence_time,
                    )
            elif mine["edge_id"] != edge["id"]:
                # Same provider view re-decoded onto a different
                # edge: move only this provider's row; adjust counts
                # only when it was the key's sole row on the old
                # edge / first row on the new edge.
                sole_on_old = not any(
                    row["id"] != mine["id"]
                    and row["edge_id"] == mine["edge_id"]
                    for row in existing_rows)
                first_on_new = not any(
                    row["id"] != mine["id"]
                    and row["edge_id"] == edge["id"]
                    for row in existing_rows)
                if sole_on_old:
                    await conn.execute(
                        """UPDATE wallet_graph_edges
                           SET event_count=GREATEST(0,event_count-1)
                           WHERE id=$1""", mine["edge_id"],
                    )
                await conn.execute(
                    """UPDATE wallet_graph_evidence SET edge_id=$2,slot=$3,
                       observed_at=$4,confidence=$5,note=$6 WHERE id=$1""",
                    mine["id"], edge["id"], slot,
                    evidence_time, confidence, note,
                )
                if first_on_new:
                    await conn.execute(
                        """UPDATE wallet_graph_edges SET event_count=event_count+1,
                           last_seen_at=GREATEST(last_seen_at,$2) WHERE id=$1""",
                        edge["id"], evidence_time,
                    )
            else:
                await conn.execute(
                    """UPDATE wallet_graph_evidence SET slot=$2,
                       observed_at=$3,confidence=$4,note=$5 WHERE id=$1""",
                    mine["id"], slot, evidence_time, confidence, note,
                )
            if balance_delta is not None:
                # Per-provider delta view (batch 12); batch 13
                # materializes the canonical row below only on
                # exact A=B equality of these views.
                await conn.execute(
                    """INSERT INTO collector_event_balance_delta_views
                       (signature,event_index,program_id,provider_id,slot,
                        actor_wallet,mint,relation,token_delta_raw,
                        token_decimals,quote_mint,quote_delta_raw,
                        quote_decimals,quote_delta_attribution,
                        wallet_lamport_delta_raw,transaction_fee_lamports,
                        actor_paid_fee_lamports,fee_payer_wallet,
                        direction_consistent,quote_direction_consistent,
                        balance_status,observed_at,received_at)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
                              $14,$15,$16,$17,$18,$19,$20,$21,$22,$23)
                       ON CONFLICT(signature,event_index,program_id,provider_id)
                       DO UPDATE SET slot=EXCLUDED.slot,
                         actor_wallet=EXCLUDED.actor_wallet,
                         mint=EXCLUDED.mint,relation=EXCLUDED.relation,
                         token_delta_raw=EXCLUDED.token_delta_raw,
                         token_decimals=EXCLUDED.token_decimals,
                         quote_mint=EXCLUDED.quote_mint,
                         quote_delta_raw=EXCLUDED.quote_delta_raw,
                         quote_decimals=EXCLUDED.quote_decimals,
                         quote_delta_attribution=EXCLUDED.quote_delta_attribution,
                         wallet_lamport_delta_raw=EXCLUDED.wallet_lamport_delta_raw,
                         transaction_fee_lamports=EXCLUDED.transaction_fee_lamports,
                         actor_paid_fee_lamports=EXCLUDED.actor_paid_fee_lamports,
                         fee_payer_wallet=EXCLUDED.fee_payer_wallet,
                         direction_consistent=EXCLUDED.direction_consistent,
                         quote_direction_consistent=EXCLUDED.quote_direction_consistent,
                         balance_status=EXCLUDED.balance_status,
                         observed_at=COALESCE(EXCLUDED.observed_at,
                           collector_event_balance_delta_views.observed_at),
                         received_at=GREATEST(
                           collector_event_balance_delta_views.received_at,
                           EXCLUDED.received_at)""",
                    signature, event_index, event["program_id"], provider_id,
                    slot, actor, mint, relation,
                    balance_delta["token_delta_raw"],
                    balance_delta["token_decimals"], balance_delta["quote_mint"],
                    balance_delta["quote_delta_raw"],
                    balance_delta["quote_decimals"],
                    balance_delta["quote_delta_attribution"],
                    balance_delta["wallet_lamport_delta_raw"],
                    balance_delta["transaction_fee_lamports"],
                    balance_delta["actor_paid_fee_lamports"],
                    balance_delta["fee_payer_wallet"],
                    balance_delta["direction_consistent"],
                    balance_delta["quote_direction_consistent"],
                    balance_delta["balance_status"], observed_at, received_at,
                )
            delta_agree = False
            if balance_delta is not None:
                views = await conn.fetch(
                    """SELECT provider_id,slot,actor_wallet,mint,relation,
                              token_delta_raw,token_decimals,quote_mint,
                              quote_delta_raw,quote_decimals,
                              quote_delta_attribution,
                              wallet_lamport_delta_raw,
                              transaction_fee_lamports,
                              actor_paid_fee_lamports,fee_payer_wallet,
                              direction_consistent,
                              quote_direction_consistent,balance_status
                       FROM collector_event_balance_delta_views
                       WHERE signature=$1 AND event_index=$2
                         AND program_id=$3""",
                    signature, event_index, event["program_id"])
                delta_agree = delta_views_agree(views)
                if delta_agree:
                    if balance_delta is not None:
                        await conn.execute(
                            """INSERT INTO collector_event_balance_deltas
                               (signature,slot,event_index,program_id,provider_id,actor_wallet,mint,relation,
                                token_delta_raw,token_decimals,quote_mint,quote_delta_raw,quote_decimals,
                                quote_delta_attribution,wallet_lamport_delta_raw,transaction_fee_lamports,
                                actor_paid_fee_lamports,fee_payer_wallet,direction_consistent,
                                quote_direction_consistent,balance_status,details,observed_at,received_at)
                               VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
                                      $18,$19,$20,$21,$22::jsonb,$23,$24)
                               ON CONFLICT(signature,event_index,program_id) DO UPDATE SET
                                 provider_id=EXCLUDED.provider_id,actor_wallet=EXCLUDED.actor_wallet,
                                 mint=EXCLUDED.mint,relation=EXCLUDED.relation,
                                 token_delta_raw=EXCLUDED.token_delta_raw,token_decimals=EXCLUDED.token_decimals,
                                 quote_mint=EXCLUDED.quote_mint,quote_delta_raw=EXCLUDED.quote_delta_raw,
                                 quote_decimals=EXCLUDED.quote_decimals,
                                 quote_delta_attribution=EXCLUDED.quote_delta_attribution,
                                 wallet_lamport_delta_raw=EXCLUDED.wallet_lamport_delta_raw,
                                 transaction_fee_lamports=EXCLUDED.transaction_fee_lamports,
                                 actor_paid_fee_lamports=EXCLUDED.actor_paid_fee_lamports,
                                 fee_payer_wallet=EXCLUDED.fee_payer_wallet,
                                 direction_consistent=EXCLUDED.direction_consistent,
                                 quote_direction_consistent=EXCLUDED.quote_direction_consistent,
                                 balance_status=EXCLUDED.balance_status,details=EXCLUDED.details,
                                 observed_at=COALESCE(EXCLUDED.observed_at,collector_event_balance_deltas.observed_at),
                                 received_at=GREATEST(collector_event_balance_deltas.received_at,EXCLUDED.received_at)""",
                            signature, slot, event_index, event["program_id"], provider_id,
                            actor, mint, relation, balance_delta["token_delta_raw"],
                            balance_delta["token_decimals"], balance_delta["quote_mint"],
                            balance_delta["quote_delta_raw"], balance_delta["quote_decimals"],
                            balance_delta["quote_delta_attribution"],
                            balance_delta["wallet_lamport_delta_raw"],
                            balance_delta["transaction_fee_lamports"],
                            balance_delta["actor_paid_fee_lamports"], balance_delta["fee_payer_wallet"],
                            balance_delta["direction_consistent"], balance_delta["quote_direction_consistent"],
                            balance_delta["balance_status"], json.dumps(balance_delta["details"]),
                            observed_at, received_at,
                        )

                else:
                    # Single view (unproven) or dispute: canonical
                    # and derived flow must not exist. Revoke any
                    # legacy/first-writer row in the same tx.
                    await conn.execute(
                        """DELETE FROM collector_event_balance_deltas
                           WHERE signature=$1 AND event_index=$2
                             AND program_id=$3""",
                        signature, event_index, event["program_id"])
                    await conn.execute(
                        """DELETE FROM collector_capital_flow_events
                           WHERE signature=$1 AND event_index=$2
                             AND program_id=$3""",
                        signature, event_index, event["program_id"])
                    if len({v["provider_id"] for v in views}) >= 2:
                        LOG.warning(
                            "delta_view_dispute_revoked signature=%s "
                            "providers=%s", signature[:10],
                            ",".join(sorted(
                                v["provider_id"] for v in views)))
            if delta_agree and relation in {"bought", "sold"}:
                flow = classify_capital_flow_event(
                    relation, balance_delta, same_actor_token_swap_count,
                    {
                        "quote_mint": event.get("quote_mint"),
                        "quote_amount_raw": event.get("instruction_quote_amount_raw"),
                        "quote_decimals": event.get("instruction_quote_decimals"),
                        "source": event.get("instruction_quote_source"),
                    },
                )
                await conn.execute(
                    """INSERT INTO collector_capital_flow_events
                       (signature,slot,event_index,program_id,provider_id,actor_wallet,
                        token_mint,quote_mint,direction,quote_amount_raw,quote_decimals,
                        attribution_status,source_attribution,observed_at,decoder_version,details)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb)
                       ON CONFLICT(signature,event_index,program_id) DO UPDATE SET
                         provider_id=EXCLUDED.provider_id,actor_wallet=EXCLUDED.actor_wallet,
                         token_mint=EXCLUDED.token_mint,quote_mint=EXCLUDED.quote_mint,
                         direction=EXCLUDED.direction,quote_amount_raw=EXCLUDED.quote_amount_raw,
                         quote_decimals=EXCLUDED.quote_decimals,
                         attribution_status=EXCLUDED.attribution_status,
                         source_attribution=EXCLUDED.source_attribution,
                         observed_at=GREATEST(collector_capital_flow_events.observed_at,EXCLUDED.observed_at),
                         decoder_version=EXCLUDED.decoder_version,details=EXCLUDED.details""",
                    signature, slot, event_index, event["program_id"], provider_id,
                    actor, mint, flow["quote_mint"], flow["direction"],
                    flow["quote_amount_raw"], flow["quote_decimals"],
                    flow["attribution_status"], flow["source_attribution"],
                    evidence_time, event["decoder_version"], json.dumps(flow["details"]),
                )
            return True


async def persist_transfer_observations(
    pool: asyncpg.Pool, provider_id: str, signature: str, slot: int,
    observed_at: datetime | None, received_at: datetime, transaction: dict,
) -> int:
    """Persist provider observations; materialize source links only on exact 2-provider agreement."""
    transfers = decode_direct_transfers(transaction)
    evidence_time = observed_at or received_at
    persisted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for transfer in transfers:
                await conn.execute(
                    """INSERT INTO collector_transfer_observations
                       (signature,event_index,program_id,provider_id,slot,source_wallet,
                        destination_wallet,asset_mint,amount_raw,decimals,transfer_kind,observed_at)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::numeric,$10,$11,$12)
                       ON CONFLICT(signature,event_index,program_id,provider_id) DO NOTHING""",
                    signature, transfer["event_index"], transfer["program_id"], provider_id,
                    slot, transfer["source_wallet"], transfer["destination_wallet"],
                    transfer["asset_mint"], transfer["amount_raw"], transfer["decimals"],
                    transfer["transfer_kind"], evidence_time,
                )
                agreement = await conn.fetchval(
                    """SELECT COUNT(DISTINCT provider_id)
                       FROM collector_transfer_observations
                       WHERE signature=$1 AND event_index=$2 AND program_id=$3
                         AND source_wallet=$4 AND destination_wallet=$5 AND asset_mint=$6
                         AND amount_raw=$7::numeric AND decimals=$8 AND transfer_kind=$9""",
                    signature, transfer["event_index"], transfer["program_id"],
                    transfer["source_wallet"], transfer["destination_wallet"],
                    transfer["asset_mint"], transfer["amount_raw"], transfer["decimals"],
                    transfer["transfer_kind"],
                )
                if int(agreement or 0) < 2:
                    continue
                await conn.execute(
                    """INSERT INTO collector_wallet_funding_links
                       (source_wallet,destination_wallet,signature,event_index,program_id,slot,
                        asset_mint,amount_raw,decimals,transfer_kind,observed_at,provider_id,
                        evidence_status,provider_agreement_count)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8::numeric,$9,$10,$11,$12,'direct_transfer',2)
                       ON CONFLICT(signature,event_index,program_id,source_wallet,destination_wallet,asset_mint,transfer_kind)
                       DO UPDATE SET provider_agreement_count=2,
                         observed_at=GREATEST(collector_wallet_funding_links.observed_at,EXCLUDED.observed_at)""",
                    transfer["source_wallet"], transfer["destination_wallet"], signature,
                    transfer["event_index"], transfer["program_id"], slot, transfer["asset_mint"],
                    transfer["amount_raw"], transfer["decimals"], transfer["transfer_kind"],
                    evidence_time, provider_id,
                )
                persisted += 1
    return persisted


async def fetch_transaction_with_fallback(
    session: aiohttp.ClientSession, provider: Provider,
    providers: dict[str, Provider],
    signature: str,
):
    """Hydrate a notification through its source RPC, then the independent peer RPC.

    Provider provenance remains attached to the original notification; fallback
    only supplies the canonical transaction payload and never creates a second event.
    """
    transaction = await fetch_transaction(session, provider, signature)
    if transaction is not None:
        return transaction
    for fallback in providers.values():
        if fallback.provider_id == provider.provider_id:
            continue
        LOG.info("getTransaction fallback primary=%s fallback=%s signature=%s",
                 provider.provider_id, fallback.provider_id, signature[:10])
        transaction = await fetch_transaction(session, fallback, signature)
        if transaction is not None:
            return transaction
    return None


_SIGNATURE_HYDRATION_TASKS: dict[tuple, asyncio.Task] = {}
# A Solana transaction signature is immutable. Keep complete dual-provider
# hydration results briefly so the same transaction observed by both WSS feeds
# (or multiple subscribed programs) does not trigger another pair of HTTP calls.
# Partial results are never cached: missing provider evidence must be retried.
_SIGNATURE_HYDRATION_CACHE: dict[tuple, tuple[float, list[tuple[Provider, dict]]]] = {}
_SIGNATURE_HYDRATION_CACHE_TTL_SECONDS = 300.0
# Batch 38 (collector cgroup OOM, 2026-12-25 23:47 UTC and 2026-12-26
# 05:53 UTC): the entry caps below used to be 10_000 / 20_000 while
# expiry was lazy -- an expired entry was only dropped when its own
# key was re-read or an insert happened at the cap. At production
# hydration rates (~40 signatures/min x 2 providers) the dicts grew
# toward the caps instead of the 300 s TTL window, retaining full
# getTransaction payloads (~14 KB of JSON, ~60-85 KB as Python
# objects) for hours: ~14k provider entries x ~70 KB ~= 1 GB, and
# the kernel OOM-killed the worker at the 1.5 GiB cgroup limit after
# ~3 h of uptime. The legitimate 300 s working set is only a few
# hundred entries; the caps are now sized to that window with
# headroom, and expired entries are swept proactively on insert and
# from the diagnostics loop (see _sweep_expired_transaction_caches).
_SIGNATURE_HYDRATION_CACHE_MAX_ENTRIES = 1_024
_SIGNATURE_HYDRATION_LOCK = asyncio.Lock()
# Batch 33: per-provider partial hydration cache. A signature is
# immutable, so a provider view already fetched stays valid for the
# same short window; when the other provider times out, the durable
# retry must spend its grant only on the missing provider instead
# of re-fetching both sides of the quorum pair. Provenance is kept
# per provider; a cached view never substitutes the other provider.
_PROVIDER_TRANSACTION_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}
_PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES = 2_048


def _sweep_expired_transaction_caches(now: float) -> dict[str, int]:
    """Drop every expired hydration-cache entry; return removal counts.

    Synchronous on purpose: callers hold no await between the sweep
    and the insert that follows it, so single-threaded asyncio keeps
    the caches bounded by the TTL window instead of by their caps.
    """
    removed_provider = 0
    for key, (expiry, _tx) in list(_PROVIDER_TRANSACTION_CACHE.items()):
        if expiry <= now:
            _PROVIDER_TRANSACTION_CACHE.pop(key, None)
            removed_provider += 1
    removed_hydration = 0
    for key, (expiry, _txs) in list(_SIGNATURE_HYDRATION_CACHE.items()):
        if expiry <= now:
            _SIGNATURE_HYDRATION_CACHE.pop(key, None)
            removed_hydration += 1
    return {
        "provider_entries_removed": removed_provider,
        "hydration_entries_removed": removed_hydration,
    }


def _process_rss_bytes() -> int | None:
    """Current process RSS from /proc/self/status (Linux), else None."""
    try:
        with open("/proc/self/status", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _transaction_cache_metrics_snapshot() -> dict[str, int | None]:
    return {
        "rss_bytes": _process_rss_bytes(),
        "provider_transaction_cache_entries": len(_PROVIDER_TRANSACTION_CACHE),
        "provider_transaction_cache_max_entries":
            _PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES,
        "hydration_cache_entries": len(_SIGNATURE_HYDRATION_CACHE),
        "hydration_cache_max_entries": _SIGNATURE_HYDRATION_CACHE_MAX_ENTRIES,
        "hydration_tasks": len(_SIGNATURE_HYDRATION_TASKS),
        "decode_queue_active_ids": len(_DECODE_QUEUE_ACTIVE_IDS),
        "decode_queue_active_signatures":
            len(_DECODE_QUEUE_ACTIVE_SIGNATURES),
        "active_decode_signatures": len(_ACTIVE_DECODE_SIGNATURES),
    }


async def load_prehydrated_provider_transactions(
    pool: asyncpg.Pool, signature: str, slot: int,
    providers: dict[str, Provider],
) -> dict[str, dict]:
    """Reuse durable provider-specific transactions without crossing provider provenance."""
    if not providers:
        return {}
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT provider_id,raw_transaction FROM collector_raw_notifications
               WHERE signature=$1 AND slot=$2 AND provider_id=ANY($3::text[])
                 AND raw_transaction IS NOT NULL""",
            signature, slot, list(providers),
        )
    transactions: dict[str, dict] = {}
    conflicts: set[str] = set()
    for row in rows:
        provider_id = str(row["provider_id"])
        payload = row["raw_transaction"]
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (TypeError, ValueError):
                continue
        if (provider_id not in providers or not isinstance(payload, dict)
                or isinstance(payload.get("slot"), bool)
                or payload.get("slot") != slot
                or not isinstance(payload.get("transaction"), dict)
                or not isinstance(payload.get("meta"), dict)):
            continue
        transaction_signatures = (payload.get("transaction") or {}).get("signatures") or []
        if not transaction_signatures or transaction_signatures[0] != signature:
            continue
        if payload.get("signature") is not None and payload.get("signature") != signature:
            continue
        previous = transactions.get(provider_id)
        if previous is not None and json.dumps(previous, sort_keys=True) != json.dumps(payload, sort_keys=True):
            conflicts.add(provider_id)
        else:
            transactions[provider_id] = payload
    for provider_id in conflicts:
        transactions.pop(provider_id, None)
        LOG.warning(
            "prehydrated_provider_transaction_conflict provider=%s signature=%s fail_closed=true",
            provider_id, signature[:10],
        )
    return transactions


async def fetch_transactions_from_providers(
    session: aiohttp.ClientSession, preferred: Provider,
    providers: dict[str, Provider] | None, signature: str,
    prehydrated: dict[str, dict] | None = None,
    slot: int | None = None, caller: str = "decode_get_transaction",
    only_provider_ids: set[str] | None = None,
    deadline_seconds: float | None = None,
) -> list[tuple[Provider, dict]]:
    """Hydrate a signature once per burst and short cache window, retaining provenance.

    Multiple websocket notifications can represent the same signature (one per
    provider/program). Share in-flight and recently completed dual-provider reads;
    each raw row still independently validates slot, transaction status and
    provider agreement. Failed/missing provider responses are never cached and
    remain eligible for durable retry.

    ``only_provider_ids`` (hot graph finalization, 2026-12-19):
    RPC is spent only on those providers; every other view must
    come from ``prehydrated`` durable evidence or stays missing.
    Such partial hydrations are never cached/shared with full ones.
    """
    loop = asyncio.get_running_loop()
    cache_key = (signature, tuple(sorted(only_provider_ids or ())))
    async with _SIGNATURE_HYDRATION_LOCK:
        now = loop.time()
        cached = _SIGNATURE_HYDRATION_CACHE.get(cache_key)
        if cached is not None:
            expires_at, transactions = cached
            if expires_at > now:
                return list(transactions)
            _SIGNATURE_HYDRATION_CACHE.pop(cache_key, None)

        task = _SIGNATURE_HYDRATION_TASKS.get(cache_key)
        if task is None:
            ordered = [preferred]
            if providers:
                ordered.extend(
                    item for item in providers.values()
                    if item.provider_id != preferred.provider_id
                )

            async def hydrate():
                supplied = prehydrated or {}

                async def fetch(item: Provider):
                    transaction = supplied.get(item.provider_id)
                    if transaction is not None:
                        return item, transaction
                    if only_provider_ids is not None \
                            and item.provider_id not in only_provider_ids:
                        return item, None
                    provider_key = (signature, item.provider_id)
                    cached_view = _PROVIDER_TRANSACTION_CACHE.get(provider_key)
                    if cached_view is not None:
                        expires_at, cached_transaction = cached_view
                        if expires_at > loop.time():
                            return item, cached_transaction
                        _PROVIDER_TRANSACTION_CACHE.pop(provider_key, None)
                    transaction = await fetch_transaction(
                        session, item, signature, slot=slot, caller=caller,
                        deadline_seconds=deadline_seconds,
                    )
                    if transaction is not None:
                        cache_now = loop.time()
                        # Batch 38: sweep expired entries on every
                        # insert, not only at the cap -- with lazy
                        # expiry this dict grew to the cap (20_000
                        # full transactions) and OOM-killed the
                        # worker. FIFO eviction at the cap remains as
                        # the backstop for bursts inside the TTL.
                        _sweep_expired_transaction_caches(cache_now)
                        while len(_PROVIDER_TRANSACTION_CACHE) >= \
                                _PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES:
                            _PROVIDER_TRANSACTION_CACHE.pop(
                                next(iter(_PROVIDER_TRANSACTION_CACHE)))
                        _PROVIDER_TRANSACTION_CACHE[provider_key] = (
                            cache_now + _SIGNATURE_HYDRATION_CACHE_TTL_SECONDS,
                            transaction,
                        )
                    return item, transaction

                results = await asyncio.gather(*(fetch(item) for item in ordered))
                hydrated = [(item, transaction) for item, transaction in results
                            if transaction is not None]
                if only_provider_ids is None and len(ordered) >= 2 and len(hydrated) == len(ordered):
                    cache_now = loop.time()
                    # Batch 38: same proactive sweep as the provider
                    # cache (this loop already swept this dict; the
                    # shared helper now sweeps both atomically).
                    _sweep_expired_transaction_caches(cache_now)
                    while len(_SIGNATURE_HYDRATION_CACHE) >= _SIGNATURE_HYDRATION_CACHE_MAX_ENTRIES:
                        _SIGNATURE_HYDRATION_CACHE.pop(next(iter(_SIGNATURE_HYDRATION_CACHE)))
                    _SIGNATURE_HYDRATION_CACHE[cache_key] = (
                        cache_now + _SIGNATURE_HYDRATION_CACHE_TTL_SECONDS, hydrated,
                    )
                return hydrated

            task = asyncio.create_task(hydrate())
            _SIGNATURE_HYDRATION_TASKS[cache_key] = task

            def forget_completed(completed: asyncio.Task) -> None:
                # A cancelled waiter must not leave a completed task cached forever.
                if _SIGNATURE_HYDRATION_TASKS.get(cache_key) is completed:
                    _SIGNATURE_HYDRATION_TASKS.pop(cache_key, None)

            task.add_done_callback(forget_completed)

    # Shield shared work from cancellation of one notification consumer.
    return list(await asyncio.shield(task))


def decoded_event_fingerprint(events: list[dict]) -> str:
    """Canonical decoded instruction projection used to compare provider views."""
    return json.dumps(events, sort_keys=True, separators=(",", ":"))


def decoded_view_fingerprint(events: list[dict], transaction: dict) -> str:
    """Instruction + balance-delta projection for A/B comparison.

    Batch 10: the delta table keeps one row per event (first writer
    wins), so a delta only one provider reported used to decide
    wash/organic while the other provider merely avaled the
    instruction. Including each view's extracted deltas in the
    fingerprint makes A/B delta disagreement a decode conflict
    (pending, fail-closed) instead of silent single-provider truth.
    """
    deltas = []
    for event in events:
        if event.get("relation") not in ("bought", "sold"):
            continue
        delta = extract_event_balance_deltas(transaction, event)
        if delta is None:
            deltas.append(None)
        else:
            deltas.append([
                delta.get("token_delta_raw"), delta.get("token_decimals"),
                delta.get("quote_mint"), delta.get("quote_delta_raw"),
                delta.get("quote_decimals"),
                delta.get("direction_consistent"),
                delta.get("balance_status"),
                # Batch 11: fee payer / lamport / quote direction
                # disagreement is a decode conflict too, never
                # first-writer truth (cross-wallet wash reads
                # fee_payer_wallet from the canonical delta).
                delta.get("fee_payer_wallet"),
                delta.get("wallet_lamport_delta_raw"),
                delta.get("transaction_fee_lamports"),
                delta.get("actor_paid_fee_lamports"),
                delta.get("quote_direction_consistent"),
                delta.get("quote_delta_attribution"),
                delta.get("token_delta_attribution"),
            ])
    return json.dumps(
        {"events": events, "deltas": deltas},
        sort_keys=True, separators=(",", ":"), default=str)


async def mark_decode_attempt_started(
    pool: asyncpg.Pool, raw_id: int, *,
    queue_dispatch_us: int | None = None,
    queue_wait_us: int | None = None,
    decode_semaphore_wait_us: int | None = None,
    yellowstone_trace: bool = False,
    received_monotonic_ns: int | None = None,
    host_boot_id: str | None = None,
    time_namespace_id: str | None = None,
) -> tuple[int, bool] | None:
    """Count an attempt and identify whether its raw row originated in Yellowstone."""
    async with pool.acquire() as conn:
        value = await conn.fetchrow(
            """UPDATE collector_raw_notifications SET
                 decode_attempts=decode_attempts+1,
                 retry_exhausted=(decode_attempts+1 >= 20),
                 retry_exhaustion_reason=CASE
                   WHEN decode_attempts+1 >= 20 THEN 'max_decode_attempts'
                   ELSE NULL END,
                 last_decode_attempt_at=now(),
                 decode_first_claimed_at=COALESCE(
                   decode_first_claimed_at, clock_timestamp()),
                 yellowstone_queue_dispatch_us=CASE WHEN $6::boolean AND $3::bigint IS NOT NULL
                   THEN $3::bigint ELSE yellowstone_queue_dispatch_us END,
                 yellowstone_queue_wait_us=CASE WHEN $6::boolean AND $4::bigint IS NOT NULL
                   THEN $4::bigint ELSE yellowstone_queue_wait_us END,
                 yellowstone_decode_semaphore_wait_us=CASE WHEN $6::boolean AND $5::bigint IS NOT NULL
                   THEN $5::bigint ELSE yellowstone_decode_semaphore_wait_us END,
                 yellowstone_decode_started_at=CASE
                   WHEN ($6::boolean OR yellowstone_raw_persist_batch_us IS NOT NULL)
                        AND yellowstone_decode_started_at IS NULL
                   THEN clock_timestamp() ELSE yellowstone_decode_started_at END,
                 yellowstone_stream_received_monotonic_ns=CASE
                   WHEN $6::boolean AND $7::bigint IS NOT NULL
                   THEN $7::bigint ELSE yellowstone_stream_received_monotonic_ns END,
                 yellowstone_host_boot_id=CASE
                   WHEN $6::boolean AND $8::text IS NOT NULL
                   THEN $8::text ELSE yellowstone_host_boot_id END,
                 yellowstone_time_namespace_id=CASE
                   WHEN $6::boolean AND $9::text IS NOT NULL
                   THEN $9::text ELSE yellowstone_time_namespace_id END
               WHERE id=$1
                 AND decode_attempts < 20
                 AND (
                   decode_status IN ('pending','transaction_unavailable')
                   OR (
                     decode_status IN ('decoded','no_matching_instruction')
                     AND decoder_version IS DISTINCT FROM $2
                   )
                 )
               RETURNING decode_attempts,
                 ($6::boolean OR yellowstone_raw_persist_batch_us IS NOT NULL)
                   AS yellowstone_trace""",
            raw_id, DECODER_VERSION,
            queue_dispatch_us, queue_wait_us, decode_semaphore_wait_us,
            yellowstone_trace, received_monotonic_ns, host_boot_id, time_namespace_id,
        )
    return (int(value["decode_attempts"]), bool(value["yellowstone_trace"])) \
        if value is not None else None


def _decode_views_disputed(
    provider_transactions: list[tuple[Provider, dict]],
    expected_sources: int,
    slots_match: bool,
    failure_states: list[bool],
    attempt_number: int = 1,
) -> bool:
    """True when the A/B views disagree enough to ask the tiebreaker.

    A dispute is a persistent missing provider, a slot mismatch, differing
    failure states, or differing raw payloads (same raw payload always
    decodes to the same fingerprint). A merely absent view on the first two
    attempts is usually indexing/429 lag, not evidence of disagreement, so
    it stays pending for the ordinary A/B retry instead of spending Alchemy
    CU. Single-source mode (``expected_sources != 2``) never disputes.
    """
    if expected_sources != 2:
        return False
    if len(provider_transactions) < expected_sources:
        return attempt_number >= 3
    if not slots_match:
        return True
    if len(set(failure_states)) > 1:
        return True
    raw_payloads = {
        json.dumps(transaction, sort_keys=True)
        for _, transaction in provider_transactions
    }
    return len(raw_payloads) > 1


def decode_pair_complete(provider_transactions, expected_provider_ids) -> bool:
    """Completeness by provider identity, never by count (2026-12-19).

    A tiebreaker-resolved pair [(A, tx), (alchemy, tx)] has count 2
    but is NOT the A/B pair: treating it as complete marked the raw
    row terminal, so B was never retried and graph/flow dual
    confirmation stayed unreachable forever for that signature.
    """
    return {source.provider_id for source, _ in provider_transactions} \
        == set(expected_provider_ids)


def decode_pending_reason(provider_transactions, expected_provider_ids) -> str:
    present = {source.provider_id for source, _ in provider_transactions}
    missing = sorted(set(expected_provider_ids) - present)
    extra = sorted(present - set(expected_provider_ids))
    if extra:
        return ("tiebreaker_without_ab_complete:missing="
                + ",".join(missing) + ":extra=" + ",".join(extra))
    return "ab_incomplete:missing=" + ",".join(missing)


# Batch 18 lease: one in-flight decode per signature across
# processes, on the sentinel row (signature, '', '*') -- no
# migration needed. The old per-(signature, provider) row with a
# per-process owner let the same process reacquire instantly and
# only leased the primary while the fetch spends grants on both
# providers, so duplicate dual decodes still raced. Owner is now
# per attempt (uuid4), released in a finally on completion; the
# 120 s expiry only bounds a crashed holder (fetch deadlines are
# <=45 s, so no renewal loop is needed).
DECODE_LEASE_SECONDS = 120
_DECODE_LEASE_HELD_COUNT = 0
_DECODE_LEASE_UNAVAILABLE_COUNT = 0
_DECODE_LEASE_RELEASE_FAILURE_COUNT = 0


async def acquire_signature_decode_lease(pool, signature):
    """Owner token if this attempt holds the lease, else None.

    Fail-soft on DB error: returns a token with no row behind it
    (release is then a no-op) so decode proceeds -- pacing is still
    global -- and the failure is logged and counted.
    """
    global _DECODE_LEASE_HELD_COUNT, _DECODE_LEASE_UNAVAILABLE_COUNT
    owner = uuid.uuid4().hex
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """INSERT INTO collector_signature_decode_leases
                   (signature,program_id,provider_id,lease_owner,leased_until)
                   VALUES($1,'','*',$2,now()+make_interval(secs=>$3::double precision))
                   ON CONFLICT(signature,program_id,provider_id) DO UPDATE
                     SET lease_owner=EXCLUDED.lease_owner,
                         leased_until=EXCLUDED.leased_until
                     WHERE collector_signature_decode_leases.leased_until<=now()
                   RETURNING lease_owner""",
                signature, owner, float(DECODE_LEASE_SECONDS))
    except Exception as exc:
        _DECODE_LEASE_UNAVAILABLE_COUNT += 1
        LOG.warning("decode_lease_unavailable error_type=%s total=%s",
                    type(exc).__name__, _DECODE_LEASE_UNAVAILABLE_COUNT)
        return owner
    if row is None:
        _DECODE_LEASE_HELD_COUNT += 1
        return None
    return owner


async def release_signature_decode_lease(pool, signature, owner):
    """Release only our own sentinel row; fail-soft, logged/counted."""
    global _DECODE_LEASE_RELEASE_FAILURE_COUNT
    if owner is None:
        return
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """DELETE FROM collector_signature_decode_leases
                   WHERE signature=$1 AND program_id=''
                     AND provider_id='*' AND lease_owner=$2""",
                signature, owner)
    except Exception as exc:
        _DECODE_LEASE_RELEASE_FAILURE_COUNT += 1
        LOG.warning("decode_lease_release_failed error_type=%s total=%s",
                    type(exc).__name__,
                    _DECODE_LEASE_RELEASE_FAILURE_COUNT)


async def persist_provider_decode_view(pool, signature, slot, provider_id,
                                       status, event_count=0, digest=None):
    """Persist one provider's partial view (batch 12), fail-soft."""
    view_status = {
        "decoded": "decoded",
        "no_matching_instruction": "no_matching_instruction",
        "pending": "pending",
        "transaction_unavailable": "unavailable",
    }.get(status, "pending")
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_provider_decode_views
                   (signature,program_id,provider_id,slot,view_status,
                    event_count,view_digest,observed_at)
                   VALUES($1,'',$2,$3,$4,$5,$6,now())
                   ON CONFLICT(signature,program_id,provider_id) DO UPDATE
                     SET slot=EXCLUDED.slot,view_status=EXCLUDED.view_status,
                         event_count=EXCLUDED.event_count,
                         view_digest=EXCLUDED.view_digest,
                         observed_at=now()""",
                signature, provider_id, slot, view_status,
                int(event_count), digest)
    except Exception as exc:
        LOG.warning("provider_decode_view_persist_failed error_type=%s",
                    type(exc).__name__)



async def decode_and_persist(
    pool: asyncpg.Pool, session: aiohttp.ClientSession, provider: Provider,
    raw_id: int, signature: str, slot: int, received_at: datetime,
    registry: dict, providers: dict[str, Provider] | None = None,
    received_monotonic: float | None = None,
    queue_dispatch_us: int | None = None,
    queue_wait_us: int | None = None,
    decode_semaphore_wait_us: int | None = None,
    received_monotonic_ns: int | None = None,
    host_boot_id: str | None = None,
    time_namespace_id: str | None = None,
    caller: str = "decode_get_transaction",
    only_provider_ids: set[str] | None = None,
    deadline_seconds: float | None = None,
) -> str:
    """Decode under the per-signature lease (batch 18).

    Returns 'lease_held' without spending grants or counting an
    attempt when another attempt (any producer, any process) holds
    the sentinel lease; otherwise runs the attempt and releases the
    lease in a finally. Callers that must not treat lease_held as
    success/failure (launch-repair defer, graph finalize) check it.
    """
    owner = await acquire_signature_decode_lease(pool, signature)
    if owner is None:
        LOG.debug("decode_lease_held signature=%s provider=%s total=%s",
                  signature[:10], provider.provider_id,
                  _DECODE_LEASE_HELD_COUNT)
        return "lease_held"
    try:
        await _decode_and_persist_attempt(
            pool, session, provider, raw_id, signature, slot,
            received_at, registry, providers=providers,
            received_monotonic=received_monotonic,
            queue_dispatch_us=queue_dispatch_us,
            queue_wait_us=queue_wait_us,
            decode_semaphore_wait_us=decode_semaphore_wait_us,
            received_monotonic_ns=received_monotonic_ns,
            host_boot_id=host_boot_id,
            time_namespace_id=time_namespace_id,
            caller=caller, only_provider_ids=only_provider_ids,
            deadline_seconds=deadline_seconds)
        return "attempted"
    finally:
        await release_signature_decode_lease(pool, signature, owner)


# Batch 55: candidate-queue mint set for bounded TradeEvent
# persistence. Refreshed at most once a minute; the decode path is
# hot, so a stale-by-seconds set is acceptable (a mint entering the
# queue starts being persisted within one refresh, and a mint
# leaving it stops within one refresh). The set only bounds what is
# stored as observation evidence; it never gates decoding itself.
_QUEUE_MINT_FILTER_TTL_SECONDS = 60.0
_queue_mint_filter_cache: dict[str, Any] = {
    "mints": frozenset(), "loaded_monotonic": 0.0,
}


async def queue_bounded_mint_filter(pool: asyncpg.Pool) -> frozenset:
    now = time.monotonic()
    if (now - _queue_mint_filter_cache["loaded_monotonic"]
            < _QUEUE_MINT_FILTER_TTL_SECONDS
            and _queue_mint_filter_cache["loaded_monotonic"] > 0.0):
        return _queue_mint_filter_cache["mints"]
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT mint FROM paper_candidate_queue
               WHERE candidate_state IN
                     ('awaiting_engine_input','awaiting_evidence')""",
        )
    mints = frozenset(row["mint"] for row in rows)
    _queue_mint_filter_cache["mints"] = mints
    _queue_mint_filter_cache["loaded_monotonic"] = now
    return mints


async def _decode_and_persist_attempt(
    pool: asyncpg.Pool, session: aiohttp.ClientSession, provider: Provider,
    raw_id: int, signature: str, slot: int, received_at: datetime,
    registry: dict, providers: dict[str, Provider] | None = None,
    received_monotonic: float | None = None,
    queue_dispatch_us: int | None = None,
    queue_wait_us: int | None = None,
    decode_semaphore_wait_us: int | None = None,
    received_monotonic_ns: int | None = None,
    host_boot_id: str | None = None,
    time_namespace_id: str | None = None,
    caller: str = "decode_get_transaction",
    only_provider_ids: set[str] | None = None,
    deadline_seconds: float | None = None,
) -> None:
    attempt_started = time.monotonic()
    attempt_result = await mark_decode_attempt_started(
        pool, raw_id,
        queue_dispatch_us=queue_dispatch_us,
        queue_wait_us=queue_wait_us,
        decode_semaphore_wait_us=decode_semaphore_wait_us,
        yellowstone_trace=received_monotonic is not None,
        received_monotonic_ns=received_monotonic_ns,
        host_boot_id=host_boot_id,
        time_namespace_id=time_namespace_id,
    )
    if attempt_result is None:
        return
    attempt_number, yellowstone_trace = attempt_result
    LOG.debug("decode attempt started provider=%s signature=%s attempt=%s yellowstone_trace=%s",
              provider.provider_id, signature[:10], attempt_number, yellowstone_trace)

    # A gRPC transaction is already complete provider-A evidence. Reuse any
    # durable provider-specific transaction payloads for this signature, then
    # hydrate only missing provider views. The A/B quorum still requires both.
    prehydrated = await load_prehydrated_provider_transactions(
        pool, signature, slot, providers or {},
    )
    transaction_index = None
    if os.getenv("COLLECTOR_PERSIST_TRADE_EVENTS", "false").strip().lower() in {"true", "1"}:
        async with pool.acquire() as conn:
            transaction_index = await conn.fetchval(
                """SELECT transaction_index
                   FROM collector_raw_notifications
                   WHERE provider_id='publicnode' AND signature=$1 AND slot=$2
                     AND transaction_index IS NOT NULL
                   ORDER BY received_at ASC, id ASC
                   LIMIT 1""",
                signature, slot,
            )
    pre_hydration_setup_us = max(0, int((time.monotonic() - attempt_started) * 1_000_000))
    hydration_started = time.monotonic()
    provider_transactions = await fetch_transactions_from_providers(
        session, provider, providers, signature, prehydrated=prehydrated,
        slot=slot, caller=caller, only_provider_ids=only_provider_ids,
        deadline_seconds=deadline_seconds,
    )
    hydration_ms = (time.monotonic() - hydration_started) * 1000.0
    hydration_us = max(0, int(hydration_ms * 1000.0))
    decode_started = time.monotonic()
    expected_sources = len(providers) if providers else 1
    expected_provider_ids = (
        set(providers) if providers else {provider.provider_id})
    complete_ab = decode_pair_complete(
        provider_transactions, expected_provider_ids)
    status = "transaction_unavailable"
    if provider_transactions:
        preferred_transaction = next(
            (tx for source, tx in provider_transactions
             if source.provider_id == provider.provider_id),
            None,
        )
        if preferred_transaction is not None:
            async with pool.acquire() as conn:
                await conn.execute(
                    """UPDATE collector_raw_notifications SET
                       raw_transaction=$2::jsonb, transaction_fetched_at=now(),
                       hydration_ready_at=CASE WHEN $3::boolean
                         THEN COALESCE(hydration_ready_at,
                                       clock_timestamp())
                         ELSE hydration_ready_at END
                       WHERE id=$1""",
                    raw_id, json.dumps(preferred_transaction), complete_ab,
                )

        failure_states = [
            (transaction.get("meta") or {}).get("err") is not None
            for _, transaction in provider_transactions
        ]
        slots_match = all(
            not isinstance(transaction.get("slot"), int)
            or transaction.get("slot") == slot
            for _, transaction in provider_transactions
        )
        if _decode_views_disputed(
            provider_transactions, expected_sources, slots_match, failure_states,
            attempt_number=attempt_number,
        ):
            # A/B disagree about this signature: ask the optional Alchemy
            # tiebreaker once. It returns None when C is absent, capped, or
            # unable to decide, and the flow below then runs exactly as today.
            resolved = await resolve_decode_dispute(
                session, signature, slot, provider_transactions, registry=registry,
            )
            if resolved is not None:
                provider_transactions = resolved
                failure_states = [
                    (transaction.get("meta") or {}).get("err") is not None
                    for _, transaction in provider_transactions
                ]
                slots_match = all(
                    not isinstance(transaction.get("slot"), int)
                    or transaction.get("slot") == slot
                    for _, transaction in provider_transactions
                )
                complete_ab = decode_pair_complete(
                    provider_transactions, expected_provider_ids)
        if not complete_ab:
            LOG.info(
                "decode_pending_incomplete_pair signature=%s reason=%s",
                signature[:10],
                decode_pending_reason(
                    provider_transactions, expected_provider_ids))
        if not slots_match or len(set(failure_states)) > 1:
            status = "pending"
            LOG.warning("provider_transaction_conflict signature=%s providers=%s slot_match=%s",
                        signature[:10],
                        ",".join(source.provider_id for source, _ in provider_transactions),
                        slots_match)
        elif all(failure_states) and complete_ab:
            status = "failed_transaction"
        else:
            decoded_views = []
            decode_failed = False
            for source, transaction in provider_transactions:
                if (transaction.get("meta") or {}).get("err") is not None:
                    continue
                observed_at = transaction_observed_at(transaction)
                try:
                    events = decode_transaction(transaction, registry)
                except Exception as exc:
                    # The decoder itself failed on data that escaped the
                    # per-instruction guards. That is evidence of a decoder
                    # bug for operator review, not a retryable RPC miss: the
                    # row must not burn the 20-attempt budget and leak as
                    # pending. It is marked 'decode_error' below.
                    decode_failed = True
                    LOG.warning(
                        "decode failed provider=%s signature=%s error_type=%s",
                        source.provider_id, signature[:10], type(exc).__name__,
                    )
                    break
                decoded_views.append((source, transaction, observed_at, events))

            fingerprints = {
                decoded_view_fingerprint(events, transaction)
                for _, transaction, _, events in decoded_views}
            if decode_failed:
                status = "decode_error"
            elif len(fingerprints) > 1:
                status = "pending"
                LOG.warning("provider_decode_conflict signature=%s providers=%s",
                            signature[:10],
                            ",".join(source.provider_id for source, _, _, _ in decoded_views))
            elif decoded_views:
                # Persist provider-specific transfer observations only after the
                # decoded instruction views agree. A lone provider is retained as
                # single-source evidence and remains pending for bounded peer retry.
                for source, transaction, observed_at, _ in decoded_views:
                    await persist_transfer_observations(
                        pool, source.provider_id, signature, slot,
                        observed_at, received_at, transaction,
                    )

                # Additional provider-attributed TradeEvent evidence. This reads
                # the already hydrated transaction; it makes no RPC calls and
                # never changes decode status, PAPER fills or entry authorization.
                try:
                    trade_events_inserted = 0
                    # Full persistence is opt-in (every mint). The
                    # batch 55 bounded mode persists only
                    # candidate-queue mints and is on by default;
                    # the curve-derived market observations consume
                    # exactly that bounded set.
                    full_trade_events = trade_events_enabled()
                    bounded_mint_filter = None
                    if (not full_trade_events
                            and queue_bounded_trade_events_enabled()):
                        bounded_mint_filter = (
                            await queue_bounded_mint_filter(pool))
                    if full_trade_events or bounded_mint_filter is not None:
                        for source, transaction, observed_at, _ in decoded_views:
                            trade_events_inserted += await persist_trade_events(
                                pool, source.provider_id, signature, slot,
                                observed_at, received_at, transaction,
                                transaction_index=(
                                    int(transaction_index)
                                    if source.provider_id == "publicnode"
                                       and transaction_index is not None
                                    else None
                                ),
                                mint_filter=bounded_mint_filter,
                            )
                    if trade_events_inserted and emit_trade_event_wakeup(trade_events_inserted):
                        LOG.debug(
                            "trade_event_runtime_wakeup_sent signature=%s inserted=%s",
                            signature[:10], trade_events_inserted,
                        )
                except Exception as exc:  # noqa: BLE001
                    LOG.warning(
                        "trade_event_persist_failed signature=%s error=%s",
                        signature[:10], type(exc).__name__,
                    )

                # Batch 57b: register launches at decode time, on
                # the attempt's own connection, before the
                # serialized per-event persistence below (see
                # _register_decode_launches). The hydrated
                # transaction is in hand here, so its blockTime
                # (observed_at) is a valid created_at for the
                # create event's own record.
                for source, transaction, observed_at, events in decoded_views:
                    await _register_decode_launches(
                        pool, source.provider_id, slot, observed_at,
                        events, dual_complete=complete_ab)

                for source, transaction, observed_at, events in decoded_views:
                    swap_counts = {}
                    for decoded_event in events:
                        if decoded_event["relation"] in {"bought", "sold"}:
                            key = (decoded_event["actor_wallet"], decoded_event["mint"])
                            swap_counts[key] = swap_counts.get(key, 0) + 1
                    for event in events:
                        inserted = await persist_decoded_event(
                            pool, source.provider_id, signature, slot,
                            observed_at, received_at, event, transaction,
                            swap_counts.get((event["actor_wallet"], event["mint"]), 1),
                            dual_complete=complete_ab,
                        )
                        if inserted and event.get("relation") == "created":
                            # Mint/holder enrichment is deferred, never inline:
                            # the quorum used to cost up to 8 RPC calls (~6 s
                            # of pacing) on one of the two decode workers per
                            # launch. Enqueueing is non-blocking; the deferred
                            # loop enriches the mint with its own budget, and
                            # the token-risk observer loop covers any mint the
                            # queue drops.
                            enqueue_deferred_token_risk(event["mint"])
                status = (
                    "decoded" if events else "no_matching_instruction"
                ) if complete_ab else "pending"
            else:
                status = "pending" if not complete_ab else "failed_transaction"

    decode_persist_us = max(
        0, int((time.monotonic() - decode_started) * 1_000_000))
    async with pool.acquire() as conn:
        # Terminal decode prunes the payload (and, except for 'decoded', the
        # hydrated transaction) per raw_payload_policy; 'pending' and
        # 'decode_error' rows keep everything.
        await conn.execute(
            """UPDATE collector_raw_notifications SET decode_status=$2,
               decoder_version=$3,
               raw_payload=CASE
                     WHEN $2 IN ('decoded','no_matching_instruction',
                                 'failed_transaction')
                          AND NOT (raw_payload ? '_pruned')
                     THEN jsonb_build_object(
                       '_pruned', TRUE,
                       'prune_reason', 'terminal_decode:' || $2,
                       'original_bytes', pg_column_size(raw_payload),
                       'payload_md5', md5(raw_payload::text))
                     ELSE raw_payload
                   END,
               raw_transaction=CASE
                     WHEN $2 IN ('no_matching_instruction','failed_transaction')
                     THEN NULL ELSE raw_transaction
                   END,
               yellowstone_pre_hydration_setup_us=CASE WHEN $4::bigint IS NULL
                   THEN yellowstone_pre_hydration_setup_us ELSE $6::bigint END,
               yellowstone_hydration_us=CASE WHEN $4::bigint IS NULL
                   THEN yellowstone_hydration_us ELSE $4::bigint END,
               yellowstone_decode_persist_us=CASE WHEN $4::bigint IS NULL
                   THEN yellowstone_decode_persist_us ELSE $5::bigint END,
               yellowstone_decode_completed_at=CASE WHEN $4::bigint IS NULL
                   THEN yellowstone_decode_completed_at ELSE clock_timestamp() END,
               decoded_committed_at=CASE WHEN $2='decoded'
                   THEN clock_timestamp() ELSE decoded_committed_at END
               WHERE id=$1""",
            raw_id, status, DECODER_VERSION,
            hydration_us if yellowstone_trace else None,
            decode_persist_us if yellowstone_trace else None,
            pre_hydration_setup_us if yellowstone_trace else None,
        )
        if status == "decode_error":
            # Quarantine the row: 'decode_error' is never expired by
            # retention and never re-claimed by the retry loop, so an
            # operator can inspect the raw transaction. The peer rows for
            # the same signature/slot are marked below by the shared
            # update, since the same transaction fails the same decoder.
            await conn.execute(
                """UPDATE collector_raw_notifications SET retry_exhausted=TRUE,
                   retry_exhaustion_reason='decode_error',
                   last_decode_attempt_at=now()
                   WHERE id=$1 AND retry_exhausted=FALSE""",
                raw_id,
            )
        if complete_ab and status != "pending":
            # A fully cross-checked hydration covers every watched program in this
            # signature. Mark peer notification rows to avoid duplicate RPC work.
            await conn.execute(
                """UPDATE collector_raw_notifications
                   SET decode_status=$2, decoder_version=$3,
                       last_decode_attempt_at=now(),
                       decoded_committed_at=CASE WHEN $2='decoded'
                           THEN clock_timestamp()
                           ELSE decoded_committed_at END,
                       raw_payload=CASE
                     WHEN $2 IN ('decoded','no_matching_instruction',
                                 'failed_transaction')
                          AND NOT (raw_payload ? '_pruned')
                     THEN jsonb_build_object(
                       '_pruned', TRUE,
                       'prune_reason', 'terminal_decode:' || $2,
                       'original_bytes', pg_column_size(raw_payload),
                       'payload_md5', md5(raw_payload::text))
                     ELSE raw_payload
                   END,
                       raw_transaction=CASE
                     WHEN $2 IN ('no_matching_instruction','failed_transaction')
                     THEN NULL ELSE raw_transaction
                   END
                   WHERE signature=$1 AND id<>$4 AND slot=$5
                     AND decode_status IN ('pending','transaction_unavailable')""",
                signature, status, DECODER_VERSION, raw_id, slot,
            )
    if yellowstone_trace:
        YELLOWSTONE_STREAM_METRICS.record_pipeline(
            hydration_ms=hydration_ms,
            decode_persist_ms=decode_persist_us / 1000.0,
        )
    await persist_provider_decode_view(
        pool, signature, slot, provider.provider_id, status)
    LOG.debug("decode attempt completed provider=%s signature=%s status=%s attempt=%s",
              provider.provider_id, signature[:10], status, attempt_number)


async def process_pending_retry_batch(
    pool: asyncpg.Pool, providers: dict[str, Provider],
    session: aiohttp.ClientSession, registry: dict,
    semaphore: asyncio.Semaphore, rows: list[dict],
) -> int:
    """Retry a claimed batch concurrently while respecting the shared RPC semaphore."""
    async def process(row: dict) -> bool:
        provider = providers.get(row["provider_id"])
        if provider is None:
            # Preserve the raw notification, but do not reclaim it every retry
            # interval when its original provider is no longer configured.
            async with pool.acquire() as conn:
                await conn.execute(
                    """UPDATE collector_raw_notifications
                       SET retry_exhausted=TRUE,
                           retry_exhaustion_reason='provider_not_configured',
                           last_decode_attempt_at=now()
                       WHERE id=$1 AND provider_id=$2 AND retry_exhausted=FALSE""",
                    row["id"], row["provider_id"],
                )
            LOG.warning("pending retry quarantined id=%s provider=%s reason=provider_not_configured",
                        row["id"], row["provider_id"])
            return False
        try:
            async with semaphore:
                await decode_and_persist(
                    pool, session, provider, int(row["id"]), row["signature"],
                    int(row["slot"]), row["received_at"], registry, providers,
                )
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("pending retry failed id=%s provider=%s error_type=%s",
                        row["id"], provider.provider_id, type(exc).__name__)
            return False

    results = await asyncio.gather(*(process(row) for row in rows))
    return sum(1 for result in results if result)


def should_pause_pending_retries(
    decode_queue: asyncio.Queue | None, paused: bool,
    high_watermark: float, low_watermark: float,
) -> bool:
    """Yield retry/backfill capacity to fresh websocket work using queue hysteresis."""
    if not 0 <= low_watermark < high_watermark <= 1:
        raise ValueError("pending_retry_queue_watermarks_invalid")
    if decode_queue is None or decode_queue.maxsize <= 0:
        return False
    occupancy = decode_queue.qsize() / decode_queue.maxsize
    if paused:
        return occupancy > low_watermark
    return occupancy >= high_watermark


def pending_retry_batch_limit(
    queue_paused: bool, consecutive_yields: int,
    max_consecutive_yields: int, normal_batch_size: int,
) -> int:
    """Return zero while yielding, one for a fair-share retry, or the normal batch."""
    if not 1 <= max_consecutive_yields <= 20:
        raise ValueError("collector_pending_retry_yield_limit_invalid")
    if not 1 <= normal_batch_size <= 100:
        raise ValueError("collector_pending_retry_batch_size_invalid")
    if not queue_paused:
        return normal_batch_size
    return 0 if consecutive_yields <= max_consecutive_yields else 1


def validate_pending_retry_config() -> None:
    """Fail fast on deterministic pending-retry configuration errors."""
    if not 1 <= PENDING_RETRY_BATCH_SIZE <= 100 or PENDING_RETRY_INTERVAL_SECONDS <= 0:
        raise RuntimeError("collector pending retry batch/interval configuration is invalid")
    if not 1 <= PENDING_RETRY_MAX_CONSECUTIVE_YIELDS <= 20:
        raise RuntimeError("collector pending retry max consecutive yields must be between 1 and 20")
    if not 60 <= PENDING_MAX_AGE_SECONDS <= 604800:
        raise RuntimeError("collector pending retry max age must be between 60 and 604800 seconds")
    if not 0 <= PENDING_RETRY_QUEUE_LOW_WATERMARK < PENDING_RETRY_QUEUE_HIGH_WATERMARK <= 1:
        raise RuntimeError("collector pending retry queue watermarks are invalid")
    if not 1 <= FRESH_CREATE_CLAIM_BATCH <= 50:
        raise RuntimeError("collector fresh create claim batch must be between 1 and 50")
    if not 60 <= FRESH_CREATE_CLAIM_WINDOW_SECONDS <= 900:
        raise RuntimeError("collector fresh create claim window must be between 60 and 900 seconds")
    if not 100 <= FRESH_CREATE_CLAIM_PREFILTER <= 5000:
        raise RuntimeError("collector fresh create claim prefilter must be between 100 and 5000")
    if not 1 <= M3_CLAIM_BATCH <= 50:
        raise RuntimeError("collector M3 claim batch must be between 1 and 50")
    if not 60 <= M3_CLAIM_WINDOW_SECONDS <= 3600:
        raise RuntimeError("collector M3 claim window must be between 60 and 3600 seconds")
    if not 100 <= M3_CLAIM_PREFILTER <= 5000:
        raise RuntimeError("collector M3 claim prefilter must be between 100 and 5000")
    if not 12 <= RECEPTION_ATTRIBUTION_RETENTION_HOURS <= 168:
        raise RuntimeError("collector reception attribution retention must be between 12 and 168 hours")


def validate_startup_config() -> None:
    """Fail fast on deterministic collector configuration errors.

    Before the background-task supervisor (PR #364), these checks lived at
    the top of the supervised loops, so a bad value killed the process at
    startup. Under the supervisor they became task failures that get logged
    and recreated every few seconds forever: a bad quote size, retention
    window or retry setting can never become good by retrying. Validate them
    here, before any task starts, so a bad config still fails fast at
    startup. Transient failures (DB, RPC, HTTP) are deliberately NOT
    validated here; the supervisor still restarts those.
    """
    _validate_provider_rate_limit_config()
    load_decode_throughput_config()
    load_block_hydration_config()
    load_publicnode_yellowstone_config()
    validate_pump_curve_quote_size_config()
    validate_pumpswap_quote_size_config()
    validate_jupiter_quote_size_config()
    retention_settings_from_env()
    pending_expiry_settings_from_env()
    retention_policy_from_env()
    derived_retention_policy_from_env()
    validate_pending_retry_config()
    validate_readonly_config()
    LOG.info("collector startup configuration validated")


# Coverage-pair claim (phase 1): raw rows that are dual-verified
# launch-window pairs (collector_mint_slot_pairs, migration 110) of an
# awaiting candidate whose mint/slot coverage is still incomplete.
# Pair-exact on (signature, program_id, slot): the previous ordering
# EXISTS(cov.slot=r.slot) matched every unrelated raw row sharing the
# slot, so under a saturated live queue (1000/1000) the fair-share
# 1-row/~70 s claim almost never landed on a pair row and the claim
# query itself timed out (2026-12-17 22:32 UTC). Pair rows are exempt
# from the live-queue yield and from the 900 s pending max-age (their
# launch slot is old by construction); decode_attempts<20, the
# attempt backoff, the shared semaphore and the dual-provider decode
# gates still bound the work. Bounded batch per cycle.
COVERAGE_PAIR_CLAIM_BATCH = 12
HOT_SIBLING_CLAIM_BATCH = 4
# Ordered hot, near-gate demand, maturity-reachable, then the
# longest-starved attempt (batch 28): production 2026-12-25 the
# only mint over both demand bars had 6 non-terminal coverage
# rows unattempted for hours behind mint-ASC ordering, so its
# launch/token-control fields stayed None and no quote could
# unblock it. Same batch/caps/gates -- only claim order.
# provider/received ordering interleaved pair rows from several
# mints, so the bounded batch finished no mint's three launch slots
# inside one lease. The LATERAL picks each raw row's best matching
# pair (a transaction can touch several awaiting mints) exactly
# once; sibling-terminal still ranks first inside a mint/slot.
COVERAGE_PAIR_CLAIM_SQL = f"""WITH cand_pool AS MATERIALIZED (
     -- Batch 31: the pair-driven claim scanned every incomplete
     -- coverage row (4.1k) x pairs (46.9k) with irrecoverable
     -- subqueries per row and timed out at the 10 s pool limit
     -- every cycle in production (2026-12-25), so coverage pairs
     -- were never claimed and launch fields never completed.
     -- Drive from a bounded candidate pool instead: hot, then
     -- near-gate demand, then score; only mints with incomplete
     -- coverage. Same batch, caps and gates -- claim order only.
     SELECT q.mint, q.candidate_state, q.unique_buyers_5m,
            q.unique_buyers_as_of, q.preselection_score,
            -- Batch 39 finish-first: raw pair rows still short of
            -- terminal-dual for this mint's incomplete launch
            -- slots. The bounded claim batch finishes the mint
            -- closest to complete coverage first (the batch-3
            -- lesson slot_coverage already applies to getBlock
            -- selection); without it the batch spread across the
            -- pool and no mint's coverage completed inside its
            -- hot life, so launch/token-control fields stayed
            -- None and decision-quote named
            -- coverage_cannot_unblock for whole windows.
            (SELECT count(*)
               FROM collector_mint_slot_pairs pr
               JOIN collector_mint_slot_coverage cv
                 ON cv.mint=pr.mint AND cv.slot=pr.slot
                AND cv.complete=FALSE
               JOIN collector_raw_notifications rn
                 ON rn.signature=pr.signature
                AND rn.program_id=pr.program_id
               WHERE pr.mint=q.mint
                 AND rn.decode_status IN
                       ('pending','transaction_unavailable')
                 AND rn.retry_exhausted=FALSE
                 AND rn.decode_attempts<20) AS pair_rows_remaining
     FROM paper_candidate_queue q
     LEFT JOIN token_launches l ON l.mint=q.mint
     WHERE q.candidate_state IN
             ('awaiting_engine_input','awaiting_evidence')
       AND EXISTS (SELECT 1 FROM collector_mint_slot_coverage cov
                   WHERE cov.mint=q.mint AND cov.complete=FALSE)
     ORDER BY (q.candidate_state='awaiting_engine_input') DESC,
              (COALESCE(q.unique_buyers_5m,0)>=20
               AND q.unique_buyers_as_of >= now()-interval '60 seconds') DESC,
              (CASE WHEN {maturity_reachable_sql('q', 'l')}
                    THEN 0 ELSE 1 END) ASC,
              COALESCE(q.unique_buyers_5m,0) DESC,
              q.preselection_score DESC NULLS LAST, q.mint ASC
     LIMIT 32
   ), cand AS MATERIALIZED (
     -- Proven-impossible exclusion (batch 30) judged only on the
     -- bounded pool, never on the whole queue.
     SELECT pool.mint, pool.candidate_state, pool.unique_buyers_5m,
            pool.unique_buyers_as_of, pool.pair_rows_remaining
     FROM cand_pool pool
     JOIN paper_candidate_queue q ON q.mint=pool.mint
     LEFT JOIN token_launches l ON l.mint=pool.mint
     WHERE NOT {KNOWN_NONQUOTABLE_EXISTS_SQL}
       AND NOT {KNOWN_IRRECOVERABLE_SQL}
     ORDER BY (pool.candidate_state='awaiting_engine_input') DESC,
              (COALESCE(pool.unique_buyers_5m,0)>=20
               AND pool.unique_buyers_as_of >= now()-interval '60 seconds') DESC,
              pool.pair_rows_remaining ASC,
              COALESCE(pool.unique_buyers_5m,0) DESC,
              pool.preselection_score DESC NULLS LAST, pool.mint ASC
     LIMIT 8
   ), pair_set AS MATERIALIZED (
     SELECT pair.mint, pair.slot, pair.signature, pair.program_id,
            cand.candidate_state, cand.pair_rows_remaining,
            CASE WHEN COALESCE(cand.unique_buyers_5m,0)>=20
                      AND cand.unique_buyers_as_of IS NOT NULL
                      AND cand.unique_buyers_as_of >= now()-interval '60 seconds'
                 THEN 0 ELSE 1 END AS near_gate_tier,
            CASE WHEN cand.candidate_state='awaiting_engine_input'
                 THEN 0 ELSE 1 END AS hot_tier
     FROM cand
     JOIN collector_mint_slot_pairs pair ON pair.mint=cand.mint
     JOIN collector_mint_slot_coverage cov
       ON cov.mint=pair.mint AND cov.slot=pair.slot
      AND cov.complete=FALSE
   )
   -- Simultaneity scheduling (2027-01-02): the batch now counts
   -- signatures, not rows, and spends its first attempts where the
   -- dual decode is cheapest to complete. Measured on production
   -- the same morning: of 2,102 distinct pair signatures of the
   -- gapped mints touched in 6 h, 225 already held BOTH providers'
   -- hydrated transactions (raw_transaction stored, so an attempt
   -- needs no RPC fetch at all) and 571 held one view (one fetch),
   -- yet only ~13 % of pair rows had ever been attempted and ~1 %
   -- were terminal: the LIMIT counted rows, both provider rows of
   -- one signature consumed two batch slots while the per-signature
   -- lease lets only one attempt run, and the ranking ignored the
   -- stored views the decode path already reuses
   -- (load_prehydrated_provider_transactions). The ranked subquery
   -- keeps one row per (signature, slot) -- the row whose own
   -- provider view is missing first, so a successful single fetch
   -- both stores and completes the pair -- and the outer order
   -- ranks stored_views DESC inside the unchanged tiers, so
   -- zero-fetch signatures close before one-fetch ones and
   -- one-fetch before two-fetch. Same batch (12), same candidate
   -- pool, same eligibility, backoff and gates -- claim order and
   -- batch accounting only.
   SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at
   FROM (
     SELECT r.id AS claim_id,
            pair_set.near_gate_tier, pair_set.hot_tier,
            pair_set.pair_rows_remaining, pair_set.mint, pair_set.slot,
            (SELECT count(DISTINCT v.provider_id)
               FROM collector_raw_notifications v
              WHERE v.signature=r.signature AND v.slot=r.slot
                AND v.provider_id=ANY($2::text[])
                AND v.raw_transaction IS NOT NULL) AS stored_views,
            ROW_NUMBER() OVER (
              PARTITION BY r.signature, r.slot
              ORDER BY
                CASE WHEN EXISTS (
                  SELECT 1 FROM collector_raw_notifications v
                   WHERE v.provider_id=r.provider_id
                     AND v.signature=r.signature AND v.slot=r.slot
                     AND v.raw_transaction IS NOT NULL)
                     THEN 1 ELSE 0 END ASC,
                r.provider_id ASC, r.received_at ASC, r.id ASC
            ) AS signature_rank
     FROM pair_set
     -- Exact provider join: (provider_id, signature, program_id)
     -- is the unique index; provider_id=ANY(...) forced bitmap
     -- signature+slot scans per pair (7.4 s measured) instead of
     -- index probes (0.11 s measured, 2026-12-25).
     CROSS JOIN unnest($2::text[]) AS prov(provider_id)
     JOIN collector_raw_notifications r
       ON r.provider_id=prov.provider_id
      AND r.signature=pair_set.signature
      AND r.program_id=pair_set.program_id
      AND r.slot=pair_set.slot
     WHERE r.decode_status IN ('pending','transaction_unavailable')
       AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
       AND NOT (r.id = ANY($3::bigint[]))
       AND NOT (r.signature = ANY($4::text[]))
       AND (
         r.last_decode_attempt_at IS NULL
         OR r.last_decode_attempt_at < now() - make_interval(
              secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))
            )
       )
   ) pairs
   JOIN collector_raw_notifications r ON r.id=pairs.claim_id
   WHERE pairs.signature_rank=1
   ORDER BY pairs.near_gate_tier ASC, pairs.hot_tier ASC,
            pairs.pair_rows_remaining ASC, pairs.stored_views DESC,
            r.last_decode_attempt_at ASC NULLS FIRST,
            pairs.mint ASC, pairs.slot ASC,
            CASE WHEN EXISTS (
                      SELECT 1 FROM collector_raw_notifications s
                      WHERE s.signature=r.signature
                        AND s.provider_id<>r.provider_id
                        AND s.decode_status IN
                              ('decoded','no_matching_instruction',
                               'failed_transaction')
                    )
               THEN 0 ELSE 1 END,
            r.provider_id, r.received_at ASC, r.id
   LIMIT $1 FOR UPDATE OF r SKIP LOCKED"""

# General pending claim (phase 2): unchanged gates and max-age, but no
# slot-only coverage EXISTS competing with unrelated rows; coverage
# pairs have their own pair-exact phase above.
# Two-phase claim (2026-12-19): the priority CASE with three EXISTS ran
# over every row in the 900 s window (~25k rows scattered in an 18 GB
# heap) and timed out at the 10 s pool limit every cycle, so the general
# phase claimed nothing. Prefilter the newest 400 eligible rows first
# (received_at index), then rank only those; same gates, same order.
PENDING_RETRY_CLAIM_SQL = f"""WITH eligible AS MATERIALIZED (
     SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at,
            r.program_id,r.decode_status,r.last_decode_attempt_at
     FROM collector_raw_notifications r
     WHERE r.provider_id=ANY($2::text[])
     AND (
       r.decode_status IN ('pending','transaction_unavailable')
       OR (
         r.decode_status IN ('decoded','no_matching_instruction')
         AND r.decoder_version IS DISTINCT FROM $3
       )
     )
     AND r.received_at >= now() - ($4::int * interval '1 second')
     AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
     AND NOT (r.id = ANY($5::bigint[]))
     AND NOT (r.signature = ANY($6::text[]))
     AND (
       r.last_decode_attempt_at IS NULL
       OR r.last_decode_attempt_at < now() - make_interval(
            secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))
          )
     )
     ORDER BY r.received_at DESC, r.id DESC
     LIMIT 400
   ), hot_siblings AS MATERIALIZED (
     -- Batch 11 tier-first: the newest-400 prefilter could exclude
     -- exactly the hot-sibling rows tier 0 exists for, under the
     -- saturation where it matters. Drive from the few awaiting
     -- mints instead; same gates, unioned into eligible.
     SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at,
            r.program_id,r.decode_status,r.last_decode_attempt_at
     FROM paper_candidate_queue q
     JOIN collector_decoded_event_sources src
       ON src.mint=q.mint AND src.relation IN ('bought','sold')
      AND src.received_at >= now()-interval '10 minutes'
     JOIN collector_raw_notifications r
       ON r.signature=src.signature AND r.program_id=src.program_id
      AND r.provider_id<>src.provider_id
     WHERE q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
       AND r.provider_id=ANY($2::text[])
       AND r.decode_status IN ('pending','transaction_unavailable')
       AND r.received_at >= now() - ($4::int * interval '1 second')
       AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
       AND NOT (r.id = ANY($5::bigint[]))
       AND NOT (r.signature = ANY($6::text[]))
       AND (r.last_decode_attempt_at IS NULL
            OR r.last_decode_attempt_at < now() - make_interval(
                 secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))))
     ORDER BY src.received_at DESC
     LIMIT 100
   ), eligible_all AS (
     SELECT * FROM eligible UNION SELECT * FROM hot_siblings
   )
   SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at
   FROM eligible_all r
   -- Hot-targeted activity producer inside the existing decode
   -- share (2026-12-18): a pending row whose sibling provider
   -- already decoded a bought/sold event for a hot mint needs one
   -- getTransaction to become dual-provider flow (unique_buyers),
   -- but generic pair completion claimed unrelated signatures
   -- first, so hot activity froze while decode grants went
   -- elsewhere. Same batch limit, yield and gates -- only the
   -- order inside the share changes. Then maturity-reachable
   -- awaiting activity, then generic half-decoded pairs: one
   -- getTransaction per dual-provider evidence either way.
   ORDER BY CASE WHEN r.decode_status IN ('pending','transaction_unavailable')
                  AND EXISTS (
                    SELECT 1 FROM collector_decoded_event_sources src
                    JOIN paper_candidate_queue q ON q.mint=src.mint
                    WHERE src.signature=r.signature
                      AND src.program_id=r.program_id
                      AND src.provider_id<>r.provider_id
                      AND src.relation IN ('bought','sold')
                      AND src.received_at >= now()-interval '10 minutes'
                      AND q.candidate_state='awaiting_engine_input'
                  )
             THEN 0
             WHEN r.decode_status IN ('pending','transaction_unavailable')
                  AND EXISTS (
                    SELECT 1 FROM collector_decoded_event_sources src
                    JOIN paper_candidate_queue q ON q.mint=src.mint
                    LEFT JOIN token_launches l ON l.mint=src.mint
                    WHERE src.signature=r.signature
                      AND src.program_id=r.program_id
                      AND src.provider_id<>r.provider_id
                      AND src.relation IN ('bought','sold')
                      AND src.received_at >= now()-interval '10 minutes'
                      AND q.candidate_state='awaiting_evidence'
                      AND {maturity_reachable_sql('q', 'l')}
                  )
             THEN 1
             WHEN r.decode_status IN ('pending','transaction_unavailable')
                  AND EXISTS (
                    SELECT 1 FROM collector_raw_notifications s
                    WHERE s.signature=r.signature
                      AND s.provider_id<>r.provider_id
                      AND s.decode_status IN ('decoded','no_matching_instruction')
                  )
             THEN 2 ELSE 3 END,
            r.received_at DESC,
            r.last_decode_attempt_at ASC NULLS FIRST,
            r.provider_id, r.id
   LIMIT $1"""


# Tier-only claim (batch 11): pending siblings of dual-decoded
# bought/sold events for awaiting mints, driven from the queue so
# the newest-400 prefilter cannot hide them. Same gates as the
# general claim; bounded and yield-exempt like coverage pairs.
HOT_SIBLING_CLAIM_SQL = """SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at
   FROM paper_candidate_queue q
   JOIN collector_decoded_event_sources src
     ON src.mint=q.mint AND src.relation IN ('bought','sold')
    AND src.received_at >= now()-interval '10 minutes'
   JOIN collector_raw_notifications r
     ON r.signature=src.signature AND r.program_id=src.program_id
    AND r.provider_id<>src.provider_id
   WHERE q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
     AND r.provider_id=ANY($2::text[])
     AND r.decode_status IN ('pending','transaction_unavailable')
     AND r.received_at >= now() - ($3::int * interval '1 second')
     AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
     AND NOT (r.id = ANY($4::bigint[]))
     AND NOT (r.signature = ANY($5::text[]))
     AND (r.last_decode_attempt_at IS NULL
          OR r.last_decode_attempt_at < now() - make_interval(
               secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))))
   ORDER BY src.received_at DESC, r.id DESC
   LIMIT $1"""


# Fresh-create claim (batch 58): pending rows whose stored payload
# still carries conclusive create evidence, claimed newest-first
# inside a short freshness window. Batch 57b measured stage 1
# (blockTime -> launch registration) stuck at a ~42 s median: the
# launch registers inside the decode attempt (batch 57b), so the
# wait is the decode queue reaching the create's signature. A
# create that misses the live queue (deferred at a full queue,
# stale-evicted, or arrived during a collector restart) falls into
# the pending pool, where the general claim ranks it in the last
# tier behind hot/pair work and the phase itself yields to the
# live queue -- under permanent live saturation that rescue took
# minutes or never landed inside the 900 s max-age. Measured in
# production (2026-12-27): ~499 of ~682 full-payload rows received
# in 900 s had never had a decode attempt, and the identifiable
# fresh-create pool inside 300 s was ~101 rows (~45% unattempted).
#
# Evidence predicate: exact log-element equality against the
# decoder's 'created' instruction set (create / create_v2 /
# create_pool, in the two log shapes the feed carries). Exact
# elements keep lookalikes out ('Program log: CreateIdempotent' is
# a different element). Rows whose payload was pruned to the
# admission stub carry no logs and fail closed to the existing
# paths, as do payloads of any other shape. A signature is claimed
# when EITHER provider row carries the evidence, so a stubbed
# sibling is rescued by its full-payload twin (the retry decode
# hydrates over RPC; the stored payload is not read back).
#
# Same gates as every claim phase (status, attempts<20, attempt
# backoff, active id/signature exclusion, claim seal); only the
# selection order changes. Bounded per cycle and exempt from the
# live-queue yield like coverage pairs and hot siblings: yielding
# it behind the saturated queue would defeat its purpose. The
# prefilter bounds the payload reads per cycle (newest rows in the
# window first, received_at index), mirroring the general claim's
# newest-400 prefilter.
_CREATE_LOG_MARKERS = (
    "Program log: Create",
    "Program log: Instruction: Create",
    "Program log: Instruction: CreateV2",
    "Program log: Instruction: CreatePool",
)
_FRESH_CREATE_LOGS_ANY_SQL = "ARRAY[%s]" % ",".join(
    "'[\"%s\"]'::jsonb" % marker for marker in _CREATE_LOG_MARKERS)
FRESH_CREATE_CLAIM_SQL = f"""WITH fresh AS MATERIALIZED (
     SELECT r.id,r.provider_id,r.signature,r.slot,r.received_at,
            r.last_decode_attempt_at,
            (r.raw_payload->'params'->'result'->'value'->'logs'
             @> ANY({_FRESH_CREATE_LOGS_ANY_SQL})) AS create_evidence
     FROM collector_raw_notifications r
     WHERE r.provider_id=ANY($2::text[])
       AND r.decode_status IN ('pending','transaction_unavailable')
       AND r.received_at >= now() - ($3::int * interval '1 second')
       AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
       AND NOT (r.id = ANY($5::bigint[]))
       AND NOT (r.signature = ANY($6::text[]))
       AND (
         r.last_decode_attempt_at IS NULL
         OR r.last_decode_attempt_at < now() - make_interval(
              secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4))))
       )
     ORDER BY r.received_at DESC, r.id DESC
     LIMIT $4
   ), create_sigs AS MATERIALIZED (
     SELECT DISTINCT signature FROM fresh WHERE create_evidence
   )
   SELECT f.id,f.provider_id,f.signature,f.slot,f.received_at
   FROM fresh f
   JOIN create_sigs cs ON cs.signature=f.signature
   ORDER BY (f.last_decode_attempt_at IS NULL) DESC,
            f.received_at DESC, f.id DESC
   LIMIT $1"""


# Raw notification IDs stay registered while queued or being
# decoded/retried. This prevents the DB retry loop from racing the
# in-memory queue for the same row.
_DECODE_QUEUE_ACTIVE_IDS: set[int] = set()
_DECODE_QUEUE_ACTIVE_SIGNATURES: set[str] = set()
# Batch 17/18: signatures a directed producer (hot decode, graph
# finalization, launch-repair origin decode) is decoding right now.
# They were invisible to the pending claim, so reprocess_pending
# could claim the same signature and burn a second dual decode
# (CPU + grants) racing the directed one. Batch 18 refcounts: the
# old plain set let the first finisher unregister a signature while
# another producer still decoded it. Helpers are synchronous (no
# await between check and register in single-threaded asyncio).
_ACTIVE_DECODE_SIGNATURES: dict[str, int] = {}


def _register_active_decode_signature(signature: str) -> None:
    _ACTIVE_DECODE_SIGNATURES[signature] = (
        _ACTIVE_DECODE_SIGNATURES.get(signature, 0) + 1)


def _unregister_active_decode_signature(signature: str) -> None:
    remaining = _ACTIVE_DECODE_SIGNATURES.get(signature, 0) - 1
    if remaining > 0:
        _ACTIVE_DECODE_SIGNATURES[signature] = remaining
    else:
        _ACTIVE_DECODE_SIGNATURES.pop(signature, None)


@contextmanager
def _active_decode_signature(signature: str):
    _register_active_decode_signature(signature)
    try:
        yield
    finally:
        _unregister_active_decode_signature(signature)


# Batch 18 claim seal: one UPDATE for the whole batch (was up to 36
# single-row UPDATEs per cycle, each a Postgres round trip under
# saturation) revalidating every gate at seal time, so a row whose
# state moved since the claim SELECT is never processed on stale
# evidence. Only sealed ids are claimed; unsealed candidates are
# unregistered again.
_CLAIM_SEAL_SQL = """WITH cand AS MATERIALIZED (
     SELECT r.id
     FROM collector_raw_notifications r
     JOIN unnest($1::bigint[]) AS c(id) ON c.id = r.id
     WHERE r.retry_exhausted=FALSE AND r.decode_attempts < 20
       AND (
         r.decode_status IN ('pending','transaction_unavailable')
         OR (
           r.decode_status IN ('decoded','no_matching_instruction')
           AND r.decoder_version IS DISTINCT FROM $2
         )
       )
       AND (
         r.last_decode_attempt_at IS NULL
         OR r.last_decode_attempt_at < now() - make_interval(
              secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))
            )
       )
     ORDER BY r.id
     FOR UPDATE OF r SKIP LOCKED
   )
   UPDATE collector_raw_notifications r
   SET last_decode_attempt_at=now()
   FROM cand
   WHERE r.id = cand.id
   RETURNING r.id"""


async def _claim_pending_rows(conn, rows, claimed: list) -> None:
    candidates = []
    for row in rows:
        raw_id = int(row["id"])
        # A notification can enter the in-memory queue while the
        # SELECT is in flight. Re-check before claiming it here.
        signature = str(row["signature"])
        if (raw_id in _DECODE_QUEUE_ACTIVE_IDS
                or signature in _DECODE_QUEUE_ACTIVE_SIGNATURES
                or signature in _ACTIVE_DECODE_SIGNATURES):
            continue
        _DECODE_QUEUE_ACTIVE_IDS.add(raw_id)
        _DECODE_QUEUE_ACTIVE_SIGNATURES.add(signature)
        candidates.append(dict(row))
    if not candidates:
        return
    try:
        sealed_rows = await conn.fetch(
            _CLAIM_SEAL_SQL,
            [int(row["id"]) for row in candidates], DECODER_VERSION)
    except Exception:
        for row in candidates:
            _DECODE_QUEUE_ACTIVE_IDS.discard(int(row["id"]))
            _DECODE_QUEUE_ACTIVE_SIGNATURES.discard(str(row["signature"]))
        raise
    sealed = {int(row["id"]) for row in sealed_rows}
    for row in candidates:
        if int(row["id"]) in sealed:
            claimed.append(row)
        else:
            _DECODE_QUEUE_ACTIVE_IDS.discard(int(row["id"]))
            _DECODE_QUEUE_ACTIVE_SIGNATURES.discard(str(row["signature"]))


async def reprocess_pending(
    pool: asyncpg.Pool, providers: dict[str, Provider],
    session: aiohttp.ClientSession, registry: dict,
    semaphore: asyncio.Semaphore, decode_queue: asyncio.Queue | None = None,
) -> None:
    """Retry raw-first notifications in bounded batches without starving live intake.

    Three claim phases per cycle: (1) coverage-pair rows, bounded at
    COVERAGE_PAIR_CLAIM_BATCH and exempt from the live-queue yield --
    a handful of terminal decodes completes the negative proof every
    launch field waits on, and yielding them behind a saturated queue
    made coverage unreachable; (2) fresh-create rows (batch 58),
    bounded at FRESH_CREATE_CLAIM_BATCH and likewise yield-exempt --
    a create deferred by the live queue is the launch registration
    path, and the general claim's last tier plus the yield starved
    it; (3) the general pending claim under the existing
    yield/fair-share policy. All phases run through the same
    semaphore and dual-provider decode gates.

    Batch 61 adds an M3-guided selection inside phase (3): up to
    M3_CLAIM_BATCH pending rows whose reception attribution
    resolves to the graduated shadow's universe (see
    collector/reception_attribution.py). In unpaused cycles the
    phase's claims are carved out of the general claim's own
    budget (a reordering, never an addition); under backpressure
    it is yield-exempt like phases (1) and (2) -- production
    measurement at deployment showed the live queue permanently
    saturated (depth 1000/1000, the general claim reduced to its
    fair-share row), so an unpaused-only phase would never run,
    the same starvation batches 53/58 removed for their phases.
    """
    validate_pending_retry_config()
    retry_paused = False
    consecutive_yields = 0
    last_backpressure_log = 0.0
    failure_delay = 5.0
    while True:
        retry_paused = should_pause_pending_retries(
            decode_queue, retry_paused,
            PENDING_RETRY_QUEUE_HIGH_WATERMARK, PENDING_RETRY_QUEUE_LOW_WATERMARK,
        ) if decode_queue is not None else False
        if retry_paused:
            consecutive_yields += 1
            retry_batch_limit = pending_retry_batch_limit(
                True, consecutive_yields,
                PENDING_RETRY_MAX_CONSECUTIVE_YIELDS, PENDING_RETRY_BATCH_SIZE,
            )
            if retry_batch_limit == 0:
                now = asyncio.get_running_loop().time()
                if now - last_backpressure_log >= 30:
                    LOG.info(
                        "pending_retry_yielded_to_live_queue queue_depth=%s queue_capacity=%s "
                        "high_watermark=%.2f low_watermark=%.2f consecutive_yields=%s",
                        decode_queue.qsize(), decode_queue.maxsize,
                        PENDING_RETRY_QUEUE_HIGH_WATERMARK, PENDING_RETRY_QUEUE_LOW_WATERMARK,
                        consecutive_yields,
                    )
                    last_backpressure_log = now
                # General claim yields; coverage-pair phase below
                # still runs (bounded, pair-exact).
            else:
                # Reserve one retry slot after bounded live-priority yields. It uses
                # the same semaphore and dual-provider gates as live work.
                consecutive_yields = 0
                LOG.info(
                    "pending_retry_fair_share queue_depth=%s queue_capacity=%s batch_limit=1",
                    decode_queue.qsize(), decode_queue.maxsize,
                )
        else:
            consecutive_yields = 0
            retry_batch_limit = pending_retry_batch_limit(
                False, 0, PENDING_RETRY_MAX_CONSECUTIVE_YIELDS,
                PENDING_RETRY_BATCH_SIZE,
            )
        claimed = []
        coverage_claimed = 0
        fresh_create_claimed = 0
        m3_claimed = 0
        try:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    coverage_rows = await conn.fetch(
                        COVERAGE_PAIR_CLAIM_SQL,
                        COVERAGE_PAIR_CLAIM_BATCH, list(providers.keys()),
                        list(_DECODE_QUEUE_ACTIVE_IDS),
                        list(_DECODE_QUEUE_ACTIVE_SIGNATURES
                             | set(_ACTIVE_DECODE_SIGNATURES)),
                    )
                    await _claim_pending_rows(conn, coverage_rows, claimed)
                    coverage_claimed = len(claimed)
                    # Batch 58: fresh-create phase, yield-exempt
                    # like coverage pairs (bounded by
                    # FRESH_CREATE_CLAIM_BATCH). Runs
                    # before the general claim so a deferred create
                    # is rescued inside its freshness window instead
                    # of the general claim's last tier.
                    fresh_rows = await conn.fetch(
                        FRESH_CREATE_CLAIM_SQL,
                        FRESH_CREATE_CLAIM_BATCH, list(providers.keys()),
                        FRESH_CREATE_CLAIM_WINDOW_SECONDS,
                        FRESH_CREATE_CLAIM_PREFILTER,
                        list(_DECODE_QUEUE_ACTIVE_IDS),
                        list(_DECODE_QUEUE_ACTIVE_SIGNATURES
                             | set(_ACTIVE_DECODE_SIGNATURES)),
                    )
                    await _claim_pending_rows(conn, fresh_rows, claimed)
                    fresh_create_claimed = len(claimed) - coverage_claimed
                    # Batch 61: M3-guided claim. Yield-exempt
                    # like the coverage and fresh-create phases
                    # (the live queue is permanently saturated in
                    # production, so a phase gated on unpaused
                    # cycles starves); in unpaused cycles its
                    # claims are carved out of the general
                    # claim's budget below, so there it is a pure
                    # reordering of existing decode budget toward
                    # the graduated universe's fresh trades. The
                    # attribution index only selects; the decode
                    # itself is the unchanged dual-provider path.
                    general_claim_limit = retry_batch_limit
                    if m3_claim_enabled():
                        # Failure-isolated on purpose: this phase
                        # only reorders budget, so any error in it
                        # degrades to the pre-batch-61 cycle (the
                        # general claim below keeps the full budget)
                        # instead of aborting the cycle.
                        try:
                            include_watchlist = (
                                await watchlist_table_present(conn))
                            m3_rows = await conn.fetch(
                                M3_CLAIM_SQL if include_watchlist
                                else M3_CLAIM_SQL_NO_WATCHLIST,
                                M3_CLAIM_BATCH, PUMPSWAP_PROGRAM_ID,
                                M3_CLAIM_WINDOW_SECONDS,
                                M3_CLAIM_PREFILTER,
                                min_volume_h1_usd(),
                                UNIVERSE_SNAPSHOT_MAX_AGE_MINUTES,
                                list(EXCLUDED_QUOTE_MINTS),
                                list(_DECODE_QUEUE_ACTIVE_IDS),
                                list(_DECODE_QUEUE_ACTIVE_SIGNATURES
                                     | set(_ACTIVE_DECODE_SIGNATURES)),
                            )
                            await _claim_pending_rows(
                                conn, m3_rows, claimed)
                            m3_claimed = (
                                len(claimed) - coverage_claimed
                                - fresh_create_claimed)
                            if retry_batch_limit >= PENDING_RETRY_BATCH_SIZE:
                                general_claim_limit = max(
                                    0, retry_batch_limit - m3_claimed)
                            await prune_attributions(
                                conn,
                                RECEPTION_ATTRIBUTION_RETENTION_HOURS)
                        except Exception as exc:  # noqa: BLE001
                            LOG.warning(
                                "m3_claim_failed error_type=%s",
                                type(exc).__name__)
                    if retry_batch_limit == 0:
                        # Batch 11: hot-sibling rows exempt from the
                        # live-queue yield like coverage pairs
                        # (bounded 4/cycle, tier rows only): three
                        # yielded cycles killed the 30 s organic
                        # window before the claim ever ran.
                        hot_rows = await conn.fetch(
                            HOT_SIBLING_CLAIM_SQL,
                            HOT_SIBLING_CLAIM_BATCH,
                            list(providers.keys()),
                            PENDING_MAX_AGE_SECONDS,
                            list(_DECODE_QUEUE_ACTIVE_IDS),
                            list(_DECODE_QUEUE_ACTIVE_SIGNATURES
                             | set(_ACTIVE_DECODE_SIGNATURES)),
                        )
                        await _claim_pending_rows(conn, hot_rows, claimed)
                    if general_claim_limit > 0:
                        rows = await conn.fetch(
                            PENDING_RETRY_CLAIM_SQL,
                            general_claim_limit, list(providers.keys()),
                            DECODER_VERSION, PENDING_MAX_AGE_SECONDS,
                            list(_DECODE_QUEUE_ACTIVE_IDS),
                            list(_DECODE_QUEUE_ACTIVE_SIGNATURES
                             | set(_ACTIVE_DECODE_SIGNATURES)),
                        )
                        await _claim_pending_rows(conn, rows, claimed)
            if claimed:
                completed = await process_pending_retry_batch(
                    pool, providers, session, registry, semaphore, claimed,
                )
                LOG.info(
                    "pending retry batch claimed=%s coverage_claimed=%s "
                    "fresh_create_claimed=%s m3_claimed=%s completed=%s",
                    len(claimed), coverage_claimed, fresh_create_claimed,
                    m3_claimed, completed)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # A transient PostgreSQL timeout must not escape this background task:
            # main() gathers all tasks, so an uncaught retry-query error would stop
            # both live WebSocket consumers and every observer.
            LOG.warning(
                "pending_retry_query_failed error_type=%s retry_in=%.1fs",
                type(exc).__name__, failure_delay,
            )
            await asyncio.sleep(failure_delay)
            failure_delay = min(failure_delay * 2, 60.0)
            continue
        finally:
            _DECODE_QUEUE_ACTIVE_IDS.difference_update(
                int(row["id"]) for row in claimed
            )
            _DECODE_QUEUE_ACTIVE_SIGNATURES.difference_update(
                str(row["signature"]) for row in claimed
            )
        failure_delay = 5.0
        await asyncio.sleep(PENDING_RETRY_INTERVAL_SECONDS)


_DECODE_QUEUE_FULL_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_STALE_EVICTION_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_CLASS_EVICTION_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_UNKNOWN_SHED_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_DEQUEUE_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_STALE_AT_DEQUEUE_COUNTS: dict[str, int] = {}
_DECODE_QUEUE_AGE_SECONDS_TOTAL: dict[str, float] = {}
_DECODE_QUEUE_AGE_SECONDS_MAX: dict[str, float] = {}


def _notification_received_at(item: tuple) -> datetime | None:
    value = item[4] if len(item) > 4 else None
    return value if isinstance(value, datetime) and value.tzinfo is not None else None


class FreshnessDecodeQueue(asyncio.Queue):
    """Bounded freshest-first decode queue with oldest-item anti-starvation.

    FIFO made a fresh candidate wait behind the whole 200-item queue (about
    five minutes at the free paired ceiling) even though stale rows remain
    durable and recoverable. Pure LIFO would starve older evidence and bias
    learning samples. This queue therefore grants the freshest queued item
    for ``fresh_per_oldest`` grants, then the oldest, repeating. It changes
    ordering only: capacity, durability, quorum and decode attempts are
    unchanged, and evicted/deferred rows remain pending in Postgres.
    """

    def __init__(self, maxsize: int = 0, *, fresh_per_oldest: int = DECODE_QUEUE_FRESH_PER_OLDEST):
        if isinstance(fresh_per_oldest, bool) or not 1 <= fresh_per_oldest <= 16:
            raise ValueError("decode_queue_fresh_per_oldest_out_of_range")
        super().__init__(maxsize=maxsize)
        self.fresh_per_oldest = fresh_per_oldest
        self._fresh_grants_since_oldest = 0

    def _oldest_index(self) -> int:
        return min(
            range(len(self._queue)),
            key=lambda i: (
                _notification_received_at(self._queue[i]) is not None,
                _notification_received_at(self._queue[i]) or datetime.min.replace(tzinfo=timezone.utc),
                i,
            ),
        )

    def _freshest_index(self) -> int:
        return max(
            range(len(self._queue)),
            key=lambda i: (
                _notification_received_at(self._queue[i]) or datetime.min.replace(tzinfo=timezone.utc),
                self._queue[i][3] if len(self._queue[i]) > 3 and isinstance(self._queue[i][3], int) else -1,
                i,
            ),
        )

    def _get(self):
        if len(self._queue) == 1:
            self._fresh_grants_since_oldest = 0
            return self._queue.popleft()
        oldest = self._oldest_index()
        if self._fresh_grants_since_oldest >= self.fresh_per_oldest:
            self._fresh_grants_since_oldest = 0
            item = self._queue[oldest]
            del self._queue[oldest]
            return item
        # Highest admission class first; freshest within the class.
        best_rank = max(self._item_class_rank(item)
                        for item in self._queue)
        freshest = max(
            (i for i, item in enumerate(self._queue)
             if self._item_class_rank(item) == best_rank),
            key=lambda i: (
                _notification_received_at(self._queue[i])
                or datetime.min.replace(tzinfo=timezone.utc), i))
        item = self._queue[freshest]
        del self._queue[freshest]
        if freshest == oldest:
            self._fresh_grants_since_oldest = 0
        else:
            self._fresh_grants_since_oldest += 1
        return item

    def _item_class_rank(self, item) -> int:
        trace = item[8] if len(item) > 8 else None
        cls = trace.get("admission_class") if isinstance(trace, dict) else None
        return ADMISSION_CLASS_RANK.get(cls, 1)

    def pop_lowest_class_oldest_nowait(self, incoming_rank: int):
        """Evict oldest item of a strictly lower class, or None."""
        candidates = [
            i for i, item in enumerate(self._queue)
            if self._item_class_rank(item) < incoming_rank]
        if not candidates:
            return None
        index = min(
            candidates,
            key=lambda i: (
                self._item_class_rank(self._queue[i]),
                _notification_received_at(self._queue[i])
                or datetime.min.replace(tzinfo=timezone.utc), i))
        item = self._queue[index]
        del self._queue[index]
        if self._unfinished_tasks <= 0:
            raise ValueError("task_done() called too many times")
        self._unfinished_tasks -= 1
        if self._unfinished_tasks == 0:
            self._finished.set()
        self._wakeup_next(self._putters)
        return item

    def peek_oldest(self) -> tuple | None:
        if not self._queue:
            return None
        return self._queue[self._oldest_index()]

    def pop_oldest_nowait(self) -> tuple:
        if not self._queue:
            raise asyncio.QueueEmpty
        index = self._oldest_index()
        item = self._queue[index]
        del self._queue[index]
        # Mirror Queue.get_nowait bookkeeping for an item intentionally
        # removed without a worker task_done() call.
        if self._unfinished_tasks <= 0:
            raise ValueError("task_done() called too many times")
        self._unfinished_tasks -= 1
        if self._unfinished_tasks == 0:
            self._finished.set()
        self._wakeup_next(self._putters)
        return item


def _queued_admission_class(item) -> str:
    trace = item[8] if len(item) > 8 else None
    cls = trace.get("admission_class") if isinstance(trace, dict) else None
    return cls if cls in ADMISSION_CLASS_RANK else "unknown"


def decode_queue_metrics_snapshot(reset: bool = False) -> list[dict]:
    """Bounded observational counters for decode-queue pressure.

    ``deferred_queue_full`` counts persisted notifications that did not fit
    the in-memory queue (their DB rows stay pending for the retry loop);
    ``stale_head_evictions`` counts queued items evicted by age in favour of
    newer work (also still durable); ``class_evictions`` counts items
    evicted by a higher admission class, keyed by the evicted item's
    provider (batch 18: it was counted but never exposed or reset);
    ``unknown_shed_saturation`` counts unknown arrivals sampled out
    of a full queue (batch 18). Emitted periodically by the
    diagnostics loop so queue/freshness tuning is based on observed
    discards, not guesses.
    """
    providers = sorted(
        set(_DECODE_QUEUE_FULL_COUNTS)
        | set(_DECODE_QUEUE_STALE_EVICTION_COUNTS)
        | set(_DECODE_QUEUE_CLASS_EVICTION_COUNTS)
        | set(_DECODE_QUEUE_UNKNOWN_SHED_COUNTS)
        | set(_DECODE_QUEUE_DEQUEUE_COUNTS)
    )
    result = [
        {
            "provider_id": provider_id,
            "deferred_queue_full": _DECODE_QUEUE_FULL_COUNTS.get(provider_id, 0),
            "stale_head_evictions": _DECODE_QUEUE_STALE_EVICTION_COUNTS.get(
                provider_id, 0
            ),
            "class_evictions": _DECODE_QUEUE_CLASS_EVICTION_COUNTS.get(
                provider_id, 0
            ),
            "unknown_shed_saturation":
                _DECODE_QUEUE_UNKNOWN_SHED_COUNTS.get(provider_id, 0),
            "dequeued": _DECODE_QUEUE_DEQUEUE_COUNTS.get(provider_id, 0),
            "stale_at_dequeue": _DECODE_QUEUE_STALE_AT_DEQUEUE_COUNTS.get(
                provider_id, 0
            ),
            "dequeue_age_seconds_total": round(
                _DECODE_QUEUE_AGE_SECONDS_TOTAL.get(provider_id, 0.0), 3
            ),
            "dequeue_age_seconds_max": round(
                _DECODE_QUEUE_AGE_SECONDS_MAX.get(provider_id, 0.0), 3
            ),
        }
        for provider_id in providers
    ]
    if reset:
        _DECODE_QUEUE_FULL_COUNTS.clear()
        _DECODE_QUEUE_STALE_EVICTION_COUNTS.clear()
        _DECODE_QUEUE_CLASS_EVICTION_COUNTS.clear()
        _DECODE_QUEUE_UNKNOWN_SHED_COUNTS.clear()
        _DECODE_QUEUE_DEQUEUE_COUNTS.clear()
        _DECODE_QUEUE_STALE_AT_DEQUEUE_COUNTS.clear()
        _DECODE_QUEUE_AGE_SECONDS_TOTAL.clear()
        _DECODE_QUEUE_AGE_SECONDS_MAX.clear()
    return result


def _evict_stale_decode_queue_head(
    decode_queue: asyncio.Queue, incoming: tuple,
    *, max_age_seconds: int = DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS,
) -> bool:
    """Replace only the oldest stale queued item; never delete its DB row.

    Batch 18 class guard: a lower-class arrival never stale-evicts a
    higher-class queued item (an unknown arrival could evict a stale
    create, the exact evidence the queue exists to protect).
    """
    if max_age_seconds < 1:
        return False
    incoming_at = incoming[4] if len(incoming) > 4 else None
    if not isinstance(incoming_at, datetime) or incoming_at.tzinfo is None:
        return False
    if isinstance(decode_queue, FreshnessDecodeQueue):
        oldest = decode_queue.peek_oldest()
        if oldest is None:
            return False
    else:
        # Compatibility for plain Queue test doubles: FIFO head is oldest.
        try:
            oldest = decode_queue.get_nowait()
        except asyncio.QueueEmpty:
            return False
        decode_queue.task_done()
        decode_queue.put_nowait(oldest)
    oldest_at = _notification_received_at(oldest)
    now = datetime.now(timezone.utc)
    stale = (
        oldest_at is not None
        and (now - oldest_at).total_seconds() > max_age_seconds
        and incoming_at > oldest_at
    )
    if not stale:
        return False
    if (ADMISSION_CLASS_RANK[_queued_admission_class(incoming)]
            < ADMISSION_CLASS_RANK[_queued_admission_class(oldest)]):
        return False
    if isinstance(decode_queue, FreshnessDecodeQueue):
        removed = decode_queue.pop_oldest_nowait()
        if removed is not oldest:
            # Single-threaded asyncio makes this unreachable in production;
            # fail closed rather than evicting a different row.
            decode_queue.put_nowait(removed)
            return False
    else:
        removed = decode_queue.get_nowait()
        decode_queue.task_done()
        if removed is not oldest:
            decode_queue.put_nowait(removed)
            return False
    _DECODE_QUEUE_ACTIVE_IDS.discard(int(oldest[1]))
    _DECODE_QUEUE_ACTIVE_SIGNATURES.discard(str(oldest[2]))
    evicted_provider = str(oldest[0].provider_id)
    _DECODE_QUEUE_STALE_EVICTION_COUNTS[evicted_provider] = (
        _DECODE_QUEUE_STALE_EVICTION_COUNTS.get(evicted_provider, 0) + 1
    )
    # Batch 17: one WARNING per eviction was ~9,400 log lines/h
    # of pure CPU/IO under saturation; count every eviction (the
    # metrics snapshot keeps the exact total) and log first/500th.
    evicted_total = _DECODE_QUEUE_STALE_EVICTION_COUNTS[evicted_provider]
    if evicted_total == 1 or evicted_total % 500 == 0:
        LOG.warning(
            "decode_queue_stale_item_evicted provider=%s "
            "evicted_provider=%s evicted_class=%s incoming_class=%s "
            "evicted_age_seconds=%.0f "
            "evicted_total=%s recovery=persistent_retry",
            incoming[0].provider_id, oldest[0].provider_id,
            _queued_admission_class(oldest),
            _queued_admission_class(incoming),
            (now - oldest_at).total_seconds(), evicted_total,
        )
    return True


def enqueue_persisted_notification(
    decode_queue: asyncio.Queue, notification: tuple, provider_id: str,
    admission: str = "unknown",
) -> bool:
    """Enqueue a notification already persisted in Postgres without blocking WSS intake.

    If the in-memory queue is full, the raw row remains pending and is recovered by
    reprocess_pending. Blocking here would stop slotSubscribe processing and make a
    healthy websocket look stale while the decoder catches up.
    """
    raw_id = int(notification[1])
    signature = str(notification[2])
    if (raw_id in _DECODE_QUEUE_ACTIVE_IDS
            or signature in _DECODE_QUEUE_ACTIVE_SIGNATURES
            or signature in _ACTIVE_DECODE_SIGNATURES):
        return True
    # Preserve tuple slots: index 5 is stream receipt monotonic seconds,
    # index 6 is its absolute monotonic nanosecond anchor, index 7 is enqueue time.
    dispatch_trace = {"duration_us": None,
                      "admission_class": admission
                      if admission in ADMISSION_CLASS_RANK
                      else "unknown"}
    if len(notification) == 5:
        queued_notification = (*notification, None, None, time.monotonic(), dispatch_trace)
    elif len(notification) == 6:
        queued_notification = (*notification, None, time.monotonic(), dispatch_trace)
    elif len(notification) == 7:
        queued_notification = (*notification, time.monotonic(), dispatch_trace)
    else:
        raise ValueError("decode_notification_shape_invalid")
    dispatch_started_ns = time.monotonic_ns()
    try:
        decode_queue.put_nowait(queued_notification)
        dispatch_trace["duration_us"] = max(
            0, (time.monotonic_ns() - dispatch_started_ns) // 1000)
        _DECODE_QUEUE_ACTIVE_IDS.add(raw_id)
        _DECODE_QUEUE_ACTIVE_SIGNATURES.add(signature)
        return True
    except asyncio.QueueFull:
        # Batch 18 unknown saturation shed (see
        # UNKNOWN_SATURATION_SHED_DENOMINATOR): only on a full
        # queue, only unknown, deterministic by signature. The DB
        # row stays pending for persistent recovery; returning
        # False keeps the not-queued contract, counted separately
        # from deferred so the effect is measurable.
        if (dispatch_trace["admission_class"] == "unknown"
                and _unknown_saturation_shed(signature)):
            shed_total = _DECODE_QUEUE_UNKNOWN_SHED_COUNTS.get(
                provider_id, 0) + 1
            _DECODE_QUEUE_UNKNOWN_SHED_COUNTS[provider_id] = shed_total
            if shed_total == 1 or shed_total % 500 == 0:
                LOG.info(
                    "decode_queue_unknown_shed_saturation provider=%s "
                    "shed_total=%s denominator=%s "
                    "recovery=persistent_retry",
                    provider_id, shed_total,
                    UNKNOWN_SATURATION_SHED_DENOMINATOR)
            return False
        evicted = None
        if isinstance(decode_queue, FreshnessDecodeQueue):
            evicted = decode_queue.pop_lowest_class_oldest_nowait(
                ADMISSION_CLASS_RANK[dispatch_trace["admission_class"]])
            if evicted is not None:
                _DECODE_QUEUE_ACTIVE_IDS.discard(int(evicted[1]))
                _DECODE_QUEUE_ACTIVE_SIGNATURES.discard(str(evicted[2]))
                # Keyed by the evicted item's provider (batch 18),
                # matching stale evictions.
                evicted_provider = str(evicted[0].provider_id)
                class_total = _DECODE_QUEUE_CLASS_EVICTION_COUNTS.get(
                    evicted_provider, 0) + 1
                _DECODE_QUEUE_CLASS_EVICTION_COUNTS[evicted_provider] = (
                    class_total)
                if class_total == 1 or class_total % 500 == 0:
                    LOG.info(
                        "decode_queue_class_eviction provider=%s "
                        "evicted_provider=%s evicted_class=%s "
                        "incoming_class=%s evicted_total=%s "
                        "recovery=persistent_retry",
                        provider_id, evicted_provider,
                        _queued_admission_class(evicted),
                        dispatch_trace["admission_class"],
                        class_total)
        if evicted is not None or _evict_stale_decode_queue_head(
                decode_queue, queued_notification):
            decode_queue.put_nowait(queued_notification)
            dispatch_trace["duration_us"] = max(
                0, (time.monotonic_ns() - dispatch_started_ns) // 1000)
            _DECODE_QUEUE_ACTIVE_IDS.add(raw_id)
            _DECODE_QUEUE_ACTIVE_SIGNATURES.add(signature)
            return True
        count = _DECODE_QUEUE_FULL_COUNTS.get(provider_id, 0) + 1
        _DECODE_QUEUE_FULL_COUNTS[provider_id] = count
        if count == 1 or count % 100 == 0:
            LOG.warning(
                "decode_queue_saturated provider=%s deferred_persisted_notifications=%s recovery=persistent_retry",
                provider_id, count,
            )
        return False



async def consume_publicnode_yellowstone_processed(
    provider: Provider, registry: dict, cache: ProcessedSignalCache,
) -> None:
    """Collect early processed observations for latency correlation only.

    This stream never writes raw transaction rows, updates provider health/quorum,
    decodes strategy evidence, or authorizes PAPER entries. The confirmed stream
    remains the only Yellowstone path that enters durable decoding.
    """
    config = load_publicnode_yellowstone_config()
    if not config.enabled or provider.provider_id != "publicnode":
        raise RuntimeError("publicnode_yellowstone_processed_provider_binding_invalid")
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    delay = 1.0
    while True:
        try:
            first_update = True
            async for update in publicnode_yellowstone_updates(
                config, program_ids, commitment="processed",
            ):
                if first_update:
                    LOG.info(
                        "connected provider=%s transport=yellowstone_grpc_processed mode=advisory_only",
                        provider.provider_id,
                    )
                    first_update = False
                    delay = 1.0
                if update.WhichOneof("update_oneof") != "transaction":
                    continue
                tx_update = update.transaction
                slot = int(tx_update.slot)
                tx_info = tx_update.transaction
                raw_signature = bytes(tx_info.signature) if tx_info.signature else (
                    bytes(tx_info.transaction.signatures[0]) if tx_info.transaction.signatures else b""
                )
                transaction_index = int(tx_info.index)
                if slot <= 0 or len(raw_signature) != 64 or not 0 <= transaction_index <= 2**63 - 1:
                    LOG.debug("yellowstone_processed_signal_rejected slot=%s", slot)
                    continue
                signature = b58encode(raw_signature)
                cache.record(signature, slot, transaction_index)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "yellowstone_processed_stream_degraded error_type=%s retry_seconds=%.1f",
                type(exc).__name__, delay,
            )
        await asyncio.sleep(delay)
        delay = min(30.0, delay * 2.0)


async def consume_publicnode_yellowstone(
    pool: asyncpg.Pool, provider: Provider, registry: dict,
    decode_queue: asyncio.Queue, processed_cache: ProcessedSignalCache | None = None,
    hub: FeedPersistenceHub | None = None,
) -> None:
    """Use PublicNode Yellowstone as provider A's feed; it never becomes a third vote.

    Same reception/persistence separation as the websocket feed
    (2026-12-19): slot updates coalesce in the hub, transactions
    persist through its bounded queue. This does not activate
    Yellowstone; config gating is unchanged.
    """
    hub = hub or FeedPersistenceHub(pool)
    config = load_publicnode_yellowstone_config()
    if not config.enabled or provider.provider_id != "publicnode":
        raise RuntimeError("publicnode_yellowstone_provider_binding_invalid")
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    metrics = YELLOWSTONE_STREAM_METRICS
    delay = 1.0
    # Gap recovery (batch 26): the last confirmed slot/transaction
    # observed survives reconnects so the resubscribe can ask the
    # provider to replay from the next slot. Replay never bypasses
    # durable dedupe or dual-RPC quorum; it only avoids silently
    # losing the disconnect window. If the provider rejects replay
    # (INVALID_ARGUMENT/UNIMPLEMENTED), resume is dropped once and
    # the next attempt is a plain live subscription.
    resume_after_slot = 0
    resume_rejected = False
    confirmed_conflicts = ConfirmedSignatureConflictTracker()
    replay_attempted_slot = 0
    last_stream_progress_at = 0.0
    while True:
        latest_observed_slot = resume_after_slot
        last_slot_at = time.monotonic()
        # Replay the last observed slot itself, not the next one: a
        # slot update can arrive before its transactions are persisted,
        # and durable dedupe absorbs the duplicates. Bounded hard:
        # only after a short disconnect (<=30 s, so the replay window
        # is at most ~75 slots), one attempt per resume slot, and a
        # provider rejection drops replay for the life of the process.
        # Replay is recovery_attempted_not_proven: completeness still
        # comes from slot coverage and dual-RPC quorum, never replay.
        from_slot = (
            resume_after_slot
            if resume_after_slot > 0 and not resume_rejected
            and replay_attempted_slot != resume_after_slot
            and time.monotonic() - last_stream_progress_at <= 30.0
            else None)
        if from_slot is not None:
            replay_attempted_slot = resume_after_slot
        try:
            first_update = True
            async for update in publicnode_yellowstone_updates(
                    config, program_ids, from_slot=from_slot):
                stream_received_monotonic_ns = time.monotonic_ns()
                stream_received_monotonic = stream_received_monotonic_ns / 1_000_000_000.0
                stream_received_at = datetime.now(timezone.utc)
                if first_update:
                    metrics.record_stream_connected(stream_received_monotonic)
                    await mark_provider_connected(pool, provider.provider_id)
                    LOG.info(
                        "connected provider=%s transport=yellowstone_grpc endpoint=%s commitment=confirmed",
                        provider.provider_id, config.endpoint,
                    )
                    first_update = False
                    # Saturation backoff survives a bare resubscribe:
                    # it resets only once the persist queue drained
                    # below the low watermark.
                    if hub.reconnect_delay_reset_allowed():
                        delay = 1.0
                kind = update.WhichOneof("update_oneof")
                if kind == "slot" and int(update.slot.slot) > 0:
                    last_slot_at = stream_received_monotonic
                elif provider_slot_delivery_stale(
                        last_slot_at, stream_received_monotonic):
                    # Transactions flowing with a silent slot stream
                    # freeze the heartbeat exactly like the websocket
                    # feed did on 2026-12-21; reconnect to resubscribe.
                    LOG.warning(
                        "provider_slot_delivery_stale provider_id=%s "
                        "transport=yellowstone_grpc "
                        "seconds_since_last_slot=%.0f reconnecting",
                        provider.provider_id,
                        stream_received_monotonic - last_slot_at,
                    )
                    raise RuntimeError("provider_slot_delivery_stale")
                if kind == "slot":
                    slot = int(update.slot.slot)
                    if slot > 0:
                        slot_status = int(update.slot.status)
                        metrics.record_slot_update(
                            slot, slot_status, stream_received_monotonic,
                            parent=int(getattr(update.slot, "parent", 0) or 0)
                            or None,
                            dead=bool(getattr(
                                update.slot, "dead_error", "")))
                        latest_observed_slot = max(latest_observed_slot, slot)
                        resume_after_slot = max(resume_after_slot, slot)
                        last_stream_progress_at = stream_received_monotonic
                        hub.offer_heartbeat(
                            provider.provider_id, slot, stream_received_at)
                        capacity = metrics.snapshot_if_due(
                            queue_depth=decode_queue.qsize(),
                            queue_capacity=decode_queue.maxsize)
                        if capacity is not None:
                            LOG.info(
                                "yellowstone_stream_capacity provider=%s metrics=%s",
                                provider.provider_id,
                                json.dumps(capacity, sort_keys=True))
                    continue
                if kind != "transaction":
                    continue

                slot = int(update.transaction.slot)
                transaction_index = int(update.transaction.transaction.index)
                if not 0 <= transaction_index <= 2**63 - 1:
                    raise ValueError("yellowstone_transaction_index_invalid")
                transaction = None
                payload_complete = False
                try:
                    transaction = transaction_to_rpc_json(update.transaction.transaction, slot)
                    payload_complete = True
                    matched_programs = matching_program_ids(transaction, program_ids)
                    if matched_programs:
                        notification = notification_from_yellowstone(transaction)
                        signature = transaction["signature"]
                    else:
                        # The server filter matched, but local account-key mapping was
                        # incomplete. Keep the candidate and let dual HTTP hydration decide.
                        notification = notification_from_yellowstone(transaction)
                        signature = transaction["signature"]
                        transaction = None
                        payload_complete = False
                        matched_programs = program_ids
                        LOG.warning(
                            "yellowstone_program_identity_incomplete provider=%s slot=%s http_fallback=true",
                            provider.provider_id, slot,
                        )
                except (TypeError, ValueError, OverflowError) as exc:
                    try:
                        notification = fallback_notification_from_yellowstone(
                            update.transaction.transaction, slot,
                        )
                    except (TypeError, ValueError, OverflowError) as fallback_exc:
                        LOG.warning(
                            "yellowstone_transaction_rejected provider=%s slot=%s reason=%s fallback_reason=%s",
                            provider.provider_id, slot, str(exc), str(fallback_exc),
                        )
                        continue
                    # The subscription filter already matched one of our program IDs,
                    # but incomplete metadata may prevent identifying which one locally.
                    # Persist candidate logs under every watched ID and let the normal
                    # fail-open classifier plus independent HTTP views resolve it.
                    matched_programs = program_ids
                    signature = notification["params"]["result"]["value"]["signature"]
                    LOG.warning(
                        "yellowstone_transaction_incomplete provider=%s slot=%s reason=%s http_fallback=true",
                        provider.provider_id, slot, str(exc),
                    )

                conflict_state = confirmed_conflicts.observe(
                    signature, slot, transaction_index,
                    now=stream_received_monotonic)
                if conflict_state == "conflict":
                    # Same signature, different slot/index: a fork
                    # re-emission. Durable dedupe would keep the first
                    # slot and swallow this silently; drop the
                    # conflicting duplicate and make it visible.
                    metrics.record_confirmed_signature_conflict()
                    LOG.warning(
                        "yellowstone_confirmed_signature_conflict "
                        "provider=%s slot=%s transaction_index=%s "
                        "conflicts_total=%s",
                        provider.provider_id, slot, transaction_index,
                        confirmed_conflicts.conflicts,
                    )
                    continue

                if processed_cache is not None:
                    lead_ms = processed_cache.match_confirmed(signature, slot, transaction_index)
                    if lead_ms is not None:
                        metrics.record_processed_lead(lead_ms)
                        LOG.info(
                            "yellowstone_processed_signal_confirmed provider=%s slot=%s lead_ms=%.3f",
                            provider.provider_id, slot, lead_ms,
                        )

                received_at = stream_received_at
                # Classify at reception, before enqueueing: a
                # conclusively terminal transaction is sheddable
                # under saturation instead of disconnecting the feed.
                # Batch 17: one scan per matched program feeds
                # classify, sample and admission.
                scans_by_program = {
                    program_id: _scan_watched_instructions(
                        notification, program_id)
                    for program_id in matched_programs
                }
                prefilter_by_program = {
                    program_id: _classify_from_scan(
                        notification, program_id, registry,
                        scans_by_program[program_id])
                    for program_id in matched_programs
                }
                sheddable = bool(prefilter_by_program) and all(
                    status is not None
                    for status in prefilter_by_program.values())
                if not hub.enqueue_log({
                        "kind": "yellowstone",
                        "provider": provider,
                        "provider_id": provider.provider_id,
                        "registry": registry,
                        "decode_queue": decode_queue,
                        "received_at": received_at,
                        "stream_received_monotonic":
                            stream_received_monotonic,
                        "stream_received_monotonic_ns": stream_received_monotonic_ns,
                        "host_boot_id": HOST_BOOT_ID,
                        "time_namespace_id": HOST_TIME_NAMESPACE_ID,
                        "signature": signature, "slot": slot,
                        "matched_programs": list(matched_programs),
                        "notification": notification,
                        "transaction": transaction,
                        "transaction_index": transaction_index,
                        "protobuf_bytes":
                            int(update.transaction.ByteSize()),
                        "payload_complete": payload_complete,
                        "program_match_confirmed": bool(
                            transaction is not None and matched_programs),
                        "slot_offset": (
                            (latest_observed_slot - slot)
                            if latest_observed_slot > slot else None),
                        "dedup_key": (provider.provider_id, signature,
                                      "yellowstone"),
                        "prefilter_by_program": prefilter_by_program,
                        "admission_by_program": {
                            program_id: _admission_class_from_scan(
                                scans_by_program[program_id])
                            for program_id in matched_programs
                        },
                        # Batch 59: whether each program's scan was
                        # inconclusive (None), so persistence can
                        # retain the logs instead of stubbing them.
                        "scan_inconclusive_by_program": {
                            program_id: scans_by_program[program_id] is None
                            for program_id in matched_programs
                        },
                }, sheddable=sheddable,
                   sample_shed=(not sheddable
                                and _trade_sample_shed_from_scans(
                                    [scans_by_program[pid]
                                     for pid in matched_programs],
                                    signature))):
                    # Saturation: feed is not healthy; disconnect
                    # and reconnect instead of dropping evidence.
                    raise RuntimeError("feed_log_persist_saturated")
                if slot > 0:
                    resume_after_slot = max(resume_after_slot, slot)
                    last_stream_progress_at = stream_received_monotonic
            raise ConnectionError("publicnode_yellowstone_stream_ended")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            metrics.record_stream_disconnected()
            reason = type(exc).__name__
            code = getattr(exc, "code", None)
            if callable(code):
                try:
                    status = code()
                    status_name = getattr(status, "name", "error")
                    reason = f"grpc_{status_name}"
                    if from_slot is not None and status_name in {
                            "INVALID_ARGUMENT", "UNIMPLEMENTED"}:
                        # Provider does not support replay: drop it
                        # and retry live promptly instead of backing
                        # off to the maximum delay.
                        resume_rejected = True
                        delay = 1.0
                        reason = "yellowstone_replay_rejected"
                    elif status_name in {"UNAUTHENTICATED", "PERMISSION_DENIED", "INVALID_ARGUMENT", "UNIMPLEMENTED"}:
                        delay = config.reconnect_max_seconds
                except Exception:
                    pass
            if str(exc) == "feed_log_persist_saturated":
                delay = max(delay, hub.saturation_backoff_seconds())
            retry_in = min(random.uniform(delay * 0.8, delay * 1.2), config.reconnect_max_seconds)
            LOG.warning(
                "provider disconnected id=%s transport=yellowstone_grpc endpoint=%s reason=%s retry_in=%.1fs",
                provider.provider_id, config.endpoint, reason, retry_in,
            )
            hub.invalidate(provider.provider_id)
            await mark_provider_disconnected(pool, provider.provider_id, reason)
            await asyncio.sleep(retry_in)
            delay = min(delay * 2, config.reconnect_max_seconds)


async def consume_provider(
    pool: asyncpg.Pool, provider: Provider, registry: dict,
    http_session: aiohttp.ClientSession, decode_queue: asyncio.Queue,
    hub: FeedPersistenceHub | None = None,
) -> None:
    # Reception only: heartbeats coalesce in the hub (writer <=1/s,
    # last_heartbeat_at=received_at) and logs persist through its
    # bounded queue; saturation disconnects the feed (not healthy).
    hub = hub or FeedPersistenceHub(pool)
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    delay = 1
    while True:
        try:
            async with websockets.connect(
                provider.ws_url, open_timeout=10, close_timeout=5,
                ping_interval=20, ping_timeout=20, max_size=2**20, max_queue=2048,
                additional_headers=({"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None),
            ) as websocket:
                LOG.info("connected provider=%s host=%s", provider.provider_id, provider.label)
                await mark_provider_connected(pool, provider.provider_id)
                request_to_program = {}
                for request_id, program_id in enumerate(program_ids, start=1):
                    request_to_program[request_id] = program_id
                    await websocket.send(json.dumps({
                        "jsonrpc": "2.0", "id": request_id, "method": "logsSubscribe",
                        "params": [{"mentions": [program_id]}, {"commitment": COMMITMENT}],
                    }))
                slot_request_id = len(program_ids) + 1
                request_to_program[slot_request_id] = None
                await websocket.send(json.dumps({
                    "jsonrpc": "2.0", "id": slot_request_id, "method": "slotSubscribe", "params": [],
                }))
                pending = set(request_to_program)
                subscription_to_program = {}
                while pending:
                    message = json.loads(await asyncio.wait_for(websocket.recv(), timeout=15))
                    if "id" in message and message["id"] in pending:
                        request_id = message["id"]
                        if "error" in message:
                            raise RuntimeError("logsSubscribe rejected by provider")
                        subscription_to_program[int(message["result"])] = request_to_program[request_id]
                        pending.remove(request_id)
                if hub.reconnect_delay_reset_allowed():
                    delay = 1
                last_logs_at = time.monotonic()
                last_slot_at = last_logs_at
                unknown_subscription_logged = False
                while True:
                    # A quiet-but-open websocket can leave `connected=true` forever
                    # while slot heartbeats stop. Force reconnect when no slot/log
                    # notification arrives within the bounded heartbeat window.
                    raw_message = await asyncio.wait_for(
                        websocket.recv(), timeout=PROVIDER_IDLE_TIMEOUT_SECONDS,
                    )
                    received_at = datetime.now(timezone.utc)
                    message = json.loads(raw_message)
                    method = message.get("method")
                    params = message.get("params") or {}
                    subscription_id = params.get("subscription")
                    program_id = subscription_to_program.get(subscription_id)
                    result = params.get("result") or {}
                    if method == "logsNotification":
                        if program_id is not None:
                            last_logs_at = time.monotonic()
                        elif not unknown_subscription_logged:
                            # A logsNotification for an unknown subscription is
                            # discarded below; log it once per connection so a
                            # silently broken subscription is visible, not lost.
                            LOG.warning(
                                "provider_unknown_log_subscription provider_id=%s "
                                "subscription=%s", provider.provider_id, subscription_id,
                            )
                            unknown_subscription_logged = True
                    if method == "slotNotification":
                        slot = result.get("slot")
                        if isinstance(slot, int) and not isinstance(slot, bool):
                            last_slot_at = time.monotonic()
                    if provider_log_delivery_stale(last_logs_at, time.monotonic()):
                        LOG.warning(
                            "provider_log_delivery_stale provider_id=%s "
                            "seconds_since_last_log=%.0f reconnecting",
                            provider.provider_id,
                            time.monotonic() - last_logs_at,
                        )
                        raise RuntimeError("provider_log_delivery_stale")
                    if provider_slot_delivery_stale(last_slot_at, time.monotonic()):
                        LOG.warning(
                            "provider_slot_delivery_stale provider_id=%s "
                            "seconds_since_last_slot=%.0f reconnecting",
                            provider.provider_id,
                            time.monotonic() - last_slot_at,
                        )
                        raise RuntimeError("provider_slot_delivery_stale")
                    if method == "slotNotification":
                        slot = result.get("slot")
                        if isinstance(slot, int) and not isinstance(slot, bool):
                            hub.offer_heartbeat(
                                provider.provider_id, slot, received_at)
                        continue
                    if method != "logsNotification" or not program_id:
                        continue
                    context = result.get("context") or {}
                    value = result.get("value") or {}
                    signature = value.get("signature")
                    slot = context.get("slot")
                    if not isinstance(signature, str) or not isinstance(slot, int):
                        continue
                    # Do not use delayed log slots as provider
                    # heartbeats: a valid older transaction can
                    # arrive after a newer slotNotification.
                    # Classify at reception (cheap log-stack scan)
                    # so conclusively terminal items are sheddable
                    # under saturation; the durable INSERT still
                    # happens in the hub workers, never on reception.
                    # Batch 17: one log-stack scan feeds classify,
                    # sample and admission (was three scans).
                    scanned = _scan_watched_instructions(
                        message, program_id)
                    prefilter_status = _classify_from_scan(
                        message, program_id, registry, scanned)
                    if not hub.enqueue_log({
                            "kind": "websocket",
                            "provider": provider,
                            "provider_id": provider.provider_id,
                            "registry": registry,
                            "decode_queue": decode_queue,
                            "received_at": received_at,
                            "signature": signature, "slot": slot,
                            "program_id": program_id,
                            "message": message,
                            "dedup_key": (provider.provider_id,
                                          signature, program_id),
                            "prefilter_status": prefilter_status,
                            "admission_class":
                                _admission_class_from_scan(scanned),
                            # Batch 59: an inconclusive scan (None)
                            # is not a verdict; persistence retains
                            # the logs instead of stubbing them.
                            "scan_inconclusive": scanned is None,
                    }, sheddable=prefilter_status is not None,
                       sample_shed=(prefilter_status is None
                                    and _trade_sample_shed_from_scans(
                                        [scanned], signature))):
                        raise RuntimeError("feed_log_persist_saturated")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            delay = provider_reconnect_delay(exc, provider.provider_id, delay)
            if str(exc) == "feed_log_persist_saturated":
                delay = max(delay, hub.saturation_backoff_seconds())
            reason = provider_disconnect_reason(exc)
            if reason.endswith("_401") or reason.endswith("_403"):
                LOG.warning(
                    "provider_authorization_rejected id=%s host=%s reason=%s fail_closed=true quorum_eligible=false",
                    provider.provider_id, provider.label, reason,
                )
                delay = max(delay, RECONNECT_MAX_SECONDS)
            LOG.warning("provider disconnected id=%s host=%s reason=%s retry_in=%ss",
                        provider.provider_id, provider.label, reason, delay)
            hub.invalidate(provider.provider_id)
            await mark_provider_disconnected(pool, provider.provider_id, reason)
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX_SECONDS)



async def drain_decode_queue(queue: asyncio.Queue, timeout_seconds: float) -> bool:
    """Wait for already-persisted notifications to finish decoding before shutdown."""
    if timeout_seconds <= 0:
        return queue.empty()
    try:
        await asyncio.wait_for(queue.join(), timeout=timeout_seconds)
    except asyncio.TimeoutError:
        LOG.warning("decode queue drain timed out remaining=%s", queue.qsize())
        return False
    LOG.info("decode queue drained remaining=%s", queue.qsize())
    return True


async def decode_worker(
    pool: asyncpg.Pool, session: aiohttp.ClientSession,
    queue: asyncio.Queue, semaphore: asyncio.Semaphore, registry: dict,
    providers: dict[str, Provider],
) -> None:
    while True:
        notification = await queue.get()
        provider, raw_id, signature, slot, received_at = notification[:5]
        provider_id = str(provider.provider_id)
        _DECODE_QUEUE_DEQUEUE_COUNTS[provider_id] = (
            _DECODE_QUEUE_DEQUEUE_COUNTS.get(provider_id, 0) + 1
        )
        received_dt = _notification_received_at(notification)
        if received_dt is not None:
            age_seconds = max(
                0.0, (datetime.now(timezone.utc) - received_dt).total_seconds()
            )
            _DECODE_QUEUE_AGE_SECONDS_TOTAL[provider_id] = (
                _DECODE_QUEUE_AGE_SECONDS_TOTAL.get(provider_id, 0.0) + age_seconds
            )
            _DECODE_QUEUE_AGE_SECONDS_MAX[provider_id] = max(
                _DECODE_QUEUE_AGE_SECONDS_MAX.get(provider_id, 0.0), age_seconds
            )
            if age_seconds > DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS:
                _DECODE_QUEUE_STALE_AT_DEQUEUE_COUNTS[provider_id] = (
                    _DECODE_QUEUE_STALE_AT_DEQUEUE_COUNTS.get(provider_id, 0) + 1
                )
        received_monotonic = notification[5] if len(notification) > 5 else None
        received_monotonic_ns = notification[6] if len(notification) > 6 else None
        enqueued_monotonic = notification[7] if len(notification) > 7 else None
        dispatch_trace = notification[8] if len(notification) > 8 else None
        if (isinstance(received_monotonic, bool)
                or not isinstance(received_monotonic, (int, float))):
            received_monotonic = None
        if (isinstance(received_monotonic_ns, bool)
                or not isinstance(received_monotonic_ns, int)
                or received_monotonic_ns < 0):
            received_monotonic_ns = None
        queue_wait_us = None
        if (received_monotonic is not None
                and isinstance(enqueued_monotonic, (int, float))
                and not isinstance(enqueued_monotonic, bool)):
            queue_wait_us = max(
                0, int((time.monotonic() - enqueued_monotonic) * 1_000_000))
            YELLOWSTONE_STREAM_METRICS.record_pipeline(
                queue_wait_ms=queue_wait_us / 1000.0,
            )
        _DECODE_QUEUE_ACTIVE_IDS.add(int(raw_id))
        _DECODE_QUEUE_ACTIVE_SIGNATURES.add(str(signature))
        try:
            semaphore_wait_started = time.monotonic()
            async with semaphore:
                semaphore_wait_us = None
                if received_monotonic is not None:
                    semaphore_wait_us = max(
                        0, int((time.monotonic() - semaphore_wait_started) * 1_000_000))
                    YELLOWSTONE_STREAM_METRICS.record_pipeline(
                        decode_semaphore_wait_ms=semaphore_wait_us / 1000.0,
                    )
                dispatch_us = (
                    dispatch_trace.get("duration_us")
                    if isinstance(dispatch_trace, dict) else None)
                await decode_and_persist(
                    pool, session, provider, raw_id, signature,
                    slot, received_at, registry, providers, received_monotonic,
                    queue_dispatch_us=dispatch_us,
                    queue_wait_us=queue_wait_us,
                    decode_semaphore_wait_us=semaphore_wait_us,
                    received_monotonic_ns=received_monotonic_ns,
                    host_boot_id=HOST_BOOT_ID,
                    time_namespace_id=HOST_TIME_NAMESPACE_ID,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("decode worker failure signature=%s", signature[:10])
        finally:
            _DECODE_QUEUE_ACTIVE_IDS.discard(int(raw_id))
            _DECODE_QUEUE_ACTIVE_SIGNATURES.discard(str(signature))
            queue.task_done()


_DEFERRED_TOKEN_RISK_QUEUE: asyncio.Queue[str] = asyncio.Queue(
    maxsize=DEFERRED_TOKEN_RISK_QUEUE_SIZE
)
_DEFERRED_TOKEN_RISK_PENDING: set[str] = set()


def enqueue_deferred_token_risk(mint: str) -> bool:
    """Queue a freshly created mint for deferred authority/holder enrichment.

    Non-blocking: called from the decode hot path, it never awaits RPC or the
    queue. Returns False when the mint is already queued or the queue is full;
    in both cases the token-risk observer loop still covers the mint (it
    selects any mint with a decoded event in the last 2 hours that lacks
    dual-provider authority/holders or whose coverage is stale).
    """
    if mint in _DEFERRED_TOKEN_RISK_PENDING:
        return False
    try:
        _DEFERRED_TOKEN_RISK_QUEUE.put_nowait(mint)
    except asyncio.QueueFull:
        LOG.warning(
            "deferred token risk queue full mint=%s; observer backstop covers it",
            mint[:10],
        )
        return False
    _DEFERRED_TOKEN_RISK_PENDING.add(mint)
    return True


async def refresh_deferred_token_risk(
    pool, session, providers: list[Provider], mint: str,
) -> dict:
    """Enrich one deferred mint with a bounded retry budget.

    A partial result (authority unavailable, holders blocked) is not retried
    here: the token-risk observer loop re-selects the mint while its coverage
    is missing or stale. Only a raised exception consumes a retry; after the
    last attempt the mint is left to the observer loop.

    Holder sampling is deliberately not spent here. The
    getTokenLargestAccounts budget is the scarcest evidence budget
    (403/429 on both free providers, 2026-12-17): a freshly created
    non-hot mint must not consume the one probe a provider allows and
    re-arm its method cooldown ahead of the hot set. The observer loop
    (hot tier first) is the only holder spender; this path refreshes
    mint authority only.
    """
    last_result: dict = {
        "mint": mint,
        "authority_status": "deferred_exhausted",
        "holder_status": "not_attempted",
    }
    for attempt in range(1, DEFERRED_TOKEN_RISK_MAX_ATTEMPTS + 1):
        try:
            return await observe_token_risk_for_mint(
                pool, session, providers, mint, include_holders=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "deferred token risk attempt failed mint=%s attempt=%s/%s error_type=%s",
                mint[:10], attempt, DEFERRED_TOKEN_RISK_MAX_ATTEMPTS, type(exc).__name__,
            )
            last_result = {
                "mint": mint,
                "authority_status": "deferred_exhausted",
                "holder_status": "not_attempted",
            }
            if attempt < DEFERRED_TOKEN_RISK_MAX_ATTEMPTS:
                await asyncio.sleep(DEFERRED_TOKEN_RISK_RETRY_DELAY_SECONDS)
    return last_result


async def deferred_token_risk_loop(pool, session, providers: list[Provider]) -> None:
    """Drain the deferred mint/holder enrichment queue with its own budget.

    Runs under the background-task supervisor like the other collector loops.
    It processes one mint at a time and never shares a decode worker, so
    enrichment can lag under RPC pressure without slowing decode. Mints
    dropped from a full queue or exhausted here are still covered by the
    token-risk observer loop.
    """
    while True:
        mint = await _DEFERRED_TOKEN_RISK_QUEUE.get()
        try:
            result = await refresh_deferred_token_risk(pool, session, providers, mint)
            LOG.info(
                "deferred token risk mint=%s authority=%s holders=%s",
                mint[:10], result.get("authority_status"), result.get("holder_status"),
            )
        except asyncio.CancelledError:
            _DEFERRED_TOKEN_RISK_PENDING.discard(mint)
            raise
        except Exception as exc:
            LOG.warning(
                "deferred token risk failed mint=%s error_type=%s",
                mint[:10], type(exc).__name__,
            )
        finally:
            _DEFERRED_TOKEN_RISK_PENDING.discard(mint)
            _DEFERRED_TOKEN_RISK_QUEUE.task_done()


async def _known_mint_supply(pool, mint: str, provider_ids: list[str]):
    """(owner_program, supply_raw) both providers agree on, or None.

    Holder percentages need a trustworthy supply denominator, not the
    full authority quorum: a slot-spread or authority-field
    disagreement must not block holder sampling when both configured
    providers' latest observations agree on owner program and supply
    (2026-12-17: holders blocked_by_authority_quorum while supply was
    known). Batch 21: latest row per provider (DISTINCT ON); an
    arbitrary older row could agree on a stale supply denominator
    or disagree and block sampling needlessly. Single-provider or
    disagreeing supply stays blocked, fail-closed. Observations
    older than an hour are not "known".
    """
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        return None
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT DISTINCT ON (provider_id)
                      provider_id,owner_program,supply_raw::text AS supply_raw
               FROM collector_mint_authority_observations
               WHERE mint=$1 AND provider_id=ANY($2::text[])
                 AND observed_at >= now()-interval '1 hour'
               ORDER BY provider_id,observed_at DESC""",
            mint, provider_ids,
        )
    by_provider = {row["provider_id"]: row for row in rows}
    if set(by_provider) != set(provider_ids):
        return None
    first, second = (by_provider[pid] for pid in provider_ids)
    if (first["owner_program"] != second["owner_program"]
            or str(first["supply_raw"]) != str(second["supply_raw"])
            or not first["owner_program"] or not str(first["supply_raw"]).isdigit()
            or int(first["supply_raw"]) <= 0):
        return None
    return first["owner_program"], str(first["supply_raw"])


async def _holder_spend_allowed(pool, mint: str, *,
                                near_gate: bool = False) -> bool:
    """Holder/census spend gate: hot set, or batch-39 near-gate pre-arm.

    Near-gate eligibility is re-proven at spend time against the
    shared near_gate_sql on the live queue row, so a mint whose
    demand went stale between selection and spend does not consume
    external holder budget. Fail-closed: no queue row, no spend.
    """
    async with pool.acquire() as conn:
        if near_gate:
            allowed = await conn.fetchval(
                f"""SELECT c.candidate_state='awaiting_engine_input'
                          OR ({near_gate_sql('c')})
                     FROM paper_candidate_queue c WHERE c.mint=$1""",
                mint,
            )
            return allowed is True
        state = await conn.fetchval(
            "SELECT candidate_state FROM paper_candidate_queue "
            "WHERE mint=$1", mint,
        )
    return state == "awaiting_engine_input"


async def observe_token_risk_for_mint(
    pool, session, providers: list[Provider], mint: str, *,
    include_holders: bool = True, hot: bool = False,
    near_gate: bool = False,
) -> dict:
    """Refresh dual-RPC mint controls and the explicitly partial top-20 holder sample.

    Hot mints read authority in the bounded evidence class so both
    providers sample inside the 32-slot quorum window; background
    mints keep the background class and its budget. Batch 39:
    near-gate mints (shared near_gate_sql) share the evidence class
    and may pre-arm holder/census evidence before promotion.
    """
    # Overlap authority with holders when the supply denominator is
    # already dual-known (2026-12-19): the two reads use disjoint
    # provider pools (A/B authority vs Alchemy/OrbitFlare holders),
    # so serializing them only aged both evidences. Alchemy pacing
    # is untouched inside the holder producer. Without known supply
    # the serial order is kept.
    holders_task = None
    if include_holders and (hot or near_gate):
        known = await _known_mint_supply(
            pool, mint,
            [getattr(provider, "provider_id", None)
             for provider in providers])
        if known is not None:
            if await _holder_spend_allowed(pool, mint, near_gate=near_gate):
                holders_task = asyncio.create_task(
                    observe_holder_sample_external(
                        pool, session, mint, known[0], known[1]))
    try:
        authority = await observe_mint_with_quorum(
            pool, session, providers, mint,
            priority="evidence" if (hot or near_gate) else "background")
    except BaseException:
        if holders_task is not None:
            holders_task.cancel()
        raise
    if not include_holders:
        return {"mint": mint, "authority_status": authority.get("status", "partial"),
                "holder_status": "reserved_for_token_risk_observer",
                "holder_failure_reasons": [],
                "authority_failure_reasons": authority.get("failure_reasons", [])}
    if holders_task is not None:
        # Supply and hot state were proven before the overlap; the
        # holder read is already spent, so always collect it.
        holders = await holders_task
        return {"mint": mint, "authority_status": authority.get("status"),
                "holder_status": holders.get("status", "partial"),
                "holder_failure_reasons": holders.get("failure_reasons", [])}
    # Supply denominator: full quorum, or dual agreement on
    # owner+supply from this observation / the store. Anything else
    # blocks holders (percentages would be invented).
    owner_program = authority.get("owner_program")
    supply_raw = authority.get("supply_raw")
    if not owner_program or not supply_raw:
        known = await _known_mint_supply(
            pool, mint,
            [getattr(provider, "provider_id", None) for provider in providers],
        )
        if known is not None:
            owner_program, supply_raw = known
    if not owner_program or not supply_raw:
        return {"mint": mint, "authority_status": authority.get("status", "partial"),
                "holder_status": "blocked_by_authority_quorum",
                "authority_failure_reasons": authority.get("failure_reasons", [])}
    # Holder samples spend the external Alchemy+Helius free-tier budgets
    # (operator decision 2026-12-17) and are reserved for the hot set:
    # only awaiting_engine_input mints may consume them, at the token-risk
    # cadence (<=90 s period, 2-mint batch). A non-hot mint keeps the
    # named reservation instead of burning quota it cannot use yet.
    # Batch 39: near-gate pre-arm mints (near_gate=True from the
    # token-risk loop's tier 1) may also consume them, re-proven
    # against near_gate_sql at spend time; every other non-hot mint
    # keeps the reservation.
    if not await _holder_spend_allowed(pool, mint, near_gate=near_gate):
        return {"mint": mint, "authority_status": authority.get("status"),
                "holder_status": "reserved_for_hot_set",
                "holder_failure_reasons": []}
    holders = await observe_holder_sample_external(
        pool, session, mint, owner_program, supply_raw,
    )
    return {"mint": mint, "authority_status": authority.get("status"),
            "holder_status": holders.get("status", "partial"),
            "holder_failure_reasons": holders.get("failure_reasons", [])}


# $3 is the configured A/B provider pair (authority), $4 the external
# holder provider ids (Alchemy C + Helius D). Legacy rows from retired providers
# (helius/chainstack in production) must not count toward the quorum or
# mask a missing configured provider, and freshness is judged on the
# OLDEST configured-provider row (MIN), not the newest: the adapter
# requires both rows <=120 s old, so MAX hid a stale second provider
# behind a fresh first one and the mint stopped being due.
TOKEN_RISK_CANDIDATE_SQL = f"""WITH authority AS (
    -- Latest observation per provider, then the older of those:
    -- MIN over all history is ancient forever, so every mint stayed
    -- due and ordering starved the hot set (2026-12-18).
    SELECT mint,COUNT(*) AS provider_count,
           MIN(latest_at) AS authority_oldest_at
    FROM (SELECT mint,provider_id,MAX(observed_at) AS latest_at
          FROM collector_mint_authority_observations
          WHERE provider_id = ANY($3::text[])
          GROUP BY mint,provider_id) latest
    GROUP BY mint
), holders AS (
    SELECT mint,COUNT(*) AS provider_count,
           MIN(latest_at) AS oldest_at
    FROM (SELECT mint,provider_id,MAX(observed_at) AS latest_at
          FROM collector_holder_sample_observations
          WHERE provider_id = ANY($4::text[])
          GROUP BY mint,provider_id) latest
    GROUP BY mint
), recent_sources AS (
    SELECT mint,3 AS priority,MAX(COALESCE(observed_at,received_at)) AS last_seen,0 AS score,
           1 AS maturity_tier
    FROM collector_decoded_events
    WHERE received_at >= now()-interval '2 hours'
      AND mint <> ALL($2::text[])
    GROUP BY mint
    UNION ALL
    SELECT q.mint,
           -- Hot tier first: the adapter needs authority/holder evidence
           -- <=120 s old and this loop refreshes at 90 s, but ordering was
           -- random (md5) across every queue candidate, so ready
           -- candidates almost never won the single batch slot.
           -- Batch 27 near-gate pre-warm: a mature awaiting mint
           -- with fresh unique>=20 is one organic spike from hot;
           -- its authority evidence must already be fresh when it
           -- is promoted, or the 30 s organic window decays while
           -- token-risk catches up. Sub-tier behind real hot,
           -- ahead of other awaiting mints, inside the same batch
           -- and caps.
           -- Batch 39: tier 1 is the shared near_gate_sql (the
           -- quote pollers' definition, incl. the snapshot
           -- buys>=120 arm the queue-only copy lacked), and
           -- holder/census spend extends to tier 1: the traces of
           -- 2026-12-26 showed promoted mints whose holder sample
           -- and census only started at promotion, so token-control
           -- stayed incomplete for the whole coincidence window.
           -- The near-gate population is measured at 0-2 mints, the
           -- due-age/batch/caps are unchanged, and holder spend for
           -- tier 1 is re-proven against near_gate_sql at spend
           -- time inside observe_token_risk_for_mint.
           CASE WHEN q.candidate_state='awaiting_engine_input' THEN 0
                WHEN {near_gate_sql('q')}
                THEN 1 ELSE 2 END AS priority,
           q.last_seen_at AS last_seen, q.preselection_score AS score,
           -- Maturity-reachable before young within each priority
           -- (2026-12-18): authority/holder refresh spent on a young
           -- mint cannot validate inside the hot lease.
           CASE WHEN {maturity_reachable_sql('q', 'l')}
                THEN 0 ELSE 1 END AS maturity_tier
    FROM paper_candidate_queue q
    LEFT JOIN token_launches l ON l.mint=q.mint
    WHERE (q.last_seen_at >= now()-interval '2 hours'
           OR q.candidate_state='awaiting_engine_input')
      AND q.candidate_state IN ('awaiting_evidence','awaiting_engine_input')
      AND q.mint <> ALL($2::text[])
), recent AS (
    SELECT mint,MIN(priority) AS priority,MAX(last_seen) AS last_seen,MAX(score) AS score,
           MIN(maturity_tier) AS maturity_tier
    FROM recent_sources
    GROUP BY mint
), census AS (
    -- Hot mints only (the jsonb top-20 sum runs on the hot set,
    -- not every sampled mint): census state per configured holder
    -- provider row. Absent census = NULL census fields on the
    -- sample rows; failed/mismatched = anything the API
    -- revalidation would reject (status, supply, digest, witness
    -- identity). top20<=75 must hold on BOTH witnesses (BOOL_AND)
    -- so a straddling sample disagreement cannot make the mint
    -- due every cycle; the producer re-checks the fresh sample
    -- before enqueueing either way.
    SELECT hs.mint,COUNT(*) AS provider_count,
           MIN(hs.census_observed_at) AS census_oldest_at,
           MAX(hs.census_observed_at) AS census_newest_at,
           COUNT(*) FILTER (WHERE hs.census_status IS DISTINCT FROM 'available'
                              OR hs.census_observed_at IS NULL
                              OR hs.census_supply_raw IS DISTINCT FROM hs.supply_raw
                              OR hs.census_related_digest IS NULL
                              OR hs.census_provider_id IS NULL)
               AS census_invalid_count,
           COUNT(DISTINCT hs.census_provider_id) AS census_witness_count,
           COUNT(*) FILTER (
               WHERE hs.census_status='failed'
                 AND hs.census_reason='census_account_cap_exceeded'
                 AND hs.census_observed_at
                     > now()-interval '120 seconds')
               AS census_deterministic_fresh_count,
           BOOL_AND(hs.supply_raw > 0
                    AND jsonb_typeof(hs.accounts)='array'
                    AND top20.top20_raw * 4 <= hs.supply_raw * 3)
               AS census_top20_le_75
    FROM collector_holder_sample_observations hs
    JOIN recent r ON r.mint=hs.mint AND r.priority<=1
    CROSS JOIN LATERAL (
        SELECT COALESCE(SUM((acct->>'amount_raw')::numeric),0) AS top20_raw
        FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof(hs.accounts)='array'
                 THEN hs.accounts ELSE '[]'::jsonb END) acct
        WHERE acct->>'amount_raw' ~ '^[0-9]+$'
    ) top20
    WHERE hs.provider_id = ANY($4::text[])
    GROUP BY hs.mint
)
SELECT r.mint, r.priority
FROM recent r
LEFT JOIN authority a ON a.mint=r.mint
LEFT JOIN holders h ON h.mint=r.mint
LEFT JOIN census c ON c.mint=r.mint
WHERE (
    COALESCE(a.provider_count,0)<2
    OR a.authority_oldest_at < now()-interval '{TOKEN_RISK_DUE_AGE_SECONDS} seconds'
    -- Holder evidence is spent on the hot set (priority 0) and,
    -- since batch 39, on near-gate tier 1 (pre-arm); any other
    -- awaiting mint must not stay due forever on holders it may
    -- not buy.
    OR (r.priority<=1 AND (
        COALESCE(h.provider_count,0)<2
        OR h.oldest_at < now()-interval '{TOKEN_RISK_DUE_AGE_SECONDS} seconds'
    ))
    -- Census due (batch 5): hot, dual sample present, top20<=75 on
    -- both witnesses, and census absent/failed/invalid or oldest
    -- witness >=60 s (or future-dated). The fresh holder sample
    -- this re-selection buys is the vehicle that enqueues the
    -- census; without it a failed census waited out the holder
    -- due age while the related bound stayed arithmetic.
    OR (r.priority<=1
        AND COALESCE(c.provider_count,0)>=2
        AND c.census_top20_le_75
        AND (c.census_invalid_count>0
             OR c.census_witness_count<2
             OR c.census_oldest_at <= now()-interval '{TOKEN_RISK_CENSUS_DUE_AGE_SECONDS} seconds'
             OR c.census_newest_at > now())
        -- Batch 20: a deterministic census failure (account cap)
        -- re-bought the holder pair every cycle to re-enqueue a
        -- census that cannot succeed; suppress census-due while
        -- that verdict is fresh. Holder/authority due above still
        -- refreshes on its own cadence.
        AND COALESCE(c.census_deterministic_fresh_count,0)=0)
)
-- Oldest-due-first within each state priority, judged on whichever of
-- authority/holders is staler: ordering by authority alone starved a
-- mint whose authority kept refreshing while its holder sample failed
-- (provider method cooldown), so top10 stayed missing while the mint
-- sorted behind fresher-holder candidates. Score-first ordering also
-- kept re-refreshing the top-scored mint while the rest of the hot set
-- aged past the 120 s adapter bound. Missing evidence is most overdue.
ORDER BY r.priority ASC,
         r.maturity_tier ASC,
         LEAST(COALESCE(a.authority_oldest_at,'-infinity'::timestamptz),
               COALESCE(h.oldest_at,'-infinity'::timestamptz),
               -- Census age only orders mints that need a census;
               -- a top20>75 mint must not sort as most-overdue on
               -- a census it will never buy.
               CASE WHEN c.census_top20_le_75
                    THEN COALESCE(c.census_oldest_at,'-infinity'::timestamptz)
                    ELSE 'infinity'::timestamptz END) ASC,
         r.score DESC,r.last_seen DESC
LIMIT $1"""


def token_risk_sleep_seconds(cycle_elapsed_seconds: float) -> float:
    """Sleep that bounds the observer period, not just the idle gap.

    Sleeping the full refresh interval after a long cycle made the
    period ~105 s in production; combined with the due threshold the
    hot set was re-selected only every other cycle and aged past the
    120 s freshness bound. The configured interval still caps idle
    sleep when cycles are fast (e.g. holder method in cooldown, so no
    RPC is spent), so this never polls or spends faster than configured
    in that case.
    """
    remaining = TOKEN_RISK_MAX_CYCLE_PERIOD_SECONDS - max(0.0, cycle_elapsed_seconds)
    return min(float(TOKEN_RISK_REFRESH_SECONDS), max(5.0, remaining))


async def token_risk_observer_loop(pool, session, providers: list[Provider]) -> None:
    """Prioritize active strategy candidates, then backfill other recently traded mints."""
    semaphore = asyncio.Semaphore(2)
    while True:
        cycle_started_at = time.monotonic()
        try:
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    TOKEN_RISK_CANDIDATE_SQL,
                    TOKEN_RISK_BATCH_SIZE, list(QUOTE_MINTS),
                    [provider.provider_id for provider in providers],
                    list(configured_holder_provider_ids()),
                )
            async def refresh(mint: str, hot: bool,
                              delay_seconds: float = 0.0,
                              near_gate: bool = False) -> None:
                # Batch 20 stagger: both hot mints launched token
                # risk at t0, but the second mint's holder scan
                # waits the 20 s largest-accounts interval and its
                # census queues behind the first, so its authority/
                # holder/census ages were born desynchronized and
                # the <=120 s coincidence window narrowed. Starting
                # the second hot mint at +20 s aligns its evidence
                # ages; same calls, same cycle.
                if delay_seconds > 0:
                    await asyncio.sleep(delay_seconds)
                async with semaphore:
                    try:
                        result = await asyncio.wait_for(
                            observe_token_risk_for_mint(
                                pool, session, providers, mint, hot=hot,
                                near_gate=near_gate),
                            timeout=TOKEN_RISK_MINT_TIMEOUT_SECONDS)
                        LOG.info("token risk refresh mint=%s authority=%s holders=%s authority_failures=%s holder_failures=%s",
                                 mint[:10], result["authority_status"], result["holder_status"],
                                 result.get("authority_failure_reasons", []),
                                 result.get("holder_failure_reasons", []))
                    except asyncio.TimeoutError:
                        LOG.warning(
                            "token risk refresh timeout mint=%s hot=%s "
                            "timeout_seconds=%.0f",
                            mint[:10], hot,
                            TOKEN_RISK_MINT_TIMEOUT_SECONDS)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        LOG.warning("token risk refresh incomplete mint=%s error_type=%s",
                                    mint[:10], type(exc).__name__)
            hot_seen = 0
            refresh_jobs = []
            for row in rows:
                hot = int(row["priority"]) == 0
                near_gate = int(row["priority"]) == 1
                delay = 20.0 if hot and hot_seen >= 1 else 0.0
                hot_seen += 1 if hot else 0
                refresh_jobs.append(
                    refresh(row["mint"], hot, delay, near_gate=near_gate))
            await asyncio.gather(*refresh_jobs)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("token risk observer cycle failed error_type=%s", type(exc).__name__)
        await asyncio.sleep(token_risk_sleep_seconds(time.monotonic() - cycle_started_at))


async def supervise_background_tasks(
    tasks: list[asyncio.Task],
    entries: list[tuple[str, Callable[[], Coroutine[Any, Any, None]]]],
    *,
    restart_delay_seconds: float = BACKGROUND_TASK_RESTART_DELAY_SECONDS,
) -> None:
    """Supervise collector background tasks, restarting any that fail.

    A bare ``asyncio.gather(*tasks)`` dies on the first task exception, and
    a plain ``return_exceptions=True`` would never return at all while the
    surviving infinite loops keep running, so a failure would be neither
    logged in place nor recovered. Instead, wait for the first task to
    finish: a cancelled task cancels the rest and propagates cancellation
    (shutdown keeps working), a failed task is logged with its type and
    recreated from its factory after a short backoff, and a task that
    returns normally (impossible for these loops) is logged and recreated.
    Restarted tasks are appended to ``tasks`` so main()'s shutdown path can
    still cancel every live task.
    """
    factories = dict(entries)
    live: dict[asyncio.Task, str] = {}
    for task, (name, _factory) in zip(tasks, entries):
        live[task] = name
    try:
        while live:
            done, _ = await asyncio.wait(live, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                name = live.pop(task)
                if task.cancelled():
                    for other in live:
                        other.cancel()
                    await asyncio.gather(*live, return_exceptions=True)
                    raise asyncio.CancelledError()
                error = task.exception()
                if error is None:
                    LOG.warning(
                        "collector background task returned unexpectedly task=%s; restarting",
                        name,
                    )
                    await asyncio.sleep(restart_delay_seconds)
                elif isinstance(error, asyncio.CancelledError):
                    for other in live:
                        other.cancel()
                    await asyncio.gather(*live, return_exceptions=True)
                    raise error
                else:
                    LOG.error(
                        "collector background task failed task=%s error_type=%s",
                        name, type(error).__name__, exc_info=error,
                    )
                    await asyncio.sleep(restart_delay_seconds)
                restarted = asyncio.create_task(factories[name](), name=name)
                tasks.append(restarted)
                live[restarted] = name
    except asyncio.CancelledError:
        for task in live:
            task.cancel()
        await asyncio.gather(*live, return_exceptions=True)
        raise


class _SigtermShutdown:
    """Cancel the worker task once when SIGTERM arrives (``docker stop``).

    Python's default SIGTERM action terminates the process immediately, so
    without this the ``finally`` drain in :func:`main` never runs and queued
    notifications are left for the next start. The handler cancels the task
    running ``main()`` exactly once; a second SIGTERM is ignored so a drain
    already in progress is not interrupted — Docker sends SIGKILL after
    ``stop_grace_period`` if the drain hangs.
    """

    def __init__(self, task: asyncio.Task) -> None:
        self._task = task
        self.requested = False

    def __call__(self, signum: int) -> None:
        if self.requested:
            return
        self.requested = True
        LOG.info("collector shutdown signal received signal=%s", signum)
        self._task.cancel()


def install_sigterm_handler() -> _SigtermShutdown | None:
    """Install the SIGTERM shutdown handler on the running loop.

    Returns the handler, or ``None`` when the loop cannot install signal
    handlers (non-main thread or non-Unix platform); in that case
    ``docker stop`` still terminates without draining.
    """
    try:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
    except RuntimeError:
        return None
    if task is None:
        return None
    handler = _SigtermShutdown(task)
    try:
        loop.add_signal_handler(signal.SIGTERM, handler, signal.SIGTERM)
    except (NotImplementedError, RuntimeError, ValueError):
        return None
    return handler


# Launch repair: completeness='complete' can only be born when the
# mint's create transaction is decoded with blockTime, but creates
# compete unprioritised against ~25x more intake than the paired
# free-tier decode ceiling (~32-40 signatures/min) and the pending
# retry window closes after 15 minutes. Candidates are selected at
# >=35 one-minute candles, i.e. >=35 minutes old, so in production
# every awaiting candidate's launch was partial and the hot set was
# empty by construction (2026-12-17: 64/64 partial). No producer
# could promote a partial afterwards. This loop is that producer:
# for the best awaiting candidates with a partial/missing launch it
# resolves the mint's oldest signature and decodes that one
# transaction through the existing dual-provider path, which writes
# the launch record with the same evidence bar as live decode.
#
# Deep pagination (2026-12-17, production page-bound): candidate
# mints routinely have >5,000 transactions, so the original bounded
# 5-page walk from the newest signature never reached the create
# (launch_repair_page_bound pages=5 on every attempt, eligible=0).
# Two changes reach the origin inside the background budget
# (~8 grants/min/provider, shared with token-risk, slot coverage
# and route quotes):
#   1. Anchor: start paging backwards from the earliest decoded
#      event signature already in our DB for the mint instead of
#      from the newest transaction. The anchor itself is the oldest
#      known successful signature; only history older than it is
#      walked. For a mint observed since early life this is a
#      handful of pages; it never adds pages.
#   2. Persisted cursor: launch_repair_progress stores the paging
#      cursor and oldest-seen signature per mint, so each poll
#      resumes where the last stopped. Budget per poll is
#      LAUNCH_REPAIR_BATCH mints x LAUNCH_REPAIR_PAGES_PER_ATTEMPT
#      pages = 2 x 2 = 4 background grants/min worst case, half
#      the background budget, and only while top candidates are
#      still partial. A 20,000-signature history with no anchor
#      completes in ~10 polls (~10 min) for two mints in parallel;
#      with an early anchor it typically completes in one poll.
# Fail-closed: a mint whose origin is not reached stays partial and
# keeps paging next poll; a mint whose oldest transaction is not a
# Pump create is marked exhausted and not retried until cooldown.
LAUNCH_REPAIR_POLL_SECONDS = max(
    30, int(os.getenv("COLLECTOR_LAUNCH_REPAIR_POLL_SECONDS", "60")))
LAUNCH_REPAIR_BATCH = max(
    1, min(4, int(os.getenv("COLLECTOR_LAUNCH_REPAIR_BATCH", "2"))))
LAUNCH_REPAIR_PAGES_PER_ATTEMPT = max(
    1, min(5, int(os.getenv(
        "COLLECTOR_LAUNCH_REPAIR_PAGES_PER_ATTEMPT", "2"))))
LAUNCH_REPAIR_COOLDOWN_SECONDS = max(
    60, int(os.getenv("COLLECTOR_LAUNCH_REPAIR_COOLDOWN_SECONDS", "600")))
# Cycle-timeout repair (2026-12-17 production): the shared session HTTP
# timeout is 8 s, sized for getTransaction decode. A 1,000-signature
# getSignaturesForAddress page on the free provider B routinely exceeds
# it, so cycles died with TimeoutError (~60 s poll + ~10 s work), the
# completed first page was never persisted (progress was only written
# after the whole attempt returned), and the same page was retried
# forever: 1 grant/min, cursor frozen, eligible_complete=0. Pacing is
# grant-based, so a longer per-page HTTP budget does not raise the
# request rate; it only lets an already-granted background slot finish.
# The slot wait itself also gets an explicit budget so a deep
# background queue defers to the next poll with progress intact
# instead of holding the cycle open indefinitely.
LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS = max(
    8.0, min(60.0, float(os.getenv(
        "COLLECTOR_LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS", "30"))))
LAUNCH_REPAIR_SLOT_WAIT_SECONDS = max(
    5.0, min(120.0, float(os.getenv(
        "COLLECTOR_LAUNCH_REPAIR_SLOT_WAIT_SECONDS", "45"))))
# Transient origin-decode failures (pending / transaction_unavailable /
# raised) retry after this shorter cooldown instead of being marked
# exhausted: only a terminal decode that produced no complete launch
# proves the oldest transaction is not a usable Pump create.
LAUNCH_REPAIR_TRANSIENT_COOLDOWN_SECONDS = max(
    30, int(os.getenv(
        "COLLECTOR_LAUNCH_REPAIR_TRANSIENT_COOLDOWN_SECONDS", "120")))
# Combined offered-rate clamp (batch 10): per-variable clamps alone
# allowed batch 4 x pages 5 / poll 30 s = 40 signature pages/min
# offered against a 4/min background budget. The product is clamped
# to the same 4 pages/min whatever the env says; pacing still binds.
LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE = 4
while (LAUNCH_REPAIR_BATCH * LAUNCH_REPAIR_PAGES_PER_ATTEMPT * 60
       > LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE * LAUNCH_REPAIR_POLL_SECONDS):
    if LAUNCH_REPAIR_PAGES_PER_ATTEMPT > 1:
        LAUNCH_REPAIR_PAGES_PER_ATTEMPT -= 1
    elif LAUNCH_REPAIR_BATCH > 1:
        LAUNCH_REPAIR_BATCH -= 1
    else:
        break
# Persisted geometric backoff (batch 10, migration 151): transient
# failures double from the transient cooldown to a 1 h cap and turn
# terminal 'failed' after a bounded number of consecutive failures,
# so a poison mint's total spend is a finite geometric series, not
# one grant per poll forever. Deterministic failures fail faster.
LAUNCH_REPAIR_MAX_CONSECUTIVE_FAILURES = 8
LAUNCH_REPAIR_DETERMINISTIC_MAX_FAILURES = 3
LAUNCH_REPAIR_BACKOFF_CAP_SECONDS = 3600
LAUNCH_REPAIR_DETERMINISTIC_REASONS = frozenset({
    "invalid_page", "invalid_page_item", "invalid_cursor",
    "no_successful_signature",
})


def launch_repair_backoff_seconds(consecutive_failures: int) -> int:
    """Geometric persisted backoff for the nth consecutive failure."""
    failures = max(1, int(consecutive_failures))
    return min(
        LAUNCH_REPAIR_BACKOFF_CAP_SECONDS,
        LAUNCH_REPAIR_TRANSIENT_COOLDOWN_SECONDS * (2 ** (failures - 1)))


def launch_repair_is_deterministic(reason: str) -> bool:
    if reason in LAUNCH_REPAIR_DETERMINISTIC_REASONS:
        return True
    if reason.startswith("http_"):
        try:
            status = int(reason.split("_", 1)[1])
        except ValueError:
            return False
        return 400 <= status < 500 and status != 429
    return False


# LR-B anticipatory pre-repair (pre-registered 2027-01-02, daily-work
# measurement spot-launch-repair-medicion-2027-01-02): the main path's
# budget is devoured by a dozen "monster" mints paging 122k-993k
# signatures that never complete (finalisations fell 319/371 on
# 26/27 Dec to 42/1/0), while the cheap class -- young mints whose
# create is already decoded, so the batch-9 shortcut completes the
# launch with ZERO signature pages -- sits at ~1,189 mints and is
# only reached after every mature candidate. LR-B pre-repairs that
# class ahead of time so that if a young mint later matures or heats
# up, its launch is already complete instead of joining the monster
# queue at the worst moment. Hard bounds from the pre-registration:
# at most ONE attempt per hour; only in a poll where a slot is left
# without a consumed grant (defer by slot_wait_timeout /
# rpc_global_pacing_unavailable), or the batch came back short, or
# no mature candidate was due in the poll; zero extra pages (the
# candidate SQL only admits the shortcut shape); and the main
# path's total budget does not grow -- the origin decode consumes
# its usual grant, like any repair attempt, and the hourly cap
# bounds LR-B to ~0.8 % of daily attempts. LR-B never touches the
# router: a young mint with a complete launch still ranks below
# mature ones there (the 2026-12-18 lesson: the harm was promotion
# to hot, not the repair itself). Attribution is kept separate from
# the main path by construction: every LR-B attempt is logged in
# launch_repair_lr_b_attempts (migration 177) BEFORE it runs, and an
# LR-B completion writes last_reason='complete_launch_lr_b', never
# 'complete_launch', so the simultaneity-claim remeasurement keeps
# counting main-path finalisations exactly as before.
LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS = 3600
LAUNCH_REPAIR_LR_B_NO_GRANT_REASONS = frozenset({
    "slot_wait_timeout", "rpc_global_pacing_unavailable",
})
LAUNCH_REPAIR_LR_B_FETCH_LIMIT = 4


def launch_repair_lr_b_enabled(environ: dict | None = None) -> bool:
    """Env master switch for LR-B; default on (pre-registered).

    Anything but an explicit false value keeps it on, mirroring the
    graduated-shadow switch convention; the switch only stops the
    LR-B block from running at all, it never changes its bounds.
    """
    raw = (environ or os.environ).get("COLLECTOR_LAUNCH_REPAIR_LR_B")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def launch_repair_complete_reason(lr_b: bool) -> str:
    """last_reason written when a repair attempt completes a launch.

    LR-B completions carry their own reason so finalisation counts
    for the main path ('complete_launch') stay attributable to the
    main path alone.
    """
    return "complete_launch_lr_b" if lr_b else "complete_launch"


def launch_repair_origin_decode_outcome(
        decode_status: str, retry_exhausted: bool) -> tuple[str, bool]:
    """(reason, terminal) for an origin decode that has not settled.

    A raw row whose decode attempts are exhausted is a permanent
    fact: mark_decode_attempt_started refuses it forever and no code
    path resets decode_attempts/retry_exhausted, so re-attempting
    the origin can never settle the pair -- the mint would ride the
    geometric backoff to the generic 8-failure terminal carrying a
    "transient" label that measurement has already falsified
    (2027-01-02 census: origin rows pending since 2026-12-18).
    Classify it terminal at once, under its own reason prefix so
    the series stays separable from both the transient series and
    the generic failure terminal. Non-exhausted rows keep the
    transient path unchanged: a provider view can still land.
    """
    if retry_exhausted:
        return (f"origin_decode_exhausted_{decode_status}", True)
    return (f"origin_decode_transient_{decode_status}", False)


def launch_repair_lr_b_spare_slot(
        selected_count: int, batch: int, attempt_reasons,
        mature_selected: bool) -> bool:
    """True when a poll may host an LR-B pre-repair.

    The pre-registered trigger, any of: the batch came back short
    (a slot had no due candidate at all); no mature candidate was
    due in the poll (the selection holds only young mints -- in the
    measured regime the awaiting pool is almost all young, so this
    is the common case and the hourly cap is what actually bounds
    LR-B); or one of the poll's attempts deferred without consuming
    a grant (pacing/slot-wait deferrals are recorded failure=False
    with a 30 s defer precisely because no grant was spent).
    """
    if selected_count < batch:
        return True
    if not mature_selected:
        return True
    return any(reason in LAUNCH_REPAIR_LR_B_NO_GRANT_REASONS
               for reason in attempt_reasons)


def launch_repair_lr_b_due(last_attempt_at, now) -> bool:
    """Hourly cap: at most one LR-B attempt per hour, persisted.

    last_attempt_at is the max(attempted_at) of the LR-B log table
    (None before the first attempt), so restarts and deploys cannot
    reset the cap.
    """
    if last_attempt_at is None:
        return True
    return (now - last_attempt_at).total_seconds() \
        >= LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"


async def _page_mint_signatures(
    session: aiohttp.ClientSession, provider: Provider, mint: str,
    *, before: str | None,
    oldest: tuple[str, int] | None,
    pages: int = LAUNCH_REPAIR_PAGES_PER_ATTEMPT,
    on_page=None,
) -> dict:
    """Walk up to ``pages`` signature pages backwards from ``before``.

    Returns a progress dict: status is 'origin_reached' when a short
    or empty page proves no older history exists, 'paging' when the
    page budget ran out with history still behind (cursor resumes
    next poll), or 'unresolved' with a concrete reason. ``oldest``
    is the oldest successful (signature, slot) seen so far,
    including any anchor passed in.

    Transport failures never raise: a slot-wait budget expiry, an
    HTTP timeout or a client error returns 'unresolved' carrying the
    pages already completed, so the caller persists them and the
    next poll resumes at the failed page instead of restarting.
    ``on_page``, when given, is awaited after every completed page
    with that page's delta dict, so progress is durable per page
    even if a later page or the rest of the cycle fails.
    """
    scanned = 0
    for page_index in range(pages):
        params: dict[str, Any] = {"limit": 1000, "commitment": COMMITMENT}
        if before is not None:
            params["before"] = before
        request = {
            "jsonrpc": "2.0", "id": 1,
            "method": "getSignaturesForAddress",
            "params": [mint, params],
        }
        try:
            await _wait_for_provider_slot(
                provider.provider_id, priority="background",
                caller="launch_repair_signatures",
                deadline_seconds=float(LAUNCH_REPAIR_SLOT_WAIT_SECONDS),
            )
        except (asyncio.TimeoutError, TimeoutError):
            return {
                "status": "unresolved", "reason": "slot_wait_timeout",
                "cursor": before, "oldest": oldest,
                "pages": page_index, "scanned": scanned,
            }
        except RuntimeError as exc:
            # Batch 15: global pacing DB failure is provider-side,
            # like slot_wait_timeout. It used to escape as a
            # generic attempt failure and back the mint off
            # geometrically for a problem it did not cause.
            if str(exc) != "rpc_global_pacing_unavailable":
                raise
            return {
                "status": "unresolved",
                "reason": "rpc_global_pacing_unavailable",
                "cursor": before, "oldest": oldest,
                "pages": page_index, "scanned": scanned,
            }
        headers = (
            {"Authorization": f"Bearer {provider.bearer_token}"}
            if provider.bearer_token else None
        )
        try:
            async with session.post(
                provider.http_url, json=request, headers=headers,
                timeout=aiohttp.ClientTimeout(
                    total=LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS),
            ) as response:
                if response.status == 429:
                    _record_provider_rate_limit(
                        provider.provider_id,
                        response.headers.get("Retry-After"),
                        method="getSignaturesForAddress")
                    return {
                        "status": "unresolved", "reason": "rate_limited",
                        "cursor": before, "oldest": oldest,
                        "pages": page_index, "scanned": scanned,
                    }
                if response.status >= 400:
                    return {
                        "status": "unresolved",
                        "reason": f"http_{response.status}",
                        "cursor": before, "oldest": oldest,
                        "pages": page_index, "scanned": scanned,
                    }
                body = await response.json(content_type=None)
        except (asyncio.TimeoutError, TimeoutError):
            return {
                "status": "unresolved", "reason": "http_timeout",
                "cursor": before, "oldest": oldest,
                "pages": page_index, "scanned": scanned,
            }
        except aiohttp.ClientError as exc:
            return {
                "status": "unresolved",
                "reason": f"http_client_error_{type(exc).__name__}",
                "cursor": before, "oldest": oldest,
                "pages": page_index, "scanned": scanned,
            }
        page = body.get("result") if isinstance(body, dict) else None
        if not isinstance(page, list):
            return {
                "status": "unresolved", "reason": "invalid_page",
                "cursor": before, "oldest": oldest,
                "pages": page_index, "scanned": scanned,
            }
        if not page:
            if on_page is not None:
                await on_page({
                    "status": "origin_reached", "reason": "empty_page",
                    "cursor": before, "oldest": oldest,
                    "pages": 1, "scanned": 0,
                })
            return {
                "status": "origin_reached", "reason": "empty_page",
                "cursor": before, "oldest": oldest,
                "pages": page_index + 1, "scanned": scanned,
            }
        page_scanned = 0
        for item in page:
            if not isinstance(item, dict):
                return {
                    "status": "unresolved", "reason": "invalid_page_item",
                    "cursor": before, "oldest": oldest,
                    "pages": page_index,
                    "scanned": scanned - page_scanned,
                }
            signature = item.get("signature")
            slot = item.get("slot")
            if not isinstance(signature, str) or not signature \
                    or not isinstance(slot, int) \
                    or isinstance(slot, bool) or slot <= 0:
                return {
                    "status": "unresolved", "reason": "invalid_page_item",
                    "cursor": before, "oldest": oldest,
                    "pages": page_index,
                    "scanned": scanned - page_scanned,
                }
            scanned += 1
            page_scanned += 1
            if item.get("err") is None:
                oldest = (signature, slot)
        before = page[-1].get("signature")
        if not isinstance(before, str) or not before:
            return {
                "status": "unresolved", "reason": "invalid_cursor",
                "cursor": None, "oldest": oldest,
                "pages": page_index,
                "scanned": scanned - page_scanned,
            }
        if len(page) < 1000:
            if on_page is not None:
                await on_page({
                    "status": "origin_reached", "reason": "short_page",
                    "cursor": before, "oldest": oldest,
                    "pages": 1, "scanned": page_scanned,
                })
            return {
                "status": "origin_reached", "reason": "short_page",
                "cursor": before, "oldest": oldest,
                "pages": page_index + 1, "scanned": scanned,
            }
        if on_page is not None:
            await on_page({
                "status": "paging",
                "reason": "page_budget_resume_next_poll",
                "cursor": before, "oldest": oldest,
                "pages": 1, "scanned": page_scanned,
            })
    return {
        "status": "paging", "reason": "page_budget_resume_next_poll",
        "cursor": before, "oldest": oldest,
        "pages": pages, "scanned": scanned,
    }



async def _persist_launch_repair_progress(
    pool, mint: str, progress: dict,
    *, pages_delta: int, scanned_delta: int,
) -> None:
    """Upsert one progress delta (per page, or the final status)."""
    oldest = progress["oldest"]
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO launch_repair_progress
                 (mint,cursor_signature,oldest_signature,
                  oldest_slot,pages_scanned,signatures_scanned,
                  status,last_reason,updated_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,now())
               ON CONFLICT (mint) DO UPDATE SET
                 -- Batch 10: a retry must never regress the cursor
                 -- or degrade a terminal state back to paging (the
                 -- exhausted gate used to vanish on an unresolved
                 -- retry, dropping the mint to a 60 s retry loop).
                 cursor_signature=COALESCE(
                   EXCLUDED.cursor_signature,
                   launch_repair_progress.cursor_signature),
                 oldest_signature=CASE
                   WHEN EXCLUDED.oldest_slot IS NOT NULL AND (
                     launch_repair_progress.oldest_slot IS NULL
                     OR EXCLUDED.oldest_slot
                        <= launch_repair_progress.oldest_slot)
                   THEN EXCLUDED.oldest_signature
                   ELSE launch_repair_progress.oldest_signature END,
                 oldest_slot=CASE
                   WHEN EXCLUDED.oldest_slot IS NOT NULL AND (
                     launch_repair_progress.oldest_slot IS NULL
                     OR EXCLUDED.oldest_slot
                        <= launch_repair_progress.oldest_slot)
                   THEN EXCLUDED.oldest_slot
                   ELSE launch_repair_progress.oldest_slot END,
                 pages_scanned=launch_repair_progress.pages_scanned
                   + EXCLUDED.pages_scanned,
                 signatures_scanned=
                   launch_repair_progress.signatures_scanned
                   + EXCLUDED.signatures_scanned,
                 status=CASE
                   WHEN launch_repair_progress.status
                        IN ('exhausted','failed')
                   THEN launch_repair_progress.status
                   ELSE EXCLUDED.status END,
                 last_reason=EXCLUDED.last_reason,
                 updated_at=now()""",
            mint, progress["cursor"],
            oldest[0] if oldest else None,
            oldest[1] if oldest else None,
            pages_delta, scanned_delta,
            progress["status"]
            if progress["status"] in ("paging", "origin_reached")
            else "paging",
            progress["reason"],
        )


async def _record_launch_repair_outcome(
    pool, mint: str, *, reason: str, failure: bool,
    deterministic: bool = False, terminal_status: str | None = None,
    defer_seconds: int | None = None,
) -> None:
    """Persist one attempt outcome with geometric backoff (batch 10).

    Every outcome writes next_attempt_at in Postgres, so restarts and
    deploys cannot reset cooldowns. A healthy paging advance clears
    the failure streak and is due next poll; failures back off
    geometrically and turn terminal 'failed' after a bounded streak
    (faster for deterministic reasons). Provider-side deferrals
    (slot wait / 429) defer without counting against the mint.
    """
    async with pool.acquire() as conn:
        if terminal_status is not None:
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET status=$2, last_reason=$3,
                       failed_reason=CASE WHEN $2='failed' THEN $3
                                          ELSE failed_reason END,
                       attempt_count=attempt_count+1,
                       last_attempt_at=now(),
                       next_attempt_at=now()
                         + ($4 * interval '1 second'),
                       updated_at=now()
                   WHERE mint=$1""",
                mint, terminal_status, reason,
                defer_seconds if defer_seconds is not None
                else LAUNCH_REPAIR_COOLDOWN_SECONDS)
            return
        if defer_seconds is not None:
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET last_reason=$2, attempt_count=attempt_count+1,
                       last_attempt_at=now(),
                       next_attempt_at=now()
                         + ($3 * interval '1 second'),
                       updated_at=now()
                   WHERE mint=$1""",
                mint, reason, defer_seconds)
            return
        if not failure:
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET last_reason=$2, attempt_count=attempt_count+1,
                       consecutive_failures=0,
                       last_attempt_at=now(), next_attempt_at=NULL,
                       updated_at=now()
                   WHERE mint=$1""",
                mint, reason)
            return
        row = await conn.fetchrow(
            """UPDATE launch_repair_progress
               SET last_reason=$2, attempt_count=attempt_count+1,
                   consecutive_failures=consecutive_failures+1,
                   last_attempt_at=now(), updated_at=now()
               WHERE mint=$1
               RETURNING consecutive_failures""",
            mint, reason)
        failures = int(row["consecutive_failures"]) if row else 1
        limit = (LAUNCH_REPAIR_DETERMINISTIC_MAX_FAILURES
                 if deterministic
                 else LAUNCH_REPAIR_MAX_CONSECUTIVE_FAILURES)
        if failures >= limit:
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET status='failed', failed_reason=$2,
                       next_attempt_at=NULL, updated_at=now()
                   WHERE mint=$1""",
                mint, reason)
        else:
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET next_attempt_at=now()
                         + ($2 * interval '1 second'),
                       updated_at=now()
                   WHERE mint=$1""",
                mint, launch_repair_backoff_seconds(failures))


async def _launch_repair_attempt(
    pool, session: aiohttp.ClientSession, resolver: Provider,
    provider_map: dict, registry: dict, row,
    paging_provider: Provider | None = None,
    lr_b: bool = False,
) -> dict:
    """One mint's repair attempt; failures stay inside this mint.

    Returns {"reason", "completed", "pages"} for the caller's
    accounting (the repair loop's LR-B spare-slot detection and the
    LR-B attempt log). With lr_b=True the attempt is an LR-B
    pre-repair: identical mechanics, but a completion is recorded
    as 'complete_launch_lr_b' so it never mixes into the main
    path's finalisation counts.
    """
    mint = row["mint"]
    # Resume from the persisted cursor; first attempt anchors at the
    # earliest decoded event we already hold, which is itself a
    # successful signature touching the mint, so paging only walks
    # history older than our own earliest observation.
    before = row["cursor_signature"]
    oldest = None
    if row["oldest_signature"] and row["oldest_slot"]:
        oldest = (row["oldest_signature"], row["oldest_slot"])
    if before is None and row["anchor_signature"]:
        before = row["anchor_signature"]
        if oldest is None and row["anchor_slot"]:
            oldest = (row["anchor_signature"], row["anchor_slot"])

    async def persist_page(page_progress: dict) -> None:
        await _persist_launch_repair_progress(
            pool, mint, page_progress,
            pages_delta=page_progress["pages"],
            scanned_delta=page_progress["scanned"],
        )

    created_anchor = None
    try:
        if row["created_anchor_signature"] and row["created_anchor_slot"]:
            created_anchor = (row["created_anchor_signature"],
                              row["created_anchor_slot"])
    except (KeyError, TypeError):
        created_anchor = None
    if created_anchor is not None and (oldest is None or lr_b):
        # Batch 9 shortcut: the create event is already decoded
        # (only blockTime/completeness missing); decode it dual
        # directly with zero signature pages instead of paging
        # the whole history to rediscover it.
        # LR-B (pre-registered 2027-01-02): its candidate SQL only
        # admits mints whose create is already decoded, so an LR-B
        # attempt always takes this shortcut -- even though the
        # generic anchor above also resolved an `oldest` (paging
        # from the anchor would spend a signature page just to
        # rediscover that nothing predates the create, and for a
        # late-observed mint could page far more). The dual decode
        # below applies the same evidence bar either way, and if
        # the anchored create is not a usable Pump create the
        # terminal outcome is the same one the main path reaches
        # after paging to it. Main-path attempts (lr_b=False) keep
        # the batch-9 condition exactly.
        progress = {
            "status": "origin_reached",
            "reason": "created_anchor_shortcut",
            "cursor": before, "oldest": created_anchor,
            "pages": 0, "scanned": 0,
        }
    else:
        # Batch 15: signature paging only needs signature/slot,
        # so the batch splits across A and B (2 pages/min each)
        # instead of concentrating all 4 on B, which also carries
        # hot signature pages exclusively. Origin decode below
        # still hydrates dual via resolver/provider_map.
        progress = await _page_mint_signatures(
            session, paging_provider or resolver, mint,
            before=before, oldest=oldest, on_page=persist_page)
    # Pages were persisted as they completed; this final write only
    # records the attempt outcome (unresolved reason, origin) with a
    # zero delta so nothing is double-counted.
    await _persist_launch_repair_progress(
        pool, mint, progress, pages_delta=0, scanned_delta=0)
    LOG.info(
        "launch_repair_progress mint=%s status=%s reason=%s "
        "pages_total=%s signatures_total=%s candles=%s",
        mint[:8], progress["status"], progress["reason"],
        (row["pages_scanned"] or 0) + progress["pages"],
        (row["signatures_scanned"] or 0) + progress["scanned"],
        row["candles_1m_count"],
    )
    if progress["status"] != "origin_reached":
        if progress["status"] == "unresolved":
            LOG.info(
                "launch_repair_unresolved mint=%s reason=%s",
                mint[:8], progress["reason"])
            # Batch 10: unresolved used to retry every poll with no
            # cooldown at all. Provider-side deferrals do not count
            # against the mint; everything else backs off
            # geometrically in Postgres and can turn terminal.
            if progress["reason"] in ("slot_wait_timeout",
                                      "rate_limited",
                                      "rpc_global_pacing_unavailable"):
                # Batch 15: no grant was consumed, so the old
                # 120 s defer excluded a top candidate for two
                # polls for nothing; 30 s re-offers it next poll
                # while the 4 pages/min clamp still bounds spend.
                await _record_launch_repair_outcome(
                    pool, mint, reason=progress["reason"],
                    failure=False, defer_seconds=30)
            else:
                await _record_launch_repair_outcome(
                    pool, mint, reason=progress["reason"],
                    failure=True,
                    deterministic=launch_repair_is_deterministic(
                        progress["reason"]))
        else:
            # Healthy paging advance: due next poll, streak cleared.
            await _record_launch_repair_outcome(
                pool, mint, reason=progress["reason"], failure=False)
        return {"reason": progress["reason"], "completed": False,
                "pages": progress["pages"]}
    new_oldest = progress["oldest"]
    if new_oldest is None:
        LOG.info(
            "launch_repair_unresolved mint=%s "
            "reason=no_successful_signature", mint[:8])
        await _record_launch_repair_outcome(
            pool, mint, reason="no_successful_signature",
            failure=True, deterministic=True)
        return {"reason": "no_successful_signature",
                "completed": False, "pages": progress["pages"]}
    signature, slot = new_oldest
    try:
        # Batch 18: register before storing so the pending claim
        # cannot reclaim the origin row the instant it exists and
        # race this decode with a second dual fetch.
        with _active_decode_signature(signature):
            raw_id = await store_raw_notification(
                pool, resolver.provider_id, signature, slot,
                PUMP_PROGRAM_ID,
                {"launch_repair": True, "mint": mint},
                return_existing=True, admission="create",
            )
            if raw_id is None:
                LOG.info(
                    "launch_repair_unresolved mint=%s "
                    "reason=raw_notification_not_stored", mint[:8])
                await _record_launch_repair_outcome(
                    pool, mint, reason="raw_notification_not_stored",
                    failure=True)
                return {"reason": "raw_notification_not_stored",
                        "completed": False, "pages": progress["pages"]}
            result = await decode_and_persist(
                pool, session, resolver, raw_id, signature, slot,
                datetime.now(timezone.utc), registry,
                providers=provider_map, caller="launch_repair_decode",
            )
        if result == "lease_held":
            # Another producer holds the signature lease: defer
            # 30 s without counting a failure against the mint.
            LOG.info(
                "launch_repair_unresolved mint=%s "
                "reason=origin_decode_lease_held", mint[:8])
            await _record_launch_repair_outcome(
                pool, mint, reason="origin_decode_lease_held",
                failure=False, defer_seconds=30)
            return {"reason": "origin_decode_lease_held",
                    "completed": False, "pages": progress["pages"]}
    except Exception as exc:
        # Origin reached but the decode itself failed (DB timeout,
        # hydration error). This is transient evidence, not proof
        # the oldest transaction is unusable: name it, cool down
        # briefly, and retry from the persisted origin next time
        # instead of killing the cycle and starving the batch.
        reason = f"origin_decode_failed_{type(exc).__name__}"
        LOG.warning(
            "launch_repair_unresolved mint=%s reason=%s",
            mint[:8], reason)
        await _record_launch_repair_outcome(
            pool, mint, reason=reason, failure=True)
        return {"reason": reason, "completed": False,
                "pages": progress["pages"]}
    attempt_result = {"reason": "origin_not_complete_launch",
                      "completed": False, "pages": progress["pages"]}
    async with pool.acquire() as conn:
        outcome = await conn.fetchrow(
            """SELECT l.completeness, r.decode_status, r.retry_exhausted
               FROM (SELECT $1::text AS mint) m
               LEFT JOIN token_launches l ON l.mint=m.mint
               LEFT JOIN collector_raw_notifications r ON r.id=$2""",
            mint, raw_id,
        )
        completeness = outcome["completeness"] if outcome else None
        decode_status = outcome["decode_status"] if outcome else None
        retry_exhausted = (
            bool(outcome["retry_exhausted"])
            if outcome is not None and "retry_exhausted" in outcome
            else False)
        if decode_status in ("pending", "transaction_unavailable"):
            # Dual hydration has not settled: a completeness flag
            # written by an earlier single view is not quorum
            # evidence (batch 9). Transient, never complete_launch --
            # unless the raw row's decode attempts are exhausted, in
            # which case no future attempt can settle it either and
            # the outcome is terminal under its own reason.
            reason, terminal = launch_repair_origin_decode_outcome(
                decode_status, retry_exhausted)
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET last_reason=$2, updated_at=now()
                   WHERE mint=$1""",
                mint, reason,
            )
            # Persisted geometric backoff; the conn block above only
            # names the reason, the outcome recorder owns timing.
            attempt_result["reason"] = reason
            if terminal:
                await _record_launch_repair_outcome(
                    pool, mint, reason=reason, failure=True,
                    terminal_status="failed", defer_seconds=0)
            else:
                await _record_launch_repair_outcome(
                    pool, mint, reason=reason, failure=True)
        elif completeness == "complete":
            # LR-B completions write their own reason so the main
            # path's 'complete_launch' finalisation series stays
            # purely main-path (attribution, migration 177 log).
            attempt_result["reason"] = launch_repair_complete_reason(
                lr_b)
            attempt_result["completed"] = True
            await conn.execute(
                """UPDATE launch_repair_progress
                   SET last_reason=$2,
                       consecutive_failures=0, next_attempt_at=NULL,
                       attempt_count=attempt_count+1,
                       last_attempt_at=now(), updated_at=now()
                   WHERE mint=$1""",
                mint, attempt_result["reason"],
            )
        else:
            # Terminal decode, no complete launch: the oldest
            # transaction is not a usable Pump create (or decoded
            # without launch evidence). Batch 10: terminal 'failed',
            # never recycled by a 600 s timer into re-paging and
            # re-decoding the same origin forever.
            attempt_result["reason"] = (
                f"origin_{decode_status or 'unknown'}"
                "_not_complete_launch")
            await _record_launch_repair_outcome(
                pool, mint,
                reason=(f"origin_{decode_status or 'unknown'}"
                        "_not_complete_launch"),
                failure=True, terminal_status="failed",
                defer_seconds=0)
    LOG.info(
        "launch_repair_attempt mint=%s signature=%s slot=%s "
        "completeness_after=%s decode_status=%s",
        mint[:8], signature[:10], slot, completeness, decode_status,
    )
    return attempt_result


# Maturity first, then quotable (2026-12-18): repairing a young
# quotable partial (candles=0) created a launch-complete mint that
# still could not reach 35 candles inside the 8-minute hot lease, so
# it burned the lease and holder quota ahead of mature partials.
# Priority: candle-mature and quotable (repair creates the
# tier-0 intersection immediately) > candle-mature > quotable
# and near-mature (>=29 candles, matures inside the lease) > score.
# Partials prove maturity by candles here: created_at is exactly
# what repair is trying to recover, so it cannot be trusted yet.
# Quotable is the full shared predicate (2026-12-23 batch 3:
# curve OR route OR PumpSwap, not curve only -- a graduated mint
# quotable via PumpSwap/Jupiter ranked as unquotable), known-
# nonquotable mints are excluded outright (repairing one can never
# create a quotable intersection). Batch 14: snapshot-proven high
# activity (buys_m5>=120) jumps every tier (see ORDER BY).
LAUNCH_REPAIR_CANDIDATE_SQL = f"""WITH candidates AS (
                       SELECT q.mint, q.candles_1m_count,
                              q.unique_buyers_5m, q.unique_buyers_as_of,
                              q.preselection_score, q.last_seen_at,
                              p.cursor_signature, p.oldest_signature,
                              p.oldest_slot, p.pages_scanned,
                              p.signatures_scanned, p.status AS progress_status,
                              anchor.signature AS anchor_signature,
                              anchor.slot AS anchor_slot,
                              created_anchor.signature
                                AS created_anchor_signature,
                              created_anchor.slot AS created_anchor_slot,
                              {ACTIVITY_BUYS_M5_SQL} AS buys_m5,
                              (q.unique_buyers_as_of
                                   >= now()-interval '60 seconds'
                               AND COALESCE(q.unique_buyers_5m,0) >= 20)
                                  AS fresh_unique_ge20,
                              -- Expected-yield rank (batch 16):
                              -- production 2026-12-23/24 spent over
                              -- half the repair budget paging mints
                              -- with no pump suffix and no curve
                              -- evidence to a terminal
                              -- origin_no_matching_instruction
                              -- verdict (58 of 61 failures; 33
                              -- completes). Ordering only, never
                              -- exclusion: rank 3 stays eligible
                              -- and runs once no higher-yield
                              -- candidate is ahead in its class.
                              -- 0: create already decoded (zero-page
                              -- shortcut when no oldest persisted);
                              -- 1: Pump origin proven on-chain
                              -- (launch program, curve quote ever,
                              -- or decoded Pump-program trade);
                              -- 2: PumpSwap quote (a foreign mint
                              -- can have a pool, so weaker) or the
                              -- conventional pump suffix;
                              -- 3: no evidence either way.
                              CASE
                                  WHEN created_anchor.signature
                                         IS NOT NULL
                                       AND p.oldest_signature IS NULL
                                       THEN 0
                                  WHEN l.program_id =
                                         '{PUMP_PROGRAM_ID}'
                                       OR EXISTS (
                                           SELECT 1
                                           FROM pumpfun_curve_quotes cq2
                                           WHERE cq2.mint=q.mint)
                                       OR EXISTS (
                                           SELECT 1
                                           FROM collector_decoded_events e2
                                           WHERE e2.mint=q.mint
                                             AND e2.program_id=
                                                 '{PUMP_PROGRAM_ID}')
                                       THEN 1
                                  WHEN EXISTS (
                                           SELECT 1
                                           FROM pumpfun_pumpswap_quotes pq2
                                           WHERE pq2.mint=q.mint)
                                       OR right(q.mint,4) = 'pump'
                                       THEN 2
                                  ELSE 3 END AS yield_rank,
                              (l.program_id = '{PUMPSWAP_PROGRAM_ID}'
                               AND l.created_slot IS NULL)
                                  AS pumpswap_stub,
                              CASE
                                  WHEN q.candles_1m_count>={MATURITY_CANDLES_1M}
                                       AND {QUOTABLE_EXISTS_SQL} THEN 0
                                  WHEN q.candles_1m_count>={MATURITY_CANDLES_1M}
                                       THEN 1
                                  WHEN q.candles_1m_count>={MATURITY_NEAR_CANDLES_1M}
                                       AND {QUOTABLE_EXISTS_SQL} THEN 2
                                  ELSE 3 END AS repair_tier
                       FROM paper_candidate_queue q
                       LEFT JOIN token_launches l ON l.mint=q.mint
                       LEFT JOIN launch_repair_progress p ON p.mint=q.mint
                       LEFT JOIN LATERAL (
                           SELECT e.signature, e.slot
                           FROM collector_decoded_events e
                           WHERE e.mint=q.mint
                           ORDER BY e.slot ASC, e.event_index ASC
                           LIMIT 1
                       ) anchor ON TRUE
                       LEFT JOIN LATERAL (
                           SELECT e.signature, e.slot
                           FROM collector_decoded_events e
                           WHERE e.mint=q.mint AND e.relation='created'
                             AND e.instruction_name<>'create_pool'
                           ORDER BY e.slot ASC, e.event_index ASC
                           LIMIT 1
                       ) created_anchor ON TRUE
                       WHERE q.candidate_state IN
                             ('awaiting_engine_input','awaiting_evidence')
                         AND NOT {KNOWN_NONQUOTABLE_EXISTS_SQL}
                         AND (l.mint IS NULL OR l.completeness<>'complete')
                         AND COALESCE(p.status,'paging')
                               NOT IN ('exhausted','failed')
                         AND (p.next_attempt_at IS NULL
                              OR p.next_attempt_at <= now())
                       )
                       SELECT mint, candles_1m_count,
                              cursor_signature, oldest_signature,
                              oldest_slot, pages_scanned,
                              signatures_scanned, progress_status,
                              anchor_signature, anchor_slot,
                              created_anchor_signature,
                              created_anchor_slot, buys_m5, yield_rank,
                              -- Batch 19 stub demotion: a young
                              -- PumpSwap-only partial (candles=0,
                              -- paging not started, no proven
                              -- activity: buys_m5<120 and no fresh
                              -- unique>=20) with yield_rank=2 was
                              -- most of the 1655 missing_slot
                              -- partials expiring before repair
                              -- (2 mints/min) could touch them,
                              -- while Pump partials with activity
                              -- waited behind. Ordering only,
                              -- never exclusion: a stub that gains
                              -- activity or candles stops being a
                              -- stub and ranks normally; if only
                              -- stubs are due they still run.
                              (candles_1m_count = 0
                               AND COALESCE(pages_scanned,0) = 0
                               AND yield_rank >= 2
                               AND pumpswap_stub
                               AND COALESCE(buys_m5,0) < 120
                               AND NOT fresh_unique_ge20)
                                  AS stub_no_activity,
                              fresh_unique_ge20
                       FROM candidates
                       ORDER BY
                                -- Activity jump (batch 14): production
                                -- 2026-12-23 had 53 partials with
                                -- buys_m5>=120 (max 2767), all
                                -- candles=0, 45 with no repair row:
                                -- tier-3 young partials never started
                                -- repair behind mature/started dead
                                -- mints, so launch completeness could
                                -- not coincide with maturity/demand.
                                -- Snapshot-proven high activity now
                                -- jumps every tier; a started mint
                                -- keeps the jump at buys_m5>=40
                                -- (hysteresis, cursor persists if
                                -- preempted). The router still ranks
                                -- young complete mints below mature
                                -- ones, so repairing early cannot
                                -- burn the hot lease (2026-12-18
                                -- lesson). Ranking only: batch,
                                -- pages and the 4 pages/min ceiling
                                -- are unchanged.
                                -- Batch 20: fresh unique>=20 jumps
                                -- like buys_m5>=120; unique is the
                                -- scarce coincidence input and a
                                -- near-gate partial waited behind
                                -- mature dead tiers.
                                (CASE WHEN buys_m5 >= 120
                                           OR fresh_unique_ge20
                                           OR (COALESCE(pages_scanned,0) > 0
                                               AND buys_m5 >= 40)
                                      THEN 0 ELSE 1 END) ASC,
                                stub_no_activity ASC,
                                repair_tier ASC,
                                -- Expected yield inside the
                                -- activity/tier class (batch 16):
                                -- proven Pump origin before
                                -- no-evidence mints, so the scarce
                                -- pages complete launches instead
                                -- of proving foreign origins.
                                -- Never crosses the jump or tier
                                -- classes and never excludes.
                                yield_rank ASC,
                                -- Inside the jump class hottest
                                -- first (batch 14): started-first
                                -- alone let 246-page buys_m5=193
                                -- paging monopolize the jump ahead
                                -- of unstarted buys_m5=2767 partials
                                -- in production. Cursor persists, so
                                -- a preempted started mint resumes
                                -- when its activity cools into the
                                -- hysteresis band; non-jump ordering
                                -- below is unchanged.
                                (CASE WHEN buys_m5 >= 120
                                           OR fresh_unique_ge20
                                           OR (COALESCE(pages_scanned,0) > 0
                                               AND buys_m5 >= 40)
                                      THEN buys_m5 END)
                                  DESC NULLS LAST,
                                -- Finish started paging first
                                -- (batch 8): buys_m5 fluctuation
                                -- rotated the 2 repair slots among
                                -- half-paged mints and none reached
                                -- the origin. Then proven raw demand
                                -- (unique buyers) before raw buys:
                                -- demand is the scarce coincidence
                                -- input, buys can be wash/repeats.
                                -- Batch 14: unique only counts when
                                -- fresh; a stale count from a dead
                                -- mint beat buys_m5=500 outside hot,
                                -- where unique is decode-starved.
                                (CASE WHEN COALESCE(pages_scanned,0)>0
                                      THEN 0 ELSE 1 END) ASC,
                                COALESCE(pages_scanned,0) DESC,
                                (CASE WHEN unique_buyers_as_of
                                            >= now()-interval '60 seconds'
                                      THEN unique_buyers_5m END)
                                  DESC NULLS LAST,
                                buys_m5 DESC NULLS LAST,
                                preselection_score DESC NULLS LAST,
                                last_seen_at DESC, mint ASC
                       LIMIT 64"""


# LR-B candidate (pre-registered 2027-01-02): the best YOUNG mint
# whose launch the batch-9 shortcut can complete with zero signature
# pages. Same base pool and evidence predicates as the main repair
# candidate (awaiting state, not known-nonquotable, launch not
# complete, progress not terminal, due), narrowed to the cheap
# class the measurement identified (~1,189 mints): candles below
# near-maturity (<29, so it can never displace a mature candidate's
# purpose), the create already decoded (created_anchor present) with
# no persisted oldest yet -- the shape on which an lr_b=True attempt
# takes the zero-page shortcut over the created anchor.
# Documented deviation from the pre-registration's wording, forced
# by live measurement at implementation time (2027-01-02): the
# pre-registration described the pick as "quotable and with proven
# activity", but as ADMISSION filters those two predicates measure
# empty on this class -- of 1,378 young created-decoded mints in the
# live pool, 0 were quotable (quote producers only quote near-gate
# mints, and quotable requires a quote fresher than 120 s) and 0
# had proven activity (buys_m5 needs a liquid PumpSwap pair, which
# curve-stage mints do not have, and fresh unique>=20 rides the
# dual router flow that currently produces ~0). With both as
# filters LR-B would never fire -- an inert lever -- and a mint
# already quotable and hot is precisely one the main path's
# activity jump repairs imminently anyway, which contradicts the
# pre-registration's own judgement (the fraction of pre-repaired
# mints that LATER reach maturity/hot with the launch complete).
# So the cheap class itself is the admission, and activity survives
# as ordering: closest to maturity first (highest chance of being
# needed soonest), then proven activity, fresh unique, score,
# recency. Every hard bound of the pre-registration (hourly cap,
# spare-slot trigger, zero pages, per-mint-once, budget share) is
# unchanged. One LR-B attempt per mint, ever: the NOT EXISTS
# against the LR-B log keeps the experiment's cohort exact (a mint
# LR-B deferred transiently stays fully eligible for the main path,
# it is simply not re-attempted by LR-B). Fetches a few rows so the
# loop can skip a mint the main batch already selected this poll.
LAUNCH_REPAIR_LR_B_CANDIDATE_SQL = f"""WITH candidates AS (
                       SELECT q.mint, q.candles_1m_count,
                              q.unique_buyers_5m, q.unique_buyers_as_of,
                              q.preselection_score, q.last_seen_at,
                              p.cursor_signature, p.oldest_signature,
                              p.oldest_slot, p.pages_scanned,
                              p.signatures_scanned,
                              anchor.signature AS anchor_signature,
                              anchor.slot AS anchor_slot,
                              created_anchor.signature
                                AS created_anchor_signature,
                              created_anchor.slot AS created_anchor_slot,
                              {ACTIVITY_BUYS_M5_SQL} AS buys_m5,
                              (q.unique_buyers_as_of
                                   >= now()-interval '60 seconds'
                               AND COALESCE(q.unique_buyers_5m,0) >= 20)
                                  AS fresh_unique_ge20
                       FROM paper_candidate_queue q
                       LEFT JOIN token_launches l ON l.mint=q.mint
                       LEFT JOIN launch_repair_progress p ON p.mint=q.mint
                       LEFT JOIN LATERAL (
                           SELECT e.signature, e.slot
                           FROM collector_decoded_events e
                           WHERE e.mint=q.mint
                           ORDER BY e.slot ASC, e.event_index ASC
                           LIMIT 1
                       ) anchor ON TRUE
                       LEFT JOIN LATERAL (
                           SELECT e.signature, e.slot
                           FROM collector_decoded_events e
                           WHERE e.mint=q.mint AND e.relation='created'
                             AND e.instruction_name<>'create_pool'
                           ORDER BY e.slot ASC, e.event_index ASC
                           LIMIT 1
                       ) created_anchor ON TRUE
                       WHERE q.candidate_state IN
                             ('awaiting_engine_input','awaiting_evidence')
                         AND NOT {KNOWN_NONQUOTABLE_EXISTS_SQL}
                         AND (l.mint IS NULL OR l.completeness<>'complete')
                         AND COALESCE(p.status,'paging')
                               NOT IN ('exhausted','failed')
                         AND (p.next_attempt_at IS NULL
                              OR p.next_attempt_at <= now())
                         AND q.candles_1m_count<{MATURITY_NEAR_CANDLES_1M}
                         AND created_anchor.signature IS NOT NULL
                         AND p.oldest_signature IS NULL
                         AND NOT EXISTS (
                             SELECT 1 FROM launch_repair_lr_b_attempts b
                             WHERE b.mint=q.mint)
                       )
                       SELECT mint, candles_1m_count,
                              cursor_signature, oldest_signature,
                              oldest_slot, pages_scanned,
                              signatures_scanned, anchor_signature,
                              anchor_slot, created_anchor_signature,
                              created_anchor_slot, buys_m5
                       FROM candidates
                       ORDER BY candles_1m_count DESC,
                                buys_m5 DESC NULLS LAST,
                                (CASE WHEN unique_buyers_as_of
                                            >= now()-interval '60 seconds'
                                      THEN unique_buyers_5m END)
                                  DESC NULLS LAST,
                                preselection_score DESC NULLS LAST,
                                last_seen_at DESC, mint ASC
                       LIMIT {LAUNCH_REPAIR_LR_B_FETCH_LIMIT}"""


async def _launch_repair_lr_b_pre_repair(
    pool, session: aiohttp.ClientSession, resolver: Provider,
    provider_map: dict, registry: dict, *, exclude_mints,
) -> None:
    """At most one LR-B pre-repair, inside a poll with a spare slot.

    The attempt is written to launch_repair_lr_b_attempts BEFORE it
    runs, so the cohort is exact even if the process dies mid-attempt
    (a row with outcome_reason NULL marks an interrupted attempt),
    and the persisted log is what enforces the hourly cap across
    restarts. The outcome (reason, completion, pages actually
    consumed -- 0 by construction, recorded so any deviation is
    visible) is filled in when the attempt returns. Failures stay
    inside this helper: an LR-B failure must never fail the repair
    cycle.
    """
    try:
        async with pool.acquire() as conn:
            last_attempt_at = await conn.fetchval(
                "SELECT max(attempted_at) "
                "FROM launch_repair_lr_b_attempts")
            if not launch_repair_lr_b_due(
                    last_attempt_at, datetime.now(timezone.utc)):
                return
            rows = await conn.fetch(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        row = next((r for r in rows if r["mint"] not in exclude_mints),
                   None)
        if row is None:
            return
        mint = row["mint"]
        async with pool.acquire() as conn:
            inserted = await conn.execute(
                """INSERT INTO launch_repair_lr_b_attempts
                     (mint, candles_1m_count, buys_m5)
                   VALUES ($1,$2,$3)
                   ON CONFLICT (mint) DO NOTHING""",
                mint, row["candles_1m_count"], row["buys_m5"])
        if inserted != "INSERT 0 1":
            # Lost a race with another writer (or the mint was
            # logged between candidate fetch and insert): the
            # hourly slot stays unconsumed rather than doubling.
            return
        try:
            result = await _launch_repair_attempt(
                pool, session, resolver, provider_map, registry, row,
                paging_provider=resolver, lr_b=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "launch_repair_lr_b_mint_failed mint=%s error_type=%s",
                mint[:8], type(exc).__name__)
            result = {"reason": (f"repair_attempt_failed_"
                                 f"{type(exc).__name__}"),
                      "completed": False, "pages": 0}
            try:
                await _record_launch_repair_outcome(
                    pool, mint, reason=result["reason"], failure=True)
            except Exception:
                LOG.warning(
                    "launch_repair_lr_b_outcome_record_failed mint=%s",
                    mint[:8])
        async with pool.acquire() as conn:
            await conn.execute(
                """UPDATE launch_repair_lr_b_attempts
                   SET outcome_reason=$2, completed=$3, pages_scanned=$4
                   WHERE mint=$1""",
                mint, result["reason"], result["completed"],
                result["pages"])
        LOG.info(
            "launch_repair_lr_b_attempt mint=%s candles=%s buys_m5=%s "
            "reason=%s completed=%s pages=%s",
            mint[:8], row["candles_1m_count"], row["buys_m5"],
            result["reason"], result["completed"], result["pages"])
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        LOG.warning("launch_repair_lr_b_failed error_type=%s",
                    type(exc).__name__)


def _hot_activity_env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


HOT_ACTIVITY_POLL_SECONDS = max(
    10, min(60, _hot_activity_env_int(
        "COLLECTOR_HOT_ACTIVITY_POLL_SECONDS", 15)))
# Batch 23 burst: production cycles last ~20 s and offered only
# 7 attempts, so persisting 8 distinct buyers inside one 30 s
# organic window was mathematically near-impossible (24 h shadow
# organic max 6, retrospective buyers 9-13 at the same peaks).
# Offer 10 signatures in the focus cycle; the rolling 30/min hot
# cap in rpc_rate_limit still binds over the minute and the
# 40/min/provider ceiling is unchanged -- this concentrates the
# same budget into the window the gate judges, then the cap
# throttles the following cycle. Gates unchanged.
HOT_ACTIVITY_SIGNATURES_PER_CYCLE = max(1, min(
    10, _hot_activity_env_int(
        "COLLECTOR_HOT_ACTIVITY_SIGNATURES_PER_CYCLE", 10)))


# Activity gates the allocation judges (unchanged thresholds):
# organic_buyers_30s >= 8 and unique_buyers_5m >= 20.
HOT_ACTIVITY_ORGANIC_MIN = 8
HOT_ACTIVITY_UNIQUE_MIN = 20


def hot_activity_meets_gate(organic_buyers_30s, unique_buyers_5m) -> bool:
    return (isinstance(organic_buyers_30s, int)
            and isinstance(unique_buyers_5m, int)
            and organic_buyers_30s >= HOT_ACTIVITY_ORGANIC_MIN
            and unique_buyers_5m >= HOT_ACTIVITY_UNIQUE_MIN)


def hot_gate_proximity(organic_buyers_30s, unique_buyers_5m) -> float:
    """Fraction of the (unchanged) demand gate already proven.

    Ranking only: 1.0 means both bars met. Unknown values count as
    zero proven, never as demand.
    """
    organic = organic_buyers_30s if isinstance(
        organic_buyers_30s, int) and not isinstance(
            organic_buyers_30s, bool) else 0
    unique = unique_buyers_5m if isinstance(
        unique_buyers_5m, int) and not isinstance(
            unique_buyers_5m, bool) else 0
    return (min(organic, HOT_ACTIVITY_ORGANIC_MIN)
            / HOT_ACTIVITY_ORGANIC_MIN
            + min(unique, HOT_ACTIVITY_UNIQUE_MIN)
            / HOT_ACTIVITY_UNIQUE_MIN) / 2.0


# A mint this close to the gate keeps the decode focus across
# cycles instead of yielding it to blind rotation: the 30 s organic
# window decays while the other mint is decoded, so rotating away
# from a near-miss (organic 6-7) threw away the coincidence the
# budget had almost bought (2026-12-20 aggressive coincidence;
# thresholds unchanged, allocation only).
HOT_NEAR_MISS_PROXIMITY = 0.625


# Batch 44 (anticipation): preparation must START while demand is
# rising, not at the crossing -- the standing direction is to be
# complete at the first valid crossing and enter among the first,
# not to begin preparing once the gate is already met. A mint
# whose demand accelerated between the hot loop's last two samples
# and is already at least HOT_RISING_PROXIMITY of the way to the
# gate earns the same up-to-max graph-finalization reservation as
# a near-miss, so coverage repair runs at full batch while the
# mint climbs and the graph leg is already complete at the
# crossing. Allocation only; the gate itself is unchanged, and no
# early-entry lane is authorized by a rising signal.
HOT_RISING_PROXIMITY = 0.375
HOT_RISING_SAMPLE_MIN_SECONDS = 5.0
HOT_RISING_SAMPLE_MAX_SECONDS = 90.0
HOT_RISING_ORGANIC_MIN_DELTA = 2
HOT_RISING_UNIQUE_MIN_DELTA = 5


def hot_demand_rising(previous, current, elapsed_seconds) -> bool:
    """Demand acceleration between two hot-loop samples.

    previous/current are (organic_buyers_30s, unique_buyers_5m)
    pairs (None-safe; unknown counts as zero proven, never as
    demand). Rising means organic gained at least
    HOT_RISING_ORGANIC_MIN_DELTA or unique at least
    HOT_RISING_UNIQUE_MIN_DELTA over a sample gap inside
    [HOT_RISING_SAMPLE_MIN_SECONDS, HOT_RISING_SAMPLE_MAX_SECONDS]:
    tighter gaps are poll noise, wider gaps are a different
    market moment, and in both cases no anticipation is claimed.
    """
    if previous is None or current is None:
        return False
    try:
        elapsed = float(elapsed_seconds)
    except (TypeError, ValueError):
        return False
    if not (HOT_RISING_SAMPLE_MIN_SECONDS <= elapsed
            <= HOT_RISING_SAMPLE_MAX_SECONDS):
        return False

    def _count(value):
        return value if isinstance(value, int) and not isinstance(
            value, bool) else 0

    try:
        prev_organic, prev_unique = previous
        cur_organic, cur_unique = current
    except (TypeError, ValueError):
        return False
    return (
        _count(cur_organic) - _count(prev_organic)
        >= HOT_RISING_ORGANIC_MIN_DELTA
        or _count(cur_unique) - _count(prev_unique)
        >= HOT_RISING_UNIQUE_MIN_DELTA)


def hot_rising_reserve_trigger(proximities, rising_flags) -> bool:
    """True when a rising mint is close enough to prepare for.

    Rising alone is noise on a dead mint; the mint must also be at
    least HOT_RISING_PROXIMITY of the way to the (unchanged) gate.
    """
    return any(
        rising and proximity >= HOT_RISING_PROXIMITY
        for proximity, rising in zip(proximities, rising_flags))


def hot_focus_index(proximities, current_index: int) -> int:
    """Which hot row keeps decode focus this cycle.

    The closest-to-gate mint wins when it is a near-miss; ties and
    both-far keep the caller's rotation (current_index). A mint
    already meeting the gate (proximity 1.0) does not hold focus:
    allocation already redirects to the deficit mint, and holding
    would starve the only mint that can still progress.
    """
    if not proximities:
        return 0
    best = max(range(len(proximities)),
               key=lambda i: proximities[i])
    if (HOT_NEAR_MISS_PROXIMITY <= proximities[best] < 1.0
            and proximities.count(proximities[best]) == 1):
        return best
    return current_index if 0 <= current_index < len(proximities) else 0


def hot_demand_focus_index(pairs, current_index: int) -> int:
    """Sticky focus by deficit, not proximity mean (batch 12).

    (organic 7, unique 7) is one perishable buyer from the organic
    bar but mean proximity 0.6125 rotated away from it, while
    (5, 14) held focus. A mint with organic>=6, or organic>=5 with
    unique>=14, holds focus; gate-met mints never hold. Allocation
    only: thresholds unchanged.
    """
    if not pairs:
        return 0
    def sticky(pair):
        organic, unique = pair
        organic = organic if isinstance(organic, int) and not isinstance(organic, bool) else 0
        unique = unique if isinstance(unique, int) and not isinstance(unique, bool) else 0
        if organic >= HOT_ACTIVITY_ORGANIC_MIN and unique >= HOT_ACTIVITY_UNIQUE_MIN:
            return False
        return (organic >= 6 or (organic >= 5 and unique >= 14)
                # Batch 15 closing sticky: unique>=12 with
                # organic>=4 rotated away at proximity 0.6125
                # and unique expired outside focus.
                or (organic >= 4 and unique >= 12)
                # Batch 21: unique already proven (>=20) and
                # organic>=3 is the perishable remainder; blind
                # rotation decayed the 30 s window while the
                # other mint decoded. Entry bars unchanged.
                or (organic >= 3
                    and unique >= HOT_ACTIVITY_UNIQUE_MIN))
    candidates = [i for i, pair in enumerate(pairs) if sticky(pair)]
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        return max(candidates, key=lambda i: hot_gate_proximity(*pairs[i]))
    proximities = [hot_gate_proximity(*pair) for pair in pairs]
    return hot_focus_index(proximities, current_index)


def hot_decode_yield_rank(known) -> int:
    """Known-yield rank for a hot signature (batch 12).

    known is (relation, actor_is_new) from single-source events
    already in DB, or None. New-actor buys move both demand counts;
    sells/duplicates move neither. Ordering only, zero extra RPC.
    """
    if known is None:
        return 1
    relation, actor_is_new = known
    if relation == "bought":
        return 0 if actor_is_new else 2
    return 3


def hot_known_yield(rows, counted_actors, excluded_actors) -> dict:
    """Best known event per signature, judged against counted actors.

    Batch 21: rank 0 requires an actor absent from the
    counted/excluded sets. Batch 22 fixes three ways that burned
    or withheld fresh grants: (1) ``counted_actors`` now means
    counted inside the 30 s organic window only -- a re-buy by
    an actor counted 31 s-5 m ago moves organic and must stay
    fresh-eligible; (2) among an actor's candidate buys the
    latest (rows arrive received_at ascending) carries the
    new-actor rank, not the oldest; (3) an actor with >1 swap
    or both relations in one signature is intra-tx quarantined
    by the gate, so their buy ranks 3, without penalizing a
    different new buyer in the same signature. Provider
    duplicate rows of one event are deduplicated by event
    identity when present. Ordering only, zero extra RPC.
    """
    counted = set(counted_actors or ())
    excluded = set(excluded_actors or ())
    rows = list(rows or ())
    # Dedupe provider copies of the same event.
    deduped = []
    seen_events = set()
    for row in rows:
        try:
            event_index = row["event_index"]
            program_id = row["program_id"]
        except (KeyError, IndexError, TypeError):
            event_index = program_id = None
        if event_index is not None and program_id is not None:
            key = (row["signature"], event_index, program_id,
                   row["actor_wallet"], row["relation"])
            if key in seen_events:
                continue
            seen_events.add(key)
        deduped.append(row)
    # Intra-tx quarantine per (signature, actor).
    swaps = {}
    for row in deduped:
        if row["relation"] in ("bought", "sold"):
            swaps.setdefault(
                (row["signature"], row["actor_wallet"]), []).append(
                    row["relation"])
    quarantined = {
        key for key, relations in swaps.items()
        if len(relations) > 1 or len(set(relations)) > 1}
    # Latest candidate buy per actor carries the new rank.
    last_buy_index = {}
    for index, row in enumerate(deduped):
        if row["relation"] == "bought":
            last_buy_index[row["actor_wallet"]] = index
    best = {}
    for index, row in enumerate(deduped):
        signature = row["signature"]
        relation = row["relation"]
        actor = row["actor_wallet"]
        if (signature, actor) in quarantined:
            candidate = ("sold", False)
        else:
            is_new = (actor not in counted and actor not in excluded
                      and last_buy_index.get(actor) == index)
            candidate = (relation, is_new)
        previous = best.get(signature)
        if (previous is None or hot_decode_yield_rank(candidate)
                < hot_decode_yield_rank(previous)):
            best[signature] = candidate
    return best


async def record_demand_shadow_snapshots(pool, rows) -> None:
    """Persist shadow floor snapshots for hot rows, fail-soft.

    Measurement only (shadow_authorizes=false in DB): answers
    missing-opportunities vs over-strict-filters from data instead
    of guessing. Never feeds gate, ranking or quote.
    """
    try:
        async with pool.acquire() as conn:
            for row in rows:
                organic = row["organic_buyers_30s"]
                unique = row["unique_buyers_5m"]
                # Batch 13: activity buys_m5 is NULL when snapshot
                # liquidity is unknown (bonding-curve pairs), which
                # made every shadow row buys_m5=NULL in production
                # and hid dead-vs-unmeasured. Record the raw
                # snapshot max for measurement; ranking/gate keep
                # the liquidity-proven definition.
                buys = row["buys_m5"]
                if buys is None:
                    try:
                        buys = row["buys_m5_raw"]
                    except (KeyError, IndexError, TypeError):
                        buys = None
                await conn.execute(
                    """INSERT INTO demand_shadow_snapshots
                       (mint,organic_buyers_30s,unique_buyers_5m,buys_m5,
                        floors,demand_is_lower_bound,shadow_authorizes)
                       VALUES($1,$2,$3,$4,$5::jsonb,TRUE,FALSE)
                       ON CONFLICT(mint,observed_at) DO NOTHING""",
                    row["mint"],
                    int(organic) if organic is not None else None,
                    int(unique) if unique is not None else None,
                    int(buys) if buys is not None else None,
                    json.dumps(shadow_floors(
                        int(organic) if organic is not None else None,
                        int(unique) if unique is not None else None
                    )["floors"]))
    except Exception as exc:
        LOG.warning("demand_shadow_snapshot_failed error_type=%s",
                    type(exc).__name__)


def hot_activity_allocation(total: int, primary_meets: bool,
                            secondary_meets: bool | None,
                            *, focus_primary: bool = True) -> tuple[int, int]:
    """Rotating-focus split of the hot decode budget (2026-12-19).

    Total is the caller's cycle budget (7 signatures/15 s offered, 30/min rolling cap since 2026-12-20). The old 4+2 split
    made organic>=8 near-impossible for the primary (8 decodes per
    30 s window at best, before failures) and impossible for the
    secondary (4). The whole budget focuses on one mint (all-or-nothing)
    and the caller rotates the focus every cycle, so each mint in
    deficit gets a full-concentration cycle; when the focus mint
    meets the gate and the other does not, the budget goes to the
    mint still in deficit regardless of rotation. A single hot
    mint takes the whole budget. Always sums to ``total`` (the
    graph-finalization slot still comes out of the same total).
    """
    total = max(0, int(total))
    if secondary_meets is None:
        return total, 0
    if primary_meets and not secondary_meets:
        return 0, total
    if secondary_meets and not primary_meets:
        return total, 0
    return (total, 0) if focus_primary else (0, total)


# Batch 36: graph coverage is judged over every decoded event of
# the mint in the last 5 minutes, so one single-source event keeps
# provider_agreement_coverage_pct below 100 and the decision quote
# is never spent (coverage_cannot_unblock). Finalizing one event
# per cycle could not close a gap of dozens on an active mint.
# Near the demand gate the cycle now reserves up to this many of
# the SAME per-cycle slots for graph finalization; the total, the
# 30/min hot cap and the 40/min/provider ceiling are unchanged.
HOT_GRAPH_FINALIZATION_MAX_SLOTS = 3

# Batch 44: finalization is coverage repair, not freshness work.
# Its transactions are already minutes old and their value is the
# 30-minute graph coverage window, yet the fetch inherited the
# 10 s hot-activity grant-wait deadline -- a freshness budget sized
# for the 30 s organic window. Production 2026-12-26, post-batch
# 43: every getTransaction failure in the window (710/710) was
# rpc_slot_deadline_expired, single-provider graph evidence groups
# aged 7-29 minutes never completed (their missing-provider fetch
# was shed grant-free by the limiter on every attempt), and the
# dominant hot mint's graph coverage sat at 98.71% against the
# exact-100 builder bar while reserved finalization slots
# reported "completed" for attempts that never landed. The repair
# deadline is 30 s: inside the limiter's rank-0 EDF it sorts
# behind every fresh hot buy (deadlines <=26 s) and ahead of the
# background ranks, so it waits out a lull instead of being shed
# at 10 s, and it bounds the hot cycle's gather stall to the
# order of one decode burst. Grant count is unchanged: a served
# finalization spends exactly the one grant its reserved slot
# already accounted for; thresholds, quorum and caps unchanged.
HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS = 30.0


def hot_graph_distinct_candidates(rows, limit: int) -> list:
    """Best-ranked candidate per signature, capped at ``limit``.

    Finalizing a signature decodes its whole transaction, which
    persists every event of that signature, so a second event of
    the same signature in the same batch would spend a second
    grant for coverage the first decode already bought.
    """
    chosen = []
    seen = set()
    for row in rows or ():
        signature = row["signature"]
        if signature in seen:
            continue
        seen.add(signature)
        chosen.append(row)
        if len(chosen) >= max(0, int(limit)):
            break
    return chosen


def hot_graph_reserved_slots(num_candidates: int, *,
                             any_meets: bool,
                             max_proximity: float,
                             primary_fresh: bool,
                             any_rising: bool = False) -> int:
    """Graph-finalization slots reserved inside the cycle total.

    A fresh candidate keeps the historical single reserved slot.
    When a hot mint meets the demand gate or is a near-miss
    (proximity >= HOT_NEAR_MISS_PROXIMITY), coverage is the only
    thing standing between the coincidence and a decision quote,
    so up to HOT_GRAPH_FINALIZATION_MAX_SLOTS slots are reserved.
    Batch 44: a mint whose demand is RISING toward the gate
    (any_rising, see hot_demand_rising) reserves the same full
    batch, so preparation completes during the climb instead of
    starting at the crossing. Stale candidates with no demand
    reserve nothing; the caller still finalizes them from truly
    unused budget. Allocation only: thresholds, quorum and caps
    unchanged.
    """
    if num_candidates <= 0:
        return 0
    if (any_meets or any_rising
            or max_proximity >= HOT_NEAR_MISS_PROXIMITY):
        return min(num_candidates, HOT_GRAPH_FINALIZATION_MAX_SLOTS)
    return 1 if primary_fresh else 0


def merge_signature_pages(pages, *, cutoff: float) -> list[tuple[str, int, float]]:
    """Merge A/B getSignaturesForAddress pages, fail-closed.

    Dedup by signature. A signature is excluded when any reporting
    page marks it failed, lacks a usable blockTime (recency cannot
    be proven), is older than the cutoff, or the pages disagree on
    its slot. One page failing entirely is handled by the caller:
    the surviving page still discovers, decode still requires the
    dual A/B views. Returns (signature, slot, block_time): the
    blockTime is preserved (2026-12-19) so the caller can bound
    decode age inside the 30 s organic window; when pages report
    different blockTimes for one signature the oldest is kept, so
    age is never understated.
    """
    merged: dict[str, tuple[int, float]] = {}
    excluded: set[str] = set()
    for page in pages:
        if not isinstance(page, list):
            continue
        for item in page:
            if not isinstance(item, dict):
                continue
            signature, slot = item.get("signature"), item.get("slot")
            if not isinstance(signature, str) or not isinstance(slot, int) \
                    or isinstance(slot, bool):
                continue
            block_time = item.get("blockTime")
            if item.get("err") is not None \
                    or not isinstance(block_time, (int, float)) \
                    or isinstance(block_time, bool) \
                    or block_time < cutoff:
                excluded.add(signature)
                merged.pop(signature, None)
                continue
            previous = merged.get(signature)
            if previous is not None and previous[0] != slot:
                excluded.add(signature)
                merged.pop(signature, None)
                continue
            if signature not in excluded:
                merged[signature] = (
                    slot,
                    min(float(block_time), previous[1])
                    if previous is not None else float(block_time))
    return [(sig, slot, bt) for sig, (slot, bt) in merged.items()
            if sig not in excluded]


async def _hot_graph_finalization_candidate(pool, mints, provider_ids,
                                            limit: int = 1):
    """Recent hot-mint events missing exactly one A/B source.

    Batch 45: the anchor is the present provider's persisted
    decoded source row itself, not a raw payload. Groups whose
    present side was decoded from a stream (no raw row at all)
    or whose retained payload was already pruned to NULL blocked
    coverage exactly like raw-anchored groups, yet were invisible
    here, so finalization found zero candidates while coverage
    sat below 100. The decoded source row is the evidence the
    builder counts, and finalization still spends RPC solely on
    the missing provider (its own raw stub + decode via the
    normal limiter path). Terminal missing-provider rows are
    excluded (they can never start a decode). Batch 36: returns
    up to ``limit`` candidates with distinct signatures (best
    ranked first); the historical default stays one.
    """
    if not mints or len(provider_ids) != 2:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT de.signature,de.slot,de.program_id,de.mint,
                      de.event_index,
                      de.relation,
                      COALESCE(de.observed_at,de.received_at)
                        AS event_observed_at,
                      present.provider_id AS present_provider_id,
                      missing.provider_id AS missing_provider_id
               FROM collector_decoded_events de
               JOIN unnest($2::text[]) AS present(provider_id)
                 ON EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=de.signature
                              AND s.event_index=de.event_index
                              AND s.program_id=de.program_id
                              AND s.provider_id=present.provider_id
                              AND s.slot=de.slot AND s.mint=de.mint
                              AND s.actor_wallet=de.actor_wallet
                              AND s.relation=de.relation)
               JOIN unnest($2::text[]) AS missing(provider_id)
                 ON missing.provider_id<>present.provider_id
                AND NOT EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=de.signature
                              AND s.event_index=de.event_index
                              AND s.program_id=de.program_id
                              AND s.provider_id=missing.provider_id
                              AND s.slot=de.slot AND s.mint=de.mint
                              AND s.actor_wallet=de.actor_wallet
                              AND s.relation=de.relation)
               LEFT JOIN collector_raw_notifications raw_missing
                 ON raw_missing.provider_id=missing.provider_id
                AND raw_missing.signature=de.signature
                AND raw_missing.program_id=de.program_id
               WHERE de.mint=ANY($1::text[])
                 -- Batch 9: the reserved graph slot must serve
                 -- demand: only bought/sold inside the 5 m unique
                 -- window can move organic/unique; a 29 min sell
                 -- permanently cut the focus batch 7->6.
                 -- Batch 21: coverage is judged over 30 m, so a
                 -- mono-provider event aged 6-30 m poisoned the
                 -- graph with no repair path. Candidates now span
                 -- 30 m, ordered by marginal value (fresh buy,
                 -- fresh sell, then older buys/sells); the caller
                 -- only reserves the slot for >5 m candidates when
                 -- demand already meets the gate or budget is
                 -- otherwise unused, so focus is never cut for
                 -- stale graph repair.
                 AND de.relation IN ('bought','sold')
                 AND COALESCE(de.observed_at,de.received_at)
                       >= now()-interval '30 minutes'
                 AND (raw_missing.id IS NULL
                      OR (raw_missing.decode_status IN
                            ('pending','transaction_unavailable')
                          AND raw_missing.decode_attempts<20
                          AND NOT raw_missing.retry_exhausted))
               ORDER BY
                 CASE WHEN de.relation='bought'
                           AND COALESCE(de.observed_at,de.received_at)
                               >= now()-interval '30 seconds' THEN 0
                      WHEN de.relation='bought'
                           AND COALESCE(de.observed_at,de.received_at)
                               >= now()-interval '5 minutes' THEN 1
                      WHEN de.relation='sold'
                           AND COALESCE(de.observed_at,de.received_at)
                               >= now()-interval '5 minutes' THEN 2
                      WHEN de.relation='bought' THEN 3
                      ELSE 4 END,
                 COALESCE(de.observed_at,de.received_at) DESC
               LIMIT $3""",
            list(mints), list(provider_ids),
            max(1, int(limit)) * 2)
    return hot_graph_distinct_candidates(rows, limit)


async def _hot_graph_finalize_one(pool, session, provider_map, registry,
                                  candidate) -> bool:
    """Decode one graph-incomplete signature via its missing provider.

    Bounded by the shared limiter (caller hot_activity_decode, so
    it counts inside the 30/min hot cap and the cycle total).
    """
    if candidate is None:
        return False
    with _active_decode_signature(str(candidate["signature"])):
        return await _hot_graph_finalize_registered(
            pool, session, provider_map, registry, candidate)


async def _hot_graph_finalize_registered(pool, session, provider_map,
                                         registry, candidate) -> bool:
    missing_id = candidate["missing_provider_id"]
    missing = provider_map[missing_id]
    async with pool.acquire() as conn:
        raw_id = await conn.fetchval(
            """INSERT INTO collector_raw_notifications
               (provider_id,signature,slot,program_id,raw_payload,
                decode_status,last_decode_attempt_at)
               VALUES($1,$2,$3,$4,$5::jsonb,'pending',now())
               ON CONFLICT(provider_id,signature,program_id)
               DO UPDATE SET slot=EXCLUDED.slot
               RETURNING id""",
            missing_id, candidate["signature"], candidate["slot"],
            candidate["program_id"],
            json.dumps({"source": "hot_graph_finalization",
                        "mint": candidate["mint"]}))
    result = await decode_and_persist(
        pool, session, missing, int(raw_id), candidate["signature"],
        int(candidate["slot"]), datetime.now(timezone.utc), registry,
        provider_map, caller="hot_activity_decode",
        only_provider_ids={missing_id},
        deadline_seconds=HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS)
    if result == "lease_held":
        # Another producer is decoding this signature; that decode
        # is the finalization, this attempt spent nothing.
        LOG.info("hot_graph_finalization_lease_held mint=%s "
                 "missing_provider=%s",
                 candidate["mint"][:8], missing_id)
        return False
    # Batch 44: "attempted" is not "finalized". When the missing
    # provider's fetch was shed by the limiter (deadline expiry) or
    # returned nothing, no source row exists for the candidate
    # event and coverage did not move; reporting True spent the
    # reserved slot's budget on a grant-free expiry and hid the
    # failure behind the batch's completed count. Verify the
    # exact event source landed and report False otherwise, so
    # the caller returns the slot's unused budget to the other
    # mint in the same cycle.
    async with pool.acquire() as conn:
        completed = await conn.fetchval(
            """SELECT EXISTS (SELECT 1
               FROM collector_decoded_event_sources
               WHERE signature=$1 AND event_index=$2
                 AND program_id=$3 AND provider_id=$4)""",
            candidate["signature"], int(candidate["event_index"]),
            candidate["program_id"], missing_id)
    if not completed:
        LOG.info("hot_graph_finalization_incomplete mint=%s "
                 "missing_provider=%s",
                 candidate["mint"][:8], missing_id)
        return False
    LOG.info("hot_graph_finalization mint=%s missing_provider=%s",
             candidate["mint"][:8], missing_id)
    return True


async def _hot_shadow_candidate(pool, exclude_mints):
    """Near-gate mint outside the hot set for unused budget only.

    Batch 25: the two hot slots are quotability-ranked, so a
    mature/complete mint with proven demand (unique>=12 or
    buys_m5>=120) can wait outside while both hot mints are dead
    and the whole 30/min hot budget idles. The shadow candidate
    never displaces a hot mint: the caller only spends budget
    both hot mints left unused. Allocation only; entry gates,
    quorum and quotas unchanged.

    Batch 27: a proven-impossible mint (known-nonquotable venue
    or known-irrecoverable trait, the router's tier-4 set) must
    not burn the shadow budget either, and quotable /
    coverage-complete mints rank ahead of merely active ones:
    decode spent on a mint that can never validate is the same
    waste in shadow as in the hot set.
    """
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            f"""SELECT q.mint,q.unique_buyers_5m,
                      (SELECT MAX(ms.buys_m5)
                       FROM collector_market_snapshots ms
                       WHERE ms.token_mint=q.mint
                         AND ms.target_is_base=TRUE
                         AND ms.observed_at
                             >= now()-interval '10 minutes'
                         AND ms.observed_at <= now()) AS buys_m5_raw
               FROM paper_candidate_queue q
               JOIN token_launches l ON l.mint=q.mint
                 AND l.completeness='complete'
                 AND l.created_slot IS NOT NULL
                 AND l.created_at IS NOT NULL
               WHERE q.candidate_state='awaiting_evidence'
                 AND NOT {KNOWN_NONQUOTABLE_EXISTS_SQL}
                 AND NOT {KNOWN_IRRECOVERABLE_SQL}
                 AND NOT (q.mint = ANY($1::text[]))
                 AND q.last_seen_at >= now()-interval '10 minutes'
                 AND (q.candles_1m_count >= 29
                      OR l.created_at
                         <= now()-interval '35 minutes')
                 AND (q.unique_buyers_5m >= 12
                      OR COALESCE((SELECT MAX(ms.buys_m5)
                       FROM collector_market_snapshots ms
                       WHERE ms.token_mint=q.mint
                         AND ms.target_is_base=TRUE
                         AND ms.observed_at
                             >= now()-interval '10 minutes'
                         AND ms.observed_at <= now()),0) >= 120)
               ORDER BY {QUOTABLE_EXISTS_SQL} DESC,
                        {COVERAGE_COMPLETE_EXISTS_SQL} DESC,
                        (q.unique_buyers_5m >= 20) DESC,
                        buys_m5_raw DESC NULLS LAST,
                        q.unique_buyers_5m DESC,
                        q.last_seen_at DESC, q.mint
               LIMIT 1""",
            list(exclude_mints or []))


async def hot_activity_loop(pool, session, providers, registry) -> None:
    """Decode recent trades of both hot mints, directed by signature.

    Generic decode sampling over ~850 pending signatures/min/provider
    almost never hits 20 buys of the same hot mint in 5 min, so
    unique_buyers_5m stayed 0 while buys_m5 was in the hundreds
    (2026-12-18). Concentrating the cycle budget on the
    primary made organic>=8 reachable but starved the secondary
    hot mint entirely (2026-12-19): the loop reads LIMIT 2 and
    focuses the same total on one mint per cycle (all-or-nothing, rotating
    focus; see hot_activity_allocation), discovers signatures
    from BOTH providers' pages in parallel,
    and reserves one slot of the same total for directed graph
    finalization when a hot event lacks one A/B source. Cap stays
    30/min inside the existing 40/min/provider ceiling; evidence
    and thresholds unchanged.
    """
    if len(providers) != 2:
        raise RuntimeError("hot_activity_requires_provider_pair")
    provider_map = {p.provider_id: p for p in providers}
    LOG.info("hot_activity_started poll_seconds=%s per_cycle=%s",
             HOT_ACTIVITY_POLL_SECONDS, HOT_ACTIVITY_SIGNATURES_PER_CYCLE)
    # Focus mint (all-or-nothing): rotates every cycle with two
    # hot mints; a focus mint leaving the set resets to the top row.
    focus_mint = None
    focus_cycles = 0
    # Batch 44 anticipation: last demand sample per hot mint,
    # mint -> (monotonic_ts, (organic, unique)); the slope between
    # consecutive samples drives the rising reservation below.
    demand_samples = {}
    while True:
        cycle_started = time.monotonic()
        cycle_attempts = 0
        cycle_unused = 0
        try:
            async with pool.acquire() as conn:
                # Same proven-activity definition as the router
                # (latest snapshot window): a 10-minute-old spike
                # must not monopolise hot decode (audit 2026-12-19).
                # Organic uses the envelope's dual-source definition.
                # Demand counts are gate-identical (2026-12-23
                # batch 3): creator/related/wash excluded via the
                # shared lateral, NULL when the related set is
                # unknown. The raw counts let a mint hold decode
                # focus on demand the gate counted as zero.
                provider_ids = list(provider_map)
                rows = await conn.fetch(
                    f"""SELECT q.mint,
                              {ACTIVITY_BUYS_M5_SQL} AS buys_m5,
                              (SELECT MAX(ms.buys_m5)
                               FROM collector_market_snapshots ms
                               WHERE ms.token_mint=q.mint
                                 AND ms.target_is_base=TRUE
                                 AND ms.observed_at
                                     >= now()-interval '10 minutes'
                                 AND ms.observed_at <= now())
                                AS buys_m5_raw,
                              flow.unique_buyers_5m AS unique_buyers_5m,
                              flow.organic_buyers_30s AS organic_buyers_30s
                       FROM paper_candidate_queue q
                       LEFT JOIN token_launches l ON l.mint=q.mint
                       JOIN LATERAL {demand_flow_lateral_sql(
                           'q.mint', 'l.creator', '$1', '$2')}
                         flow ON TRUE
                       WHERE q.candidate_state='awaiting_engine_input'
                       ORDER BY buys_m5 DESC NULLS LAST,
                                unique_buyers_5m DESC NULLS LAST,
                                q.hot_since_at NULLS LAST, q.mint LIMIT 2""",
                    provider_ids[0], provider_ids[1])
            if rows:
                mints = [row["mint"] for row in rows]
                # Batch 36: fetch a batch of finalization
                # candidates; how many slots they reserve is
                # decided below once demand is known.
                graph_candidates = await _hot_graph_finalization_candidate(
                    pool, mints, list(provider_map),
                    limit=HOT_GRAPH_FINALIZATION_MAX_SLOTS)
                graph_candidate = (graph_candidates[0]
                                   if graph_candidates else None)
                meets = [hot_activity_meets_gate(
                    int(row["organic_buyers_30s"] or 0),
                    int(row["unique_buyers_5m"] or 0)) for row in rows]
                # Batch 21 graph reservation: a >5 m candidate
                # only reserves a slot when demand already meets
                # the gate; otherwise it may still run below on
                # budget the activity cycle did not use. Fresh
                # (<=5 m) candidates keep the reserved slot.
                graph_age_seconds = None
                if graph_candidate is not None:
                    observed = graph_candidate["event_observed_at"]
                    if observed is not None:
                        if observed.tzinfo is None:
                            observed = observed.replace(
                                tzinfo=timezone.utc)
                        graph_age_seconds = (
                            datetime.now(timezone.utc)
                            - observed).total_seconds()
                # Batch 44 anticipation: demand slope between
                # this cycle's sample and the previous one, per
                # mint. A rising mint near the gate is prepared
                # during the climb (full finalization batch), so
                # at the first valid crossing the graph leg is
                # already complete instead of starting then.
                sample_now = time.monotonic()
                rising_flags = []
                for row in rows:
                    current_sample = (
                        int(row["organic_buyers_30s"] or 0),
                        int(row["unique_buyers_5m"] or 0))
                    previous_sample = demand_samples.get(row["mint"])
                    rising_flags.append(hot_demand_rising(
                        previous_sample[1] if previous_sample else None,
                        current_sample,
                        (sample_now - previous_sample[0])
                        if previous_sample else 0.0))
                    demand_samples[row["mint"]] = (
                        sample_now, current_sample)
                demand_samples = {
                    mint: sample for mint, sample
                    in demand_samples.items()
                    if sample_now - sample[0] <= 300}
                # Batch 36: near the gate, coverage completion
                # reserves up to HOT_GRAPH_FINALIZATION_MAX_SLOTS
                # of the same cycle total instead of one, because
                # a single single-source event keeps coverage
                # below 100 and the decision quote unspent while
                # the 30 s organic window decays.
                graph_reserved_count = hot_graph_reserved_slots(
                    len(graph_candidates),
                    any_meets=any(meets),
                    max_proximity=max(hot_gate_proximity(
                        int(row["organic_buyers_30s"] or 0),
                        int(row["unique_buyers_5m"] or 0))
                        for row in rows),
                    primary_fresh=(graph_age_seconds is None
                                   or graph_age_seconds <= 300),
                    any_rising=hot_rising_reserve_trigger(
                        [hot_gate_proximity(
                            int(row["organic_buyers_30s"] or 0),
                            int(row["unique_buyers_5m"] or 0))
                         for row in rows], rising_flags))
                graph_reserved = graph_reserved_count > 0
                graph_batch = graph_candidates[:graph_reserved_count]
                # Graph slots inside the same total budget.
                activity_total = (HOT_ACTIVITY_SIGNATURES_PER_CYCLE
                                  - graph_reserved_count)
                if focus_mint not in mints:
                    focus_mint = mints[0]
                    focus_cycles = 0
                # Near-miss sticky focus (2026-12-20): a mint close
                # to the unchanged demand gate keeps the whole
                # decode budget across cycles until it meets the
                # gate or decays, instead of blind rotation letting
                # its 30 s organic window expire.
                proximities = [hot_gate_proximity(
                    int(row["organic_buyers_30s"] or 0),
                    int(row["unique_buyers_5m"] or 0)) for row in rows]
                focus_mint = mints[hot_demand_focus_index(
                    [(int(row["organic_buyers_30s"] or 0),
                      int(row["unique_buyers_5m"] or 0)) for row in rows],
                    mints.index(focus_mint))]
                await record_demand_shadow_snapshots(pool, rows)
                allocation = hot_activity_allocation(
                    activity_total, meets[0],
                    meets[1] if len(rows) > 1 else None,
                    focus_primary=(focus_mint == mints[0]))
                # Batch 21 intra-cycle failover: production
                # 53.6% of hot cycles were empty (focus mint dead,
                # no candidates) while the other mint received 0
                # and the loop slept the full poll, decaying its
                # 30 s organic window. The focus cycle now runs
                # first (graph finalization in parallel when
                # reserved); any unused budget -- empty focus or
                # fresh+backfill caps leaving slots idle -- goes
                # to the other mint in the same cycle. Same total,
                # same 30/min cap, thresholds unchanged.
                focus_index = next(
                    (i for i, budget in enumerate(allocation)
                     if budget > 0), 0)
                focus_row = rows[focus_index]
                jobs = [_hot_activity_cycle(
                    pool, session, providers, provider_map,
                    registry, focus_row["mint"],
                    signatures_per_cycle=allocation[focus_index],
                    organic_deficit=(
                        int(focus_row["organic_buyers_30s"] or 0)
                        < HOT_ACTIVITY_ORGANIC_MIN),
                    unique_deficit=(
                        int(focus_row["unique_buyers_5m"] or 0)
                        < HOT_ACTIVITY_UNIQUE_MIN),
                    activity_buys_m5=focus_row["buys_m5_raw"],
                    organic_buyers_30s=int(
                        focus_row["organic_buyers_30s"] or 0),
                    unique_buyers_5m=int(
                        focus_row["unique_buyers_5m"] or 0))]
                if graph_reserved:
                    for candidate in graph_batch:
                        jobs.append(_hot_graph_finalize_one(
                            pool, session, provider_map, registry,
                            candidate))
                results = await asyncio.gather(
                    *jobs, return_exceptions=True)
                for result in results:
                    if isinstance(result, Exception) \
                            and not isinstance(
                                result, asyncio.CancelledError):
                        LOG.warning(
                            "hot_activity_job_failed error_type=%s",
                            type(result).__name__)
                focus_result = results[0] if results else None
                focus_attempts = (
                    int(focus_result.get("decoded_attempts") or 0)
                    if isinstance(focus_result, dict) else 0)
                total_attempts = focus_attempts
                unused = activity_total - focus_attempts
                # Reserved graph slots that finalized nothing
                # (lease_held) return to the other mint.
                graph_completed = 0
                if graph_reserved and len(results) > 1:
                    graph_completed = sum(
                        1 for result in results[1:]
                        if result is True)
                    unused += graph_reserved_count - graph_completed
                    total_attempts += graph_completed
                    if graph_batch:
                        LOG.info(
                            "hot_graph_finalization_batch candidates=%d "
                            "reserved=%d completed=%d",
                            len(graph_candidates),
                            graph_reserved_count, graph_completed)
                if len(rows) > 1 and unused > 0:
                    other_index = 1 - focus_index
                    other_row = rows[other_index]
                    try:
                        other_result = await _hot_activity_cycle(
                            pool, session, providers, provider_map,
                            registry, other_row["mint"],
                            signatures_per_cycle=unused,
                            organic_deficit=(
                                int(other_row["organic_buyers_30s"]
                                    or 0)
                                < HOT_ACTIVITY_ORGANIC_MIN),
                            unique_deficit=(
                                int(other_row["unique_buyers_5m"]
                                    or 0)
                                < HOT_ACTIVITY_UNIQUE_MIN),
                            activity_buys_m5=other_row["buys_m5_raw"],
                            organic_buyers_30s=int(
                                other_row["organic_buyers_30s"] or 0),
                            unique_buyers_5m=int(
                                other_row["unique_buyers_5m"] or 0))
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        LOG.warning(
                            "hot_activity_job_failed error_type=%s",
                            type(exc).__name__)
                        other_result = None
                    other_attempts = (
                        int(other_result.get("decoded_attempts") or 0)
                        if isinstance(other_result, dict) else 0)
                    total_attempts += other_attempts
                    unused -= other_attempts
                    if focus_attempts == 0 and other_attempts > 0:
                        LOG.info(
                            "hot_activity_failover from=%s to=%s "
                            "budget=%d attempts=%d",
                            focus_row["mint"][:8],
                            other_row["mint"][:8],
                            activity_total, other_attempts)
                # Surplus graph repair (batch 21): unreserved
                # candidates run only on truly unused budget.
                # Batch 36: up to the unused count, not just one.
                if (graph_candidates and not graph_reserved
                        and unused > 0):
                    try:
                        surplus = await asyncio.gather(*[
                            _hot_graph_finalize_one(
                                pool, session, provider_map, registry,
                                candidate)
                            for candidate
                            in graph_candidates[:unused]],
                            return_exceptions=True)
                        unused -= sum(
                            1 for result in surplus if result is True)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        LOG.warning(
                            "hot_activity_job_failed error_type=%s",
                            type(exc).__name__)
                # Batch 25 shadow near-gate: budget both hot
                # mints left unused goes to a mature/complete
                # demand-proven mint outside the hot set instead
                # of idling while quotable-but-dead mints hold
                # the slots. Same total/cap; never displaces hot.
                if unused > 0:
                    try:
                        shadow = await _hot_shadow_candidate(
                            pool, mints)
                        if shadow is not None:
                            shadow_result = await _hot_activity_cycle(
                                pool, session, providers, provider_map,
                                registry, shadow["mint"],
                                signatures_per_cycle=unused,
                                organic_deficit=True,
                                unique_deficit=(
                                    int(shadow["unique_buyers_5m"]
                                        or 0)
                                    < HOT_ACTIVITY_UNIQUE_MIN),
                                activity_buys_m5=shadow["buys_m5_raw"],
                                organic_buyers_30s=0,
                                unique_buyers_5m=int(
                                    shadow["unique_buyers_5m"] or 0))
                            shadow_attempts = int(
                                shadow_result.get("decoded_attempts")
                                or 0) if isinstance(
                                    shadow_result, dict) else 0
                            if shadow_attempts:
                                LOG.info(
                                    "hot_activity_shadow mint=%s "
                                    "budget=%d attempts=%d",
                                    shadow["mint"][:8], unused,
                                    shadow_attempts)
                            total_attempts += shadow_attempts
                            unused -= shadow_attempts
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        LOG.warning(
                            "hot_activity_job_failed error_type=%s",
                            type(exc).__name__)
                cycle_attempts = total_attempts
                cycle_unused = max(0, unused)
                # Dwell two productive cycles before rotating
                # (batch 10; batch 21: empty cycles do not count
                # as dwell and hand focus to the other mint at
                # once instead of burning a second dead cycle).
                if focus_attempts > 0:
                    focus_cycles += 1
                    if len(mints) > 1 and focus_cycles >= 2 and not any(
                            HOT_NEAR_MISS_PROXIMITY <= p < 1.0
                            for p in proximities):
                        focus_mint = (mints[1]
                                      if focus_mint == mints[0]
                                      else mints[0])
                        focus_cycles = 0
                elif len(mints) > 1:
                    focus_mint = (mints[1] if focus_row["mint"] == mints[0]
                                  else mints[0])
                    focus_cycles = 0
            else:
                shadow = await _hot_shadow_candidate(pool, [])
                if shadow is not None:
                    shadow_result = await _hot_activity_cycle(
                        pool, session, providers, provider_map,
                        registry, shadow["mint"],
                        signatures_per_cycle=(
                            HOT_ACTIVITY_SIGNATURES_PER_CYCLE),
                        organic_deficit=True,
                        unique_deficit=(
                            int(shadow["unique_buyers_5m"] or 0)
                            < HOT_ACTIVITY_UNIQUE_MIN),
                        activity_buys_m5=shadow["buys_m5_raw"],
                        organic_buyers_30s=0,
                        unique_buyers_5m=int(
                            shadow["unique_buyers_5m"] or 0))
                    cycle_attempts = int(
                        shadow_result.get("decoded_attempts") or 0
                    ) if isinstance(shadow_result, dict) else 0
                    cycle_unused = max(
                        0, HOT_ACTIVITY_SIGNATURES_PER_CYCLE
                        - cycle_attempts)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("hot_activity_cycle_failed error_type=%s",
                        type(exc).__name__)
        # Batch 21: an all-empty cycle does not sleep the full
        # poll (that decayed the live mint's organic window);
        # a 5 s floor still bounds page/RPC pressure and the
        # limiter caps bind regardless.
        # Batch 25: a productive cycle that left budget unused
        # (fresh admission/backfill caps) retries in 10 s instead
        # of sleeping the full 15 s poll: ~3 pages/min/provider,
        # still under the 4/min cap, and the limiter binds the
        # 30/min hot cap regardless.
        if cycle_attempts <= 0:
            period = min(5.0, HOT_ACTIVITY_POLL_SECONDS)
        elif cycle_unused > 0:
            period = min(10.0, HOT_ACTIVITY_POLL_SECONDS)
        else:
            period = HOT_ACTIVITY_POLL_SECONDS
        await asyncio.sleep(max(
            0.0, period - (time.monotonic() - cycle_started)))


async def _hot_signature_page(session, provider, mint):
    """One provider's signature page; None on any failure (named log)."""
    # Batch 11: 6 s deadline inside the limiter (was a 45 s
    # external wait_for): a page granted after the 30 s organic
    # window is dead evidence that still burns the cycle and a
    # grant. Expired waiters drop without consuming.
    await _wait_for_provider_slot(
        provider.provider_id, priority="decode",
        caller="hot_activity_signatures", deadline_seconds=6.0)
    headers = (
        {"Authorization": f"Bearer {provider.bearer_token}"}
        if provider.bearer_token else None)
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getSignaturesForAddress",
        "params": [mint, {"limit": 200, "commitment": COMMITMENT}],
    }
    async with session.post(
            provider.http_url, json=request, headers=headers,
            timeout=aiohttp.ClientTimeout(
                total=LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS)) as response:
        if response.status == 429:
            _record_provider_rate_limit(
                provider.provider_id, response.headers.get("Retry-After"))
            LOG.warning("hot_activity_rate_limited provider=%s mint=%s",
                        provider.provider_id, mint[:8])
            return None
        if response.status >= 400:
            LOG.warning("hot_activity_http_%s provider=%s mint=%s",
                        response.status, provider.provider_id, mint[:8])
            return None
        body = await response.json(content_type=None)
    page = body.get("result") if isinstance(body, dict) else None
    return page if isinstance(page, list) else None


# In organic deficit only signatures at most this old can still
# count toward organic_buyers_30s once decoded; older grants are
# wasted on the 5 m count generic decode already samples.
HOT_ACTIVITY_DEFICIT_MAX_AGE_SECONDS = 25

# Realistic hot-decode latency model (batch 16): production cycles
# decoded 7 signatures in 14-27 s, so the batch-9 admission model
# (1.5 s/grant + 2 s margin) admitted buys that persisted after
# the 30 s organic window had already expired, displacing fresher
# signatures that could still have counted. Admit a deficit buy
# only if it can persist inside the window at 2.5 s per queued
# grant plus a 4 s margin. Allocation only: organic >=8 /
# unique >=20 and the 30/min hot cap are unchanged, and slots the
# fresh tranche cannot use still backfill unique-5m stock.
HOT_ACTIVITY_DECODE_SECONDS_PER_GRANT = 2.5
HOT_ACTIVITY_DECODE_MARGIN_SECONDS = 4.0


def hot_deficit_admits(age_seconds: float, position: int,
                       candidate_grant_cost: int = 2) -> bool:
    """Can the buy persist inside 30 s?

    Batch 25: ``position`` counts effective grant slots already
    queued, not signatures. A dual-prehydrated signature costs
    no provider grant and must not be rejected behind a full
    tranche; a one-provider prehydration still occupies one
    pacing slot on the missing provider. Allocation only.
    """
    if candidate_grant_cost <= 0:
        # No provider grant: queued grants do not pace it.
        return (age_seconds
                + HOT_ACTIVITY_DECODE_MARGIN_SECONDS) < 30.0
    return (age_seconds
            + (position + 1)
            * HOT_ACTIVITY_DECODE_SECONDS_PER_GRANT
            + HOT_ACTIVITY_DECODE_MARGIN_SECONDS) < 30.0


# Batch 17: in organic deficit the fresh tranche only spends
# grants on signatures that can move the counts (rank 0 new-actor
# buy, rank 1 unknown). Known duplicate buys (2) and sells (3)
# move neither organic nor unique; ordering alone still admitted
# them whenever rank 0/1 did not fill the cycle, burning the
# 30/min cap and stretching the cycle past the 15 s poll. They
# stay eligible via capped backfill once older than 25 s and in
# the non-deficit branch. Backfill in deficit is capped at 2:
# filling to 7 with 25-270 s signatures cannot raise organic and
# only delays the next fresh cycle. Gates 8/20 unchanged.
HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK = 1
HOT_ACTIVITY_DEFICIT_BACKFILL_MAX = 2


def hot_decode_deadline_seconds(age_seconds: float,
                                organic_deficit: bool) -> float:
    """Age-derived grant-wait deadline for a hot signature.

    Batch 17 EDF: the fixed 10 s deadline ignored age, so a buy
    with 6 s of organic window left queued FIFO behind fresher
    ones and expired in the limiter. Fresh deficit buys get the
    time left in the 30 s window minus the persist margin
    (floored at 3 s); backfill stock (unique-5m only) gets 20 s
    so EDF always serves fresh first.

    Batch 24: no 10 s cap on the fresh tranche. At the 1.5 s
    provider pacing the 8th dual grant cannot land before
    ~10.5-12 s, so the cap killed exactly the waiters the
    batch-23 burst (10/cycle) admitted and flattened every
    fresh deadline to the same absolute instant (EDF -> FIFO).
    Uncapped, the deadline is block_time+26 s for the whole
    tranche: true EDF, expiry 4 s before the organic window
    closes. Caps 30/min hot and 40/min/provider unchanged.
    """
    if not organic_deficit:
        return 10.0
    if age_seconds > HOT_ACTIVITY_DEFICIT_MAX_AGE_SECONDS:
        return 20.0
    return max(3.0, 30.0 - age_seconds
               - HOT_ACTIVITY_DECODE_MARGIN_SECONDS)


# Batch 24: alternate the signature-page provider per mint.
# Pages are hard-capped at 4/min/provider; fetching both pages
# every cycle (batch 19) exhausted the cap in two cycles and
# the 5 s empty-cycle poll then dropped ~2/3 of page attempts
# at their 6 s deadline (production 2026-12-24: 1,011
# no_usable_page of 1,737 hot cycles). One page per cycle,
# alternating provider, halves page grants inside the same
# cap and keeps both indexes in rotation; the peer page is
# still fetched when the primary fails. Decode stays dual.
_HOT_SIGNATURE_PAGE_TURN: dict[str, int] = {}
# Batch 25 dead-mint page economy: production hot set was held by
# quotable-but-dead mints; 91% of cycles were no_candidates_270s
# and the 5 s empty poll burned the 4/min/provider page cap on
# mints with no activity, starving the live mint's page. After a
# proven-dead page (no candidates, buys<40, organic/unique 0)
# the mint's next page waits 60 s; a snapshot surge (buys>=40 or
# any proven demand) rearms immediately. Allocation only.
_HOT_PAGE_COOLDOWN_UNTIL: dict[str, float] = {}
HOT_PAGE_DEAD_COOLDOWN_SECONDS = 60.0


async def _record_hot_cycle_empty(pool, mint, reason, discovered) -> None:
    """Measurable empty hot cycle (batch 13).

    Production hot_decode_grants stayed 0 with no log line: the
    cycle returned silently before todo, so dead mint, page
    failure and all-decoded were indistinguishable. Acceptance
    event only (no RPC, no gate change); fail-soft inside
    record_acceptance_event.
    """
    LOG.debug("hot_activity_empty mint=%s reason=%s discovered=%d",
              mint[:8], reason, discovered)
    from .acceptance import record_acceptance_event
    await record_acceptance_event(
        pool, kind="hot_activity_cycle", mint=mint,
        source="hot_activity", outcome="empty",
        detail={"reason": reason, "discovered": discovered,
                "decoded_attempts": 0, "failed": 0})


async def _hot_activity_cycle(pool, session, providers, provider_map,
                              registry, mint,
                              signatures_per_cycle=None,
                              organic_deficit: bool = False,
                              unique_deficit: bool = True,
                              activity_buys_m5=None,
                              organic_buyers_30s: int = 0,
                              unique_buyers_5m: int = 0) -> dict:
    """One focused decode cycle; returns attempts for failover.

    Batch 21: the loop needs decoded_attempts to hand unused
    budget to the other hot mint in the same cycle.
    """
    if signatures_per_cycle is None:
        signatures_per_cycle = HOT_ACTIVITY_SIGNATURES_PER_CYCLE
    if signatures_per_cycle <= 0:
        return {"decoded_attempts": 0, "discovered": 0,
                "reason": "zero_budget"}
    cycle_started = time.monotonic()
    resolver = providers[1]
    grant_started = time.monotonic()
    # Batch 24: one signature page per cycle, alternating
    # provider (see _HOT_SIGNATURE_PAGE_TURN); peer page only
    # when the primary fails, so a single-feed outage still
    # discovers while the 4/min/provider page cap lasts twice
    # as many cycles.
    turn = _HOT_SIGNATURE_PAGE_TURN.get(mint, 0)
    _HOT_SIGNATURE_PAGE_TURN[mint] = turn + 1
    if len(_HOT_SIGNATURE_PAGE_TURN) > 512:
        _HOT_SIGNATURE_PAGE_TURN.clear()
        _HOT_SIGNATURE_PAGE_TURN[mint] = turn + 1
    # Batch 25 dead-mint page cooldown (see
    # _HOT_PAGE_COOLDOWN_UNTIL): proven-dead pages stop burning
    # the 4/min/provider cap; any demand surge rearms at once.
    surge = ((activity_buys_m5 is not None
              and int(activity_buys_m5) >= 40)
             or organic_buyers_30s > 0 or unique_buyers_5m > 0)
    if (not surge
            and _HOT_PAGE_COOLDOWN_UNTIL.get(mint, 0.0)
            > time.monotonic()):
        await _record_hot_cycle_empty(
            pool, mint, "page_cooldown_dead", 0)
        return {"decoded_attempts": 0, "discovered": 0,
                "reason": "page_cooldown_dead"}
    primary = providers[turn % len(providers)]
    # Batch 25: a page deadline expiry (TimeoutError from the
    # limiter) previously propagated as job_failed and never
    # tried the peer provider, whose page cap is separate.
    try:
        page = await _hot_signature_page(session, primary, mint)
    except asyncio.CancelledError:
        raise
    except Exception:
        page = None
    pages = [page]
    if not isinstance(page, list) and len(providers) > 1:
        peer = providers[(turn + 1) % len(providers)]
        try:
            pages.append(
                await _hot_signature_page(session, peer, mint))
        except asyncio.CancelledError:
            raise
        except Exception:
            pages.append(None)
    grant_wait_ms = int((time.monotonic() - grant_started) * 1000)
    http_ms = grant_wait_ms
    usable_pages = [page for page in pages if isinstance(page, list)]
    if not usable_pages:
        await _record_hot_cycle_empty(pool, mint, "no_usable_page", 0)
        return {"decoded_attempts": 0, "discovered": 0,
                "reason": "no_usable_page"}
    # Only signatures that can still land inside the 30 s organic
    # window (plus decode slack) are worth a grant; older ones only
    # feed the 5 m count, which generic decode already samples.
    # Batch 15: 270 s cutoff keeps unique-5m backfill stock
    # visible; fresh EDF tranche still orders first below.
    cutoff = time.time() - 270
    candidates = merge_signature_pages(usable_pages, cutoff=cutoff)
    if not candidates:
        # Batch 21: record the real page size (a saturated page
        # of old signatures is not a dead mint) and name the
        # actual 270 s cutoff.
        page_items = sum(len(page) for page in usable_pages)
        if (not surge and (activity_buys_m5 is None
                           or int(activity_buys_m5) < 40)):
            if len(_HOT_PAGE_COOLDOWN_UNTIL) > 512:
                _HOT_PAGE_COOLDOWN_UNTIL.clear()
            _HOT_PAGE_COOLDOWN_UNTIL[mint] = (
                time.monotonic() + HOT_PAGE_DEAD_COOLDOWN_SECONDS)
        await _record_hot_cycle_empty(
            pool, mint, "no_candidates_270s", page_items)
        return {"decoded_attempts": 0, "discovered": page_items,
                "reason": "no_candidates_270s"}
    async with pool.acquire() as conn:
        decoded = {
            row["signature"] for row in await conn.fetch(
                """SELECT signature FROM collector_decoded_event_sources
                   WHERE signature = ANY($1::text[])
                     AND provider_id = ANY($2::text[])
                   GROUP BY signature
                   HAVING count(DISTINCT provider_id)
                          FILTER (WHERE provider_id = ANY($2::text[]))
                          >= cardinality($2::text[])""",
                [sig for sig, _slot, _bt in candidates], list(provider_map))
        }
        # Terminal provider-B raw rows can never start a decode
        # (mark_decode_attempt_started returns None): excluding
        # them stops one uncompletable signature eating a cycle
        # slot every 15 s (audit 2026-12-19).
        terminal = {
            row["signature"] for row in await conn.fetch(
                """SELECT signature FROM collector_raw_notifications
                   WHERE provider_id=$1 AND signature = ANY($2::text[])
                     AND (decode_status IN
                            ('failed_transaction','decode_error')
                          OR (decode_status IN
                                ('decoded','no_matching_instruction')
                              AND decoder_version IS NOT DISTINCT FROM $3))""",
                resolver.provider_id,
                [sig for sig, _slot, _bt in candidates], DECODER_VERSION)
        }
        decoded |= terminal
        # Known yield (batch 12; batch 21 counted-set): single-
        # source events already in DB tell which signatures are
        # new-actor buys vs sells or duplicate actors, so the
        # bounded budget decodes demand first. An actor already
        # counted dual in the 5 m window, or the creator, is not
        # new: re-decoding their buy moves neither count. Zero
        # extra RPC; ordering only.
        known_rows = await conn.fetch(
            """SELECT signature,relation,actor_wallet,
                      event_index,program_id
               FROM collector_decoded_event_sources
               WHERE signature = ANY($1::text[]) AND mint=$2
               ORDER BY received_at""",
            [sig for sig, _slot, _bt in candidates], mint)
        # Batch 22: counted means counted in the 30 s organic
        # window. An actor counted 31 s-5 m ago re-buying moves
        # organic; degrading them to rank 2 excluded exactly
        # the buyer who could close organic>=8 from the fresh
        # tranche. Unique is already proven for them either way.
        # Batch 23: counted must mean gate-counted. Raw dual sources
        # marked direction-mismatch / delta-incomplete buys as counted,
        # degrading the fresh re-buy that could close organic to rank 2.
        counted_actors = {
            row["actor_wallet"] for row in await conn.fetch(
                """SELECT e.actor_wallet
                   FROM collector_decoded_events e
                   JOIN collector_event_balance_deltas d
                     ON d.signature=e.signature
                    AND d.event_index=e.event_index
                    AND d.program_id=e.program_id AND d.mint=e.mint
                    AND d.actor_wallet=e.actor_wallet
                    AND d.relation=e.relation
                    AND d.direction_consistent=TRUE
                    AND d.balance_status IN ('complete','quote_delta_missing')
                    AND d.token_delta_raw>0
                   WHERE e.mint=$1 AND e.relation='bought'
                     AND COALESCE(e.observed_at,e.received_at)
                         >= now()-interval '30 seconds'
                     AND EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                       WHERE s.signature=e.signature
                         AND s.event_index=e.event_index
                         AND s.program_id=e.program_id AND s.mint=e.mint
                         AND s.actor_wallet=e.actor_wallet
                         AND s.relation=e.relation
                         AND s.provider_id=$2)
                     AND EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                       WHERE s.signature=e.signature
                         AND s.event_index=e.event_index
                         AND s.program_id=e.program_id AND s.mint=e.mint
                         AND s.actor_wallet=e.actor_wallet
                         AND s.relation=e.relation
                         AND s.provider_id=$3)
                     AND NOT EXISTS (SELECT 1 FROM collector_decoded_events q
                       WHERE q.mint=e.mint AND q.signature=e.signature
                         AND q.actor_wallet=e.actor_wallet
                         AND q.relation IN ('bought','sold')
                       GROUP BY q.signature,q.actor_wallet
                       HAVING count(*) > 1 OR count(DISTINCT q.relation) > 1)
                   GROUP BY e.actor_wallet""",
                mint, list(provider_map)[0], list(provider_map)[1])}
        creator = await conn.fetchval(
            "SELECT creator FROM token_launches WHERE mint=$1", mint)
        known = hot_known_yield(
            known_rows, counted_actors,
            {creator} if creator else set())
        # Grant cost (batch 21): a signature with a prehydrated
        # raw_transaction for one provider costs one grant, both
        # providers zero, unknown two. Cheaper equal-rank buys
        # first inside the same cap.
        prehydrated = {
            row["signature"]: int(row["providers"])
            for row in await conn.fetch(
                """SELECT signature,
                          count(DISTINCT provider_id) AS providers
                   FROM collector_raw_notifications
                   WHERE signature = ANY($1::text[])
                     AND provider_id = ANY($2::text[])
                     AND raw_transaction IS NOT NULL
                   GROUP BY signature""",
                [sig for sig, _slot, _bt in candidates],
                list(provider_map))}

    def grant_cost(signature):
        return max(0, 2 - prehydrated.get(signature, 0))
    # Recency first: organic_buyers_30s only counts the last 30 s,
    # so the newest signatures must win the bounded decode budget.
    # In organic deficit the todo list is bounded to blockTime age
    # <=25 s (2026-12-19): decoding a 60 s-old signature cannot
    # raise organic_buyers_30s, it only burns a focus-cycle grant.
    # Outside deficit the 90 s discovery cutoff above still applies
    # (unique_buyers_5m feed). Age uses the preserved blockTime.
    now_epoch = time.time()
    # EDF (batch 9): in organic deficit the oldest viable buy has
    # the least slack in the 30 s window, so it gets the first
    # grant; newest-first spent the last grant on the signature
    # closest to expiry. Batch 16: admit only what can persist
    # inside the window under the realistic latency model
    # (2.5 s/grant + 4 s margin); a skipped old buy does not
    # consume a position, so a fresher one behind it can still
    # be admitted. Outside deficit keep recency-first for the
    # 5 m unique feed.
    if organic_deficit:
        viable = sorted(
            ((sig, slot, block_time)
             for sig, slot, block_time in candidates
             if sig not in decoded
             and now_epoch - block_time
             <= HOT_ACTIVITY_DEFICIT_MAX_AGE_SECONDS
             # Batch 17: fresh tranche rank 0/1 only (see
             # HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK).
             and hot_decode_yield_rank(known.get(sig))
             <= HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK),
            # Batch 21 selection: freshest equal-rank/cost buys
            # first. Todo order is admission selection, not
            # service order (the limiter still grants EDF by
            # deadline among the admitted), so selecting the
            # buys most likely to persist inside 30 s maximises
            # organic yield per grant.
            key=lambda item: (hot_decode_yield_rank(known.get(item[0])),
                              grant_cost(item[0]), -item[2]))
        todo = []
        queued_grant_slots = 0
        for sig, slot, block_time in viable:
            age = now_epoch - block_time
            if not hot_deficit_admits(
                    age, queued_grant_slots, grant_cost(sig)):
                continue
            if grant_cost(sig) > 0:
                queued_grant_slots += 1
            todo.append((sig, slot,
                         hot_decode_deadline_seconds(age, True)))
            if len(todo) >= signatures_per_cycle:
                break
        fresh_admitted = len(todo)
        # Batch 15 backfill fill: EDF admission often left cycle
        # budget idle (age 20-25 s admits 2-5 of 7), and >25 s
        # signatures were abandoned though they still raise
        # unique_5m (generic decode samples 1/200, it does not
        # cover the stock). Fill only unused slots, yield then
        # expiry-first; fresh tranche is never displaced.
        # Batch 17 backfill cap: at most
        # HOT_ACTIVITY_DEFICIT_BACKFILL_MAX old signatures per
        # deficit cycle, never past the cycle budget.
        # Batch 25: backfill only moves unique; when unique is
        # already proven it only lengthens the cycle and delays
        # the next fresh tranche (production: 15% of grants).
        # Known duplicate/sell backfill moves neither count and
        # is excluded in deficit, like the fresh tranche.
        backfill_budget = min(
            signatures_per_cycle,
            fresh_admitted + (
                HOT_ACTIVITY_DEFICIT_BACKFILL_MAX
                if unique_deficit else 0))
        if len(todo) < backfill_budget:
            chosen = {sig for sig, _slot, _dl in todo}
            backfill = sorted(
                ((sig, slot, block_time)
                 for sig, slot, block_time in candidates
                 if sig not in decoded and sig not in chosen
                 and HOT_ACTIVITY_DEFICIT_MAX_AGE_SECONDS
                 < now_epoch - block_time <= 270
                 and hot_decode_yield_rank(known.get(sig))
                 <= HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK),
                key=lambda item: (
                    hot_decode_yield_rank(known.get(item[0])),
                    grant_cost(item[0]), item[2]))
            for sig, slot, block_time in backfill:
                todo.append((sig, slot, hot_decode_deadline_seconds(
                    now_epoch - block_time, True)))
                if len(todo) >= backfill_budget:
                    break
    else:
        fresh_admitted = 0
        todo = [(sig, slot, hot_decode_deadline_seconds(
                    now_epoch - block_time, False))
                for sig, slot, block_time in sorted(
            ((sig, slot, block_time)
             for sig, slot, block_time in candidates
             if sig not in decoded),
            key=lambda item: (hot_decode_yield_rank(known.get(item[0])),
                              grant_cost(item[0]),
                              -item[1]))[:signatures_per_cycle]]
    if not todo:
        reason = ("all_decoded_or_expired" if organic_deficit
                  else "all_decoded")
        await _record_hot_cycle_empty(
            pool, mint, reason, len(candidates))
        return {"decoded_attempts": 0,
                "discovered": len(candidates), "reason": reason}
    semaphore = asyncio.Semaphore(max(6, len(todo)))

    async def decode_one(signature: str, slot: int,
                         deadline_seconds: float) -> str:
        # Batch 17/18 registry: claim/enqueue must see this
        # signature as active for the whole hot decode (refcounted:
        # a peer producer finishing first must not unregister it).
        with _active_decode_signature(signature):
            return await _decode_one_registered(signature, slot,
                                                deadline_seconds)

    async def _decode_one_registered(signature: str, slot: int,
                                     deadline_seconds: float) -> str:
        async with semaphore:
            async with pool.acquire() as conn:
                raw_id = await conn.fetchval(
                    """INSERT INTO collector_raw_notifications
                       (provider_id,signature,slot,program_id,raw_payload,
                        decode_status,last_decode_attempt_at)
                       VALUES($1,$2,$3,$4,$5::jsonb,'pending',now())
                       ON CONFLICT(provider_id,signature,program_id)
                       DO UPDATE SET slot=EXCLUDED.slot
                       RETURNING id""",
                    resolver.provider_id, signature, slot, PUMP_PROGRAM_ID,
                    json.dumps({"source": "hot_activity", "mint": mint}))
            return await decode_and_persist(
                pool, session, resolver, int(raw_id), signature, slot,
                datetime.now(timezone.utc), registry, provider_map,
                caller="hot_activity_decode",
                deadline_seconds=deadline_seconds)

    decode_started = time.monotonic()
    results = await asyncio.gather(
        *(decode_one(sig, slot, deadline)
          for sig, slot, deadline in todo),
        return_exceptions=True)
    decode_ms = int((time.monotonic() - decode_started) * 1000)
    failed = sum(1 for r in results if isinstance(r, BaseException)
                 and not isinstance(r, asyncio.CancelledError))
    # Batch 23 failover: budget is consumed by signatures that actually
    # reached dual decode, not by attempts that expired in the limiter
    # or lost the lease (those spend no grant). Counting attempts let
    # a dead focus burn the other mint's whole cycle.
    async with pool.acquire() as conn:
        completed = int(await conn.fetchval(
            """SELECT count(*) FROM (
                 SELECT signature FROM collector_decoded_event_sources
                 WHERE signature = ANY($1::text[]) AND mint=$2
                   AND provider_id = ANY($3::text[])
                 GROUP BY signature
                 HAVING count(DISTINCT provider_id) >= 2) done""",
            [sig for sig, _slot, _dl in todo], mint,
            list(provider_map)) or 0)
    if completed:
        # Organic evidence just changed; wake the spender now instead
        # of letting the 30 s window decay until its 15 s poll.
        emit_candidate_wakeup(completed)
    cycle_ms = int((time.monotonic() - cycle_started) * 1000)
    LOG.info(
        "hot_activity mint=%s discovered=%d decoded_attempts=%d failed=%d "
        "fresh_admitted=%d backfill_admitted=%d "
        "cycle_ms=%d grant_wait_ms=%d http_ms=%d decode_ms=%d",
        mint[:8], len(candidates), len(todo), failed,
        fresh_admitted,
        len(todo) - fresh_admitted if organic_deficit else 0,
        cycle_ms, grant_wait_ms, http_ms, decode_ms)
    from .acceptance import record_acceptance_event
    await record_acceptance_event(
        pool, kind="hot_activity_cycle", mint=mint,
        source="hot_activity", outcome="ok" if not failed else "partial",
        detail={"cycle_ms": cycle_ms, "grant_wait_ms": grant_wait_ms,
                "http_ms": http_ms, "decode_ms": decode_ms,
                "discovered": len(candidates),
                "fresh_admitted": fresh_admitted,
                "backfill_admitted": (
                    len(todo) - fresh_admitted
                    if organic_deficit else 0),
                "decoded_attempts": len(todo), "failed": failed,
                "completed": completed})
    return {"decoded_attempts": completed,
            "attempted": len(todo), "completed": completed,
            "discovered": len(candidates),
            "fresh_admitted": fresh_admitted, "failed": failed}


async def launch_repair_loop(
    pool, session: aiohttp.ClientSession, providers: list[Provider],
    registry: dict,
) -> None:
    """Promote partial launches of top awaiting candidates to complete."""
    if len(providers) != 2:
        raise RuntimeError("launch_repair_requires_provider_pair")
    provider_map = {p.provider_id: p for p in providers}
    # Provider B's HTTP view carries blockTime; provider A's
    # Yellowstone view never does, so signatures resolve via B while
    # decode still hydrates and compares both providers.
    resolver = providers[1]
    LOG.info(
        "launch_repair_started batch=%s poll_seconds=%s "
        "pages_per_attempt=%s http_timeout_seconds=%s "
        "slot_wait_seconds=%s",
        LAUNCH_REPAIR_BATCH, LAUNCH_REPAIR_POLL_SECONDS,
        LAUNCH_REPAIR_PAGES_PER_ATTEMPT,
        LAUNCH_REPAIR_HTTP_TIMEOUT_SECONDS,
        LAUNCH_REPAIR_SLOT_WAIT_SECONDS)
    LOG.info(
        "launch_repair_lr_b enabled=%s min_interval_seconds=%s",
        launch_repair_lr_b_enabled(),
        LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS)
    while True:
        cycle_started = time.monotonic()
        try:
            async with pool.acquire() as conn:
                rows = await conn.fetch(LAUNCH_REPAIR_CANDIDATE_SQL)
            # Batch mints in parallel (2026-12-19): attempts were
            # sequential, so the second mint waited a full paging
            # cycle; grants stay paced by the shared limiter.
            # Backoff gate lives in SQL (next_attempt_at, batch 10):
            # the first BATCH rows are already due, so a window of
            # cooling-down mints can no longer idle the cycle.
            selected = list(rows[:LAUNCH_REPAIR_BATCH])
            for row in selected:
                # Batch 14 observability: prove the activity jump
                # is what fills repair slots in production.
                LOG.info(
                    "launch_repair_selected mint=%s buys_m5=%s "
                    "candles=%s pages_scanned=%s yield_rank=%s "
                    "stub_no_activity=%s",
                    row["mint"][:8], row["buys_m5"],
                    row["candles_1m_count"], row["pages_scanned"],
                    row["yield_rank"], row["stub_no_activity"])

            attempt_results: dict = {}

            async def attempt(row, paging_provider) -> None:
                mint = row["mint"]
                try:
                    attempt_results[mint] = await _launch_repair_attempt(
                        pool, session, resolver, provider_map,
                        registry, row,
                        paging_provider=paging_provider)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning(
                        "launch_repair_mint_failed mint=%s "
                        "error_type=%s", mint[:8], type(exc).__name__)
                    attempt_results[mint] = {
                        "reason": (f"repair_attempt_failed_"
                                   f"{type(exc).__name__}"),
                        "completed": False, "pages": 0}
                    try:
                        await _record_launch_repair_outcome(
                            pool, mint,
                            reason=(f"repair_attempt_failed_"
                                    f"{type(exc).__name__}"),
                            failure=True)
                    except Exception:
                        LOG.warning(
                            "launch_repair_outcome_record_failed "
                            "mint=%s", mint[:8])

            if selected:
                await asyncio.gather(*(
                    attempt(row, providers[index % len(providers)])
                    for index, row in enumerate(selected)))
            # LR-B (pre-registered 2027-01-02): only in a poll the
            # pre-registration allows -- the batch came back short,
            # no mature candidate was due, or an attempt deferred
            # without consuming a grant -- pre-repair one young
            # cheap mint through the zero-page shortcut, at most
            # once per hour (the cap is enforced inside from the
            # persisted LR-B log). Runs after the main batch so it
            # can never displace or delay a main-path attempt in
            # the same poll.
            if launch_repair_lr_b_enabled() and \
                    launch_repair_lr_b_spare_slot(
                        len(selected), LAUNCH_REPAIR_BATCH,
                        [attempt_results.get(row["mint"], {}).get(
                            "reason")
                         for row in selected],
                        mature_selected=any(
                            row["candles_1m_count"]
                            >= MATURITY_CANDLES_1M
                            for row in selected)):
                await _launch_repair_lr_b_pre_repair(
                    pool, session, resolver, provider_map, registry,
                    exclude_mints={row["mint"] for row in selected})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("launch_repair_cycle_failed error_type=%s",
                        type(exc).__name__)
        # Period-bound sleep: sleeping the full poll interval after
        # a long cycle stretched the period past the hot lease.
        await asyncio.sleep(max(
            5.0, LAUNCH_REPAIR_POLL_SECONDS
            - (time.monotonic() - cycle_started)))

async def rpc_capacity_diagnostics_loop() -> None:
    """Emit per-provider RPC slot pressure without changing request pacing."""
    try:
        interval = max(15.0, float(os.getenv("COLLECTOR_RPC_DIAGNOSTICS_INTERVAL_SECONDS", "60")))
    except (TypeError, ValueError):
        interval = 60.0
        LOG.warning("invalid COLLECTOR_RPC_DIAGNOSTICS_INTERVAL_SECONDS; using 60")
    while True:
        await asyncio.sleep(interval)
        # Batch 38: memory observability + proactive cache expiry.
        # The 2026-12-25/26 cgroup OOM kills were invisible beforehand
        # (Docker reported OOMKilled=false and RSS was never logged);
        # this line makes any future unbounded growth visible in the
        # collector logs tens of minutes before the kernel acts, and
        # the sweep keeps the hydration caches at their TTL window
        # even in periods with no new inserts.
        _sweep_expired_transaction_caches(asyncio.get_running_loop().time())
        memory = _transaction_cache_metrics_snapshot()
        rss_mb = (memory["rss_bytes"] or 0) / (1024 * 1024)
        LOG.info(
            "collector_memory rss_mb=%.1f provider_tx_cache=%s/%s "
            "hydration_cache=%s/%s hydration_tasks=%s "
            "decode_active_ids=%s decode_active_signatures=%s "
            "active_decode_signatures=%s",
            rss_mb,
            memory["provider_transaction_cache_entries"],
            memory["provider_transaction_cache_max_entries"],
            memory["hydration_cache_entries"],
            memory["hydration_cache_max_entries"],
            memory["hydration_tasks"],
            memory["decode_queue_active_ids"],
            memory["decode_queue_active_signatures"],
            memory["active_decode_signatures"],
        )
        if memory["rss_bytes"] is not None and memory["rss_bytes"] >= 1_073_741_824:
            LOG.warning(
                "collector_memory_high rss_mb=%.1f limit_mb=1536 "
                "provider_tx_cache=%s hydration_cache=%s",
                rss_mb,
                memory["provider_transaction_cache_entries"],
                memory["hydration_cache_entries"],
            )
        for item in _provider_rate_metrics_snapshot(reset=True):
            if (item["slot_grants"] == 0 and item["cooldown_remaining_seconds"] == 0
                    and item["decode_waiters"] == 0
                    and item["rate_limit_429_events"] == 0
                    and item.get("global_pacing_failures", 0) == 0
                    and item.get("global_reservations", 0) == 0):
                continue
            grants = item["slot_grants"]
            avg_wait = item["slot_wait_seconds_total"] / grants if grants else 0.0
            LOG.info(
                "rpc_capacity provider=%s slots=%s decode_slots=%s "
                "evidence_slots=%s background_slots=%s "
                "avg_slot_wait_seconds=%.3f min_interval_seconds=%.3f "
                "decode_waiters=%s evidence_waiters=%s "
                "cooldown_remaining_seconds=%.2f "
                "rate_limit_429_events=%s decode_background_ratio=%s "
                "hot_decode_grants_last_60s=%s hot_decode_cap_per_minute=%s "
                "caller_slot_grants=%s caller_wait_seconds_total=%s "
                "caller_wait_seconds_max=%s "
                "global_pacing_configured=%s global_reservations=%s "
                "global_wait_seconds_total=%s "
                "global_pacing_failures=%s",
                item["provider_id"], grants, item["decode_slot_grants"],
                item["evidence_slot_grants"], item["background_slot_grants"],
                avg_wait, item["minimum_interval_seconds"],
                item["decode_waiters"], item["evidence_waiters"],
                item["cooldown_remaining_seconds"],
                item["rate_limit_429_events"],
                item["decode_background_ratio"],
                item["hot_decode_grants_last_60s"],
                item["hot_decode_cap_per_minute"],
                item["caller_slot_grants"],
                item["caller_wait_seconds_total"],
                item["caller_wait_seconds_max"],
                # Global (cross-process) pacing fields from
                # rpc_rate_limit diagnostics (2026-12-23 batch 3):
                # the snapshot carried them but the log dropped
                # them, so global pacing failures/waits were
                # invisible exactly when the shared ceiling bound.
                item.get("global_pacing_configured"),
                item.get("global_reservations"),
                item.get("global_wait_seconds_total"),
                item.get("global_pacing_failures"),
            )
        for item in decode_queue_metrics_snapshot(reset=True):
            if (item["deferred_queue_full"] == 0
                    and item["stale_head_evictions"] == 0
                    and item["class_evictions"] == 0
                    and item["unknown_shed_saturation"] == 0
                    and item["dequeued"] == 0):
                continue
            avg_age = (
                item["dequeue_age_seconds_total"] / item["dequeued"]
                if item["dequeued"] else 0.0
            )
            LOG.info(
                "decode_queue_pressure provider=%s deferred_queue_full=%s "
                "stale_head_evictions=%s class_evictions=%s "
                "unknown_shed_saturation=%s dequeued=%s stale_at_dequeue=%s "
                "avg_dequeue_age_seconds=%.3f max_dequeue_age_seconds=%.3f "
                "queue_capacity=%s freshness_max_age_seconds=%s fresh_per_oldest=%s",
                item["provider_id"], item["deferred_queue_full"],
                item["stale_head_evictions"], item["class_evictions"],
                item["unknown_shed_saturation"], item["dequeued"],
                item["stale_at_dequeue"], avg_age,
                item["dequeue_age_seconds_max"], MAX_PENDING_DECODE,
                DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS,
                DECODE_QUEUE_FRESH_PER_OLDEST,
            )
        hydration = _block_hydration_metrics_snapshot(reset=True)
        if hydration["block_fetches"] or hydration["signatures_served"] \
                or hydration["fallbacks"]:
            fetches = hydration["block_fetches"]
            avg_fetch_ms = (
                hydration["fetch_latency_ms_total"] / fetches if fetches else 0.0
            )
            LOG.info(
                "block_hydration enabled=%s block_fetches=%s slots_covered=%s "
                "signatures_served=%s cache_serves=%s singleflight_joins=%s "
                "negative_cache_hits=%s "
                "get_transaction_calls_saved_estimate=%s "
                "extraction_rejected=%s http_429_events=%s "
                "rpc_behind_events=%s oversized_responses=%s "
                "response_bytes_total=%s avg_fetch_latency_ms=%.2f "
                "max_fetch_latency_ms=%.2f fallbacks=%s",
                _BLOCK_HYDRATION_CONFIG.enabled, fetches,
                hydration["slots_covered"], hydration["signatures_served"],
                hydration["cache_serves"], hydration["singleflight_joins"],
                hydration["negative_cache_hits"],
                hydration["get_transaction_calls_saved_estimate"],
                hydration["extraction_rejected"], hydration["http_429_events"],
                hydration["rpc_behind_events"],
                hydration["oversized_responses"],
                hydration["response_bytes_total"], avg_fetch_ms,
                hydration["fetch_latency_ms_max"], hydration["fallbacks"],
            )


async def jito_region_probe_loop(
    endpoints: tuple[str, ...], interval_seconds: float, timeout_seconds: float,
) -> None:
    """Read-only regional RTT sampler on its own connector; never submits a bundle."""
    connector = aiohttp.TCPConnector(limit=len(endpoints), ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        while True:
            started = time.monotonic()
            results = await probe_jito_regions(session, endpoints, timeout_seconds)
            best = next((row for row in results if row["ok"]), None)
            LOG.info(
                "jito_region_probe results=%s best_region=%s best_rtt_ms=%s",
                json.dumps(results, sort_keys=True),
                urlparse(best["endpoint"]).hostname if best else None,
                best["latency_ms"] if best else None,
            )
            await asyncio.sleep(max(1.0, interval_seconds - (time.monotonic() - started)))


async def jito_tip_floor_probe_loop(
    pool: asyncpg.Pool, interval_seconds: float, timeout_seconds: int,
) -> None:
    """Persist fresh public Jito tip-floor observations; never selects or sends a tip."""
    connector = aiohttp.TCPConnector(limit=1, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        while True:
            started = time.monotonic()
            try:
                snapshot = await fetch_jito_tip_floor(
                    session, now=datetime.now(timezone.utc),
                    max_age_seconds=30, timeout_seconds=timeout_seconds,
                )
                await persist_jito_tip_floor_snapshot(pool, snapshot)
                LOG.info(
                    "jito_tip_floor_observation_persisted observed_at=%s p25=%s p50=%s "
                    "p75=%s p95=%s p99=%s ema_p50=%s",
                    snapshot.observed_at.isoformat(),
                    snapshot.percentile_lamports["p25"],
                    snapshot.percentile_lamports["p50"],
                    snapshot.percentile_lamports["p75"],
                    snapshot.percentile_lamports["p95"],
                    snapshot.percentile_lamports["p99"],
                    snapshot.ema_p50_lamports,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                LOG.warning("jito_tip_floor_probe_failed error=%s", type(exc).__name__)
            await asyncio.sleep(max(1.0, interval_seconds - (time.monotonic() - started)))


async def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if install_sigterm_handler() is None:
        LOG.warning(
            "collector SIGTERM handler unavailable; docker stop will terminate without draining"
        )
    trade_event_persistence_enabled = trade_events_enabled()
    LOG.info("pump_trade_event_persistence_enabled=%s", trade_event_persistence_enabled)
    queue_bounded_persistence_enabled = queue_bounded_trade_events_enabled()
    LOG.info(
        "pump_trade_event_queue_bounded_persistence_enabled=%s",
        queue_bounded_persistence_enabled)
    graduated_watchlist_collection_enabled = graduated_watchlist_enabled()
    LOG.info(
        "graduated_watchlist_collection_enabled=%s",
        graduated_watchlist_collection_enabled)
    graduated_shadow_collection_enabled = graduated_shadow_enabled()
    LOG.info(
        "graduated_shadow_collection_enabled=%s",
        graduated_shadow_collection_enabled)
    graduated_shadow_outcomes_collection_enabled = (
        graduated_shadow_outcomes_enabled())
    LOG.info(
        "graduated_shadow_outcomes_collection_enabled=%s",
        graduated_shadow_outcomes_collection_enabled)
    perps_collection_enabled, perps_cycle_seconds = (
        load_perps_collector_config())
    LOG.info(
        "perps_collection_enabled=%s", perps_collection_enabled)
    perps_shadow_enabled, perps_shadow_cycle_seconds = (
        load_perps_shadow_config())
    LOG.info("perps_shadow_enabled=%s", perps_shadow_enabled)
    feed_desync_enabled, feed_desync_cycle_seconds = (
        load_feed_desync_config())
    LOG.info("feed_desync_enabled=%s", feed_desync_enabled)
    feed_degraded_micro_enabled = load_feed_degraded_micro_enabled()
    LOG.info(
        "feed_degraded_micro_enabled=%s", feed_degraded_micro_enabled)
    if feed_degraded_micro_enabled and not feed_desync_enabled:
        # The degraded state machine lives inside the desync loop;
        # without the loop the switch would be a silent no-op.
        raise RuntimeError("feed_degraded_micro_requires_feed_desync_enabled")
    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    providers = load_providers()
    registry = load_registry()
    yellowstone_config = load_publicnode_yellowstone_config()
    processed_enabled_raw = os.getenv("COLLECTOR_PUBLICNODE_GRPC_PROCESSED_ENABLED", "false").strip().lower()
    if processed_enabled_raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("collector_publicnode_grpc_processed_enabled_invalid")
    processed_enabled = processed_enabled_raw in {"true", "1"}
    if processed_enabled and not yellowstone_config.enabled:
        raise RuntimeError("collector_publicnode_grpc_processed_requires_yellowstone")
    jito_probe_enabled, jito_endpoints, jito_probe_interval, jito_probe_timeout = load_jito_region_probe_config()
    jito_tip_floor_enabled, jito_tip_floor_interval, jito_tip_floor_timeout = load_jito_tip_floor_probe_config()
    if yellowstone_config.enabled:
        validate_publicnode_provider_binding(
            providers[0].provider_id, providers[0].ws_url,
            providers[0].http_url, yellowstone_config.endpoint,
        )
    validate_startup_config()
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=10)
    # Global RPC pacing: locally granted slots must also claim the
    # shared rpc_provider_pacing row, so collector + api together
    # stay inside one free-tier ceiling per provider (migration 144).
    _configure_global_rpc_pacing_pool(pool)
    async with pool.acquire() as conn:
        await assert_required_schema(conn)
        if trade_event_persistence_enabled or queue_bounded_persistence_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('collector_pump_trade_events') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("collector_pump_trade_events_schema_missing_apply_migration_076")
        if queue_bounded_persistence_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('collector_curve_market_observations') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("collector_curve_market_observations_schema_missing_apply_migration_156")
        if graduated_shadow_collection_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('paper_graduated_shadow_observations') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("paper_graduated_shadow_observations_schema_missing_apply_migration_161")
        if (graduated_shadow_collection_enabled
                and graduated_shadow_outcomes_collection_enabled):
            table_exists = await conn.fetchval(
                "SELECT to_regclass('paper_graduated_shadow_outcomes') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("paper_graduated_shadow_outcomes_schema_missing_apply_migration_162")
        if jito_tip_floor_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('collector_jito_tip_floor_observations') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("collector_jito_tip_floor_schema_missing_apply_migration_080")
        if graduated_watchlist_collection_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('paper_graduated_watchlist') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("paper_graduated_watchlist_schema_missing_apply_migration_164")
        if perps_collection_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('perps_asset_snapshots') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("perps_asset_snapshots_schema_missing_apply_migration_168")
        if perps_shadow_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('perps_shadow_positions') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("perps_shadow_positions_schema_missing_apply_migration_169")
        if feed_desync_enabled:
            table_exists = await conn.fetchval(
                "SELECT to_regclass('provider_desync_episodes') IS NOT NULL"
            )
            if not table_exists:
                raise RuntimeError("provider_desync_episodes_schema_missing_apply_migration_170")
        if feed_degraded_micro_enabled:
            column_exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM information_schema.columns "
                "WHERE table_name='provider_desync_episodes' "
                "AND column_name='degraded_active')"
            )
            if not column_exists:
                raise RuntimeError("provider_desync_degraded_schema_missing_apply_migration_173")
    # Persistent CU usage (PR 4): tiebreak charges are recorded per
    # method/day and the in-memory budget floor re-hydrates from the table
    # after a restart. Recording is best-effort and never blocks decoding.
    set_cu_recorder(make_db_cu_recorder(pool))
    for provider in providers:
        await register_provider(pool, provider)
    tiebreaker = configured_tiebreaker_id()
    if tiebreaker is not None:
        await register_tiebreaker_provider(pool, tiebreaker[0])
        LOG.info("tiebreaker provider registered provider_id=%s", tiebreaker[0])
    # Holder provider D (Helius) also needs a collector_feeds row: holder
    # observations carry a provider_id FK. Labelled 'helius-holders',
    # enabled, no checkpoint/heartbeat/websocket, never a quorum member.
    for holder_id, _url, holder_kind in configured_holder_providers():
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id, endpoint_label, enabled)
                   VALUES($1,$2,TRUE)
                   ON CONFLICT(provider_id) DO UPDATE SET
                     endpoint_label=EXCLUDED.endpoint_label, enabled=TRUE,
                     updated_at=now()""",
                holder_id, f"{holder_kind}-holders",
            )
        LOG.info("holder provider registered provider_id=%s kind=%s", holder_id, holder_kind)
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT_SECONDS)
    # Decouple the shared session connector from decode concurrency
    # (2026-12-19): limit=2 queued granted RPC sends behind each
    # other, wasting pacing slots and delaying one side of dual
    # pairs. The per-provider grant limiter remains the ceiling;
    # this only overlaps HTTP/DB waits.
    connector = aiohttp.TCPConnector(
        limit=max(16, MAX_HTTP_CONCURRENCY), ttl_dns_cache=300)
    semaphore = asyncio.Semaphore(MAX_HTTP_CONCURRENCY)
    decode_queue = FreshnessDecodeQueue(maxsize=MAX_PENDING_DECODE)
    feed_hub = FeedPersistenceHub(pool)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        provider_map = {p.provider_id: p for p in providers}
        processed_signal_cache = ProcessedSignalCache()
        # One factory per background task, so the supervisor can recreate any
        # task that fails. The quote loops are called directly (rather than
        # via their start_*_task helpers) so a startup failure inside a loop
        # is a task failure the supervisor can see and restart, not a
        # failure of main() before supervision starts.
        entries: list[tuple[str, Callable[[], Coroutine[Any, Any, None]]]] = [
            *(
                [("consume-publicnode-yellowstone",
                  lambda: consume_publicnode_yellowstone(
                      pool, providers[0], registry, decode_queue, processed_signal_cache,
                      hub=feed_hub,
                  ))]
                if yellowstone_config.enabled else []
            ),
            *(
                [("consume-publicnode-yellowstone-processed",
                  lambda: consume_publicnode_yellowstone_processed(
                      providers[0], registry, processed_signal_cache,
                  ))]
                if processed_enabled else []
            ),
            *[
                (f"consume-provider-{p.provider_id}",
                 lambda p=p: consume_provider(pool, p, registry, session, decode_queue, hub=feed_hub))
                for p in providers
                if not (yellowstone_config.enabled and p.provider_id == providers[0].provider_id)
            ],
            *[
                (f"decode-worker-{i}",
                 lambda: decode_worker(pool, session, decode_queue, semaphore, registry, provider_map))
                for i in range(MAX_HTTP_CONCURRENCY)
            ],
            ("reprocess-pending",
             lambda: reprocess_pending(pool, provider_map, session, registry, semaphore, decode_queue)),
            ("rpc-capacity-diagnostics", lambda: rpc_capacity_diagnostics_loop()),
            ("monitor-loop", lambda: monitor_loop(pool)),
            ("discovery-loop", lambda: discovery_loop(pool)),
            ("launch-checkpoint-loop", lambda: launch_checkpoint_loop(pool)),
            # Fallback block witnesses for slot coverage: D
            # (OrbitFlare) first, C (Alchemy) only if D is absent or
            # fails to return a block. configured_holder_providers
            # returns C-then-D (id, url, kind) tuples; reorder so D
            # leads. Attempts are charged to the shared holders cap
            # and offered only to hot/maturity-reachable rows.
            ("slot-coverage-loop", lambda: slot_coverage_loop(
                pool, providers, registry,
                fallback_providers=sorted(
                    configured_holder_providers(),
                    key=lambda item: item[2] == "alchemy"))),
            ("launch-repair-loop",
             lambda: launch_repair_loop(pool, session, providers, registry)),
            ("hot-activity-loop",
             lambda: hot_activity_loop(pool, session, providers, registry)),
            ("market-observer-loop", lambda: market_observer_loop(pool)),
            *(
                [("curve-market-observation-loop",
                  lambda: curve_market_observation_loop(pool))]
                if queue_bounded_persistence_enabled else []
            ),
            *(
                [("graduated-shadow-loop",
                  lambda: graduated_shadow_loop(pool))]
                if graduated_shadow_collection_enabled else []
            ),
            *(
                [("graduated-shadow-outcomes-loop",
                  lambda: graduated_shadow_outcomes_loop(pool))]
                if graduated_shadow_collection_enabled
                and graduated_shadow_outcomes_collection_enabled else []
            ),
            ("pumpfun-readonly-loop", lambda: pumpfun_readonly_loop(pool)),
            *(
                [("graduated-watchlist-loop",
                  lambda: graduated_watchlist_loop(pool))]
                if graduated_watchlist_collection_enabled else []
            ),
            ("token-risk-observer-loop", lambda: token_risk_observer_loop(pool, session, providers)),
            ("deferred-token-risk-loop", lambda: deferred_token_risk_loop(pool, session, providers)),
            ("pump-curve-quotes", lambda: pump_curve_quote_loop(pool)),
            ("pumpswap-quotes", lambda: pumpswap_quote_loop(pool)),
            ("jupiter-route-quotes", lambda: jupiter_quote_loop(pool, providers)),
            ("raw-retention", lambda: retention_loop(pool)),
            ("derived-retention", lambda: derived_retention_loop(pool)),
        ]
        if perps_collection_enabled:
            entries.append((
                "perps-collector-loop",
                lambda: perps_collector_loop(
                    pool, session, cycle_seconds=perps_cycle_seconds),
            ))
        if perps_shadow_enabled:
            entries.append((
                "perps-shadow-loop",
                lambda: perps_shadow_loop(
                    pool, cycle_seconds=perps_shadow_cycle_seconds),
            ))
        if feed_desync_enabled:
            entries.append((
                "feed-desync-loop",
                lambda: feed_desync_loop(
                    pool, cycle_seconds=feed_desync_cycle_seconds,
                    degraded_micro_enabled=feed_degraded_micro_enabled),
            ))
        jito_experiment_enabled, jito_experiment_interval, jito_experiment_region = load_jito_experiment_scheduler_config()
        if jito_experiment_enabled:
            async with pool.acquire() as conn:
                table_exists = await conn.fetchval(
                    "SELECT to_regclass('jito_landing_experiment_assignments') IS NOT NULL"
                )
                if not table_exists:
                    raise RuntimeError("jito_experiment_assignment_schema_missing_apply_migration_167")
            entries.append((
                "jito-experiment-scheduler",
                lambda: jito_experiment_scheduler_loop(
                    pool, interval_seconds=jito_experiment_interval,
                    region=jito_experiment_region,
                    provider_ids=[provider.provider_id for provider in providers],
                ),
            ))
        if jito_probe_enabled:
            entries.append((
                "jito-region-probe",
                lambda: jito_region_probe_loop(
                    jito_endpoints, jito_probe_interval, jito_probe_timeout,
                ),
            ))
        if jito_tip_floor_enabled:
            entries.append((
                "jito-tip-floor-probe",
                lambda: jito_tip_floor_probe_loop(
                    pool, jito_tip_floor_interval, jito_tip_floor_timeout,
                ),
            ))
        tasks = [asyncio.create_task(factory(), name=name) for name, factory in entries]
        consumer_tasks = [
            task for task, (name, _factory) in zip(tasks, entries)
            if name.startswith("consume-provider-") or name in {"consume-publicnode-yellowstone", "consume-publicnode-yellowstone-processed"}
        ]
        try:
            if COLLECTOR_RUN_SECONDS > 0:
                LOG.info("bounded observation started duration_seconds=%s", COLLECTOR_RUN_SECONDS)
                done, pending = await asyncio.wait(
                    tasks, timeout=COLLECTOR_RUN_SECONDS,
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                for task in done:
                    error = task.exception()
                    if error is not None:
                        raise error
                if pending:
                    LOG.info("observation window elapsed; beginning graceful shutdown pending_tasks=%s",
                             len(pending))
                else:
                    raise RuntimeError("collector background task exited before observation window")
            else:
                await supervise_background_tasks(tasks, entries)
        finally:
            # Stop intake first. Keep decoder workers alive long enough to finish
            # notifications already persisted and queued, bounded by the grace period.
            for task in consumer_tasks:
                task.cancel()
            await asyncio.gather(*consumer_tasks, return_exceptions=True)
            # Cancel background loops before draining: they compete for
            # the same pool and kept the queue from ever draining.
            decode_tasks = [
                task for task, (name, _factory) in zip(tasks, entries)
                if name.startswith("decode-worker-")
            ]
            for task in tasks:
                if task not in consumer_tasks and task not in decode_tasks:
                    task.cancel()
            # Persist queued logs/heartbeats before draining decode:
            # reception already stopped, workers are idempotent.
            await feed_hub.aclose(
                drain_timeout=min(10.0, SHUTDOWN_GRACE_SECONDS))
            await drain_decode_queue(decode_queue, SHUTDOWN_GRACE_SECONDS)
            for task in decode_tasks:
                task.cancel()
            done, pending = await asyncio.wait(tasks, timeout=10)
            if pending:
                LOG.error("collector shutdown grace expired pending_tasks=%s; cancelling again",
                          len(pending))
                for task in pending:
                    task.cancel()
            _configure_global_rpc_pacing_pool(None)
            try:
                await asyncio.wait_for(pool.close(), timeout=5)
            except asyncio.TimeoutError:
                LOG.error("database pool did not close within 5 seconds")
                await pool.terminate()


if __name__ == "__main__":
    asyncio.run(main())
