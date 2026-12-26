"""Authenticated read-only graph API and consented lab event relay."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import secrets
import time
import uuid

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import asyncpg
from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

from .auth import (
    ACCESS_TTL_SECONDS, hash_secret, has_scope, issue_access_token,
    validate_lab_event, verify_access_token, verify_internal_request, contains_sensitive_key,
)
from .paper_ledger import (
    IdempotencyConflict, PaperAccountUnavailable, apply_entry_freeze_command,
    apply_entry_freeze_on_connection, calibration_mode_is_active,
    freeze_paper_account, record_entry, record_exit,
)
from .paper_recovery import PaperLedgerCorruption, recover_account_snapshot
from .calibration_status import (
    fetch_calibration_counts, unavailable_calibration,
)
from .acceptance import record_acceptance_event
from .audit_observability import fetch_audit_observability
from .entry_freeze import directive_freeze_command
from .learner_snapshot import MAX_LEARNER_SNAPSHOT_BYTES, validate_learner_snapshot
from .live_kill_switch import (
    engage_kill_switch, kill_switch_status, release_kill_switch,
)
from .holder_samples import census_agreement, holder_agreement
from .rpc_rate_limit import (
    configure_global_rpc_pacing_pool, validate_provider_rate_limit_config,
)
from .provider_pair import (
    configured_holder_provider_ids, configured_provider_ids,
    healthy_provider_ids, pair_slot_dispersion, provider_pair_healthy,
)
from .onchain_flows import (
    MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY,
    MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL,
)
from .pump_trade_events import PUMP_PROGRAM_ID
from .sell_depth import (
    LADDER_WAIT_CAP_SECONDS, cached_sell_depth_ratio,
    intended_position_lamports, quote_sell_depth_ladder,
)
from .funding_links_sql import (
    demand_flow_ctes_sql, near_gate_sql, related_membership_sql)
from .gecko_ohlcv import sticky_best_pair_sql
from .hot_coincidence import (
    HotCoincidenceTracker, TYPED_COMPONENTS, TypedCompleteLogGate,
    component_ledger, typed_complete_components,
)
from .latency_aggregation import (
    aggregate_curve_mirror_shadow, aggregate_decision_to_intent,
    aggregate_latency_traces)
from .strategy_evidence import (
    apply_strategy_evidence, build_evidence_input, build_launch_slot_coverage,
    compute_strategy_evidence, execution_quorum_and_costs, fetch_strategy_evidence_rows,
    jupiter_round_trip_cost_fraction,
    missing_rust_completeness_fields,
)
from .execution_venue import (
    CURVE_QUOTE_SOURCE, PUMPSWAP_QUOTE_SOURCE, VENUE_JUPITER,
    VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP,
    curve_execution_data, select_valid_curve_quote, curve_sell_depth_ratio,
    pumpswap_execution_data, select_valid_pumpswap_quote,
    pumpswap_sell_depth_ratio,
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


API_HOST_BOOT_ID = _read_host_boot_id()
API_TIME_NAMESPACE_ID = _read_time_namespace_id()

REFRESH_TTL_DAYS = 30
MAX_GRAPH_EDGES = 100
MAX_LAB_PAGE = 500
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
LAB_AUTH_RECHECK_SECONDS = 30
POOL_KEY = web.AppKey("pool", object)
PAPER_LOCALNET_SPL_TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
JWT_SECRET_KEY = web.AppKey("jwt_secret", str)
INTERNAL_PAPER_SECRET_KEY = web.AppKey("internal_paper_secret", str)
# Audit §6 F3: one HMAC secret per execution surface. The PAPER secret must
# never authenticate a Devnet swap request and vice versa, so a leak of one
# cannot cross into the other. The LIVE secret is plumbed here so the future
# LIVE endpoints (owned by the F2 arming workstream) have a distinct secret
# from day one; no LIVE endpoint exists yet and this secret authenticates
# nothing today.
INTERNAL_DEVNET_SECRET_KEY = web.AppKey("internal_devnet_secret", str)
INTERNAL_LIVE_SECRET_KEY = web.AppKey("internal_live_secret", str)
GRAPH_STREAM_SLOTS_KEY = web.AppKey("graph_stream_slots", asyncio.Semaphore)
EVIDENCE_DB_SLOTS_KEY = web.AppKey("evidence_db_slots", asyncio.Semaphore)
# Global cap on evidence-envelope database concurrency. The daemon asks
# for 20 mints at concurrency 4; each envelope is ~25 reads. Capping
# evidence at 8 of the 12 pool connections parallelises the envelope
# while reserving headroom for calibration (3 s deadline), candidate
# queue, ledger writes and sell-depth on the same pool.
EVIDENCE_DB_SLOTS = 8
EVIDENCE_SLOW_LOG_MS = 3000
# The daemon's internal-read deadline is 15 s per mint. The sell-depth
# ladder (five paced Jupiter requests, serialized globally) is the only
# envelope section that can legitimately take ~11 s, so it gets whatever
# of a 13.5 s envelope budget the database sections did not use, and
# returns missing depth (fail-closed) instead of hanging the envelope.
# Before this bound existed the ladder wait was untimed and unlogged:
# envelopes queued behind each other's ladders and every candidate
# degraded on client timeout with no slow-section log (2026-12-16/17).
EVIDENCE_ENVELOPE_BUDGET_SECONDS = 13.5
EVIDENCE_SECTIONS = (
    "auth", "launch", "market", "checkpoint", "graph", "candles",
    "authority", "holder", "cohort", "route_quote", "curve_quote", "feeds",
    "account_risk", "launch_flow", "evidence_rows", "sell_depth",
    "vault_identity", "pumpswap_quote", "hot_candidate",
)

LOG = logging.getLogger(__name__)

# Batch 42: typed fields whose producer window is physically
# age-gated -- the value is a full-window measurement, so before
# the window elapses the field is None by construction, not by a
# producer omission (strategy_evidence: wash/related-sold need the
# full first 5 minutes plus launch coverage; the 60 s family needs
# a full minute of market/launch history). hot_evidence_gaps
# attributes those gaps to mint age so a young mint's incompleteness
# is measured as physics, and only gaps older than their window
# count as producer failures. Observability only.
_AGE_GATED_5M_FIELDS = frozenset({
    "launch_behaviour.wash_trade_suspected",
    "token_control.wash_trade_suspected",
    "token_control.related_wallet_sold_supply_pct_5m",
    "token_control.creator_sold_supply_pct_5m",
})
_AGE_GATED_60S_FIELDS = frozenset({
    "launch_behaviour.creator_sold_within_60s",
    "token_control.creator_sold_supply_pct_60s",
    "token_control.liquidity_60s_ago_quote",
    "token_control.price_drawdown_60s_pct",
})


def age_gated_missing_fields(missing_fields, mint_age_ms) -> list[str]:
    """Subset of missing typed fields explained by mint age alone."""
    if mint_age_ms is None or mint_age_ms < 0:
        return []
    age_seconds = mint_age_ms // 1000
    gated = []
    for field in missing_fields or ():
        if age_seconds < 300 and field in _AGE_GATED_5M_FIELDS:
            gated.append(field)
        elif age_seconds < 60 and field in _AGE_GATED_60S_FIELDS:
            gated.append(field)
    return sorted(gated)


# Batch 6 hot coincidence ledger state (observability only).
_HOT_COINCIDENCE_TRACKER = HotCoincidenceTracker()
# Batch 22: WARNING gate for hot_typed_complete count>=5.
_TYPED_COMPLETE_LOG_GATE = TypedCompleteLogGate()


def _json_time(value):
    return value.isoformat() if value is not None else None


def _json_value(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return value
    return value


def _json_object(value) -> dict:
    """Decode a JSON object column consistently across asyncpg codecs."""
    decoded = _json_value(value)
    return decoded if isinstance(decoded, dict) else {}


def _network_fee_object_complete(value) -> bool:
    """Require every externally charged fee component before advertising completeness."""
    fees = _json_object(value)
    for key in ("signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports"):
        amount = fees.get(key)
        if isinstance(amount, bool) or not isinstance(amount, (int, str)):
            return False
        try:
            if int(amount) < 0:
                return False
        except (TypeError, ValueError):
            return False
    return True


# The closed-trade cohort is identical for every candidate of an account in
# a daemon cycle (20 mints), yet the evidence handler re-read it per mint.
# Cache per account for a short TTL: closed trades change at most when a
# position closes, and 60 s of cohort staleness cannot authorize anything
# the uncached read would not (cohort only labels strategy history; entry
# gates re-check live state at the ledger). Failures are never cached.
_COHORT_CACHE_TTL_SECONDS = 60.0
_cohort_cache: dict[uuid.UUID, tuple[float, tuple[list[dict], int]]] = {}


def _sealed_manifest_verified(row: dict) -> bool:
    """Verify one closed trade against its sealed cost manifest.

    The cohort previously trusted any outcome_version=2 row carrying a
    non-null digest string (2026-12-23 audit): the digest was never
    recomputed and the net was never checked for coherence, so a
    corrupt or hand-edited outcome/manifest pair labelled strategy
    history. Verification is fail-closed and mirrors the edge-history
    reconciliation: the manifest JSON must hash (canonical JSON,
    digest field excluded) to the stored digest, the manifest,
    outcome and manifest-table columns must agree field for field,
    net must equal gross - success - failed - rent_loss, and both
    the position PnL and the outcome net_return_fraction must
    reconcile with the sealed net/entry-notional within the same
    2-lamport rounding tolerance the edge-history query uses.
    """
    manifest = _json_object(row.get("manifest"))
    if not manifest:
        return False
    digest = row.get("manifest_digest")
    if (not isinstance(digest, str) or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)
            or manifest.get("manifest_digest") != digest
            or row.get("outcome_manifest_digest") != digest):
        return False
    if manifest.get("schema_version") != 2:
        return False
    if str(manifest.get("trade_id")) != str(row.get("position_id")):
        return False
    if row.get("outcome_version") != 2:
        return False
    unsigned = {k: v for k, v in manifest.items() if k != "manifest_digest"}
    try:
        encoded = json.dumps(
            unsigned, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError):
        return False
    if hashlib.sha256(encoded).hexdigest() != digest:
        return False
    fields = ("gross_lamports", "success_cost_lamports",
              "failed_cost_lamports", "rent_loss_lamports", "net_lamports")
    values = {}
    for field in fields:
        manifest_value = manifest.get(field)
        if isinstance(manifest_value, bool) or not isinstance(manifest_value, int):
            return False
        # Manifest-table and outcome columns must carry the sealed values.
        if row.get(field) != manifest_value:
            return False
        if row.get(f"outcome_{field}") != manifest_value:
            return False
        values[field] = manifest_value
    if (values["success_cost_lamports"] < 0
            or values["failed_cost_lamports"] < 0
            or values["rent_loss_lamports"] < 0):
        return False
    if values["net_lamports"] != (
            values["gross_lamports"] - values["success_cost_lamports"]
            - values["failed_cost_lamports"] - values["rent_loss_lamports"]):
        return False
    entry_notional = manifest.get("entry_notional_lamports")
    if (isinstance(entry_notional, bool)
            or not isinstance(entry_notional, int) or entry_notional <= 0
            or row.get("entry_notional_lamports") != entry_notional):
        return False
    attempt_count = manifest.get("attempt_count")
    if (isinstance(attempt_count, bool)
            or not isinstance(attempt_count, int) or attempt_count <= 0
            or row.get("attempt_count") != attempt_count):
        return False
    # Net coherence: position PnL and outcome net return must both
    # reconcile with the sealed net (2-lamport rounding tolerance).
    try:
        position_net_lamports = Decimal(str(row["net_pnl_sol"])) * Decimal(1_000_000_000)
        net_return = Decimal(str(row["net_return_fraction"]))
    except (KeyError, InvalidOperation, ValueError, TypeError):
        return False
    if not position_net_lamports.is_finite() or not net_return.is_finite():
        return False
    if abs(position_net_lamports - values["net_lamports"]) > 2:
        return False
    if abs(net_return * entry_notional - values["net_lamports"]) > 2:
        return False
    manifest_net_return = manifest.get("net_return_fraction")
    if manifest_net_return is not None:
        try:
            manifest_net_return = Decimal(str(manifest_net_return))
        except (InvalidOperation, ValueError, TypeError):
            return False
        if abs(manifest_net_return * entry_notional
               - values["net_lamports"]) > 2:
            return False
    return True


async def _fetch_cohort_rows(conn, account_id: uuid.UUID) -> tuple[list[dict], int]:
    """Verified closed-trade cohort rows plus the excluded count.

    Every closed position of the account is read (LEFT JOINs, so an
    unsealed or incoherent close is counted, never silently dropped
    by a JOIN) and only rows whose sealed manifest verifies enter
    the cohort. Excluded closes are counted, logged and surfaced in
    the envelope cohort data; they never label strategy history.
    """
    now = time.monotonic()
    cached = _cohort_cache.get(account_id)
    if cached is not None and now - cached[0] < _COHORT_CACHE_TTL_SECONDS:
        return cached[1]
    raw_rows = [dict(row) for row in await conn.fetch(
        """SELECT p.position_id,
                  p.realized_net_pnl_sol::text AS net_pnl_sol,
                  (EXTRACT(EPOCH FROM p.closed_at)*1000)::BIGINT AS closed_at_ms,
                  o.outcome_version,
                  o.manifest_digest AS outcome_manifest_digest,
                  o.net_return_fraction::text AS net_return_fraction,
                  o.gross_lamports AS outcome_gross_lamports,
                  o.success_cost_lamports AS outcome_success_cost_lamports,
                  o.failed_cost_lamports AS outcome_failed_cost_lamports,
                  o.rent_loss_lamports AS outcome_rent_loss_lamports,
                  o.net_lamports AS outcome_net_lamports,
                  m.manifest_digest, m.manifest, m.attempt_count,
                  m.gross_lamports, m.success_cost_lamports,
                  m.failed_cost_lamports, m.rent_loss_lamports,
                  m.net_lamports, m.entry_notional_lamports
           FROM paper_positions p
           LEFT JOIN paper_edge_outcomes o ON o.position_id=p.position_id
           LEFT JOIN trade_cost_manifests m
             ON m.trade_id=p.position_id::text
            AND m.account_id=p.account_id
           WHERE p.account_id=$1 AND p.status='closed' AND p.closed_at IS NOT NULL
           ORDER BY p.closed_at,p.position_id LIMIT 5000""",
        account_id,
    )]
    rows = []
    excluded = 0
    for row in raw_rows:
        if _sealed_manifest_verified(row):
            rows.append({
                "net_pnl_sol": row["net_pnl_sol"],
                "closed_at_ms": row["closed_at_ms"],
            })
        else:
            excluded += 1
    if excluded:
        LOG.warning("cohort_excluded_unverified account=%s count=%s",
                    account_id, excluded)
    result = (rows, excluded)
    _cohort_cache[account_id] = (now, result)
    return result


async def _evidence_section(pool, slots, timings, name, fn):
    """Run one evidence read on its own pooled connection, slot-bounded."""
    started = time.monotonic()
    try:
        async with slots:
            async with pool.acquire() as conn:
                return await fn(conn)
    finally:
        timings[name] = round((time.monotonic() - started) * 1000)


async def _evidence_timed(slots, timings, name, coro_fn):
    """Slot-bounded timing for reads that manage their own connections."""
    started = time.monotonic()
    try:
        async with slots:
            return await coro_fn()
    finally:
        timings[name] = round((time.monotonic() - started) * 1000)


def _derive_paper_strategy_cohort(rows: list[dict], excluded_unverified: int = 0) -> dict:
    """Mirror Rust's closed-trade cohort policy; no history is explicitly Unproven."""
    trades = []
    for row in rows:
        try:
            pnl = Decimal(str(row["net_pnl_sol"]))
            closed_at_ms = int(row["closed_at_ms"])
        except (KeyError, ValueError, TypeError, InvalidOperation):
            raise ValueError("invalid_reconciled_closed_trade_cohort")
        if not pnl.is_finite() or closed_at_ms <= 0:
            raise ValueError("invalid_reconciled_closed_trade_cohort")
        trades.append((closed_at_ms, pnl))
    trades.sort(key=lambda item: item[0])
    if not trades:
        return {
            "cohort": "unproven", "closed_trades": 0, "net_pnl_sol": "0",
            "profit_factor": None, "active_30d_periods": 0, "positive_30d_periods": 0,
            "excluded_unverified": int(excluded_unverified),
        }
    net = sum((pnl for _, pnl in trades), Decimal(0))
    gross_profit = sum((pnl for _, pnl in trades if pnl > 0), Decimal(0))
    gross_loss = -sum((pnl for _, pnl in trades if pnl < 0), Decimal(0))
    profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
    periods: dict[int, Decimal] = {}
    for closed_at_ms, pnl in trades:
        period = closed_at_ms // (30 * 24 * 60 * 60 * 1000)
        periods[period] = periods.get(period, Decimal(0)) + pnl
    positive_periods = sum(1 for pnl in periods.values() if pnl > 0)
    enough_history = len(trades) >= 30 and len(periods) >= 2
    profitable = (
        enough_history and net > 0
        and ((profit_factor is not None and profit_factor >= Decimal("1.15"))
             or (profit_factor is None and gross_profit > 0))
        and positive_periods * 2 >= len(periods)
    )
    losing = enough_history and (
        net < 0 or (profit_factor is not None and profit_factor < 1)
    )
    cohort = "consistently_profitable" if profitable else "losing" if losing else "unproven"
    return {
        "cohort": cohort, "closed_trades": len(trades), "net_pnl_sol": str(net),
        "profit_factor": str(profit_factor) if profit_factor is not None else None,
        "active_30d_periods": len(periods), "positive_30d_periods": positive_periods,
        "excluded_unverified": int(excluded_unverified),
    }


def _sol_market_metrics(market: dict | None, authority_data: dict | None) -> dict:
    """Derive SOL-denominated screening metrics only for a verified wrapped-SOL quote pair."""
    empty = {"liquidity_sol": None, "market_cap_sol": None, "price_sol": None}
    if (not market or market.get("target_is_base") is not True
            or market.get("quote_token_address") != WRAPPED_SOL_MINT):
        return empty
    try:
        price = Decimal(str(market.get("price_native")))
        liquidity = Decimal(str(market.get("liquidity_quote")))
        if not price.is_finite() or price <= 0 or not liquidity.is_finite() or liquidity < 0:
            return empty
    except (InvalidOperation, TypeError, ValueError):
        return empty
    market_cap = None
    if authority_data is not None:
        try:
            supply_raw = Decimal(str(authority_data["supply_raw"]))
            decimals = int(authority_data["decimals"])
            if supply_raw > 0 and 0 <= decimals <= 18:
                candidate = price * supply_raw / (Decimal(10) ** decimals)
                if candidate.is_finite() and candidate > 0:
                    market_cap = str(candidate)
        except (KeyError, InvalidOperation, TypeError, ValueError):
            market_cap = None
    return {
        "liquidity_sol": str(liquidity),
        "market_cap_sol": market_cap,
        "price_sol": str(price),
    }


async def _body(request: web.Request) -> dict:
    try:
        value = await request.json()
    except Exception as exc:
        raise web.HTTPBadRequest(text="invalid JSON body") from exc
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text="JSON body must be an object")
    return value


async def authenticate(request: web.Request, required_scope: str) -> dict:
    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        raise web.HTTPUnauthorized(text="bearer token required")
    try:
        claims = verify_access_token(header[7:], request.app[JWT_SECRET_KEY])
        session_id = uuid.UUID(claims["sid"])
    except (ValueError, KeyError, TypeError):
        raise web.HTTPUnauthorized(text="invalid bearer token")
    if not has_scope(claims, required_scope):
        raise web.HTTPForbidden(text="insufficient token scope")
    async with request.app[POOL_KEY].acquire() as conn:
        session = await conn.fetchrow(
            """SELECT device_id,scopes,expires_at,revoked_at
               FROM collector_device_sessions WHERE session_id=$1""",
            session_id,
        )
    if (session is None or session["revoked_at"] is not None
            or session["expires_at"] <= datetime.now(timezone.utc)
            or session["device_id"] != claims["sub"]
            or not set(claims["scopes"]).issubset(set(session["scopes"]))):
        raise web.HTTPUnauthorized(text="device session is revoked or expired")
    return claims


async def _turnkey_status_for_response(account_id: str | None = None) -> dict:
    from .turnkey_signer import turnkey_connection_status
    return await turnkey_connection_status(expected_account_id=account_id)


async def turnkey_wallet_status(request: web.Request) -> web.Response:
    """Expose redacted Turnkey connectivity only; this endpoint cannot sign or send."""
    await authenticate(request, "wallet:read")
    async with request.app[POOL_KEY].acquire() as conn:
        account_id = await conn.fetchval(
            "SELECT account_id FROM paper_accounts ORDER BY created_at DESC LIMIT 1"
        )
    return web.json_response(await _turnkey_status_for_response(str(account_id) if account_id else None))


async def _paper_account_summary(conn, account_id) -> dict | None:
    """Read-only PAPER account figures for the device telemetry endpoint.

    Same derivation as paper_recovery.recover_account_snapshot (realized-only
    equity: starting capital plus realized PnL, minus open cost basis and the
    reserve fraction). No mark-to-market: open positions are carried at cost,
    so the available capital is an estimate, labelled as such. No new scope
    and no new route: telemetry already requires the device scope
    ``strategy:read`` and already selects this same latest account.
    """
    row = await conn.fetchrow(
        """SELECT a.account_id,a.account_mode,a.paused,a.entries_frozen,
                  a.entry_freeze_cause,a.starting_capital_sol::text AS starting_capital_sol,
                  a.reserve_fraction::text AS reserve_fraction,
                  COALESCE(SUM(p.realized_net_pnl_sol),0)::text AS realized_net_pnl_total_sol,
                  COALESCE(SUM(p.remaining_cost_basis_sol)
                           FILTER (WHERE p.status='open'),0)::text AS open_cost_basis_exposure_sol,
                  COUNT(*) FILTER (WHERE p.status='open') AS open_position_count,
                  COUNT(*) FILTER (WHERE p.status='closed') AS closed_position_count,
                  (SELECT COUNT(*) FROM paper_fills f
                     JOIN paper_positions pp ON pp.position_id=f.position_id
                    WHERE pp.account_id=a.account_id) AS fill_count,
                  COALESCE((SELECT SUM(f.realized_net_pnl_sol)::text FROM paper_fills f
                              JOIN paper_positions pp ON pp.position_id=f.position_id
                             WHERE pp.account_id=a.account_id AND f.side='sell'
                               AND f.occurred_at>=now()-interval '24 hours'), '0')
                    AS daily_realized_pnl_24h_sol
           FROM paper_accounts a
           LEFT JOIN paper_positions p ON p.account_id=a.account_id
           WHERE a.account_id=$1
           GROUP BY a.account_id,a.account_mode,a.paused,a.entries_frozen,
                    a.entry_freeze_cause,a.starting_capital_sol,a.reserve_fraction""",
        account_id,
    )
    if row is None:
        return None
    try:
        starting = Decimal(row["starting_capital_sol"])
        realized = Decimal(row["realized_net_pnl_total_sol"])
        open_exposure = Decimal(row["open_cost_basis_exposure_sol"])
        reserve_fraction = Decimal(row["reserve_fraction"])
        daily_pnl = Decimal(row["daily_realized_pnl_24h_sol"])
    except (InvalidOperation, TypeError, ValueError):
        return None
    equity = starting + realized
    reserve = equity * reserve_fraction
    available = max(Decimal("0"), equity - open_exposure - reserve)
    return {
        "account_id": str(row["account_id"]),
        "account_mode": row["account_mode"],
        "paused": bool(row["paused"]),
        "entries_frozen": bool(row["entries_frozen"]),
        "entry_freeze_cause": row["entry_freeze_cause"],
        "starting_capital_sol": str(starting),
        "realized_net_pnl_total_sol": str(realized),
        "open_cost_basis_exposure_sol": str(open_exposure),
        "estimated_available_capital_sol": str(available),
        "daily_realized_pnl_24h_sol": str(daily_pnl),
        "open_position_count": int(row["open_position_count"]),
        "closed_position_count": int(row["closed_position_count"]),
        "fill_count": int(row["fill_count"]),
        "mark_to_market_available": False,
        "equity_basis": "realized_only_no_mark_to_market",
    }


async def strategy_telemetry(request: web.Request) -> web.Response:
    await authenticate(request, "strategy:read")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchrow(
            """SELECT account_id,
                      CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'degraded' ELSE strategy_health_status END AS strategy_health_status,
                      CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'strategy_health_monitor_stale' ELSE strategy_health_reason END AS strategy_health_reason,
                      strategy_health_updated_at,entries_frozen
               FROM paper_accounts ORDER BY created_at DESC LIMIT 1"""
        )
        paper_account = None
        paper_runtime = None
        if account is not None:
            paper_account = await _paper_account_summary(conn, account["account_id"])
            heartbeat = await conn.fetchrow(
                """SELECT instance_id,status,cycle,last_error,
                          GREATEST(0,EXTRACT(EPOCH FROM (now()-last_seen_at))::INTEGER) AS heartbeat_age_seconds
                   FROM paper_runtime_heartbeats
                   WHERE account_id=$1
                   ORDER BY last_seen_at DESC,instance_id LIMIT 1""",
                account["account_id"],
            )
            if heartbeat is not None:
                age = heartbeat["heartbeat_age_seconds"]
                paper_runtime = {
                    "instance_id": heartbeat["instance_id"],
                    "reported_status": heartbeat["status"],
                    "cycle": int(heartbeat["cycle"]),
                    "heartbeat_age_seconds": age,
                    "alive": age is not None and age <= 30 and heartbeat["status"] in {"ready", "healthy"},
                    "last_error": heartbeat["last_error"],
                }
        health = None
        decisions = []
        if account is not None:
            health = await conn.fetchrow(
                """SELECT status,recent_trade_count,recent_mean_return::text,
                          recent_profit_factor::text,recent_mean_profit_score::text,
                          shadow_5m_count,shadow_5m_mean_return::text,
                          shadow_15m_count,shadow_15m_mean_return::text,
                          recommended_action,reasons,
                          (EXTRACT(EPOCH FROM evaluated_at)*1000)::BIGINT AS evaluated_at_ms
                   FROM paper_strategy_health_reports
                   WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
                account["account_id"],
            )
            decisions = await conn.fetch(
                """SELECT mint,action,score,reasons,observed_at_ms
                   FROM paper_strategy_observations WHERE account_id=$1
                   ORDER BY observed_at_ms DESC,observation_id DESC LIMIT 12""",
                account["account_id"],
            )
        candidate_counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked
               FROM paper_candidate_queue WHERE candidate_state<>'expired'"""
        )
        provider_ids = configured_provider_ids()
        feed_rows = await conn.fetch(
            """SELECT f.provider_id,f.connected,f.integrity_blocked,f.last_slot,f.last_error,
                      CASE WHEN f.last_heartbeat_at IS NULL THEN NULL
                           ELSE GREATEST(0,EXTRACT(EPOCH FROM (now()-f.last_heartbeat_at))::INTEGER)
                      END AS heartbeat_age_seconds,
                      events.latest_decoded_event_at,
                      CASE WHEN events.latest_decoded_event_at IS NULL THEN NULL
                           ELSE GREATEST(0,EXTRACT(EPOCH FROM (now()-events.latest_decoded_event_at))::INTEGER)
                      END AS decoded_event_age_seconds,
                      COALESCE(events.decoded_events_5m,0) AS decoded_events_5m
               FROM collector_feeds f
               LEFT JOIN LATERAL (
                 SELECT MAX(received_at) AS latest_decoded_event_at,
                        COUNT(*) FILTER (WHERE received_at>=now()-interval '5 minutes') AS decoded_events_5m
                 FROM collector_decoded_event_sources s
                 WHERE s.provider_id=f.provider_id
               ) events ON TRUE
               WHERE f.enabled=TRUE AND f.provider_id=ANY($1::text[])
               ORDER BY f.provider_id""",
            list(provider_ids),
        )
        agreement = await conn.fetchrow(
            """WITH event_keys AS (
                 SELECT e.signature,e.event_index,e.program_id,
                        COUNT(DISTINCT s.provider_id) AS providers
                 FROM collector_decoded_events e
                 JOIN collector_decoded_event_sources s
                   ON s.signature=e.signature AND s.event_index=e.event_index
                  AND s.program_id=e.program_id AND s.slot=e.slot
                 WHERE s.received_at>=now()-interval '5 minutes'
                   AND s.provider_id=ANY($1::text[])
                   AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
                   AND s.relation=e.relation AND s.instruction_name=e.instruction_name
                 GROUP BY e.signature,e.event_index,e.program_id,e.mint,e.actor_wallet,
                          e.relation,e.instruction_name
               )
               SELECT COUNT(*) AS observed_event_keys_5m,
                      COUNT(*) FILTER (WHERE providers=2) AS dual_provider_event_keys_5m,
                      COUNT(*) FILTER (WHERE providers=1) AS single_provider_event_keys_5m,
                      CASE WHEN COUNT(*)=0 THEN NULL
                           ELSE COUNT(*) FILTER (WHERE providers=2)*100.0/COUNT(*)
                      END AS agreement_coverage_pct
               FROM event_keys""",
            list(provider_ids),
        )
        learning_calibration = await _runtime_calibration_status(conn)
        pumpfun_observation = None
        if account is not None:
            pumpfun_observation = await conn.fetchrow(
                """SELECT w.public_key,o.status,o.payload,o.error_code,o.degraded,
                          (EXTRACT(EPOCH FROM o.fetched_at)*1000)::BIGINT AS fetched_at_ms
                   FROM paper_wallet_links w
                   LEFT JOIN LATERAL (
                     SELECT status,payload,error_code,degraded,fetched_at
                     FROM pumpfun_read_observations
                     WHERE wallet=w.public_key AND endpoint='portfolio-summary'
                     ORDER BY fetched_at DESC,observation_id DESC LIMIT 1
                   ) o ON TRUE
                   WHERE w.account_id=$1 AND w.verification_status='verified'
                     AND w.revoked_at IS NULL AND w.cluster='mainnet-beta'
                   ORDER BY w.verified_at DESC LIMIT 1""",
                account["account_id"],
            )
        # Audit 2026-12-19 observability (venue coverage, DB SLO, stage
        # latency): read-only aggregates over persisted rows, no RPC.
        # Last use of the connection, bounded and fail-soft so telemetry
        # itself never breaks or stalls on it; failure is named, never
        # reported as healthy zeros.
        try:
            audit_observability = await asyncio.wait_for(
                fetch_audit_observability(
                    conn,
                    disk_path=os.getenv("PUMPPILOT_OBSERVABILITY_DISK_PATH") or None,
                ),
                timeout=5,
            )
        except Exception:
            audit_observability = {
                "status": "unavailable",
                "reason": "audit_observability_query_failed_or_timed_out",
            }
    return web.json_response({
        "account_id": str(account["account_id"]) if account else None,
        "strategy_health_status": account["strategy_health_status"] if account else "unavailable",
        "strategy_health_reason": account["strategy_health_reason"] if account else None,
        "strategy_health_updated_at": _json_time(account["strategy_health_updated_at"]) if account else None,
        "entries_frozen": bool(account["entries_frozen"]) if account else True,
        "paper_account": paper_account,
        "paper_runtime": paper_runtime,
        "learning_calibration": learning_calibration,
        "audit_observability": audit_observability,
        "health_report": dict(health) if health else None,
        "recent_decisions": [{
            "mint": row["mint"], "action": row["action"], "score": row["score"],
            "reasons": row["reasons"], "observed_at_ms": row["observed_at_ms"],
        } for row in decisions],
        "candidate_counts": dict(candidate_counts),
        "feed_health": [{
            "provider_id": row["provider_id"],
            "connected": bool(row["connected"]),
            "integrity_blocked": bool(row["integrity_blocked"]),
            "last_slot": row["last_slot"],
            "last_error": row["last_error"],
            "heartbeat_age_seconds": row["heartbeat_age_seconds"],
            "latest_decoded_event_at": _json_time(row["latest_decoded_event_at"]) if row["latest_decoded_event_at"] else None,
            "decoded_event_age_seconds": row["decoded_event_age_seconds"],
            "decoded_events_5m": int(row["decoded_events_5m"] or 0),
            "transport_status": (
                "degraded" if not row["connected"] or row["integrity_blocked"]
                or row["heartbeat_age_seconds"] is None or row["heartbeat_age_seconds"] > 30
                else "connected"
            ),
            "event_stream_status": (
                "no_decoded_events" if row["latest_decoded_event_at"] is None
                else "stale" if row["decoded_event_age_seconds"] is None or row["decoded_event_age_seconds"] > 120
                else "fresh"
            ),
        } for row in feed_rows],
        "provider_agreement": {
            "window_seconds": 300,
            "observed_event_keys": int(agreement["observed_event_keys_5m"] or 0),
            "dual_provider_event_keys": int(agreement["dual_provider_event_keys_5m"] or 0),
            "single_provider_event_keys": int(agreement["single_provider_event_keys_5m"] or 0),
            "coverage_pct": float(agreement["agreement_coverage_pct"]) if agreement["agreement_coverage_pct"] is not None else None,
            "status": (
                "no_observations" if not agreement["observed_event_keys_5m"]
                else "degraded" if not agreement["dual_provider_event_keys_5m"]
                else "partial" if agreement["agreement_coverage_pct"] < 100
                else "quorum"
            ),
        },
        "turnkey_wallet": await _turnkey_status_for_response(str(account["account_id"]) if account else None),
        "pumpfun_readonly": ({
            "wallet": pumpfun_observation["public_key"],
            "status": pumpfun_observation["status"] or "pending",
            "error_code": pumpfun_observation["error_code"],
            "degraded": pumpfun_observation["degraded"],
            "fetched_at_ms": pumpfun_observation["fetched_at_ms"],
            "portfolio": (
                json.loads(pumpfun_observation["payload"])
                if isinstance(pumpfun_observation["payload"], str)
                else pumpfun_observation["payload"]
            ),
        } if pumpfun_observation else None),
    })


async def assistant_chat(request: web.Request) -> web.Response:
    claims = await authenticate(request, "assistant:chat")
    body = await _body(request)
    message = body.get("message")
    history = body.get("history", [])
    if not isinstance(message, str) or not 1 <= len(message.strip()) <= 2000:
        raise web.HTTPBadRequest(text="message_must_be_1_to_2000_characters")
    if not isinstance(history, list) or len(history) > 12:
        raise web.HTTPBadRequest(text="history_must_contain_at_most_12_messages")
    messages = []
    for item in history:
        if (not isinstance(item, dict) or set(item) != {"role", "content"}
                or item["role"] not in {"user", "assistant"}
                or not isinstance(item["content"], str) or len(item["content"]) > 2000):
            raise web.HTTPBadRequest(text="invalid_chat_history")
        messages.append({"role": item["role"], "content": item["content"]})
    base_url = os.getenv("PUMPPILOT_ASSISTANT_API_URL", "").strip()
    api_key = os.getenv("PUMPPILOT_ASSISTANT_API_KEY", "").strip()
    model = os.getenv("PUMPPILOT_ASSISTANT_MODEL", "").strip()
    if not base_url.startswith("https://") or not api_key or not model:
        raise web.HTTPServiceUnavailable(text="assistant_model_not_configured")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchrow(
            """SELECT account_id,strategy_health_status,strategy_health_reason,entries_frozen
               FROM paper_accounts ORDER BY strategy_health_updated_at DESC NULLS LAST,created_at DESC LIMIT 1"""
        )
        health = None
        recent_decisions = []
        if account is not None:
            health = await conn.fetchrow(
                """SELECT status,recent_trade_count,recent_mean_return::text,
                          recent_profit_factor::text,recent_mean_profit_score::text,shadow_5m_count,shadow_5m_mean_return::text,
                          shadow_15m_count,shadow_15m_mean_return::text,
                          recommended_action,reasons,
                          (EXTRACT(EPOCH FROM evaluated_at)*1000)::BIGINT AS evaluated_at_ms
                   FROM paper_strategy_health_reports
                   WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
                account["account_id"],
            )
            recent_decisions = await conn.fetch(
                """SELECT mint,action,score,reasons,observed_at_ms
                   FROM paper_strategy_observations WHERE account_id=$1
                   ORDER BY observed_at_ms DESC,observation_id DESC LIMIT 8""",
                account["account_id"],
            )
    async with request.app[POOL_KEY].acquire() as conn:
        candidate_counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked
               FROM paper_candidate_queue WHERE candidate_state<>'expired'"""
        )
        candidate_rows = await conn.fetch(
            """SELECT mint,candidate_state,preselection_score,dual_provider_flow_events,
                      unique_buyers_5m,market_data_age_ms,missing_evidence
               FROM paper_candidate_queue WHERE candidate_state<>'expired'
               ORDER BY preselection_score DESC,last_seen_at DESC LIMIT 8"""
        )
        pumpfun_observation = None
        if account is not None:
            pumpfun_observation = await conn.fetchrow(
                """SELECT w.public_key,o.status,o.payload,o.error_code,o.degraded,
                          (EXTRACT(EPOCH FROM o.fetched_at)*1000)::BIGINT AS fetched_at_ms
                   FROM paper_wallet_links w
                   LEFT JOIN LATERAL (
                     SELECT status,payload,error_code,degraded,fetched_at
                     FROM pumpfun_read_observations
                     WHERE wallet=w.public_key AND endpoint='portfolio-summary'
                     ORDER BY fetched_at DESC,observation_id DESC LIMIT 1
                   ) o ON TRUE
                   WHERE w.account_id=$1 AND w.verification_status='verified'
                     AND w.revoked_at IS NULL AND w.cluster='mainnet-beta'
                   ORDER BY w.verified_at DESC LIMIT 1""",
                account["account_id"],
            )
    context = {
        "candidate_queue": dict(candidate_counts),
        "candidate_shortlist": [{
            "mint": row["mint"], "state": row["candidate_state"],
            "preselection_score": row["preselection_score"],
            "dual_provider_flow_events": row["dual_provider_flow_events"],
            "unique_buyers_5m": row["unique_buyers_5m"],
            "market_data_age_ms": row["market_data_age_ms"],
            "missing_evidence": row["missing_evidence"],
        } for row in candidate_rows],
        "account_id": str(account["account_id"]) if account else None,
        "strategy_health": dict(health) if health else {
            "status": account["strategy_health_status"] if account else "unavailable"
        },
        "entries_frozen": bool(account["entries_frozen"]) if account else True,
        "recent_decisions": [{
            "mint": row["mint"], "action": row["action"], "score": row["score"],
            "reasons": row["reasons"], "observed_at_ms": row["observed_at_ms"],
        } for row in recent_decisions],
        "turnkey_wallet": await _turnkey_status_for_response(),
        "pumpfun_readonly": ({
            "wallet": pumpfun_observation["public_key"],
            "status": pumpfun_observation["status"] or "pending",
            "error_code": pumpfun_observation["error_code"],
            "degraded": pumpfun_observation["degraded"],
            "fetched_at_ms": pumpfun_observation["fetched_at_ms"],
            "portfolio": (
                json.loads(pumpfun_observation["payload"])
                if isinstance(pumpfun_observation["payload"], str)
                else pumpfun_observation["payload"]
            ),
        } if pumpfun_observation else None),
    }
    system = (
        "Eres el asistente operativo de PumpPilot, un sistema de análisis y trading Solana. "
        "Responde en español, de forma breve y verificable. Usa el contexto de estado adjunto. "
        "Distingue datos reales reconciliados, señales on-chain y etiquetas shadow. "
        "No inventes cotizaciones, operaciones, saldos ni resultados. No afirmes que hay trading real activo. "
        "El modo live permanece deshabilitado hasta que se verifiquen wallet, firma, límites y autorización. "
        "No reveles razonamiento interno privado; ofrece únicamente motivos resumidos, reglas aplicadas y acciones observables. "
        "Si faltan datos, dilo explícitamente. Contexto actual: " + json.dumps(context, separators=(",", ":"), default=str)
    )
    outbound = [{"role": "system", "content": system}]
    outbound.extend(messages[-12:])
    outbound.append({"role": "user", "content": message.strip()})
    timeout = ClientTimeout(total=20)
    try:
        async with ClientSession(timeout=timeout) as session:
            async with session.post(
                base_url,
                headers={"Authorization": "Bearer " + api_key, "Content-Type": "application/json"},
                json={"model": model, "messages": outbound, "temperature": 0.2},
            ) as response:
                if response.status >= 500 or response.status == 429:
                    raise web.HTTPServiceUnavailable(text="assistant_provider_temporarily_unavailable")
                if response.status != 200:
                    raise web.HTTPBadGateway(text="assistant_provider_request_failed")
                payload = await response.json(content_type=None)
        answer = payload["choices"][0]["message"]["content"]
        if not isinstance(answer, str) or not answer.strip() or len(answer) > 8000:
            raise ValueError("invalid_assistant_response")
    except web.HTTPException:
        raise
    except Exception:
        raise web.HTTPBadGateway(text="assistant_response_unavailable") from None
    return web.json_response({"answer": answer.strip(), "context": context})


async def health(request: web.Request) -> web.Response:
    try:
        async with request.app[POOL_KEY].acquire() as conn:
            await conn.fetchval("SELECT 1")
        return web.json_response({"status": "ok", "service": "pumppilot-collector-api"})
    except Exception:
        return web.json_response({"status": "unavailable"}, status=503)


async def pair_device(request: web.Request) -> web.Response:
    body = await _body(request)
    code = body.get("pairing_code")
    device_id = body.get("device_id")
    if not isinstance(code, str) or not 32 <= len(code) <= 128:
        raise web.HTTPUnauthorized(text="invalid pairing code")
    if not isinstance(device_id, str) or not 1 <= len(device_id) <= 128:
        raise web.HTTPBadRequest(text="invalid device_id")
    refresh = secrets.token_urlsafe(48)
    session_id = uuid.uuid4()
    expires_at = datetime.now(timezone.utc) + timedelta(days=REFRESH_TTL_DAYS)
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            pairing = await conn.fetchrow(
                """UPDATE collector_pairing_codes SET used_at=now()
                   WHERE code_hash=$1 AND used_at IS NULL AND expires_at>now()
                   RETURNING scopes""",
                hash_secret(code),
            )
            if pairing is None:
                raise web.HTTPUnauthorized(text="pairing code is invalid, expired or already used")
            scopes = list(pairing["scopes"])
            await conn.execute(
                """INSERT INTO collector_device_sessions
                   (session_id,device_id,refresh_token_hash,scopes,expires_at)
                   VALUES($1,$2,$3,$4,$5)""",
                session_id, device_id, hash_secret(refresh), scopes, expires_at,
            )
    access = issue_access_token(request.app[JWT_SECRET_KEY], device_id, str(session_id), scopes)
    return web.json_response({
        "access_token": access, "refresh_token": refresh,
        "token_type": "Bearer", "expires_in": ACCESS_TTL_SECONDS,
        "refresh_expires_at": expires_at.isoformat(), "scopes": scopes,
    })


async def refresh_device(request: web.Request) -> web.Response:
    body = await _body(request)
    old_refresh = body.get("refresh_token")
    if not isinstance(old_refresh, str) or not 32 <= len(old_refresh) <= 256:
        raise web.HTTPUnauthorized(text="invalid refresh token")
    new_refresh = secrets.token_urlsafe(48)
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            session = await conn.fetchrow(
                """SELECT session_id,device_id,scopes,expires_at,revoked_at
                   FROM collector_device_sessions WHERE refresh_token_hash=$1 FOR UPDATE""",
                hash_secret(old_refresh),
            )
            if (session is None or session["revoked_at"] is not None
                    or session["expires_at"] <= datetime.now(timezone.utc)):
                raise web.HTTPUnauthorized(text="refresh session is revoked or expired")
            await conn.execute(
                """UPDATE collector_device_sessions SET refresh_token_hash=$2,last_used_at=now()
                   WHERE session_id=$1""",
                session["session_id"], hash_secret(new_refresh),
            )
    access = issue_access_token(
        request.app[JWT_SECRET_KEY], session["device_id"],
        str(session["session_id"]), list(session["scopes"]),
    )
    return web.json_response({
        "access_token": access, "refresh_token": new_refresh,
        "token_type": "Bearer", "expires_in": ACCESS_TTL_SECONDS,
        "refresh_expires_at": session["expires_at"].isoformat(),
        "scopes": list(session["scopes"]),
    })


async def revoke_device(request: web.Request) -> web.Response:
    body = await _body(request)
    refresh = body.get("refresh_token")
    if not isinstance(refresh, str):
        raise web.HTTPBadRequest(text="refresh_token required")
    async with request.app[POOL_KEY].acquire() as conn:
        result = await conn.execute(
            """UPDATE collector_device_sessions SET revoked_at=now()
               WHERE refresh_token_hash=$1 AND revoked_at IS NULL""",
            hash_secret(refresh),
        )
    return web.json_response({"revoked": result.endswith(" 1")})



async def graph_cursor(request: web.Request) -> web.Response:
    await authenticate(request, "graph:read")
    async with request.app[POOL_KEY].acquire() as conn:
        cursor = await conn.fetchval("SELECT COALESCE(MAX(id),0) FROM collector_decoded_event_sources")
    return web.json_response({"stream_cursor": int(cursor or 0)})


async def graph_neighborhood(request: web.Request) -> web.Response:
    claims = await authenticate(request, "graph:read")
    provider_ids = configured_provider_ids()
    entity_id = request.query.get("entity_id", "")
    if not 32 <= len(entity_id) <= 64 or any(c not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for c in entity_id):
        raise web.HTTPBadRequest(text="entity_id must be a base58 public key")
    try:
        limit = int(request.query.get("limit", "50"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid limit")
    limit = max(1, min(limit, MAX_GRAPH_EDGES))
    async with request.app[POOL_KEY].acquire() as conn:
        entity = await conn.fetchrow(
            """SELECT entity_id,entity_kind,label,first_seen_at,last_seen_at
               FROM wallet_graph_nodes WHERE entity_id=$1""", entity_id
        )
        if entity is None:
            raise web.HTTPNotFound(text="graph entity not found")
        # Capture the cursor before the neighborhood snapshot. Any event committed
        # after this point is replayed by the stream, even if the edge summary also sees it.
        stream_cursor = await conn.fetchval(
            "SELECT COALESCE(MAX(id),0) FROM collector_decoded_event_sources"
        )
        edges = await conn.fetch(
            """SELECT g.id,g.from_entity_id,g.to_entity_id,g.relation,g.first_seen_at,g.last_seen_at,
                      g.event_count,g.confidence,g.amount_quote_total,
                      q.curve_address,q.slot AS liquidity_slot,
                      q.virtual_token_reserves::text AS virtual_token_reserves,
                      q.virtual_quote_reserves::text AS virtual_quote_reserves,
                      q.real_token_reserves::text AS real_token_reserves,
                      q.real_quote_reserves::text AS real_quote_reserves,
                      q.quote_size_lamports,q.buy_tokens_raw_gross::text AS buy_tokens_raw_gross,
                      q.sell_quote_lamports_gross::text AS sell_quote_lamports_gross,
                      q.buy_impact_pct_gross::text AS buy_impact_pct_gross,
                      q.sell_impact_pct_gross::text AS sell_impact_pct_gross,
                      q.provider_quorum AS liquidity_provider_quorum,
                      q.fee_schedule_complete AS liquidity_fee_schedule_complete,
                      q.execution_ready AS liquidity_execution_ready,q.net_quote_payload AS liquidity_net_quote,
                      q.observed_at AS liquidity_observed_at,
                      ps.pool_address AS pumpswap_pool_address,ps.slot AS pumpswap_slot,
                      ps.quote_payload AS pumpswap_quote_payload,
                      ps.fee_provenance AS pumpswap_fee_provenance,
                      ps.observed_at AS pumpswap_observed_at
               FROM wallet_graph_edges g
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes
                 WHERE curve_address=$1 OR curve_address=CASE
                   WHEN g.from_entity_id=$1 THEN g.to_entity_id ELSE g.from_entity_id END
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_pumpswap_quotes
                 WHERE mint IN (g.from_entity_id,g.to_entity_id)
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) ps ON TRUE
               WHERE g.from_entity_id=$1 OR g.to_entity_id=$1
               ORDER BY g.last_seen_at DESC LIMIT $2""",
            entity_id, limit,
        )
        edge_ids = [int(edge["id"]) for edge in edges]
        node_ids = {entity_id}
        for edge in edges:
            node_ids.add(edge["from_entity_id"])
            node_ids.add(edge["to_entity_id"])
        nodes = await conn.fetch(
            """SELECT entity_id,entity_kind,label,first_seen_at,last_seen_at
               FROM wallet_graph_nodes WHERE entity_id=ANY($1::text[])""",
            list(node_ids),
        )
        evidence = []
        if edge_ids:
            evidence = await conn.fetch(
                """SELECT e.edge_id,e.provider_id,e.signature,e.slot,e.event_index,e.observed_at,
                          e.received_at,e.confidence,e.note,
                          COALESCE((
                            SELECT MAX(pair_counts.provider_count)
                            FROM (
                              SELECT COUNT(DISTINCT s.provider_id) AS provider_count
                              FROM collector_decoded_events de
                              JOIN collector_decoded_event_sources s
                                ON s.signature=de.signature AND s.event_index=de.event_index
                               AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                               AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                               AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                              WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                              GROUP BY de.program_id
                            ) pair_counts
                          ),0) AS provider_agreement_count
                   FROM wallet_graph_evidence e WHERE e.edge_id=ANY($1::bigint[])
                     AND EXISTS (
                       SELECT 1
                       FROM collector_decoded_events de
                       JOIN collector_decoded_event_sources s
                         ON s.signature=de.signature AND s.event_index=de.event_index
                        AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                        AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                        AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                       WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                       GROUP BY de.program_id
                       HAVING COUNT(DISTINCT s.provider_id)>=1
                     )
                   ORDER BY e.observed_at DESC LIMIT 300""",
                edge_ids, list(provider_ids),
            )
    evidence_by_edge = {}
    for item in evidence:
        evidence_by_edge.setdefault(int(item["edge_id"]), []).append({
            "provider_id": item["provider_id"], "signature": item["signature"],
            "slot": item["slot"], "event_index": item["event_index"],
            "observed_at": _json_time(item["observed_at"]),
            "received_at": _json_time(item["received_at"]),
            "provider_agreement_count": int(item["provider_agreement_count"]),
            "provider_quorum": int(item["provider_agreement_count"]) == 2,
            "confidence": item["confidence"], "note": item["note"],
        })
    return web.json_response({
        "entity": entity_id,
        "nodes": [{
            "id": n["entity_id"], "kind": n["entity_kind"], "label": n["label"],
            "first_seen_at": _json_time(n["first_seen_at"]),
            "last_seen_at": _json_time(n["last_seen_at"]),
        } for n in nodes],
        "edges": [{
            "id": int(e["id"]), "from": e["from_entity_id"], "to": e["to_entity_id"],
            "relation": e["relation"], "event_count": e["event_count"],
            "amount_quote_total": str(e["amount_quote_total"]),
            "confidence": e["confidence"],
            "first_seen_at": _json_time(e["first_seen_at"]),
            "last_seen_at": _json_time(e["last_seen_at"]),
            "derived_market_structure": e["relation"] == "trades_in" and int(e["event_count"]) == 0,
            "liquidity": ({
                "source": "pumpfun_bonding_curve_onchain_rpc",
                "curve_address": e["curve_address"],
                "slot": e["liquidity_slot"],
                "virtual_token_reserves": e["virtual_token_reserves"],
                "virtual_quote_reserves": e["virtual_quote_reserves"],
                "real_token_reserves": e["real_token_reserves"],
                "real_quote_reserves": e["real_quote_reserves"],
                "quote_size_lamports": e["quote_size_lamports"],
                "buy_tokens_raw_gross": e["buy_tokens_raw_gross"],
                "sell_quote_lamports_gross": e["sell_quote_lamports_gross"],
                "buy_impact_pct_gross": e["buy_impact_pct_gross"],
                "sell_impact_pct_gross": e["sell_impact_pct_gross"],
                "provider_quorum": e["liquidity_provider_quorum"],
                "fee_schedule_complete": e["liquidity_fee_schedule_complete"],
                "execution_ready": e["liquidity_execution_ready"],
                "net_quote": e["liquidity_net_quote"],
                "observed_at": _json_time(e["liquidity_observed_at"]),
            } if e["curve_address"] else None),
            "pumpswap_quote": ({
                "venue": "pump_swap",
                "pool_address": e["pumpswap_pool_address"],
                "slot": e["pumpswap_slot"],
                "quote": e["pumpswap_quote_payload"],
                "fee_provenance": e["pumpswap_fee_provenance"],
                "observed_at": _json_time(e["pumpswap_observed_at"]),
                "execution_ready": False,
            } if e["pumpswap_pool_address"] else None),
            "evidence": evidence_by_edge.get(int(e["id"]), []),
        } for e in edges],
        "stream_cursor": int(stream_cursor or 0),
        "confidence_semantics": "Observed instruction evidence strength, not beneficial ownership or a calibrated probability.",
        "scope": "one-hop neighborhood",
        "requested_by": claims["sub"],
    })



async def graph_stream(request: web.Request) -> web.StreamResponse:
    await authenticate(request, "graph:read")
    provider_ids = configured_provider_ids()
    try:
        cursor = int(request.query["after_id"]) if "after_id" in request.query else None
        if cursor is not None and cursor < 0:
            raise ValueError()
    except ValueError:
        raise web.HTTPBadRequest(text="after_id must be a non-negative integer")
    slots = request.app[GRAPH_STREAM_SLOTS_KEY]
    try:
        await asyncio.wait_for(slots.acquire(), timeout=0.1)
    except asyncio.TimeoutError:
        raise web.HTTPServiceUnavailable(text="graph stream capacity reached")
    try:
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=16 * 1024, autoping=True)
        await ws.prepare(request)
        pool = request.app[POOL_KEY]
        if cursor is None:
            async with pool.acquire() as conn:
                cursor = int(await conn.fetchval("SELECT COALESCE(MAX(id),0) FROM collector_decoded_event_sources") or 0)
        last_auth_check = asyncio.get_running_loop().time()
        while not ws.closed:
            now = asyncio.get_running_loop().time()
            if now - last_auth_check >= 30:
                try:
                    await authenticate(request, "graph:read")
                except web.HTTPException:
                    await ws.send_json({"type": "error", "error": "session_auth_expired"})
                    await ws.close(code=1008, message=b"session authentication expired")
                    break
                last_auth_check = now
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    """SELECT s.id,s.signature,s.event_index,s.program_id,s.relation,
                              s.actor_wallet,s.mint,s.provider_id,s.slot,
                              COALESCE(s.observed_at,e.observed_at) AS observed_at,s.received_at,
                              (SELECT COUNT(DISTINCT q.provider_id)
                               FROM collector_decoded_event_sources q
                               WHERE q.signature=s.signature AND q.event_index=s.event_index
                                 AND q.program_id=s.program_id AND q.slot=s.slot
                                 AND q.mint=s.mint AND q.actor_wallet=s.actor_wallet
                                 AND q.relation=s.relation AND q.instruction_name=s.instruction_name
                                 AND q.provider_id=ANY($2::text[])) AS provider_agreement_count
                       FROM collector_decoded_event_sources s
                       JOIN collector_decoded_events e
                         ON e.signature=s.signature AND e.event_index=s.event_index
                        AND e.program_id=s.program_id
                       WHERE s.id>$1 AND s.provider_id=ANY($2::text[])
                       ORDER BY s.id LIMIT 100""",
                    cursor, list(provider_ids),
                )
            if rows:
                for row in rows:
                    observed = row["observed_at"] or row["received_at"]
                    await ws.send_json({
                        "type": "wallet.graph.edge",
                        "event_id": int(row["id"]), "stream_cursor": int(row["id"]),
                        "from": row["actor_wallet"], "to": row["mint"],
                        "relation": row["relation"], "signature": row["signature"],
                        "event_index": row["event_index"], "provider_id": row["provider_id"],
                        "slot": row["slot"],
                        "observed_at_ms": int(observed.timestamp() * 1000),
                        "provider_agreement_count": int(row["provider_agreement_count"] or 0),
                        "provider_quorum": int(row["provider_agreement_count"] or 0) >= 2,
                        "evidence_status": (
                            "dual_provider_confirmed"
                            if int(row["provider_agreement_count"] or 0) >= 2
                            else "single_provider_observation"
                        ),
                        "confidence_semantics": "provider quorum status, not a probability",
                        "program_id": row["program_id"],
                    })
                    cursor = int(row["id"])
            else:
                await asyncio.sleep(0.5)
        return ws
    finally:
        slots.release()



async def wallet_funding_paths(request: web.Request) -> web.Response:
    """Return bounded, dual-provider-confirmed direct transfer paths for a wallet."""
    await authenticate(request, "wallet:read")
    wallet = request.query.get("wallet", "")
    if not 32 <= len(wallet) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in wallet
    ):
        raise web.HTTPBadRequest(text="wallet must be a base58 public key")
    try:
        max_hops = int(request.query.get("max_hops", "3"))
        max_age_seconds = int(request.query.get("max_age_seconds", "3600"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid funding path bounds")
    direction = request.query.get("direction", "incoming")
    if not 1 <= max_hops <= 5 or not 1 <= max_age_seconds <= 86400:
        raise web.HTTPBadRequest(text="funding path bounds out of range")
    if direction not in {"incoming", "outgoing"}:
        raise web.HTTPBadRequest(text="direction must be incoming or outgoing")
    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT source_wallet,destination_wallet,asset_mint,amount_raw::text AS amount_raw,
                      decimals,transfer_kind,observed_at,evidence_status
               FROM collector_wallet_funding_links
               WHERE provider_agreement_count=2
                 AND observed_at >= now()-($1::int * interval '1 second')
                 AND observed_at <= now()
                 AND EXISTS (
                   SELECT 1 FROM collector_transfer_observations t
                   WHERE t.signature=collector_wallet_funding_links.signature
                     AND t.event_index=collector_wallet_funding_links.event_index
                     AND t.program_id=collector_wallet_funding_links.program_id
                     AND t.slot=collector_wallet_funding_links.slot
                     AND t.provider_id=ANY($2::text[])
                   GROUP BY t.signature,t.event_index,t.program_id
                   HAVING COUNT(DISTINCT t.provider_id)=2
                     AND COUNT(DISTINCT (
                       t.source_wallet,t.destination_wallet,t.asset_mint,t.amount_raw,
                       t.decimals,t.transfer_kind
                     ))=1
                 )
               ORDER BY observed_at DESC LIMIT 5000""",
            max_age_seconds, list(provider_ids),
        )
    from .onchain_flows import trace_funding_paths
    transfers = [dict(row) for row in rows]
    result = trace_funding_paths(transfers, wallet, max_hops=max_hops,
                                 max_age_seconds=max_age_seconds, direction=direction)
    return web.json_response({
        **result,
        "provider_agreement_required": 2,
        "interpretation": "observed_direct_transfers_not_proven_common_ownership_or_source_of_wealth",
    })


async def wallet_balance_ledger(request: web.Request) -> web.Response:
    """Expose raw observed balance deltas; never aggregate them into realized PnL."""
    claims = await authenticate(request, "wallet:read")
    wallet = request.query.get("wallet", "")
    if not 32 <= len(wallet) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in wallet
    ):
        raise web.HTTPBadRequest(text="wallet must be a base58 public key")
    mint = request.query.get("mint")
    if mint is not None and (
        not 32 <= len(mint) <= 64 or any(
            char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
            for char in mint
        )
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")
    try:
        limit = int(request.query.get("limit", "100"))
        before_id = int(request.query.get("before_id", "0"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid ledger pagination")
    if not 1 <= limit <= 200 or before_id < 0:
        raise web.HTTPBadRequest(text="limit must be 1..200 and before_id non-negative")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT id,signature,slot,event_index,program_id,provider_id,
                      actor_wallet,mint,relation,
                      token_delta_raw::text AS token_delta_raw,token_decimals,
                      quote_mint,quote_delta_raw::text AS quote_delta_raw,quote_decimals,
                      quote_delta_attribution,wallet_lamport_delta_raw::text AS wallet_lamport_delta_raw,
                      transaction_fee_lamports::text AS transaction_fee_lamports,
                      actor_paid_fee_lamports::text AS actor_paid_fee_lamports,
                      fee_payer_wallet,direction_consistent,quote_direction_consistent,
                      balance_status,details,observed_at,received_at
               FROM collector_event_balance_deltas
               WHERE actor_wallet=$1 AND ($2::text IS NULL OR mint=$2)
                 AND ($3::bigint=0 OR id<$3)
               ORDER BY id DESC LIMIT $4""",
            wallet, mint, before_id, limit + 1,
        )
    has_more = len(rows) > limit
    page = rows[:limit]
    return web.json_response({
        "wallet": wallet,
        "mint_filter": mint,
        "entries": [{
            "id": int(row["id"]), "signature": row["signature"],
            "slot": row["slot"], "event_index": row["event_index"],
            "program_id": row["program_id"], "provider_id": row["provider_id"],
            "actor_wallet": row["actor_wallet"], "mint": row["mint"],
            "relation": row["relation"], "token_delta_raw": row["token_delta_raw"],
            "token_decimals": row["token_decimals"], "quote_mint": row["quote_mint"],
            "quote_delta_raw": row["quote_delta_raw"], "quote_decimals": row["quote_decimals"],
            "quote_delta_attribution": row["quote_delta_attribution"],
            "wallet_lamport_delta_raw": row["wallet_lamport_delta_raw"],
            "transaction_fee_lamports": row["transaction_fee_lamports"],
            "actor_paid_fee_lamports": row["actor_paid_fee_lamports"],
            "fee_payer_wallet": row["fee_payer_wallet"],
            "direction_consistent": row["direction_consistent"],
            "quote_direction_consistent": row["quote_direction_consistent"],
            "balance_status": row["balance_status"], "details": (json.loads(row["details"]) if isinstance(row["details"], str) else row["details"]),
            "observed_at": _json_time(row["observed_at"]),
            "received_at": _json_time(row["received_at"]),
        } for row in page],
        "next_before_id": int(page[-1]["id"]) if has_more and page else None,
        "has_more": has_more,
        "interpretation": {
            "is_realized_pnl": False,
            "amount_semantics": "owner-level net transaction deltas, not instruction-level swap amounts",
            "native_sol_semantics": "wallet lamport change can include rent and unrelated transfers",
            "fee_semantics": "transaction fee only; priority fee decomposition is not available",
            "missing_or_ambiguous_values": "remain null and are not imputed",
        },
        "requested_by": claims["sub"],
    })



def _mono_provider_candle_suffix(rows, minimum: int = 35):
    """Newest contiguous mono-provider candle suffix, if it alone
    reaches the 35-candle gate (batch 20).

    Production 2026-12-24: 238/314 hot evidence lines failed OHLCV
    only on mixed provider provenance -- an older provider's candles
    prefixed a complete recent window from one provider, and the
    whole component was invalidated. Trimming to the newest
    mono-provider suffix (like the stale-fetch prefix trim) keeps
    provenance honest: every delivered candle still carries its
    provider and fetch time, gaps/staleness still fail closed, and
    a suffix below the gate changes nothing.
    """
    rows = list(rows)
    if len(rows) < minimum:
        return rows
    # Contiguous suffix first: one historical gap must not poison
    # an otherwise complete recent window. A suffix below the
    # gate changes nothing: return the original rows so the
    # caller still names the gap instead of insufficient candles.
    start = len(rows) - 1
    for i in range(len(rows) - 1, 0, -1):
        if int((rows[i]["candle_opened_at"]
                - rows[i - 1]["candle_opened_at"]).total_seconds()) != 60:
            break
        start = i - 1
    if len(rows) - start < minimum:
        return rows
    rows = rows[start:]
    provider = rows[-1]["provider"]
    if not isinstance(provider, str) or not provider.strip():
        return rows
    start = len(rows) - 1
    while start > 0 and rows[start - 1]["provider"] == provider:
        start -= 1
    if len(rows) - start >= minimum:
        return rows[start:]
    return rows


async def internal_ohlcv_candles(request: web.Request) -> web.Response:
    """HMAC-authenticated OHLCV history for the private paper supervisor."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")
    try:
        limit = int(request.query.get("limit", "120"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid candle limit")
    if not 35 <= limit <= 300:
        raise web.HTTPBadRequest(text="candle limit must be between 35 and 300")
    async with request.app[POOL_KEY].acquire() as conn:
        # Shared sticky-pair selection (collector/gecko_ohlcv.py):
        # the pair read here is the pair the OHLCV claim polls.
        pair = await conn.fetchrow(sticky_best_pair_sql("$1"), mint)
        if pair is None:
            return web.json_response({
                "source": "collector_ohlcv_candles", "timeframe_seconds": 60,
                "provider_ids": [], "provider_consistent": False,
                "pair_address": None, "fresh": False, "reason": "no_recent_pair",
                "candles": [],
            })
        rows = await conn.fetch(
            """SELECT candle_opened_at,open_usd::text,high_usd::text,
                      low_usd::text,close_usd::text,volume_usd::text,
                      provider,fetched_at
               FROM collector_ohlcv_candles
               WHERE token_mint=$1 AND pair_address=$2 AND timeframe_seconds=60
                 AND candle_opened_at <= now()-interval '60 seconds'
               ORDER BY candle_opened_at DESC LIMIT $3""",
            mint, pair["pair_address"], limit,
        )
    ordered = _mono_provider_candle_suffix(list(reversed(rows)))
    gaps = [
        (b["candle_opened_at"]-a["candle_opened_at"]).total_seconds()
        for a,b in zip(ordered, ordered[1:])
    ]
    latest_age = (
        (datetime.now(timezone.utc) - (ordered[-1]["candle_opened_at"] + timedelta(seconds=60))).total_seconds()
        if ordered else None
    )
    gap_free = all(gap == 60 for gap in gaps)
    fresh = bool(
        len(ordered) >= 35 and latest_age is not None
        and 0 <= latest_age <= 120 and gap_free
    )
    reason = None
    if len(ordered) < 35:
        reason = "insufficient_closed_candles"
    elif latest_age is None or latest_age < 0 or latest_age > 120:
        reason = "stale_candles"
    elif not gap_free:
        reason = "candle_gap"
    providers = sorted({row["provider"] for row in ordered if row["provider"]})
    provider_consistent = len(providers) == 1
    if not provider_consistent and fresh:
        fresh = False
        reason = "mixed_or_missing_candle_providers"
    return web.json_response({
        "source": "collector_ohlcv_candles", "timeframe_seconds": 60,
        "provider_ids": providers, "provider_consistent": provider_consistent,
        "pair_address": pair["pair_address"], "fresh": fresh,
        "reason": reason, "latest_age_seconds": latest_age,
        "max_gap_seconds": max(gaps, default=0),
        "candles": [{
            "opened_at_ms": int(row["candle_opened_at"].timestamp() * 1000),
            "open": row["open_usd"], "high": row["high_usd"],
            "low": row["low_usd"], "close": row["close_usd"],
            "volume": row["volume_usd"], "provider": row["provider"],
            "fetched_at": _json_time(row["fetched_at"]),
        } for row in ordered],
    })


async def internal_market_context(request: web.Request) -> web.Response:
    """HMAC-authenticated, read-only market context for the paper supervisor."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """WITH ranked AS (
                 SELECT pair_address,price_usd,liquidity_usd,observed_at,
                        row_number() OVER (PARTITION BY pair_address ORDER BY observed_at DESC) AS rn
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND observed_at >= now()-interval '1 hour'
               ), best AS (
                 SELECT pair_address FROM ranked WHERE rn=1
                 ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC LIMIT 1
               )
               SELECT r.pair_address,r.price_usd::text AS price_usd,
                      r.liquidity_usd::text AS liquidity_usd,r.observed_at,r.rn
               FROM ranked r JOIN best b USING(pair_address)
               WHERE r.rn<=2 ORDER BY r.rn""",
            mint,
        )
        provider_ids = configured_provider_ids()
        feeds = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE enabled=TRUE AND provider_id=ANY($1::text[])
               ORDER BY provider_id""",
            list(provider_ids),
        ) if provider_ids else []
        onchain = await conn.fetchrow(
            """WITH event_rows AS (
                 SELECT e.relation,e.actor_wallet,e.observed_at,
                        COALESCE(src.matching_provider_count,0) AS matching_provider_count
                 FROM collector_decoded_events e
                 LEFT JOIN LATERAL (
                   SELECT COUNT(DISTINCT s.provider_id) FILTER (
                     WHERE s.slot=e.slot AND s.mint=e.mint
                       AND s.actor_wallet=e.actor_wallet AND s.relation=e.relation
                       AND s.instruction_name=e.instruction_name
                   ) AS matching_provider_count
                   FROM collector_decoded_event_sources s
                   WHERE s.signature=e.signature AND s.event_index=e.event_index
                     AND s.program_id=e.program_id AND s.slot=e.slot
                     AND s.provider_id=ANY($2::text[])
                 ) src ON TRUE
                 WHERE e.mint=$1 AND e.observed_at >= now()-interval '5 minutes'
                   AND e.observed_at <= now()
               ), creator AS (
                 SELECT creator FROM token_launches WHERE mint=$1
               )
               SELECT COUNT(*) AS event_count_5m,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE relation='bought' AND observed_at >= now()-interval '30 seconds'
                      ) AS unique_buyers_30s,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE relation='sold' AND observed_at >= now()-interval '30 seconds'
                      ) AS unique_sellers_30s,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE relation='bought' AND observed_at < now()-interval '30 seconds'
                          AND observed_at >= now()-interval '60 seconds'
                      ) AS unique_buyers_previous_30s,
                      COUNT(DISTINCT actor_wallet) FILTER (WHERE relation='bought') AS unique_buyers_5m,
                      COUNT(DISTINCT actor_wallet) FILTER (WHERE relation='sold') AS unique_sellers_5m,
                      CASE WHEN (SELECT creator FROM creator) IS NULL THEN NULL
                           ELSE COALESCE(BOOL_OR(
                             relation='sold' AND actor_wallet=(SELECT creator FROM creator)
                             AND observed_at >= now()-interval '60 seconds'
                           ),FALSE) END AS creator_sold_60s,
                      CASE WHEN COUNT(*)=0 THEN NULL
                           ELSE COUNT(*) FILTER (WHERE matching_provider_count>=2)*100.0/COUNT(*)
                      END AS provider_agreement_coverage_pct,
                      MAX(observed_at) AS latest_event_at
               FROM event_rows""",
            mint, list(provider_ids),
        )
        # Flow-gate coverage semantics: provider_coverage_pct is
        # valid dual-provider quote-attributed events over a denominator of
        # every capital-flow event in the window EXCEPT dual-provider
        # native-SOL legacy curve sells whose quote is unattributable by
        # construction (details.missing_quote_kind, see onchain_flows).
        # Those excluded events are still counted/exposed below and never
        # count as valid/seller/net-flow evidence. Ambiguous events,
        # unattributed missing_quote events and any single-source event
        # (including a single-source by-construction sell) stay in the
        # denominator, so coverage stays below 100 and the gate blocks.
        # A zero denominator (no attributable events at all) yields NULL
        # coverage, never a fabricated 100.
        capital_flow = await conn.fetchrow(
            """WITH evidence AS (
                 SELECT f.*,COALESCE(src.provider_count,0) AS provider_count
                 FROM collector_capital_flow_events f
                 LEFT JOIN LATERAL (
                   SELECT COUNT(DISTINCT provider_id) AS provider_count
                   FROM collector_decoded_event_sources s
                   WHERE s.signature=f.signature AND s.event_index=f.event_index
                     AND s.program_id=f.program_id
                     AND s.provider_id=ANY($2::text[]) AND s.slot=f.slot
                     AND s.mint=f.token_mint AND s.actor_wallet=f.actor_wallet
                     AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END
                 ) src ON TRUE
                 WHERE f.token_mint=$1
                   AND f.observed_at >= now()-interval '5 minutes'
                   AND f.observed_at <= now()
               )
               SELECT
                 COUNT(*) FILTER (WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                                   AND provider_count=2) AS valid_events_5m,
                 COUNT(*) AS all_events_5m,
                 COUNT(*) FILTER (WHERE attribution_status='missing_quote'
                                   AND details->>'missing_quote_kind'=ANY($3::text[])
                 ) AS unattributable_by_construction_events_5m,
                 COUNT(*) FILTER (WHERE attribution_status='missing_quote'
                                   AND details->>'missing_quote_kind'=ANY($3::text[])
                                   AND provider_count=2
                 ) AS coverage_excluded_events_5m,
                 COUNT(*) FILTER (WHERE NOT (attribution_status='missing_quote'
                                   AND details->>'missing_quote_kind'=ANY($3::text[])
                                   AND provider_count=2)
                 ) AS coverage_denominator_events_5m,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                     AND direction='inflow_to_token'
                     AND observed_at >= now()-interval '30 seconds') AS buyers_30s,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                     AND direction='outflow_from_token'
                     AND observed_at >= now()-interval '30 seconds') AS sellers_30s,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                     AND direction='inflow_to_token'
                     AND observed_at < now()-interval '30 seconds'
                     AND observed_at >= now()-interval '60 seconds') AS buyers_previous_30s,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                     AND direction='inflow_to_token') AS buyers_5m,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                     AND direction='outflow_from_token') AS sellers_5m,
                 MAX(observed_at) FILTER (
                   WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                 ) AS latest_valid_event_at,
                 CASE WHEN COUNT(*) FILTER (WHERE NOT (attribution_status='missing_quote'
                                   AND details->>'missing_quote_kind'=ANY($3::text[])
                                   AND provider_count=2))=0 THEN NULL
                      ELSE COUNT(*) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                      )*100.0/COUNT(*) FILTER (WHERE NOT (attribution_status='missing_quote'
                                   AND details->>'missing_quote_kind'=ANY($3::text[])
                                   AND provider_count=2)) END AS provider_coverage_pct
               FROM evidence""",
            mint, list(provider_ids), [MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL, MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY],
        )
        flow_metrics = await conn.fetchrow(
            """WITH valid AS (
                 SELECT f.* FROM collector_capital_flow_events f
                 WHERE f.token_mint=$1 AND f.attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                   AND f.observed_at >= now()-interval '5 minutes' AND f.observed_at <= now()
                   AND (SELECT COUNT(DISTINCT s.provider_id) FROM collector_decoded_event_sources s
                        WHERE s.signature=f.signature AND s.event_index=f.event_index
                          AND s.program_id=f.program_id
                          AND s.provider_id=ANY($2::text[]) AND s.slot=f.slot
                          AND s.mint=f.token_mint AND s.actor_wallet=f.actor_wallet
                          AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END)=2
               ), pair AS (
                 SELECT quote_mint,quote_decimals,
                        COALESCE(SUM(quote_amount_raw) FILTER (WHERE direction='inflow_to_token'),0) AS buys,
                        COALESCE(SUM(quote_amount_raw) FILTER (WHERE direction='outflow_from_token'),0) AS sells
                 FROM valid GROUP BY quote_mint,quote_decimals
                 ORDER BY COALESCE(SUM(quote_amount_raw),0) DESC LIMIT 1
               ), wallets AS (
                 SELECT v.actor_wallet,SUM(v.quote_amount_raw) AS gross
                 FROM valid v JOIN pair p USING(quote_mint,quote_decimals)
                 GROUP BY v.actor_wallet
               )
               SELECT p.quote_mint,p.quote_decimals,p.buys::text AS buy_quote_raw,
                      p.sells::text AS sell_quote_raw,
                      CASE WHEN p.buys+p.sells=0 THEN NULL
                           ELSE ((p.buys-p.sells)*100.0/(p.buys+p.sells))::text END AS net_flow_ratio_pct,
                      CASE WHEN p.buys+p.sells=0 THEN NULL
                           ELSE ((SELECT MAX(gross) FROM wallets)*100.0/(p.buys+p.sells))::text END AS top_wallet_share_pct
               FROM pair p"""
            , mint, list(provider_ids),
        )
    now = datetime.now(timezone.utc)
    current = rows[0] if rows else None
    previous = rows[1] if len(rows) > 1 else None
    age_ms = max(0, int((now-current["observed_at"]).total_seconds()*1000)) if current else None
    price_change_pct = None
    liquidity_drop_pct = None
    if current and previous:
        try:
            old_price = Decimal(previous["price_usd"]) if previous["price_usd"] else None
            new_price = Decimal(current["price_usd"]) if current["price_usd"] else None
            old_liquidity = Decimal(previous["liquidity_usd"]) if previous["liquidity_usd"] else None
            new_liquidity = Decimal(current["liquidity_usd"]) if current["liquidity_usd"] else None
            if old_price is not None and new_price is not None and old_price > 0:
                value = float((new_price-old_price)/old_price*Decimal(100))
                price_change_pct = value if math.isfinite(value) else None
            if old_liquidity is not None and new_liquidity is not None and old_liquidity > 0:
                value = float(max(Decimal(0),(old_liquidity-new_liquidity)/old_liquidity*Decimal(100)))
                liquidity_drop_pct = min(100.0,value) if math.isfinite(value) else None
        except (InvalidOperation, ValueError, TypeError, OverflowError):
            price_change_pct = None
            liquidity_drop_pct = None
    if age_ms is None or age_ms > 120000:
        price_change_pct = None
        liquidity_drop_pct = None
    fresh_feeds = sum(
        bool(row["connected"]) and not bool(row["integrity_blocked"])
        and row["last_heartbeat_at"] is not None
        and -30 <= (now-row["last_heartbeat_at"]).total_seconds() <= 30
        for row in feeds
    )
    feed_healthy = provider_pair_healthy(
        feeds, provider_ids, now=now, max_age_seconds=30
    )
    # Only quote-reconciled swap flow with two matching provider observations
    # is allowed to drive the supervisor's buyer/seller breadth measurements.
    latest_onchain_event = capital_flow["latest_valid_event_at"]
    previous_buyers = int(capital_flow["buyers_previous_30s"] or 0)
    current_buyers = int(capital_flow["buyers_30s"] or 0)
    current_sellers = int(capital_flow["sellers_30s"] or 0)
    # onchain_event_count_5m counts valid dual-provider quote-attributed
    # events only; by-construction excluded sells never inflate it.
    valid_flow_events = int(capital_flow["valid_events_5m"] or 0)
    all_flow_events = int(capital_flow["all_events_5m"] or 0)
    unattributable_by_construction_events = int(
        capital_flow["unattributable_by_construction_events_5m"] or 0
    )
    coverage_excluded_flow_events = int(
        capital_flow["coverage_excluded_events_5m"] or 0
    )
    coverage_denominator_flow_events = int(
        capital_flow["coverage_denominator_events_5m"] or 0
    )
    buyer_change_pct = (
        ((current_buyers-previous_buyers)/previous_buyers)*100.0
        if previous_buyers > 0 else None
    )
    flow_provider_coverage = (
        float(capital_flow["provider_coverage_pct"])
        if capital_flow["provider_coverage_pct"] is not None else None
    )
    onchain_evidence_fresh = (
        latest_onchain_event is not None
        and (now-latest_onchain_event).total_seconds() <= 120
        and valid_flow_events > 0
        and flow_provider_coverage == 100.0
        # Every denominator event must be valid; only dual-provider
        # by-construction sells may sit outside the denominator.
        and coverage_denominator_flow_events == valid_flow_events
    )
    async with request.app[POOL_KEY].acquire() as conn:
        curve_quote = await conn.fetchrow(
            """SELECT curve_address,slot,virtual_token_reserves::text,
                      virtual_quote_reserves::text,real_token_reserves::text,
                      real_quote_reserves::text,quote_size_lamports,
                      buy_tokens_raw_gross::text,sell_quote_lamports_gross::text,
                      buy_impact_pct_gross::text,sell_impact_pct_gross::text,
                      round_trip_gross_return_pct::text,provider_quorum,
                      fee_schedule_complete,execution_ready,observed_at
               FROM pumpfun_curve_quotes WHERE mint=$1
               ORDER BY observed_at DESC,quote_id DESC LIMIT 1""", mint
        )
    curve_quote_json = None
    if curve_quote:
        quote_age_ms = max(0, int((now-curve_quote["observed_at"]).total_seconds()*1000))
        curve_quote_json = {
            "source": "pumpfun_bonding_curve_onchain_rpc",
            "curve_address": curve_quote["curve_address"],
            "slot": curve_quote["slot"],
            "observed_at": _json_time(curve_quote["observed_at"]),
            "age_ms": quote_age_ms,
            "quote_size_lamports": curve_quote["quote_size_lamports"],
            "buy_tokens_raw_gross": curve_quote["buy_tokens_raw_gross"],
            "sell_quote_lamports_gross": curve_quote["sell_quote_lamports_gross"],
            "buy_impact_pct_gross": curve_quote["buy_impact_pct_gross"],
            "sell_impact_pct_gross": curve_quote["sell_impact_pct_gross"],
            "round_trip_gross_return_pct": curve_quote["round_trip_gross_return_pct"],
            "provider_quorum": curve_quote["provider_quorum"],
            "fee_schedule_complete": curve_quote["fee_schedule_complete"],
            "execution_ready": curve_quote["execution_ready"],
            "limitations": ["gross_curve_math_only", "protocol_creator_fees_not_included",
                            "token2022_transfer_fees_not_included", "priority_fees_not_included",
                            "not_an_executable_quote"],
        }
    async with request.app[POOL_KEY].acquire() as conn:
        graph = await conn.fetchrow(
            """SELECT COUNT(*) AS edge_count,
                      COUNT(DISTINCT CASE WHEN from_entity_id=$1 THEN to_entity_id
                                          ELSE from_entity_id END) AS connected_wallets,
                      COALESCE(SUM(event_count),0) AS event_count,
                      COUNT(DISTINCT relation) AS relation_types,
                      MAX(last_seen_at) AS latest_event_at
               FROM wallet_graph_edges
               WHERE from_entity_id=$1 OR to_entity_id=$1""", mint
        )
        graph_evidence = await conn.fetchrow(
            """SELECT COUNT(*) AS evidence_count,
                      COUNT(*) FILTER (WHERE provider_count=2) AS provider_confirmed_evidence_count,
                      CASE WHEN COUNT(*)=0 THEN NULL
                           ELSE (100.0*COUNT(*) FILTER (WHERE provider_count=2)/COUNT(*)) END
                        AS provider_agreement_coverage_pct
               FROM (
                 SELECT e.signature,e.event_index,e.program_id,
                        CASE WHEN EXISTS (
                          SELECT 1
                          FROM collector_decoded_events de
                          JOIN collector_decoded_event_sources s
                            ON s.signature=de.signature AND s.event_index=de.event_index
                           AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                           AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                           AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                          WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                          GROUP BY de.program_id
                          HAVING COUNT(DISTINCT s.provider_id)=2
                        ) THEN 2 ELSE 0 END AS provider_count
                 FROM wallet_graph_evidence e
                 JOIN wallet_graph_edges g ON g.id=e.edge_id
                 WHERE g.from_entity_id=$1 OR g.to_entity_id=$1
                 GROUP BY e.signature,e.event_index,e.program_id
               ) evidence""", mint, list(provider_ids)
        )
    graph_age_ms = (
        max(0, int((now-graph["latest_event_at"]).total_seconds()*1000))
        if graph["latest_event_at"] else None
    )
    return web.json_response({
        "mint": mint, "source": "dexscreener", "pumpfun_curve_quote": curve_quote_json,
        "onchain_graph": {
            "source": "wallet_graph_evidence",
            "edge_count": int(graph["edge_count"] or 0),
            "connected_wallets": int(graph["connected_wallets"] or 0),
            "event_count": int(graph["event_count"] or 0),
            "evidence_count": int(graph_evidence["evidence_count"] or 0),
            "provider_confirmed_evidence_count": int(graph_evidence["provider_confirmed_evidence_count"] or 0),
            "provider_agreement_coverage_pct": (
                float(graph_evidence["provider_agreement_coverage_pct"])
                if graph_evidence["provider_agreement_coverage_pct"] is not None else None
            ),
            "relation_types": int(graph["relation_types"] or 0),
            "latest_event_age_ms": graph_age_ms,
            "scope": "direct_wallet_token_edges_only",
            "confidence_semantics": "observed instruction evidence, not beneficial ownership",
        },
        "pair_address": current["pair_address"] if current else None,
        "observed_at": _json_time(current["observed_at"]) if current else None,
        "snapshot_age_ms": age_ms,
        "market_data_fresh": age_ms is not None and age_ms <= 120000,
        "feed_healthy": feed_healthy,
        "price_usd": current["price_usd"] if current else None,
        "previous_price_usd": previous["price_usd"] if previous else None,
        "liquidity_usd": current["liquidity_usd"] if current else None,
        "previous_liquidity_usd": previous["liquidity_usd"] if previous else None,
        "price_change_pct": price_change_pct,
        "liquidity_drop_pct": liquidity_drop_pct,
        "onchain_evidence_fresh": onchain_evidence_fresh,
        # Valid dual-provider quote-attributed events only (gate input).
        "onchain_event_count_5m": valid_flow_events,
        "onchain_all_flow_events_5m": all_flow_events,
        "onchain_coverage_denominator_event_count_5m": coverage_denominator_flow_events,
        "onchain_unattributable_by_construction_event_count_5m": unattributable_by_construction_events,
        "onchain_coverage_excluded_event_count_5m": coverage_excluded_flow_events,
        "onchain_flow_coverage_semantics": (
            "valid_dual_provider_quote_attributed_over_denominator_excluding_"
            "dual_provider_native_sol_curve_sell_missing_quote_"
            "unattributable_by_construction;event_count_5m_counts_valid_only;"
            "zero_denominator_coverage_is_null"
        ),
        "onchain_unique_buyers_30s": current_buyers,
        "onchain_unique_sellers_30s": current_sellers,
        "onchain_unique_buyers_previous_30s": previous_buyers,
        "onchain_buyer_change_pct": buyer_change_pct,
        "onchain_unique_buyers_5m": int(capital_flow["buyers_5m"] or 0),
        "onchain_unique_sellers_5m": int(capital_flow["sellers_5m"] or 0),
        "onchain_creator_sold_60s": onchain["creator_sold_60s"],
        "onchain_provider_agreement_coverage_pct": (
            flow_provider_coverage
            if flow_provider_coverage is not None else None
        ),
        "onchain_provider_agreement_coverage_pct": (
            flow_provider_coverage
            if flow_provider_coverage is not None else None
        ),
        "onchain_net_flow_ratio_pct": (
            float(flow_metrics["net_flow_ratio_pct"])
            if flow_metrics and flow_metrics["net_flow_ratio_pct"] is not None else None
        ),
        "onchain_top_wallet_share_pct": (
            float(flow_metrics["top_wallet_share_pct"])
            if flow_metrics and flow_metrics["top_wallet_share_pct"] is not None else None
        ),
        "sell_quote_fresh": False,
        "limitations": {"single_market_context_source": True, "ohlcv_available": False,
            "on_chain_reserves_available": False, "size_specific_sell_quote_available": False,
            "automatic_exit_allowed": False},
    })

async def internal_wallet_capital_rotation(request: web.Request) -> web.Response:
    """Trace one wallet's observed quote-denominated rotation across tokens."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    wallet = request.match_info.get("wallet", "")
    if not 32 <= len(wallet) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in wallet
    ):
        raise web.HTTPBadRequest(text="wallet must be a base58 public key")
    try:
        window_seconds = int(request.query.get("window_seconds", "3600"))
    except ValueError:
        raise web.HTTPBadRequest(text="window_seconds must be an integer")
    if window_seconds not in {300, 900, 3600, 21600, 86400}:
        raise web.HTTPBadRequest(text="window_seconds must be 300,900,3600,21600,86400")
    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT f.token_mint,f.quote_mint,f.quote_decimals,
                      COALESCE(SUM(f.quote_amount_raw) FILTER (
                        WHERE f.direction='inflow_to_token'),0)::text AS buy_quote_raw,
                      COALESCE(SUM(f.quote_amount_raw) FILTER (
                        WHERE f.direction='outflow_from_token'),0)::text AS sell_quote_raw,
                      COUNT(*) AS reconciled_events,
                      MIN(f.observed_at) AS first_observed_at,
                      MAX(f.observed_at) AS last_observed_at
               FROM collector_capital_flow_events f
               WHERE f.actor_wallet=$1
                 AND f.attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                 AND f.observed_at >= now()-($2::int * interval '1 second')
                 AND f.observed_at <= now()
                 AND (SELECT COUNT(DISTINCT s.provider_id)
                      FROM collector_decoded_event_sources s
                      WHERE s.signature=f.signature AND s.event_index=f.event_index
                        AND s.program_id=f.program_id
                        AND s.provider_id=ANY($3::text[]) AND s.slot=f.slot
                        AND s.mint=f.token_mint AND s.actor_wallet=f.actor_wallet
                        AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END)=2
               GROUP BY f.token_mint,f.quote_mint,f.quote_decimals
               ORDER BY MAX(f.observed_at) DESC LIMIT 100""",
            wallet, window_seconds, list(provider_ids),
        )
    return web.json_response({
        "wallet": wallet,
        "window_seconds": window_seconds,
        "token_flows": [{
            "token_mint": row["token_mint"],
            "quote_mint": row["quote_mint"],
            "quote_decimals": row["quote_decimals"],
            "buy_quote_raw": row["buy_quote_raw"],
            "sell_quote_raw": row["sell_quote_raw"],
            "net_quote_raw": str(int(row["buy_quote_raw"])-int(row["sell_quote_raw"])),
            "reconciled_events": int(row["reconciled_events"]),
            "first_observed_at": _json_time(row["first_observed_at"]),
            "last_observed_at": _json_time(row["last_observed_at"]),
        } for row in rows],
        "interpretation": "observed_wallet_activity_not_beneficial_owner_identity_or_wallet_intent",
        "only_dual_provider_single_swap_quote_reconciled_events": True,
        "native_sol_lamport_deltas_used_as_swap_notional": False,
    })


async def internal_capital_flows(request: web.Request) -> web.Response:
    """HMAC-authenticated capital-flow aggregates; only single-swap quote evidence counts as notional."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")
    try:
        window_seconds = int(request.query.get("window_seconds", "300"))
    except ValueError:
        raise web.HTTPBadRequest(text="window_seconds must be an integer")
    if window_seconds not in {30, 60, 300, 900, 3600}:
        raise web.HTTPBadRequest(text="window_seconds must be 30,60,300,900,3600")

    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """WITH evidence AS (
                 SELECT f.*,
                        COALESCE(src.provider_count,0) AS matching_provider_count
                 FROM collector_capital_flow_events f
                 LEFT JOIN LATERAL (
                   SELECT COUNT(DISTINCT provider_id) AS provider_count
                   FROM collector_decoded_event_sources s
                   WHERE s.signature=f.signature AND s.event_index=f.event_index
                     AND s.program_id=f.program_id
                     AND s.provider_id=ANY($3::text[]) AND s.slot=f.slot
                     AND s.mint=f.token_mint AND s.actor_wallet=f.actor_wallet
                     AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END
                 ) src ON TRUE
                 WHERE f.token_mint=$1
                   AND f.observed_at >= now()-($2::int * interval '1 second')
                   AND f.observed_at <= now()
               )
               SELECT quote_mint,quote_decimals,
                      COUNT(*) FILTER (WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                                        AND matching_provider_count=2) AS valid_events,
                      COUNT(*) FILTER (WHERE attribution_status NOT IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                                        OR matching_provider_count<>2) AS excluded_events,
                      COUNT(*) FILTER (WHERE attribution_status='missing_quote'
                                        AND details->>'missing_quote_kind'=ANY($4::text[])
                      ) AS unattributable_by_construction_events,
                      COUNT(*) FILTER (WHERE attribution_status='missing_quote'
                                        AND details->>'missing_quote_kind'=ANY($4::text[])
                                        AND matching_provider_count=2
                      ) AS coverage_excluded_events,
                      COALESCE(SUM(quote_amount_raw) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                          AND matching_provider_count=2 AND direction='inflow_to_token'),0)::text AS buy_quote_raw,
                      COALESCE(SUM(quote_amount_raw) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                          AND matching_provider_count=2 AND direction='outflow_from_token'),0)::text AS sell_quote_raw,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                          AND matching_provider_count=2 AND direction='inflow_to_token') AS unique_buyers,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                          AND matching_provider_count=2 AND direction='outflow_from_token') AS unique_sellers,
                      MAX(matching_provider_count) AS provider_count,
                      COUNT(DISTINCT actor_wallet) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                          AND matching_provider_count=2) AS unique_wallets,
                      MAX(observed_at) AS latest_observed_at
               FROM evidence
               GROUP BY quote_mint,quote_decimals
               ORDER BY COALESCE(SUM(quote_amount_raw),0) DESC""",
            mint, window_seconds, list(provider_ids),
            [MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL,
             MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY],
        )
        top_wallets = await conn.fetch(
            """SELECT f.actor_wallet,f.quote_mint,f.quote_decimals,
                      SUM(f.quote_amount_raw)::text AS gross_quote_raw,
                      COALESCE(SUM(f.quote_amount_raw) FILTER (WHERE f.direction='inflow_to_token'),0)::text AS buy_quote_raw,
                      COALESCE(SUM(f.quote_amount_raw) FILTER (WHERE f.direction='outflow_from_token'),0)::text AS sell_quote_raw,
                      COUNT(*) AS event_count
               FROM collector_capital_flow_events f
               WHERE f.token_mint=$1 AND f.attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                 AND f.observed_at >= now()-($2::int * interval '1 second')
                 AND f.observed_at <= now()
                 AND (SELECT COUNT(DISTINCT s.provider_id)
                      FROM collector_decoded_event_sources s
                      WHERE s.signature=f.signature AND s.event_index=f.event_index
                        AND s.program_id=f.program_id
                        AND s.provider_id=ANY($3::text[]) AND s.slot=f.slot
                        AND s.mint=f.token_mint AND s.actor_wallet=f.actor_wallet
                        AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END)=2
               GROUP BY f.actor_wallet,f.quote_mint,f.quote_decimals
               ORDER BY SUM(f.quote_amount_raw) DESC LIMIT 20""",
            mint, window_seconds, list(provider_ids),
        )
    pairs = []
    for row in rows:
        buys = int(row["buy_quote_raw"] or 0)
        sells = int(row["sell_quote_raw"] or 0)
        pairs.append({
            "quote_mint": row["quote_mint"],
            "quote_decimals": row["quote_decimals"],
            "buy_quote_raw": str(buys),
            "sell_quote_raw": str(sells),
            "net_quote_raw": str(buys-sells),
            "unique_buyers": int(row["unique_buyers"] or 0),
            "unique_sellers": int(row["unique_sellers"] or 0),
            "unique_wallets": int(row["unique_wallets"] or 0),
            "reconciled_event_count": int(row["valid_events"] or 0),
            # excluded_event_count keeps its meaning (every non-valid or
            # non-dual-provider event); the two counts below are the visible
            # by-construction subset of it, of which only the dual-provider
            # part leaves the flow-gate coverage denominator.
            "excluded_event_count": int(row["excluded_events"] or 0),
            "unattributable_by_construction_event_count": int(row["unattributable_by_construction_events"] or 0),
            "coverage_excluded_event_count": int(row["coverage_excluded_events"] or 0),
            "provider_count": int(row["provider_count"] or 0),
            "latest_observed_at": _json_time(row["latest_observed_at"]) if row["latest_observed_at"] else None,
            "notional_unit": "raw_quote_units",
        })
    return web.json_response({
        "mint": mint, "window_seconds": window_seconds, "pairs": pairs,
        "top_wallets": [{
            "wallet": row["actor_wallet"], "quote_mint": row["quote_mint"],
            "quote_decimals": row["quote_decimals"], "gross_quote_raw": row["gross_quote_raw"],
            "buy_quote_raw": row["buy_quote_raw"], "sell_quote_raw": row["sell_quote_raw"],
            "event_count": int(row["event_count"]),
            "identity_semantics": "wallet_address_not_proven_beneficial_owner",
        } for row in top_wallets],
        "flow_semantics": "single_swap_quote_reconciled_or_exact_instruction_quote_in",
        "native_sol_lamport_deltas_used_as_swap_notional": False,
        "transfer_tracing_available": False, "automatic_trade_signal": False,
    })


async def market_flow_observation(request: web.Request) -> web.Response:
    """Expose observed token flow only; no inferred price, liquidity or executable quote."""
    claims = await authenticate(request, "market:read")
    mint = request.query.get("mint", "")
    if not 32 <= len(mint) <= 64 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")
    try:
        window_minutes = int(request.query.get("window_minutes", "5"))
    except ValueError:
        raise web.HTTPBadRequest(text="window_minutes must be an integer")
    if not 1 <= window_minutes <= 60:
        raise web.HTTPBadRequest(text="window_minutes must be 1..60")

    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        aggregates = await conn.fetch(
            """WITH base AS (
                 SELECT d.*,
                      COUNT(*) OVER (
                        PARTITION BY d.signature,d.mint,d.quote_mint,d.quote_decimals
                      ) AS same_tx_mint_instruction_count,
                      COALESCE(src.observed_provider_count,0) AS observed_provider_count,
                      COALESCE(src.matching_provider_count,0) AS matching_provider_count,
                      COALESCE(src.mismatched_provider_count,0) AS mismatched_provider_count
                 FROM collector_event_balance_deltas d
                 LEFT JOIN LATERAL (
                   SELECT COUNT(DISTINCT provider_id) AS observed_provider_count,
                          COUNT(DISTINCT provider_id) FILTER (
                            WHERE slot=d.slot AND relation=d.relation
                              AND actor_wallet=d.actor_wallet AND mint=d.mint
                          ) AS matching_provider_count,
                          COUNT(DISTINCT provider_id) FILTER (
                            WHERE NOT (slot=d.slot AND relation=d.relation
                              AND actor_wallet=d.actor_wallet AND mint=d.mint)
                          ) AS mismatched_provider_count
                   FROM collector_decoded_event_sources s
                   WHERE s.signature=d.signature AND s.event_index=d.event_index
                     AND s.program_id=d.program_id
                     AND s.provider_id=ANY($3::text[])
                 ) src ON TRUE
                 WHERE d.mint=$1 AND d.received_at >= now()-($2 * interval '1 minute')
               )
               SELECT quote_mint,quote_decimals,
                      COUNT(*) FILTER (WHERE relation='bought') AS buy_events,
                      COUNT(*) FILTER (WHERE relation='sold') AS sell_events,
                      COUNT(DISTINCT actor_wallet) FILTER (WHERE relation='bought') AS unique_buyers,
                      COUNT(DISTINCT actor_wallet) FILTER (WHERE relation='sold') AS unique_sellers,
                      (SUM(ABS(quote_delta_raw)) FILTER
                        (WHERE relation='bought' AND balance_status='complete'
                         AND quote_direction_consistent=TRUE
                         AND same_tx_mint_instruction_count=1))::text AS buy_quote_raw,
                      (SUM(ABS(quote_delta_raw)) FILTER
                        (WHERE relation='sold' AND balance_status='complete'
                         AND quote_direction_consistent=TRUE
                         AND same_tx_mint_instruction_count=1))::text AS sell_quote_raw,
                      (SUM(quote_delta_raw) FILTER
                        (WHERE balance_status='complete'
                         AND quote_direction_consistent=TRUE
                         AND same_tx_mint_instruction_count=1))::text AS net_quote_flow_raw,
                      COUNT(*) FILTER (WHERE balance_status='complete') AS complete_events,
                      COUNT(*) FILTER (WHERE balance_status<>'complete') AS incomplete_events,
                      COUNT(*) FILTER (WHERE same_tx_mint_instruction_count>1)
                        AS excluded_multi_instruction_events,
                      MAX(observed_provider_count) AS observed_provider_count,
                      MAX(matching_provider_count) AS matching_provider_count,
                      MAX(mismatched_provider_count) AS mismatched_provider_count,
                      COUNT(*) AS total_events,
                      COUNT(*) FILTER (WHERE observed_provider_count >= 2
                        AND matching_provider_count >= 2 AND mismatched_provider_count = 0)
                        AS events_matching_two_providers,
                      COUNT(*) FILTER (WHERE mismatched_provider_count > 0)
                        AS events_with_provider_mismatch,
                      MAX(received_at) AS latest_received_at,
                      MAX(observed_at) AS latest_observed_at
               FROM base
               GROUP BY quote_mint,quote_decimals
               ORDER BY quote_mint NULLS LAST,quote_decimals NULLS LAST""",
            mint, window_minutes, list(provider_ids),
        )
        feeds = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE enabled=TRUE AND provider_id=ANY($1::text[])
               ORDER BY provider_id""",
            list(provider_ids),
        ) if provider_ids else []
    now = datetime.now(timezone.utc)
    feed_states = [{
        "provider_id": row["provider_id"],
        "connected": bool(row["connected"]),
        "integrity_blocked": bool(row["integrity_blocked"]),
        "heartbeat_age_seconds": (
            max(0, int((now - row["last_heartbeat_at"]).total_seconds()))
            if row["last_heartbeat_at"] is not None
            and (now - row["last_heartbeat_at"]).total_seconds() >= -30 else None
        ),
    } for row in feeds]
    healthy_feeds = sum(
        item["connected"] and not item["integrity_blocked"]
        and item["heartbeat_age_seconds"] is not None
        and item["heartbeat_age_seconds"] <= 30
        for item in feed_states
    )
    return web.json_response({
        "mint": mint,
        "window_minutes": window_minutes,
        "observed_at": now.isoformat(),
        "feed_health": {
            "configured_provider_count": len(provider_ids),
            "registered_provider_count": len(feed_states),
            "fresh_connected_provider_count": healthy_feeds,
            "healthy_for_two_provider_observation": provider_pair_healthy(
                feeds, provider_ids, now=now, max_age_seconds=30
            ),
            "providers": feed_states,
        },
        "flows": [{
            "quote_mint": row["quote_mint"],
            "quote_decimals": row["quote_decimals"],
            "buy_events": int(row["buy_events"] or 0),
            "sell_events": int(row["sell_events"] or 0),
            "unique_buyers": int(row["unique_buyers"] or 0),
            "unique_sellers": int(row["unique_sellers"] or 0),
            "buy_quote_raw": row["buy_quote_raw"],
            "sell_quote_raw": row["sell_quote_raw"],
            "net_quote_flow_raw": row["net_quote_flow_raw"],
            "complete_events": int(row["complete_events"] or 0),
            "incomplete_events": int(row["incomplete_events"] or 0),
            "excluded_multi_instruction_events": int(row["excluded_multi_instruction_events"] or 0),
            "observed_provider_count": int(row["observed_provider_count"] or 0),
            "matching_provider_count": int(row["matching_provider_count"] or 0),
            "mismatched_provider_count": int(row["mismatched_provider_count"] or 0),
            "total_events": int(row["total_events"] or 0),
            "events_matching_two_providers": int(row["events_matching_two_providers"] or 0),
            "events_with_provider_mismatch": int(row["events_with_provider_mismatch"] or 0),
            "provider_agreement_coverage_pct": (
                round(int(row["events_matching_two_providers"] or 0) * 100.0
                      / int(row["total_events"]), 2)
                if int(row["total_events"] or 0) > 0 else 0.0
            ),
            "latest_received_at": _json_time(row["latest_received_at"]),
            "latest_observed_at": _json_time(row["latest_observed_at"]),
        } for row in aggregates],
        "limitations": {
            "price_available": False,
            "liquidity_available": False,
            "sell_quote_available": False,
            "realized_pnl_available": False,
            "amount_semantics": "owner-level net transaction deltas; not instruction-level swap amounts",
            "multi_instruction_transactions": "quote flow is excluded when multiple decoded instructions for the same mint occur in one transaction, preventing duplicated owner-level deltas",
            "native_sol": "native SOL balance changes are excluded from quote flow because rent and unrelated transfers may be included",
            "provider_consensus": "per-event matching and mismatched provider counts are reported from independently decoded sources; this is not fork reconciliation or a completeness guarantee",
            "incomplete_balance_rows": "counted but excluded from quote-flow sums",
        },
        "requested_by": claims["sub"],
    })


def _json_safe(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


async def _authenticate_internal(request: web.Request, body: bytes, secret: str, disabled_text: str) -> None:
    if len(secret.encode("utf-8")) < 32:
        raise web.HTTPServiceUnavailable(text=disabled_text)
    timestamp = request.headers.get("X-PumpPilot-Timestamp", "")
    nonce = request.headers.get("X-PumpPilot-Nonce", "")
    signature = request.headers.get("X-PumpPilot-Signature", "")
    try:
        verify_internal_request(
            secret, timestamp, nonce, request.method, request.path, body, signature,
        )
    except ValueError:
        raise web.HTTPUnauthorized(text="invalid internal request")
    # The nonce table is shared across internal scopes on purpose: a nonce
    # spent on a PAPER request cannot be replayed against a Devnet route.
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            inserted = await conn.fetchval(
                """INSERT INTO paper_internal_nonces(nonce,expires_at)
                   VALUES($1,now()+interval '2 minutes')
                   ON CONFLICT(nonce) DO NOTHING RETURNING nonce""",
                nonce,
            )
            if inserted is None:
                raise web.HTTPUnauthorized(text="internal paper request replayed")
            # Cleanup on ~1/64 requests only (2026-12-19: delete on
            # every auth cost 854 s exec/3.6 h under PG saturation).
            # Expired rows lingering minutes cannot replay: insert
            # conflict still rejects reuse inside the expiry window.
            if hash(nonce) % 64 == 0:
                await conn.execute(
                    "DELETE FROM paper_internal_nonces WHERE expires_at < now()"
                )


async def authenticate_internal_paper(request: web.Request, body: bytes) -> None:
    await _authenticate_internal(
        request, body, request.app[INTERNAL_PAPER_SECRET_KEY],
        "internal paper runtime is disabled",
    )


async def authenticate_internal_live(request: web.Request, body: bytes) -> None:
    """LIVE kill-switch release/status require the dedicated LIVE secret.

    The PAPER secret is shared with paper-runtime containers; it must
    never release the LIVE latch (2026-12-22 improvement plan).
    """
    await _authenticate_internal(
        request, body, request.app[INTERNAL_LIVE_SECRET_KEY],
        "internal live runtime is disabled",
    )


async def authenticate_internal_devnet(request: web.Request, body: bytes) -> None:
    """Authenticate a Devnet runner request with the Devnet-only HMAC secret.

    Audit §6 F3: the PAPER secret must not authenticate Devnet swap/plan
    requests. Devnet routes stay disabled (503) until a dedicated
    PUMPPILOT_INTERNAL_DEVNET_SECRET of at least 32 bytes is configured.
    """
    await _authenticate_internal(
        request, body, request.app[INTERNAL_DEVNET_SECRET_KEY],
        "internal devnet runtime is disabled",
    )


async def _internal_json_body(
    request: web.Request,
    secret_key: web.AppKey = INTERNAL_PAPER_SECRET_KEY,
) -> dict:
    raw = await request.read()
    if secret_key is INTERNAL_DEVNET_SECRET_KEY:
        await authenticate_internal_devnet(request, raw)
    elif secret_key is INTERNAL_LIVE_SECRET_KEY:
        await authenticate_internal_live(request, raw)
    else:
        await authenticate_internal_paper(request, raw)
    try:
        value = json.loads(raw)
    except (ValueError, TypeError) as exc:
        LOG.warning("internal_json_rejected path=%s bytes=%s error=%s",
                    request.path, len(raw), type(exc).__name__)
        raise web.HTTPBadRequest(text="invalid internal paper JSON")
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text="internal paper body must be an object")
    return value


async def _internal_devnet_json_body(request: web.Request) -> dict:
    """Read a Devnet runner body authenticated with the Devnet-only secret."""
    return await _internal_json_body(request, INTERNAL_DEVNET_SECRET_KEY)


def _required_object(body: dict, key: str) -> dict:
    value = body.get(key)
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text=f"{key} must be an object")
    return value


async def internal_paper_runtime_heartbeat(request: web.Request) -> web.Response:
    """Persist the latest authenticated PAPER runtime liveness and cycle counters."""
    body = await _internal_json_body(request)
    required = {
        "account_id", "instance_id", "status", "started_at_ms", "heartbeat_at_ms",
        "cycle", "restored_positions", "restored_closed_outcomes", "learner_samples",
        "candidate_observations", "local_roundtrips_imported", "new_closed_outcomes",
        "directives_persisted", "last_error",
    }
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_paper_runtime_heartbeat_fields")
    try:
        account_id = uuid.UUID(body["account_id"])
        instance_id = body["instance_id"]
        status = body["status"]
        if (not isinstance(instance_id, str) or not 1 <= len(instance_id) <= 64
                or status not in {"ready", "healthy", "degraded"}):
            raise ValueError("invalid_heartbeat_identity_or_status")
        numeric = {}
        for field in ("started_at_ms", "heartbeat_at_ms", "cycle", "restored_positions",
                      "restored_closed_outcomes", "learner_samples", "candidate_observations",
                      "local_roundtrips_imported", "new_closed_outcomes", "directives_persisted"):
            value = body[field]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError("invalid_heartbeat_counter")
            if field in {"started_at_ms", "heartbeat_at_ms"} and value == 0:
                raise ValueError("invalid_heartbeat_timestamp")
            numeric[field] = value
        if numeric["started_at_ms"] > numeric["heartbeat_at_ms"]:
            raise ValueError("heartbeat_started_after_last_seen")
        last_error = body["last_error"]
        if last_error is not None and (not isinstance(last_error, str) or len(last_error) > 160):
            raise ValueError("invalid_heartbeat_error")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_paper_runtime_heartbeat") from None

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        await conn.execute(
            """INSERT INTO paper_runtime_heartbeats
               (account_id,instance_id,status,started_at,last_seen_at,cycle,
                restored_positions,restored_closed_outcomes,learner_samples,
                candidate_observations,local_roundtrips_imported,new_closed_outcomes,
                directives_persisted,last_error)
               VALUES($1,$2,$3,to_timestamp($4/1000.0),to_timestamp($5/1000.0),$6,
                      $7,$8,$9,$10,$11,$12,$13,$14)
               ON CONFLICT(account_id,instance_id) DO UPDATE SET
                 status=CASE WHEN EXCLUDED.cycle>=paper_runtime_heartbeats.cycle
                             THEN EXCLUDED.status ELSE paper_runtime_heartbeats.status END,
                 last_seen_at=GREATEST(paper_runtime_heartbeats.last_seen_at,EXCLUDED.last_seen_at),
                 cycle=GREATEST(paper_runtime_heartbeats.cycle,EXCLUDED.cycle),
                 restored_positions=CASE WHEN EXCLUDED.cycle>=paper_runtime_heartbeats.cycle
                             THEN EXCLUDED.restored_positions ELSE paper_runtime_heartbeats.restored_positions END,
                 restored_closed_outcomes=GREATEST(
                   paper_runtime_heartbeats.restored_closed_outcomes,EXCLUDED.restored_closed_outcomes),
                 learner_samples=GREATEST(paper_runtime_heartbeats.learner_samples,EXCLUDED.learner_samples),
                 candidate_observations=paper_runtime_heartbeats.candidate_observations
                   + CASE WHEN EXCLUDED.cycle>paper_runtime_heartbeats.cycle
                          THEN EXCLUDED.candidate_observations ELSE 0 END,
                 local_roundtrips_imported=paper_runtime_heartbeats.local_roundtrips_imported
                   + CASE WHEN EXCLUDED.cycle>paper_runtime_heartbeats.cycle
                          THEN EXCLUDED.local_roundtrips_imported ELSE 0 END,
                 new_closed_outcomes=paper_runtime_heartbeats.new_closed_outcomes
                   + CASE WHEN EXCLUDED.cycle>paper_runtime_heartbeats.cycle
                          THEN EXCLUDED.new_closed_outcomes ELSE 0 END,
                 directives_persisted=paper_runtime_heartbeats.directives_persisted
                   + CASE WHEN EXCLUDED.cycle>paper_runtime_heartbeats.cycle
                          THEN EXCLUDED.directives_persisted ELSE 0 END,
                 last_error=CASE WHEN EXCLUDED.cycle>=paper_runtime_heartbeats.cycle
                             THEN EXCLUDED.last_error ELSE paper_runtime_heartbeats.last_error END""",
            account_id, instance_id, status, numeric["started_at_ms"], numeric["heartbeat_at_ms"],
            numeric["cycle"], numeric["restored_positions"], numeric["restored_closed_outcomes"],
            numeric["learner_samples"], numeric["candidate_observations"],
            numeric["local_roundtrips_imported"], numeric["new_closed_outcomes"],
            numeric["directives_persisted"], last_error,
        )
    return web.json_response({"persisted": True, "status": status, "cycle": numeric["cycle"]})


async def internal_strategy_observation(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"account_id", "observation_id", "mint", "decision", "evidence",
                "engine_version", "observed_at_ms"}
    if set(body) != required:
        LOG.warning("strategy_observation_rejected mint=%s reason=fields keys=%s",
                    str(body.get("mint"))[:10], sorted(body))
        raise web.HTTPBadRequest(text="invalid_strategy_observation_fields")
    try:
        account_id = uuid.UUID(body["account_id"])
        observation_id = body["observation_id"]
        mint = body["mint"]
        engine_version = body["engine_version"]
        observed_at_ms = body["observed_at_ms"]
        decision = body["decision"]
        evidence = body["evidence"]
        if (not isinstance(observation_id, str) or not 1 <= len(observation_id) <= 128
                or not isinstance(mint, str) or not 1 <= len(mint) <= 128
                or not isinstance(engine_version, str) or not 1 <= len(engine_version) <= 64
                or isinstance(observed_at_ms, bool) or not isinstance(observed_at_ms, int)
                or observed_at_ms <= 0 or not isinstance(decision, dict)
                or not isinstance(evidence, dict)):
            raise ValueError("invalid_strategy_observation_types")
        evidence_bytes = len(json.dumps(
            evidence, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        if contains_sensitive_key(evidence):
            LOG.warning("strategy_observation_rejected mint=%s reason=sensitive bytes=%s",
                     str(mint)[:10], evidence_bytes)
            raise ValueError("sensitive_evidence_field_rejected")
        if evidence_bytes > 48 * 1024:
            LOG.warning("strategy_observation_rejected mint=%s reason=too_large bytes=%s",
                     str(mint)[:10], evidence_bytes)
            raise ValueError("strategy_observation_evidence_too_large")
        expected = {"action", "score", "research_mode", "stages_passed", "stages_total", "reasons"}
        # "calibration_mode" is optional: older daemons do not send it, and
        # the pending-Watch decision the daemon persists before an entry does
        # not carry it either. When present it must be a boolean.
        if not set(decision) <= (expected | {"calibration_mode"}):
            raise ValueError("invalid_strategy_decision_shape")
        calibration_mode = decision.get("calibration_mode", False)
        if not isinstance(calibration_mode, bool):
            raise ValueError("invalid_strategy_decision_shape")
        action = decision["action"]
        score = decision["score"]
        research_mode = decision["research_mode"]
        stages_passed = decision["stages_passed"]
        stages_total = decision["stages_total"]
        reasons = decision["reasons"]
        if (action not in {"Reject", "Watch", "EnterPaper", "EnterPaperResearch"}
                or isinstance(score, bool) or not isinstance(score, int) or not 0 <= score <= 100
                or not isinstance(research_mode, bool)
                or (action == "EnterPaperResearch" and not research_mode)
                or (action == "EnterPaper" and research_mode)
                or isinstance(stages_passed, bool) or not isinstance(stages_passed, int)
                or not 0 <= stages_passed <= 7 or stages_total != 7
                or isinstance(stages_total, bool)
                or not isinstance(reasons, list) or len(reasons) > 32
                or any(not isinstance(reason, str) or len(reason) > 128 for reason in reasons)):
            raise ValueError("invalid_strategy_decision")
    except (ValueError, TypeError, KeyError) as exc:
        reason = str(exc) if isinstance(exc, ValueError) and str(exc).startswith(
            ("invalid_", "sensitive_", "strategy_observation_")) else "invalid_internal_strategy_observation"
        LOG.warning("strategy_observation_rejected mint=%s reason=%s",
                    str(body.get("mint"))[:10], reason)
        raise web.HTTPBadRequest(text=reason)

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            account = await conn.fetchval(
                "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
            )
            if account is None:
                raise web.HTTPNotFound(text="paper_account_not_found")
            existing = await conn.fetchrow(
                """SELECT mint,action,score,research_mode,calibration_mode,stages_passed,stages_total,
                          reasons,evidence,engine_version,observed_at_ms
                   FROM paper_strategy_observations
                   WHERE account_id=$1 AND observation_id=$2""",
                account_id, observation_id,
            )
            if existing is not None:
                stored_reasons = existing["reasons"]
                stored_evidence = existing["evidence"]
                if isinstance(stored_reasons, str):
                    stored_reasons = json.loads(stored_reasons)
                if isinstance(stored_evidence, str):
                    stored_evidence = json.loads(stored_evidence)
                same = (
                    existing["mint"] == mint and existing["action"] == action
                    and existing["score"] == score and existing["research_mode"] == research_mode
                    and existing["calibration_mode"] == calibration_mode
                    and existing["stages_passed"] == stages_passed and existing["stages_total"] == stages_total
                    and stored_reasons == reasons and stored_evidence == evidence
                    and existing["engine_version"] == engine_version
                )
                if not same:
                    raise web.HTTPConflict(text="strategy_observation_idempotency_conflict")
                return web.json_response({"persisted": True, "idempotent_replay": True})
            await conn.execute(
                """INSERT INTO paper_strategy_observations
                   (observation_id,account_id,mint,action,score,research_mode,calibration_mode,
                    stages_passed,stages_total,reasons,evidence,engine_version,observed_at_ms)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13)""",
                observation_id, account_id, mint, action, score, research_mode, calibration_mode,
                stages_passed, stages_total, json.dumps(reasons), json.dumps(evidence),
                engine_version, observed_at_ms,
            )
    return web.json_response({"persisted": True, "idempotent_replay": False}, status=201)


async def internal_paper_localnet_candidate_intent(request: web.Request) -> web.Response:
    """Persist a venue-typed localnet simulation intent; never creates a fill."""
    body = await _internal_json_body(request)
    common = {
        "account_id", "observation_id", "mint", "idempotency_key",
        "strategy_input_digest", "strategy_input_envelope", "route_venue",
        "pool_address", "bonding_curve_address", "route_slot",
        "route_observed_at_ms", "quote_input_raw",
    }
    venue = body.get("route_venue")
    assessment_key = "pumpswap_assessment" if venue == "pumpswap" else (
        "pump_curve_assessment" if venue == "pump" else None
    )
    if assessment_key is None or set(body) != common | {assessment_key}:
        raise web.HTTPBadRequest(text="invalid_localnet_candidate_intent_fields")

    try:
        account_id = uuid.UUID(body["account_id"])
        observation_id, mint = body["observation_id"], body["mint"]
        idempotency_key = body["idempotency_key"]
        digest, envelope_text = body["strategy_input_digest"], body["strategy_input_envelope"]
        pool_address, curve_address = body["pool_address"], body["bonding_curve_address"]
        route_slot, route_observed_at_ms = body["route_slot"], body["route_observed_at_ms"]
        quote_input_raw = body["quote_input_raw"]
        assessment = body[assessment_key]
        if (not isinstance(observation_id, str) or not 1 <= len(observation_id) <= 128
                or not isinstance(mint, str) or not 32 <= len(mint) <= 44
                or any(ch not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for ch in mint)
                or not isinstance(idempotency_key, str) or not 1 <= len(idempotency_key) <= 160
                or not isinstance(digest, str) or len(digest) != 64
                or any(ch not in "0123456789abcdef" for ch in digest)
                or not isinstance(envelope_text, str) or not 2 <= len(envelope_text.encode("utf-8")) <= 28000
                or isinstance(route_slot, bool) or not isinstance(route_slot, int) or route_slot <= 0
                or isinstance(route_observed_at_ms, bool) or not isinstance(route_observed_at_ms, int) or route_observed_at_ms <= 0
                or isinstance(quote_input_raw, bool) or not isinstance(quote_input_raw, int) or quote_input_raw <= 0
                or not isinstance(assessment, dict)):
            raise ValueError("invalid_localnet_candidate_intent_types")
        if venue == "pumpswap":
            route_address = pool_address
            if (not isinstance(pool_address, str) or not 32 <= len(pool_address) <= 44
                    or any(ch not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for ch in pool_address)
                    or curve_address is not None):
                raise ValueError("invalid_pumpswap_route_address")
            buy_amount = assessment.get("buy_token_amount_raw")
            minimum_buy = assessment.get("minimum_buy_token_raw")
            minimum_sell = assessment.get("minimum_sell_quote_raw")
            if (assessment.get("venue") != "pumpswap"
                    or assessment.get("quote_model_eligible") is not True
                    or assessment.get("costs_complete") is not True
                    or assessment.get("route_identity_verified") is not True
                    or assessment.get("pool_address") != route_address
                    or assessment.get("slot") != route_slot
                    or assessment.get("observed_at_ms") != route_observed_at_ms
                    or assessment.get("quote_input_raw") != quote_input_raw):
                raise ValueError("pumpswap_economics_assessment_not_eligible")
            cost = assessment.get("round_trip_cost_fraction")
            if isinstance(cost, bool) or not isinstance(cost, (int, float)) or not math.isfinite(float(cost)) or cost < 0:
                raise ValueError("pumpswap_round_trip_cost_invalid")
        else:
            route_address = curve_address
            if (pool_address is not None or not isinstance(curve_address, str)
                    or not 32 <= len(curve_address) <= 44
                    or any(ch not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for ch in curve_address)):
                raise ValueError("invalid_pump_curve_route_address")
            buy_amount = assessment.get("buy_tokens_gross_raw")
            minimum_buy = assessment.get("tokens_received_raw")
            minimum_sell = assessment.get("sell_quote_net_lamports")
            if (assessment.get("venue") != "pump_bonding_curve"
                    or assessment.get("curve_address") != curve_address
                    or assessment.get("slot") != route_slot
                    or assessment.get("observed_at_ms") != route_observed_at_ms
                    or assessment.get("quote_input_lamports") != quote_input_raw
                    or assessment.get("fee_schedule_complete") is not True
                    or assessment.get("provider_quorum") is not True
                    or assessment.get("execution_ready") is not False
                    or not isinstance(assessment.get("chain_costs"), dict)
                    or assessment["chain_costs"].get("complete") is not False):
                raise ValueError("pump_curve_economics_assessment_not_eligible")
            if isinstance(assessment.get("buy_tokens_gross_raw"), bool) or not isinstance(buy_amount, int) or buy_amount <= 0:
                raise ValueError("pump_curve_buy_amount_invalid")
            if isinstance(assessment.get("tokens_delivered_to_curve_raw"), bool) or not isinstance(assessment.get("tokens_delivered_to_curve_raw"), int) or assessment["tokens_delivered_to_curve_raw"] <= 0:
                raise ValueError("pump_curve_sell_amount_invalid")
        for value in (buy_amount, minimum_buy, minimum_sell):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError("localnet_candidate_quote_amount_invalid")
        if minimum_buy > buy_amount:
            raise ValueError("localnet_candidate_net_buy_exceeds_gross")
        if contains_sensitive_key(assessment):
            raise ValueError("sensitive_localnet_assessment_field_rejected")
        if hashlib.sha256(envelope_text.encode("utf-8")).hexdigest() != digest:
            raise ValueError("strategy_input_digest_mismatch")
        envelope = json.loads(envelope_text)
        generated_at_ms = envelope.get("generated_at_ms") if isinstance(envelope, dict) else None
        schema_version = envelope.get("schema_version") if isinstance(envelope, dict) else None
        if (not isinstance(envelope, dict) or isinstance(schema_version, bool)
                or not isinstance(schema_version, int) or schema_version != 1
                or envelope.get("mint") != mint
                or isinstance(generated_at_ms, bool) or not isinstance(generated_at_ms, int)
                or generated_at_ms <= 0
                or not isinstance(envelope.get("parts"), dict)
                or not isinstance(envelope.get("provenance"), list)):
            raise ValueError("strategy_input_envelope_identity_invalid")
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        raise web.HTTPBadRequest(text="invalid_localnet_candidate_intent") from None

    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    envelope_age_ms = now_ms - generated_at_ms
    quote_age_ms = now_ms - route_observed_at_ms
    if envelope_age_ms < 0 or envelope_age_ms > 120_000:
        raise web.HTTPConflict(text="strategy_input_envelope_stale_or_future")
    if quote_age_ms < 0 or quote_age_ms > 120_000:
        raise web.HTTPConflict(text="localnet_candidate_route_stale_or_future")
    assessed_quote_age_ms = assessment.get("quote_age_ms")
    if (isinstance(assessed_quote_age_ms, bool) or not isinstance(assessed_quote_age_ms, int)
            or not 0 <= assessed_quote_age_ms <= 120_000
            or not 0 <= quote_age_ms - assessed_quote_age_ms <= 120_000):
        raise web.HTTPConflict(text="localnet_candidate_assessment_quote_age_mismatch")

    route_fingerprint = hashlib.sha256(
        f"{mint}|{venue}|{route_address}|{route_slot}|{route_observed_at_ms}|{quote_input_raw}|{buy_amount}|{minimum_buy}|{minimum_sell}".encode()
    ).hexdigest()
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            account = await conn.fetchrow(
                """SELECT account_id,paused,entries_frozen FROM paper_accounts
                   WHERE account_id=$1 FOR SHARE""", account_id,
            )
            if account is None:
                raise web.HTTPNotFound(text="paper_account_not_found")
            if account["paused"] is not False or account["entries_frozen"] is not False:
                raise web.HTTPConflict(text="paper_account_paused_or_frozen")
            observation = await conn.fetchrow(
                """SELECT action,observed_at_ms,evidence FROM paper_strategy_observations
                   WHERE account_id=$1 AND observation_id=$2 AND mint=$3 FOR UPDATE""",
                account_id, observation_id, mint,
            )
            if observation is None or observation["action"] not in {"EnterPaper", "EnterPaperResearch"}:
                raise web.HTTPConflict(text="strategy_observation_not_entry_eligible")
            observation_age_ms = now_ms - int(observation["observed_at_ms"])
            if not 0 <= observation_age_ms <= 120_000:
                raise web.HTTPConflict(text="strategy_observation_stale_or_future")
            latest = await conn.fetchrow(
                """SELECT observation_id,action FROM paper_strategy_observations
                   WHERE account_id=$1 AND mint=$2
                   ORDER BY observed_at_ms DESC,created_at DESC,observation_id DESC LIMIT 1""",
                account_id, mint,
            )
            # Batch 28: a newer Enter observation confirms the
            # verdict and must not supersede this intent; only a
            # latest Watch/Reject does. Bounds above unchanged.
            if latest is None or latest["action"] not in {"EnterPaper", "EnterPaperResearch"}:
                raise web.HTTPConflict(text="strategy_observation_superseded")
            evidence = observation["evidence"]
            if isinstance(evidence, str):
                evidence = json.loads(evidence)
            if not isinstance(evidence, dict):
                raise web.HTTPConflict(text="localnet_intent_observation_evidence_missing")

            if venue == "pumpswap":
                route = evidence.get("pumpfun_pumpswap_quote")
                quote = route.get("quote") if isinstance(route, dict) else None
                provenance = route.get("fee_provenance") if isinstance(route, dict) else None
                if (not isinstance(provenance, dict)
                        or provenance.get("base_mint_owner") != PAPER_LOCALNET_SPL_TOKEN_PROGRAM):
                    raise web.HTTPConflict(text="localnet_intent_requires_classic_spl_mint")
                slots = (provenance.get("provider_a_slot"), provenance.get("provider_b_slot"))
                if any(isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in slots) or any(abs(v-route_slot)>2 for v in slots) or abs(slots[0]-slots[1])>2:
                    raise web.HTTPConflict(text="localnet_intent_dual_rpc_slot_quorum_invalid")
                try:
                    values = (
                        int(route.get("slot")), int(route.get("observed_at_ms")),
                        int(route.get("quote_input_raw")), int(quote.get("buy_base_gross_raw")),
                        int(quote.get("base_received_raw")), int(quote.get("sell_quote_net_raw")),
                        int(quote.get("buy_transfer_fee_raw")), int(quote.get("sell_transfer_fee_raw")),
                    )
                except (TypeError, ValueError, AttributeError):
                    values = ()
                if (not isinstance(route, dict) or not isinstance(quote, dict)
                        or route.get("source") != "pumpfun_pumpswap_dual_rpc"
                        or route.get("pool_address") != route_address
                        or values != (route_slot, route_observed_at_ms, quote_input_raw, buy_amount, minimum_buy, minimum_sell, 0, 0)
                        or quote.get("costs_complete") is not True):
                    raise web.HTTPConflict(text="pumpswap_route_does_not_match_strategy_observation")
            else:
                route = evidence.get("pumpfun_curve_quote")
                net_quote = route.get("net_quote") if isinstance(route, dict) else None
                if not isinstance(route, dict) or not isinstance(net_quote, dict):
                    raise web.HTTPConflict(text="pump_curve_route_evidence_missing")
                try:
                    values = (
                        int(route.get("slot")), int(route.get("observed_at_ms")),
                        int(route.get("quote_size_lamports")),
                        int(net_quote.get("quote_input_lamports")),
                        int(net_quote.get("buy_tokens_gross_raw")),
                        int(net_quote.get("tokens_received_raw")),
                        int(net_quote.get("sell_quote_net_lamports")),
                        int(net_quote.get("tokens_delivered_to_curve_raw")),
                    )
                except (TypeError, ValueError):
                    values = ()
                if (route.get("source") != "pumpfun_bonding_curve_onchain_rpc"
                        or route.get("curve_address") != route_address
                        or route.get("provider_quorum") is not True
                        or route.get("fee_schedule_complete") is not True
                        or len(values) != 8
                        or values[:7] != (route_slot, route_observed_at_ms, quote_input_raw, quote_input_raw, buy_amount, minimum_buy, minimum_sell)
                        or values[7] <= 0
                        or values[7] != assessment.get("tokens_delivered_to_curve_raw")
                        or net_quote.get("venue") != "pump_bonding_curve"
                        or net_quote.get("execution_ready") is not False
                        or not isinstance(net_quote.get("chain_costs"), dict)
                        or net_quote["chain_costs"].get("complete") is not False):
                    raise web.HTTPConflict(text="pump_curve_route_does_not_match_strategy_observation")
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1 || '|' || $2, 0))",
                str(account_id), mint,
            )
            existing = await conn.fetchrow(
                """SELECT intent_id,idempotency_key,mint,observation_id,strategy_input_digest,
                          route_venue,pool_address,bonding_curve_address,route_slot,
                          route_observed_at_ms,quote_input_raw,buy_token_amount_raw,
                          minimum_buy_token_raw,minimum_sell_quote_raw,
                          route_fingerprint_sha256,status,decision_to_intent_ms
                   FROM paper_localnet_candidate_intents
                   WHERE account_id=$1 AND observation_id=$2""",
                account_id, observation_id,
            )
            if existing is not None:
                same = (
                    existing["idempotency_key"] == idempotency_key
                    and existing["mint"] == mint
                    and existing["strategy_input_digest"].strip() == digest
                    and existing["route_venue"] == venue
                    and existing["pool_address"] == (pool_address if venue == "pumpswap" else None)
                    and existing["bonding_curve_address"] == (curve_address if venue == "pump" else None)
                    and existing["route_slot"] == route_slot
                    and existing["route_observed_at_ms"] == route_observed_at_ms
                    and existing["quote_input_raw"] == quote_input_raw
                    and existing["buy_token_amount_raw"] == buy_amount
                    and existing["minimum_buy_token_raw"] == minimum_buy
                    and existing["minimum_sell_quote_raw"] == minimum_sell
                    and existing["route_fingerprint_sha256"].strip() == route_fingerprint
                )
                if not same:
                    raise web.HTTPConflict(text="localnet_candidate_intent_idempotency_conflict")
                return web.json_response({
                    "persisted": True, "idempotent_replay": True,
                    "intent_id": str(existing["intent_id"]), "status": existing["status"],
                    "decision_to_intent_ms": existing["decision_to_intent_ms"],
                })
            active = await conn.fetchrow(
                """SELECT intent_id FROM paper_localnet_candidate_intents
                   WHERE account_id=$1 AND mint=$2 AND status IN ('queued','claimed') LIMIT 1""",
                account_id, mint,
            )
            if active is not None:
                raise web.HTTPConflict(text="localnet_candidate_intent_already_active")
            # Decision->intent latency (batch 4): observation_age_ms
            # was already computed for the staleness gate above and
            # discarded; persist it with the intent so the wait is
            # measurable stratified by venue/action instead of lost.
            intent = await conn.fetchrow(
                """INSERT INTO paper_localnet_candidate_intents
                   (account_id,observation_id,mint,idempotency_key,strategy_action,
                    strategy_input_digest,strategy_input_envelope,route_venue,pool_address,
                    bonding_curve_address,route_slot,route_observed_at_ms,quote_input_raw,
                    buy_token_amount_raw,minimum_buy_token_raw,minimum_sell_quote_raw,
                    quote_age_ms,route_fingerprint_sha256,
                    decision_observed_at_ms,decision_to_intent_ms)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
                   RETURNING intent_id,status,decision_to_intent_ms""",
                account_id, observation_id, mint, idempotency_key, observation["action"],
                digest, envelope_text, venue, pool_address if venue == "pumpswap" else None,
                curve_address if venue == "pump" else None, route_slot, route_observed_at_ms,
                quote_input_raw, buy_amount, minimum_buy, minimum_sell, quote_age_ms,
                route_fingerprint,
                int(observation["observed_at_ms"]), observation_age_ms,
            )
    return web.json_response({
        "persisted": True, "idempotent_replay": False,
        "intent_id": str(intent["intent_id"]), "status": intent["status"],
        "route_fingerprint_sha256": route_fingerprint,
        "decision_to_intent_ms": intent["decision_to_intent_ms"],
    }, status=201)

MAX_LATENCY_DIAGNOSTIC_ROWS = 1000
MAX_LATENCY_DIAGNOSTIC_WINDOW_MS = 7 * 24 * 60 * 60 * 1000


async def internal_paper_latency_diagnostics(request: web.Request) -> web.Response:
    """Bounded, aggregate-only latency diagnostics for one PAPER account."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.query.get("account_id", ""))
        start_ms = int(request.query.get("start_ms", ""))
        end_ms = int(request.query.get("end_ms", ""))
        limit = int(request.query.get("limit", "500"))
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        if (start_ms <= 0 or end_ms < start_ms or end_ms > now_ms
                or end_ms - start_ms > MAX_LATENCY_DIAGNOSTIC_WINDOW_MS
                or not 1 <= limit <= MAX_LATENCY_DIAGNOSTIC_ROWS):
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="invalid_latency_diagnostics_window") from None

    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT observation_id,observed_at_ms,evidence->'latency_trace' AS latency_trace,
                      evidence->'curve_mirror_round_trip' AS curve_mirror_round_trip,
                      evidence->'pumpfun_curve_quote' AS pumpfun_curve_quote
               FROM paper_strategy_observations
               WHERE account_id=$1 AND observed_at_ms >= $2 AND observed_at_ms <= $3
               ORDER BY observed_at_ms DESC,observation_id DESC
               LIMIT $4""",
            account_id, start_ms, end_ms, limit + 1,
        )
        # Persisted decision->intent latency (migration 146), same
        # bounded account/window, stratified in the aggregation.
        entry_intent_rows = await conn.fetch(
            """SELECT decision_to_intent_ms,route_venue,strategy_action
               FROM paper_localnet_candidate_intents
               WHERE account_id=$1 AND decision_observed_at_ms >= $2
                 AND decision_observed_at_ms <= $3
               ORDER BY decision_observed_at_ms DESC
               LIMIT $4""",
            account_id, start_ms, end_ms, limit + 1,
        )
        exit_intent_rows = await conn.fetch(
            """SELECT decision_to_intent_ms,reason
               FROM paper_exit_intents
               WHERE account_id=$1 AND decision_observed_at_ms >= $2
                 AND decision_observed_at_ms <= $3
               ORDER BY decision_observed_at_ms DESC
               LIMIT $4""",
            account_id, start_ms, end_ms, limit + 1,
        )
    traces = []
    shadow_rows = []
    for row in rows[:limit + 1]:
        trace = row["latency_trace"]
        if isinstance(trace, str):
            try:
                trace = json.loads(trace)
            except (ValueError, TypeError):
                trace = None
        traces.append(trace)
        shadow = {}
        for key in ("curve_mirror_round_trip", "pumpfun_curve_quote"):
            try:
                value = row[key]
            except (KeyError, IndexError, TypeError):
                value = None
            if isinstance(value, str):
                try:
                    value = json.loads(value)
                except (ValueError, TypeError):
                    value = None
            shadow[key] = value
        shadow_rows.append(shadow)
    result = aggregate_latency_traces(
        traces, generated_at_ms=int(datetime.now(timezone.utc).timestamp() * 1000),
        window_start_ms=start_ms, window_end_ms=end_ms, max_rows=limit,
    )
    result["decision_to_intent"] = aggregate_decision_to_intent(
        [
            {**dict(row), "intent_kind": "entry"}
            for row in entry_intent_rows[:limit]
        ] + [
            {**dict(row), "intent_kind": "exit"}
            for row in exit_intent_rows[:limit]
        ],
        max_rows=limit,
    )
    result["decision_to_intent"]["has_more"] = bool(
        len(entry_intent_rows) > limit or len(exit_intent_rows) > limit)
    result["curve_mirror_shadow"] = aggregate_curve_mirror_shadow(
        shadow_rows, max_rows=limit)
    result["account_id"] = str(account_id)
    result["rows_scanned"] = min(len(rows), limit + 1)
    result["partial"] = bool(result["truncated"])
    result["has_more"] = bool(result["truncated"])
    return web.json_response(result)


async def internal_paper_candidate_diagnostics(request: web.Request) -> web.Response:
    """Read immutable candidate evidence with the separately persisted localnet-intent lifecycle."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.query.get("account_id", ""))
        limit = int(request.query.get("limit", "50"))
        mint = request.query.get("mint")
        if not 1 <= limit <= 100:
            raise ValueError("limit_out_of_range")
        if mint is not None and (
            not 32 <= len(mint) <= 44
            or any(ch not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for ch in mint)
        ):
            raise ValueError("invalid_mint")
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_candidate_diagnostics_query") from None

    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT account_id,observation_id,mint,action,observed_at_ms,
                      decision_funnel,localnet_intent_queued,localnet_intent_status,
                      localnet_intent_id,localnet_route_venue,
                      localnet_intent_created_at,localnet_intent_updated_at,
                      localnet_intent_has_error,localnet_intent_is_fill,
                      live_execution_authorized
               FROM paper_candidate_diagnostic_lifecycle
               WHERE account_id=$1 AND ($2::text IS NULL OR mint=$2)
               ORDER BY observed_at_ms DESC,observation_id DESC
               LIMIT $3""",
            account_id, mint, limit,
        )
    items = []
    for row in rows:
        funnel = row["decision_funnel"]
        if isinstance(funnel, str):
            try:
                funnel = json.loads(funnel)
            except json.JSONDecodeError:
                funnel = {}
        items.append({
            "observation_id": row["observation_id"],
            "mint": row["mint"],
            "action": row["action"],
            "observed_at_ms": row["observed_at_ms"],
            "decision_funnel": funnel if isinstance(funnel, dict) else {},
            "localnet_intent": {
                "queued": row["localnet_intent_queued"],
                "status": row["localnet_intent_status"],
                "intent_id": str(row["localnet_intent_id"]) if row["localnet_intent_id"] else None,
                "venue": row["localnet_route_venue"],
                "created_at": row["localnet_intent_created_at"].isoformat()
                    if row["localnet_intent_created_at"] else None,
                "updated_at": row["localnet_intent_updated_at"].isoformat()
                    if row["localnet_intent_updated_at"] else None,
                "has_error": row["localnet_intent_has_error"],
                "is_fill": row["localnet_intent_is_fill"],
            },
            "live_execution_authorized": row["live_execution_authorized"],
        })
    return web.json_response({"items": items, "count": len(items), "limit": limit})


async def internal_paper_position_exit_quote(request: web.Request) -> web.Response:
    """Fetch a fresh Jupiter sell quote for the exact remaining token quantity."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint_must_be_base58_public_key")
    try:
        token_amount_raw = int(request.query.get("token_amount_raw", "0"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid_token_amount_raw")
    if token_amount_raw <= 0 or token_amount_raw > 2**128 - 1:
        raise web.HTTPBadRequest(text="positive_token_amount_raw_required")

    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        decimals = await conn.fetchrow(
            """SELECT COUNT(DISTINCT provider_id) AS provider_count,
                      MIN(decimals) AS min_decimals, MAX(decimals) AS max_decimals,
                      MIN(slot) AS min_slot, MAX(slot) AS max_slot,
                      COUNT(DISTINCT (owner_program,mint_authority,freeze_authority,
                                      supply_raw,decimals,initialized)) AS agreement_count,
                      MIN(owner_program) AS owner_program,
                      BOOL_OR(token_2022_extensions_present) AS token_2022_extensions_present,
                      BOOL_AND(initialized) AS initialized
               FROM collector_mint_authority_observations
               WHERE mint=$1 AND observed_at<=now()
                 AND observed_at>=now()-interval '45 seconds'
                 AND provider_id=ANY($2::text[])""",
            mint, list(provider_ids),
        )
    verified = bool(
        decimals is not None
        and int(decimals["provider_count"] or 0) >= 2
        and decimals["min_decimals"] is not None
        and decimals["min_decimals"] == decimals["max_decimals"]
        and int(decimals["agreement_count"] or 0) == 1
        and decimals["min_slot"] is not None and decimals["max_slot"] is not None
        and int(decimals["max_slot"]) - int(decimals["min_slot"]) <= 32
        and decimals["initialized"] is True
        and 0 <= int(decimals["min_decimals"]) <= 18
    )
    classic_spl = bool(
        verified
        and decimals["owner_program"] == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        and decimals["token_2022_extensions_present"] is False
    )
    if not classic_spl:
        raise web.HTTPConflict(text="position_exit_quote_transfer_fee_unverified")

    from .jupiter_gateway import PRIORITY_EXIT, JupiterGateway
    from .jupiter_route_quotes import fetch_order_quote
    timeout = ClientTimeout(total=10)
    try:
        # Exit quotes reserve the shared gateway at top priority; the
        # wait stays outside the 3-second freshness budget.
        gateway = JupiterGateway(request.app[POOL_KEY])
        await gateway.acquire(PRIORITY_EXIT, "exit_quote")
        quote_started_at = datetime.now(timezone.utc)
        async with ClientSession(timeout=timeout) as session:
            quote = await fetch_order_quote(
                session, mint, WRAPPED_SOL_MINT, str(token_amount_raw),
                throttle_after=False, pace_request=False,
                gateway=gateway, priority=PRIORITY_EXIT, caller="exit_quote",
            )
    except Exception as exc:
        raise web.HTTPBadGateway(text=f"position_exit_quote_unavailable:{type(exc).__name__}") from exc
    quote_age_ms = max(0, int((datetime.now(timezone.utc) - quote_started_at).total_seconds() * 1000))
    if quote_age_ms > 3_000:
        raise web.HTTPConflict(text="position_exit_quote_stale")
    fee_keys = ("signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports")
    fees_complete = all(quote.get(key) is not None for key in fee_keys)
    jito_tip_lamports = quote.get("jito_tip_lamports")
    if (jito_tip_lamports is not None
            and (isinstance(jito_tip_lamports, bool) or not isinstance(jito_tip_lamports, int)
                 or jito_tip_lamports < 0)):
        raise web.HTTPBadGateway(text="position_exit_quote_jito_tip_invalid")
    return web.json_response({
        "mint": mint,
        "token_amount_raw": str(token_amount_raw),
        "token_decimals": int(decimals["min_decimals"]),
        "token_decimals_verified": True,
        "transfer_fee_complete": True,
        "observed_at": quote_started_at.isoformat(),
        "age_ms": quote_age_ms,
        "sell": {
            "in_amount": quote["in_amount"],
            "out_amount": quote["out_amount"],
            "router": quote["router"],
            "price_impact_pct": quote["price_impact_pct"],
            **{key: quote[key] for key in fee_keys},
            "jito_tip_lamports": jito_tip_lamports,
        },
        # Unknown Jito/non-Jito transport cost is not silently treated as zero.
        "network_fees_complete": fees_complete and jito_tip_lamports is not None,
        "quote_only": True,
        "transaction_built": False,
        "simulated": False,
        "execution_ready": False,
        "indicative_only": True,
    })

async def internal_paper_round_trip_quote(request: web.Request) -> web.Response:
    """Fetch a fresh exact-notional Jupiter pair and attach current dual-provider mint metadata."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint_must_be_base58_public_key")
    try:
        expected_size = int(request.query.get("size_lamports", "0"))
        max_age = int(request.query.get("max_age_seconds", "20"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid_quote_size_or_age")
    if not 1_000_000 <= expected_size <= 5_000_000_000 or not 1 <= max_age <= 30:
        raise web.HTTPBadRequest(text="quote_size_must_be_0_001_to_5_sol_and_age_1_to_30_required")

    provider_ids = configured_provider_ids()
    async with request.app[POOL_KEY].acquire() as conn:
        decimals = await conn.fetchrow(
            """SELECT COUNT(DISTINCT provider_id) AS provider_count,
                      MIN(decimals) AS min_decimals, MAX(decimals) AS max_decimals,
                      MIN(slot) AS min_slot, MAX(slot) AS max_slot,
                      COUNT(DISTINCT (owner_program,mint_authority,freeze_authority,
                                      supply_raw,decimals,initialized)) AS agreement_count,
                      MIN(owner_program) AS owner_program,
                      BOOL_OR(token_2022_extensions_present) AS token_2022_extensions_present,
                      BOOL_AND(initialized) AS initialized
               FROM collector_mint_authority_observations
               WHERE mint=$1 AND observed_at<=now()
                 AND observed_at>=now()-interval '45 seconds'
                 AND provider_id=ANY($2::text[])""",
            mint, list(provider_ids),
        )
    decimals_verified = bool(
        decimals is not None
        and int(decimals["provider_count"] or 0) >= 2
        and decimals["min_decimals"] is not None
        and decimals["min_decimals"] == decimals["max_decimals"]
        and int(decimals["agreement_count"] or 0) == 1
        and decimals["min_slot"] is not None and decimals["max_slot"] is not None
        and int(decimals["max_slot"]) - int(decimals["min_slot"]) <= 32
        and decimals["initialized"] is True
        and 0 <= int(decimals["min_decimals"]) <= 18
    )
    authority = {
        "status": "available" if decimals_verified else "partial",
        "provider_count": int(decimals["provider_count"] or 0) if decimals is not None else 0,
        "agreement": decimals_verified,
        "initialized": bool(decimals["initialized"]) if decimals is not None else False,
        "decimals": int(decimals["min_decimals"]) if decimals_verified else None,
        "owner_program": decimals["owner_program"] if decimals is not None else None,
        "token_2022_extensions_present": (
            decimals["token_2022_extensions_present"] if decimals is not None else None
        ),
    }

    # Fetch a fresh pair at the decision boundary. A periodic database snapshot
    # is not fresh enough to authorize a modelled PAPER entry. The quote remains
    # indicative; the Rust model applies explicit adverse slippage and fee stress.
    from .jupiter_route_quotes import (
        apply_mint_authority_assessment, fetch_round_trip_quote, persist_round_trip_quote,
    )
    try:
        timeout = ClientTimeout(total=10)
        async with ClientSession(timeout=timeout) as session:
            from .jupiter_gateway import PRIORITY_ENTRY, JupiterGateway
            observation = await fetch_round_trip_quote(
                session, mint, expected_size,
                gateway=JupiterGateway(request.app[POOL_KEY]),
                priority=PRIORITY_ENTRY)
        apply_mint_authority_assessment(observation, authority)
        quote_id = await persist_round_trip_quote(request.app[POOL_KEY], observation)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        raise web.HTTPBadGateway(
            text=f"fresh_round_trip_quote_unavailable:{type(exc).__name__}"
        ) from exc

    async with request.app[POOL_KEY].acquire() as conn:
        row = await conn.fetchrow(
            """SELECT quote_id,mint,quote_provider,observed_at,
                      quote_size_lamports::text,
                      buy_in_amount_raw::text,buy_out_amount_raw::text,buy_router,
                      buy_price_impact_pct::text,buy_network_fees,
                      sell_in_amount_raw::text,sell_out_amount_raw::text,sell_router,
                      sell_price_impact_pct::text,sell_network_fees,
                      network_fees_complete,transfer_fee_complete,
                      quote_only,transaction_built,simulated,execution_ready,missing,
                      GREATEST(0,EXTRACT(EPOCH FROM (now()-observed_at))*1000)::BIGINT AS age_ms
               FROM collector_jupiter_route_quotes
               WHERE quote_id=$1 AND mint=$2 AND quote_size_lamports=$3
                 AND observed_at<=now()""",
            quote_id, mint, expected_size,
        )
    if row is None:
        raise web.HTTPBadGateway(text="fresh_round_trip_quote_persist_failed")
    if row["age_ms"] > max_age * 1000:
        raise web.HTTPConflict(text="round_trip_quote_stale")
    buy_network_fees = _json_object(row["buy_network_fees"])
    sell_network_fees = _json_object(row["sell_network_fees"])
    network_fees_complete = bool(
        row["network_fees_complete"]
        and _network_fee_object_complete(buy_network_fees)
        and _network_fee_object_complete(sell_network_fees)
    )
    transfer_fee_verified = bool(
        row["transfer_fee_complete"] and decimals_verified
        and decimals is not None
        and decimals["owner_program"] == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        and decimals["token_2022_extensions_present"] is False
    )
    return web.json_response({
        "quote_id": int(row["quote_id"]), "mint": row["mint"],
        "quote_provider": row["quote_provider"],
        "observed_at": row["observed_at"].isoformat(),
        "age_ms": int(row["age_ms"]),
        "quote_size_lamports": row["quote_size_lamports"],
        "buy": {
            "in_amount": row["buy_in_amount_raw"], "out_amount": row["buy_out_amount_raw"],
            "router": row["buy_router"],
            "price_impact_pct": row["buy_price_impact_pct"],
            **buy_network_fees,
        },
        "sell": {
            "in_amount": row["sell_in_amount_raw"], "out_amount": row["sell_out_amount_raw"],
            "router": row["sell_router"],
            "price_impact_pct": row["sell_price_impact_pct"],
            **sell_network_fees,
        },
        "quote_only": bool(row["quote_only"]),
        "transaction_built": bool(row["transaction_built"]),
        "simulated": bool(row["simulated"]),
        "network_fees_complete": network_fees_complete,
        "transfer_fee_complete": transfer_fee_verified,
        "execution_ready": bool(row["execution_ready"]),
        "missing": row["missing"],
        "indicative_only": True,
        "token_decimals": int(decimals["min_decimals"]) if decimals_verified else None,
        "token_decimals_verified": decimals_verified,
        "token_2022_extensions_present": (
            decimals["token_2022_extensions_present"] if decimals is not None else None
        ),
    })


# Decision-boundary curve quote throttle: one full dual-RPC fetch
# (curve + fee batch + epoch + priority ~= 4 background grants/provider)
# per mint per 45 s AFTER a fresh success (halved from 90 s,
# 2026-12-23: the daemon only spends this after demand + could-unblock
# and the atomic claim in observe_curve_mint still prevents duplicate
# RPC, so 90 s only delayed fresh-quote coincidence with the 30 s
# organic window). The daemon asks every cycle while the fresh-quote
# gate is the blocker; without this, hot=2 would offer ~32 background
# grants/min/provider against a ~8/min background share. A throttled
# ask is fail-closed (409), never a stale quote dressed as fresh.
# Failures do NOT start the throttle (2026-12-18): a
# config/quorum/fee failure throttled for the full window made the
# fresh-quote gate unreachable for whole leases even after the cause
# cleared; retry cadence stays bounded by the daemon cycle and the
# shared provider pacing grants every RPC call already waits on.
_CURVE_DECISION_QUOTE_THROTTLE_SECONDS = 45.0
# A quote served already older than the 1.5 s rugpull gate must not
# burn the full throttle (2026-12-19): it gets a 5 s retry
# window (spend is now reserved for could-unblock cycles, so this
# cannot become diagnostic burn), while a usable (<=1.5 s) serve
# keeps 45 s.
_CURVE_DECISION_QUOTE_STALE_RETRY_SECONDS = 5.0
_curve_decision_quote_last_success: dict[str, tuple] = {}


def _arm_decision_quote_throttle(mint: str, age_ms: int) -> float:
    window = (_CURVE_DECISION_QUOTE_THROTTLE_SECONDS if age_ms <= 1_500
              else _CURVE_DECISION_QUOTE_STALE_RETRY_SECONDS)
    _curve_decision_quote_last_success[mint] = (time.monotonic(), window)
    return window


def _decision_quote_throttle_age(mint: str, now_mono: float):
    """Seconds since the throttling serve, or None when not throttled."""
    entry = _curve_decision_quote_last_success.get(mint)
    if entry is None:
        return None
    served_mono, window = entry
    age = now_mono - served_mono
    return age if age < window else None


def _decision_quote_execution_tuple(venue: str, row: dict,
                                    quote_size_lamports: int) -> dict:
    """Complete depth/cost/impact tuple from the same reserves.

    The decision quote previously refreshed only sell output/age/
    impact, leaving depth/cost/buy-impact judged on the envelope's
    older quote (2026-12-19). Depth is measured at the quote size
    (the research position cap), same multiples/2 pp cap as the
    envelope ladder. Any unprovable field stays None, fail-closed.
    """
    now = datetime.now(timezone.utc)
    if venue == VENUE_PUMP_BONDING_CURVE:
        data = curve_execution_data(row, now=now, quorum_fields={})
        depth = curve_sell_depth_ratio(row, quote_size_lamports)
    else:
        data = pumpswap_execution_data(row, now=now, quorum_fields={})
        depth = pumpswap_sell_depth_ratio(row, quote_size_lamports)
    if data is None:
        return {"buy_price_impact_pct": None,
                "round_trip_cost_fraction": None,
                "sell_depth_to_position_ratio": None}
    try:
        buy_impact = float(data["buy_price_impact_pct"])
    except (TypeError, ValueError):
        buy_impact = None
    return {
        "buy_price_impact_pct": buy_impact,
        "round_trip_cost_fraction": data.get("round_trip_cost_fraction"),
        "sell_depth_to_position_ratio": depth,
    }


def _decision_tuple_complete(tuple_: dict) -> bool:
    """All depth/cost/impact fields proven; any None fails closed.

    Persisted curve validation was weaker than PumpSwap: a quote
    whose execution tuple recomputed to all-None was still served
    (audit 2026-12-19)."""
    return all(tuple_.get(key) is not None for key in (
        "buy_price_impact_pct", "round_trip_cost_fraction",
        "sell_depth_to_position_ratio"))


def _honest_age_ms(row) -> int:
    """Age at response time, not at DB-read time."""
    observed = row["observed_at"]
    now = datetime.now(timezone.utc)
    return max(int(row["age_ms"]),
               int((now - observed).total_seconds() * 1000))


_curve_decision_quote_locks: dict[str, asyncio.Lock] = {}


def _evict_decision_quote_state(now_mono: float | None = None) -> None:
    """Bound per-mint lock/throttle state (audit v2: locks never evicted).

    Only unlocked locks whose throttle window has expired are dropped;
    a held lock or an active throttle is never evicted.
    """
    if len(_curve_decision_quote_locks) <= 512:
        return
    now_mono = time.monotonic() if now_mono is None else now_mono
    for mint in list(_curve_decision_quote_locks):
        if _decision_quote_throttle_age(mint, now_mono) is not None:
            continue
        if not _curve_decision_quote_locks[mint].locked():
            del _curve_decision_quote_locks[mint]
            _curve_decision_quote_last_success.pop(mint, None)


async def _persisted_decision_quote(pool, mint: str, expected_size: int = 30_000_000):
    """Fresh persisted curve/PumpSwap quote as decision response.

    Serving it costs zero RPC and lets the second runtime consume
    the first runtime's fetch inside the 3 s gate instead of a
    throttled 409 (2026-12-18). Same completeness bars as fetch.
    """
    async def fetch_curve_row():
        async with pool.acquire() as conn:
            return await conn.fetchrow(
                """SELECT quote_id,mint,curve_address,slot,curve_complete,
                          quote_mint,creator,execution_ready,
                          virtual_token_reserves::text,virtual_quote_reserves::text,
                          real_token_reserves::text,real_quote_reserves::text,
                          token_total_supply::text,
                          quote_size_lamports,buy_impact_pct_gross::text,
                          sell_impact_pct_gross::text,
                          provider_quorum,fee_schedule_complete,
                          net_quote_payload,observed_at,
                          GREATEST(0,EXTRACT(EPOCH FROM (now()-observed_at))*1000)::BIGINT AS age_ms
                   FROM pumpfun_curve_quotes
                   WHERE mint=$1 AND quote_size_lamports=$2
                   ORDER BY observed_at DESC,quote_id DESC LIMIT 1""",
                mint, expected_size)

    async def fetch_pool_row():
        async with pool.acquire() as conn:
            return await conn.fetchrow(
                """SELECT quote_id,mint,pool_address,slot,quote_input_raw,
                          quote_payload,fee_provenance,observed_at,
                          GREATEST(0,EXTRACT(EPOCH FROM (now()-observed_at))*1000)::BIGINT AS age_ms
                   FROM pumpfun_pumpswap_quotes
                   WHERE mint=$1 AND quote_input_raw=$2
                   ORDER BY observed_at DESC,quote_id DESC LIMIT 1""",
                mint, expected_size)

    # Independent venue reads in parallel: sequential re-reads aged
    # the quote inside the 3 s gate for no ordering benefit.
    row, pool_row = await asyncio.gather(
        fetch_curve_row(), fetch_pool_row())
    candidates = []
    if row is not None and row["curve_complete"] is False \
            and row["age_ms"] <= 3_000:
        net = _json_object(row["net_quote_payload"])
        sell_net = net.get("sell_quote_net_lamports")
        chain = net.get("chain_costs") if isinstance(
            net.get("chain_costs"), dict) else {}
        if (row["provider_quorum"] is True
                and row["fee_schedule_complete"] is True
                and net.get("venue") == VENUE_PUMP_BONDING_CURVE
                and isinstance(sell_net, int) and sell_net > 0
                and chain.get("execution_costs_complete") is True):
            tuple_ = _decision_quote_execution_tuple(
                VENUE_PUMP_BONDING_CURVE, dict(row),
                int(row["quote_size_lamports"]))
            if not _decision_tuple_complete(tuple_):
                tuple_ = None
            if tuple_ is not None:
              candidates.append((row["observed_at"], {
                "venue": VENUE_PUMP_BONDING_CURVE,
                "quote_id": int(row["quote_id"]), "mint": mint,
                "curve_address": row["curve_address"],
                "slot": int(row["slot"]),
                "observed_at": row["observed_at"].isoformat(),
                "observed_at_ms": int(row["observed_at"].timestamp() * 1000),
                "age_ms": int(row["age_ms"]),
                "quote_size_lamports": int(row["quote_size_lamports"]),
                "buy_tokens_received_raw": str(net.get("tokens_received_raw")),
                "sell_output_lamports": sell_net,
                "sell_price_impact_pct": row["sell_impact_pct_gross"],
                **tuple_,
                "network_fees_complete": True,
                "transfer_fee_complete": True, "quote_only": True,
                "transaction_built": False, "simulated": False,
                "execution_ready": False, "indicative_only": True, "reused_persisted_quote": True}))
    if pool_row is not None and pool_row["age_ms"] <= 3_000:
        pool_data = pumpswap_execution_data(
            dict(pool_row), now=datetime.now(timezone.utc),
            quorum_fields={})
        tuple_ = (_decision_quote_execution_tuple(
            VENUE_PUMPSWAP, dict(pool_row),
            int(pool_row["quote_input_raw"]))
            if pool_data is not None else {})
        if pool_data is not None and _decision_tuple_complete(tuple_):
            payload = _json_object(pool_row["quote_payload"])
            candidates.append((pool_row["observed_at"], {
                "venue": VENUE_PUMPSWAP,
                "quote_id": int(pool_row["quote_id"]), "mint": mint,
                "curve_address": pool_row["pool_address"],
                "pool_address": pool_row["pool_address"],
                "slot": int(pool_row["slot"]),
                "observed_at": pool_row["observed_at"].isoformat(),
                "observed_at_ms": int(pool_row["observed_at"].timestamp() * 1000),
                "age_ms": int(pool_row["age_ms"]),
                "quote_size_lamports": int(pool_row["quote_input_raw"]),
                "buy_tokens_received_raw": str(payload.get("base_received_raw")),
                "sell_output_lamports": int(payload["sell_quote_net_raw"]),
                "sell_price_impact_pct": payload.get("sell_impact_pct_gross"),
                **tuple_,
                "network_fees_complete": True,
                "transfer_fee_complete": True, "quote_only": True,
                "transaction_built": False, "simulated": False,
                "execution_ready": False, "indicative_only": True, "reused_persisted_quote": True}))
    if not candidates:
        return None
    return max(candidates, key=lambda item: item[0])[1]


async def _quote_attempt_duplicate(pool, mint, served_quote_id, fetch_started_at):
    """True when a poller quote for the mint landed during the fetch.

    A different quote row observed inside [fetch_start-5s, now] means
    poller and endpoint spent dual-RPC grants on the same mint in the
    same window (audit v2 duplicate counter). Fail-soft False.
    """
    if fetch_started_at is None:
        return False
    try:
        async with pool.acquire() as conn:
            found = await conn.fetchval(
                """SELECT EXISTS(
                     SELECT 1 FROM pumpfun_pumpswap_quotes
                     WHERE mint=$1 AND quote_id<>$2
                       AND observed_at >= $3::timestamptz - interval '5 seconds'
                     UNION ALL
                     SELECT 1 FROM pumpfun_curve_quotes
                     WHERE mint=$1 AND quote_id<>$2
                       AND observed_at >= $3::timestamptz - interval '5 seconds')""",
                mint, int(served_quote_id or -1), fetch_started_at)
        return bool(found)
    except Exception:
        return False


async def _record_served_quote(pool, mint, venue, quote_id, age_ms,
                               fetch_ms, lock_wait_ms, fetch_started_at):
    duplicate = await _quote_attempt_duplicate(
        pool, mint, quote_id, fetch_started_at)
    await record_acceptance_event(
        pool, kind="quote_attempt", mint=mint, venue=venue,
        source="decision_endpoint", outcome="served_fresh",
        quote_id=quote_id, age_ms=age_ms, fetch_ms=fetch_ms,
        lock_wait_ms=lock_wait_ms, reused=False, duplicate=duplicate)
    return duplicate


async def internal_paper_curve_round_trip_quote(request: web.Request) -> web.Response:
    """Fresh exact-size curve/PumpSwap round trip at the decision boundary.

    Venue counterpart of internal_paper_round_trip_quote: Jupiter cannot
    route pre-graduation mints, so the <=3 s sell-quote freshness gate
    is refreshed from the same dual-RPC curve producer that feeds the
    envelope (observe_curve_mint), persisted before responding. The
    fetch wait stays outside the freshness budget, exactly as the
    Jupiter gateway wait does; age is measured from the persisted
    observation. Quote-only: nothing is built, simulated or signed.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint_must_be_base58_public_key")
    try:
        expected_size = int(request.query.get("size_lamports", "0"))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid_quote_size")
    from .pumpfun_curve_quotes import (
        LAMPORTS_PER_SOL,
        QUOTE_CLAIM_HELD, QUOTE_SIZE_SOL, observe_curve_mint,
        record_quote_poll_result,
    )
    from decimal import ROUND_CEILING
    producer_size = int(
        (QUOTE_SIZE_SOL * LAMPORTS_PER_SOL).to_integral_value(rounding=ROUND_CEILING))
    if expected_size != producer_size:
        raise web.HTTPConflict(
            text="curve_quote_size_mismatch_producer_fixed_size")
    pool = request.app[POOL_KEY]
    _evict_decision_quote_state()
    lock = _curve_decision_quote_locks.setdefault(mint, asyncio.Lock())
    lock_wait_started = time.monotonic()
    fetch_ms = None
    fetch_started_at = None
    async with lock:
        lock_wait_ms = int((time.monotonic() - lock_wait_started) * 1000)
        persisted = await _persisted_decision_quote(pool, mint, producer_size)
        if persisted is not None:
            await record_acceptance_event(
                pool, kind="quote_attempt", mint=mint,
                venue=persisted.get("venue"), source="decision_endpoint",
                outcome="served_reused", quote_id=persisted.get("quote_id"),
                age_ms=persisted.get("age_ms"), lock_wait_ms=lock_wait_ms,
                reused=True, duplicate=False)
            return web.json_response(persisted)
        now_mono = time.monotonic()
        throttle_age = _decision_quote_throttle_age(mint, now_mono)
        # Batch 28: a demand-confirmed ask (daemon gates organic>=8
        # + unique>=20 before setting demand=1) must not be locked
        # out by the 45 s preparation throttle -- the spike the
        # preparation anticipated would lose its only fresh quote.
        # Claim/pacing downstream still bound the fetch.
        demand_confirmed = request.query.get("demand") == "1"
        if throttle_age is not None and not demand_confirmed:
            LOG.info(
                "curve_decision_quote_throttled mint=%s throttle_age_s=%.1f "
                "lock_wait_ms=%s", mint[:10], throttle_age, lock_wait_ms)
            await record_acceptance_event(
                pool, kind="quote_attempt", mint=mint, venue="curve_or_pumpswap",
                source="decision_endpoint", outcome="throttled",
                lock_wait_ms=lock_wait_ms, reused=False, duplicate=False,
                detail={"throttle_age_s": round(throttle_age, 1)})
            raise web.HTTPConflict(text="curve_decision_quote_throttled")
        # No shared-attempt age gate (2026-12-22): the daemon only
        # calls after demand>=8/20 + could-unblock, and the atomic
        # claim in observe_curve_mint prevents duplicate RPC. The
        # old 75 s gate made fresh exit quote coincide with the
        # 30 s organic window only ~25% of cycles.
        substitution = request.query.get("substitution") == "1"
        substitution_next = None
        substitution_advance = 0
        if substitution:
            # Owner poller cadence (batch 19) with anchored phase
            # advance (batch 22): PumpSwap period 60 s, advance
            # 15 s; curve period 105 s, advance 55 s. Both align
            # with the daemon's stored-age>=45 s trigger. The
            # claim anchors next_attempt_at to the poller grid,
            # so substitution occupies exactly the poller slot
            # it replaces, only earlier in phase.
            async with pool.acquire() as conn:
                pumpswap_known = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM "
                    "pumpfun_pumpswap_quotes WHERE mint=$1)", mint)
            if pumpswap_known:
                substitution_next, substitution_advance = 60, 15
            else:
                substitution_next, substitution_advance = 105, 55
        timeout = ClientTimeout(total=30)
        fetch_started_at = datetime.now(timezone.utc)
        fetch_started_mono = time.monotonic()
        try:
            async with ClientSession(timeout=timeout) as session:
                outcome = await observe_curve_mint(
                    pool, session, mint, hot=True,
                    source="decision_endpoint",
                    substitution_period_seconds=(
                        substitution_next or 0),
                    substitution_advance_seconds=substitution_advance)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await record_acceptance_event(
                pool, kind="quote_attempt", mint=mint, venue="curve_or_pumpswap",
                source="decision_endpoint", outcome="fetch_failed",
                fetch_ms=int((time.monotonic() - fetch_started_mono) * 1000),
                lock_wait_ms=lock_wait_ms, reused=False,
                detail={"error_type": type(exc).__name__})
            raise web.HTTPBadGateway(
                text=f"fresh_curve_quote_unavailable:{type(exc).__name__}") from exc
        fetch_ms = int((time.monotonic() - fetch_started_mono) * 1000)
        if outcome == QUOTE_CLAIM_HELD:
            # Lost the shared claim to a poller between the age
            # gate and the claim: zero RPC spent here. Serve the
            # winner's persisted quote if it already landed fresh,
            # else 409; never record over the winner's schedule.
            persisted = await _persisted_decision_quote(
                pool, mint, producer_size)
            # Batch 30: demand-confirmed ask waits briefly (DB
            # only, zero RPC) for the claim winner to land instead
            # of 409-ing away the 30 s organic window.
            if persisted is None and demand_confirmed and not substitution:
                for _ in range(12):
                    await asyncio.sleep(0.25)
                    persisted = await _persisted_decision_quote(
                        pool, mint, producer_size)
                    if persisted is not None:
                        break
            if persisted is not None:
                await record_acceptance_event(
                    pool, kind="quote_attempt", mint=mint,
                    venue=persisted.get("venue"),
                    source="decision_endpoint", outcome="served_reused",
                    quote_id=persisted.get("quote_id"),
                    age_ms=persisted.get("age_ms"), fetch_ms=fetch_ms,
                    lock_wait_ms=lock_wait_ms, reused=True,
                    duplicate=False, detail={"claim_held": True})
                return web.json_response(persisted)
            await record_acceptance_event(
                pool, kind="quote_attempt", mint=mint,
                venue="curve_or_pumpswap", source="decision_endpoint",
                # Batch 22: a substitution that loses the anchored
                # claim spent zero RPC and is not a duplicate; it
                # is simply not due in the advance window yet.
                outcome=("quote_not_due" if substitution
                         else QUOTE_CLAIM_HELD),
                fetch_ms=fetch_ms,
                lock_wait_ms=lock_wait_ms, reused=False,
                duplicate=not substitution)
            raise web.HTTPConflict(
                text="quote_not_due" if substitution
                else QUOTE_CLAIM_HELD)

        async def fetch_latest_curve_row():
            async with pool.acquire() as conn:
                return await conn.fetchrow(
                    """SELECT quote_id,mint,curve_address,slot,curve_complete,quote_mint,
                              creator,virtual_token_reserves::text,
                              virtual_quote_reserves::text,real_token_reserves::text,
                              real_quote_reserves::text,token_total_supply::text,
                              quote_size_lamports,buy_impact_pct_gross::text,
                              sell_impact_pct_gross::text,
                              provider_quorum,fee_schedule_complete,execution_ready,
                              net_quote_payload,observed_at,
                              GREATEST(0,EXTRACT(EPOCH FROM (now()-observed_at))*1000)::BIGINT AS age_ms
                       FROM pumpfun_curve_quotes
                       WHERE mint=$1 AND quote_size_lamports=$2
                       ORDER BY observed_at DESC,quote_id DESC LIMIT 1""",
                    mint, producer_size,
                )

        async def fetch_latest_pool_row():
            async with pool.acquire() as conn:
                return await conn.fetchrow(
                    """SELECT quote_id,mint,pool_address,slot,quote_input_raw,
                              quote_payload,fee_provenance,observed_at,
                              GREATEST(0,EXTRACT(EPOCH FROM (now()-observed_at))*1000)::BIGINT AS age_ms
                       FROM pumpfun_pumpswap_quotes
                       WHERE mint=$1 AND quote_input_raw=$2
                       ORDER BY observed_at DESC,quote_id DESC LIMIT 1""",
                    mint, producer_size,
                )

        # Poll-state recording and both venue re-reads are
        # independent processes; running them linearly aged the
        # served quote after sampled_at (2026-12-19).
        _, row, pool_row = await asyncio.gather(
            record_quote_poll_result(
                pool, mint, outcome, hot=True,
                source="decision_endpoint",
                substitution_next_seconds=substitution_next),
            fetch_latest_curve_row(),
            fetch_latest_pool_row())
        # Batch 30 venue fallback: a newer PumpSwap row that is
        # stale/incomplete must not hide a fresh complete curve
        # tuple (and vice versa). _persisted_decision_quote
        # already chooses only among valid complete candidates
        # inside the same 3 s gate; serve it when the fixed
        # newest-row branch below would pick the other venue.
        if (row is None or row["curve_complete"] is not False
                or (pool_row is not None
                    and pool_row["observed_at"] > row["observed_at"])):
            persisted = await _persisted_decision_quote(
                pool, mint, producer_size)
            if persisted is not None and persisted.get("venue") != VENUE_PUMPSWAP:
                if not substitution:
                    _arm_decision_quote_throttle(
                        mint, int(persisted.get("age_ms") or 0))
                await record_acceptance_event(
                    pool, kind="quote_attempt", mint=mint,
                    venue=persisted.get("venue"),
                    source="decision_endpoint", outcome="served_reused",
                    quote_id=persisted.get("quote_id"),
                    age_ms=persisted.get("age_ms"), fetch_ms=fetch_ms,
                    lock_wait_ms=lock_wait_ms, reused=True,
                    duplicate=False, detail={"venue_fallback": True})
                return web.json_response(persisted)
        # Lock held through selection/throttle/response: releasing
        # it after fetch let a concurrent request start a second
        # fetch or misattribute this row (audit 2026-12-19).
        if (row is None or row["curve_complete"] is not False
                or (pool_row is not None
                    and pool_row["observed_at"] > row["observed_at"])):
            # Graduated mint: observe_curve_mint persisted a dual-RPC
            # PumpSwap quote instead (boost pools included, 2026-12-18).
            # Same <=3 s freshness and complete-cost bar; validated by
            # exact recomputation from the persisted quorum reserves.
            if pool_row is None:
                raise web.HTTPConflict(text="curve_quote_not_bonding_curve_venue")
            if pool_row["age_ms"] > 3_000:
                await record_acceptance_event(
                    pool, kind="quote_attempt", mint=mint, venue=VENUE_PUMPSWAP,
                    source="decision_endpoint", outcome="stale",
                    quote_id=pool_row["quote_id"], age_ms=pool_row["age_ms"],
                    fetch_ms=fetch_ms, lock_wait_ms=lock_wait_ms, reused=False,
                    detail={"producer_outcome": str(outcome)[:64]})
                raise web.HTTPConflict(
                    text=f"pumpswap_quote_stale:outcome={outcome}:age_ms={pool_row['age_ms']}")
            pool_data = pumpswap_execution_data(
                dict(pool_row), now=datetime.now(timezone.utc),
                quorum_fields={})
            if pool_data is None:
                await record_acceptance_event(
                    pool, kind="quote_attempt", mint=mint, venue=VENUE_PUMPSWAP,
                    source="decision_endpoint", outcome="incomplete",
                    quote_id=pool_row["quote_id"], age_ms=pool_row["age_ms"],
                    fetch_ms=fetch_ms, lock_wait_ms=lock_wait_ms, reused=False,
                    detail={"producer_outcome": str(outcome)[:64]})
                raise web.HTTPConflict(
                    text=f"pumpswap_quote_incomplete:outcome={outcome}")
            payload = _json_object(pool_row["quote_payload"])
            tuple_ = _decision_quote_execution_tuple(
                VENUE_PUMPSWAP, dict(pool_row),
                int(pool_row["quote_input_raw"]))
            if not _decision_tuple_complete(tuple_):
                raise web.HTTPConflict(
                    text=f"pumpswap_quote_tuple_incomplete:outcome={outcome}")
            age_ms = _honest_age_ms(pool_row)
            if not substitution:
                _arm_decision_quote_throttle(mint, age_ms)
            await _record_served_quote(
                pool, mint, VENUE_PUMPSWAP, pool_row["quote_id"],
                age_ms, fetch_ms, lock_wait_ms, fetch_started_at)
            return web.json_response({
                "reused_persisted_quote": False,
                "venue": VENUE_PUMPSWAP,
                "quote_id": int(pool_row["quote_id"]),
                "mint": mint,
                "curve_address": pool_row["pool_address"],
                "pool_address": pool_row["pool_address"],
                "slot": int(pool_row["slot"]),
                "observed_at": pool_row["observed_at"].isoformat(),
                "observed_at_ms": int(pool_row["observed_at"].timestamp() * 1000),
                "age_ms": age_ms,
                "quote_size_lamports": int(pool_row["quote_input_raw"]),
                "buy_tokens_received_raw": str(payload.get("base_received_raw")),
                "sell_output_lamports": int(payload["sell_quote_net_raw"]),
                "sell_price_impact_pct": payload.get("sell_impact_pct_gross"),
                **tuple_,
                "network_fees_complete": True,
                "transfer_fee_complete": True,
                "quote_only": True,
                "transaction_built": False,
                "simulated": False,
                "execution_ready": False,
                "indicative_only": True,
            })
        if row["age_ms"] > 3_000:
            await record_acceptance_event(
                pool, kind="quote_attempt", mint=mint,
                venue=VENUE_PUMP_BONDING_CURVE, source="decision_endpoint",
                outcome="stale", quote_id=row["quote_id"], age_ms=row["age_ms"],
                fetch_ms=fetch_ms, lock_wait_ms=lock_wait_ms, reused=False,
                detail={"producer_outcome": str(outcome)[:64]})
            raise web.HTTPConflict(
                text=f"curve_quote_stale:outcome={outcome}:age_ms={row['age_ms']}")
        net = _json_object(row["net_quote_payload"])
        sell_net = net.get("sell_quote_net_lamports")
        chain = net.get("chain_costs") if isinstance(net.get("chain_costs"), dict) else {}
        if (row["provider_quorum"] is not True
                or row["fee_schedule_complete"] is not True
                or net.get("venue") != VENUE_PUMP_BONDING_CURVE
                or not isinstance(sell_net, int) or sell_net <= 0
                or chain.get("execution_costs_complete") is not True):
            raise web.HTTPConflict(
                text=f"curve_quote_incomplete:outcome={outcome}")
        tuple_ = _decision_quote_execution_tuple(
            VENUE_PUMP_BONDING_CURVE, dict(row),
            int(row["quote_size_lamports"]))
        if not _decision_tuple_complete(tuple_):
            raise web.HTTPConflict(
                text=f"curve_quote_tuple_incomplete:outcome={outcome}")
        age_ms = _honest_age_ms(row)
        # Batch 22: preparation must not burn the 45 s decision
        # throttle; the anchored claim is its quota guard, and a
        # demand-confirmed spend seconds later is the decision
        # spend already authorized.
        if not substitution:
            _arm_decision_quote_throttle(mint, age_ms)
        await _record_served_quote(
            pool, mint, VENUE_PUMP_BONDING_CURVE, row["quote_id"],
            age_ms, fetch_ms, lock_wait_ms, fetch_started_at)
        return web.json_response({
            "reused_persisted_quote": False,
            "venue": VENUE_PUMP_BONDING_CURVE,
            "quote_id": int(row["quote_id"]),
            "mint": mint,
            "curve_address": row["curve_address"],
            "slot": int(row["slot"]),
            "observed_at": row["observed_at"].isoformat(),
            "observed_at_ms": int(row["observed_at"].timestamp() * 1000),
            "age_ms": age_ms,
            "quote_size_lamports": int(row["quote_size_lamports"]),
            "buy_tokens_received_raw": str(net.get("tokens_received_raw")),
            "sell_output_lamports": sell_net,
            "sell_price_impact_pct": row["sell_impact_pct_gross"],
            **tuple_,
            "network_fees_complete": True,
            "transfer_fee_complete": True,
            "quote_only": True,
            "transaction_built": False,
            "simulated": False,
            "execution_ready": False,
            "indicative_only": True,
        })


async def internal_paper_entry(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"account_id", "decision", "evidence", "request", "fill",
                "position", "engine_version"}
    if not required.issubset(body) or set(body) - (required | {"observed_at"}):
        raise web.HTTPBadRequest(text="invalid internal paper entry fields")
    try:
        account_id = uuid.UUID(body["account_id"])
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_internal_paper_entry")
    async with request.app[POOL_KEY].acquire() as conn:
        account_mode = await conn.fetchval(
            "SELECT account_mode FROM paper_accounts WHERE account_id=$1",
            account_id,
        )
        # Research PAPER is the safe data-collection mode: it must be able to
        # generate simulated outcomes during first-open calibration. The
        # calibration lock remains enforced for validated accounts and must
        # also be a prerequisite for any future LIVE arming path.
        calibration = (
            {"ready": True} if account_mode == "research"
            else await _runtime_calibration_status(conn)
        )
    if not calibration.get("ready", False):
        return web.json_response(
            {"error":"learning_calibration_locked",
             "remaining_seconds":calibration.get("remaining_seconds"),
             "blocking_reasons":calibration.get("blocking_reasons",
                 ["awaiting_first_app_open"])},
            status=409,
        )
    try:
        observed_at = None
        if body.get("observed_at") is not None:
            observed_at = datetime.fromisoformat(
                str(body["observed_at"]).replace("Z", "+00:00")
            )
            if observed_at.tzinfo is None:
                raise ValueError("observed_at_timezone_required")
        result = await record_entry(
            request.app[POOL_KEY],
            account_id=account_id,
            decision=_required_object(body, "decision"),
            evidence=_required_object(body, "evidence"),
            request=_required_object(body, "request"),
            fill=_required_object(body, "fill"),
            position=_required_object(body, "position"),
            engine_version=body["engine_version"],
            observed_at=observed_at,
        )
    except IdempotencyConflict:
        raise web.HTTPConflict(text="paper_idempotency_conflict")
    except PaperAccountUnavailable:
        raise web.HTTPConflict(text="paper_account_unavailable")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_internal_paper_entry")
    return web.json_response(_json_safe(result))


async def internal_paper_exit(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"account_id", "position_id", "request", "fill", "position"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid internal paper exit fields")
    try:
        account_id = uuid.UUID(body["account_id"])
        if not isinstance(body["position_id"], str):
            raise ValueError("invalid_position_id")
        result = await record_exit(
            request.app[POOL_KEY],
            account_id=account_id,
            position_id=body["position_id"],
            request=_required_object(body, "request"),
            fill=_required_object(body, "fill"),
            position=_required_object(body, "position"),
        )
    except IdempotencyConflict:
        raise web.HTTPConflict(text="paper_idempotency_conflict")
    except PaperAccountUnavailable:
        raise web.HTTPConflict(text="paper_position_unavailable")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_internal_paper_exit")
    return web.json_response(_json_safe(result))


async def internal_paper_account_snapshot(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        snapshot = await recover_account_snapshot(request.app[POOL_KEY], account_id)
    except ValueError:
        raise web.HTTPBadRequest(text="invalid_account_id")
    except PaperAccountUnavailable:
        raise web.HTTPNotFound(text="paper_account_not_found")
    except PaperLedgerCorruption:
        raise web.HTTPConflict(text="paper_ledger_reconciliation_failed")
    return web.json_response(_json_safe(snapshot))



async def _directive_exit_intent(conn, directive_id, account_id, position_id,
                                 mint, action, basis_points) -> None:
    if action not in ("exit_review", "reduce_exposure"):
        return
    from decimal import Decimal as _Decimal
    from .exit_intents import create_exit_intent
    fraction = (_Decimal(1) if action == "exit_review"
                else _Decimal(basis_points) / _Decimal(10000))
    await create_exit_intent(
        conn, exit_intent_id=directive_id, account_id=account_id,
        position_id=position_id, mint=mint, reason=action,
        requested_fraction=fraction,
        idempotency_key=f"directive:{directive_id}")


async def internal_paper_position_directive(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"directive_id","account_id","position_id","action","basis_points","reason"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_position_directive_fields")
    try:
        if not all(isinstance(body[key], str) for key in ("directive_id","account_id","position_id","action","reason")):
            raise ValueError("invalid_directive_types")
        directive_id = body["directive_id"]
        account_id = uuid.UUID(body["account_id"])
        position_id = body["position_id"]
        action = body["action"]
        reason = body["reason"]
        basis_points = body["basis_points"]
        if not 16 <= len(directive_id) <= 128 or not 1 <= len(position_id) <= 128 or not 1 <= len(reason) <= 512:
            raise ValueError("invalid_directive_lengths")
        if action not in {"freeze_new_entries","pause_strategy","tighten_risk","reduce_exposure","exit_review"}:
            raise ValueError("invalid_directive_action")
        if action == "reduce_exposure":
            if isinstance(basis_points, bool) or not isinstance(basis_points, int) or not 1 <= basis_points <= 10000:
                raise ValueError("invalid_reduction_basis_points")
        elif basis_points is not None:
            raise ValueError("unexpected_basis_points")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_internal_position_directive")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            account = await conn.fetchval("SELECT account_id FROM paper_accounts WHERE account_id=$1 FOR UPDATE", account_id)
            if account is None:
                raise web.HTTPNotFound(text="paper_account_not_found")
            position = await conn.fetchrow(
                "SELECT account_id,status,mint FROM paper_positions WHERE position_id=$1 FOR UPDATE", position_id
            )
            if position is None or position["account_id"] != account_id or position["status"] != "open":
                raise web.HTTPConflict(text="paper_position_not_open_or_not_owned")
            existing = await conn.fetchrow(
                "SELECT account_id,position_id,action,basis_points,reason FROM paper_position_directives WHERE directive_id=$1",
                directive_id,
            )
            if existing is not None:
                same = (existing["account_id"] == account_id and existing["position_id"] == position_id
                        and existing["action"] == action and existing["basis_points"] == basis_points
                        and existing["reason"] == reason)
                if not same:
                    raise web.HTTPConflict(text="position_directive_idempotency_conflict")
                await _directive_exit_intent(conn, directive_id, account_id,
                                             position_id, position["mint"],
                                             action, basis_points)
                return web.json_response({"persisted": True, "idempotent_replay": True})
            await conn.execute(
                "INSERT INTO paper_position_directives(directive_id,account_id,position_id,action,basis_points,reason) VALUES($1,$2,$3,$4,$5,$6)",
                directive_id, account_id, position_id, action, basis_points, reason,
            )
            freeze_command = directive_freeze_command(action, reason)
            if freeze_command is not None:
                # Stale-input freezes do not pause the account. Risk and pause do
                # not become releasable by a later healthy observation.
                await apply_entry_freeze_on_connection(conn, account_id, freeze_command)
            elif action == "reduce_exposure":
                await conn.execute("UPDATE paper_positions SET requested_reduction_bps=GREATEST(requested_reduction_bps,$2),version=version+1,updated_at=now() WHERE position_id=$1", position_id, basis_points)
            elif action == "exit_review":
                await conn.execute("UPDATE paper_positions SET exit_review_required=TRUE,version=version+1,updated_at=now() WHERE position_id=$1", position_id)
            # Review/reduce directives create their durable exit intent
            # in the same transaction (audit 2.2): a crash between
            # directive and intent can no longer lose the exit.
            await _directive_exit_intent(conn, directive_id, account_id,
                                         position_id, position["mint"],
                                         action, basis_points)
    return web.json_response({"persisted": True, "idempotent_replay": False})


async def internal_paper_controller_state(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        position_id = request.match_info["position_id"]
        if not 1 <= len(position_id) <= 128:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_controller_state_identity")
    async with request.app[POOL_KEY].acquire() as conn:
        row = await conn.fetchrow(
            """SELECT s.adverse_observations,s.observed_at_ms
               FROM paper_position_controller_state s
               JOIN paper_positions p ON p.position_id=s.position_id
               WHERE s.account_id=$1 AND s.position_id=$2 AND p.account_id=$1""",
            account_id, position_id,
        )
    if row is None:
        return web.json_response({"adverse_observations": 0, "observed_at_ms": 0, "restored": False})
    return web.json_response({
        "adverse_observations": row["adverse_observations"],
        "observed_at_ms": row["observed_at_ms"],
        "restored": True,
    })


async def internal_paper_controller_state_update(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"account_id", "position_id", "adverse_observations", "observed_at_ms", "expected_previous_observed_at_ms"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_controller_state_fields")
    try:
        if not isinstance(body["account_id"], str) or not isinstance(body["position_id"], str):
            raise ValueError()
        account_id = uuid.UUID(body["account_id"])
        position_id = body["position_id"]
        count = body["adverse_observations"]
        observed_at_ms = body["observed_at_ms"]
        expected_previous = body["expected_previous_observed_at_ms"]
        if (not 1 <= len(position_id) <= 128
                or isinstance(count, bool) or not isinstance(count, int) or not 0 <= count <= 255
                or isinstance(observed_at_ms, bool) or not isinstance(observed_at_ms, int) or observed_at_ms <= 0
                or isinstance(expected_previous, bool) or not isinstance(expected_previous, int) or expected_previous < 0):
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_controller_state")
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            position = await conn.fetchrow(
                "SELECT account_id,status FROM paper_positions WHERE position_id=$1 FOR UPDATE",
                position_id,
            )
            if position is None or position["account_id"] != account_id or position["status"] != "open":
                raise web.HTTPConflict(text="controller_position_not_open_or_not_owned")
            current = await conn.fetchrow(
                """SELECT adverse_observations,observed_at_ms
                   FROM paper_position_controller_state
                   WHERE account_id=$1 AND position_id=$2 FOR UPDATE""",
                account_id, position_id,
            )
            current_timestamp = 0 if current is None else current["observed_at_ms"]
            if current is not None and observed_at_ms == current_timestamp:
                if count != current["adverse_observations"]:
                    raise web.HTTPConflict(text="controller_state_timestamp_conflict")
                return web.json_response({"persisted": True, "idempotent_replay": True})
            if expected_previous != current_timestamp:
                raise web.HTTPConflict(text="controller_state_compare_and_swap_conflict")
            if observed_at_ms <= current_timestamp:
                raise web.HTTPConflict(text="stale_controller_state_update")
            await conn.execute(
                """INSERT INTO paper_position_controller_state
                   (account_id,position_id,adverse_observations,observed_at_ms)
                   VALUES($1,$2,$3,$4)
                   ON CONFLICT(account_id,position_id) DO UPDATE SET
                     adverse_observations=EXCLUDED.adverse_observations,
                     observed_at_ms=EXCLUDED.observed_at_ms,updated_at=now()""",
                account_id, position_id, count, observed_at_ms,
            )
    return web.json_response({"persisted": True, "idempotent_replay": False})



async def internal_paper_exit_engine_state(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        position_id = request.match_info["position_id"]
        if not 1 <= len(position_id) <= 128:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_exit_engine_state_identity")
    async with request.app[POOL_KEY].acquire() as conn:
        row = await conn.fetchrow(
            """SELECT p.status,
                      (EXTRACT(EPOCH FROM p.opened_at)*1000)::BIGINT AS opened_at_ms,
                      first_buy.effective_price::text AS fill_entry_price,
                      COALESCE(s.entry_price,first_buy.effective_price)::text AS entry_price,
                      COALESCE(s.peak_price,first_buy.effective_price)::text AS peak_price,
                      (COALESCE(s.first_take_profit_taken,FALSE) OR EXISTS (
                        SELECT 1 FROM paper_fills tp
                        WHERE tp.position_id=p.position_id AND tp.side='sell'
                          AND tp.exit_reason='take_profit'
                      )) AS first_take_profit_taken,
                      COALESCE(s.observed_at_ms,0) AS observed_at_ms,
                      COALESCE(s.version,0) AS version
               FROM paper_positions p
               JOIN LATERAL (
                 SELECT SUM(f.filled_size_sol + f.fee_sol) / NULLIF(SUM(f.token_quantity),0) AS effective_price
                 FROM paper_fills f
                 WHERE f.position_id=p.position_id AND f.side='buy'
               ) first_buy ON first_buy.effective_price IS NOT NULL
               LEFT JOIN paper_exit_engine_state s
                 ON s.account_id=p.account_id AND s.position_id=p.position_id
               WHERE p.account_id=$1 AND p.position_id=$2""",
            account_id, position_id,
        )
    if row is None:
        raise web.HTTPNotFound(text="exit_engine_position_or_entry_fill_missing")
    if row["status"] != "open":
        raise web.HTTPConflict(text="exit_engine_position_not_open")
    return web.json_response({
        "restored": row["version"] > 0,
        "opened_at_ms": row["opened_at_ms"],
        "entry_price": row["entry_price"],
        "peak_price": row["peak_price"],
        "first_take_profit_taken": row["first_take_profit_taken"],
        "observed_at_ms": row["observed_at_ms"],
        "version": row["version"],
    })


async def internal_paper_exit_engine_state_update(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {
        "account_id", "position_id", "entry_price", "peak_price",
        "first_take_profit_taken", "observed_at_ms", "expected_version",
    }
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_exit_engine_state_fields")
    try:
        if not isinstance(body["account_id"], str) or not isinstance(body["position_id"], str):
            raise ValueError()
        account_id = uuid.UUID(body["account_id"])
        position_id = body["position_id"]
        entry_price = Decimal(str(body["entry_price"]))
        peak_price = Decimal(str(body["peak_price"]))
        first_tp = body["first_take_profit_taken"]
        observed_at_ms = body["observed_at_ms"]
        expected_version = body["expected_version"]
        if (not 1 <= len(position_id) <= 128
                or not entry_price.is_finite() or not peak_price.is_finite()
                or entry_price <= 0 or peak_price < entry_price
                or not isinstance(first_tp, bool)
                or isinstance(observed_at_ms, bool) or not isinstance(observed_at_ms, int) or observed_at_ms <= 0
                or isinstance(expected_version, bool) or not isinstance(expected_version, int) or expected_version < 0):
            raise ValueError()
    except (ValueError, TypeError, InvalidOperation):
        raise web.HTTPBadRequest(text="invalid_exit_engine_state")
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            position = await conn.fetchrow(
                "SELECT account_id,status FROM paper_positions WHERE position_id=$1 FOR UPDATE",
                position_id,
            )
            if position is None or position["account_id"] != account_id or position["status"] != "open":
                raise web.HTTPConflict(text="exit_engine_position_not_open_or_not_owned")
            current = await conn.fetchrow(
                """SELECT entry_price,peak_price,first_take_profit_taken,observed_at_ms,version
                   FROM paper_exit_engine_state WHERE account_id=$1 AND position_id=$2 FOR UPDATE""",
                account_id, position_id,
            )
            current_version = 0 if current is None else current["version"]
            if current_version != expected_version:
                raise web.HTTPConflict(text="exit_engine_state_compare_and_swap_conflict")
            if current is not None:
                tolerance = max(Decimal("0.000000000001"), abs(current["entry_price"]) * Decimal("0.000000001"))
                if abs(entry_price - current["entry_price"]) > tolerance or peak_price + tolerance < current["peak_price"]:
                    raise web.HTTPConflict(text="exit_engine_price_state_regression")
                peak_price = max(peak_price, current["peak_price"])
                if current["first_take_profit_taken"] and not first_tp:
                    raise web.HTTPConflict(text="exit_engine_first_take_profit_cannot_reset")
                if observed_at_ms <= current["observed_at_ms"]:
                    raise web.HTTPConflict(text="stale_exit_engine_state_update")
            else:
                first_buy_price = await conn.fetchval(
                    """SELECT SUM(filled_size_sol + fee_sol) / NULLIF(SUM(f.token_quantity),0) AS effective_price
                       FROM paper_fills f WHERE position_id=$1 AND side='buy'""",
                    position_id,
                )
                if first_buy_price is None or abs(entry_price - first_buy_price) > max(Decimal("0.000000000001"), abs(first_buy_price) * Decimal("0.000000001")):
                    raise web.HTTPConflict(text="exit_engine_entry_price_mismatch")
            await conn.execute(
                """INSERT INTO paper_exit_engine_state
                   (account_id,position_id,entry_price,peak_price,first_take_profit_taken,observed_at_ms,version)
                   VALUES($1,$2,$3,$4,$5,$6,1)
                   ON CONFLICT(account_id,position_id) DO UPDATE SET
                     peak_price=EXCLUDED.peak_price,
                     first_take_profit_taken=EXCLUDED.first_take_profit_taken,
                     observed_at_ms=EXCLUDED.observed_at_ms,
                     version=paper_exit_engine_state.version+1,updated_at=now()""",
                account_id, position_id, entry_price, peak_price, first_tp, observed_at_ms,
            )
    return web.json_response({"persisted": True, "version": expected_version + 1})



async def internal_paper_exit_intent_create(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"exit_intent_id", "account_id", "position_id", "mint",
                "reason", "requested_fraction", "idempotency_key"}
    # decision_observed_at_ms is optional (batch 4): when supplied,
    # decision->intent latency is persisted with the intent. Older
    # callers without it keep working and store NULL latency.
    if not required <= set(body) <= required | {"decision_observed_at_ms"}:
        raise web.HTTPBadRequest(text="invalid_exit_intent_fields")
    from .exit_intents import create_exit_intent
    try:
        account_id = uuid.UUID(body["account_id"])
        fraction = Decimal(str(body["requested_fraction"]))
        if not fraction.is_finite() or not Decimal(0) < fraction <= Decimal(1):
            raise ValueError()
        for key in ("exit_intent_id", "position_id", "mint", "reason", "idempotency_key"):
            if not isinstance(body[key], str) or not 1 <= len(body[key]) <= 160:
                raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_exit_intent_identity")
    decision_observed_at_ms = body.get("decision_observed_at_ms")
    decision_to_intent_ms = None
    if (isinstance(decision_observed_at_ms, int)
            and not isinstance(decision_observed_at_ms, bool)
            and decision_observed_at_ms > 0):
        elapsed = int(datetime.now(timezone.utc).timestamp() * 1000) \
            - decision_observed_at_ms
        # Telemetry never blocks an exit: a future/stale decision
        # timestamp stores NULL latency instead of rejecting.
        if 0 <= elapsed <= 7 * 24 * 60 * 60 * 1000:
            decision_to_intent_ms = elapsed
        else:
            decision_observed_at_ms = None
    else:
        decision_observed_at_ms = None
    async with request.app[POOL_KEY].acquire() as conn:
        row = await create_exit_intent(
            conn, exit_intent_id=body["exit_intent_id"], account_id=account_id,
            position_id=body["position_id"], mint=body["mint"],
            reason=body["reason"], requested_fraction=fraction,
            idempotency_key=body["idempotency_key"],
            decision_observed_at_ms=decision_observed_at_ms,
            decision_to_intent_ms=decision_to_intent_ms)
    return web.json_response(_json_safe(row))


async def internal_paper_exit_intent_advance(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    if not {"exit_intent_id", "target"} <= set(body) <= {
            "exit_intent_id", "target", "filled_fraction", "error"}:
        raise web.HTTPBadRequest(text="invalid_exit_intent_advance_fields")
    from .exit_intents import ExitIntentError, advance_exit_intent
    filled = None
    if body.get("filled_fraction") is not None:
        try:
            filled = Decimal(str(body["filled_fraction"]))
        except Exception:
            raise web.HTTPBadRequest(text="invalid_exit_intent_filled_fraction")
        if not filled.is_finite() or not Decimal(0) <= filled <= Decimal(1):
            raise web.HTTPBadRequest(text="invalid_exit_intent_filled_fraction")
    async with request.app[POOL_KEY].acquire() as conn:
        try:
            row = await advance_exit_intent(
                conn, exit_intent_id=body["exit_intent_id"],
                target=body["target"], filled_fraction=filled,
                error=body.get("error"))
        except ExitIntentError as exc:
            raise web.HTTPConflict(text=str(exc))
    return web.json_response(_json_safe(row))


async def internal_paper_exit_intents_open(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_exit_intents_account")
    from .exit_intents import open_exit_intents
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await open_exit_intents(conn, account_id)
    return web.json_response({"exit_intents": _json_safe(rows)})

async def internal_paper_freeze(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    if set(body) != {"account_id", "reason"} or not isinstance(body["reason"], str):
        raise web.HTTPBadRequest(text="invalid_internal_paper_freeze")
    try:
        if not isinstance(body["account_id"], str):
            raise ValueError("invalid_account_id")
        account_id = uuid.UUID(body["account_id"])
        await freeze_paper_account(request.app[POOL_KEY], account_id, body["reason"])
    except PaperAccountUnavailable:
        raise web.HTTPNotFound(text="paper_account_not_found")
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_internal_paper_freeze")
    return web.json_response({"frozen": True, "paused": True, "entry_freeze_cause": "integrity"})


async def internal_paper_entry_freeze(request: web.Request) -> web.Response:
    """Latch or release an entry freeze. Release works only for stale inputs."""
    body = await _internal_json_body(request)
    if set(body) != {"account_id", "command"} or not isinstance(body["command"], str):
        raise web.HTTPBadRequest(text="invalid_internal_paper_entry_freeze")
    try:
        if not isinstance(body["account_id"], str):
            raise ValueError("invalid_account_id")
        account_id = uuid.UUID(body["account_id"])
        state = await apply_entry_freeze_command(
            request.app[POOL_KEY], account_id, body["command"],
        )
    except PaperAccountUnavailable:
        raise web.HTTPNotFound(text="paper_account_not_found")
    except ValueError as exc:
        if str(exc) == "stale_entry_freeze_not_releasable":
            raise web.HTTPConflict(text="stale_entry_freeze_not_releasable")
        raise web.HTTPBadRequest(text="invalid_internal_paper_entry_freeze")
    return web.json_response(state)


async def internal_live_kill_switch_engage(request: web.Request) -> web.Response:
    """Engage the global LIVE kill switch. HMAC-authenticated.

    Disarms every armed live control in one transaction, with one
    ``live_arming_events`` row per account (migration 065). The switch
    itself is the single global latch (migration 066); while engaged,
    the gate in ``collector/live_gates.py`` denies every Mainnet
    execution. Operator and reason are validated fail-closed; a missing
    switch row (migration 066 not applied) is a 503, never an assumption.
    """
    body = await _internal_json_body(request)
    if set(body) != {"operator_id", "reason"}:
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_engage")
    try:
        result = await engage_kill_switch(
            request.app[POOL_KEY],
            operator=body["operator_id"], reason=body["reason"],
        )
    except ValueError as exc:
        if str(exc) == "live_kill_switch_missing":
            raise web.HTTPServiceUnavailable(text="live_kill_switch_unavailable")
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_engage")
    except TypeError:
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_engage")
    return web.json_response(result)


async def internal_live_kill_switch_release(request: web.Request) -> web.Response:
    """Release the kill switch. HMAC-authenticated.

    Release clears only the latch: live controls stay disabled until
    their own audited arming path runs. There is no confirmation flag:
    the operator + reason are the audit identity, and the module
    refuses short or missing values fail-closed.
    """
    body = await _internal_json_body(request, INTERNAL_LIVE_SECRET_KEY)
    if set(body) != {"operator_id", "reason"}:
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_release")
    try:
        result = await release_kill_switch(
            request.app[POOL_KEY],
            operator=body["operator_id"], reason=body["reason"],
        )
    except ValueError as exc:
        if str(exc) == "live_kill_switch_missing":
            raise web.HTTPServiceUnavailable(text="live_kill_switch_unavailable")
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_release")
    except TypeError:
        raise web.HTTPBadRequest(text="invalid_live_kill_switch_release")
    return web.json_response(result)


async def internal_live_kill_switch_status(request: web.Request) -> web.Response:
    """Report the kill-switch latch state. LIVE-secret authenticated."""
    raw = await request.read()
    await authenticate_internal_live(request, raw)
    try:
        result = await kill_switch_status(request.app[POOL_KEY])
    except ValueError as exc:
        if str(exc) == "live_kill_switch_missing":
            raise web.HTTPServiceUnavailable(text="live_kill_switch_unavailable")
        raise
    return web.json_response(result)


async def internal_paper_edge_history(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        after_raw = request.query.get("after_outcome_id")
        after_outcome_id = int(after_raw) if after_raw is not None else 0
        limit = int(request.query.get("limit", "500"))
        if after_outcome_id < 0 or not 1 <= limit <= 1000:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_edge_history_pagination")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        # Keyset pagination on the monotonic BIGSERIAL outcome_id: one
        # query, no count(*). A close committed between two pages carries
        # a higher outcome_id than the cursor, so the client picks it up
        # on the next page instead of aborting the whole refresh on a
        # changed total (offset pagination could never guarantee that:
        # page and count(*) were two separate queries with no snapshot).
        # Fetch one row past the page: has_more is true only when such a
        # row exists. Comparing len(rows) == limit instead would report
        # has_more on a final page that happens to hold exactly `limit`
        # rows, sending the client on a wasted empty round trip (and
        # breaking the keyset pagination contract).
        rows = await conn.fetch(
            """SELECT o.outcome_id,o.position_id,o.regime,o.setup,o.net_return_fraction,o.indicator_features,
                      o.outcome_version,o.manifest_digest,o.net_lamports,o.gross_lamports,
                      o.success_cost_lamports,o.failed_cost_lamports,o.rent_loss_lamports,
                      s.profit_score,s.grade AS profit_grade,
                      (EXTRACT(EPOCH FROM o.closed_at)*1000)::BIGINT AS closed_at_ms,
                      (EXTRACT(EPOCH FROM p.opened_at)*1000)::BIGINT AS opened_at_ms
               FROM paper_edge_outcomes o
               JOIN paper_positions p
                 ON p.position_id=o.position_id AND p.account_id=o.account_id
                AND p.status='closed' AND p.closed_at=o.closed_at
               JOIN paper_trade_scores s
                 ON s.position_id=o.position_id AND s.account_id=o.account_id
               JOIN trade_cost_manifests m
                 ON m.trade_id=o.position_id::text
                AND m.manifest_digest=o.manifest_digest
                AND m.net_lamports=o.net_lamports
                AND m.gross_lamports=o.gross_lamports
                AND m.entry_notional_lamports>0
                AND ABS(o.net_return_fraction*m.entry_notional_lamports
                        - m.net_lamports) <= 2
               JOIN LATERAL (
                 SELECT
                   COALESCE(SUM(f.token_quantity) FILTER (WHERE f.side='buy'),0) AS buy_qty,
                   COALESCE(SUM(f.token_quantity) FILTER (WHERE f.side='sell'),0) AS sell_qty,
                   COALESCE(SUM(f.realized_net_pnl_sol),0) AS fills_net_pnl,
                   COALESCE(SUM(f.filled_size_sol+f.fee_sol) FILTER (WHERE f.side='buy'),0) AS entry_notional,
                   COUNT(*) AS fill_count
                 FROM paper_fills f WHERE f.position_id=p.position_id
               ) ledger ON TRUE
               WHERE o.account_id=$1 AND o.outcome_id>$2
                 AND o.outcome_version=2 AND o.manifest_digest IS NOT NULL
                 AND ledger.buy_qty>0 AND ledger.sell_qty>0 AND ledger.fill_count>=2
                 AND ABS(ledger.buy_qty-ledger.sell_qty)
                     <= GREATEST(0.000000000001,ABS(ledger.buy_qty)*0.000000001)
                 AND ledger.entry_notional>0
                 AND ABS(ledger.fills_net_pnl-p.realized_net_pnl_sol)
                     <= GREATEST(0.000000000001,ABS(p.realized_net_pnl_sol)*0.000000001)
                 AND ABS(s.net_pnl_sol-p.realized_net_pnl_sol)
                     <= GREATEST(0.000000000001,ABS(p.realized_net_pnl_sol)*0.000000001)
                 AND ABS(s.net_return_fraction-o.net_return_fraction)<=0.000000001
                 AND ABS(s.net_return_fraction-s.net_pnl_sol/ledger.entry_notional)<=0.000000001
               ORDER BY o.outcome_id
               LIMIT $3""",
            account_id, after_outcome_id, limit + 1,
        )
        upper = rows[-1]["outcome_id"] if rows else None
        excluded_unreconciled = await conn.fetchval(
            """SELECT count(*) FROM paper_edge_outcomes
               WHERE account_id=$1 AND outcome_id>$2
                 AND ($3::bigint IS NULL OR outcome_id<=$3)
                 AND outcome_version=2""", account_id, after_outcome_id, upper)
    excluded_unreconciled = max(0, int(excluded_unreconciled or 0) - len(rows))
    if excluded_unreconciled:
        LOG.warning("edge_history_excluded_unreconciled account=%s count=%s",
                    account_id, excluded_unreconciled)
    has_more = len(rows) > limit
    page = rows[:limit]
    return web.json_response({
        "reconciliation": "passed",
        "excluded_unreconciled": excluded_unreconciled,
        "source": "postgresql_reconciled_paper_edge_outcomes",
        "limit": limit,
        "has_more": has_more,
        "next_cursor": page[-1]["outcome_id"] if page else None,
        "outcomes": [{
            "outcome_id": row["outcome_id"],
            "position_id": row["position_id"],
            "regime": row["regime"],
            "setup": row["setup"],
            "net_return_fraction": str(row["net_return_fraction"]),
            "outcome_version": row["outcome_version"],
            "manifest_digest": row["manifest_digest"],
            "net_lamports": row["net_lamports"],
            "gross_lamports": row["gross_lamports"],
            "success_cost_lamports": row["success_cost_lamports"],
            "failed_cost_lamports": row["failed_cost_lamports"],
            "rent_loss_lamports": row["rent_loss_lamports"],
            "profit_score": row["profit_score"],
            "profit_grade": row["profit_grade"],
            "closed_at_ms": row["closed_at_ms"],
            "opened_at_ms": row["opened_at_ms"],
            "indicator_features": (json.loads(row["indicator_features"])
                if isinstance(row["indicator_features"], str) else row["indicator_features"]),
        } for row in page],
    })


async def internal_paper_quant_research_evidence(request: web.Request) -> web.Response:
    """Bounded, read-only chronological OOS evidence for the Rust PAPER allocator."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_quant_research_account")
    from collector.closed_trade_walk_forward import (
        FETCH_CLOSED_LEDGER_SQL, build_report,
    )
    # Keep the runtime response bounded. If the account exceeds this
    # cap, return no partial series: a truncated OOS cohort is not a
    # valid capital-allocation input.
    max_rows = 5_000
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        rows = await conn.fetch(
            FETCH_CLOSED_LEDGER_SQL, account_id, None, None, max_rows + 1
        )
    if len(rows) > max_rows:
        return web.json_response({
            "source": "postgresql_reconciled_paper_fill_ledger",
            "method": "expanding_walk_forward_realized_closed_paper_ledger",
            "status": "row_cap_exceeded",
            "eligible_closed_trades": None,
            "oos_selected_closed_trades": None,
            "graduation_passed": False,
            "graduation_failures": ["quant_research_row_cap_exceeded"],
            "selected_oos_series": [],
        })
    report = build_report([dict(row) for row in rows])
    series = report.get("selected_oos_series", [])
    return web.json_response({
        "source": "postgresql_reconciled_paper_fill_ledger",
        "method": report.get("method"),
        "status": report.get("status", "insufficient_data"),
        "eligible_closed_trades": report.get("eligible_closed_trades", 0),
        "oos_selected_closed_trades": report.get("oos_selected_closed_trades", 0),
        "graduation_passed": bool(report.get("graduation", {}).get("passed", False)),
        "graduation_failures": report.get("graduation", {}).get("failures", []),
        "selected_oos_series": series,
    })


async def internal_paper_exit_reliability(request: web.Request) -> web.Response:
    """Read-only empirical PAPER exit-intent reliability by entry setup bucket.

    Only terminal, position-level outcomes are resolved: a closed position with
    a reconciled exit intent is a success; an open position with a terminal
    failed intent and no reconciled intent is a failure. Open/pending and
    inconsistent positions remain censored, never counted as successes.
    This is PAPER model-intent reliability, not on-chain fill probability.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_exit_reliability_account")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        rows = await conn.fetch(
            """WITH per_position AS (
                 SELECT p.position_id,p.status,
                        CASE WHEN d.evidence->'adaptive_edge'->>'regime' ~ '^[0-9]{1,3}
    """Return the latest durable learner snapshot for the account (D6).

    The runtime loads this on startup instead of replaying the whole
    closed-trade history, then catches up from ``last_edge_outcome_id``
    with the keyset edge-history refresh. A missing row is a 404, never
    an empty snapshot: the caller falls back to the full replay.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_account")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        row = await conn.fetchrow(
            """SELECT snapshot,last_edge_outcome_id,recorded_count,updated_at
               FROM paper_learner_snapshots WHERE account_id=$1""",
            account_id,
        )
    if row is None:
        raise web.HTTPNotFound(text="learner_snapshot_not_found")
    snapshot = row["snapshot"]
    if not isinstance(snapshot, str):
        snapshot = json.dumps(snapshot)
    return web.json_response({
        "version": 1,
        "snapshot_json": snapshot,
        "last_edge_outcome_id": row["last_edge_outcome_id"],
        "recorded_count": row["recorded_count"],
        "updated_at": _json_time(row["updated_at"]),
    })


async def internal_paper_learner_snapshot_update(request: web.Request) -> web.Response:
    """Persist the versioned learner snapshot for the account (D6).

    The document is re-validated fail-closed before storage; a later
    snapshot overwrites the row. The write is idempotent for an
    identical document. This only ever stores learner state the runtime
    built from reconciled closed trades; it invents no edge, fill or
    outcome and never touches LIVE state.
    """
    body = await _internal_json_body(request)
    if set(body) != {"account_id", "snapshot_json"}:
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_fields")
    try:
        if not isinstance(body["account_id"], str) or not isinstance(body["snapshot_json"], str):
            raise ValueError()
        account_id = uuid.UUID(body["account_id"])
        snapshot_json = body["snapshot_json"]
        if not 1 <= len(snapshot_json) <= MAX_LEARNER_SNAPSHOT_BYTES:
            raise ValueError()
        document = json.loads(snapshot_json)
        validated = validate_learner_snapshot(document)
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        await conn.execute(
            """INSERT INTO paper_learner_snapshots
               (account_id,version,snapshot,last_edge_outcome_id,recorded_count,updated_at)
               VALUES($1,1,$2::jsonb,$3,$4,now())
               ON CONFLICT(account_id) DO UPDATE SET
                 version=EXCLUDED.version, snapshot=EXCLUDED.snapshot,
                 last_edge_outcome_id=EXCLUDED.last_edge_outcome_id,
                 recorded_count=EXCLUDED.recorded_count, updated_at=now()""",
            account_id, snapshot_json,
            validated["last_edge_outcome_id"], validated["recorded_count"],
        )
    return web.json_response({
        "persisted": True,
        "recorded_count": validated["recorded_count"],
        "last_edge_outcome_id": validated["last_edge_outcome_id"],
    })


async def _runtime_calibration_status(conn, *, start_if_missing: bool = False, pool=None) -> dict:
    if start_if_missing:
        await conn.execute(
            """INSERT INTO runtime_learning_calibration(id,started_at)
               VALUES(1,now()) ON CONFLICT(id) DO NOTHING"""
        )
    config = await conn.fetchrow(
        """SELECT started_at,min_duration_seconds,required_decoded_events,
                  required_graph_edges,required_curve_quotes,required_market_snapshots,
                  completed_at
           FROM runtime_learning_calibration WHERE id=1"""
    )
    if config is None:
        return {
            "started": False, "ready": False, "remaining_seconds": 86400,
            "reason": "awaiting_first_app_open",
            "counts": {"decoded_events": 0, "graph_edges": 0,
                       "curve_quotes": 0, "market_snapshots": 0},
            "requirements": {"duration_seconds": 86400, "decoded_events": 5000,
                             "graph_edges": 500, "curve_quotes": 500,
                             "market_snapshots": 100},
        }
    provider_ids = configured_provider_ids()
    if len(provider_ids) != 2:
        # Do not scan decoded history with an empty provider filter. The API
        # process must be given the same stable provider IDs as the collector.
        return unavailable_calibration(
            "configured_provider_pair_missing",
            started=True, started_at=_json_time(config["started_at"]),
        )
    # Once calibration has completed, the duration and evidence counts are
    # proven historical facts recorded by completed_at; re-proving them on
    # every poll only burns the 3 s probe budget against live evidence
    # traffic and made ready oscillate false under load (2026-12-17) even
    # though nothing about the proof had changed. The live gate that must
    # be re-evaluated every poll is dual-feed health, checked below.
    # Counts are reported at their requirements: that is exactly what
    # completion proved, never an estimate of current table contents.
    if config["completed_at"] is not None:
        counts = {
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        }
    else:
        counts_started = time.monotonic()
        try:
            counts = await fetch_calibration_counts(
                conn, config["started_at"], provider_ids,
                decoded_cap=int(config["required_decoded_events"]) + 1,
                graph_cap=int(config["required_graph_edges"]) + 1,
                curve_cap=int(config["required_curve_quotes"]) + 1,
                market_cap=int(config["required_market_snapshots"]) + 1,
                pool=pool,
            )
        except (asyncio.TimeoutError, asyncpg.QueryCanceledError) as exc:
            LOG.warning(
                "calibration_counts_unavailable error=%s elapsed_ms=%d",
                type(exc).__name__,
                int((time.monotonic() - counts_started) * 1000),
            )
            counts = None
        if counts is None:
            LOG.warning(
                "calibration_counts_unprovable elapsed_ms=%d",
                int((time.monotonic() - counts_started) * 1000),
            )
            return unavailable_calibration(
                "calibration_counts_unavailable",
                started=True, started_at=_json_time(config["started_at"]),
            )
    provider_feeds = await conn.fetch(
        """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
           FROM collector_feeds
           WHERE enabled=TRUE AND provider_id=ANY($1::text[])
           ORDER BY provider_id""",
        list(provider_ids),
    ) if provider_ids else []
    calibration_now = datetime.now(timezone.utc)
    # Healthy count reflects pair slot dispersion (2026-12-19):
    # the old per-row sum reported 2 healthy feeds for two fresh
    # heartbeats >32 slots apart, a pair provider_pair_healthy
    # rightly rejects. healthy_provider_ids is the single
    # definition (fresh + connected + dispersion-bounded).
    healthy_feeds = len(healthy_provider_ids(
        provider_feeds, provider_ids, now=calibration_now,
        max_age_seconds=30))
    slot_dispersion = pair_slot_dispersion(provider_feeds, provider_ids)
    heartbeat_ages = {
        row["provider_id"]: (
            round((calibration_now
                   - row["last_heartbeat_at"]).total_seconds(), 1)
            if row["last_heartbeat_at"] is not None else None)
        for row in provider_feeds
    }
    dual_feeds_healthy = provider_pair_healthy(
        provider_feeds, provider_ids, now=calibration_now, max_age_seconds=30
    )
    elapsed = max(0, int((calibration_now-config["started_at"]).total_seconds()))
    remaining = max(0, int(config["min_duration_seconds"])-elapsed)
    checks = {
        "duration": remaining == 0,
        "decoded_events": int(counts["decoded_events"]) >= int(config["required_decoded_events"]),
        "graph_edges": int(counts["graph_edges"]) >= int(config["required_graph_edges"]),
        "curve_quotes": int(counts["curve_quotes"]) >= int(config["required_curve_quotes"]),
        "market_snapshots": int(counts["market_snapshots"]) >= int(config["required_market_snapshots"]),
        "dual_feeds_healthy": dual_feeds_healthy,
    }
    ready = all(checks.values())
    reasons = [name for name, passed in checks.items() if not passed]
    if not ready:
        LOG.warning(
            "learning_calibration_not_ready reasons=%s healthy_feeds=%d "
            "slot_dispersion=%s heartbeat_ages=%s counts=%s",
            ",".join(reasons), healthy_feeds, slot_dispersion,
            heartbeat_ages, counts,
        )
    if config["completed_at"] is not None:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
        return {
            "started": True, "ready": ready, "calibration_complete": True,
            "started_at": _json_time(config["started_at"]),
            "elapsed_seconds": elapsed, "remaining_seconds": remaining,
            "completed_at": _json_time(config["completed_at"]),
            "counts": {key: int(counts[key] or 0) for key in
                       ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
            "requirements": {
                "duration_seconds": int(config["min_duration_seconds"]),
                "decoded_events": int(config["required_decoded_events"]),
                "graph_edges": int(config["required_graph_edges"]),
                "curve_quotes": int(config["required_curve_quotes"]),
                "market_snapshots": int(config["required_market_snapshots"]),
            },
            "checks": checks, "blocking_reasons": reasons,
            "healthy_solana_providers": healthy_feeds,
        }
    if ready and config["completed_at"] is None:
        await conn.execute(
            """UPDATE runtime_learning_calibration SET completed_at=now(),
                      last_evaluated_at=now() WHERE id=1 AND completed_at IS NULL"""
        )
    else:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
    return {
        "started": True, "ready": ready, "calibration_complete": ready,
        "started_at": _json_time(config["started_at"]),
        "elapsed_seconds": elapsed, "remaining_seconds": remaining,
        "completed_at": _json_time(config["completed_at"]) if config["completed_at"] else (_json_time(datetime.now(timezone.utc)) if ready else None),
        "counts": {key: int(counts[key] or 0) for key in
                   ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
        "requirements": {
            "duration_seconds": int(config["min_duration_seconds"]),
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        },
        "checks": checks, "blocking_reasons": reasons,
        "healthy_solana_providers": healthy_feeds,
    }


async def paper_runtime_control(request: web.Request) -> web.Response:
    """Authenticated, audited PAPER account pause/resume; never controls LIVE or process lifecycle."""
    await authenticate(request, "strategy:control")
    try:
        body = await request.json()
        if not isinstance(body, dict) or set(body) != {"account_id", "action", "reason"}:
            raise ValueError("invalid_control_fields")
        account_id = uuid.UUID(body["account_id"])
        action = body["action"]
        reason = body["reason"]
        if action not in {"pause", "resume"}:
            raise ValueError("invalid_control_action")
        if (not isinstance(reason, str) or not 8 <= len(reason) <= 160
                or any(ch in reason for ch in "\r\n")):
            raise ValueError("control_reason_required")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_paper_control_request") from None

    pool = request.app[POOL_KEY]
    if action == "pause":
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """SELECT account_mode,paused,entries_frozen,entry_freeze_cause
                       FROM paper_accounts WHERE account_id=$1 FOR UPDATE""",
                    account_id,
                )
                if row is None:
                    raise web.HTTPNotFound(text="paper_account_not_found")
                if row["account_mode"] not in {"research", "validated"}:
                    raise web.HTTPConflict(text="paper_account_mode_required")
                if row["paused"]:
                    status = "already_paused"
                else:
                    await conn.execute(
                        """UPDATE paper_accounts
                           SET paused=TRUE,entries_frozen=TRUE,
                               entry_freeze_cause=CASE
                                 WHEN entry_freeze_cause='risk_limit' THEN 'risk_limit'
                                 ELSE 'integrity' END
                           WHERE account_id=$1""",
                        account_id,
                    )
                    await conn.execute(
                        """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                           VALUES($1,'operator_pause',$2)""",
                        account_id, reason,
                    )
                    status = "paused"
    else:
        # Resume is deliberately delegated to the existing audited recovery
        # path: configured dual-provider quorum must be healthy, LIVE must be
        # disabled, integrity freezes need an explicit reason, and risk-limit
        # freezes require the separate reconciled risk-review workflow.
        from .paper_account_unpause import unpause_account
        try:
            result = await unpause_account(pool, account_id, reason)
        except ValueError as exc:
            code = str(exc)
            raise web.HTTPConflict(text=code[:160]) from None
        status = result["status"]

    async with pool.acquire() as conn:
        account = await conn.fetchrow(
            "SELECT account_mode,paused,entries_frozen,entry_freeze_cause FROM paper_accounts WHERE account_id=$1",
            account_id,
        )
        snapshot = await _paper_account_summary(conn, account_id)
    return web.json_response({
        "status": status,
        "account_id": str(account_id),
        "account_mode": account["account_mode"],
        "paused": bool(account["paused"]),
        "entries_frozen": bool(account["entries_frozen"]),
        "entry_freeze_cause": account["entry_freeze_cause"],
        "paper_account": snapshot,
        "execution_mode": "paper_only",
        "live_enabled": False,
    })


async def runtime_first_open(request: web.Request) -> web.Response:
    await authenticate(request, "strategy:read")
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, start_if_missing=True)
    return web.json_response(status)


async def internal_runtime_calibration_status(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, pool=request.app[POOL_KEY])
        status["calibration_mode"] = await _calibration_mode_status(conn)
    return web.json_response(status)


async def _calibration_mode_status(conn) -> dict:
    """Effective calibration-mode state for the runtime calibration payload.

    Fail-closed: a missing table or row reports the mode as disabled; the
    daemon only ever enters through an enabled row. The numbers are the
    ledger's own counters, read here for the daemon's pre-check; the
    authoritative enforcement lives in ``paper_ledger.record_entry``.
    """
    try:
        row = await conn.fetchrow(
            """SELECT enabled,enabled_at,enabled_by,enable_reason,expires_at,
                      max_trades,trades_opened,max_notional_sol,notional_opened_sol,
                      max_loss_sol,realized_loss_sol,disabled_at,disabled_reason
               FROM paper_calibration_mode WHERE id=1"""
        )
    except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError):
        return {"enabled": False, "reason": "calibration_mode_schema_missing"}
    if row is None:
        return {"enabled": False, "reason": "calibration_mode_row_missing"}
    now = datetime.now(timezone.utc)
    return {
        "enabled": calibration_mode_is_active(row, now=now),
        "enabled_at": _json_time(row["enabled_at"]),
        "expires_at": _json_time(row["expires_at"]),
        "enabled_by": row["enabled_by"],
        "enable_reason": row["enable_reason"],
        "max_trades": int(row["max_trades"]),
        "trades_opened": int(row["trades_opened"]),
        "max_notional_sol": float(row["max_notional_sol"]),
        "notional_opened_sol": float(row["notional_opened_sol"]),
        "max_loss_sol": float(row["max_loss_sol"]),
        "realized_loss_sol": float(row["realized_loss_sol"]),
        "disabled_at": _json_time(row["disabled_at"]),
        "disabled_reason": row["disabled_reason"],
    }

# Account risk is identical for every candidate of an account in a daemon
# cycle, yet recovery re-reads every position, fill and order key per mint
# (186 ms in the 2026-12-16 slow-section log, second only to candles).
# Coalesce concurrent reads per account and cache briefly like the cohort:
# 30 s of staleness cannot authorize anything the uncached read would not,
# because record_entry re-checks paused/frozen/max-open-positions and the
# calibration budgets atomically at the ledger. Failures are never cached.
_ACCOUNT_RISK_CACHE_TTL_SECONDS = 30.0
_account_risk_cache: dict = {}
_account_risk_inflight: dict = {}


async def _account_risk_snapshot(pool, account_id):
    """Recovered PAPER account risk for the envelope; (data, missing_reason)."""
    now = time.monotonic()
    cached = _account_risk_cache.get(account_id)
    if cached is not None and now - cached[0] < _ACCOUNT_RISK_CACHE_TTL_SECONDS:
        return cached[1]
    inflight = _account_risk_inflight.get(account_id)
    if inflight is not None:
        return await inflight
    task = asyncio.ensure_future(_account_risk_snapshot_uncached(pool, account_id))
    _account_risk_inflight[account_id] = task
    try:
        result = await task
    finally:
        _account_risk_inflight.pop(account_id, None)
    if result[0] is not None:
        _account_risk_cache[account_id] = (time.monotonic(), result)
    return result


async def _account_risk_snapshot_uncached(pool, account_id):
    try:
        recovered_account = await recover_account_snapshot(pool, account_id)
        recovered_risk = recovered_account["risk"]
        recovered_policy = recovered_account["account"]
        equity = Decimal(recovered_risk["equity_realized_only_sol"])
        daily_pnl = Decimal(recovered_risk["daily_realized_pnl_24h_sol"])
        if not equity.is_finite() or equity <= 0:
            raise ValueError("paper_account_equity_not_positive")
        max_position = equity * Decimal(recovered_policy["max_single_position_fraction"])
        max_exposure = equity * Decimal(recovered_policy["max_aggregate_exposure_fraction"])
        daily_loss_fraction = max(Decimal(0), -daily_pnl / equity)
        account_risk_data = {
            "account_id": recovered_account["account"]["account_id"],
            "account_mode": recovered_account["account"]["account_mode"],
            "paused": recovered_account["account"]["paused"],
            "entries_frozen": recovered_account["account"]["entries_frozen"],
            "reconciliation": recovered_account["reconciliation"],
            "source": recovered_account["source"],
            **recovered_risk,
            "equity_sol": str(equity),
            "risk_fraction": recovered_risk["risk_fraction"],
            "stop_distance_fraction": recovered_risk["stop_distance_fraction"],
            "max_position_sol": str(max_position),
            "current_exposure_sol": recovered_risk["open_cost_basis_exposure_sol"],
            "max_exposure_sol": str(max_exposure),
            "daily_loss_fraction": str(daily_loss_fraction),
            "mark_to_market_available": False,
            "snapshot_scope": "fictitious_paper_account_only",
        }
        return account_risk_data, "mark_to_market_and_executable_exit_quote_unavailable"
    except (PaperLedgerCorruption, PaperAccountUnavailable, ValueError, InvalidOperation):
        return None, "paper_ledger_recovery_or_risk_policy_invalid"

# Singleflight for strategy-input envelopes (2026-12-19): two
# runtimes ask for the same hot mints in the same cycle and each
# assembly costs ~25 DB reads. Concurrent asks share one assembly;
# no TTL cache, so freshness semantics are exactly as before.
# Auth is verified per request before joining a flight.
_strategy_input_inflight: dict = {}


def _jupiter_quote_admissible(route_quote, now) -> tuple[bool, int | None]:
    """(admissible, age_ms) for a Jupiter route quote as execution venue.

    Single definition for the envelope venue selection and the
    sell-depth ladder prewarm intention: a fresh (<=120 s),
    fee-complete, positive-amount quote whose measured round-trip
    cost and impacts are inside the entry bars. A quote that fails
    here must not mask a complete curve/PumpSwap tuple, and must not
    spend ladder turns prewarming a venue that will not be selected.
    Thresholds are the existing entry bars, unchanged.
    """
    if route_quote is None:
        return False, None
    age_ms = max(0, int((now - route_quote["observed_at"]).total_seconds() * 1000))
    fresh = (
        age_ms <= 120_000
        and bool(route_quote["network_fees_complete"])
        and bool(route_quote["transfer_fee_complete"])
        and str(route_quote["buy_out_amount_raw"] or "0").isdigit()
        and int(route_quote["buy_out_amount_raw"] or 0) > 0
        and str(route_quote["sell_out_amount_raw"] or "0").isdigit()
        and int(route_quote["sell_out_amount_raw"] or 0) > 0
    )
    if not fresh:
        return False, age_ms
    cost = jupiter_round_trip_cost_fraction(route_quote)

    def _impact_ok(value, cap):
        try:
            value = float(value)
        except (TypeError, ValueError):
            return False
        return value == value and 0.0 <= value <= cap

    admissible = (
        cost is not None and cost <= 0.20
        and _impact_ok(route_quote["buy_price_impact_pct"], 3.0)
        and _impact_ok(route_quote["sell_price_impact_pct"], 5.0)
    )
    return admissible, age_ms


async def internal_strategy_input_evidence(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    account_id = request.query.get("account_id", "")
    key = (mint, account_id)
    inflight = _strategy_input_inflight.get(key)
    if inflight is not None:
        body = await asyncio.shield(inflight)
        return web.Response(body=body, content_type="application/json")
    future = asyncio.get_running_loop().create_future()
    _strategy_input_inflight[key] = future
    try:
        response = await _internal_strategy_input_evidence_uncached(
            request, authenticated=True)
        body = response.body
        if not future.done():
            future.set_result(body)
        return response
    except BaseException as exc:
        if not future.done():
            future.set_exception(exc)
            # Avoid unretrieved-exception noise when no waiter joined.
            future.exception()
        raise
    finally:
        _strategy_input_inflight.pop(key, None)


def launch_flow_sql() -> str:
    """Strategy-envelope demand query (batch 37, 2026-12-26).

    Built on the canonical demand_flow_ctes_sql chain shared
    verbatim with candidate_discovery.demand_flow_lateral_sql
    (router / hot-activity view), so the envelope the Rust gate
    judges and the shadow/router view cannot drift apart. This
    final SELECT only adds envelope telemetry (reconciled, raw
    and excluded counts, creator_sold_60s, demand_as_of_ms) on
    top of the same events CTE. Params: $1 mint, $2 creator,
    $3 provider id array.
    """
    return f"""{demand_flow_ctes_sql(
        "$1", "$2::text", "($3::text[])[1]", "($3::text[])[2]")}
               SELECT
                 COUNT(DISTINCT (e.signature,e.event_index,e.program_id))
                   AS reconciled_events_5m,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.observed_at >= now()-interval '30 seconds'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS organic_buyers_30s,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS unique_buyers_5m,
                 (SELECT known FROM related_known) AS demand_related_known,
                 -- Demand attribution funnel (batch 9): every dual
                 -- buyer is accounted raw -> excluded -> counted, so
                 -- a non-pass reads as market vs unmeasurable.
                 -- Telemetry only; gate counts above are unchanged.
                 (EXTRACT(EPOCH FROM now())*1000)::bigint
                   AS demand_as_of_ms,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought'
                     AND e.observed_at >= now()-interval '30 seconds')
                   AS raw_dual_buyers_30s,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought') AS raw_dual_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet=$2)
                   AS excluded_creator_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM related_actors))
                   AS excluded_related_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet NOT IN
                       (SELECT actor_wallet FROM related_actors)
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM wash))
                   AS excluded_wash_buyers_5m,
                 BOOL_OR(
                   e.relation='sold' AND e.actor_wallet=$2
                   AND e.observed_at >= now()-interval '60 seconds'
                 ) AS creator_sold_60s,
                 MAX(e.observed_at) AS latest_observed_at
               FROM events e"""


async def _internal_strategy_input_evidence_uncached(
        request: web.Request, *, authenticated: bool = False) -> web.Response:
    """Versioned, HMAC-authenticated evidence envelope. Partial observations stay partial."""
    evidence_started = time.monotonic()
    request_received_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    request_received_monotonic_ns = time.monotonic_ns()
    trace_id = uuid.uuid4().hex
    timings: dict[str, int] = {}
    raw = await request.read()
    if not authenticated:
        # The singleflight wrapper already verified HMAC+nonce;
        # verifying again would trip nonce replay protection.
        await authenticate_internal_paper(request, raw)
    timings["auth"] = round((time.monotonic() - evidence_started) * 1000)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")

    provider_ids = configured_provider_ids()
    # Holder rows come from the external dual providers (Alchemy C +
    # Helius D); ids only here, RPC URLs/keys stay on the collector.
    holder_provider_ids = configured_holder_provider_ids()
    # Validate the account before the heavy reads: a bad account_id must
    # fail fast instead of after ~25 evidence queries.
    raw_account_id = request.query.get("account_id", "")
    try:
        requested_account_id = uuid.UUID(raw_account_id)
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="valid account_id query parameter required")
    pool = request.app[POOL_KEY]
    slots = request.app[EVIDENCE_DB_SLOTS_KEY]
    async with pool.acquire() as conn:
        paper_account = await conn.fetchrow(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1",
            requested_account_id,
        )
    if paper_account is None:
        raise web.HTTPNotFound(text="paper account not found")

    async def _sec_launch(conn):
        return await conn.fetchrow(
            """SELECT creator,created_at,created_slot,decoder_version,completeness
               FROM token_launches WHERE mint=$1""", mint,
        )
        # Exact two-branch form of "prefer a fresh SOL-quoted snapshot, else
        # the latest": the boolean-expression ORDER BY forced sorting every
        # snapshot of the mint (6.1 GB table) per candidate. Each branch is
        # a bounded newest-first index probe; branch priority preserves the
        # original ordering semantics.
    async def _sec_market(conn):
        return await conn.fetchrow(
            """WITH fresh AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,0 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND quote_token_address='So11111111111111111111111111111111111111112'
                   AND price_native IS NOT NULL AND liquidity_quote IS NOT NULL
                   AND observed_at >= now()-interval '75 seconds'
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               ), latest AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,1 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               )
               SELECT pair_address,target_is_base,quote_token_address,price_native,
                      liquidity_quote,price_usd,liquidity_usd,
                      volume_m5_usd,volume_h1_usd,
                      buys_m5,sells_m5,observed_at,source
               FROM (SELECT * FROM fresh UNION ALL SELECT * FROM latest) ranked
               -- Batch 20: a SOL-quoted snapshot up to 75 s old masked
               -- a 1 s snapshot of another pair; no gate calls 75 s
               -- fresh (2 s strategy lag, 120 s component). The SOL
               -- branch only wins when it is within 2 s of the latest
               -- snapshot overall; otherwise the newest wins.
               ORDER BY (CASE WHEN branch=0 AND NOT EXISTS (
                           SELECT 1 FROM latest
                           WHERE latest.observed_at
                                 > ranked.observed_at
                                   + interval '2 seconds')
                         THEN 0 ELSE 1 END),
                        branch DESC LIMIT 1""", mint,
        )
    async def _sec_checkpoint(conn):
        return await conn.fetchrow(
            """SELECT checkpoint_name,captured_at,drift_ms,slot,liquidity_quote::text,
                      market_cap_quote::text,unique_buyers,unique_sellers,
                      creator_sold_supply_pct::text,related_wallet_sold_supply_pct::text,
                      top1_holder_pct::text,top5_holder_pct::text,top10_holder_pct::text,
                      sell_quote_available,sell_quote_age_ms,sell_price_impact_pct::text,
                      sell_depth_to_position_ratio::text,feed_coverage,completeness
               FROM launch_checkpoints WHERE mint=$1
               ORDER BY captured_at DESC LIMIT 1""", mint,
        )
    async def _sec_graph(conn):
        return await conn.fetchrow(
            """WITH graph AS (
                 SELECT COUNT(*) AS edge_count,
                        COUNT(DISTINCT CASE WHEN from_entity_id=$1 THEN to_entity_id
                                            ELSE from_entity_id END) AS connected_wallets,
                        COALESCE(SUM(event_count),0) AS event_count,
                        COUNT(DISTINCT relation) AS relation_types,
                        MAX(last_seen_at) AS latest_event_at
                 FROM wallet_graph_edges
                 WHERE from_entity_id=$1 OR to_entity_id=$1
               ), evidence AS (
                 SELECT COUNT(*) AS evidence_count,
                        COUNT(*) FILTER (WHERE provider_count=2) AS provider_confirmed_evidence_count,
                        -- Coverage over the last 30 minutes, not all history:
                        -- one historical single-provider evidence (or purged
                        -- sources) made 100% unreachable forever for a mint.
                        CASE WHEN COUNT(*) FILTER (WHERE recent)=0 THEN 0
                             ELSE COUNT(*) FILTER (WHERE recent AND provider_count=2)*100.0
                                  / COUNT(*) FILTER (WHERE recent) END
                          AS provider_agreement_coverage_pct
                 FROM (
                   SELECT e.signature,e.event_index,e.program_id,
                          BOOL_OR(e.observed_at >= now()-interval '30 minutes') AS recent,
                          CASE WHEN EXISTS (
                            SELECT 1
                            FROM collector_decoded_events de
                            JOIN collector_decoded_event_sources s
                              ON s.signature=de.signature AND s.event_index=de.event_index
                             AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                             AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                             AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                            WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                            GROUP BY de.program_id
                            HAVING COUNT(DISTINCT s.provider_id)=2
                          ) THEN 2 ELSE 0 END AS provider_count
                   FROM wallet_graph_evidence e
                   JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                   WHERE ge.from_entity_id=$1 OR ge.to_entity_id=$1
                   GROUP BY e.signature,e.event_index,e.program_id
                 ) verified
               )
               SELECT graph.*,evidence.evidence_count,evidence.provider_confirmed_evidence_count,
                      evidence.provider_agreement_coverage_pct
               FROM graph CROSS JOIN evidence""", mint, list(provider_ids),
        )
    async def _sec_candles(conn):
        # Bounded probes only (2026-12-16: candles was 4,440 ms of a 4,509 ms
        # envelope, most mints >15 s under contention). The sticky-pair
        # selection is the shared SQL from collector/gecko_ohlcv.py
        # (materialised 30-minute slice on idx_market_snapshots_recent_pair,
        # migration 099; a pair with persisted candles wins over a
        # liquidity flip so the envelope reads the pair the OHLCV
        # claim actually polls), and the candle probe is pair-led so
        # idx_ohlcv_candles_pair_covering (100) serves the newest 120
        # closed candles index-only.
        return await conn.fetch(
            f"""SELECT c.candle_opened_at,c.open_usd::text,c.high_usd::text,
                      c.low_usd::text,c.close_usd::text,c.volume_usd::text,
                      c.fetched_at,c.provider,c.pair_address
               FROM collector_ohlcv_candles c
               WHERE c.pair_address=({sticky_best_pair_sql("$1")})
                 AND c.token_mint=$1 AND c.timeframe_seconds=60
                 AND c.candle_opened_at <= now()-interval '60 seconds'
               ORDER BY c.candle_opened_at DESC LIMIT 120""", mint,
        )
    async def _sec_authority(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.mint_authority,latest.freeze_authority,latest.supply_raw,
                      latest.decimals,latest.initialized,
                      latest.token_2022_extensions_present,latest.account_data_len,
                      latest.permanent_delegate,latest.transfer_hook_present,
                      latest.default_frozen,latest.non_transferable,
                      latest.transfer_fee_bps,latest.extensions_parse_status
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,mint_authority,
                        freeze_authority,supply_raw::text AS supply_raw,decimals,initialized,
                        token_2022_extensions_present,account_data_len,
                        permanent_delegate,transfer_hook_present,default_frozen,
                        non_transferable,transfer_fee_bps,extensions_parse_status
                 FROM collector_mint_authority_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(provider_ids),
        )
    async def _sec_holder(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.supply_raw,latest.account_count,latest.top10_account_balance_pct,
                      latest.mapped_owner_count,latest.mapped_account_count,
                      latest.owner_mapping_coverage_pct,latest.accounts,
                      latest.census_accounted_raw,latest.census_account_count,
                      latest.census_slot,latest.census_observed_at,
                      latest.census_status,latest.census_reason,latest.census_provider_id,
                      latest.census_supply_raw,latest.census_related_raw,
                      latest.census_related_digest
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,supply_raw::text AS supply_raw,
                        account_count,top10_account_balance_pct::text AS top10_account_balance_pct,
                        mapped_owner_count,mapped_account_count,
                        owner_mapping_coverage_pct::text AS owner_mapping_coverage_pct,accounts,
                        census_accounted_raw::text AS census_accounted_raw,
                        census_account_count,census_slot,census_observed_at,
                        census_status,census_reason,census_provider_id,
                        census_supply_raw::text AS census_supply_raw,
                        census_related_raw::text AS census_related_raw,
                        census_related_digest
                 FROM collector_holder_sample_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(holder_provider_ids),
        )
    async def _sec_route_quote(conn):
        # Batch 22: LIMIT 8 like curve/PumpSwap. LIMIT 1 took the
        # newest row even when incomplete, masking an admissible
        # quote seconds older inside the 120 s window (trio null
        # with a valid quote in DB). Selection below picks the
        # first admissible row, else the newest.
        return await conn.fetch(
            """SELECT quote_provider,observed_at,quote_size_lamports,
                      buy_out_amount_raw::text,buy_router,buy_route_labels,
                      buy_price_impact_pct::text,buy_fee_bps::text,buy_fee_mint,
                      sell_out_amount_raw::text,sell_router,sell_route_labels,
                      sell_price_impact_pct::text,sell_fee_bps::text,sell_fee_mint,
                      round_trip_route_return_pct::text,quote_only,transaction_built,
                      simulated,signature_fee_lamports,priority_fee_estimate_lamports,
                      rent_and_ata_cost_lamports,network_fee_total_lamports,
                      network_fees_complete,buy_network_fees,sell_network_fees,
                      transfer_fee_complete,execution_ready,missing
               FROM collector_jupiter_route_quotes
               WHERE mint=$1 ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_curve_quote(conn):
        # Latest dual-RPC bonding-curve quote: the execution producer
        # for pre-graduation mints Jupiter cannot route. Indexed by
        # pumpfun_curve_quotes_latest_idx (mint, observed_at DESC).
        return await conn.fetch(
            """SELECT mint,curve_address,slot,virtual_token_reserves::text,
                      virtual_quote_reserves::text,real_token_reserves::text,
                      real_quote_reserves::text,token_total_supply::text,
                      curve_complete,creator,quote_mint,quote_size_lamports,
                      buy_impact_pct_gross::text,sell_impact_pct_gross::text,
                      provider_quorum,fee_schedule_complete,execution_ready,
                      net_quote_payload,observed_at
               FROM pumpfun_curve_quotes
               WHERE mint=$1
                 AND provider_quorum=TRUE AND fee_schedule_complete=TRUE
                 AND curve_complete=FALSE AND quote_mint IS NULL
                 AND net_quote_payload IS NOT NULL
                 AND observed_at >= now() - interval '120 seconds'
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_pumpswap_quote(conn):
        # Latest dual-RPC PumpSwap quotes: execution producer for
        # graduated (boost) mints Jupiter cannot route. Exact 0.03 SOL
        # size only; execution_venue recomputes the payload exactly.
        return await conn.fetch(
            """SELECT mint,pool_address,slot,quote_input_raw,
                      quote_payload,fee_provenance,observed_at
               FROM pumpfun_pumpswap_quotes
               WHERE mint=$1 AND quote_input_raw=30000000
                 AND observed_at >= now() - interval '120 seconds'
                 AND observed_at <= now()
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_hot_candidate(conn):
        # Hot-set membership read in phase 1 (parallel) so the
        # sell-depth ladder prewarm intention can fire as soon as
        # the route quote and account risk land, instead of after
        # every component is built; also removes the old serial
        # hot-check query from the ladder section.
        return await conn.fetchval(
            "SELECT candidate_state='awaiting_engine_input' "
            "FROM paper_candidate_queue WHERE mint=$1", mint)
    async def _sec_vault_identity(conn):
        # Dual-RPC venue vault identity (migration 111): quorum curve
        # state or quorum pool state (boost pools included, recorded
        # on the quote-rejection path). Freshness/proof are judged in
        # strategy_evidence; a missing table is simply not proven.
        try:
            return await conn.fetch(
                """SELECT mint,venue,authority,vault_token_account,
                          token_program,slot,provider_a_slot,
                          provider_b_slot,source,observed_at
                   FROM collector_venue_vault_observations
                   WHERE mint=$1
                   ORDER BY observed_at DESC LIMIT 2""", mint,
            )
        except asyncpg.UndefinedTableError:
            return []
    async def _sec_feeds(conn):
        return await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE enabled=TRUE AND provider_id=ANY($1::text[])
               ORDER BY provider_id""",
            list(provider_ids),
        )
    async def _sec_event_trace(conn):
        # Bounded provenance for the exact dual-provider events contributing to
        # this mint's recent flow. UTC wall timestamps remain separate; Rust uses
        # the explicit monotonic anchor only after verifying boot/time-namespace identity.
        return await conn.fetch(
            """WITH selected AS (
                 SELECT e.signature,e.slot,
                        array_agg(DISTINCT e.event_index ORDER BY e.event_index)
                          AS event_indices,
                        array_agg(DISTINCT e.program_id ORDER BY e.program_id)
                          AS program_ids,
                        array_agg(DISTINCT e.relation ORDER BY e.relation)
                          AS relations,
                        MAX(e.observed_at) AS event_observed_at,
                        MAX(e.received_at) AS canonical_received_at
                 FROM collector_decoded_events e
                 JOIN collector_event_balance_deltas d
                   ON d.signature=e.signature AND d.event_index=e.event_index
                  AND d.program_id=e.program_id AND d.mint=e.mint
                  AND d.actor_wallet=e.actor_wallet AND d.relation=e.relation
                  AND d.direction_consistent=TRUE
                  AND d.balance_status IN ('complete','quote_delta_missing')
                  AND ((e.relation='bought' AND d.token_delta_raw>0)
                       OR (e.relation='sold' AND d.token_delta_raw<0))
                 WHERE e.mint=$1 AND e.relation IN ('bought','sold')
                   AND COALESCE(e.observed_at,e.received_at)
                         >= now()-interval '5 minutes'
                   AND COALESCE(e.observed_at,e.received_at) <= now()
                   AND EXISTS (
                     SELECT 1 FROM collector_decoded_event_sources source
                     WHERE source.signature=e.signature AND source.slot=e.slot
                       AND source.event_index=e.event_index
                       AND source.program_id=e.program_id
                       AND source.mint=e.mint AND source.actor_wallet=e.actor_wallet
                       AND source.relation=e.relation
                       AND source.provider_id=ANY($2::text[])
                     GROUP BY source.signature,source.slot,
                              source.event_index,source.program_id
                     HAVING COUNT(DISTINCT source.provider_id)=cardinality($2::text[])
                   )
                 GROUP BY e.signature,e.slot
                 ORDER BY MAX(COALESCE(e.observed_at,e.received_at)) DESC,e.slot DESC
                 LIMIT 12
               )
               SELECT e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                      floor(extract(epoch FROM e.event_observed_at)*1000)::bigint
                        AS event_observed_at_ms,
                      floor(extract(epoch FROM e.canonical_received_at)*1000)::bigint
                        AS canonical_received_at_ms,
                      jsonb_agg(jsonb_build_object(
                        'provider_id',p.provider_id,
                        'source_observed_at_ms',
                          floor(extract(epoch FROM p.source_observed_at)*1000)::bigint,
                        'collector_received_at_ms',
                          floor(extract(epoch FROM p.source_received_at)*1000)::bigint,
                        'raw_notification_received_at_ms',
                          floor(extract(epoch FROM p.raw_received_at)*1000)::bigint,
                        'stream_received_monotonic_ns',p.stream_received_monotonic_ns,
                        'host_boot_id',p.host_boot_id,
                        'time_namespace_id',p.time_namespace_id,
                        'transaction_fetched_at_ms',
                          floor(extract(epoch FROM p.transaction_fetched_at)*1000)::bigint,
                        'raw_notification_count',COALESCE(p.raw_notification_count,0),
                        'decode_attempts_max',p.decode_attempts_max,
                        'raw_persist_batch_us_max',p.raw_persist_batch_us_max,
                        'raw_persist_batch_size_max',p.raw_persist_batch_size_max,
                        'slot_offset_max',p.slot_offset_max,
                        'queue_dispatch_us_max',p.queue_dispatch_us_max,
                        'queue_wait_us_max',p.queue_wait_us_max,
                        'decode_semaphore_wait_us_max',p.decode_semaphore_wait_us_max,
                        'pre_hydration_setup_us_max',p.pre_hydration_setup_us_max,
                        'hydration_us_max',p.hydration_us_max,
                        'decode_persist_us_max',p.decode_persist_us_max,
                        'decode_started_at_ms',
                          floor(extract(epoch FROM p.decode_started_at)*1000)::bigint,
                        'decode_completed_at_ms',
                          floor(extract(epoch FROM p.decode_completed_at)*1000)::bigint,
                        'decode_attempt_db_elapsed_ms_max',p.decode_attempt_db_elapsed_ms_max,
                        'decode_statuses',COALESCE(p.decode_statuses,'[]'::jsonb)
                      ) ORDER BY p.provider_id) AS provider_observations
               FROM selected e
               JOIN LATERAL (
                 SELECT s.provider_id,
                        MAX(s.observed_at) AS source_observed_at,
                        MAX(s.received_at) AS source_received_at,
                        r.raw_received_at,r.transaction_fetched_at,
                        r.raw_notification_count,r.decode_attempts_max,
                        r.stream_received_monotonic_ns,r.host_boot_id,
                        r.time_namespace_id,r.raw_persist_batch_us_max,
                        r.raw_persist_batch_size_max,r.slot_offset_max,
                        r.queue_dispatch_us_max,r.queue_wait_us_max,
                        r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                        r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                        r.decode_persist_us_max,r.decode_started_at,
                        r.decode_completed_at,r.decode_statuses
                 FROM collector_decoded_event_sources s
                 LEFT JOIN LATERAL (
                   SELECT MIN(received_at) AS raw_received_at,
                          MAX(transaction_fetched_at) AS transaction_fetched_at,
                          COUNT(*)::integer AS raw_notification_count,
                          MAX(decode_attempts) AS decode_attempts_max,
                          (array_agg(yellowstone_stream_received_monotonic_ns
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS stream_received_monotonic_ns,
                          (array_agg(yellowstone_host_boot_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS host_boot_id,
                          (array_agg(yellowstone_time_namespace_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS time_namespace_id,
                          MAX(yellowstone_raw_persist_batch_us)
                            AS raw_persist_batch_us_max,
                          MAX(yellowstone_raw_persist_batch_size)
                            AS raw_persist_batch_size_max,
                          MAX(yellowstone_slot_offset) AS slot_offset_max,
                          MAX(yellowstone_queue_dispatch_us)
                            AS queue_dispatch_us_max,
                          MAX(yellowstone_queue_wait_us) AS queue_wait_us_max,
                          MAX(yellowstone_decode_semaphore_wait_us)
                            AS decode_semaphore_wait_us_max,
                          MAX(yellowstone_pre_hydration_setup_us)
                            AS pre_hydration_setup_us_max,
                          MAX(EXTRACT(EPOCH FROM (
                            yellowstone_decode_completed_at-yellowstone_decode_started_at
                          ))*1000.0) AS decode_attempt_db_elapsed_ms_max,
                          MAX(yellowstone_hydration_us) AS hydration_us_max,
                          MAX(yellowstone_decode_persist_us)
                            AS decode_persist_us_max,
                          MIN(yellowstone_decode_started_at) AS decode_started_at,
                          MAX(yellowstone_decode_completed_at) AS decode_completed_at,
                          to_jsonb(array_agg(DISTINCT decode_status))
                            AS decode_statuses
                   FROM collector_raw_notifications raw
                   WHERE raw.signature=s.signature AND raw.slot=s.slot
                     AND raw.provider_id=s.provider_id
                 ) r ON TRUE
                 WHERE s.signature=e.signature AND s.slot=e.slot
                   AND s.mint=$1 AND s.provider_id=ANY($2::text[])
                 GROUP BY s.provider_id,r.raw_received_at,r.transaction_fetched_at,
                          r.raw_notification_count,r.decode_attempts_max,
                          r.stream_received_monotonic_ns,r.host_boot_id,
                          r.time_namespace_id,r.raw_persist_batch_us_max,
                          r.raw_persist_batch_size_max,r.slot_offset_max,
                          r.queue_dispatch_us_max,r.queue_wait_us_max,
                          r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                          r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                          r.decode_persist_us_max,r.decode_started_at,
                          r.decode_completed_at,r.decode_statuses
               ) p ON TRUE
               GROUP BY e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                        e.event_observed_at,e.canonical_received_at
               HAVING COUNT(DISTINCT p.provider_id)=cardinality($2::text[])
               ORDER BY COALESCE(e.canonical_received_at,e.event_observed_at) DESC,e.slot DESC""",
            mint, list(provider_ids),
        )

    async def _sec_launch_flow(conn):
        # Demand gate counts (organic 30s / unique 5m, thresholds
        # 8/20 unchanged) from dual-provider decoded events with
        # direction-consistent token deltas, not quote-notional
        # reconciliation: native-SOL PumpSwap quote legs never appear
        # in token balances, so reconciled-only counting made
        # unique_buyers_5m/organic_buyers_30s structurally 0 for
        # graduated pools with real activity (2026-12-18 production:
        # quote_delta_missing 322/349).
        #
        # Organic demand excludes the creator, creator-related
        # wallets (dual-agreement funding links creator->dest and
        # funder-of-creator->dest, plus provider-confirmed graph
        # edges funded_by/cluster_candidate involving the creator;
        # same definition as strategy_evidence._related_set and
        # holder_samples._load_related_set, venue wallets not
        # excluded so exclusion may overstate, never understate),
        # and current-window wash round-trippers (sold >=80% of
        # bought in the 5m window, inventory-matched like
        # strategy_evidence._wash_trade). If the creator is unknown
        # or the funding (>2000) / graph (>500) related fetch would
        # truncate, the related set is unknown and both counts are
        # NULL (missing evidence, fail-closed), never a partial
        # count and never 0.
        # Related membership, not enumeration (2026-12-23 batch
        # 8): enumeration truncated permanently for hyperactive
        # creators (>2000 funding pairs / >500 graph edges, table
        # only grows), reading demand NULL forever. Membership
        # classifies each distinct observed buyer exactly; unknown
        # means only an unknown creator. Batch 37: the SQL itself
        # is launch_flow_sql(), built on the canonical
        # demand_flow_ctes_sql chain shared with the router /
        # hot-activity lateral.
        return await conn.fetchrow(
            launch_flow_sql(),
            mint, launch["creator"] if launch else None,
            list(provider_ids),
        )

    # Phase 1: independent sections concurrently, slot-bounded globally.
    (launch, market, checkpoint, graph, candles, authority_rows,
     holder_rows, cohort_result, route_quote_rows, curve_quote_rows, feed_rows,
     account_risk, vault_identity_rows, pumpswap_quote_rows,
     hot_candidate) = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch", _sec_launch),
        _evidence_section(pool, slots, timings, "market", _sec_market),
        _evidence_section(pool, slots, timings, "checkpoint", _sec_checkpoint),
        _evidence_section(pool, slots, timings, "graph", _sec_graph),
        _evidence_section(pool, slots, timings, "candles", _sec_candles),
        _evidence_section(pool, slots, timings, "authority", _sec_authority),
        _evidence_section(pool, slots, timings, "holder", _sec_holder),
        _evidence_section(pool, slots, timings, "cohort",
                          lambda conn: _fetch_cohort_rows(conn, requested_account_id)),
        _evidence_section(pool, slots, timings, "route_quote", _sec_route_quote),
        _evidence_section(pool, slots, timings, "curve_quote", _sec_curve_quote),
        _evidence_section(pool, slots, timings, "feeds", _sec_feeds),
        _evidence_timed(slots, timings, "account_risk",
                        lambda: _account_risk_snapshot(pool, paper_account["account_id"])),
        _evidence_section(pool, slots, timings, "vault_identity",
                          _sec_vault_identity),
        _evidence_section(pool, slots, timings, "pumpswap_quote",
                          _sec_pumpswap_quote),
        _evidence_section(pool, slots, timings, "hot_candidate",
                          _sec_hot_candidate),
    )
    # Graduation is terminal: a fresh pool identity wins over a curve
    # identity from before migration; otherwise the freshest row.
    vault_identity = None
    if vault_identity_rows:
        _now = datetime.now(timezone.utc)
        fresh_rows = [
            dict(row) for row in vault_identity_rows
            if row["observed_at"] is not None
            and 0 <= (_now - row["observed_at"]).total_seconds() <= 120
        ]
        pool_rows = [row for row in fresh_rows
                     if row["venue"] == "pumpswap_pool"]
        vault_identity = (pool_rows[0] if pool_rows
                          else fresh_rows[0] if fresh_rows
                          else dict(vault_identity_rows[0]))
    account_risk_data, account_risk_missing_reason = account_risk
    # Batch 22 route-quote selection: first admissible row wins;
    # newest row is the fallback so age/no-spend telemetry still
    # names the latest observation. Same admissibility bars.
    route_quote = None
    _route_now = datetime.now(timezone.utc)
    for _row in route_quote_rows or []:
        if _jupiter_quote_admissible(_row, _route_now)[0]:
            route_quote = _row
            break
    if route_quote is None and route_quote_rows:
        route_quote = route_quote_rows[0]
    is_hot_candidate = bool(hot_candidate)
    position_lamports = intended_position_lamports(account_risk_data)
    # Sell-depth ladder prewarm intention (2026-12-22 batch 2): for a
    # hot mint whose execution venue will be Jupiter (same
    # admissibility definition as venue selection below), register
    # ladder interest now, before phase 2 and component assembly,
    # instead of only after every component is built. wait_seconds=0
    # never blocks the envelope: it starts/queues the one ladder
    # (cache, inflight coalescing and the 45 s refire throttle in
    # sell_depth dedupe it, so no extra Jupiter turns are spent) and
    # the bounded-wait call in the sell-depth section joins that
    # same fetch or its cache entry. Curve/PumpSwap venues keep
    # their deterministic reserve depth and never prewarm; an
    # inadmissible Jupiter quote does not spend ladder turns either.
    if is_hot_candidate and position_lamports is not None:
        _prewarm_now = datetime.now(timezone.utc)
        _jupiter_admissible, _ = _jupiter_quote_admissible(
            route_quote, _prewarm_now)
        if _jupiter_admissible:
            _prewarm_started = time.monotonic()
            try:
                from .jupiter_gateway import JupiterGateway
                await quote_sell_depth_ladder(
                    mint, position_lamports,
                    int(_prewarm_now.timestamp() * 1000),
                    wait_seconds=0,
                    gateway=JupiterGateway(request.app[POOL_KEY]),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            timings["sell_depth_prewarm"] = round(
                (time.monotonic() - _prewarm_started) * 1000)
    holder_owners = []
    for holder_row in holder_rows:
        holder_accounts = holder_row["accounts"]
        if isinstance(holder_accounts, str):
            holder_accounts = _json_value(holder_accounts)
        if isinstance(holder_accounts, list):
            holder_owners.extend(
                item.get("owner") for item in holder_accounts if isinstance(item, dict)
            )
    # Phase 2: reads that depend on launch/market/holder rows.
    async def _evidence_rows_timed():
        started = time.monotonic()
        try:
            return await fetch_strategy_evidence_rows(
                mint=mint, creator=launch["creator"] if launch else None,
                created_at=launch["created_at"] if launch else None,
                created_slot=int(launch["created_slot"]) if launch and launch["created_slot"] is not None else None,
                provider_ids=list(provider_ids), holder_owners=holder_owners,
                pair_address=market["pair_address"] if market else None,
                quote_mint=market["quote_token_address"] if market else None,
                now=datetime.now(timezone.utc),
                pool=pool, db_slots=slots, timings=timings,
            )
        finally:
            timings["evidence_rows"] = round((time.monotonic() - started) * 1000)

    launch_flow, evidence_rows, event_trace_rows = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch_flow", _sec_launch_flow),
        _evidence_rows_timed(),
        _evidence_section(pool, slots, timings, "event_trace", _sec_event_trace),
    )
    # Feed health is judged on one fresh single-statement read of
    # both provider rows taken at component-build time, not on the
    # phase-1 read that may be seconds old under load (2026-12-19:
    # a stale phase-1 heartbeat made healthy feeds look gapped and
    # stale_component masked the real blocker). A failed re-read
    # keeps the older phase-1 rows: fail-closed, never fresher.
    try:
        feed_rows = await _evidence_section(
            pool, slots, timings, "feeds_final", _sec_feeds)
    except Exception:
        pass

    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    # Healthy = fresh heartbeat (<=30 s) AND, for the pair, slot
    # dispersion <=32 (provider_pair); count and pair verdict agree.
    healthy_ids = set(healthy_provider_ids(
        feed_rows, provider_ids, now=now, max_age_seconds=30))
    healthy_feeds = [
        row for row in feed_rows if row["provider_id"] in healthy_ids
    ]
    feed_healthy = provider_pair_healthy(
        feed_rows, provider_ids, now=now, max_age_seconds=30
    )
    components = {}
    holder_data = None
    holder_data_raw = None
    authority_agreement = False
    authority_fresh = False
    authority_data = None
    if len(authority_rows) == 2 and authority_rows[0]["provider_id"] != authority_rows[1]["provider_id"]:
        first, second = authority_rows
        fields = ("owner_program", "mint_authority", "freeze_authority", "supply_raw", "decimals", "initialized")
        authority_agreement = all(first[field] == second[field] for field in fields)
        slot_spread = abs(int(first["slot"]) - int(second["slot"]))
        authority_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in authority_rows)
        if authority_agreement and slot_spread <= 32 and authority_fresh:
            authority_data = {
                "provider_ids": [first["provider_id"], second["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": slot_spread,
                "owner_program": first["owner_program"],
                "mint_authority": first["mint_authority"],
                "freeze_authority": first["freeze_authority"],
                "mint_authority_active": first["mint_authority"] is not None,
                "freeze_authority_active": first["freeze_authority"] is not None,
                "supply_raw": first["supply_raw"], "decimals": int(first["decimals"]),
                "initialized": bool(first["initialized"]),
                "token_2022_extensions_present": any(row["token_2022_extensions_present"] for row in authority_rows),
                "feed_gap_detected": not feed_healthy,
                "top10_holder_pct": None,
                "top10_account_balance_pct": holder_data["top10_account_balance_pct"] if holder_data else None,
                "holder_sample": holder_data,
                "ownership_distribution_status": "partial_top20_token_account_sample" if holder_data else "missing",
            }

    holder_gap_reason = None
    if len(holder_provider_ids) != 2:
        holder_gap_reason = "holder_provider_not_configured"
    elif len(holder_rows) != 2:
        holder_gap_reason = "holders_dual_sample_missing"
    if len(holder_rows) == 2 and holder_rows[0]["provider_id"] != holder_rows[1]["provider_id"]:
        first_holder, second_holder = holder_rows
        verdict = holder_agreement(dict(first_holder), dict(second_holder))
        holder_slot_spread = verdict["slot_spread"]
        holder_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in holder_rows)
        if not verdict["agreement"]:
            holder_gap_reason = verdict["reason"]
        elif not holder_fresh:
            holder_gap_reason = "holders_dual_sample_stale"
        if verdict["agreement"] and holder_fresh:
            holder_data = {
                "provider_ids": [first_holder["provider_id"], second_holder["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": holder_slot_spread,
                "account_count": int(first_holder["account_count"]),
                "top10_account_balance_pct": verdict["top10_account_balance_pct"],
                "mapped_owner_count": int(first_holder["mapped_owner_count"]),
                "mapped_account_count": int(first_holder["mapped_account_count"]),
                "owner_mapping_coverage_pct": first_holder["owner_mapping_coverage_pct"],
                "sample_scope": "top_20_token_accounts_only_not_complete_holder_distribution",
                "owner_program": first_holder["owner_program"],
                "supply_raw": first_holder["supply_raw"],
                # Raw top-20 accounts stay internal (build_evidence_input
                # receives holder_data_raw): embedding them here, twice
                # more via token_snapshot/authority duplicates, pushed
                # the daemon decision evidence past 48 KiB and depth 8,
                # so exactly the hot mints with fresh dual holders
                # failed to persist. Digest + counts keep provenance.
                "accounts_digest": _holder_accounts_digest(
                    first_holder["accounts"], second_holder["accounts"]),
                "accounts_by_provider_count": [
                    len(_json_value(first_holder["accounts"]) or []),
                    len(_json_value(second_holder["accounts"]) or [])],
            }
            census_rows = [first_holder, second_holder]
            # Full revalidation (distinct witnesses, spread <=32,
            # accounted tolerance 0.50pp, census_supply_raw = sample
            # supply, freshness <=120 s): status alone never raises
            # the accounted bound.
            census_ok, census_reason, census_accounted, \
                census_related, census_digest = \
                _census_revalidation(census_rows, now)
            if census_ok:
                holder_data["census"] = {
                    "status": "available",
                    "accounted_raw": census_accounted,
                    "account_counts": [row.get("census_account_count")
                                       for row in census_rows],
                    "provider_ids": [row.get("census_provider_id")
                                     for row in census_rows],
                    "slot_spread": abs(int(first_holder["census_slot"])
                                       - int(second_holder["census_slot"])),
                }
            elif any(row.get("census_status") for row in census_rows):
                holder_data["census"] = {
                    "status": "failed",
                    "reason": census_reason or next(
                        (row.get("census_reason") for row in census_rows
                         if row.get("census_reason")), "census_unavailable"),
                }
            holder_data_raw = {
                **holder_data,
                "census_accounted_raw": census_accounted,
                "census_related_raw": census_related,
                "census_related_digest": census_digest,
                "accounts": first_holder["accounts"],
                "accounts_by_provider": [
                    first_holder["accounts"], second_holder["accounts"]],
            }
    if authority_data is not None:
        authority_data["top10_account_balance_pct"] = holder_data["top10_account_balance_pct"] if holder_data else None
        authority_data["holder_sample"] = holder_data
        authority_data["holder_gap_reason"] = holder_gap_reason
        authority_data["ownership_distribution_status"] = (
            "partial_top20_token_account_sample" if holder_data else "missing"
        )

    if market is not None:
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0)) / Decimal(int(market["sells_m5"])))
        components["token_snapshot"] = {
            "status": "partial",
            "source": market["source"],
            "observed_at_ms": observed_ms,
            "field_path": "token_snapshot",
            "data": {
                "age_seconds": max(0, (now_ms - observed_ms) // 1000),
                "price_usd": market["price_usd"],
                "liquidity_usd": market["liquidity_usd"],
                "volume_m5_usd": market["volume_m5_usd"],
                "volume_h1_usd": market["volume_h1_usd"],
                "price_sol": sol_metrics["price_sol"],
                "liquidity_sol": sol_metrics["liquidity_sol"],
                "market_cap_sol": sol_metrics["market_cap_sol"],
                "market_quote_mint": market["quote_token_address"],
                "buy_sell_ratio": buy_sell_ratio,
                "buys_m5": market["buys_m5"],
                "sells_m5": market["sells_m5"],
                "mint_authority_active": authority_data["mint_authority_active"] if authority_data else None,
                "freeze_authority_active": authority_data["freeze_authority_active"] if authority_data else None,
                # Dual-agreement maximum; apply_strategy_evidence
                # only replaces it with a computed value, never None.
                "top10_holder_pct": (
                    float(holder_data["top10_account_balance_pct"])
                    if holder_data and holder_data.get("top10_account_balance_pct") is not None
                    else None),
                "top10_account_balance_pct": authority_data["top10_account_balance_pct"] if authority_data else None,
                "holder_sample_scope": authority_data["ownership_distribution_status"] if authority_data else "missing",
                "holder_gap_reason": authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason,
                "creator_rug_rate": None,
                "source_lag_ms": max(0, now_ms - observed_ms),
                "pair_address": market["pair_address"],
                "liquidity_semantics": (
                    "wrapped_sol_quote_side_reserve_not_executable_depth"
                    if sol_metrics["liquidity_sol"] is not None
                    else "displayed_market_liquidity_not_executable_depth"
                ),
            },
        }
    else:
        components["token_snapshot"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_snapshot", "data": None,
            "missing_reason": "no_market_snapshot",
        }

    if graph is not None and int(graph["evidence_count"] or 0) > 0:
        # Provenance is when this cumulative graph state was observed, not
        # when its newest event happened: a quiet mint has no new edges, so
        # timestamping by latest event made every candidate without a trade
        # in the last 120 s permanently stale in the Rust adapter even
        # though the graph was just evaluated against healthy dual feeds
        # (2026-12-17 funnel: stale_component-onchain_graph on 13-14 of 20).
        # Event recency stays explicit in latest_event_age_ms for the
        # strategy to judge. Provenance is the live evaluation time
        # even when feeds are unhealthy (2026-12-19): falling back
        # to the latest event/checkpoint made stale_component mask
        # the real blockers. A feed gap still hard-blocks entry via
        # launch_behaviour/token_control feed_gap_detected and the
        # None live-flow fields; freshness here authorizes nothing.
        latest_event_ms = int(graph["latest_event_at"].timestamp() * 1000) if graph["latest_event_at"] else None
        observed_ms = now_ms
        components["onchain_graph"] = {
            "status": "partial",
            "source": "wallet_graph_edges+wallet_graph_evidence",
            "observed_at_ms": observed_ms,
            "field_path": "onchain_graph",
            "data": {
                "edge_count": int(graph["edge_count"] or 0),
                "connected_wallets": int(graph["connected_wallets"] or 0),
                "event_count": int(graph["event_count"] or 0),
                "evidence_count": int(graph["evidence_count"] or 0),
                "provider_confirmed_evidence_count": int(graph["provider_confirmed_evidence_count"] or 0),
                "provider_agreement_coverage_pct": float(graph["provider_agreement_coverage_pct"] or 0),
                "relation_types": int(graph["relation_types"] or 0),
                "latest_event_age_ms": max(0, now_ms - latest_event_ms) if latest_event_ms else None,
                "latest_event_at_ms": latest_event_ms,
                "scope": "direct_wallet_token_edges_only",
            },
        }
    else:
        components["onchain_graph"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "onchain_graph", "data": None,
            "missing_reason": "no_wallet_graph_evidence",
        }

    if launch is not None or checkpoint is not None or feed_rows:
        # Same provenance rule as onchain_graph: checkpoints are captured
        # only at 1m/5m/15m milestones, so min(checkpoint, heartbeat) made
        # launch_behaviour stale 120 s after the last milestone forever,
        # while the live parts (dual-provider flow windows, feed health)
        # are evaluated at query time. Provenance follows the live feed
        # observation; the checkpoint keeps its own captured_at
        # inside data. When feeds are unhealthy the component is
        # still observed live (2026-12-19): falling back to the
        # old checkpoint made stale_component-launch_behaviour mask
        # feed_gap_detected and the None organic/unique/reconciled
        # fields, which are the real, hard-blocking reasons. Live
        # provenance authorizes nothing while feed_gap is true.
        observed_ms = now_ms
        components["launch_behaviour"] = {
            "status": "partial",
            "source": "collector_feeds+dual_provider_capital_flow+token_launches+launch_checkpoints",
            "observed_at_ms": observed_ms,
            "field_path": "launch_behaviour",
            "data": {
                "creator": launch["creator"] if launch else None,
                "created_at_ms": int(launch["created_at"].timestamp() * 1000)
                    if launch and launch["created_at"] else None,
                "created_slot": launch["created_slot"] if launch else None,
                "decoder_version": launch["decoder_version"] if launch else None,
                "launch_completeness": launch["completeness"] if launch else None,
                "feed_gap_detected": not feed_healthy,
                "healthy_provider_count": len(healthy_feeds),
                "reconciled_flow_events_5m": int(launch_flow["reconciled_events_5m"] or 0) if feed_healthy else None,
                # NULL demand counts (related set unknown) stay
                # None: missing evidence, never coerced to 0.
                "organic_buyers_30s": int(launch_flow["organic_buyers_30s"]) if feed_healthy and launch_flow["organic_buyers_30s"] is not None else None,
                "unique_buyers_5m": int(launch_flow["unique_buyers_5m"]) if feed_healthy and launch_flow["unique_buyers_5m"] is not None else None,
                "demand_related_known": bool(launch_flow["demand_related_known"]),
                "demand_as_of_ms": int(launch_flow["demand_as_of_ms"])
                    if launch_flow["demand_as_of_ms"] is not None else None,
                "demand_unknown_reason": (
                    None if launch_flow["demand_related_known"]
                    else "creator_unknown"),
                "demand_diagnostics": {
                    "raw_dual_buyers_30s": int(
                        launch_flow["raw_dual_buyers_30s"] or 0),
                    "raw_dual_buyers_5m": int(
                        launch_flow["raw_dual_buyers_5m"] or 0),
                    "excluded_creator_buyers_5m": int(
                        launch_flow["excluded_creator_buyers_5m"] or 0),
                    "excluded_related_buyers_5m": int(
                        launch_flow["excluded_related_buyers_5m"] or 0),
                    "excluded_wash_buyers_5m": int(
                        launch_flow["excluded_wash_buyers_5m"] or 0),
                },
                "creator_sold_within_60s": True if launch_flow["creator_sold_60s"] is True else None,
                "checkpoint": _json_safe(dict(checkpoint)) if checkpoint else None,
            },
            "missing_reason": (
                "partial_checkpoint_is_not_complete_launch_behaviour"
                if launch is not None or checkpoint is not None
                else "launch_metadata_unavailable_feed_health_only"
            ),
        }
    else:
        components["launch_behaviour"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "launch_behaviour", "data": None,
            "missing_reason": "no_launch_or_checkpoint_or_feed_health",
        }

    # The Rust StrategyInput decoder accepts at most 300 contiguous one-minute candles.
    # Keep the newest bounded window; never let a long-lived token history invalidate
    # the entire evidence envelope merely because the collector retains more history.
    # Newest contiguous mono-provider suffix (batch 20): mixed
    # provenance from an older provider prefix invalidated 238/314
    # hot OHLCV components in production while a complete recent
    # single-provider window sat behind it.
    ordered_candles = _mono_provider_candle_suffix(
        list(reversed(candles))[-300:])
    # Trim a stale-fetched prefix: one old fetch must not poison an
    # otherwise fresh >=35 window (Rust rejects per-row fetch >900 s).
    while len(ordered_candles) > 35 and (now - ordered_candles[0]["fetched_at"]).total_seconds() > 900:
        ordered_candles = ordered_candles[1:]
    # Component provenance must describe when the source data was observed,
    # not when the newest candle interval opened: the newest fetch in the
    # window is when this candle set was last observed. Using the oldest
    # fetch aged the component out whenever any closed (immutable) candle
    # had been fetched earlier, even with a fresh poll. This does not mask
    # stale rows: candle_fetches_fresh below still requires every fetch
    # <=900 s and the newest opened_at <=240 s for status=available, and
    # the Rust decoder independently rejects any per-row fetch >900 s.
    candle_observed_ms = (
        max(int(row["fetched_at"].timestamp() * 1000) for row in ordered_candles)
        if ordered_candles else None
    )
    candle_gaps = [
        int((b["candle_opened_at"] - a["candle_opened_at"]).total_seconds())
        for a, b in zip(ordered_candles, ordered_candles[1:])
    ]
    candle_providers = sorted({
        row["provider"] for row in ordered_candles
        if isinstance(row["provider"], str) and row["provider"].strip()
    })
    candle_provider_consistent = (
        len(candle_providers) == 1
        and all(row["provider"] == candle_providers[0] for row in ordered_candles)
    )
    # A recently fetched database row is not enough: every candle used by the
    # indicator window must itself have fresh provider provenance. Otherwise the
    # Rust decoder would reject the entire envelope instead of treating OHLCV as
    # an explicitly partial component.
    # Closed candles are immutable; per-row fetch age <=120 s was
    # provenance excess no free-tier cadence can sustain for 20 mints.
    # Recency is proven by the newest candle's opened_at; fetch age is
    # bounded at 900 s so a dead poller still fails closed.
    candle_fetches_fresh = bool(ordered_candles) and all(
        0 <= (now - row["fetched_at"]).total_seconds() <= 900
        for row in ordered_candles
    ) and 0 <= (now - ordered_candles[-1]["candle_opened_at"]).total_seconds() <= 240
    candle_history_complete = (
        len(ordered_candles) >= 35 and all(gap == 60 for gap in candle_gaps)
        and candle_provider_consistent and candle_fetches_fresh
    )
    components["ohlcv_history"] = {
        "status": "available" if candle_history_complete else "partial",
        "source": "collector_ohlcv_candles",
        "observed_at_ms": candle_observed_ms,
        "field_path": "ohlcv_history",
        "data": {
            "timeframe_seconds": 60,
            "provider_ids": candle_providers,
            "provider_consistent": candle_provider_consistent,
            "pair_address": ordered_candles[-1]["pair_address"] if ordered_candles else None,
            "count": len(ordered_candles),
            "max_gap_seconds": max(candle_gaps, default=0),
            "candles": [{
                "opened_at_ms": int(row["candle_opened_at"].timestamp() * 1000),
                "open": row["open_usd"], "high": row["high_usd"],
                "low": row["low_usd"], "close": row["close_usd"],
                "volume": row["volume_usd"], "provider": row["provider"],
                "fetched_at_ms": int(row["fetched_at"].timestamp() * 1000),
            } for row in ordered_candles],
        },
        "missing_reason": (
            "mixed_or_missing_candle_provider_provenance"
            if not candle_provider_consistent else
            "stale_candle_provider_provenance"
            if not candle_fetches_fresh else
            "insufficient_or_gapped_closed_candles"
            if not candle_history_complete else None
        ),
    }

    if authority_data is not None:
        authority_observed_ms = int(min(row["observed_at"] for row in authority_rows).timestamp() * 1000)
        components["token_control_and_ownership_risk"] = {
            "status": "partial",
            "source": "collector_mint_authority_observations",
            "observed_at_ms": authority_observed_ms,
            "field_path": "token_control_and_ownership_risk",
            "data": authority_data,
            "missing_reason": "complete_holder_census_beneficial_owner_clusters_and_full_rug_snapshot_unavailable",
        }
    else:
        components["token_control_and_ownership_risk"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_control_and_ownership_risk", "data": None,
            "missing_reason": "two_provider_fresh_mint_authority_quorum_unavailable",
        }

    # Execution venue semantics (collector/execution_venue.py): a fresh
    # Jupiter route quote proves executability for graduated/PumpSwap
    # mints; a pre-graduation bonding-curve mint is proven by the
    # dual-RPC curve net quote instead, because Jupiter does not route
    # it (jupiter_no_route_or_quote_error, hot blockers 2026-12-17).
    # Same thresholds either way; neither producer builds or simulates
    # a transaction, so the component stays partial, execution_ready
    # false. No fresh quote from either venue = missing, fail-closed.
    # Tuple admissibility (2026-12-22): a fresh Jupiter quote whose
    # measured cost is uncomputable/>0.20 or whose impacts exceed
    # the entry bars must not mask a complete curve/PumpSwap tuple
    # already fetched in parallel. Depth is ladder-derived later
    # and cannot be judged here. Same definition as the prewarm
    # intention above (_jupiter_quote_admissible).
    quote_is_fresh, quote_age_ms = _jupiter_quote_admissible(route_quote, now)
    graph_coverage_pct = (
        float(graph["provider_agreement_coverage_pct"])
        if graph is not None and int(graph["evidence_count"] or 0) > 0
        else None
    )
    execution_data = None
    curve_quote = dict(curve_quote_rows[0]) if curve_quote_rows else None
    pumpswap_quote = (
        dict(pumpswap_quote_rows[0]) if pumpswap_quote_rows else None)
    execution_venue = None
    execution_observed_at = None
    # Batch 21 complete-tuple venue choice: judge curve/PumpSwap
    # tuples (with deterministic reserve depth) even when Jupiter
    # is admissible. Jupiter admissible but with no cached ladder
    # depth used to mask a complete local tuple, leaving
    # sell_depth None for the whole envelope. Jupiter still wins
    # when its ladder depth is already cached (no extra turns) or
    # when no local tuple is complete.
    _quorum = execution_quorum_and_costs(
        feed_rows=feed_rows, provider_ids=provider_ids,
        authority_rows=authority_rows,
        graph_coverage_pct=graph_coverage_pct,
        route_quote=None, quote_fresh=False, now=now)
    curve_quote, curve_data = select_valid_curve_quote(
        [dict(row) for row in (curve_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    pumpswap_quote, pumpswap_data = select_valid_pumpswap_quote(
        [dict(row) for row in (pumpswap_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    local_venue = local_data = local_quote = None
    if curve_data is not None and position_lamports is not None \
            and curve_sell_depth_ratio(
                dict(curve_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMP_BONDING_CURVE, curve_data, curve_quote)
    elif pumpswap_data is not None and position_lamports is not None \
            and pumpswap_sell_depth_ratio(
                dict(pumpswap_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMPSWAP, pumpswap_data, pumpswap_quote)
    jupiter_depth_cached = (
        position_lamports is not None
        and cached_sell_depth_ratio(mint, position_lamports, now_ms)
        is not None)
    if quote_is_fresh and (local_data is None or jupiter_depth_cached):
        # Provider quorum and measured all-in round-trip cost (Fix #1):
        # without these the Rust decoder applies fail-closed fallbacks and
        # every candidate fails the execution gates. Gross edge stays None by
        # design (uncalibrated, no closed cohort); see execution_quorum_and_costs.
        # Graph coverage is passed only when graph evidence exists: the
        # aggregate graph row is always present, so a 0.0 there would be a guess.
        execution_data = {
            **execution_quorum_and_costs(
                feed_rows=feed_rows,
                provider_ids=provider_ids,
                authority_rows=authority_rows,
                graph_coverage_pct=graph_coverage_pct,
                route_quote=route_quote,
                quote_fresh=True,
                now=now,
            ),
            "venue": VENUE_JUPITER,
            "quote_provider": route_quote["quote_provider"],
            "quote_age_ms": quote_age_ms,
            "quote_size_sol": str(Decimal(route_quote["quote_size_lamports"]) / Decimal(1_000_000_000)),
            "buy_out_amount_raw": route_quote["buy_out_amount_raw"],
            "buy_router": route_quote["buy_router"],
            "buy_route_labels": _json_value(route_quote["buy_route_labels"]),
            "buy_price_impact_pct": route_quote["buy_price_impact_pct"],
            "buy_fee_bps": route_quote["buy_fee_bps"],
            "buy_fee_mint": route_quote["buy_fee_mint"],
            "sell_out_amount_lamports": route_quote["sell_out_amount_raw"],
            "sell_router": route_quote["sell_router"],
            "sell_route_labels": _json_value(route_quote["sell_route_labels"]),
            "sell_price_impact_pct": route_quote["sell_price_impact_pct"],
            "sell_fee_bps": route_quote["sell_fee_bps"],
            "sell_fee_mint": route_quote["sell_fee_mint"],
            "round_trip_route_return_pct": route_quote["round_trip_route_return_pct"],
            "quote_only": bool(route_quote["quote_only"]),
            "transaction_built": bool(route_quote["transaction_built"]),
            "simulated": bool(route_quote["simulated"]),
            "signature_fee_lamports": route_quote["signature_fee_lamports"],
            "priority_fee_estimate_lamports": route_quote["priority_fee_estimate_lamports"],
            "rent_and_ata_cost_lamports": route_quote["rent_and_ata_cost_lamports"],
            "network_fee_total_lamports": route_quote["network_fee_total_lamports"],
            "network_fees_complete": bool(route_quote["network_fees_complete"]),
            "buy_network_fees": _json_value(route_quote["buy_network_fees"]),
            "sell_network_fees": _json_value(route_quote["sell_network_fees"]),
            "transfer_fee_complete": bool(route_quote["transfer_fee_complete"]),
            "execution_ready": bool(route_quote["execution_ready"]),
            "missing": _json_value(route_quote["missing"]),
            "scope": "jupiter_route_quote_not_simulated_or_fill_guarantee",
        }
        execution_venue = VENUE_JUPITER
        execution_observed_at = route_quote["observed_at"]
    elif curve_data is not None:
        execution_data = curve_data
        execution_venue = VENUE_PUMP_BONDING_CURVE
        execution_observed_at = curve_quote["observed_at"]
    elif pumpswap_data is not None:
        # Graduated (boost) mints: Jupiter cannot route them and
        # the curve is complete, so the dual-RPC PumpSwap producer
        # is the execution venue (2026-12-18). Same thresholds;
        # component stays partial, execution_ready false.
        execution_data = pumpswap_data
        execution_venue = VENUE_PUMPSWAP
        execution_observed_at = pumpswap_quote["observed_at"]
    components["execution_readiness"] = {
        "status": "partial" if execution_data is not None else "missing",
        "source": (
            "jupiter_swap_v2_order" if execution_venue == VENUE_JUPITER
            else CURVE_QUOTE_SOURCE if execution_venue == VENUE_PUMP_BONDING_CURVE
            else PUMPSWAP_QUOTE_SOURCE if execution_venue == VENUE_PUMPSWAP
            else None
        ),
        "observed_at_ms": (
            int(execution_observed_at.timestamp() * 1000)
            if execution_data is not None else None
        ),
        "field_path": "execution_readiness",
        "data": execution_data,
        "missing_reason": (
            "curve_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMP_BONDING_CURVE
            else "pumpswap_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMPSWAP
            else "transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None and execution_data["network_fees_complete"]
            else "network_fee_transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None
            else "no_fresh_size_specific_buy_sell_quote_any_venue"
        ),
    }
    account_risk_has_mark_to_market = bool(
        account_risk_data and account_risk_data.get("mark_to_market_available")
    )
    account_risk_has_open_positions = bool(
        account_risk_data and int(account_risk_data.get("open_position_count", 0)) > 0
    )
    account_risk_status = (
        "available" if account_risk_data is not None
        and (not account_risk_has_open_positions or account_risk_has_mark_to_market)
        else "partial" if account_risk_data is not None else "missing"
    )
    account_risk_reason = (
        "mark_to_market_required_for_open_exposure"
        if account_risk_status == "partial" else
        None if account_risk_data is not None else account_risk_missing_reason
    )
    components["account_risk_snapshot"] = {
        "status": account_risk_status,
        "source": "postgresql_reconciled_paper_fill_ledger" if account_risk_data is not None else None,
        "observed_at_ms": now_ms if account_risk_data is not None else None,
        "field_path": "account_risk_snapshot",
        "data": account_risk_data,
        "missing_reason": account_risk_reason,
    }
    sell_depth_quotes = None
    sell_depth_started = time.monotonic()
    # Sell-depth ladders only for the hot set: a ladder is 5 Jupiter
    # turns and the daemon evaluates 20 candidates/cycle, so laddering
    # everyone demanded ~100 turns/cycle from a ~28/min keyless
    # gateway and starved hot route quotes (2026-12-17). Non-hot
    # candidates cannot validate simultaneous freshness anyway; their
    # depth ratio stays None (fail-closed) until promoted.
    # is_hot_candidate and position_lamports were resolved in phase 1
    # for the ladder prewarm intention; this bounded-wait call joins
    # that same fetch/cache instead of starting a second ladder.
    # Bonding-curve depth is deterministic from the quorum reserves
    # (same multiples/impact cap as the ladder); spending 5 Jupiter
    # turns on a mint Jupiter cannot route only burns the keyless
    # gateway. The ladder remains the depth producer for Jupiter venue
    # (and for unknown venue, where a route may exist).
    curve_depth_ratio = None
    venue_depth_source = None
    if (execution_venue == VENUE_PUMP_BONDING_CURVE
            and position_lamports is not None and curve_quote is not None):
        curve_depth_ratio = curve_sell_depth_ratio(
            dict(curve_quote), position_lamports)
        venue_depth_source = (
            "pump_bonding_curve_quorum_reserves_at_1x_2x_3x_5x_position")
    elif (execution_venue == VENUE_PUMPSWAP
            and position_lamports is not None and pumpswap_quote is not None):
        # Same reserves as the quote, real-reserve payout check
        # included; no Jupiter ladder turns burned on an unroutable
        # boost pool.
        curve_depth_ratio = pumpswap_sell_depth_ratio(
            dict(pumpswap_quote), position_lamports)
        venue_depth_source = (
            "pumpswap_quorum_reserves_at_1x_2x_3x_5x_position")
    if (position_lamports is not None and is_hot_candidate
            and execution_venue not in (VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)):
        # Bounded wait: whatever of the envelope budget the database
        # sections left, capped short. Missing depth is fail-closed
        # (ratio None); queueing unbounded behind other mints' serialized
        # ladders degraded every candidate on the daemon's client
        # timeout, and waiting the full budget still cost ~65 s/cycle
        # (2026-12-17) because each batch waited for ladders that
        # keyless Jupiter completes at ~1 per 11 s. The fetch continues
        # in the background (FIFO interest = candidate score order) and
        # populates the cache for a later cycle; no cycle pays ladder
        # latency beyond the cap.
        wait_seconds = min(
            LADDER_WAIT_CAP_SECONDS,
            max(
                0.0,
                EVIDENCE_ENVELOPE_BUDGET_SECONDS
                - (sell_depth_started - evidence_started),
            ),
        )
        try:
            from .jupiter_gateway import JupiterGateway
            sell_depth_quotes = await quote_sell_depth_ladder(
                mint, position_lamports, now_ms, wait_seconds=wait_seconds,
                gateway=JupiterGateway(request.app[POOL_KEY]),
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            sell_depth_quotes = None
    timings["sell_depth"] = round((time.monotonic() - sell_depth_started) * 1000)
    # Final market re-read (batch 20): the snapshot was read in
    # phase 1, then phase 2 + ladder + assembly consumed the
    # strategy's 2 s source-lag window, so hot snapshots were born
    # stale although the DexScreener poller refreshes hot mints
    # every ~2 s (snapshot stale was the #1 funnel blocker,
    # 1065/2100). One bounded DB re-read at the end; a newer row
    # replaces the market-derived fields and feeds evidence
    # computation. A failed re-read keeps the phase-1 row:
    # fail-closed, never fresher than observed.
    try:
        market_final = await _evidence_section(
            pool, slots, timings, "market_final", _sec_market)
    except Exception:
        market_final = None
    if (market_final is not None and market_final["observed_at"] is not None
            and (market is None or market["observed_at"] is None
                 or market_final["observed_at"] > market["observed_at"])):
        market = market_final
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0))
                                 / Decimal(int(market["sells_m5"])))
        snapshot_component = components.get("token_snapshot") or {}
        snapshot_data = snapshot_component.get("data")
        if not isinstance(snapshot_data, dict):
            snapshot_data = {}
            snapshot_component["data"] = snapshot_data
            snapshot_component["field_path"] = "token_snapshot"
            components["token_snapshot"] = snapshot_component
        snapshot_component["status"] = "partial"
        snapshot_component["source"] = market["source"]
        snapshot_component["observed_at_ms"] = observed_ms
        snapshot_component.pop("missing_reason", None)
        snapshot_data.update({
            "price_usd": market["price_usd"],
            "liquidity_usd": market["liquidity_usd"],
            "volume_m5_usd": market["volume_m5_usd"],
            "volume_h1_usd": market["volume_h1_usd"],
            "price_sol": sol_metrics["price_sol"],
            "liquidity_sol": sol_metrics["liquidity_sol"],
            "market_cap_sol": sol_metrics["market_cap_sol"],
            "market_quote_mint": market["quote_token_address"],
            "buy_sell_ratio": buy_sell_ratio,
            "buys_m5": market["buys_m5"],
            "sells_m5": market["sells_m5"],
            "pair_address": market["pair_address"],
            "liquidity_semantics": (
                "wrapped_sol_quote_side_reserve_not_executable_depth"
                if sol_metrics["liquidity_sol"] is not None
                else "displayed_market_liquidity_not_executable_depth"),
        })
        # Batch 31: a snapshot rescued by this re-read (phase 1 had
        # no market row) was created with market fields only, so
        # authority/top10/holder fields stayed absent and the
        # builder blocked on complete_token_snapshot_controls_and_
        # market in exactly the cycle the re-read rescued. Fill
        # them from the same authority/holder evidence phase 1
        # uses; never overwrite a present value, never invent one.
        for _key, _value in (
            ("mint_authority_active",
             authority_data["mint_authority_active"] if authority_data else None),
            ("freeze_authority_active",
             authority_data["freeze_authority_active"] if authority_data else None),
            ("top10_holder_pct",
             float(holder_data["top10_account_balance_pct"])
             if holder_data and holder_data.get("top10_account_balance_pct") is not None
             else None),
            ("top10_account_balance_pct",
             authority_data["top10_account_balance_pct"] if authority_data else None),
            ("holder_sample_scope",
             authority_data["ownership_distribution_status"] if authority_data else "missing"),
            ("holder_gap_reason",
             authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason),
            ("creator_rug_rate", None),
        ):
            if snapshot_data.get(_key) is None:
                snapshot_data[_key] = _value
    # Batch 21 single evidence clock: market_final is re-read
    # after `now` was fixed, so judging the newer snapshot
    # against the older clock made market_age negative and
    # nulled liquidity_quote/liquidity_60s_ago/drawdown in
    # exactly the hot envelopes batch 20 meant to rescue.
    evidence_now = datetime.now(timezone.utc)
    evidence_fields = compute_strategy_evidence(build_evidence_input(
        now=evidence_now, launch=launch, feed_healthy=feed_healthy, provider_ids=list(provider_ids),
        authority_rows=authority_rows, authority_quorum=authority_data is not None,
        holder_data=holder_data_raw, market=market, route_quote=route_quote,
        launch_flow=launch_flow, fetched=evidence_rows,
        sell_depth_quotes=sell_depth_quotes,
        curve_quote=dict(curve_quote) if curve_quote is not None else None,
        pumpswap_quote=(
            dict(pumpswap_quote) if pumpswap_quote is not None else None),
        sell_depth_ratio=curve_depth_ratio,
        sell_depth_source=venue_depth_source,
        mint=mint, vault_identity=vault_identity,
        # Batch 22: checkpoint sell-quote trio from the same venue
        # tuple as execution/depth, never a fresher-looking other
        # venue with a staler quote.
        preferred_venue=execution_venue,
    ))
    apply_strategy_evidence(components, evidence_fields)
    # Unified execution assessment (layer 5): per-component origin so
    # policy-zero (Jito not routed in PAPER) is distinct from unknown.
    # Batch 27: fee/rent/depth values come from an unsimulated quote
    # payload (priority fee is an estimate, rent is a reserve/deposit
    # figure, depth is ladder/reserve math), so they are estimated,
    # never observed; a complete set is partially_verified, not
    # executable, while simulated=False. Rust recomputes the state
    # from origins and blocks on InsufficientEvidence; entry_allowed
    # here is advisory only. Numbers and gates unchanged.
    _exec = components.get("execution_readiness", {}).get("data")
    if isinstance(_exec, dict):
        from .execution_assessment import assess_execution as _assess
        def _jito_policy(fees):
            return fees.get("jito_policy") if isinstance(fees, dict) else None
        _jito_ok = (_jito_policy(_exec.get("buy_network_fees")) == "not_routed_in_paper"
                    and _jito_policy(_exec.get("sell_network_fees")) == "not_routed_in_paper")
        _quorum_ok = (
            (_exec.get("provider_count") or 0) >= 2
            and (_exec.get("matching_provider_count") or 0) >= 2
            and (_exec.get("mismatched_provider_count") or 0) == 0
            and _exec.get("provider_agreement_coverage_pct") == 100.0)
        from .all_in_cost_model import DECLARED_FAILURE_PRIOR as _prior
        _exec["failure_cost_prior"] = dict(_prior)
        _exec["assessment"] = _assess({
            "route_quote": "observed",
            "network_fees": "estimated" if _exec.get("network_fees_complete") else "unknown",
            "transfer_fee": "observed" if _exec.get("transfer_fee_complete") else "unknown",
            "sell_depth": "estimated" if _exec.get("sell_depth_to_position_ratio") is not None else "unknown",
            "provider_quorum": "observed" if _quorum_ok else "unknown",
            "slot_continuity": "observed" if (_quorum_ok and _exec.get("slot_gap_detected") is False) else "unknown",
            "jito_tip": ({"origin": "policy_zero", "policy_id": "not_routed_in_paper"}
                         if _jito_ok else "unknown"),
            "rent": "estimated" if _exec.get("rent_and_ata_cost_lamports") is not None else "unknown",
        })
        # Batch 27: label the venue rent divergence instead of
        # unifying it (unifying would move costs): Jupiter folds
        # rent into the round-trip cost with no recoverable credit,
        # curve/PumpSwap exclude it as recoverable cash deposit.
        _exec["rent_treatment"] = (
            "included_in_round_trip_cost_not_credited_recoverable"
            if _exec.get("venue") == VENUE_JUPITER
            else "recoverable_cash_deposit_excluded_from_cost"
            if _exec.get("venue") in (
                VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)
            else "unknown_venue_rent_treatment")
    cohort_rows, cohort_excluded_unverified = cohort_result
    cohort_data = _derive_paper_strategy_cohort(
        [dict(row) for row in cohort_rows],
        excluded_unverified=cohort_excluded_unverified)
    components["strategy_cohort"] = {
        "status": "available",
        "source": "postgresql_reconciled_paper_edge_outcomes",
        "observed_at_ms": now_ms,
        "field_path": "strategy_cohort",
        "data": cohort_data,
    }

    # The envelope timestamp is taken here, after the sell-depth ladder and
    # evidence assembly, not at the start of the handler. The ladder alone
    # takes ~8-11 s of paced Jupiter quotes, so a timestamp taken up front
    # arrives stale against the Rust decoder's 10 s envelope window. The
    # component observed_at_ms values keep the earlier evidence-collection
    # time; they are honestly older and are allowed 120 s.
    generated_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    # source_lag_ms recalculated at generation (2026-12-22 batch 2):
    # it was computed when the token_snapshot component was built,
    # before phase-2 reads, the ladder wait and evidence assembly,
    # so the strategy's 2 s lag gate judged a younger snapshot than
    # the one actually delivered. Recompute from the component's
    # observed_at_ms against generated_at_ms, before canonicalising
    # so the digest binds the delivered value. Threshold unchanged.
    _snapshot_component = components.get("token_snapshot") or {}
    _snapshot_data = _snapshot_component.get("data")
    _snapshot_observed_ms = _snapshot_component.get("observed_at_ms")
    if isinstance(_snapshot_data, dict) and isinstance(_snapshot_observed_ms, int):
        _source_lag_ms = max(0, generated_at_ms - _snapshot_observed_ms)
        _snapshot_data["source_lag_ms"] = _source_lag_ms
        _snapshot_data["age_seconds"] = _source_lag_ms // 1000

    # Content-address every component and its provenance. Downstream Rust
    # decisions can persist this digest to bind outcomes to the exact evidence set.
    canonical_components = _json_value(components)
    canonical_bytes = json.dumps(
        canonical_components, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    evidence_digest = hashlib.sha256(canonical_bytes).hexdigest()
    component_statuses = {
        name: value.get("status", "missing")
        for name, value in canonical_components.items()
        if isinstance(value, dict)
    }
    missing_components = sorted(
        name for name, status in component_statuses.items() if status != "available"
    )
    # Field-level diagnostic for the Rust decoder: which typed fields would
    # still fail its is_some()/type checks for this mint. Diagnostic only; it
    # never changes the envelope, the digest, or any gate.
    rust_completeness_gaps = missing_rust_completeness_fields(canonical_components)

    # Slow-envelope attribution at the end of the handler, after the
    # sell-depth ladder: the previous log sat before the ladder, so the
    # section that actually hung envelopes never appeared in it.
    evidence_total_ms = round((time.monotonic() - evidence_started) * 1000)
    launch_slot_coverage = build_launch_slot_coverage(
        int(launch["created_slot"])
        if launch and launch["created_slot"] is not None else None,
        evidence_rows.get("slot_rows") or [],
    )
    event_trace = [{
        "signature": row["signature"],
        "slot": int(row["slot"]),
        "event_indices": _json_value(row["event_indices"]),
        "program_ids": _json_value(row["program_ids"]),
        "relations": _json_value(row["relations"]),
        "event_observed_at_ms": (
            int(row["event_observed_at_ms"])
            if row["event_observed_at_ms"] is not None else None),
        "canonical_received_at_ms": (
            int(row["canonical_received_at_ms"])
            if row["canonical_received_at_ms"] is not None else None),
        "provider_observations": (
            _json_value(row["provider_observations"])
            if row["provider_observations"] is not None else []),
    } for row in event_trace_rows]
    LOG.debug(
        "strategy_input_trace trace_id=%s mint=%s total_ms=%s event_trace_count=%s",
        trace_id, mint[:8], evidence_total_ms, len(event_trace),
    )
    event_trace_digest = hashlib.sha256(json.dumps(
        event_trace, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")).hexdigest()
    if evidence_total_ms > EVIDENCE_SLOW_LOG_MS:
        LOG.warning(
            "strategy_input_evidence_slow mint=%s total_ms=%s sections=%s pending=%s",
            mint[:8], evidence_total_ms,
            " ".join(f"{k}={v}" for k, v in sorted(timings.items(), key=lambda kv: -kv[1])),
            ",".join(name for name in EVIDENCE_SECTIONS if name not in timings) or "-",
        )

    # Hot coincidence ledger (batch 6, observability only): per
    # decision cycle, which component is stale/missing for this hot
    # mint, which producer owns it, and the due->fresh latency when
    # it recovers, reusing the funnel blockers below. Logged for
    # every hot envelope, including a fully fresh one (recovery
    # samples only exist if the fresh cycle is observed).
    if is_hot_candidate:
        _typed_complete = typed_complete_components(
            canonical_components, generated_at_ms=generated_at_ms,
            typed_gaps=rust_completeness_gaps)
        _ledger = component_ledger(
            canonical_components, generated_at_ms=generated_at_ms)
        _recoveries = _HOT_COINCIDENCE_TRACKER.observe(
            mint, _ledger, generated_at_ms=generated_at_ms)
        # Batch 22: api logs at WARNING, so the INFO line never
        # appeared in production. WARNING only count>=5, gated
        # against per-cycle spam, with the missing component,
        # demand and recoveries folded in.
        _emit, _suppressed = _TYPED_COMPLETE_LOG_GATE.observe(
            mint, _typed_complete, generated_at_ms=generated_at_ms)
        if _emit:
            LOG.warning(
                "hot_typed_complete mint=%s count=%d/6 components=%s "
                "missing=%s organic=%s unique=%s gaps=%d "
                "suppressed=%d recovered=%s",
                mint[:8], len(_typed_complete),
                ",".join(_typed_complete) or "-",
                ",".join(name for name in TYPED_COMPONENTS
                         if name not in _typed_complete) or "-",
                evidence_fields.get("organic_buyers_30s"),
                evidence_fields.get("unique_buyers_5m"),
                len(rust_completeness_gaps), _suppressed,
                ",".join(
                    f"{r['component']}:due_to_fresh_ms="
                    f"{r['due_to_fresh_ms']}"
                    for r in _recoveries) or "-")

    # Hot-set field-level attribution: the daemon funnel only counts
    # component blockers, so production could not name which typed
    # field or component age kept a hot mint from validating
    # (2026-12-17: hot=2, evidence_validated=0, no field named).
    # One line per hot envelope with gaps; ages are honest component
    # observed_at ages at envelope generation.
    if is_hot_candidate and (rust_completeness_gaps or missing_components):
        ages = {}
        reasons = {}
        for name, value in canonical_components.items():
            if not isinstance(value, dict):
                continue
            observed = value.get("observed_at_ms")
            if isinstance(observed, int) and observed > 0:
                ages[name] = max(0, generated_at_ms - observed)
            if value.get("missing_reason"):
                reasons[name] = value["missing_reason"]
        holder_age_ms = (
            max(0, int((now - min(
                row["observed_at"] for row in holder_rows
            )).total_seconds() * 1000))
            if holder_rows and all(
                row["observed_at"] is not None for row in holder_rows)
            else None
        )
        coverage_gap_reason = "-"
        created_slot = launch["created_slot"] if launch else None
        if created_slot is not None:
            by_slot = {}
            for row in (evidence_rows.get("slot_rows") or []):
                slot = int(row["slot"])
                # Mint-scoped row wins over the global row for the
                # same slot when it is complete or names a reason.
                if slot not in by_slot or row.get("complete") or row.get("gap_reason"):
                    by_slot[slot] = row
            parts = []
            for offset in (0, 1, 2):
                slot = int(created_slot) + offset
                row = by_slot.get(slot)
                if row is None:
                    parts.append(f"+{offset}:no_coverage_row")
                elif not row.get("complete"):
                    parts.append(f"+{offset}:{row.get('gap_reason') or 'incomplete'}")
            coverage_gap_reason = ",".join(parts) or "complete"
        mint_age_ms = (
            max(0, int((now - launch["created_at"]).total_seconds() * 1000))
            if launch and launch["created_at"] is not None else None
        )
        age_gated = age_gated_missing_fields(
            rust_completeness_gaps, mint_age_ms)
        LOG.warning(
            "hot_evidence_gaps mint=%s missing_components=%s "
            "component_statuses=%s "
            "missing_fields=%s component_age_ms=%s missing_reasons=%s "
            "holder_gap_reason=%s holder_age_ms=%s "
            "holder_top20_accounted_pct=%s "
            "related_observed_pct=%s related_bound_pct=%s "
            "top1_pct=%s top5_pct=%s top10_pct=%s "
            "vault_exclusion=%s coverage_gap_reason=%s "
            "creator_rug_rate=%s creator_prior_count=%s "
            "creator_prior_detail_examined=%s permanent_delegate=%s "
            "unique_buyers_5m=%s organic_buyers_30s=%s "
            "dual_flow_events_5m=%s execution_venue=%s "
            "execution_quote_age_ms=%s mint_age_ms=%s "
            "age_gated_missing_fields=%s",
            mint[:8],
            ",".join(missing_components) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(component_statuses.items())) or "-",
            ",".join(rust_completeness_gaps) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(ages.items())) or "-",
            ",".join(f"{k}:{v}" for k, v in sorted(reasons.items())) or "-",
            holder_gap_reason or "-",
            holder_age_ms if holder_age_ms is not None else "-",
            evidence_fields.get("holder_top20_accounted_pct"),
            evidence_fields.get("related_wallet_observed_supply_pct"),
            evidence_fields.get("related_wallet_residual_bound_pct"),
            evidence_fields.get("top1_holder_pct"),
            evidence_fields.get("top5_holder_pct"),
            evidence_fields.get("top10_holder_pct"),
            (
                lambda v: (
                    f"{v.get('venue')}:vault_pct={v.get('vault_supply_pct')}"
                    f":top10_incl={v.get('top10_incl_vault_pct')}"
                    if v.get("status") == "excluded_proven_dual_rpc"
                    else f"not_proven:{v.get('reason')}"
                )
            )(evidence_fields.get("holder_vault_exclusion") or {}),
            coverage_gap_reason,
            evidence_fields.get("creator_rug_rate"),
            evidence_fields.get("creator_prior_count"),
            evidence_fields.get("creator_prior_detail_examined"),
            evidence_fields.get("permanent_delegate"),
            evidence_fields.get("unique_buyers"),
            evidence_fields.get("organic_buyers_30s"),
            (int(launch_flow["reconciled_events_5m"] or 0)
             if launch_flow else None),
            execution_venue,
            (max(0, int((now - execution_observed_at).total_seconds() * 1000))
             if execution_observed_at is not None else None),
            mint_age_ms if mint_age_ms is not None else "-",
            ",".join(age_gated) or "-",
        )

    return web.json_response({
        "schema_version": 1,
        "contract_id": "pumppilot.strategy-input.v1",
        "mint": mint,
        "trace_id": trace_id,
        "trace_clock_domain": "collector_process_monotonic_for_durations_utc_wall_for_timestamps",
        "monotonic_clock_host_boot_id": API_HOST_BOOT_ID,
        "monotonic_clock_time_namespace_id": API_TIME_NAMESPACE_ID,
        "request_received_monotonic_ns": request_received_monotonic_ns,
        "trace_timestamp_clock_domains": {
            "request_received_at_ms": "collector_host_utc_wall",
            "request_received_monotonic_ns": "collector_linux_clock_monotonic",
            "monotonic_clock_host_boot_id": "linux_boot_id",
            "monotonic_clock_time_namespace_id": "linux_time_namespace_id",
            "generated_at_ms": "collector_host_utc_wall",
            "event_observed_at_ms": "chain_observed_utc",
            "canonical_received_at_ms": "collector_host_utc_wall",
            "source_observed_at_ms": "chain_observed_utc",
            "collector_received_at_ms": "collector_host_utc_wall",
            "raw_notification_received_at_ms": "collector_host_utc_wall",
            "stream_received_monotonic_ns": "collector_linux_clock_monotonic",
            "host_boot_id": "linux_boot_id",
            "time_namespace_id": "linux_time_namespace_id",
            "transaction_fetched_at_ms": "postgres_utc_wall",
            "decode_started_at_ms": "postgres_utc_wall",
            "decode_completed_at_ms": "postgres_utc_wall",
        },
        "request_received_at_ms": request_received_at_ms,
        "server_duration_ms": evidence_total_ms,
        "server_timings_ms": timings,
        "event_trace_status": "available" if event_trace else "unknown",
        "event_trace_window_seconds": 300,
        "event_trace_limit": 12,
        "event_trace_digest": event_trace_digest,
        "event_trace": event_trace,
        "launch_slot_coverage": launch_slot_coverage,
        "generated_at_ms": generated_at_ms,
        "evidence_digest": evidence_digest,
        "component_statuses": component_statuses,
        "missing_components": missing_components,
        "missing_rust_completeness_fields": rust_completeness_gaps,
        "components": canonical_components,
        "entry_authorization_supported": False,
        "decision": "WATCH_ONLY_UNTIL_ALL_TYPED_COMPONENTS_AND_PROVENANCE_VALIDATE",
        "limitations": {
            "displayed_liquidity_is_not_executable_depth": True,
            # Venue semantics: the bonding-curve net quote IS a
            # size-specific sell quote (dual-RPC quorum reserves + fee
            # schedule); it is still not a simulated/fill-guaranteed
            # execution, and neither is the Jupiter route quote.
            "bonding_curve_quote_is_not_a_size_specific_sell_quote": False,
            "execution_quote_is_not_simulated_or_fill_guarantee": True,
            "partial_launch_checkpoint_is_not_complete_behaviour": True,
            "absent_values_are_null_not_defaults": True,
            "sell_depth_to_position_ratio_from_quoted_multiples": True,
        },
    })


async def internal_confirmed_trade_events(request: web.Request) -> web.Response:
    """Read-only, keyset-paginated Pump TradeEvents corroborated by both active RPC providers.

    This endpoint is an observation feed only. It never authorizes StrategyInput,
    PAPER fills, quotes, or execution. Events without a deterministic transaction
    index or exact cross-provider field agreement are deliberately withheld.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = int(request.query.get("limit", "100"))
        if not 1 <= limit <= 500:
            raise ValueError
        cursor_values = [
            request.query.get("after_slot"),
            request.query.get("after_transaction_index"),
            request.query.get("after_event_index"),
        ]
        if any(value is not None for value in cursor_values):
            if any(value is None for value in cursor_values):
                raise ValueError
            after_slot, after_tx, after_event = (
                int(cursor_values[0]), int(cursor_values[1]), int(cursor_values[2])
            )
            if min(after_slot, after_tx, after_event) < 0:
                raise ValueError
        else:
            after_slot = after_tx = after_event = 0
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_cursor_or_limit")

    provider_ids = list(configured_provider_ids())
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": "two_configured_independent_providers_required",
            "provider_ids": [], "events": [], "next_cursor": None,
        })
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        providers = await conn.fetch(
            """SELECT provider_id, last_heartbeat_at
               FROM collector_feeds
               WHERE provider_id=ANY($1::text[]) AND enabled=TRUE
                 AND connected=TRUE AND integrity_blocked=FALSE
                 AND last_heartbeat_at >= now()-interval '30 seconds'
               ORDER BY provider_id""",
            provider_ids,
        )
        if len(providers) != 2:
            return web.json_response({
                "schema_version": 1, "status": "degraded",
                "reason": "two_fresh_independent_providers_required",
                "provider_ids": provider_ids, "events": [], "next_cursor": None,
            })
        # The block transaction index is ordering metadata observed by the
        # Yellowstone transport for provider A; provider B's HTTP view does
        # not carry it. Require exact dual-provider payload agreement plus at
        # least one index, and reject conflicting non-null indexes. Copying
        # A's index onto B's row would falsify provenance, while requiring it
        # on both rows makes the real worker output permanently unusable.
        gap = await conn.fetchrow(
            """WITH grouped AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        COUNT(DISTINCT slot) AS slot_variants,
                        MIN(transaction_index) AS transaction_index,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
               ), provider_gaps AS (
                 SELECT slot,transaction_index,event_index,
                        CASE
                          WHEN index_variants = 0
                            THEN 'recent_trade_event_missing_transaction_index'
                          WHEN index_variants <> 1
                            THEN 'provider_transaction_index_mismatch'
                          WHEN slot_variants <> 1 THEN 'provider_slot_mismatch'
                          WHEN provider_count <> 2
                            THEN 'provider_observation_missing'
                          ELSE 'provider_payload_mismatch' END AS reason
                 FROM grouped
                 WHERE (slot > $2 OR transaction_index IS NULL
                        OR (transaction_index,event_index) > ($3::bigint,$4::integer))
                   AND (provider_count <> 2 OR payload_variants <> 1
                        OR slot_variants <> 1 OR index_variants <> 1)
               ), coverage_gaps AS (
                 SELECT g.slot,g.transaction_index,g.event_index,
                        'slot_coverage_incomplete'::text AS reason
                 FROM grouped g
                 JOIN collector_slot_coverage sc ON sc.slot=g.slot
                 WHERE g.transaction_index IS NOT NULL AND sc.complete IS FALSE
                   AND (g.slot,g.transaction_index,g.event_index)>
                       ($2::bigint,$3::bigint,$4::integer)
               )
               SELECT slot,transaction_index,event_index,reason
               FROM (
                 SELECT * FROM provider_gaps
                 UNION ALL
                 SELECT * FROM coverage_gaps
               ) unresolved
               ORDER BY slot,transaction_index NULLS FIRST,event_index
               LIMIT 1""",
            provider_ids, after_slot, after_tx, after_event,
        )
        rows = await conn.fetch(
            """WITH corroborated AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        MIN(transaction_index) AS transaction_index,
                        MIN(mint) AS mint, MIN(user_wallet) AS user_wallet,
                        MIN(fee_recipient) AS fee_recipient,
                        BOOL_AND(is_buy) AS is_buy,
                        MIN(sol_amount)::text AS sol_amount,
                        MIN(token_amount)::text AS token_amount,
                        MIN(virtual_sol_reserves)::text AS virtual_sol_reserves,
                        MIN(virtual_token_reserves)::text AS virtual_token_reserves,
                        MIN(real_sol_reserves)::text AS real_sol_reserves,
                        MIN(real_token_reserves)::text AS real_token_reserves,
                        MIN(fee_basis_points) AS fee_basis_points,
                        MIN(fee)::text AS fee, MIN(creator) AS creator,
                        MIN(creator_fee_basis_points) AS creator_fee_basis_points,
                        MIN(creator_fee)::text AS creator_fee,
                        MIN(block0_fee)::text AS block0_fee,
                        MIN(quote_mint) AS quote_mint, MIN(ix_name) AS ix_name,
                        MIN(event_timestamp) AS event_timestamp,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT slot) AS slot_variants,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
                 HAVING COUNT(DISTINCT provider_id)=2
                    AND COUNT(DISTINCT slot)=1
                    AND COUNT(DISTINCT transaction_index)=1
                    AND COUNT(DISTINCT ROW(
                      mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                      virtual_sol_reserves,virtual_token_reserves,
                      real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                      creator,creator_fee_basis_points,creator_fee,block0_fee,
                      quote_mint,ix_name,event_timestamp
                    ))=1
               )
               SELECT c.*, sc.complete AS slot_coverage_complete,
                      sc.gap_reason AS slot_coverage_gap_reason
               FROM corroborated c
               LEFT JOIN collector_slot_coverage sc ON sc.slot=c.slot
               WHERE (c.slot,c.transaction_index,c.event_index)>($2::bigint,$3::bigint,$4::integer)
                 AND ($6::bigint IS NULL OR c.slot < $6::bigint OR
                      ($7::bigint IS NOT NULL AND
                       (c.slot,c.transaction_index,c.event_index)<($6::bigint,$7::bigint,$8::integer)))
               ORDER BY c.slot,c.transaction_index,c.event_index
               LIMIT $5""",
            provider_ids, after_slot, after_tx, after_event, limit,
            gap["slot"] if gap else None, gap["transaction_index"] if gap else None,
            gap["event_index"] if gap else None,
        )
    events = [{
        "signature": row["signature"], "event_index": int(row["event_index"]),
        "slot": int(row["slot"]), "transaction_index": int(row["transaction_index"]),
        "mint": row["mint"], "user_wallet": row["user_wallet"],
        "fee_recipient": row["fee_recipient"], "is_buy": row["is_buy"],
        "sol_amount": row["sol_amount"], "token_amount": row["token_amount"],
        "virtual_sol_reserves": row["virtual_sol_reserves"],
        "virtual_token_reserves": row["virtual_token_reserves"],
        "real_sol_reserves": row["real_sol_reserves"],
        "real_token_reserves": row["real_token_reserves"],
        "fee_basis_points": int(row["fee_basis_points"]), "fee": row["fee"],
        "creator": row["creator"],
        "creator_fee_basis_points": int(row["creator_fee_basis_points"]),
        "creator_fee": row["creator_fee"], "block0_fee": row["block0_fee"],
        "quote_mint": row["quote_mint"], "ix_name": row["ix_name"],
        "event_timestamp": int(row["event_timestamp"]), "provider_count": 2,
        "slot_coverage_complete": row["slot_coverage_complete"],
        "slot_coverage_gap_reason": row["slot_coverage_gap_reason"],
    } for row in rows]
    next_cursor = None
    if len(events) == limit:
        last = events[-1]
        next_cursor = {
            "after_slot": last["slot"],
            "after_transaction_index": last["transaction_index"],
            "after_event_index": last["event_index"],
        }
    if gap is not None and not events:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": gap["reason"], "blocking_gap": {
                "slot": int(gap["slot"]),
                "transaction_index": (
                    int(gap["transaction_index"])
                    if gap["transaction_index"] is not None else None
                ),
                "event_index": int(gap["event_index"]),
                "reason": gap["reason"],
            },
            "provider_ids": provider_ids, "events": [], "next_cursor": None,
            "execution_authorized": False,
        })
    return web.json_response({
        "schema_version": 1, "status": "ok", "provider_ids": provider_ids,
        "ordering": ["slot", "transaction_index", "event_index"],
        "events": events, "next_cursor": next_cursor,
        "blocking_gap": None if gap is None else {
            "slot": int(gap["slot"]),
            "transaction_index": (
                int(gap["transaction_index"])
                if gap["transaction_index"] is not None else None
            ),
            "event_index": int(gap["event_index"]),
            "reason": gap["reason"],
        },
        "execution_authorized": False,
    })



async def internal_trade_event_journal_ingest(request: web.Request) -> web.Response:
    """Atomically persist a corroborated feed page and advance its durable cursor.

    The journal is the recovery source for CurveMirror: a daemon restart must
    replay this append-only journal before consuming beyond the cursor.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        events = payload.get("events")
        cursor = payload.get("cursor")
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(events, list) or not 1 <= len(events) <= 100
                or not isinstance(cursor, dict)):
            raise ValueError
        last = tuple(cursor.get(key) for key in
                     ("slot", "transaction_index", "event_index"))
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in last):
            raise ValueError
        previous = None
        for event in events:
            if not isinstance(event, dict):
                raise ValueError
            key = (event.get("slot"), event.get("transaction_index"), event.get("event_index"))
            if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in key):
                raise ValueError
            required_fields = (
                "mint", "user_wallet", "fee_recipient", "is_buy", "sol_amount",
                "token_amount", "virtual_sol_reserves", "virtual_token_reserves",
                "real_sol_reserves", "real_token_reserves", "fee_basis_points",
                "fee", "creator", "creator_fee_basis_points", "creator_fee",
                "block0_fee", "quote_mint", "ix_name", "event_timestamp",
            )
            if (event.get("provider_count") != 2
                    or not isinstance(event.get("signature"), str)
                    or not event["signature"]
                    or any(field not in event for field in required_fields)
                    or not isinstance(event.get("is_buy"), bool)
                    or any(not isinstance(event.get(field), str) or not event[field]
                           for field in ("mint", "user_wallet", "fee_recipient", "creator"))
                    or any(isinstance(event.get(field), bool) or not isinstance(event.get(field), int)
                           or event[field] < 0 for field in
                           ("fee_basis_points", "creator_fee_basis_points", "event_timestamp"))):
                raise ValueError
            if previous is not None and key <= previous:
                raise ValueError
            if key > last:
                raise ValueError
            previous = key
        if previous is None or previous != last:
            raise ValueError
        if len(raw) > 60 * 1024:
            raise ValueError
    except (ValueError, TypeError, json.JSONDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_batch")

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors
                   (runtime_id,last_slot,last_transaction_index,last_event_index)
                   VALUES($1,0,0,0) ON CONFLICT(runtime_id) DO NOTHING""",
                runtime_id,
            )
            current = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          epoch_anchor_slot,epoch_status,epoch_mint_scope_policy
                   FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if current["epoch_status"] == "active_research" and (
                current["epoch_mint_scope_policy"] != "post_anchor_verified_launches"
                or any(event["slot"] <= int(current["epoch_anchor_slot"]) for event in events)
            ):
                raise web.HTTPConflict(text="trade_event_outside_research_epoch_scope")
            current_key = (current["last_slot"], current["last_transaction_index"],
                           current["last_event_index"])
            if last <= current_key:
                # A retry behind or at the durable cursor is accepted only when
                # every row already exists byte-for-byte; never backfill history.
                for event in events:
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2
                             AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"],
                    )
                    if stored is None:
                        raise web.HTTPConflict(text="trade_event_stale_batch_contains_new_rows")
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
            else:
                first_key = (events[0]["slot"], events[0]["transaction_index"],
                             events[0]["event_index"])
                if first_key <= current_key:
                    raise web.HTTPConflict(text="trade_event_batch_overlaps_cursor")
                for event in events:
                    event_payload = json.dumps(event, separators=(",", ":"), sort_keys=True)
                    await conn.execute(
                        """INSERT INTO collector_runtime_trade_event_journal
                           (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                           VALUES($1,$2,$3,$4,$5,$6::jsonb)
                           ON CONFLICT(runtime_id,slot,transaction_index,event_index) DO NOTHING""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"], event["signature"], event_payload,
                    )
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2 AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"], event["event_index"],
                    )
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
                    # Preserve legacy append behavior while its checkpoint remains
                    # consumer-unauthorized; invalidated epochs never mutate snapshots.
                    epoch_mint_eligible = current["epoch_status"] != "invalidated"
                    if current["epoch_status"] == "active_research":
                        # A research epoch must never fall back to legacy
                        # snapshot insertion when the provider quorum is absent.
                        epoch_mint_eligible = False
                        providers = configured_provider_ids()
                        if len(providers) == 2:
                            epoch_mint_eligible = bool(await conn.fetchval(
                                """SELECT EXISTS(
                                     SELECT 1
                                     FROM token_launches l
                                     JOIN collector_decoded_events d
                                       ON d.mint=l.mint AND d.slot=l.created_slot
                                      AND d.relation='created' AND d.program_id=$3
                                     JOIN collector_global_finalized_slot_evidence e
                                       ON e.slot=l.created_slot AND e.status='complete'
                                     WHERE l.mint=$1 AND l.created_slot>$2
                                       AND l.completeness='complete' AND l.program_id=$3
                                       AND EXISTS (
                                         SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                                         WHERE tx->>'signature'=d.signature
                                       )
                                       AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.block_provider_ids)=2
                                       AND cardinality(e.block_operator_ids)=2
                                       AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                                       AND cardinality(e.block_endpoint_hosts)=2
                                       AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                                       AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.decode_provider_ids)=2
                                       AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                                       AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                                       AND e.terminal_outcomes->d.signature->>$4='decoded'
                                       AND e.terminal_outcomes->d.signature->>$5='decoded'
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                                       AND $6::bigint>=l.created_slot
                                   )""",
                                event["mint"], int(current["epoch_anchor_slot"]),
                                PUMP_PROGRAM_ID, providers[0], providers[1], event["slot"],
                            ))
                    if epoch_mint_eligible:
                        inserted = await conn.fetchval(
                            """INSERT INTO collector_runtime_trade_event_mirror_state
                               (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                               VALUES($1,$2,$3,$4,$5,$6::jsonb)
                               ON CONFLICT(runtime_id,mint) DO NOTHING
                               RETURNING 1""",
                            runtime_id, event["mint"], event["slot"], event["transaction_index"],
                            event["event_index"], event_payload,
                        )
                        if inserted:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_cursors
                                   SET mirror_state_count=mirror_state_count+1
                                   WHERE runtime_id=$1""",
                                runtime_id,
                            )
                        else:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_mirror_state
                                   SET slot=$3,transaction_index=$4,event_index=$5,
                                       event_payload=$6::jsonb,updated_at=now()
                                   WHERE runtime_id=$1 AND mint=$2
                                     AND (slot,transaction_index,event_index)<($3,$4,$5)""",
                                runtime_id, event["mint"], event["slot"], event["transaction_index"],
                                event["event_index"], event_payload,
                            )
                # Prune only when a newly-seen mint pushes the durable snapshot
                # beyond 50k. The eviction index supplies the oldest excess keys.
                state_count = await conn.fetchval(
                    """SELECT mirror_state_count FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                excess = max(0, int(state_count or 0) - 50_000)
                if excess:
                    oldest = await conn.fetch(
                        """SELECT mint FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1
                           ORDER BY slot ASC,transaction_index ASC,event_index ASC,mint ASC
                           LIMIT $2""",
                        runtime_id, excess,
                    )
                    mints_to_prune = [row["mint"] for row in oldest]
                    if len(mints_to_prune) != excess:
                        raise web.HTTPInternalServerError(text="trade_event_mirror_state_count_mismatch")
                    await conn.execute(
                        """DELETE FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1 AND mint=ANY($2::text[])""",
                        runtime_id, mints_to_prune,
                    )
                    await conn.execute(
                        """UPDATE collector_runtime_trade_event_cursors
                           SET mirror_state_count=mirror_state_count-$2
                           WHERE runtime_id=$1""",
                        runtime_id, excess,
                    )
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET last_slot=$2,last_transaction_index=$3,last_event_index=$4,
                           updated_at=now()
                       WHERE runtime_id=$1""",
                    runtime_id, *last,
                )
    return web.json_response({"status": "persisted", "runtime_id": runtime_id,
                              "cursor": {"slot": last[0], "transaction_index": last[1],
                                         "event_index": last[2]},
                              "event_count": len(events)})


async def internal_trade_event_journal_read(request: web.Request) -> web.Response:
    """Read the durable append-only journal in deterministic keyset order."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        runtime_id = request.query.get("runtime_id", "")
        limit = int(request.query.get("limit", "100"))
        after = tuple(int(request.query.get(key, "0")) for key in
                      ("after_slot", "after_transaction_index", "after_event_index"))
        if (not runtime_id or len(runtime_id) > 96 or not 1 <= limit <= 500
                or min(after) < 0):
            raise ValueError
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_cursor")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            rows = await conn.fetch(
                """SELECT event_payload FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1 AND
                     (slot,transaction_index,event_index)>($2,$3,$4)
                   ORDER BY slot,transaction_index,event_index LIMIT $5""",
                runtime_id, *after, limit,
            )
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
    events = [json.loads(row["event_payload"]) if isinstance(row["event_payload"], str) else row["event_payload"] for row in rows]
    next_cursor = None
    if len(events) == limit:
        last_event = events[-1]
        next_cursor = {"after_slot": last_event["slot"],
                       "after_transaction_index": last_event["transaction_index"],
                       "after_event_index": last_event["event_index"]}
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor,
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
    })


async def internal_trade_event_mirror_state_read(request: web.Request) -> web.Response:
    """Read the bounded latest-per-mint snapshot using an authenticated body cursor."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id", "")
        after_mint = payload.get("after_mint", "")
        if after_mint is None:
            after_mint = ""
        limit = payload.get("limit", 500)
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(after_mint, str) or len(after_mint) > 44
                or (after_mint and (
                    not 32 <= len(after_mint) <= 44
                    or any(char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
                           for char in after_mint)
                ))
                or isinstance(limit, bool) or not isinstance(limit, int)
                or not 1 <= limit <= 500):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_state_cursor")
    pool = request.app[POOL_KEY]
    snapshot_generation = None
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,mirror_state_count,
                          checkpoint_version,snapshot_generation,safe_prefix_slot,
                          safe_prefix_transaction_index,safe_prefix_event_index,
                          safe_prefix_valid,checkpoint_invalidated,invalidation_reason,
                          provider_quorum_state,slot_coverage_state,checkpoint_updated_at,
                          active_epoch_id,epoch_anchor_slot,epoch_anchor_blockhash,
                          epoch_mint_scope_policy,epoch_consumer_authorized,epoch_status
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            if cursor is not None and cursor["epoch_status"] == "active_research":
                providers = configured_provider_ids()
                if len(providers) != 2:
                    providers = ("", "")
                # The append-only journal is authoritative for recovery. A
                # trade can be journaled before its launch/decode evidence is
                # complete; when that evidence arrives later, derive the
                # latest-per-mint snapshot from the journal instead of silently
                # losing that earlier trade because no snapshot row existed.
                eligible_latest = """
                    WITH eligible_latest AS (
                        SELECT DISTINCT ON (j.event_payload->>'mint')
                               j.event_payload->>'mint' AS mint,
                               j.slot,j.transaction_index,j.event_index,
                               j.event_payload
                        FROM collector_runtime_trade_event_journal j
                        JOIN token_launches l
                          ON l.mint=j.event_payload->>'mint'
                        JOIN collector_decoded_events d
                          ON d.mint=l.mint AND d.slot=l.created_slot
                         AND d.relation='created' AND d.program_id=$2
                        JOIN collector_global_finalized_slot_evidence e
                          ON e.slot=l.created_slot AND e.status='complete'
                        WHERE j.runtime_id=$1
                          AND l.created_slot>$3
                          AND l.completeness='complete' AND l.program_id=$2
                          AND EXISTS (
                              SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                              WHERE tx->>'signature'=d.signature
                          )
                          AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.block_provider_ids)=2
                          AND cardinality(e.block_operator_ids)=2
                          AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                          AND cardinality(e.block_endpoint_hosts)=2
                          AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                          AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.decode_provider_ids)=2
                          AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                          AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                          AND e.terminal_outcomes->d.signature->>$4='decoded'
                          AND e.terminal_outcomes->d.signature->>$5='decoded'
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                          AND j.slot>=l.created_slot
                        ORDER BY j.event_payload->>'mint',
                                 j.slot DESC,j.transaction_index DESC,j.event_index DESC
                    ),
                    eligible_bounded AS (
                        SELECT mint,slot,transaction_index,event_index,event_payload
                        FROM eligible_latest
                        ORDER BY slot DESC,transaction_index DESC,event_index DESC,mint DESC
                        LIMIT 50000
                    )
                """
                rows = await conn.fetch(
                    eligible_latest + """
                    SELECT mint,event_payload FROM eligible_bounded
                    WHERE mint>$6 ORDER BY mint LIMIT $7
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1], after_mint, limit,
                )
                snapshot_meta = await conn.fetchrow(
                    eligible_latest + """
                    SELECT COUNT(*) AS state_count,
                           ('x'||substr(md5(COALESCE(
                               string_agg(mint||':'||event_payload::text,E'\\n' ORDER BY mint), ''
                           )),1,15))::bit(60)::bigint AS snapshot_generation
                    FROM eligible_bounded
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1],
                )
                state_count = int(snapshot_meta["state_count"] or 0)
                # Research snapshots are derived from journal + eligibility
                # evidence. A finalized block-evidence insert can make an old
                # journal row eligible without mutating launch/decode rows or
                # the legacy materialized table, so fence page reads with a
                # deterministic content generation over the complete snapshot.
                snapshot_generation = int(snapshot_meta["snapshot_generation"] or 0)
            elif cursor is not None and cursor["epoch_status"] == "invalidated":
                rows = []
                state_count = 0
            else:
                rows = await conn.fetch(
                    """SELECT mint,event_payload
                       FROM collector_runtime_trade_event_mirror_state
                       WHERE runtime_id=$1 AND mint>$2
                       ORDER BY mint LIMIT $3""",
                    runtime_id, after_mint, limit,
                )
                state_count = 0 if cursor is None else int(cursor["mirror_state_count"])
    events = [
        json.loads(row["event_payload"]) if isinstance(row["event_payload"], str)
        else row["event_payload"] for row in rows
    ]
    next_cursor = events[-1]["mint"] if len(events) == limit else None
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor, "state_count": int(state_count or 0),
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
        "checkpoint": {
            "version": 1 if cursor is None else int(cursor["checkpoint_version"]),
            "snapshot_generation": (
                0 if cursor is None else int(cursor["snapshot_generation"])
            ) if snapshot_generation is None else snapshot_generation,
            "safe_prefix": None if cursor is None else {
                "slot": int(cursor["safe_prefix_slot"]),
                "transaction_index": int(cursor["safe_prefix_transaction_index"]),
                "event_index": int(cursor["safe_prefix_event_index"]),
            },
            "safe_prefix_valid": False if cursor is None else bool(cursor["safe_prefix_valid"]),
            "invalidated": True if cursor is None else bool(cursor["checkpoint_invalidated"]),
            "invalidation_reason": "checkpoint_missing" if cursor is None else cursor["invalidation_reason"],
            "provider_quorum_state": {} if cursor is None else cursor["provider_quorum_state"],
            "slot_coverage_state": {} if cursor is None else cursor["slot_coverage_state"],
            "updated_at": None if cursor is None else cursor["checkpoint_updated_at"].isoformat(),
            "epoch": None if cursor is None or cursor["active_epoch_id"] is None else {
                "epoch_id": str(cursor["active_epoch_id"]),
                "status": cursor["epoch_status"],
                "anchor_slot": int(cursor["epoch_anchor_slot"]),
                "anchor_blockhash": cursor["epoch_anchor_blockhash"],
                "mint_scope_policy": cursor["epoch_mint_scope_policy"],
                "consumer_authorized": bool(cursor["epoch_consumer_authorized"]),
            },
            "consumer_authorized": False if cursor is None else bool(cursor["epoch_consumer_authorized"]),
        },
    })


async def internal_trade_event_mirror_state_invalidate(request: web.Request) -> web.Response:
    """Fail closed on rollback, provider disagreement, late hydration or coverage revision."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        rollback_slot = payload.get("rollback_slot")
        reason = payload.get("reason")
        allowed = {"fork_rollback", "provider_disagreement", "late_hydration",
                   "slot_coverage_revision", "operator_invalidation"}
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or isinstance(rollback_slot, bool) or not isinstance(rollback_slot, int)
                or rollback_slot < 0 or reason not in allowed):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_invalidation")
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            cursor = await conn.fetchrow(
                """SELECT runtime_id FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if cursor is None:
                raise web.HTTPNotFound(text="trade_event_mirror_checkpoint_missing")
            deleted = await conn.fetchval(
                """WITH removed AS (
                     DELETE FROM collector_runtime_trade_event_mirror_state
                     WHERE runtime_id=$1 AND slot >= $2 RETURNING 1
                   ) SELECT count(*) FROM removed""",
                runtime_id, rollback_slot,
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET checkpoint_invalidated=TRUE,safe_prefix_valid=FALSE,
                       invalidation_reason=$2,
                       mirror_state_count=mirror_state_count-$3,
                       epoch_status=CASE WHEN active_epoch_id IS NULL
                                         THEN epoch_status ELSE 'invalidated' END,
                       epoch_consumer_authorized=FALSE,
                       checkpoint_updated_at=now()
                   WHERE runtime_id=$1""",
                runtime_id, reason, int(deleted or 0),
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_epochs
                   SET status='invalidated',consumer_authorized=FALSE,
                       invalidated_at=now(),invalidation_reason=$2
                   WHERE runtime_id=$1 AND status='active_research'""",
                runtime_id, reason,
            )
    return web.json_response({
        "status": "invalidated", "runtime_id": runtime_id,
        "reason": reason, "rollback_slot": rollback_slot,
        "removed_snapshot_mints": int(deleted or 0),
        "safe_prefix_valid": False, "execution_authorized": False,
    })


def _holder_accounts_digest(first, second) -> str:
    import hashlib
    payload = json.dumps([_json_value(first), _json_value(second)],
                         sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def _census_revalidation(rows, now):
    """Revalidate a persisted dual census before it may raise the bound.

    The producer's status='available' is never trusted alone
    (2026-12-19): both rows must carry distinct census witnesses,
    fresh (<=120 s) observations, slot spread <=32, accounted
    tolerance 0.50pp via census_agreement, and census_supply_raw
    (migration 122) exactly equal to the sample supply on each row.
    Anything else fails closed with a named reason and the top-20
    arithmetic bound stays. Returns (ok, reason, accounted_raw).
    """
    rows = [dict(row) for row in rows]
    if len(rows) != 2:
        return False, "census_witness_count", None, None, None
    witnesses = [row.get("census_provider_id") for row in rows]
    if not all(isinstance(w, str) and w for w in witnesses):
        return False, "census_witness_missing", None, None, None
    if witnesses[0] == witnesses[1]:
        return False, "census_witness_not_distinct", None, None, None
    for row in rows:
        if row.get("census_status") != "available":
            return False, row.get("census_reason") or "census_unavailable", None, None, None
        observed = row.get("census_observed_at")
        if observed is None or not 0 <= (now - observed).total_seconds() <= 120:
            return False, "census_stale", None, None, None
        if row.get("census_accounted_raw") is None \
                or row.get("census_slot") is None \
                or row.get("census_supply_raw") is None:
            return False, "census_fields_missing", None, None, None
        if str(row["census_supply_raw"]) != str(row.get("supply_raw")):
            return False, "census_supply_mismatch", None, None, None
        try:
            accounted = int(row["census_accounted_raw"])
            supply = int(row["census_supply_raw"])
        except (TypeError, ValueError):
            return False, "census_fields_unparseable", None, None, None
        if supply <= 0 or not 0 < accounted <= supply:
            return False, "census_accounted_out_of_range", None, None, None
    verdict = census_agreement(
        {"slot": rows[0]["census_slot"],
         "supply_raw": str(rows[0]["census_supply_raw"]),
         "accounted_raw": str(rows[0]["census_accounted_raw"]),
         "related_raw": rows[0].get("census_related_raw"),
         "related_digest": rows[0].get("census_related_digest")},
        {"slot": rows[1]["census_slot"],
         "supply_raw": str(rows[1]["census_supply_raw"]),
         "accounted_raw": str(rows[1]["census_accounted_raw"]),
         "related_raw": rows[1].get("census_related_raw"),
         "related_digest": rows[1].get("census_related_digest")})
    if not verdict["agreement"]:
        return False, verdict["reason"], None, None, None
    return True, None, verdict["accounted_raw"], verdict["related_raw"], verdict["related_digest"]


async def internal_candidate_queue(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = max(1, min(int(request.query.get("limit", "50")), 200))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_candidate_queue_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        # Cheap queue read (batch 6): the graph counts come from the
        # readiness_evidence snapshot discovery persisted (with its
        # as_of_ms), labelled with explicit age/staleness, instead
        # of a per-candidate lateral OR aggregate over
        # wallet_graph_edges + evidence on every poll. This is the
        # preselection snapshot only: the strategy-input envelope
        # still computes graph evidence live and every freshness
        # gate judges it there, so gate semantics are unchanged.
        # Legacy rows without as_of_ms report age_ms=null and
        # stale=true (unknown age never reads as fresh).
        rows = await conn.fetch(
            """SELECT c.mint,c.candidate_state,c.preselection_score,c.dual_provider_flow_events,
                      c.unique_buyers_5m,c.unique_sellers_5m,c.candles_1m_count,
                      c.market_data_age_ms,c.missing_evidence,
                      jsonb_set(c.readiness_evidence,'{onchain_graph}',
                        COALESCE(c.readiness_evidence->'onchain_graph','{}'::jsonb)
                        || jsonb_build_object(
                          'age_ms',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN GREATEST(0,
                              (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT)
                            ELSE NULL END,
                          'age_basis',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN 'discovery_as_of_ms' ELSE 'unknown_legacy_row' END,
                          'stale',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT
                              > 120000
                            ELSE TRUE END,
                          'snapshot_source','persisted_discovery_snapshot'
                        ),TRUE) AS readiness_evidence,
                      c.strategy_input_ready,c.entry_authorized,
                      COALESCE((NEAR_GATE_SQL),FALSE) AS near_gate,
                      (EXTRACT(EPOCH FROM c.last_seen_at)*1000)::BIGINT AS last_seen_at_ms,
                      q.curve_address,q.slot AS curve_slot,q.quote_size_lamports,
                      q.buy_tokens_raw_gross::text AS buy_tokens_raw_gross,
                      q.sell_quote_lamports_gross::text AS sell_quote_lamports_gross,
                      q.buy_impact_pct_gross::text AS buy_impact_pct_gross,
                      q.sell_impact_pct_gross::text AS sell_impact_pct_gross,
                      q.provider_quorum AS curve_provider_quorum,
                      q.fee_schedule_complete,q.execution_ready AS curve_execution_ready,
                      q.net_quote_payload AS curve_net_quote_payload,
                      (EXTRACT(EPOCH FROM q.observed_at)*1000)::BIGINT AS curve_observed_at_ms,
                      ps.pool_address AS pumpswap_pool_address,ps.slot AS pumpswap_slot,
                      ps.quote_input_raw::text AS pumpswap_quote_input_raw,
                      ps.quote_payload AS pumpswap_quote_payload,
                      ps.fee_provenance AS pumpswap_fee_provenance,
                      (EXTRACT(EPOCH FROM ps.observed_at)*1000)::BIGINT AS pumpswap_observed_at_ms
               FROM paper_candidate_queue c
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_pumpswap_quotes
                 WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) ps ON TRUE
               WHERE c.candidate_state<>'expired'
                 AND c.readiness_evidence->>'reason' IS DISTINCT FROM 'quote_asset_not_candidate'
                 -- A mint with an active localnet intent must not be
                 -- re-observed by the daemon: the new Watch observation
                 -- superseded the intent before the worker could execute
                 -- it (manifest + validator startup vs 15 s cycle).
                 AND NOT EXISTS (
                   SELECT 1 FROM paper_localnet_candidate_intents i
                   WHERE i.mint=c.mint AND i.status IN ('queued','claimed')
                 )
               ORDER BY (c.candidate_state='awaiting_engine_input') DESC,near_gate DESC,c.preselection_score DESC,c.last_seen_at DESC LIMIT $1""".replace("NEAR_GATE_SQL", near_gate_sql("c")),
            limit,
        )
        counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked,
                      count(*) FILTER (WHERE NEAR_GATE_SQL) AS near_gate
               FROM paper_candidate_queue c WHERE c.candidate_state<>'expired'""".replace("NEAR_GATE_SQL", near_gate_sql("c"))
        )
    return web.json_response({
        "source": "collector_autonomous_candidate_preselection",
        "entry_authorization_supported": False,
        "counts": dict(counts),
        "candidates": [{
            "mint": row["mint"], "state": row["candidate_state"],
            "near_gate": row["near_gate"],
            "preselection_score": row["preselection_score"],
            "dual_provider_flow_events": row["dual_provider_flow_events"],
            "unique_buyers_5m": row["unique_buyers_5m"],
            "unique_sellers_5m": row["unique_sellers_5m"],
            "candles_1m_count": row["candles_1m_count"],
            "market_data_age_ms": row["market_data_age_ms"],
            # asyncpg returns json/jsonb columns as strings unless a custom codec
            # is installed. Emit native JSON values so the Rust candidate parser
            # receives an object/array instead of a quoted JSON string.
            "missing_evidence": _json_value(row["missing_evidence"]),
            "readiness_evidence": _json_value(row["readiness_evidence"]),
            "strategy_input_ready": row["strategy_input_ready"],
            "entry_authorized": row["entry_authorized"],
            "last_seen_at_ms": row["last_seen_at_ms"],
            "pumpfun_curve_quote": ({
                "source": "pumpfun_bonding_curve_onchain_rpc",
                "curve_address": row["curve_address"],
                "slot": row["curve_slot"],
                "quote_size_lamports": row["quote_size_lamports"],
                "buy_tokens_raw_gross": row["buy_tokens_raw_gross"],
                "sell_quote_lamports_gross": row["sell_quote_lamports_gross"],
                "buy_impact_pct_gross": row["buy_impact_pct_gross"],
                "sell_impact_pct_gross": row["sell_impact_pct_gross"],
                "provider_quorum": row["curve_provider_quorum"],
                "fee_schedule_complete": row["fee_schedule_complete"],
                "execution_ready": row["curve_execution_ready"],
                "observed_at_ms": row["curve_observed_at_ms"],
                "net_quote": _json_value(row["curve_net_quote_payload"]),
            } if row["curve_address"] else None),
            "pumpfun_pumpswap_quote": ({
                "source": "pumpfun_pumpswap_dual_rpc",
                "pool_address": row["pumpswap_pool_address"],
                "slot": row["pumpswap_slot"],
                "quote_input_raw": row["pumpswap_quote_input_raw"],
                "quote": _json_value(row["pumpswap_quote_payload"]),
                "fee_provenance": _json_value(row["pumpswap_fee_provenance"]),
                "observed_at_ms": row["pumpswap_observed_at_ms"],
                "execution_ready": False,
            } if row["pumpswap_pool_address"] else None),
        } for row in rows],
    })


async def internal_local_execution_evidence(request: web.Request) -> web.Response:
    """Return only complete, reconciled localnet BUY/SELL pairs for one PAPER account."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.query.get("account_id", ""))
        limit = max(1, min(int(request.query.get("limit", "10")), 10))
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="invalid_local_execution_evidence_account_or_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """WITH paired AS (
                 SELECT regexp_replace(idempotency_key, ':(buy|sell)$', '') AS round_trip_id,
                        count(*) FILTER (WHERE leg='buy') AS buy_count,
                        count(*) FILTER (WHERE leg='sell') AS sell_count,
                        max(reconciled_at) AS reconciled_at
                 FROM paper_local_executions
                 WHERE cluster='localnet' AND status='reconciled'
                   AND signature IS NOT NULL AND reconciled_at IS NOT NULL
                   AND request_evidence->>'paper_account_id'=$1
                 GROUP BY regexp_replace(idempotency_key, ':(buy|sell)$', '')
                 HAVING count(*) FILTER (WHERE leg='buy')=1
                    AND count(*) FILTER (WHERE leg='sell')=1
                 ORDER BY max(reconciled_at) DESC
                 LIMIT $2
               )
               SELECT e.execution_id::text AS execution_id,e.idempotency_key,
                      e.mint,e.quote_mint,e.leg,e.status,e.signature,
                      e.final_evidence,e.request_evidence
               FROM paper_local_executions e
               JOIN paired p
                 ON regexp_replace(e.idempotency_key, ':(buy|sell)$', '')=p.round_trip_id
               WHERE e.cluster='localnet' AND e.status='reconciled'
                 AND e.request_evidence->>'paper_account_id'=$1
                 AND NOT (
                   EXISTS (SELECT 1 FROM paper_order_requests b
                           WHERE b.account_id=$1::uuid
                             AND b.idempotency_key=p.round_trip_id || ':buy'
                             AND b.status='filled')
                   AND
                   EXISTS (SELECT 1 FROM paper_order_requests x
                           WHERE x.account_id=$1::uuid
                             AND x.idempotency_key=p.round_trip_id || ':sell'
                             AND x.status='filled')
                 )
               ORDER BY p.reconciled_at,e.leg""",
            str(account_id), limit,
        )
    items = []
    for row in rows:
        final_evidence = _json_value(row["final_evidence"])
        request_evidence = _json_value(row["request_evidence"])
        if not isinstance(final_evidence, dict) or not isinstance(request_evidence, dict):
            continue
        envelope = request_evidence.get("strategy_input_envelope")
        digest = request_evidence.get("decision_digest")
        if not isinstance(envelope, str) or not isinstance(digest, str):
            continue
        items.append({
            "execution_id": row["execution_id"],
            "idempotency_key": row["idempotency_key"],
            "mint": row["mint"], "quote_mint": row["quote_mint"],
            "leg": row["leg"], "status": row["status"],
            "signature": row["signature"], "decision_digest": digest,
            "strategy_input_envelope": envelope,
            "final_evidence": final_evidence,
        })
    return web.json_response({
        "source": "postgresql_reconciled_localnet_execution_journal",
        "cluster": "localnet", "items": items,
    })


async def internal_strategy_health(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_strategy_health_account")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchrow(
            """SELECT CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'degraded' ELSE strategy_health_status END AS strategy_health_status,
                      strategy_health_updated_at,
                      CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'strategy_health_monitor_stale' ELSE strategy_health_reason END AS strategy_health_reason,
                      entries_frozen
               FROM paper_accounts WHERE account_id=$1""",
            account_id,
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        report = await conn.fetchrow(
            """SELECT status,recent_trade_count,baseline_trade_count,
                      recent_mean_return::text,baseline_mean_return::text,
                      recent_profit_factor::text,baseline_profit_factor::text,
                      recent_win_rate::text,recent_mean_profit_score::text,
                      recent_max_drawdown::text,shadow_5m_count,shadow_5m_mean_return::text,
                      shadow_15m_count,shadow_15m_mean_return::text,recommended_action,reasons,
                      (EXTRACT(EPOCH FROM evaluated_at)*1000)::BIGINT AS evaluated_at_ms
               FROM paper_strategy_health_reports
               WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
            account_id,
        )
    return web.json_response({
        "account_id": str(account_id),
        "status": account["strategy_health_status"],
        "entries_frozen": account["entries_frozen"],
        "updated_at": _json_time(account["strategy_health_updated_at"]),
        "reason": account["strategy_health_reason"],
        "report": dict(report) if report else None,
    })


async def internal_paper_trade_scores(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        offset = int(request.query.get("offset", "0"))
        limit = int(request.query.get("limit", "500"))
        if offset < 0 or not 1 <= limit <= 1000:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_trade_score_pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        rows = await conn.fetch(
            """SELECT position_id,net_pnl_sol::text,entry_notional_sol::text,
                      net_return_fraction::text,profit_score,grade,scoring_version,
                      onchain_evidence,(EXTRACT(EPOCH FROM closed_at)*1000)::BIGINT AS closed_at_ms
               FROM paper_trade_scores WHERE account_id=$1
               ORDER BY closed_at,position_id OFFSET $2 LIMIT $3""",
            account_id, offset, limit,
        )
        total = await conn.fetchval(
            "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1", account_id
        )
    return web.json_response({
        "reconciliation": "passed",
        "source": "postgresql_reconciled_paper_trade_scores",
        "scoring_version": "profit-score-v1",
        "offset": offset, "limit": limit, "total": total,
        "has_more": offset + len(rows) < total,
        "scores": [{
            "position_id": row["position_id"],
            "net_pnl_sol": row["net_pnl_sol"],
            "entry_notional_sol": row["entry_notional_sol"],
            "net_return_fraction": row["net_return_fraction"],
            "profit_score": row["profit_score"],
            "grade": row["grade"],
            "scoring_version": row["scoring_version"],
            "onchain_evidence": row["onchain_evidence"],
            "closed_at_ms": row["closed_at_ms"],
        } for row in rows],
    })


async def create_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    body = await _body(request)
    mode = body.get("mode")
    build_version = body.get("build_version", "unknown")
    if not isinstance(mode, str) or mode not in {"synthetic", "paper_replay", "live_observation"}:
        raise web.HTTPBadRequest(text="invalid lab mode")
    if not isinstance(build_version, str) or not 1 <= len(build_version) <= 64:
        raise web.HTTPBadRequest(text="invalid build_version")
    if body.get("consented_to_share") is not True:
        raise web.HTTPForbidden(text="explicit telemetry consent is required")
    session_id = uuid.uuid4()
    async with request.app[POOL_KEY].acquire() as conn:
        await conn.execute(
            """INSERT INTO lab_sessions
               (session_id,app_instance_id,started_at,mode,build_version,consented_to_share)
               VALUES($1,$2,now(),$3,$4,TRUE)""",
            session_id, claims["sub"], mode, build_version,
        )
    return web.json_response({
        "session_id": str(session_id),
        "websocket_path": f"/v1/lab/sessions/{session_id}/ws",
        "consented_to_share": True,
    }, status=201)


async def _owned_lab_session(pool, session_id: uuid.UUID, device_id: str):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            """SELECT session_id,app_instance_id,consented_to_share,ended_at
               FROM lab_sessions WHERE session_id=$1""", session_id
        )



async def _close_lab_session(pool, session_id: uuid.UUID, device_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2""",
            session_id, device_id,
        )


async def lab_events_socket(request: web.Request) -> web.StreamResponse:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    session = await _owned_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
    if (session is None or session["app_instance_id"] != claims["sub"]
            or not session["consented_to_share"] or session["ended_at"] is not None):
        raise web.HTTPForbidden(text="session unavailable or consent not active")
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=64 * 1024, autoping=True)
    await ws.prepare(request)
    try:
        while not ws.closed:
            try:
                message = await asyncio.wait_for(
                    ws.receive(), timeout=LAB_AUTH_RECHECK_SECONDS
                )
            except asyncio.TimeoutError:
                try:
                    await authenticate(request, "lab:write")
                except web.HTTPException:
                    await ws.send_json({"type": "error", "error": "session_auth_expired"})
                    await ws.close(code=1008, message=b"session authentication expired")
                    break
                continue
            if message.type in {WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING}:
                break
            if message.type == WSMsgType.TEXT:
                try:
                    try:
                        await authenticate(request, "lab:write")
                    except web.HTTPException:
                        await ws.send_json({"type": "error", "error": "session_auth_expired"})
                        await ws.close(code=1008, message=b"session authentication expired")
                        break
                    raw = json.loads(message.data)
                    if not isinstance(raw, dict):
                        raise ValueError("event message must be a JSON object")
                    event = validate_lab_event(raw)
                    async with request.app[POOL_KEY].acquire() as conn:
                        async with conn.transaction():
                            locked = await conn.fetchrow(
                                """SELECT ended_at,consented_to_share FROM lab_sessions
                                   WHERE session_id=$1 FOR UPDATE""", session_id
                            )
                            if locked is None or locked["ended_at"] is not None or not locked["consented_to_share"]:
                                await ws.send_json({"type": "error", "error": "session_closed"})
                                await ws.close()
                                break
                            last_sequence = await conn.fetchval(
                                "SELECT COALESCE(MAX(sequence_no),-1) FROM lab_events WHERE session_id=$1",
                                session_id,
                            )
                            sequence = event["sequence_no"]
                            if sequence <= last_sequence:
                                exists = await conn.fetchval(
                                    "SELECT EXISTS(SELECT 1 FROM lab_events WHERE session_id=$1 AND sequence_no=$2)",
                                    session_id, sequence,
                                )
                                if exists:
                                    await ws.send_json({"type": "ack", "sequence_no": sequence, "status": "duplicate"})
                                    continue
                                await ws.send_json({"type": "error", "error": "sequence_conflict"})
                                continue
                            if sequence != last_sequence + 1:
                                await ws.send_json({
                                    "type": "error", "error": "sequence_gap",
                                    "expected_sequence_no": last_sequence + 1,
                                })
                                continue
                            await conn.execute(
                                """INSERT INTO lab_events
                                   (session_id,sequence_no,event_type,occurred_at,scenario,payload)
                                   VALUES($1,$2,$3,$4,$5,$6::jsonb)""",
                                session_id, sequence, event["event_type"],
                                event["occurred_at"], event["scenario"],
                                json.dumps(event["payload"]),
                            )
                            if event["event_type"] == "session_ended":
                                await conn.execute(
                                    "UPDATE lab_sessions SET ended_at=now() WHERE session_id=$1",
                                    session_id,
                                )
                    await ws.send_json({"type": "ack", "sequence_no": event["sequence_no"], "status": "stored"})
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    await ws.send_json({"type": "error", "error": str(exc)[:160]})
            elif message.type == WSMsgType.ERROR:
                break
    finally:
        # The HTTP server may cancel this handler as the peer disconnects. Run
        # cleanup in its own task and shield it so cancellation cannot interrupt
        # the database update halfway through.
        cleanup_task = asyncio.create_task(
            _close_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
        )
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            try:
                await cleanup_task
            finally:
                raise
    return ws



async def end_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    async with request.app[POOL_KEY].acquire() as conn:
        result = await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2 AND consented_to_share=TRUE""",
            session_id, claims["sub"],
        )
    return web.json_response({"ended": result.endswith(" 1")})


async def list_lab_events(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:read")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
        after = int(request.query.get("after_sequence", "-1"))
        limit = max(1, min(int(request.query.get("limit", "200")), MAX_LAB_PAGE))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid session or pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        session = await conn.fetchrow(
            "SELECT app_instance_id,consented_to_share FROM lab_sessions WHERE session_id=$1",
            session_id,
        )
        if session is None or session["app_instance_id"] != claims["sub"] or not session["consented_to_share"]:
            raise web.HTTPNotFound(text="lab session not found")
        rows = await conn.fetch(
            """SELECT sequence_no,event_type,occurred_at,received_at,scenario,payload
               FROM lab_events WHERE session_id=$1 AND sequence_no>$2
               ORDER BY sequence_no LIMIT $3""",
            session_id, after, limit,
        )
    return web.json_response({"events": [{
        "sequence_no": row["sequence_no"], "event_type": row["event_type"],
        "occurred_at": _json_time(row["occurred_at"]),
        "received_at": _json_time(row["received_at"]),
        "scenario": row["scenario"], "payload": (json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]),
    } for row in rows]})


async def internal_devnet_pump_plan(request: web.Request) -> web.Response:
    """HMAC-authenticated unsigned-only Pump/PumpSwap Devnet plan compiler.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    required = {"request", "accounts", "account_evidence", "venue", "leg", "recent_blockhash"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_shape")
    if (not isinstance(body["request"], dict) or not isinstance(body["accounts"], dict)
            or not isinstance(body["account_evidence"], dict)
            or not isinstance(body["venue"], str) or not isinstance(body["leg"], str)
            or not isinstance(body["recent_blockhash"], str)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise web.HTTPServiceUnavailable(text="devnet_pump_cluster_not_approved")
    from .devnet_pump_runner import build_unsigned_devnet_pump_plan
    try:
        result = build_unsigned_devnet_pump_plan(
            request=body["request"], accounts=body["accounts"],
            account_evidence=body["account_evidence"], venue=body["venue"],
            leg=body["leg"], recent_blockhash=body["recent_blockhash"],
        )
    except (ValueError, KeyError) as exc:
        raise web.HTTPBadRequest(text=str(exc)) from None
    return web.json_response(result)


async def internal_devnet_pump_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Pump/PumpSwap Devnet runner.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_pump_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    from .devnet_pump_runner import execute_devnet_pump_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_pump_swap(
            conn, request=body["request"], unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id, rpc_a=rpc_a, rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_pump_recover(request: web.Request) -> web.Response:
    """Read-only Pump Devnet journal/RPC recovery; it never signs or broadcasts.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_pump_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_pump_execution_id_invalid") from None
    from .devnet_pump_runner import recover_devnet_pump_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_pump_execution(conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b)
    return web.json_response(result)


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_types")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_orca_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    from .devnet_orca_runner import execute_devnet_orca_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_orca_swap(
            conn,
            request=body["request"],
            unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id,
            rpc_a=rpc_a,
            rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_orca_recover(request: web.Request) -> web.Response:
    """Read-only journal/RPC recovery; it never broadcasts or signs.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_orca_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_orca_execution_id_invalid") from None
    from .devnet_orca_runner import recover_devnet_orca_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_orca_execution(
            conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b,
        )
    return web.json_response(result)


def _validate_internal_secrets(
    internal_paper_secret: str, internal_devnet_secret: str, internal_live_secret: str,
) -> None:
    """Fail startup when internal HMAC secrets are weak or shared (audit §6 F3).

    Each configured secret must be at least 32 bytes, and no two configured
    secrets may be equal: a leak of the PAPER secret must not authenticate
    Devnet or LIVE requests. Unset secrets stay disabled (their routes answer
    503) rather than falling back to another secret.
    """
    configured = [
        ("PUMPPILOT_INTERNAL_PAPER_SECRET", internal_paper_secret),
        ("PUMPPILOT_INTERNAL_DEVNET_SECRET", internal_devnet_secret),
        ("PUMPPILOT_INTERNAL_LIVE_SECRET", internal_live_secret),
    ]
    present = [(name, value) for name, value in configured if value]
    for name, value in present:
        if len(value.encode("utf-8")) < 32:
            raise ValueError(f"{name} must contain at least 32 bytes")
    seen: dict[str, str] = {}
    for name, value in present:
        if value in seen:
            raise ValueError(
                f"{name} must differ from {seen[value]}: internal HMAC secrets "
                "must be independent per execution surface"
            )
        seen[value] = name


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
    internal_devnet_secret: str = "", internal_live_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    _validate_internal_secrets(
        internal_paper_secret, internal_devnet_secret, internal_live_secret,
    )
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[INTERNAL_DEVNET_SECRET_KEY] = internal_devnet_secret
    app[INTERNAL_LIVE_SECRET_KEY] = internal_live_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app[EVIDENCE_DB_SLOTS_KEY] = asyncio.Semaphore(EVIDENCE_DB_SLOTS)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
    app.router.add_post("/v1/paper/control", paper_runtime_control)
    app.router.add_post("/v1/runtime/first-open", runtime_first_open)
    app.router.add_get("/internal/v1/runtime/calibration", internal_runtime_calibration_status)
    app.router.add_get("/v1/wallet/turnkey/status", turnkey_wallet_status)
    app.router.add_post("/v1/assistant/chat", assistant_chat)
    app.router.add_post("/v1/device/pair", pair_device)
    app.router.add_post("/v1/device/refresh", refresh_device)
    app.router.add_post("/v1/device/revoke", revoke_device)
    app.router.add_get("/v1/graph/cursor", graph_cursor)
    app.router.add_get("/v1/graph/neighborhood", graph_neighborhood)
    app.router.add_get("/v1/wallet/balance-ledger", wallet_balance_ledger)
    app.router.add_get("/v1/wallet/funding-paths", wallet_funding_paths)
    app.router.add_get("/v1/market/flow", market_flow_observation)
    app.router.add_get("/internal/v1/market/{mint}/context", internal_market_context)
    app.router.add_get("/internal/v1/market/{mint}/capital-flows", internal_capital_flows)
    app.router.add_get("/internal/v1/wallet/{wallet}/capital-rotation", internal_wallet_capital_rotation)
    app.router.add_get("/internal/v1/market/{mint}/ohlcv", internal_ohlcv_candles)
    app.router.add_get("/internal/v1/market/{mint}/strategy-input-evidence", internal_strategy_input_evidence)
    app.router.add_get("/internal/v1/market/{mint}/paper-round-trip-quote", internal_paper_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-curve-round-trip-quote", internal_paper_curve_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/pump/plan", internal_devnet_pump_plan)
    app.router.add_post("/internal/v1/devnet/pump/swap", internal_devnet_pump_swap)
    app.router.add_post("/internal/v1/devnet/pump/executions/{execution_id}/recover", internal_devnet_pump_recover)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/runtime-heartbeat", internal_paper_runtime_heartbeat)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/localnet-candidate-intent", internal_paper_localnet_candidate_intent)
    app.router.add_get("/internal/v1/paper/candidate-diagnostics", internal_paper_candidate_diagnostics)
    app.router.add_get("/internal/v1/paper/latency-diagnostics", internal_paper_latency_diagnostics)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/quant-research-evidence", internal_paper_quant_research_evidence)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/exit-reliability", internal_paper_exit_reliability)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/learner-snapshot", internal_paper_learner_snapshot)
    app.router.add_post("/internal/v1/paper/learner-snapshot", internal_paper_learner_snapshot_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/runtime/trade-events", internal_confirmed_trade_events)
    app.router.add_post("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_ingest)
    app.router.add_get("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/read", internal_trade_event_mirror_state_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/invalidate", internal_trade_event_mirror_state_invalidate)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/exit-engine-state", internal_paper_exit_engine_state)
    app.router.add_post("/internal/v1/paper/exit-engine-state", internal_paper_exit_engine_state_update)
    app.router.add_post("/internal/v1/paper/exit-intents", internal_paper_exit_intent_create)
    app.router.add_post("/internal/v1/paper/exit-intents/advance", internal_paper_exit_intent_advance)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/exit-intents/open", internal_paper_exit_intents_open)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/internal/v1/paper/entry-freeze", internal_paper_entry_freeze)
    app.router.add_post("/internal/v1/live/kill-switch/engage", internal_live_kill_switch_engage)
    app.router.add_post("/internal/v1/live/kill-switch/release", internal_live_kill_switch_release)
    app.router.add_get("/internal/v1/live/kill-switch/status", internal_live_kill_switch_status)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


def api_bind_host() -> str:
    """Bind host for a bare ``python -m collector.api`` run.

    Audit §6 F8: the default is loopback-only. Inside Docker Compose the
    service sets COLLECTOR_API_HOST=0.0.0.0 explicitly because the
    paper-runtime and localnet containers reach the API over the Docker
    network; the host port mapping stays loopback-only (see
    deployment/docker-compose.yml).
    """
    return os.getenv("COLLECTOR_API_HOST", "127.0.0.1").strip() or "127.0.0.1"


async def main() -> None:
    from .database_url_guard import validated_database_url
    from .turnkey_signer import describe_turnkey_credential_exposure

    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    internal_devnet_secret = os.getenv("PUMPPILOT_INTERNAL_DEVNET_SECRET", "")
    internal_live_secret = os.getenv("PUMPPILOT_INTERNAL_LIVE_SECRET", "")
    # The api spends the same providers' free-tier budget as the
    # collector (fresh decision-boundary quotes): validate the shared
    # COLLECTOR_RPC_* pacing config and claim global PostgreSQL slots
    # (migration 144) instead of pacing per process.
    validate_provider_rate_limit_config()
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    configure_global_rpc_pacing_pool(pool)
    app = create_app(
        pool, jwt_secret, internal_paper_secret,
        internal_devnet_secret, internal_live_secret,
    )
    # Audit §6 F5: Turnkey signing credentials live in this container. Flag
    # the exposure when they are configured but no Devnet signing path can
    # use them, so an operator notices credentials loaded without benefit.
    exposure = describe_turnkey_credential_exposure()
    if exposure["unused_signing_credential"]:
        LOG.warning(
            "turnkey signing credentials are configured but no Devnet signing "
            "path is enabled; remove TURNKEY_API_PRIVATE_KEY from this "
            "container or enable the intended Devnet runner"
        )

    async def close_pool(_app):
        configure_global_rpc_pacing_pool(None)
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    host = api_bind_host()
    if host == "0.0.0.0":
        LOG.warning(
            "collector api binding 0.0.0.0: reachable on all container "
            "interfaces; host exposure must stay loopback-only"
        )
    site = web.TCPSite(
        runner, host=host,
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())

                             THEN (d.evidence->'adaptive_edge'->>'regime')::INTEGER END AS regime,
                        CASE WHEN d.evidence->'adaptive_edge'->>'setup' ~ '^[0-9]{1,5}
    """Return the latest durable learner snapshot for the account (D6).

    The runtime loads this on startup instead of replaying the whole
    closed-trade history, then catches up from ``last_edge_outcome_id``
    with the keyset edge-history refresh. A missing row is a 404, never
    an empty snapshot: the caller falls back to the full replay.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_account")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        row = await conn.fetchrow(
            """SELECT snapshot,last_edge_outcome_id,recorded_count,updated_at
               FROM paper_learner_snapshots WHERE account_id=$1""",
            account_id,
        )
    if row is None:
        raise web.HTTPNotFound(text="learner_snapshot_not_found")
    snapshot = row["snapshot"]
    if not isinstance(snapshot, str):
        snapshot = json.dumps(snapshot)
    return web.json_response({
        "version": 1,
        "snapshot_json": snapshot,
        "last_edge_outcome_id": row["last_edge_outcome_id"],
        "recorded_count": row["recorded_count"],
        "updated_at": _json_time(row["updated_at"]),
    })


async def internal_paper_learner_snapshot_update(request: web.Request) -> web.Response:
    """Persist the versioned learner snapshot for the account (D6).

    The document is re-validated fail-closed before storage; a later
    snapshot overwrites the row. The write is idempotent for an
    identical document. This only ever stores learner state the runtime
    built from reconciled closed trades; it invents no edge, fill or
    outcome and never touches LIVE state.
    """
    body = await _internal_json_body(request)
    if set(body) != {"account_id", "snapshot_json"}:
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_fields")
    try:
        if not isinstance(body["account_id"], str) or not isinstance(body["snapshot_json"], str):
            raise ValueError()
        account_id = uuid.UUID(body["account_id"])
        snapshot_json = body["snapshot_json"]
        if not 1 <= len(snapshot_json) <= MAX_LEARNER_SNAPSHOT_BYTES:
            raise ValueError()
        document = json.loads(snapshot_json)
        validated = validate_learner_snapshot(document)
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        await conn.execute(
            """INSERT INTO paper_learner_snapshots
               (account_id,version,snapshot,last_edge_outcome_id,recorded_count,updated_at)
               VALUES($1,1,$2::jsonb,$3,$4,now())
               ON CONFLICT(account_id) DO UPDATE SET
                 version=EXCLUDED.version, snapshot=EXCLUDED.snapshot,
                 last_edge_outcome_id=EXCLUDED.last_edge_outcome_id,
                 recorded_count=EXCLUDED.recorded_count, updated_at=now()""",
            account_id, snapshot_json,
            validated["last_edge_outcome_id"], validated["recorded_count"],
        )
    return web.json_response({
        "persisted": True,
        "recorded_count": validated["recorded_count"],
        "last_edge_outcome_id": validated["last_edge_outcome_id"],
    })


async def _runtime_calibration_status(conn, *, start_if_missing: bool = False, pool=None) -> dict:
    if start_if_missing:
        await conn.execute(
            """INSERT INTO runtime_learning_calibration(id,started_at)
               VALUES(1,now()) ON CONFLICT(id) DO NOTHING"""
        )
    config = await conn.fetchrow(
        """SELECT started_at,min_duration_seconds,required_decoded_events,
                  required_graph_edges,required_curve_quotes,required_market_snapshots,
                  completed_at
           FROM runtime_learning_calibration WHERE id=1"""
    )
    if config is None:
        return {
            "started": False, "ready": False, "remaining_seconds": 86400,
            "reason": "awaiting_first_app_open",
            "counts": {"decoded_events": 0, "graph_edges": 0,
                       "curve_quotes": 0, "market_snapshots": 0},
            "requirements": {"duration_seconds": 86400, "decoded_events": 5000,
                             "graph_edges": 500, "curve_quotes": 500,
                             "market_snapshots": 100},
        }
    provider_ids = configured_provider_ids()
    if len(provider_ids) != 2:
        # Do not scan decoded history with an empty provider filter. The API
        # process must be given the same stable provider IDs as the collector.
        return unavailable_calibration(
            "configured_provider_pair_missing",
            started=True, started_at=_json_time(config["started_at"]),
        )
    # Once calibration has completed, the duration and evidence counts are
    # proven historical facts recorded by completed_at; re-proving them on
    # every poll only burns the 3 s probe budget against live evidence
    # traffic and made ready oscillate false under load (2026-12-17) even
    # though nothing about the proof had changed. The live gate that must
    # be re-evaluated every poll is dual-feed health, checked below.
    # Counts are reported at their requirements: that is exactly what
    # completion proved, never an estimate of current table contents.
    if config["completed_at"] is not None:
        counts = {
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        }
    else:
        counts_started = time.monotonic()
        try:
            counts = await fetch_calibration_counts(
                conn, config["started_at"], provider_ids,
                decoded_cap=int(config["required_decoded_events"]) + 1,
                graph_cap=int(config["required_graph_edges"]) + 1,
                curve_cap=int(config["required_curve_quotes"]) + 1,
                market_cap=int(config["required_market_snapshots"]) + 1,
                pool=pool,
            )
        except (asyncio.TimeoutError, asyncpg.QueryCanceledError) as exc:
            LOG.warning(
                "calibration_counts_unavailable error=%s elapsed_ms=%d",
                type(exc).__name__,
                int((time.monotonic() - counts_started) * 1000),
            )
            counts = None
        if counts is None:
            LOG.warning(
                "calibration_counts_unprovable elapsed_ms=%d",
                int((time.monotonic() - counts_started) * 1000),
            )
            return unavailable_calibration(
                "calibration_counts_unavailable",
                started=True, started_at=_json_time(config["started_at"]),
            )
    provider_feeds = await conn.fetch(
        """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
           FROM collector_feeds
           WHERE enabled=TRUE AND provider_id=ANY($1::text[])
           ORDER BY provider_id""",
        list(provider_ids),
    ) if provider_ids else []
    calibration_now = datetime.now(timezone.utc)
    # Healthy count reflects pair slot dispersion (2026-12-19):
    # the old per-row sum reported 2 healthy feeds for two fresh
    # heartbeats >32 slots apart, a pair provider_pair_healthy
    # rightly rejects. healthy_provider_ids is the single
    # definition (fresh + connected + dispersion-bounded).
    healthy_feeds = len(healthy_provider_ids(
        provider_feeds, provider_ids, now=calibration_now,
        max_age_seconds=30))
    slot_dispersion = pair_slot_dispersion(provider_feeds, provider_ids)
    heartbeat_ages = {
        row["provider_id"]: (
            round((calibration_now
                   - row["last_heartbeat_at"]).total_seconds(), 1)
            if row["last_heartbeat_at"] is not None else None)
        for row in provider_feeds
    }
    dual_feeds_healthy = provider_pair_healthy(
        provider_feeds, provider_ids, now=calibration_now, max_age_seconds=30
    )
    elapsed = max(0, int((calibration_now-config["started_at"]).total_seconds()))
    remaining = max(0, int(config["min_duration_seconds"])-elapsed)
    checks = {
        "duration": remaining == 0,
        "decoded_events": int(counts["decoded_events"]) >= int(config["required_decoded_events"]),
        "graph_edges": int(counts["graph_edges"]) >= int(config["required_graph_edges"]),
        "curve_quotes": int(counts["curve_quotes"]) >= int(config["required_curve_quotes"]),
        "market_snapshots": int(counts["market_snapshots"]) >= int(config["required_market_snapshots"]),
        "dual_feeds_healthy": dual_feeds_healthy,
    }
    ready = all(checks.values())
    reasons = [name for name, passed in checks.items() if not passed]
    if not ready:
        LOG.warning(
            "learning_calibration_not_ready reasons=%s healthy_feeds=%d "
            "slot_dispersion=%s heartbeat_ages=%s counts=%s",
            ",".join(reasons), healthy_feeds, slot_dispersion,
            heartbeat_ages, counts,
        )
    if config["completed_at"] is not None:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
        return {
            "started": True, "ready": ready, "calibration_complete": True,
            "started_at": _json_time(config["started_at"]),
            "elapsed_seconds": elapsed, "remaining_seconds": remaining,
            "completed_at": _json_time(config["completed_at"]),
            "counts": {key: int(counts[key] or 0) for key in
                       ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
            "requirements": {
                "duration_seconds": int(config["min_duration_seconds"]),
                "decoded_events": int(config["required_decoded_events"]),
                "graph_edges": int(config["required_graph_edges"]),
                "curve_quotes": int(config["required_curve_quotes"]),
                "market_snapshots": int(config["required_market_snapshots"]),
            },
            "checks": checks, "blocking_reasons": reasons,
            "healthy_solana_providers": healthy_feeds,
        }
    if ready and config["completed_at"] is None:
        await conn.execute(
            """UPDATE runtime_learning_calibration SET completed_at=now(),
                      last_evaluated_at=now() WHERE id=1 AND completed_at IS NULL"""
        )
    else:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
    return {
        "started": True, "ready": ready, "calibration_complete": ready,
        "started_at": _json_time(config["started_at"]),
        "elapsed_seconds": elapsed, "remaining_seconds": remaining,
        "completed_at": _json_time(config["completed_at"]) if config["completed_at"] else (_json_time(datetime.now(timezone.utc)) if ready else None),
        "counts": {key: int(counts[key] or 0) for key in
                   ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
        "requirements": {
            "duration_seconds": int(config["min_duration_seconds"]),
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        },
        "checks": checks, "blocking_reasons": reasons,
        "healthy_solana_providers": healthy_feeds,
    }


async def paper_runtime_control(request: web.Request) -> web.Response:
    """Authenticated, audited PAPER account pause/resume; never controls LIVE or process lifecycle."""
    await authenticate(request, "strategy:control")
    try:
        body = await request.json()
        if not isinstance(body, dict) or set(body) != {"account_id", "action", "reason"}:
            raise ValueError("invalid_control_fields")
        account_id = uuid.UUID(body["account_id"])
        action = body["action"]
        reason = body["reason"]
        if action not in {"pause", "resume"}:
            raise ValueError("invalid_control_action")
        if (not isinstance(reason, str) or not 8 <= len(reason) <= 160
                or any(ch in reason for ch in "\r\n")):
            raise ValueError("control_reason_required")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_paper_control_request") from None

    pool = request.app[POOL_KEY]
    if action == "pause":
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """SELECT account_mode,paused,entries_frozen,entry_freeze_cause
                       FROM paper_accounts WHERE account_id=$1 FOR UPDATE""",
                    account_id,
                )
                if row is None:
                    raise web.HTTPNotFound(text="paper_account_not_found")
                if row["account_mode"] not in {"research", "validated"}:
                    raise web.HTTPConflict(text="paper_account_mode_required")
                if row["paused"]:
                    status = "already_paused"
                else:
                    await conn.execute(
                        """UPDATE paper_accounts
                           SET paused=TRUE,entries_frozen=TRUE,
                               entry_freeze_cause=CASE
                                 WHEN entry_freeze_cause='risk_limit' THEN 'risk_limit'
                                 ELSE 'integrity' END
                           WHERE account_id=$1""",
                        account_id,
                    )
                    await conn.execute(
                        """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                           VALUES($1,'operator_pause',$2)""",
                        account_id, reason,
                    )
                    status = "paused"
    else:
        # Resume is deliberately delegated to the existing audited recovery
        # path: configured dual-provider quorum must be healthy, LIVE must be
        # disabled, integrity freezes need an explicit reason, and risk-limit
        # freezes require the separate reconciled risk-review workflow.
        from .paper_account_unpause import unpause_account
        try:
            result = await unpause_account(pool, account_id, reason)
        except ValueError as exc:
            code = str(exc)
            raise web.HTTPConflict(text=code[:160]) from None
        status = result["status"]

    async with pool.acquire() as conn:
        account = await conn.fetchrow(
            "SELECT account_mode,paused,entries_frozen,entry_freeze_cause FROM paper_accounts WHERE account_id=$1",
            account_id,
        )
        snapshot = await _paper_account_summary(conn, account_id)
    return web.json_response({
        "status": status,
        "account_id": str(account_id),
        "account_mode": account["account_mode"],
        "paused": bool(account["paused"]),
        "entries_frozen": bool(account["entries_frozen"]),
        "entry_freeze_cause": account["entry_freeze_cause"],
        "paper_account": snapshot,
        "execution_mode": "paper_only",
        "live_enabled": False,
    })


async def runtime_first_open(request: web.Request) -> web.Response:
    await authenticate(request, "strategy:read")
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, start_if_missing=True)
    return web.json_response(status)


async def internal_runtime_calibration_status(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, pool=request.app[POOL_KEY])
        status["calibration_mode"] = await _calibration_mode_status(conn)
    return web.json_response(status)


async def _calibration_mode_status(conn) -> dict:
    """Effective calibration-mode state for the runtime calibration payload.

    Fail-closed: a missing table or row reports the mode as disabled; the
    daemon only ever enters through an enabled row. The numbers are the
    ledger's own counters, read here for the daemon's pre-check; the
    authoritative enforcement lives in ``paper_ledger.record_entry``.
    """
    try:
        row = await conn.fetchrow(
            """SELECT enabled,enabled_at,enabled_by,enable_reason,expires_at,
                      max_trades,trades_opened,max_notional_sol,notional_opened_sol,
                      max_loss_sol,realized_loss_sol,disabled_at,disabled_reason
               FROM paper_calibration_mode WHERE id=1"""
        )
    except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError):
        return {"enabled": False, "reason": "calibration_mode_schema_missing"}
    if row is None:
        return {"enabled": False, "reason": "calibration_mode_row_missing"}
    now = datetime.now(timezone.utc)
    return {
        "enabled": calibration_mode_is_active(row, now=now),
        "enabled_at": _json_time(row["enabled_at"]),
        "expires_at": _json_time(row["expires_at"]),
        "enabled_by": row["enabled_by"],
        "enable_reason": row["enable_reason"],
        "max_trades": int(row["max_trades"]),
        "trades_opened": int(row["trades_opened"]),
        "max_notional_sol": float(row["max_notional_sol"]),
        "notional_opened_sol": float(row["notional_opened_sol"]),
        "max_loss_sol": float(row["max_loss_sol"]),
        "realized_loss_sol": float(row["realized_loss_sol"]),
        "disabled_at": _json_time(row["disabled_at"]),
        "disabled_reason": row["disabled_reason"],
    }

# Account risk is identical for every candidate of an account in a daemon
# cycle, yet recovery re-reads every position, fill and order key per mint
# (186 ms in the 2026-12-16 slow-section log, second only to candles).
# Coalesce concurrent reads per account and cache briefly like the cohort:
# 30 s of staleness cannot authorize anything the uncached read would not,
# because record_entry re-checks paused/frozen/max-open-positions and the
# calibration budgets atomically at the ledger. Failures are never cached.
_ACCOUNT_RISK_CACHE_TTL_SECONDS = 30.0
_account_risk_cache: dict = {}
_account_risk_inflight: dict = {}


async def _account_risk_snapshot(pool, account_id):
    """Recovered PAPER account risk for the envelope; (data, missing_reason)."""
    now = time.monotonic()
    cached = _account_risk_cache.get(account_id)
    if cached is not None and now - cached[0] < _ACCOUNT_RISK_CACHE_TTL_SECONDS:
        return cached[1]
    inflight = _account_risk_inflight.get(account_id)
    if inflight is not None:
        return await inflight
    task = asyncio.ensure_future(_account_risk_snapshot_uncached(pool, account_id))
    _account_risk_inflight[account_id] = task
    try:
        result = await task
    finally:
        _account_risk_inflight.pop(account_id, None)
    if result[0] is not None:
        _account_risk_cache[account_id] = (time.monotonic(), result)
    return result


async def _account_risk_snapshot_uncached(pool, account_id):
    try:
        recovered_account = await recover_account_snapshot(pool, account_id)
        recovered_risk = recovered_account["risk"]
        recovered_policy = recovered_account["account"]
        equity = Decimal(recovered_risk["equity_realized_only_sol"])
        daily_pnl = Decimal(recovered_risk["daily_realized_pnl_24h_sol"])
        if not equity.is_finite() or equity <= 0:
            raise ValueError("paper_account_equity_not_positive")
        max_position = equity * Decimal(recovered_policy["max_single_position_fraction"])
        max_exposure = equity * Decimal(recovered_policy["max_aggregate_exposure_fraction"])
        daily_loss_fraction = max(Decimal(0), -daily_pnl / equity)
        account_risk_data = {
            "account_id": recovered_account["account"]["account_id"],
            "account_mode": recovered_account["account"]["account_mode"],
            "paused": recovered_account["account"]["paused"],
            "entries_frozen": recovered_account["account"]["entries_frozen"],
            "reconciliation": recovered_account["reconciliation"],
            "source": recovered_account["source"],
            **recovered_risk,
            "equity_sol": str(equity),
            "risk_fraction": recovered_risk["risk_fraction"],
            "stop_distance_fraction": recovered_risk["stop_distance_fraction"],
            "max_position_sol": str(max_position),
            "current_exposure_sol": recovered_risk["open_cost_basis_exposure_sol"],
            "max_exposure_sol": str(max_exposure),
            "daily_loss_fraction": str(daily_loss_fraction),
            "mark_to_market_available": False,
            "snapshot_scope": "fictitious_paper_account_only",
        }
        return account_risk_data, "mark_to_market_and_executable_exit_quote_unavailable"
    except (PaperLedgerCorruption, PaperAccountUnavailable, ValueError, InvalidOperation):
        return None, "paper_ledger_recovery_or_risk_policy_invalid"

# Singleflight for strategy-input envelopes (2026-12-19): two
# runtimes ask for the same hot mints in the same cycle and each
# assembly costs ~25 DB reads. Concurrent asks share one assembly;
# no TTL cache, so freshness semantics are exactly as before.
# Auth is verified per request before joining a flight.
_strategy_input_inflight: dict = {}


def _jupiter_quote_admissible(route_quote, now) -> tuple[bool, int | None]:
    """(admissible, age_ms) for a Jupiter route quote as execution venue.

    Single definition for the envelope venue selection and the
    sell-depth ladder prewarm intention: a fresh (<=120 s),
    fee-complete, positive-amount quote whose measured round-trip
    cost and impacts are inside the entry bars. A quote that fails
    here must not mask a complete curve/PumpSwap tuple, and must not
    spend ladder turns prewarming a venue that will not be selected.
    Thresholds are the existing entry bars, unchanged.
    """
    if route_quote is None:
        return False, None
    age_ms = max(0, int((now - route_quote["observed_at"]).total_seconds() * 1000))
    fresh = (
        age_ms <= 120_000
        and bool(route_quote["network_fees_complete"])
        and bool(route_quote["transfer_fee_complete"])
        and str(route_quote["buy_out_amount_raw"] or "0").isdigit()
        and int(route_quote["buy_out_amount_raw"] or 0) > 0
        and str(route_quote["sell_out_amount_raw"] or "0").isdigit()
        and int(route_quote["sell_out_amount_raw"] or 0) > 0
    )
    if not fresh:
        return False, age_ms
    cost = jupiter_round_trip_cost_fraction(route_quote)

    def _impact_ok(value, cap):
        try:
            value = float(value)
        except (TypeError, ValueError):
            return False
        return value == value and 0.0 <= value <= cap

    admissible = (
        cost is not None and cost <= 0.20
        and _impact_ok(route_quote["buy_price_impact_pct"], 3.0)
        and _impact_ok(route_quote["sell_price_impact_pct"], 5.0)
    )
    return admissible, age_ms


async def internal_strategy_input_evidence(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    account_id = request.query.get("account_id", "")
    key = (mint, account_id)
    inflight = _strategy_input_inflight.get(key)
    if inflight is not None:
        body = await asyncio.shield(inflight)
        return web.Response(body=body, content_type="application/json")
    future = asyncio.get_running_loop().create_future()
    _strategy_input_inflight[key] = future
    try:
        response = await _internal_strategy_input_evidence_uncached(
            request, authenticated=True)
        body = response.body
        if not future.done():
            future.set_result(body)
        return response
    except BaseException as exc:
        if not future.done():
            future.set_exception(exc)
            # Avoid unretrieved-exception noise when no waiter joined.
            future.exception()
        raise
    finally:
        _strategy_input_inflight.pop(key, None)


def launch_flow_sql() -> str:
    """Strategy-envelope demand query (batch 37, 2026-12-26).

    Built on the canonical demand_flow_ctes_sql chain shared
    verbatim with candidate_discovery.demand_flow_lateral_sql
    (router / hot-activity view), so the envelope the Rust gate
    judges and the shadow/router view cannot drift apart. This
    final SELECT only adds envelope telemetry (reconciled, raw
    and excluded counts, creator_sold_60s, demand_as_of_ms) on
    top of the same events CTE. Params: $1 mint, $2 creator,
    $3 provider id array.
    """
    return f"""{demand_flow_ctes_sql(
        "$1", "$2::text", "($3::text[])[1]", "($3::text[])[2]")}
               SELECT
                 COUNT(DISTINCT (e.signature,e.event_index,e.program_id))
                   AS reconciled_events_5m,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.observed_at >= now()-interval '30 seconds'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS organic_buyers_30s,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS unique_buyers_5m,
                 (SELECT known FROM related_known) AS demand_related_known,
                 -- Demand attribution funnel (batch 9): every dual
                 -- buyer is accounted raw -> excluded -> counted, so
                 -- a non-pass reads as market vs unmeasurable.
                 -- Telemetry only; gate counts above are unchanged.
                 (EXTRACT(EPOCH FROM now())*1000)::bigint
                   AS demand_as_of_ms,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought'
                     AND e.observed_at >= now()-interval '30 seconds')
                   AS raw_dual_buyers_30s,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought') AS raw_dual_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet=$2)
                   AS excluded_creator_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM related_actors))
                   AS excluded_related_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet NOT IN
                       (SELECT actor_wallet FROM related_actors)
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM wash))
                   AS excluded_wash_buyers_5m,
                 BOOL_OR(
                   e.relation='sold' AND e.actor_wallet=$2
                   AND e.observed_at >= now()-interval '60 seconds'
                 ) AS creator_sold_60s,
                 MAX(e.observed_at) AS latest_observed_at
               FROM events e"""


async def _internal_strategy_input_evidence_uncached(
        request: web.Request, *, authenticated: bool = False) -> web.Response:
    """Versioned, HMAC-authenticated evidence envelope. Partial observations stay partial."""
    evidence_started = time.monotonic()
    request_received_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    request_received_monotonic_ns = time.monotonic_ns()
    trace_id = uuid.uuid4().hex
    timings: dict[str, int] = {}
    raw = await request.read()
    if not authenticated:
        # The singleflight wrapper already verified HMAC+nonce;
        # verifying again would trip nonce replay protection.
        await authenticate_internal_paper(request, raw)
    timings["auth"] = round((time.monotonic() - evidence_started) * 1000)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")

    provider_ids = configured_provider_ids()
    # Holder rows come from the external dual providers (Alchemy C +
    # Helius D); ids only here, RPC URLs/keys stay on the collector.
    holder_provider_ids = configured_holder_provider_ids()
    # Validate the account before the heavy reads: a bad account_id must
    # fail fast instead of after ~25 evidence queries.
    raw_account_id = request.query.get("account_id", "")
    try:
        requested_account_id = uuid.UUID(raw_account_id)
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="valid account_id query parameter required")
    pool = request.app[POOL_KEY]
    slots = request.app[EVIDENCE_DB_SLOTS_KEY]
    async with pool.acquire() as conn:
        paper_account = await conn.fetchrow(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1",
            requested_account_id,
        )
    if paper_account is None:
        raise web.HTTPNotFound(text="paper account not found")

    async def _sec_launch(conn):
        return await conn.fetchrow(
            """SELECT creator,created_at,created_slot,decoder_version,completeness
               FROM token_launches WHERE mint=$1""", mint,
        )
        # Exact two-branch form of "prefer a fresh SOL-quoted snapshot, else
        # the latest": the boolean-expression ORDER BY forced sorting every
        # snapshot of the mint (6.1 GB table) per candidate. Each branch is
        # a bounded newest-first index probe; branch priority preserves the
        # original ordering semantics.
    async def _sec_market(conn):
        return await conn.fetchrow(
            """WITH fresh AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,0 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND quote_token_address='So11111111111111111111111111111111111111112'
                   AND price_native IS NOT NULL AND liquidity_quote IS NOT NULL
                   AND observed_at >= now()-interval '75 seconds'
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               ), latest AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,1 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               )
               SELECT pair_address,target_is_base,quote_token_address,price_native,
                      liquidity_quote,price_usd,liquidity_usd,
                      volume_m5_usd,volume_h1_usd,
                      buys_m5,sells_m5,observed_at,source
               FROM (SELECT * FROM fresh UNION ALL SELECT * FROM latest) ranked
               -- Batch 20: a SOL-quoted snapshot up to 75 s old masked
               -- a 1 s snapshot of another pair; no gate calls 75 s
               -- fresh (2 s strategy lag, 120 s component). The SOL
               -- branch only wins when it is within 2 s of the latest
               -- snapshot overall; otherwise the newest wins.
               ORDER BY (CASE WHEN branch=0 AND NOT EXISTS (
                           SELECT 1 FROM latest
                           WHERE latest.observed_at
                                 > ranked.observed_at
                                   + interval '2 seconds')
                         THEN 0 ELSE 1 END),
                        branch DESC LIMIT 1""", mint,
        )
    async def _sec_checkpoint(conn):
        return await conn.fetchrow(
            """SELECT checkpoint_name,captured_at,drift_ms,slot,liquidity_quote::text,
                      market_cap_quote::text,unique_buyers,unique_sellers,
                      creator_sold_supply_pct::text,related_wallet_sold_supply_pct::text,
                      top1_holder_pct::text,top5_holder_pct::text,top10_holder_pct::text,
                      sell_quote_available,sell_quote_age_ms,sell_price_impact_pct::text,
                      sell_depth_to_position_ratio::text,feed_coverage,completeness
               FROM launch_checkpoints WHERE mint=$1
               ORDER BY captured_at DESC LIMIT 1""", mint,
        )
    async def _sec_graph(conn):
        return await conn.fetchrow(
            """WITH graph AS (
                 SELECT COUNT(*) AS edge_count,
                        COUNT(DISTINCT CASE WHEN from_entity_id=$1 THEN to_entity_id
                                            ELSE from_entity_id END) AS connected_wallets,
                        COALESCE(SUM(event_count),0) AS event_count,
                        COUNT(DISTINCT relation) AS relation_types,
                        MAX(last_seen_at) AS latest_event_at
                 FROM wallet_graph_edges
                 WHERE from_entity_id=$1 OR to_entity_id=$1
               ), evidence AS (
                 SELECT COUNT(*) AS evidence_count,
                        COUNT(*) FILTER (WHERE provider_count=2) AS provider_confirmed_evidence_count,
                        -- Coverage over the last 30 minutes, not all history:
                        -- one historical single-provider evidence (or purged
                        -- sources) made 100% unreachable forever for a mint.
                        CASE WHEN COUNT(*) FILTER (WHERE recent)=0 THEN 0
                             ELSE COUNT(*) FILTER (WHERE recent AND provider_count=2)*100.0
                                  / COUNT(*) FILTER (WHERE recent) END
                          AS provider_agreement_coverage_pct
                 FROM (
                   SELECT e.signature,e.event_index,e.program_id,
                          BOOL_OR(e.observed_at >= now()-interval '30 minutes') AS recent,
                          CASE WHEN EXISTS (
                            SELECT 1
                            FROM collector_decoded_events de
                            JOIN collector_decoded_event_sources s
                              ON s.signature=de.signature AND s.event_index=de.event_index
                             AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                             AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                             AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                            WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                            GROUP BY de.program_id
                            HAVING COUNT(DISTINCT s.provider_id)=2
                          ) THEN 2 ELSE 0 END AS provider_count
                   FROM wallet_graph_evidence e
                   JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                   WHERE ge.from_entity_id=$1 OR ge.to_entity_id=$1
                   GROUP BY e.signature,e.event_index,e.program_id
                 ) verified
               )
               SELECT graph.*,evidence.evidence_count,evidence.provider_confirmed_evidence_count,
                      evidence.provider_agreement_coverage_pct
               FROM graph CROSS JOIN evidence""", mint, list(provider_ids),
        )
    async def _sec_candles(conn):
        # Bounded probes only (2026-12-16: candles was 4,440 ms of a 4,509 ms
        # envelope, most mints >15 s under contention). The sticky-pair
        # selection is the shared SQL from collector/gecko_ohlcv.py
        # (materialised 30-minute slice on idx_market_snapshots_recent_pair,
        # migration 099; a pair with persisted candles wins over a
        # liquidity flip so the envelope reads the pair the OHLCV
        # claim actually polls), and the candle probe is pair-led so
        # idx_ohlcv_candles_pair_covering (100) serves the newest 120
        # closed candles index-only.
        return await conn.fetch(
            f"""SELECT c.candle_opened_at,c.open_usd::text,c.high_usd::text,
                      c.low_usd::text,c.close_usd::text,c.volume_usd::text,
                      c.fetched_at,c.provider,c.pair_address
               FROM collector_ohlcv_candles c
               WHERE c.pair_address=({sticky_best_pair_sql("$1")})
                 AND c.token_mint=$1 AND c.timeframe_seconds=60
                 AND c.candle_opened_at <= now()-interval '60 seconds'
               ORDER BY c.candle_opened_at DESC LIMIT 120""", mint,
        )
    async def _sec_authority(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.mint_authority,latest.freeze_authority,latest.supply_raw,
                      latest.decimals,latest.initialized,
                      latest.token_2022_extensions_present,latest.account_data_len,
                      latest.permanent_delegate,latest.transfer_hook_present,
                      latest.default_frozen,latest.non_transferable,
                      latest.transfer_fee_bps,latest.extensions_parse_status
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,mint_authority,
                        freeze_authority,supply_raw::text AS supply_raw,decimals,initialized,
                        token_2022_extensions_present,account_data_len,
                        permanent_delegate,transfer_hook_present,default_frozen,
                        non_transferable,transfer_fee_bps,extensions_parse_status
                 FROM collector_mint_authority_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(provider_ids),
        )
    async def _sec_holder(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.supply_raw,latest.account_count,latest.top10_account_balance_pct,
                      latest.mapped_owner_count,latest.mapped_account_count,
                      latest.owner_mapping_coverage_pct,latest.accounts,
                      latest.census_accounted_raw,latest.census_account_count,
                      latest.census_slot,latest.census_observed_at,
                      latest.census_status,latest.census_reason,latest.census_provider_id,
                      latest.census_supply_raw,latest.census_related_raw,
                      latest.census_related_digest
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,supply_raw::text AS supply_raw,
                        account_count,top10_account_balance_pct::text AS top10_account_balance_pct,
                        mapped_owner_count,mapped_account_count,
                        owner_mapping_coverage_pct::text AS owner_mapping_coverage_pct,accounts,
                        census_accounted_raw::text AS census_accounted_raw,
                        census_account_count,census_slot,census_observed_at,
                        census_status,census_reason,census_provider_id,
                        census_supply_raw::text AS census_supply_raw,
                        census_related_raw::text AS census_related_raw,
                        census_related_digest
                 FROM collector_holder_sample_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(holder_provider_ids),
        )
    async def _sec_route_quote(conn):
        # Batch 22: LIMIT 8 like curve/PumpSwap. LIMIT 1 took the
        # newest row even when incomplete, masking an admissible
        # quote seconds older inside the 120 s window (trio null
        # with a valid quote in DB). Selection below picks the
        # first admissible row, else the newest.
        return await conn.fetch(
            """SELECT quote_provider,observed_at,quote_size_lamports,
                      buy_out_amount_raw::text,buy_router,buy_route_labels,
                      buy_price_impact_pct::text,buy_fee_bps::text,buy_fee_mint,
                      sell_out_amount_raw::text,sell_router,sell_route_labels,
                      sell_price_impact_pct::text,sell_fee_bps::text,sell_fee_mint,
                      round_trip_route_return_pct::text,quote_only,transaction_built,
                      simulated,signature_fee_lamports,priority_fee_estimate_lamports,
                      rent_and_ata_cost_lamports,network_fee_total_lamports,
                      network_fees_complete,buy_network_fees,sell_network_fees,
                      transfer_fee_complete,execution_ready,missing
               FROM collector_jupiter_route_quotes
               WHERE mint=$1 ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_curve_quote(conn):
        # Latest dual-RPC bonding-curve quote: the execution producer
        # for pre-graduation mints Jupiter cannot route. Indexed by
        # pumpfun_curve_quotes_latest_idx (mint, observed_at DESC).
        return await conn.fetch(
            """SELECT mint,curve_address,slot,virtual_token_reserves::text,
                      virtual_quote_reserves::text,real_token_reserves::text,
                      real_quote_reserves::text,token_total_supply::text,
                      curve_complete,creator,quote_mint,quote_size_lamports,
                      buy_impact_pct_gross::text,sell_impact_pct_gross::text,
                      provider_quorum,fee_schedule_complete,execution_ready,
                      net_quote_payload,observed_at
               FROM pumpfun_curve_quotes
               WHERE mint=$1
                 AND provider_quorum=TRUE AND fee_schedule_complete=TRUE
                 AND curve_complete=FALSE AND quote_mint IS NULL
                 AND net_quote_payload IS NOT NULL
                 AND observed_at >= now() - interval '120 seconds'
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_pumpswap_quote(conn):
        # Latest dual-RPC PumpSwap quotes: execution producer for
        # graduated (boost) mints Jupiter cannot route. Exact 0.03 SOL
        # size only; execution_venue recomputes the payload exactly.
        return await conn.fetch(
            """SELECT mint,pool_address,slot,quote_input_raw,
                      quote_payload,fee_provenance,observed_at
               FROM pumpfun_pumpswap_quotes
               WHERE mint=$1 AND quote_input_raw=30000000
                 AND observed_at >= now() - interval '120 seconds'
                 AND observed_at <= now()
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_hot_candidate(conn):
        # Hot-set membership read in phase 1 (parallel) so the
        # sell-depth ladder prewarm intention can fire as soon as
        # the route quote and account risk land, instead of after
        # every component is built; also removes the old serial
        # hot-check query from the ladder section.
        return await conn.fetchval(
            "SELECT candidate_state='awaiting_engine_input' "
            "FROM paper_candidate_queue WHERE mint=$1", mint)
    async def _sec_vault_identity(conn):
        # Dual-RPC venue vault identity (migration 111): quorum curve
        # state or quorum pool state (boost pools included, recorded
        # on the quote-rejection path). Freshness/proof are judged in
        # strategy_evidence; a missing table is simply not proven.
        try:
            return await conn.fetch(
                """SELECT mint,venue,authority,vault_token_account,
                          token_program,slot,provider_a_slot,
                          provider_b_slot,source,observed_at
                   FROM collector_venue_vault_observations
                   WHERE mint=$1
                   ORDER BY observed_at DESC LIMIT 2""", mint,
            )
        except asyncpg.UndefinedTableError:
            return []
    async def _sec_feeds(conn):
        return await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE enabled=TRUE AND provider_id=ANY($1::text[])
               ORDER BY provider_id""",
            list(provider_ids),
        )
    async def _sec_event_trace(conn):
        # Bounded provenance for the exact dual-provider events contributing to
        # this mint's recent flow. UTC wall timestamps remain separate; Rust uses
        # the explicit monotonic anchor only after verifying boot/time-namespace identity.
        return await conn.fetch(
            """WITH selected AS (
                 SELECT e.signature,e.slot,
                        array_agg(DISTINCT e.event_index ORDER BY e.event_index)
                          AS event_indices,
                        array_agg(DISTINCT e.program_id ORDER BY e.program_id)
                          AS program_ids,
                        array_agg(DISTINCT e.relation ORDER BY e.relation)
                          AS relations,
                        MAX(e.observed_at) AS event_observed_at,
                        MAX(e.received_at) AS canonical_received_at
                 FROM collector_decoded_events e
                 JOIN collector_event_balance_deltas d
                   ON d.signature=e.signature AND d.event_index=e.event_index
                  AND d.program_id=e.program_id AND d.mint=e.mint
                  AND d.actor_wallet=e.actor_wallet AND d.relation=e.relation
                  AND d.direction_consistent=TRUE
                  AND d.balance_status IN ('complete','quote_delta_missing')
                  AND ((e.relation='bought' AND d.token_delta_raw>0)
                       OR (e.relation='sold' AND d.token_delta_raw<0))
                 WHERE e.mint=$1 AND e.relation IN ('bought','sold')
                   AND COALESCE(e.observed_at,e.received_at)
                         >= now()-interval '5 minutes'
                   AND COALESCE(e.observed_at,e.received_at) <= now()
                   AND EXISTS (
                     SELECT 1 FROM collector_decoded_event_sources source
                     WHERE source.signature=e.signature AND source.slot=e.slot
                       AND source.event_index=e.event_index
                       AND source.program_id=e.program_id
                       AND source.mint=e.mint AND source.actor_wallet=e.actor_wallet
                       AND source.relation=e.relation
                       AND source.provider_id=ANY($2::text[])
                     GROUP BY source.signature,source.slot,
                              source.event_index,source.program_id
                     HAVING COUNT(DISTINCT source.provider_id)=cardinality($2::text[])
                   )
                 GROUP BY e.signature,e.slot
                 ORDER BY MAX(COALESCE(e.observed_at,e.received_at)) DESC,e.slot DESC
                 LIMIT 12
               )
               SELECT e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                      floor(extract(epoch FROM e.event_observed_at)*1000)::bigint
                        AS event_observed_at_ms,
                      floor(extract(epoch FROM e.canonical_received_at)*1000)::bigint
                        AS canonical_received_at_ms,
                      jsonb_agg(jsonb_build_object(
                        'provider_id',p.provider_id,
                        'source_observed_at_ms',
                          floor(extract(epoch FROM p.source_observed_at)*1000)::bigint,
                        'collector_received_at_ms',
                          floor(extract(epoch FROM p.source_received_at)*1000)::bigint,
                        'raw_notification_received_at_ms',
                          floor(extract(epoch FROM p.raw_received_at)*1000)::bigint,
                        'stream_received_monotonic_ns',p.stream_received_monotonic_ns,
                        'host_boot_id',p.host_boot_id,
                        'time_namespace_id',p.time_namespace_id,
                        'transaction_fetched_at_ms',
                          floor(extract(epoch FROM p.transaction_fetched_at)*1000)::bigint,
                        'raw_notification_count',COALESCE(p.raw_notification_count,0),
                        'decode_attempts_max',p.decode_attempts_max,
                        'raw_persist_batch_us_max',p.raw_persist_batch_us_max,
                        'raw_persist_batch_size_max',p.raw_persist_batch_size_max,
                        'slot_offset_max',p.slot_offset_max,
                        'queue_dispatch_us_max',p.queue_dispatch_us_max,
                        'queue_wait_us_max',p.queue_wait_us_max,
                        'decode_semaphore_wait_us_max',p.decode_semaphore_wait_us_max,
                        'pre_hydration_setup_us_max',p.pre_hydration_setup_us_max,
                        'hydration_us_max',p.hydration_us_max,
                        'decode_persist_us_max',p.decode_persist_us_max,
                        'decode_started_at_ms',
                          floor(extract(epoch FROM p.decode_started_at)*1000)::bigint,
                        'decode_completed_at_ms',
                          floor(extract(epoch FROM p.decode_completed_at)*1000)::bigint,
                        'decode_attempt_db_elapsed_ms_max',p.decode_attempt_db_elapsed_ms_max,
                        'decode_statuses',COALESCE(p.decode_statuses,'[]'::jsonb)
                      ) ORDER BY p.provider_id) AS provider_observations
               FROM selected e
               JOIN LATERAL (
                 SELECT s.provider_id,
                        MAX(s.observed_at) AS source_observed_at,
                        MAX(s.received_at) AS source_received_at,
                        r.raw_received_at,r.transaction_fetched_at,
                        r.raw_notification_count,r.decode_attempts_max,
                        r.stream_received_monotonic_ns,r.host_boot_id,
                        r.time_namespace_id,r.raw_persist_batch_us_max,
                        r.raw_persist_batch_size_max,r.slot_offset_max,
                        r.queue_dispatch_us_max,r.queue_wait_us_max,
                        r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                        r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                        r.decode_persist_us_max,r.decode_started_at,
                        r.decode_completed_at,r.decode_statuses
                 FROM collector_decoded_event_sources s
                 LEFT JOIN LATERAL (
                   SELECT MIN(received_at) AS raw_received_at,
                          MAX(transaction_fetched_at) AS transaction_fetched_at,
                          COUNT(*)::integer AS raw_notification_count,
                          MAX(decode_attempts) AS decode_attempts_max,
                          (array_agg(yellowstone_stream_received_monotonic_ns
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS stream_received_monotonic_ns,
                          (array_agg(yellowstone_host_boot_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS host_boot_id,
                          (array_agg(yellowstone_time_namespace_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS time_namespace_id,
                          MAX(yellowstone_raw_persist_batch_us)
                            AS raw_persist_batch_us_max,
                          MAX(yellowstone_raw_persist_batch_size)
                            AS raw_persist_batch_size_max,
                          MAX(yellowstone_slot_offset) AS slot_offset_max,
                          MAX(yellowstone_queue_dispatch_us)
                            AS queue_dispatch_us_max,
                          MAX(yellowstone_queue_wait_us) AS queue_wait_us_max,
                          MAX(yellowstone_decode_semaphore_wait_us)
                            AS decode_semaphore_wait_us_max,
                          MAX(yellowstone_pre_hydration_setup_us)
                            AS pre_hydration_setup_us_max,
                          MAX(EXTRACT(EPOCH FROM (
                            yellowstone_decode_completed_at-yellowstone_decode_started_at
                          ))*1000.0) AS decode_attempt_db_elapsed_ms_max,
                          MAX(yellowstone_hydration_us) AS hydration_us_max,
                          MAX(yellowstone_decode_persist_us)
                            AS decode_persist_us_max,
                          MIN(yellowstone_decode_started_at) AS decode_started_at,
                          MAX(yellowstone_decode_completed_at) AS decode_completed_at,
                          to_jsonb(array_agg(DISTINCT decode_status))
                            AS decode_statuses
                   FROM collector_raw_notifications raw
                   WHERE raw.signature=s.signature AND raw.slot=s.slot
                     AND raw.provider_id=s.provider_id
                 ) r ON TRUE
                 WHERE s.signature=e.signature AND s.slot=e.slot
                   AND s.mint=$1 AND s.provider_id=ANY($2::text[])
                 GROUP BY s.provider_id,r.raw_received_at,r.transaction_fetched_at,
                          r.raw_notification_count,r.decode_attempts_max,
                          r.stream_received_monotonic_ns,r.host_boot_id,
                          r.time_namespace_id,r.raw_persist_batch_us_max,
                          r.raw_persist_batch_size_max,r.slot_offset_max,
                          r.queue_dispatch_us_max,r.queue_wait_us_max,
                          r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                          r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                          r.decode_persist_us_max,r.decode_started_at,
                          r.decode_completed_at,r.decode_statuses
               ) p ON TRUE
               GROUP BY e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                        e.event_observed_at,e.canonical_received_at
               HAVING COUNT(DISTINCT p.provider_id)=cardinality($2::text[])
               ORDER BY COALESCE(e.canonical_received_at,e.event_observed_at) DESC,e.slot DESC""",
            mint, list(provider_ids),
        )

    async def _sec_launch_flow(conn):
        # Demand gate counts (organic 30s / unique 5m, thresholds
        # 8/20 unchanged) from dual-provider decoded events with
        # direction-consistent token deltas, not quote-notional
        # reconciliation: native-SOL PumpSwap quote legs never appear
        # in token balances, so reconciled-only counting made
        # unique_buyers_5m/organic_buyers_30s structurally 0 for
        # graduated pools with real activity (2026-12-18 production:
        # quote_delta_missing 322/349).
        #
        # Organic demand excludes the creator, creator-related
        # wallets (dual-agreement funding links creator->dest and
        # funder-of-creator->dest, plus provider-confirmed graph
        # edges funded_by/cluster_candidate involving the creator;
        # same definition as strategy_evidence._related_set and
        # holder_samples._load_related_set, venue wallets not
        # excluded so exclusion may overstate, never understate),
        # and current-window wash round-trippers (sold >=80% of
        # bought in the 5m window, inventory-matched like
        # strategy_evidence._wash_trade). If the creator is unknown
        # or the funding (>2000) / graph (>500) related fetch would
        # truncate, the related set is unknown and both counts are
        # NULL (missing evidence, fail-closed), never a partial
        # count and never 0.
        # Related membership, not enumeration (2026-12-23 batch
        # 8): enumeration truncated permanently for hyperactive
        # creators (>2000 funding pairs / >500 graph edges, table
        # only grows), reading demand NULL forever. Membership
        # classifies each distinct observed buyer exactly; unknown
        # means only an unknown creator. Batch 37: the SQL itself
        # is launch_flow_sql(), built on the canonical
        # demand_flow_ctes_sql chain shared with the router /
        # hot-activity lateral.
        return await conn.fetchrow(
            launch_flow_sql(),
            mint, launch["creator"] if launch else None,
            list(provider_ids),
        )

    # Phase 1: independent sections concurrently, slot-bounded globally.
    (launch, market, checkpoint, graph, candles, authority_rows,
     holder_rows, cohort_result, route_quote_rows, curve_quote_rows, feed_rows,
     account_risk, vault_identity_rows, pumpswap_quote_rows,
     hot_candidate) = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch", _sec_launch),
        _evidence_section(pool, slots, timings, "market", _sec_market),
        _evidence_section(pool, slots, timings, "checkpoint", _sec_checkpoint),
        _evidence_section(pool, slots, timings, "graph", _sec_graph),
        _evidence_section(pool, slots, timings, "candles", _sec_candles),
        _evidence_section(pool, slots, timings, "authority", _sec_authority),
        _evidence_section(pool, slots, timings, "holder", _sec_holder),
        _evidence_section(pool, slots, timings, "cohort",
                          lambda conn: _fetch_cohort_rows(conn, requested_account_id)),
        _evidence_section(pool, slots, timings, "route_quote", _sec_route_quote),
        _evidence_section(pool, slots, timings, "curve_quote", _sec_curve_quote),
        _evidence_section(pool, slots, timings, "feeds", _sec_feeds),
        _evidence_timed(slots, timings, "account_risk",
                        lambda: _account_risk_snapshot(pool, paper_account["account_id"])),
        _evidence_section(pool, slots, timings, "vault_identity",
                          _sec_vault_identity),
        _evidence_section(pool, slots, timings, "pumpswap_quote",
                          _sec_pumpswap_quote),
        _evidence_section(pool, slots, timings, "hot_candidate",
                          _sec_hot_candidate),
    )
    # Graduation is terminal: a fresh pool identity wins over a curve
    # identity from before migration; otherwise the freshest row.
    vault_identity = None
    if vault_identity_rows:
        _now = datetime.now(timezone.utc)
        fresh_rows = [
            dict(row) for row in vault_identity_rows
            if row["observed_at"] is not None
            and 0 <= (_now - row["observed_at"]).total_seconds() <= 120
        ]
        pool_rows = [row for row in fresh_rows
                     if row["venue"] == "pumpswap_pool"]
        vault_identity = (pool_rows[0] if pool_rows
                          else fresh_rows[0] if fresh_rows
                          else dict(vault_identity_rows[0]))
    account_risk_data, account_risk_missing_reason = account_risk
    # Batch 22 route-quote selection: first admissible row wins;
    # newest row is the fallback so age/no-spend telemetry still
    # names the latest observation. Same admissibility bars.
    route_quote = None
    _route_now = datetime.now(timezone.utc)
    for _row in route_quote_rows or []:
        if _jupiter_quote_admissible(_row, _route_now)[0]:
            route_quote = _row
            break
    if route_quote is None and route_quote_rows:
        route_quote = route_quote_rows[0]
    is_hot_candidate = bool(hot_candidate)
    position_lamports = intended_position_lamports(account_risk_data)
    # Sell-depth ladder prewarm intention (2026-12-22 batch 2): for a
    # hot mint whose execution venue will be Jupiter (same
    # admissibility definition as venue selection below), register
    # ladder interest now, before phase 2 and component assembly,
    # instead of only after every component is built. wait_seconds=0
    # never blocks the envelope: it starts/queues the one ladder
    # (cache, inflight coalescing and the 45 s refire throttle in
    # sell_depth dedupe it, so no extra Jupiter turns are spent) and
    # the bounded-wait call in the sell-depth section joins that
    # same fetch or its cache entry. Curve/PumpSwap venues keep
    # their deterministic reserve depth and never prewarm; an
    # inadmissible Jupiter quote does not spend ladder turns either.
    if is_hot_candidate and position_lamports is not None:
        _prewarm_now = datetime.now(timezone.utc)
        _jupiter_admissible, _ = _jupiter_quote_admissible(
            route_quote, _prewarm_now)
        if _jupiter_admissible:
            _prewarm_started = time.monotonic()
            try:
                from .jupiter_gateway import JupiterGateway
                await quote_sell_depth_ladder(
                    mint, position_lamports,
                    int(_prewarm_now.timestamp() * 1000),
                    wait_seconds=0,
                    gateway=JupiterGateway(request.app[POOL_KEY]),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            timings["sell_depth_prewarm"] = round(
                (time.monotonic() - _prewarm_started) * 1000)
    holder_owners = []
    for holder_row in holder_rows:
        holder_accounts = holder_row["accounts"]
        if isinstance(holder_accounts, str):
            holder_accounts = _json_value(holder_accounts)
        if isinstance(holder_accounts, list):
            holder_owners.extend(
                item.get("owner") for item in holder_accounts if isinstance(item, dict)
            )
    # Phase 2: reads that depend on launch/market/holder rows.
    async def _evidence_rows_timed():
        started = time.monotonic()
        try:
            return await fetch_strategy_evidence_rows(
                mint=mint, creator=launch["creator"] if launch else None,
                created_at=launch["created_at"] if launch else None,
                created_slot=int(launch["created_slot"]) if launch and launch["created_slot"] is not None else None,
                provider_ids=list(provider_ids), holder_owners=holder_owners,
                pair_address=market["pair_address"] if market else None,
                quote_mint=market["quote_token_address"] if market else None,
                now=datetime.now(timezone.utc),
                pool=pool, db_slots=slots, timings=timings,
            )
        finally:
            timings["evidence_rows"] = round((time.monotonic() - started) * 1000)

    launch_flow, evidence_rows, event_trace_rows = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch_flow", _sec_launch_flow),
        _evidence_rows_timed(),
        _evidence_section(pool, slots, timings, "event_trace", _sec_event_trace),
    )
    # Feed health is judged on one fresh single-statement read of
    # both provider rows taken at component-build time, not on the
    # phase-1 read that may be seconds old under load (2026-12-19:
    # a stale phase-1 heartbeat made healthy feeds look gapped and
    # stale_component masked the real blocker). A failed re-read
    # keeps the older phase-1 rows: fail-closed, never fresher.
    try:
        feed_rows = await _evidence_section(
            pool, slots, timings, "feeds_final", _sec_feeds)
    except Exception:
        pass

    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    # Healthy = fresh heartbeat (<=30 s) AND, for the pair, slot
    # dispersion <=32 (provider_pair); count and pair verdict agree.
    healthy_ids = set(healthy_provider_ids(
        feed_rows, provider_ids, now=now, max_age_seconds=30))
    healthy_feeds = [
        row for row in feed_rows if row["provider_id"] in healthy_ids
    ]
    feed_healthy = provider_pair_healthy(
        feed_rows, provider_ids, now=now, max_age_seconds=30
    )
    components = {}
    holder_data = None
    holder_data_raw = None
    authority_agreement = False
    authority_fresh = False
    authority_data = None
    if len(authority_rows) == 2 and authority_rows[0]["provider_id"] != authority_rows[1]["provider_id"]:
        first, second = authority_rows
        fields = ("owner_program", "mint_authority", "freeze_authority", "supply_raw", "decimals", "initialized")
        authority_agreement = all(first[field] == second[field] for field in fields)
        slot_spread = abs(int(first["slot"]) - int(second["slot"]))
        authority_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in authority_rows)
        if authority_agreement and slot_spread <= 32 and authority_fresh:
            authority_data = {
                "provider_ids": [first["provider_id"], second["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": slot_spread,
                "owner_program": first["owner_program"],
                "mint_authority": first["mint_authority"],
                "freeze_authority": first["freeze_authority"],
                "mint_authority_active": first["mint_authority"] is not None,
                "freeze_authority_active": first["freeze_authority"] is not None,
                "supply_raw": first["supply_raw"], "decimals": int(first["decimals"]),
                "initialized": bool(first["initialized"]),
                "token_2022_extensions_present": any(row["token_2022_extensions_present"] for row in authority_rows),
                "feed_gap_detected": not feed_healthy,
                "top10_holder_pct": None,
                "top10_account_balance_pct": holder_data["top10_account_balance_pct"] if holder_data else None,
                "holder_sample": holder_data,
                "ownership_distribution_status": "partial_top20_token_account_sample" if holder_data else "missing",
            }

    holder_gap_reason = None
    if len(holder_provider_ids) != 2:
        holder_gap_reason = "holder_provider_not_configured"
    elif len(holder_rows) != 2:
        holder_gap_reason = "holders_dual_sample_missing"
    if len(holder_rows) == 2 and holder_rows[0]["provider_id"] != holder_rows[1]["provider_id"]:
        first_holder, second_holder = holder_rows
        verdict = holder_agreement(dict(first_holder), dict(second_holder))
        holder_slot_spread = verdict["slot_spread"]
        holder_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in holder_rows)
        if not verdict["agreement"]:
            holder_gap_reason = verdict["reason"]
        elif not holder_fresh:
            holder_gap_reason = "holders_dual_sample_stale"
        if verdict["agreement"] and holder_fresh:
            holder_data = {
                "provider_ids": [first_holder["provider_id"], second_holder["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": holder_slot_spread,
                "account_count": int(first_holder["account_count"]),
                "top10_account_balance_pct": verdict["top10_account_balance_pct"],
                "mapped_owner_count": int(first_holder["mapped_owner_count"]),
                "mapped_account_count": int(first_holder["mapped_account_count"]),
                "owner_mapping_coverage_pct": first_holder["owner_mapping_coverage_pct"],
                "sample_scope": "top_20_token_accounts_only_not_complete_holder_distribution",
                "owner_program": first_holder["owner_program"],
                "supply_raw": first_holder["supply_raw"],
                # Raw top-20 accounts stay internal (build_evidence_input
                # receives holder_data_raw): embedding them here, twice
                # more via token_snapshot/authority duplicates, pushed
                # the daemon decision evidence past 48 KiB and depth 8,
                # so exactly the hot mints with fresh dual holders
                # failed to persist. Digest + counts keep provenance.
                "accounts_digest": _holder_accounts_digest(
                    first_holder["accounts"], second_holder["accounts"]),
                "accounts_by_provider_count": [
                    len(_json_value(first_holder["accounts"]) or []),
                    len(_json_value(second_holder["accounts"]) or [])],
            }
            census_rows = [first_holder, second_holder]
            # Full revalidation (distinct witnesses, spread <=32,
            # accounted tolerance 0.50pp, census_supply_raw = sample
            # supply, freshness <=120 s): status alone never raises
            # the accounted bound.
            census_ok, census_reason, census_accounted, \
                census_related, census_digest = \
                _census_revalidation(census_rows, now)
            if census_ok:
                holder_data["census"] = {
                    "status": "available",
                    "accounted_raw": census_accounted,
                    "account_counts": [row.get("census_account_count")
                                       for row in census_rows],
                    "provider_ids": [row.get("census_provider_id")
                                     for row in census_rows],
                    "slot_spread": abs(int(first_holder["census_slot"])
                                       - int(second_holder["census_slot"])),
                }
            elif any(row.get("census_status") for row in census_rows):
                holder_data["census"] = {
                    "status": "failed",
                    "reason": census_reason or next(
                        (row.get("census_reason") for row in census_rows
                         if row.get("census_reason")), "census_unavailable"),
                }
            holder_data_raw = {
                **holder_data,
                "census_accounted_raw": census_accounted,
                "census_related_raw": census_related,
                "census_related_digest": census_digest,
                "accounts": first_holder["accounts"],
                "accounts_by_provider": [
                    first_holder["accounts"], second_holder["accounts"]],
            }
    if authority_data is not None:
        authority_data["top10_account_balance_pct"] = holder_data["top10_account_balance_pct"] if holder_data else None
        authority_data["holder_sample"] = holder_data
        authority_data["holder_gap_reason"] = holder_gap_reason
        authority_data["ownership_distribution_status"] = (
            "partial_top20_token_account_sample" if holder_data else "missing"
        )

    if market is not None:
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0)) / Decimal(int(market["sells_m5"])))
        components["token_snapshot"] = {
            "status": "partial",
            "source": market["source"],
            "observed_at_ms": observed_ms,
            "field_path": "token_snapshot",
            "data": {
                "age_seconds": max(0, (now_ms - observed_ms) // 1000),
                "price_usd": market["price_usd"],
                "liquidity_usd": market["liquidity_usd"],
                "volume_m5_usd": market["volume_m5_usd"],
                "volume_h1_usd": market["volume_h1_usd"],
                "price_sol": sol_metrics["price_sol"],
                "liquidity_sol": sol_metrics["liquidity_sol"],
                "market_cap_sol": sol_metrics["market_cap_sol"],
                "market_quote_mint": market["quote_token_address"],
                "buy_sell_ratio": buy_sell_ratio,
                "buys_m5": market["buys_m5"],
                "sells_m5": market["sells_m5"],
                "mint_authority_active": authority_data["mint_authority_active"] if authority_data else None,
                "freeze_authority_active": authority_data["freeze_authority_active"] if authority_data else None,
                # Dual-agreement maximum; apply_strategy_evidence
                # only replaces it with a computed value, never None.
                "top10_holder_pct": (
                    float(holder_data["top10_account_balance_pct"])
                    if holder_data and holder_data.get("top10_account_balance_pct") is not None
                    else None),
                "top10_account_balance_pct": authority_data["top10_account_balance_pct"] if authority_data else None,
                "holder_sample_scope": authority_data["ownership_distribution_status"] if authority_data else "missing",
                "holder_gap_reason": authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason,
                "creator_rug_rate": None,
                "source_lag_ms": max(0, now_ms - observed_ms),
                "pair_address": market["pair_address"],
                "liquidity_semantics": (
                    "wrapped_sol_quote_side_reserve_not_executable_depth"
                    if sol_metrics["liquidity_sol"] is not None
                    else "displayed_market_liquidity_not_executable_depth"
                ),
            },
        }
    else:
        components["token_snapshot"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_snapshot", "data": None,
            "missing_reason": "no_market_snapshot",
        }

    if graph is not None and int(graph["evidence_count"] or 0) > 0:
        # Provenance is when this cumulative graph state was observed, not
        # when its newest event happened: a quiet mint has no new edges, so
        # timestamping by latest event made every candidate without a trade
        # in the last 120 s permanently stale in the Rust adapter even
        # though the graph was just evaluated against healthy dual feeds
        # (2026-12-17 funnel: stale_component-onchain_graph on 13-14 of 20).
        # Event recency stays explicit in latest_event_age_ms for the
        # strategy to judge. Provenance is the live evaluation time
        # even when feeds are unhealthy (2026-12-19): falling back
        # to the latest event/checkpoint made stale_component mask
        # the real blockers. A feed gap still hard-blocks entry via
        # launch_behaviour/token_control feed_gap_detected and the
        # None live-flow fields; freshness here authorizes nothing.
        latest_event_ms = int(graph["latest_event_at"].timestamp() * 1000) if graph["latest_event_at"] else None
        observed_ms = now_ms
        components["onchain_graph"] = {
            "status": "partial",
            "source": "wallet_graph_edges+wallet_graph_evidence",
            "observed_at_ms": observed_ms,
            "field_path": "onchain_graph",
            "data": {
                "edge_count": int(graph["edge_count"] or 0),
                "connected_wallets": int(graph["connected_wallets"] or 0),
                "event_count": int(graph["event_count"] or 0),
                "evidence_count": int(graph["evidence_count"] or 0),
                "provider_confirmed_evidence_count": int(graph["provider_confirmed_evidence_count"] or 0),
                "provider_agreement_coverage_pct": float(graph["provider_agreement_coverage_pct"] or 0),
                "relation_types": int(graph["relation_types"] or 0),
                "latest_event_age_ms": max(0, now_ms - latest_event_ms) if latest_event_ms else None,
                "latest_event_at_ms": latest_event_ms,
                "scope": "direct_wallet_token_edges_only",
            },
        }
    else:
        components["onchain_graph"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "onchain_graph", "data": None,
            "missing_reason": "no_wallet_graph_evidence",
        }

    if launch is not None or checkpoint is not None or feed_rows:
        # Same provenance rule as onchain_graph: checkpoints are captured
        # only at 1m/5m/15m milestones, so min(checkpoint, heartbeat) made
        # launch_behaviour stale 120 s after the last milestone forever,
        # while the live parts (dual-provider flow windows, feed health)
        # are evaluated at query time. Provenance follows the live feed
        # observation; the checkpoint keeps its own captured_at
        # inside data. When feeds are unhealthy the component is
        # still observed live (2026-12-19): falling back to the
        # old checkpoint made stale_component-launch_behaviour mask
        # feed_gap_detected and the None organic/unique/reconciled
        # fields, which are the real, hard-blocking reasons. Live
        # provenance authorizes nothing while feed_gap is true.
        observed_ms = now_ms
        components["launch_behaviour"] = {
            "status": "partial",
            "source": "collector_feeds+dual_provider_capital_flow+token_launches+launch_checkpoints",
            "observed_at_ms": observed_ms,
            "field_path": "launch_behaviour",
            "data": {
                "creator": launch["creator"] if launch else None,
                "created_at_ms": int(launch["created_at"].timestamp() * 1000)
                    if launch and launch["created_at"] else None,
                "created_slot": launch["created_slot"] if launch else None,
                "decoder_version": launch["decoder_version"] if launch else None,
                "launch_completeness": launch["completeness"] if launch else None,
                "feed_gap_detected": not feed_healthy,
                "healthy_provider_count": len(healthy_feeds),
                "reconciled_flow_events_5m": int(launch_flow["reconciled_events_5m"] or 0) if feed_healthy else None,
                # NULL demand counts (related set unknown) stay
                # None: missing evidence, never coerced to 0.
                "organic_buyers_30s": int(launch_flow["organic_buyers_30s"]) if feed_healthy and launch_flow["organic_buyers_30s"] is not None else None,
                "unique_buyers_5m": int(launch_flow["unique_buyers_5m"]) if feed_healthy and launch_flow["unique_buyers_5m"] is not None else None,
                "demand_related_known": bool(launch_flow["demand_related_known"]),
                "demand_as_of_ms": int(launch_flow["demand_as_of_ms"])
                    if launch_flow["demand_as_of_ms"] is not None else None,
                "demand_unknown_reason": (
                    None if launch_flow["demand_related_known"]
                    else "creator_unknown"),
                "demand_diagnostics": {
                    "raw_dual_buyers_30s": int(
                        launch_flow["raw_dual_buyers_30s"] or 0),
                    "raw_dual_buyers_5m": int(
                        launch_flow["raw_dual_buyers_5m"] or 0),
                    "excluded_creator_buyers_5m": int(
                        launch_flow["excluded_creator_buyers_5m"] or 0),
                    "excluded_related_buyers_5m": int(
                        launch_flow["excluded_related_buyers_5m"] or 0),
                    "excluded_wash_buyers_5m": int(
                        launch_flow["excluded_wash_buyers_5m"] or 0),
                },
                "creator_sold_within_60s": True if launch_flow["creator_sold_60s"] is True else None,
                "checkpoint": _json_safe(dict(checkpoint)) if checkpoint else None,
            },
            "missing_reason": (
                "partial_checkpoint_is_not_complete_launch_behaviour"
                if launch is not None or checkpoint is not None
                else "launch_metadata_unavailable_feed_health_only"
            ),
        }
    else:
        components["launch_behaviour"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "launch_behaviour", "data": None,
            "missing_reason": "no_launch_or_checkpoint_or_feed_health",
        }

    # The Rust StrategyInput decoder accepts at most 300 contiguous one-minute candles.
    # Keep the newest bounded window; never let a long-lived token history invalidate
    # the entire evidence envelope merely because the collector retains more history.
    # Newest contiguous mono-provider suffix (batch 20): mixed
    # provenance from an older provider prefix invalidated 238/314
    # hot OHLCV components in production while a complete recent
    # single-provider window sat behind it.
    ordered_candles = _mono_provider_candle_suffix(
        list(reversed(candles))[-300:])
    # Trim a stale-fetched prefix: one old fetch must not poison an
    # otherwise fresh >=35 window (Rust rejects per-row fetch >900 s).
    while len(ordered_candles) > 35 and (now - ordered_candles[0]["fetched_at"]).total_seconds() > 900:
        ordered_candles = ordered_candles[1:]
    # Component provenance must describe when the source data was observed,
    # not when the newest candle interval opened: the newest fetch in the
    # window is when this candle set was last observed. Using the oldest
    # fetch aged the component out whenever any closed (immutable) candle
    # had been fetched earlier, even with a fresh poll. This does not mask
    # stale rows: candle_fetches_fresh below still requires every fetch
    # <=900 s and the newest opened_at <=240 s for status=available, and
    # the Rust decoder independently rejects any per-row fetch >900 s.
    candle_observed_ms = (
        max(int(row["fetched_at"].timestamp() * 1000) for row in ordered_candles)
        if ordered_candles else None
    )
    candle_gaps = [
        int((b["candle_opened_at"] - a["candle_opened_at"]).total_seconds())
        for a, b in zip(ordered_candles, ordered_candles[1:])
    ]
    candle_providers = sorted({
        row["provider"] for row in ordered_candles
        if isinstance(row["provider"], str) and row["provider"].strip()
    })
    candle_provider_consistent = (
        len(candle_providers) == 1
        and all(row["provider"] == candle_providers[0] for row in ordered_candles)
    )
    # A recently fetched database row is not enough: every candle used by the
    # indicator window must itself have fresh provider provenance. Otherwise the
    # Rust decoder would reject the entire envelope instead of treating OHLCV as
    # an explicitly partial component.
    # Closed candles are immutable; per-row fetch age <=120 s was
    # provenance excess no free-tier cadence can sustain for 20 mints.
    # Recency is proven by the newest candle's opened_at; fetch age is
    # bounded at 900 s so a dead poller still fails closed.
    candle_fetches_fresh = bool(ordered_candles) and all(
        0 <= (now - row["fetched_at"]).total_seconds() <= 900
        for row in ordered_candles
    ) and 0 <= (now - ordered_candles[-1]["candle_opened_at"]).total_seconds() <= 240
    candle_history_complete = (
        len(ordered_candles) >= 35 and all(gap == 60 for gap in candle_gaps)
        and candle_provider_consistent and candle_fetches_fresh
    )
    components["ohlcv_history"] = {
        "status": "available" if candle_history_complete else "partial",
        "source": "collector_ohlcv_candles",
        "observed_at_ms": candle_observed_ms,
        "field_path": "ohlcv_history",
        "data": {
            "timeframe_seconds": 60,
            "provider_ids": candle_providers,
            "provider_consistent": candle_provider_consistent,
            "pair_address": ordered_candles[-1]["pair_address"] if ordered_candles else None,
            "count": len(ordered_candles),
            "max_gap_seconds": max(candle_gaps, default=0),
            "candles": [{
                "opened_at_ms": int(row["candle_opened_at"].timestamp() * 1000),
                "open": row["open_usd"], "high": row["high_usd"],
                "low": row["low_usd"], "close": row["close_usd"],
                "volume": row["volume_usd"], "provider": row["provider"],
                "fetched_at_ms": int(row["fetched_at"].timestamp() * 1000),
            } for row in ordered_candles],
        },
        "missing_reason": (
            "mixed_or_missing_candle_provider_provenance"
            if not candle_provider_consistent else
            "stale_candle_provider_provenance"
            if not candle_fetches_fresh else
            "insufficient_or_gapped_closed_candles"
            if not candle_history_complete else None
        ),
    }

    if authority_data is not None:
        authority_observed_ms = int(min(row["observed_at"] for row in authority_rows).timestamp() * 1000)
        components["token_control_and_ownership_risk"] = {
            "status": "partial",
            "source": "collector_mint_authority_observations",
            "observed_at_ms": authority_observed_ms,
            "field_path": "token_control_and_ownership_risk",
            "data": authority_data,
            "missing_reason": "complete_holder_census_beneficial_owner_clusters_and_full_rug_snapshot_unavailable",
        }
    else:
        components["token_control_and_ownership_risk"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_control_and_ownership_risk", "data": None,
            "missing_reason": "two_provider_fresh_mint_authority_quorum_unavailable",
        }

    # Execution venue semantics (collector/execution_venue.py): a fresh
    # Jupiter route quote proves executability for graduated/PumpSwap
    # mints; a pre-graduation bonding-curve mint is proven by the
    # dual-RPC curve net quote instead, because Jupiter does not route
    # it (jupiter_no_route_or_quote_error, hot blockers 2026-12-17).
    # Same thresholds either way; neither producer builds or simulates
    # a transaction, so the component stays partial, execution_ready
    # false. No fresh quote from either venue = missing, fail-closed.
    # Tuple admissibility (2026-12-22): a fresh Jupiter quote whose
    # measured cost is uncomputable/>0.20 or whose impacts exceed
    # the entry bars must not mask a complete curve/PumpSwap tuple
    # already fetched in parallel. Depth is ladder-derived later
    # and cannot be judged here. Same definition as the prewarm
    # intention above (_jupiter_quote_admissible).
    quote_is_fresh, quote_age_ms = _jupiter_quote_admissible(route_quote, now)
    graph_coverage_pct = (
        float(graph["provider_agreement_coverage_pct"])
        if graph is not None and int(graph["evidence_count"] or 0) > 0
        else None
    )
    execution_data = None
    curve_quote = dict(curve_quote_rows[0]) if curve_quote_rows else None
    pumpswap_quote = (
        dict(pumpswap_quote_rows[0]) if pumpswap_quote_rows else None)
    execution_venue = None
    execution_observed_at = None
    # Batch 21 complete-tuple venue choice: judge curve/PumpSwap
    # tuples (with deterministic reserve depth) even when Jupiter
    # is admissible. Jupiter admissible but with no cached ladder
    # depth used to mask a complete local tuple, leaving
    # sell_depth None for the whole envelope. Jupiter still wins
    # when its ladder depth is already cached (no extra turns) or
    # when no local tuple is complete.
    _quorum = execution_quorum_and_costs(
        feed_rows=feed_rows, provider_ids=provider_ids,
        authority_rows=authority_rows,
        graph_coverage_pct=graph_coverage_pct,
        route_quote=None, quote_fresh=False, now=now)
    curve_quote, curve_data = select_valid_curve_quote(
        [dict(row) for row in (curve_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    pumpswap_quote, pumpswap_data = select_valid_pumpswap_quote(
        [dict(row) for row in (pumpswap_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    local_venue = local_data = local_quote = None
    if curve_data is not None and position_lamports is not None \
            and curve_sell_depth_ratio(
                dict(curve_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMP_BONDING_CURVE, curve_data, curve_quote)
    elif pumpswap_data is not None and position_lamports is not None \
            and pumpswap_sell_depth_ratio(
                dict(pumpswap_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMPSWAP, pumpswap_data, pumpswap_quote)
    jupiter_depth_cached = (
        position_lamports is not None
        and cached_sell_depth_ratio(mint, position_lamports, now_ms)
        is not None)
    if quote_is_fresh and (local_data is None or jupiter_depth_cached):
        # Provider quorum and measured all-in round-trip cost (Fix #1):
        # without these the Rust decoder applies fail-closed fallbacks and
        # every candidate fails the execution gates. Gross edge stays None by
        # design (uncalibrated, no closed cohort); see execution_quorum_and_costs.
        # Graph coverage is passed only when graph evidence exists: the
        # aggregate graph row is always present, so a 0.0 there would be a guess.
        execution_data = {
            **execution_quorum_and_costs(
                feed_rows=feed_rows,
                provider_ids=provider_ids,
                authority_rows=authority_rows,
                graph_coverage_pct=graph_coverage_pct,
                route_quote=route_quote,
                quote_fresh=True,
                now=now,
            ),
            "venue": VENUE_JUPITER,
            "quote_provider": route_quote["quote_provider"],
            "quote_age_ms": quote_age_ms,
            "quote_size_sol": str(Decimal(route_quote["quote_size_lamports"]) / Decimal(1_000_000_000)),
            "buy_out_amount_raw": route_quote["buy_out_amount_raw"],
            "buy_router": route_quote["buy_router"],
            "buy_route_labels": _json_value(route_quote["buy_route_labels"]),
            "buy_price_impact_pct": route_quote["buy_price_impact_pct"],
            "buy_fee_bps": route_quote["buy_fee_bps"],
            "buy_fee_mint": route_quote["buy_fee_mint"],
            "sell_out_amount_lamports": route_quote["sell_out_amount_raw"],
            "sell_router": route_quote["sell_router"],
            "sell_route_labels": _json_value(route_quote["sell_route_labels"]),
            "sell_price_impact_pct": route_quote["sell_price_impact_pct"],
            "sell_fee_bps": route_quote["sell_fee_bps"],
            "sell_fee_mint": route_quote["sell_fee_mint"],
            "round_trip_route_return_pct": route_quote["round_trip_route_return_pct"],
            "quote_only": bool(route_quote["quote_only"]),
            "transaction_built": bool(route_quote["transaction_built"]),
            "simulated": bool(route_quote["simulated"]),
            "signature_fee_lamports": route_quote["signature_fee_lamports"],
            "priority_fee_estimate_lamports": route_quote["priority_fee_estimate_lamports"],
            "rent_and_ata_cost_lamports": route_quote["rent_and_ata_cost_lamports"],
            "network_fee_total_lamports": route_quote["network_fee_total_lamports"],
            "network_fees_complete": bool(route_quote["network_fees_complete"]),
            "buy_network_fees": _json_value(route_quote["buy_network_fees"]),
            "sell_network_fees": _json_value(route_quote["sell_network_fees"]),
            "transfer_fee_complete": bool(route_quote["transfer_fee_complete"]),
            "execution_ready": bool(route_quote["execution_ready"]),
            "missing": _json_value(route_quote["missing"]),
            "scope": "jupiter_route_quote_not_simulated_or_fill_guarantee",
        }
        execution_venue = VENUE_JUPITER
        execution_observed_at = route_quote["observed_at"]
    elif curve_data is not None:
        execution_data = curve_data
        execution_venue = VENUE_PUMP_BONDING_CURVE
        execution_observed_at = curve_quote["observed_at"]
    elif pumpswap_data is not None:
        # Graduated (boost) mints: Jupiter cannot route them and
        # the curve is complete, so the dual-RPC PumpSwap producer
        # is the execution venue (2026-12-18). Same thresholds;
        # component stays partial, execution_ready false.
        execution_data = pumpswap_data
        execution_venue = VENUE_PUMPSWAP
        execution_observed_at = pumpswap_quote["observed_at"]
    components["execution_readiness"] = {
        "status": "partial" if execution_data is not None else "missing",
        "source": (
            "jupiter_swap_v2_order" if execution_venue == VENUE_JUPITER
            else CURVE_QUOTE_SOURCE if execution_venue == VENUE_PUMP_BONDING_CURVE
            else PUMPSWAP_QUOTE_SOURCE if execution_venue == VENUE_PUMPSWAP
            else None
        ),
        "observed_at_ms": (
            int(execution_observed_at.timestamp() * 1000)
            if execution_data is not None else None
        ),
        "field_path": "execution_readiness",
        "data": execution_data,
        "missing_reason": (
            "curve_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMP_BONDING_CURVE
            else "pumpswap_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMPSWAP
            else "transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None and execution_data["network_fees_complete"]
            else "network_fee_transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None
            else "no_fresh_size_specific_buy_sell_quote_any_venue"
        ),
    }
    account_risk_has_mark_to_market = bool(
        account_risk_data and account_risk_data.get("mark_to_market_available")
    )
    account_risk_has_open_positions = bool(
        account_risk_data and int(account_risk_data.get("open_position_count", 0)) > 0
    )
    account_risk_status = (
        "available" if account_risk_data is not None
        and (not account_risk_has_open_positions or account_risk_has_mark_to_market)
        else "partial" if account_risk_data is not None else "missing"
    )
    account_risk_reason = (
        "mark_to_market_required_for_open_exposure"
        if account_risk_status == "partial" else
        None if account_risk_data is not None else account_risk_missing_reason
    )
    components["account_risk_snapshot"] = {
        "status": account_risk_status,
        "source": "postgresql_reconciled_paper_fill_ledger" if account_risk_data is not None else None,
        "observed_at_ms": now_ms if account_risk_data is not None else None,
        "field_path": "account_risk_snapshot",
        "data": account_risk_data,
        "missing_reason": account_risk_reason,
    }
    sell_depth_quotes = None
    sell_depth_started = time.monotonic()
    # Sell-depth ladders only for the hot set: a ladder is 5 Jupiter
    # turns and the daemon evaluates 20 candidates/cycle, so laddering
    # everyone demanded ~100 turns/cycle from a ~28/min keyless
    # gateway and starved hot route quotes (2026-12-17). Non-hot
    # candidates cannot validate simultaneous freshness anyway; their
    # depth ratio stays None (fail-closed) until promoted.
    # is_hot_candidate and position_lamports were resolved in phase 1
    # for the ladder prewarm intention; this bounded-wait call joins
    # that same fetch/cache instead of starting a second ladder.
    # Bonding-curve depth is deterministic from the quorum reserves
    # (same multiples/impact cap as the ladder); spending 5 Jupiter
    # turns on a mint Jupiter cannot route only burns the keyless
    # gateway. The ladder remains the depth producer for Jupiter venue
    # (and for unknown venue, where a route may exist).
    curve_depth_ratio = None
    venue_depth_source = None
    if (execution_venue == VENUE_PUMP_BONDING_CURVE
            and position_lamports is not None and curve_quote is not None):
        curve_depth_ratio = curve_sell_depth_ratio(
            dict(curve_quote), position_lamports)
        venue_depth_source = (
            "pump_bonding_curve_quorum_reserves_at_1x_2x_3x_5x_position")
    elif (execution_venue == VENUE_PUMPSWAP
            and position_lamports is not None and pumpswap_quote is not None):
        # Same reserves as the quote, real-reserve payout check
        # included; no Jupiter ladder turns burned on an unroutable
        # boost pool.
        curve_depth_ratio = pumpswap_sell_depth_ratio(
            dict(pumpswap_quote), position_lamports)
        venue_depth_source = (
            "pumpswap_quorum_reserves_at_1x_2x_3x_5x_position")
    if (position_lamports is not None and is_hot_candidate
            and execution_venue not in (VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)):
        # Bounded wait: whatever of the envelope budget the database
        # sections left, capped short. Missing depth is fail-closed
        # (ratio None); queueing unbounded behind other mints' serialized
        # ladders degraded every candidate on the daemon's client
        # timeout, and waiting the full budget still cost ~65 s/cycle
        # (2026-12-17) because each batch waited for ladders that
        # keyless Jupiter completes at ~1 per 11 s. The fetch continues
        # in the background (FIFO interest = candidate score order) and
        # populates the cache for a later cycle; no cycle pays ladder
        # latency beyond the cap.
        wait_seconds = min(
            LADDER_WAIT_CAP_SECONDS,
            max(
                0.0,
                EVIDENCE_ENVELOPE_BUDGET_SECONDS
                - (sell_depth_started - evidence_started),
            ),
        )
        try:
            from .jupiter_gateway import JupiterGateway
            sell_depth_quotes = await quote_sell_depth_ladder(
                mint, position_lamports, now_ms, wait_seconds=wait_seconds,
                gateway=JupiterGateway(request.app[POOL_KEY]),
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            sell_depth_quotes = None
    timings["sell_depth"] = round((time.monotonic() - sell_depth_started) * 1000)
    # Final market re-read (batch 20): the snapshot was read in
    # phase 1, then phase 2 + ladder + assembly consumed the
    # strategy's 2 s source-lag window, so hot snapshots were born
    # stale although the DexScreener poller refreshes hot mints
    # every ~2 s (snapshot stale was the #1 funnel blocker,
    # 1065/2100). One bounded DB re-read at the end; a newer row
    # replaces the market-derived fields and feeds evidence
    # computation. A failed re-read keeps the phase-1 row:
    # fail-closed, never fresher than observed.
    try:
        market_final = await _evidence_section(
            pool, slots, timings, "market_final", _sec_market)
    except Exception:
        market_final = None
    if (market_final is not None and market_final["observed_at"] is not None
            and (market is None or market["observed_at"] is None
                 or market_final["observed_at"] > market["observed_at"])):
        market = market_final
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0))
                                 / Decimal(int(market["sells_m5"])))
        snapshot_component = components.get("token_snapshot") or {}
        snapshot_data = snapshot_component.get("data")
        if not isinstance(snapshot_data, dict):
            snapshot_data = {}
            snapshot_component["data"] = snapshot_data
            snapshot_component["field_path"] = "token_snapshot"
            components["token_snapshot"] = snapshot_component
        snapshot_component["status"] = "partial"
        snapshot_component["source"] = market["source"]
        snapshot_component["observed_at_ms"] = observed_ms
        snapshot_component.pop("missing_reason", None)
        snapshot_data.update({
            "price_usd": market["price_usd"],
            "liquidity_usd": market["liquidity_usd"],
            "volume_m5_usd": market["volume_m5_usd"],
            "volume_h1_usd": market["volume_h1_usd"],
            "price_sol": sol_metrics["price_sol"],
            "liquidity_sol": sol_metrics["liquidity_sol"],
            "market_cap_sol": sol_metrics["market_cap_sol"],
            "market_quote_mint": market["quote_token_address"],
            "buy_sell_ratio": buy_sell_ratio,
            "buys_m5": market["buys_m5"],
            "sells_m5": market["sells_m5"],
            "pair_address": market["pair_address"],
            "liquidity_semantics": (
                "wrapped_sol_quote_side_reserve_not_executable_depth"
                if sol_metrics["liquidity_sol"] is not None
                else "displayed_market_liquidity_not_executable_depth"),
        })
        # Batch 31: a snapshot rescued by this re-read (phase 1 had
        # no market row) was created with market fields only, so
        # authority/top10/holder fields stayed absent and the
        # builder blocked on complete_token_snapshot_controls_and_
        # market in exactly the cycle the re-read rescued. Fill
        # them from the same authority/holder evidence phase 1
        # uses; never overwrite a present value, never invent one.
        for _key, _value in (
            ("mint_authority_active",
             authority_data["mint_authority_active"] if authority_data else None),
            ("freeze_authority_active",
             authority_data["freeze_authority_active"] if authority_data else None),
            ("top10_holder_pct",
             float(holder_data["top10_account_balance_pct"])
             if holder_data and holder_data.get("top10_account_balance_pct") is not None
             else None),
            ("top10_account_balance_pct",
             authority_data["top10_account_balance_pct"] if authority_data else None),
            ("holder_sample_scope",
             authority_data["ownership_distribution_status"] if authority_data else "missing"),
            ("holder_gap_reason",
             authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason),
            ("creator_rug_rate", None),
        ):
            if snapshot_data.get(_key) is None:
                snapshot_data[_key] = _value
    # Batch 21 single evidence clock: market_final is re-read
    # after `now` was fixed, so judging the newer snapshot
    # against the older clock made market_age negative and
    # nulled liquidity_quote/liquidity_60s_ago/drawdown in
    # exactly the hot envelopes batch 20 meant to rescue.
    evidence_now = datetime.now(timezone.utc)
    evidence_fields = compute_strategy_evidence(build_evidence_input(
        now=evidence_now, launch=launch, feed_healthy=feed_healthy, provider_ids=list(provider_ids),
        authority_rows=authority_rows, authority_quorum=authority_data is not None,
        holder_data=holder_data_raw, market=market, route_quote=route_quote,
        launch_flow=launch_flow, fetched=evidence_rows,
        sell_depth_quotes=sell_depth_quotes,
        curve_quote=dict(curve_quote) if curve_quote is not None else None,
        pumpswap_quote=(
            dict(pumpswap_quote) if pumpswap_quote is not None else None),
        sell_depth_ratio=curve_depth_ratio,
        sell_depth_source=venue_depth_source,
        mint=mint, vault_identity=vault_identity,
        # Batch 22: checkpoint sell-quote trio from the same venue
        # tuple as execution/depth, never a fresher-looking other
        # venue with a staler quote.
        preferred_venue=execution_venue,
    ))
    apply_strategy_evidence(components, evidence_fields)
    # Unified execution assessment (layer 5): per-component origin so
    # policy-zero (Jito not routed in PAPER) is distinct from unknown.
    # Batch 27: fee/rent/depth values come from an unsimulated quote
    # payload (priority fee is an estimate, rent is a reserve/deposit
    # figure, depth is ladder/reserve math), so they are estimated,
    # never observed; a complete set is partially_verified, not
    # executable, while simulated=False. Rust recomputes the state
    # from origins and blocks on InsufficientEvidence; entry_allowed
    # here is advisory only. Numbers and gates unchanged.
    _exec = components.get("execution_readiness", {}).get("data")
    if isinstance(_exec, dict):
        from .execution_assessment import assess_execution as _assess
        def _jito_policy(fees):
            return fees.get("jito_policy") if isinstance(fees, dict) else None
        _jito_ok = (_jito_policy(_exec.get("buy_network_fees")) == "not_routed_in_paper"
                    and _jito_policy(_exec.get("sell_network_fees")) == "not_routed_in_paper")
        _quorum_ok = (
            (_exec.get("provider_count") or 0) >= 2
            and (_exec.get("matching_provider_count") or 0) >= 2
            and (_exec.get("mismatched_provider_count") or 0) == 0
            and _exec.get("provider_agreement_coverage_pct") == 100.0)
        from .all_in_cost_model import DECLARED_FAILURE_PRIOR as _prior
        _exec["failure_cost_prior"] = dict(_prior)
        _exec["assessment"] = _assess({
            "route_quote": "observed",
            "network_fees": "estimated" if _exec.get("network_fees_complete") else "unknown",
            "transfer_fee": "observed" if _exec.get("transfer_fee_complete") else "unknown",
            "sell_depth": "estimated" if _exec.get("sell_depth_to_position_ratio") is not None else "unknown",
            "provider_quorum": "observed" if _quorum_ok else "unknown",
            "slot_continuity": "observed" if (_quorum_ok and _exec.get("slot_gap_detected") is False) else "unknown",
            "jito_tip": ({"origin": "policy_zero", "policy_id": "not_routed_in_paper"}
                         if _jito_ok else "unknown"),
            "rent": "estimated" if _exec.get("rent_and_ata_cost_lamports") is not None else "unknown",
        })
        # Batch 27: label the venue rent divergence instead of
        # unifying it (unifying would move costs): Jupiter folds
        # rent into the round-trip cost with no recoverable credit,
        # curve/PumpSwap exclude it as recoverable cash deposit.
        _exec["rent_treatment"] = (
            "included_in_round_trip_cost_not_credited_recoverable"
            if _exec.get("venue") == VENUE_JUPITER
            else "recoverable_cash_deposit_excluded_from_cost"
            if _exec.get("venue") in (
                VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)
            else "unknown_venue_rent_treatment")
    cohort_rows, cohort_excluded_unverified = cohort_result
    cohort_data = _derive_paper_strategy_cohort(
        [dict(row) for row in cohort_rows],
        excluded_unverified=cohort_excluded_unverified)
    components["strategy_cohort"] = {
        "status": "available",
        "source": "postgresql_reconciled_paper_edge_outcomes",
        "observed_at_ms": now_ms,
        "field_path": "strategy_cohort",
        "data": cohort_data,
    }

    # The envelope timestamp is taken here, after the sell-depth ladder and
    # evidence assembly, not at the start of the handler. The ladder alone
    # takes ~8-11 s of paced Jupiter quotes, so a timestamp taken up front
    # arrives stale against the Rust decoder's 10 s envelope window. The
    # component observed_at_ms values keep the earlier evidence-collection
    # time; they are honestly older and are allowed 120 s.
    generated_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    # source_lag_ms recalculated at generation (2026-12-22 batch 2):
    # it was computed when the token_snapshot component was built,
    # before phase-2 reads, the ladder wait and evidence assembly,
    # so the strategy's 2 s lag gate judged a younger snapshot than
    # the one actually delivered. Recompute from the component's
    # observed_at_ms against generated_at_ms, before canonicalising
    # so the digest binds the delivered value. Threshold unchanged.
    _snapshot_component = components.get("token_snapshot") or {}
    _snapshot_data = _snapshot_component.get("data")
    _snapshot_observed_ms = _snapshot_component.get("observed_at_ms")
    if isinstance(_snapshot_data, dict) and isinstance(_snapshot_observed_ms, int):
        _source_lag_ms = max(0, generated_at_ms - _snapshot_observed_ms)
        _snapshot_data["source_lag_ms"] = _source_lag_ms
        _snapshot_data["age_seconds"] = _source_lag_ms // 1000

    # Content-address every component and its provenance. Downstream Rust
    # decisions can persist this digest to bind outcomes to the exact evidence set.
    canonical_components = _json_value(components)
    canonical_bytes = json.dumps(
        canonical_components, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    evidence_digest = hashlib.sha256(canonical_bytes).hexdigest()
    component_statuses = {
        name: value.get("status", "missing")
        for name, value in canonical_components.items()
        if isinstance(value, dict)
    }
    missing_components = sorted(
        name for name, status in component_statuses.items() if status != "available"
    )
    # Field-level diagnostic for the Rust decoder: which typed fields would
    # still fail its is_some()/type checks for this mint. Diagnostic only; it
    # never changes the envelope, the digest, or any gate.
    rust_completeness_gaps = missing_rust_completeness_fields(canonical_components)

    # Slow-envelope attribution at the end of the handler, after the
    # sell-depth ladder: the previous log sat before the ladder, so the
    # section that actually hung envelopes never appeared in it.
    evidence_total_ms = round((time.monotonic() - evidence_started) * 1000)
    launch_slot_coverage = build_launch_slot_coverage(
        int(launch["created_slot"])
        if launch and launch["created_slot"] is not None else None,
        evidence_rows.get("slot_rows") or [],
    )
    event_trace = [{
        "signature": row["signature"],
        "slot": int(row["slot"]),
        "event_indices": _json_value(row["event_indices"]),
        "program_ids": _json_value(row["program_ids"]),
        "relations": _json_value(row["relations"]),
        "event_observed_at_ms": (
            int(row["event_observed_at_ms"])
            if row["event_observed_at_ms"] is not None else None),
        "canonical_received_at_ms": (
            int(row["canonical_received_at_ms"])
            if row["canonical_received_at_ms"] is not None else None),
        "provider_observations": (
            _json_value(row["provider_observations"])
            if row["provider_observations"] is not None else []),
    } for row in event_trace_rows]
    LOG.debug(
        "strategy_input_trace trace_id=%s mint=%s total_ms=%s event_trace_count=%s",
        trace_id, mint[:8], evidence_total_ms, len(event_trace),
    )
    event_trace_digest = hashlib.sha256(json.dumps(
        event_trace, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")).hexdigest()
    if evidence_total_ms > EVIDENCE_SLOW_LOG_MS:
        LOG.warning(
            "strategy_input_evidence_slow mint=%s total_ms=%s sections=%s pending=%s",
            mint[:8], evidence_total_ms,
            " ".join(f"{k}={v}" for k, v in sorted(timings.items(), key=lambda kv: -kv[1])),
            ",".join(name for name in EVIDENCE_SECTIONS if name not in timings) or "-",
        )

    # Hot coincidence ledger (batch 6, observability only): per
    # decision cycle, which component is stale/missing for this hot
    # mint, which producer owns it, and the due->fresh latency when
    # it recovers, reusing the funnel blockers below. Logged for
    # every hot envelope, including a fully fresh one (recovery
    # samples only exist if the fresh cycle is observed).
    if is_hot_candidate:
        _typed_complete = typed_complete_components(
            canonical_components, generated_at_ms=generated_at_ms,
            typed_gaps=rust_completeness_gaps)
        _ledger = component_ledger(
            canonical_components, generated_at_ms=generated_at_ms)
        _recoveries = _HOT_COINCIDENCE_TRACKER.observe(
            mint, _ledger, generated_at_ms=generated_at_ms)
        # Batch 22: api logs at WARNING, so the INFO line never
        # appeared in production. WARNING only count>=5, gated
        # against per-cycle spam, with the missing component,
        # demand and recoveries folded in.
        _emit, _suppressed = _TYPED_COMPLETE_LOG_GATE.observe(
            mint, _typed_complete, generated_at_ms=generated_at_ms)
        if _emit:
            LOG.warning(
                "hot_typed_complete mint=%s count=%d/6 components=%s "
                "missing=%s organic=%s unique=%s gaps=%d "
                "suppressed=%d recovered=%s",
                mint[:8], len(_typed_complete),
                ",".join(_typed_complete) or "-",
                ",".join(name for name in TYPED_COMPONENTS
                         if name not in _typed_complete) or "-",
                evidence_fields.get("organic_buyers_30s"),
                evidence_fields.get("unique_buyers_5m"),
                len(rust_completeness_gaps), _suppressed,
                ",".join(
                    f"{r['component']}:due_to_fresh_ms="
                    f"{r['due_to_fresh_ms']}"
                    for r in _recoveries) or "-")

    # Hot-set field-level attribution: the daemon funnel only counts
    # component blockers, so production could not name which typed
    # field or component age kept a hot mint from validating
    # (2026-12-17: hot=2, evidence_validated=0, no field named).
    # One line per hot envelope with gaps; ages are honest component
    # observed_at ages at envelope generation.
    if is_hot_candidate and (rust_completeness_gaps or missing_components):
        ages = {}
        reasons = {}
        for name, value in canonical_components.items():
            if not isinstance(value, dict):
                continue
            observed = value.get("observed_at_ms")
            if isinstance(observed, int) and observed > 0:
                ages[name] = max(0, generated_at_ms - observed)
            if value.get("missing_reason"):
                reasons[name] = value["missing_reason"]
        holder_age_ms = (
            max(0, int((now - min(
                row["observed_at"] for row in holder_rows
            )).total_seconds() * 1000))
            if holder_rows and all(
                row["observed_at"] is not None for row in holder_rows)
            else None
        )
        coverage_gap_reason = "-"
        created_slot = launch["created_slot"] if launch else None
        if created_slot is not None:
            by_slot = {}
            for row in (evidence_rows.get("slot_rows") or []):
                slot = int(row["slot"])
                # Mint-scoped row wins over the global row for the
                # same slot when it is complete or names a reason.
                if slot not in by_slot or row.get("complete") or row.get("gap_reason"):
                    by_slot[slot] = row
            parts = []
            for offset in (0, 1, 2):
                slot = int(created_slot) + offset
                row = by_slot.get(slot)
                if row is None:
                    parts.append(f"+{offset}:no_coverage_row")
                elif not row.get("complete"):
                    parts.append(f"+{offset}:{row.get('gap_reason') or 'incomplete'}")
            coverage_gap_reason = ",".join(parts) or "complete"
        mint_age_ms = (
            max(0, int((now - launch["created_at"]).total_seconds() * 1000))
            if launch and launch["created_at"] is not None else None
        )
        age_gated = age_gated_missing_fields(
            rust_completeness_gaps, mint_age_ms)
        LOG.warning(
            "hot_evidence_gaps mint=%s missing_components=%s "
            "component_statuses=%s "
            "missing_fields=%s component_age_ms=%s missing_reasons=%s "
            "holder_gap_reason=%s holder_age_ms=%s "
            "holder_top20_accounted_pct=%s "
            "related_observed_pct=%s related_bound_pct=%s "
            "top1_pct=%s top5_pct=%s top10_pct=%s "
            "vault_exclusion=%s coverage_gap_reason=%s "
            "creator_rug_rate=%s creator_prior_count=%s "
            "creator_prior_detail_examined=%s permanent_delegate=%s "
            "unique_buyers_5m=%s organic_buyers_30s=%s "
            "dual_flow_events_5m=%s execution_venue=%s "
            "execution_quote_age_ms=%s mint_age_ms=%s "
            "age_gated_missing_fields=%s",
            mint[:8],
            ",".join(missing_components) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(component_statuses.items())) or "-",
            ",".join(rust_completeness_gaps) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(ages.items())) or "-",
            ",".join(f"{k}:{v}" for k, v in sorted(reasons.items())) or "-",
            holder_gap_reason or "-",
            holder_age_ms if holder_age_ms is not None else "-",
            evidence_fields.get("holder_top20_accounted_pct"),
            evidence_fields.get("related_wallet_observed_supply_pct"),
            evidence_fields.get("related_wallet_residual_bound_pct"),
            evidence_fields.get("top1_holder_pct"),
            evidence_fields.get("top5_holder_pct"),
            evidence_fields.get("top10_holder_pct"),
            (
                lambda v: (
                    f"{v.get('venue')}:vault_pct={v.get('vault_supply_pct')}"
                    f":top10_incl={v.get('top10_incl_vault_pct')}"
                    if v.get("status") == "excluded_proven_dual_rpc"
                    else f"not_proven:{v.get('reason')}"
                )
            )(evidence_fields.get("holder_vault_exclusion") or {}),
            coverage_gap_reason,
            evidence_fields.get("creator_rug_rate"),
            evidence_fields.get("creator_prior_count"),
            evidence_fields.get("creator_prior_detail_examined"),
            evidence_fields.get("permanent_delegate"),
            evidence_fields.get("unique_buyers"),
            evidence_fields.get("organic_buyers_30s"),
            (int(launch_flow["reconciled_events_5m"] or 0)
             if launch_flow else None),
            execution_venue,
            (max(0, int((now - execution_observed_at).total_seconds() * 1000))
             if execution_observed_at is not None else None),
            mint_age_ms if mint_age_ms is not None else "-",
            ",".join(age_gated) or "-",
        )

    return web.json_response({
        "schema_version": 1,
        "contract_id": "pumppilot.strategy-input.v1",
        "mint": mint,
        "trace_id": trace_id,
        "trace_clock_domain": "collector_process_monotonic_for_durations_utc_wall_for_timestamps",
        "monotonic_clock_host_boot_id": API_HOST_BOOT_ID,
        "monotonic_clock_time_namespace_id": API_TIME_NAMESPACE_ID,
        "request_received_monotonic_ns": request_received_monotonic_ns,
        "trace_timestamp_clock_domains": {
            "request_received_at_ms": "collector_host_utc_wall",
            "request_received_monotonic_ns": "collector_linux_clock_monotonic",
            "monotonic_clock_host_boot_id": "linux_boot_id",
            "monotonic_clock_time_namespace_id": "linux_time_namespace_id",
            "generated_at_ms": "collector_host_utc_wall",
            "event_observed_at_ms": "chain_observed_utc",
            "canonical_received_at_ms": "collector_host_utc_wall",
            "source_observed_at_ms": "chain_observed_utc",
            "collector_received_at_ms": "collector_host_utc_wall",
            "raw_notification_received_at_ms": "collector_host_utc_wall",
            "stream_received_monotonic_ns": "collector_linux_clock_monotonic",
            "host_boot_id": "linux_boot_id",
            "time_namespace_id": "linux_time_namespace_id",
            "transaction_fetched_at_ms": "postgres_utc_wall",
            "decode_started_at_ms": "postgres_utc_wall",
            "decode_completed_at_ms": "postgres_utc_wall",
        },
        "request_received_at_ms": request_received_at_ms,
        "server_duration_ms": evidence_total_ms,
        "server_timings_ms": timings,
        "event_trace_status": "available" if event_trace else "unknown",
        "event_trace_window_seconds": 300,
        "event_trace_limit": 12,
        "event_trace_digest": event_trace_digest,
        "event_trace": event_trace,
        "launch_slot_coverage": launch_slot_coverage,
        "generated_at_ms": generated_at_ms,
        "evidence_digest": evidence_digest,
        "component_statuses": component_statuses,
        "missing_components": missing_components,
        "missing_rust_completeness_fields": rust_completeness_gaps,
        "components": canonical_components,
        "entry_authorization_supported": False,
        "decision": "WATCH_ONLY_UNTIL_ALL_TYPED_COMPONENTS_AND_PROVENANCE_VALIDATE",
        "limitations": {
            "displayed_liquidity_is_not_executable_depth": True,
            # Venue semantics: the bonding-curve net quote IS a
            # size-specific sell quote (dual-RPC quorum reserves + fee
            # schedule); it is still not a simulated/fill-guaranteed
            # execution, and neither is the Jupiter route quote.
            "bonding_curve_quote_is_not_a_size_specific_sell_quote": False,
            "execution_quote_is_not_simulated_or_fill_guarantee": True,
            "partial_launch_checkpoint_is_not_complete_behaviour": True,
            "absent_values_are_null_not_defaults": True,
            "sell_depth_to_position_ratio_from_quoted_multiples": True,
        },
    })


async def internal_confirmed_trade_events(request: web.Request) -> web.Response:
    """Read-only, keyset-paginated Pump TradeEvents corroborated by both active RPC providers.

    This endpoint is an observation feed only. It never authorizes StrategyInput,
    PAPER fills, quotes, or execution. Events without a deterministic transaction
    index or exact cross-provider field agreement are deliberately withheld.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = int(request.query.get("limit", "100"))
        if not 1 <= limit <= 500:
            raise ValueError
        cursor_values = [
            request.query.get("after_slot"),
            request.query.get("after_transaction_index"),
            request.query.get("after_event_index"),
        ]
        if any(value is not None for value in cursor_values):
            if any(value is None for value in cursor_values):
                raise ValueError
            after_slot, after_tx, after_event = (
                int(cursor_values[0]), int(cursor_values[1]), int(cursor_values[2])
            )
            if min(after_slot, after_tx, after_event) < 0:
                raise ValueError
        else:
            after_slot = after_tx = after_event = 0
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_cursor_or_limit")

    provider_ids = list(configured_provider_ids())
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": "two_configured_independent_providers_required",
            "provider_ids": [], "events": [], "next_cursor": None,
        })
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        providers = await conn.fetch(
            """SELECT provider_id, last_heartbeat_at
               FROM collector_feeds
               WHERE provider_id=ANY($1::text[]) AND enabled=TRUE
                 AND connected=TRUE AND integrity_blocked=FALSE
                 AND last_heartbeat_at >= now()-interval '30 seconds'
               ORDER BY provider_id""",
            provider_ids,
        )
        if len(providers) != 2:
            return web.json_response({
                "schema_version": 1, "status": "degraded",
                "reason": "two_fresh_independent_providers_required",
                "provider_ids": provider_ids, "events": [], "next_cursor": None,
            })
        # The block transaction index is ordering metadata observed by the
        # Yellowstone transport for provider A; provider B's HTTP view does
        # not carry it. Require exact dual-provider payload agreement plus at
        # least one index, and reject conflicting non-null indexes. Copying
        # A's index onto B's row would falsify provenance, while requiring it
        # on both rows makes the real worker output permanently unusable.
        gap = await conn.fetchrow(
            """WITH grouped AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        COUNT(DISTINCT slot) AS slot_variants,
                        MIN(transaction_index) AS transaction_index,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
               ), provider_gaps AS (
                 SELECT slot,transaction_index,event_index,
                        CASE
                          WHEN index_variants = 0
                            THEN 'recent_trade_event_missing_transaction_index'
                          WHEN index_variants <> 1
                            THEN 'provider_transaction_index_mismatch'
                          WHEN slot_variants <> 1 THEN 'provider_slot_mismatch'
                          WHEN provider_count <> 2
                            THEN 'provider_observation_missing'
                          ELSE 'provider_payload_mismatch' END AS reason
                 FROM grouped
                 WHERE (slot > $2 OR transaction_index IS NULL
                        OR (transaction_index,event_index) > ($3::bigint,$4::integer))
                   AND (provider_count <> 2 OR payload_variants <> 1
                        OR slot_variants <> 1 OR index_variants <> 1)
               ), coverage_gaps AS (
                 SELECT g.slot,g.transaction_index,g.event_index,
                        'slot_coverage_incomplete'::text AS reason
                 FROM grouped g
                 JOIN collector_slot_coverage sc ON sc.slot=g.slot
                 WHERE g.transaction_index IS NOT NULL AND sc.complete IS FALSE
                   AND (g.slot,g.transaction_index,g.event_index)>
                       ($2::bigint,$3::bigint,$4::integer)
               )
               SELECT slot,transaction_index,event_index,reason
               FROM (
                 SELECT * FROM provider_gaps
                 UNION ALL
                 SELECT * FROM coverage_gaps
               ) unresolved
               ORDER BY slot,transaction_index NULLS FIRST,event_index
               LIMIT 1""",
            provider_ids, after_slot, after_tx, after_event,
        )
        rows = await conn.fetch(
            """WITH corroborated AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        MIN(transaction_index) AS transaction_index,
                        MIN(mint) AS mint, MIN(user_wallet) AS user_wallet,
                        MIN(fee_recipient) AS fee_recipient,
                        BOOL_AND(is_buy) AS is_buy,
                        MIN(sol_amount)::text AS sol_amount,
                        MIN(token_amount)::text AS token_amount,
                        MIN(virtual_sol_reserves)::text AS virtual_sol_reserves,
                        MIN(virtual_token_reserves)::text AS virtual_token_reserves,
                        MIN(real_sol_reserves)::text AS real_sol_reserves,
                        MIN(real_token_reserves)::text AS real_token_reserves,
                        MIN(fee_basis_points) AS fee_basis_points,
                        MIN(fee)::text AS fee, MIN(creator) AS creator,
                        MIN(creator_fee_basis_points) AS creator_fee_basis_points,
                        MIN(creator_fee)::text AS creator_fee,
                        MIN(block0_fee)::text AS block0_fee,
                        MIN(quote_mint) AS quote_mint, MIN(ix_name) AS ix_name,
                        MIN(event_timestamp) AS event_timestamp,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT slot) AS slot_variants,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
                 HAVING COUNT(DISTINCT provider_id)=2
                    AND COUNT(DISTINCT slot)=1
                    AND COUNT(DISTINCT transaction_index)=1
                    AND COUNT(DISTINCT ROW(
                      mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                      virtual_sol_reserves,virtual_token_reserves,
                      real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                      creator,creator_fee_basis_points,creator_fee,block0_fee,
                      quote_mint,ix_name,event_timestamp
                    ))=1
               )
               SELECT c.*, sc.complete AS slot_coverage_complete,
                      sc.gap_reason AS slot_coverage_gap_reason
               FROM corroborated c
               LEFT JOIN collector_slot_coverage sc ON sc.slot=c.slot
               WHERE (c.slot,c.transaction_index,c.event_index)>($2::bigint,$3::bigint,$4::integer)
                 AND ($6::bigint IS NULL OR c.slot < $6::bigint OR
                      ($7::bigint IS NOT NULL AND
                       (c.slot,c.transaction_index,c.event_index)<($6::bigint,$7::bigint,$8::integer)))
               ORDER BY c.slot,c.transaction_index,c.event_index
               LIMIT $5""",
            provider_ids, after_slot, after_tx, after_event, limit,
            gap["slot"] if gap else None, gap["transaction_index"] if gap else None,
            gap["event_index"] if gap else None,
        )
    events = [{
        "signature": row["signature"], "event_index": int(row["event_index"]),
        "slot": int(row["slot"]), "transaction_index": int(row["transaction_index"]),
        "mint": row["mint"], "user_wallet": row["user_wallet"],
        "fee_recipient": row["fee_recipient"], "is_buy": row["is_buy"],
        "sol_amount": row["sol_amount"], "token_amount": row["token_amount"],
        "virtual_sol_reserves": row["virtual_sol_reserves"],
        "virtual_token_reserves": row["virtual_token_reserves"],
        "real_sol_reserves": row["real_sol_reserves"],
        "real_token_reserves": row["real_token_reserves"],
        "fee_basis_points": int(row["fee_basis_points"]), "fee": row["fee"],
        "creator": row["creator"],
        "creator_fee_basis_points": int(row["creator_fee_basis_points"]),
        "creator_fee": row["creator_fee"], "block0_fee": row["block0_fee"],
        "quote_mint": row["quote_mint"], "ix_name": row["ix_name"],
        "event_timestamp": int(row["event_timestamp"]), "provider_count": 2,
        "slot_coverage_complete": row["slot_coverage_complete"],
        "slot_coverage_gap_reason": row["slot_coverage_gap_reason"],
    } for row in rows]
    next_cursor = None
    if len(events) == limit:
        last = events[-1]
        next_cursor = {
            "after_slot": last["slot"],
            "after_transaction_index": last["transaction_index"],
            "after_event_index": last["event_index"],
        }
    if gap is not None and not events:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": gap["reason"], "blocking_gap": {
                "slot": int(gap["slot"]),
                "transaction_index": (
                    int(gap["transaction_index"])
                    if gap["transaction_index"] is not None else None
                ),
                "event_index": int(gap["event_index"]),
                "reason": gap["reason"],
            },
            "provider_ids": provider_ids, "events": [], "next_cursor": None,
            "execution_authorized": False,
        })
    return web.json_response({
        "schema_version": 1, "status": "ok", "provider_ids": provider_ids,
        "ordering": ["slot", "transaction_index", "event_index"],
        "events": events, "next_cursor": next_cursor,
        "blocking_gap": None if gap is None else {
            "slot": int(gap["slot"]),
            "transaction_index": (
                int(gap["transaction_index"])
                if gap["transaction_index"] is not None else None
            ),
            "event_index": int(gap["event_index"]),
            "reason": gap["reason"],
        },
        "execution_authorized": False,
    })



async def internal_trade_event_journal_ingest(request: web.Request) -> web.Response:
    """Atomically persist a corroborated feed page and advance its durable cursor.

    The journal is the recovery source for CurveMirror: a daemon restart must
    replay this append-only journal before consuming beyond the cursor.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        events = payload.get("events")
        cursor = payload.get("cursor")
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(events, list) or not 1 <= len(events) <= 100
                or not isinstance(cursor, dict)):
            raise ValueError
        last = tuple(cursor.get(key) for key in
                     ("slot", "transaction_index", "event_index"))
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in last):
            raise ValueError
        previous = None
        for event in events:
            if not isinstance(event, dict):
                raise ValueError
            key = (event.get("slot"), event.get("transaction_index"), event.get("event_index"))
            if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in key):
                raise ValueError
            required_fields = (
                "mint", "user_wallet", "fee_recipient", "is_buy", "sol_amount",
                "token_amount", "virtual_sol_reserves", "virtual_token_reserves",
                "real_sol_reserves", "real_token_reserves", "fee_basis_points",
                "fee", "creator", "creator_fee_basis_points", "creator_fee",
                "block0_fee", "quote_mint", "ix_name", "event_timestamp",
            )
            if (event.get("provider_count") != 2
                    or not isinstance(event.get("signature"), str)
                    or not event["signature"]
                    or any(field not in event for field in required_fields)
                    or not isinstance(event.get("is_buy"), bool)
                    or any(not isinstance(event.get(field), str) or not event[field]
                           for field in ("mint", "user_wallet", "fee_recipient", "creator"))
                    or any(isinstance(event.get(field), bool) or not isinstance(event.get(field), int)
                           or event[field] < 0 for field in
                           ("fee_basis_points", "creator_fee_basis_points", "event_timestamp"))):
                raise ValueError
            if previous is not None and key <= previous:
                raise ValueError
            if key > last:
                raise ValueError
            previous = key
        if previous is None or previous != last:
            raise ValueError
        if len(raw) > 60 * 1024:
            raise ValueError
    except (ValueError, TypeError, json.JSONDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_batch")

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors
                   (runtime_id,last_slot,last_transaction_index,last_event_index)
                   VALUES($1,0,0,0) ON CONFLICT(runtime_id) DO NOTHING""",
                runtime_id,
            )
            current = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          epoch_anchor_slot,epoch_status,epoch_mint_scope_policy
                   FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if current["epoch_status"] == "active_research" and (
                current["epoch_mint_scope_policy"] != "post_anchor_verified_launches"
                or any(event["slot"] <= int(current["epoch_anchor_slot"]) for event in events)
            ):
                raise web.HTTPConflict(text="trade_event_outside_research_epoch_scope")
            current_key = (current["last_slot"], current["last_transaction_index"],
                           current["last_event_index"])
            if last <= current_key:
                # A retry behind or at the durable cursor is accepted only when
                # every row already exists byte-for-byte; never backfill history.
                for event in events:
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2
                             AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"],
                    )
                    if stored is None:
                        raise web.HTTPConflict(text="trade_event_stale_batch_contains_new_rows")
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
            else:
                first_key = (events[0]["slot"], events[0]["transaction_index"],
                             events[0]["event_index"])
                if first_key <= current_key:
                    raise web.HTTPConflict(text="trade_event_batch_overlaps_cursor")
                for event in events:
                    event_payload = json.dumps(event, separators=(",", ":"), sort_keys=True)
                    await conn.execute(
                        """INSERT INTO collector_runtime_trade_event_journal
                           (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                           VALUES($1,$2,$3,$4,$5,$6::jsonb)
                           ON CONFLICT(runtime_id,slot,transaction_index,event_index) DO NOTHING""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"], event["signature"], event_payload,
                    )
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2 AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"], event["event_index"],
                    )
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
                    # Preserve legacy append behavior while its checkpoint remains
                    # consumer-unauthorized; invalidated epochs never mutate snapshots.
                    epoch_mint_eligible = current["epoch_status"] != "invalidated"
                    if current["epoch_status"] == "active_research":
                        # A research epoch must never fall back to legacy
                        # snapshot insertion when the provider quorum is absent.
                        epoch_mint_eligible = False
                        providers = configured_provider_ids()
                        if len(providers) == 2:
                            epoch_mint_eligible = bool(await conn.fetchval(
                                """SELECT EXISTS(
                                     SELECT 1
                                     FROM token_launches l
                                     JOIN collector_decoded_events d
                                       ON d.mint=l.mint AND d.slot=l.created_slot
                                      AND d.relation='created' AND d.program_id=$3
                                     JOIN collector_global_finalized_slot_evidence e
                                       ON e.slot=l.created_slot AND e.status='complete'
                                     WHERE l.mint=$1 AND l.created_slot>$2
                                       AND l.completeness='complete' AND l.program_id=$3
                                       AND EXISTS (
                                         SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                                         WHERE tx->>'signature'=d.signature
                                       )
                                       AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.block_provider_ids)=2
                                       AND cardinality(e.block_operator_ids)=2
                                       AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                                       AND cardinality(e.block_endpoint_hosts)=2
                                       AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                                       AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.decode_provider_ids)=2
                                       AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                                       AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                                       AND e.terminal_outcomes->d.signature->>$4='decoded'
                                       AND e.terminal_outcomes->d.signature->>$5='decoded'
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                                       AND $6::bigint>=l.created_slot
                                   )""",
                                event["mint"], int(current["epoch_anchor_slot"]),
                                PUMP_PROGRAM_ID, providers[0], providers[1], event["slot"],
                            ))
                    if epoch_mint_eligible:
                        inserted = await conn.fetchval(
                            """INSERT INTO collector_runtime_trade_event_mirror_state
                               (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                               VALUES($1,$2,$3,$4,$5,$6::jsonb)
                               ON CONFLICT(runtime_id,mint) DO NOTHING
                               RETURNING 1""",
                            runtime_id, event["mint"], event["slot"], event["transaction_index"],
                            event["event_index"], event_payload,
                        )
                        if inserted:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_cursors
                                   SET mirror_state_count=mirror_state_count+1
                                   WHERE runtime_id=$1""",
                                runtime_id,
                            )
                        else:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_mirror_state
                                   SET slot=$3,transaction_index=$4,event_index=$5,
                                       event_payload=$6::jsonb,updated_at=now()
                                   WHERE runtime_id=$1 AND mint=$2
                                     AND (slot,transaction_index,event_index)<($3,$4,$5)""",
                                runtime_id, event["mint"], event["slot"], event["transaction_index"],
                                event["event_index"], event_payload,
                            )
                # Prune only when a newly-seen mint pushes the durable snapshot
                # beyond 50k. The eviction index supplies the oldest excess keys.
                state_count = await conn.fetchval(
                    """SELECT mirror_state_count FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                excess = max(0, int(state_count or 0) - 50_000)
                if excess:
                    oldest = await conn.fetch(
                        """SELECT mint FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1
                           ORDER BY slot ASC,transaction_index ASC,event_index ASC,mint ASC
                           LIMIT $2""",
                        runtime_id, excess,
                    )
                    mints_to_prune = [row["mint"] for row in oldest]
                    if len(mints_to_prune) != excess:
                        raise web.HTTPInternalServerError(text="trade_event_mirror_state_count_mismatch")
                    await conn.execute(
                        """DELETE FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1 AND mint=ANY($2::text[])""",
                        runtime_id, mints_to_prune,
                    )
                    await conn.execute(
                        """UPDATE collector_runtime_trade_event_cursors
                           SET mirror_state_count=mirror_state_count-$2
                           WHERE runtime_id=$1""",
                        runtime_id, excess,
                    )
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET last_slot=$2,last_transaction_index=$3,last_event_index=$4,
                           updated_at=now()
                       WHERE runtime_id=$1""",
                    runtime_id, *last,
                )
    return web.json_response({"status": "persisted", "runtime_id": runtime_id,
                              "cursor": {"slot": last[0], "transaction_index": last[1],
                                         "event_index": last[2]},
                              "event_count": len(events)})


async def internal_trade_event_journal_read(request: web.Request) -> web.Response:
    """Read the durable append-only journal in deterministic keyset order."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        runtime_id = request.query.get("runtime_id", "")
        limit = int(request.query.get("limit", "100"))
        after = tuple(int(request.query.get(key, "0")) for key in
                      ("after_slot", "after_transaction_index", "after_event_index"))
        if (not runtime_id or len(runtime_id) > 96 or not 1 <= limit <= 500
                or min(after) < 0):
            raise ValueError
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_cursor")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            rows = await conn.fetch(
                """SELECT event_payload FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1 AND
                     (slot,transaction_index,event_index)>($2,$3,$4)
                   ORDER BY slot,transaction_index,event_index LIMIT $5""",
                runtime_id, *after, limit,
            )
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
    events = [json.loads(row["event_payload"]) if isinstance(row["event_payload"], str) else row["event_payload"] for row in rows]
    next_cursor = None
    if len(events) == limit:
        last_event = events[-1]
        next_cursor = {"after_slot": last_event["slot"],
                       "after_transaction_index": last_event["transaction_index"],
                       "after_event_index": last_event["event_index"]}
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor,
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
    })


async def internal_trade_event_mirror_state_read(request: web.Request) -> web.Response:
    """Read the bounded latest-per-mint snapshot using an authenticated body cursor."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id", "")
        after_mint = payload.get("after_mint", "")
        if after_mint is None:
            after_mint = ""
        limit = payload.get("limit", 500)
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(after_mint, str) or len(after_mint) > 44
                or (after_mint and (
                    not 32 <= len(after_mint) <= 44
                    or any(char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
                           for char in after_mint)
                ))
                or isinstance(limit, bool) or not isinstance(limit, int)
                or not 1 <= limit <= 500):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_state_cursor")
    pool = request.app[POOL_KEY]
    snapshot_generation = None
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,mirror_state_count,
                          checkpoint_version,snapshot_generation,safe_prefix_slot,
                          safe_prefix_transaction_index,safe_prefix_event_index,
                          safe_prefix_valid,checkpoint_invalidated,invalidation_reason,
                          provider_quorum_state,slot_coverage_state,checkpoint_updated_at,
                          active_epoch_id,epoch_anchor_slot,epoch_anchor_blockhash,
                          epoch_mint_scope_policy,epoch_consumer_authorized,epoch_status
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            if cursor is not None and cursor["epoch_status"] == "active_research":
                providers = configured_provider_ids()
                if len(providers) != 2:
                    providers = ("", "")
                # The append-only journal is authoritative for recovery. A
                # trade can be journaled before its launch/decode evidence is
                # complete; when that evidence arrives later, derive the
                # latest-per-mint snapshot from the journal instead of silently
                # losing that earlier trade because no snapshot row existed.
                eligible_latest = """
                    WITH eligible_latest AS (
                        SELECT DISTINCT ON (j.event_payload->>'mint')
                               j.event_payload->>'mint' AS mint,
                               j.slot,j.transaction_index,j.event_index,
                               j.event_payload
                        FROM collector_runtime_trade_event_journal j
                        JOIN token_launches l
                          ON l.mint=j.event_payload->>'mint'
                        JOIN collector_decoded_events d
                          ON d.mint=l.mint AND d.slot=l.created_slot
                         AND d.relation='created' AND d.program_id=$2
                        JOIN collector_global_finalized_slot_evidence e
                          ON e.slot=l.created_slot AND e.status='complete'
                        WHERE j.runtime_id=$1
                          AND l.created_slot>$3
                          AND l.completeness='complete' AND l.program_id=$2
                          AND EXISTS (
                              SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                              WHERE tx->>'signature'=d.signature
                          )
                          AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.block_provider_ids)=2
                          AND cardinality(e.block_operator_ids)=2
                          AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                          AND cardinality(e.block_endpoint_hosts)=2
                          AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                          AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.decode_provider_ids)=2
                          AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                          AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                          AND e.terminal_outcomes->d.signature->>$4='decoded'
                          AND e.terminal_outcomes->d.signature->>$5='decoded'
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                          AND j.slot>=l.created_slot
                        ORDER BY j.event_payload->>'mint',
                                 j.slot DESC,j.transaction_index DESC,j.event_index DESC
                    ),
                    eligible_bounded AS (
                        SELECT mint,slot,transaction_index,event_index,event_payload
                        FROM eligible_latest
                        ORDER BY slot DESC,transaction_index DESC,event_index DESC,mint DESC
                        LIMIT 50000
                    )
                """
                rows = await conn.fetch(
                    eligible_latest + """
                    SELECT mint,event_payload FROM eligible_bounded
                    WHERE mint>$6 ORDER BY mint LIMIT $7
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1], after_mint, limit,
                )
                snapshot_meta = await conn.fetchrow(
                    eligible_latest + """
                    SELECT COUNT(*) AS state_count,
                           ('x'||substr(md5(COALESCE(
                               string_agg(mint||':'||event_payload::text,E'\\n' ORDER BY mint), ''
                           )),1,15))::bit(60)::bigint AS snapshot_generation
                    FROM eligible_bounded
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1],
                )
                state_count = int(snapshot_meta["state_count"] or 0)
                # Research snapshots are derived from journal + eligibility
                # evidence. A finalized block-evidence insert can make an old
                # journal row eligible without mutating launch/decode rows or
                # the legacy materialized table, so fence page reads with a
                # deterministic content generation over the complete snapshot.
                snapshot_generation = int(snapshot_meta["snapshot_generation"] or 0)
            elif cursor is not None and cursor["epoch_status"] == "invalidated":
                rows = []
                state_count = 0
            else:
                rows = await conn.fetch(
                    """SELECT mint,event_payload
                       FROM collector_runtime_trade_event_mirror_state
                       WHERE runtime_id=$1 AND mint>$2
                       ORDER BY mint LIMIT $3""",
                    runtime_id, after_mint, limit,
                )
                state_count = 0 if cursor is None else int(cursor["mirror_state_count"])
    events = [
        json.loads(row["event_payload"]) if isinstance(row["event_payload"], str)
        else row["event_payload"] for row in rows
    ]
    next_cursor = events[-1]["mint"] if len(events) == limit else None
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor, "state_count": int(state_count or 0),
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
        "checkpoint": {
            "version": 1 if cursor is None else int(cursor["checkpoint_version"]),
            "snapshot_generation": (
                0 if cursor is None else int(cursor["snapshot_generation"])
            ) if snapshot_generation is None else snapshot_generation,
            "safe_prefix": None if cursor is None else {
                "slot": int(cursor["safe_prefix_slot"]),
                "transaction_index": int(cursor["safe_prefix_transaction_index"]),
                "event_index": int(cursor["safe_prefix_event_index"]),
            },
            "safe_prefix_valid": False if cursor is None else bool(cursor["safe_prefix_valid"]),
            "invalidated": True if cursor is None else bool(cursor["checkpoint_invalidated"]),
            "invalidation_reason": "checkpoint_missing" if cursor is None else cursor["invalidation_reason"],
            "provider_quorum_state": {} if cursor is None else cursor["provider_quorum_state"],
            "slot_coverage_state": {} if cursor is None else cursor["slot_coverage_state"],
            "updated_at": None if cursor is None else cursor["checkpoint_updated_at"].isoformat(),
            "epoch": None if cursor is None or cursor["active_epoch_id"] is None else {
                "epoch_id": str(cursor["active_epoch_id"]),
                "status": cursor["epoch_status"],
                "anchor_slot": int(cursor["epoch_anchor_slot"]),
                "anchor_blockhash": cursor["epoch_anchor_blockhash"],
                "mint_scope_policy": cursor["epoch_mint_scope_policy"],
                "consumer_authorized": bool(cursor["epoch_consumer_authorized"]),
            },
            "consumer_authorized": False if cursor is None else bool(cursor["epoch_consumer_authorized"]),
        },
    })


async def internal_trade_event_mirror_state_invalidate(request: web.Request) -> web.Response:
    """Fail closed on rollback, provider disagreement, late hydration or coverage revision."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        rollback_slot = payload.get("rollback_slot")
        reason = payload.get("reason")
        allowed = {"fork_rollback", "provider_disagreement", "late_hydration",
                   "slot_coverage_revision", "operator_invalidation"}
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or isinstance(rollback_slot, bool) or not isinstance(rollback_slot, int)
                or rollback_slot < 0 or reason not in allowed):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_invalidation")
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            cursor = await conn.fetchrow(
                """SELECT runtime_id FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if cursor is None:
                raise web.HTTPNotFound(text="trade_event_mirror_checkpoint_missing")
            deleted = await conn.fetchval(
                """WITH removed AS (
                     DELETE FROM collector_runtime_trade_event_mirror_state
                     WHERE runtime_id=$1 AND slot >= $2 RETURNING 1
                   ) SELECT count(*) FROM removed""",
                runtime_id, rollback_slot,
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET checkpoint_invalidated=TRUE,safe_prefix_valid=FALSE,
                       invalidation_reason=$2,
                       mirror_state_count=mirror_state_count-$3,
                       epoch_status=CASE WHEN active_epoch_id IS NULL
                                         THEN epoch_status ELSE 'invalidated' END,
                       epoch_consumer_authorized=FALSE,
                       checkpoint_updated_at=now()
                   WHERE runtime_id=$1""",
                runtime_id, reason, int(deleted or 0),
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_epochs
                   SET status='invalidated',consumer_authorized=FALSE,
                       invalidated_at=now(),invalidation_reason=$2
                   WHERE runtime_id=$1 AND status='active_research'""",
                runtime_id, reason,
            )
    return web.json_response({
        "status": "invalidated", "runtime_id": runtime_id,
        "reason": reason, "rollback_slot": rollback_slot,
        "removed_snapshot_mints": int(deleted or 0),
        "safe_prefix_valid": False, "execution_authorized": False,
    })


def _holder_accounts_digest(first, second) -> str:
    import hashlib
    payload = json.dumps([_json_value(first), _json_value(second)],
                         sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def _census_revalidation(rows, now):
    """Revalidate a persisted dual census before it may raise the bound.

    The producer's status='available' is never trusted alone
    (2026-12-19): both rows must carry distinct census witnesses,
    fresh (<=120 s) observations, slot spread <=32, accounted
    tolerance 0.50pp via census_agreement, and census_supply_raw
    (migration 122) exactly equal to the sample supply on each row.
    Anything else fails closed with a named reason and the top-20
    arithmetic bound stays. Returns (ok, reason, accounted_raw).
    """
    rows = [dict(row) for row in rows]
    if len(rows) != 2:
        return False, "census_witness_count", None, None, None
    witnesses = [row.get("census_provider_id") for row in rows]
    if not all(isinstance(w, str) and w for w in witnesses):
        return False, "census_witness_missing", None, None, None
    if witnesses[0] == witnesses[1]:
        return False, "census_witness_not_distinct", None, None, None
    for row in rows:
        if row.get("census_status") != "available":
            return False, row.get("census_reason") or "census_unavailable", None, None, None
        observed = row.get("census_observed_at")
        if observed is None or not 0 <= (now - observed).total_seconds() <= 120:
            return False, "census_stale", None, None, None
        if row.get("census_accounted_raw") is None \
                or row.get("census_slot") is None \
                or row.get("census_supply_raw") is None:
            return False, "census_fields_missing", None, None, None
        if str(row["census_supply_raw"]) != str(row.get("supply_raw")):
            return False, "census_supply_mismatch", None, None, None
        try:
            accounted = int(row["census_accounted_raw"])
            supply = int(row["census_supply_raw"])
        except (TypeError, ValueError):
            return False, "census_fields_unparseable", None, None, None
        if supply <= 0 or not 0 < accounted <= supply:
            return False, "census_accounted_out_of_range", None, None, None
    verdict = census_agreement(
        {"slot": rows[0]["census_slot"],
         "supply_raw": str(rows[0]["census_supply_raw"]),
         "accounted_raw": str(rows[0]["census_accounted_raw"]),
         "related_raw": rows[0].get("census_related_raw"),
         "related_digest": rows[0].get("census_related_digest")},
        {"slot": rows[1]["census_slot"],
         "supply_raw": str(rows[1]["census_supply_raw"]),
         "accounted_raw": str(rows[1]["census_accounted_raw"]),
         "related_raw": rows[1].get("census_related_raw"),
         "related_digest": rows[1].get("census_related_digest")})
    if not verdict["agreement"]:
        return False, verdict["reason"], None, None, None
    return True, None, verdict["accounted_raw"], verdict["related_raw"], verdict["related_digest"]


async def internal_candidate_queue(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = max(1, min(int(request.query.get("limit", "50")), 200))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_candidate_queue_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        # Cheap queue read (batch 6): the graph counts come from the
        # readiness_evidence snapshot discovery persisted (with its
        # as_of_ms), labelled with explicit age/staleness, instead
        # of a per-candidate lateral OR aggregate over
        # wallet_graph_edges + evidence on every poll. This is the
        # preselection snapshot only: the strategy-input envelope
        # still computes graph evidence live and every freshness
        # gate judges it there, so gate semantics are unchanged.
        # Legacy rows without as_of_ms report age_ms=null and
        # stale=true (unknown age never reads as fresh).
        rows = await conn.fetch(
            """SELECT c.mint,c.candidate_state,c.preselection_score,c.dual_provider_flow_events,
                      c.unique_buyers_5m,c.unique_sellers_5m,c.candles_1m_count,
                      c.market_data_age_ms,c.missing_evidence,
                      jsonb_set(c.readiness_evidence,'{onchain_graph}',
                        COALESCE(c.readiness_evidence->'onchain_graph','{}'::jsonb)
                        || jsonb_build_object(
                          'age_ms',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN GREATEST(0,
                              (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT)
                            ELSE NULL END,
                          'age_basis',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN 'discovery_as_of_ms' ELSE 'unknown_legacy_row' END,
                          'stale',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT
                              > 120000
                            ELSE TRUE END,
                          'snapshot_source','persisted_discovery_snapshot'
                        ),TRUE) AS readiness_evidence,
                      c.strategy_input_ready,c.entry_authorized,
                      COALESCE((NEAR_GATE_SQL),FALSE) AS near_gate,
                      (EXTRACT(EPOCH FROM c.last_seen_at)*1000)::BIGINT AS last_seen_at_ms,
                      q.curve_address,q.slot AS curve_slot,q.quote_size_lamports,
                      q.buy_tokens_raw_gross::text AS buy_tokens_raw_gross,
                      q.sell_quote_lamports_gross::text AS sell_quote_lamports_gross,
                      q.buy_impact_pct_gross::text AS buy_impact_pct_gross,
                      q.sell_impact_pct_gross::text AS sell_impact_pct_gross,
                      q.provider_quorum AS curve_provider_quorum,
                      q.fee_schedule_complete,q.execution_ready AS curve_execution_ready,
                      q.net_quote_payload AS curve_net_quote_payload,
                      (EXTRACT(EPOCH FROM q.observed_at)*1000)::BIGINT AS curve_observed_at_ms,
                      ps.pool_address AS pumpswap_pool_address,ps.slot AS pumpswap_slot,
                      ps.quote_input_raw::text AS pumpswap_quote_input_raw,
                      ps.quote_payload AS pumpswap_quote_payload,
                      ps.fee_provenance AS pumpswap_fee_provenance,
                      (EXTRACT(EPOCH FROM ps.observed_at)*1000)::BIGINT AS pumpswap_observed_at_ms
               FROM paper_candidate_queue c
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_pumpswap_quotes
                 WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) ps ON TRUE
               WHERE c.candidate_state<>'expired'
                 AND c.readiness_evidence->>'reason' IS DISTINCT FROM 'quote_asset_not_candidate'
                 -- A mint with an active localnet intent must not be
                 -- re-observed by the daemon: the new Watch observation
                 -- superseded the intent before the worker could execute
                 -- it (manifest + validator startup vs 15 s cycle).
                 AND NOT EXISTS (
                   SELECT 1 FROM paper_localnet_candidate_intents i
                   WHERE i.mint=c.mint AND i.status IN ('queued','claimed')
                 )
               ORDER BY (c.candidate_state='awaiting_engine_input') DESC,near_gate DESC,c.preselection_score DESC,c.last_seen_at DESC LIMIT $1""".replace("NEAR_GATE_SQL", near_gate_sql("c")),
            limit,
        )
        counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked,
                      count(*) FILTER (WHERE NEAR_GATE_SQL) AS near_gate
               FROM paper_candidate_queue c WHERE c.candidate_state<>'expired'""".replace("NEAR_GATE_SQL", near_gate_sql("c"))
        )
    return web.json_response({
        "source": "collector_autonomous_candidate_preselection",
        "entry_authorization_supported": False,
        "counts": dict(counts),
        "candidates": [{
            "mint": row["mint"], "state": row["candidate_state"],
            "near_gate": row["near_gate"],
            "preselection_score": row["preselection_score"],
            "dual_provider_flow_events": row["dual_provider_flow_events"],
            "unique_buyers_5m": row["unique_buyers_5m"],
            "unique_sellers_5m": row["unique_sellers_5m"],
            "candles_1m_count": row["candles_1m_count"],
            "market_data_age_ms": row["market_data_age_ms"],
            # asyncpg returns json/jsonb columns as strings unless a custom codec
            # is installed. Emit native JSON values so the Rust candidate parser
            # receives an object/array instead of a quoted JSON string.
            "missing_evidence": _json_value(row["missing_evidence"]),
            "readiness_evidence": _json_value(row["readiness_evidence"]),
            "strategy_input_ready": row["strategy_input_ready"],
            "entry_authorized": row["entry_authorized"],
            "last_seen_at_ms": row["last_seen_at_ms"],
            "pumpfun_curve_quote": ({
                "source": "pumpfun_bonding_curve_onchain_rpc",
                "curve_address": row["curve_address"],
                "slot": row["curve_slot"],
                "quote_size_lamports": row["quote_size_lamports"],
                "buy_tokens_raw_gross": row["buy_tokens_raw_gross"],
                "sell_quote_lamports_gross": row["sell_quote_lamports_gross"],
                "buy_impact_pct_gross": row["buy_impact_pct_gross"],
                "sell_impact_pct_gross": row["sell_impact_pct_gross"],
                "provider_quorum": row["curve_provider_quorum"],
                "fee_schedule_complete": row["fee_schedule_complete"],
                "execution_ready": row["curve_execution_ready"],
                "observed_at_ms": row["curve_observed_at_ms"],
                "net_quote": _json_value(row["curve_net_quote_payload"]),
            } if row["curve_address"] else None),
            "pumpfun_pumpswap_quote": ({
                "source": "pumpfun_pumpswap_dual_rpc",
                "pool_address": row["pumpswap_pool_address"],
                "slot": row["pumpswap_slot"],
                "quote_input_raw": row["pumpswap_quote_input_raw"],
                "quote": _json_value(row["pumpswap_quote_payload"]),
                "fee_provenance": _json_value(row["pumpswap_fee_provenance"]),
                "observed_at_ms": row["pumpswap_observed_at_ms"],
                "execution_ready": False,
            } if row["pumpswap_pool_address"] else None),
        } for row in rows],
    })


async def internal_local_execution_evidence(request: web.Request) -> web.Response:
    """Return only complete, reconciled localnet BUY/SELL pairs for one PAPER account."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.query.get("account_id", ""))
        limit = max(1, min(int(request.query.get("limit", "10")), 10))
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="invalid_local_execution_evidence_account_or_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """WITH paired AS (
                 SELECT regexp_replace(idempotency_key, ':(buy|sell)$', '') AS round_trip_id,
                        count(*) FILTER (WHERE leg='buy') AS buy_count,
                        count(*) FILTER (WHERE leg='sell') AS sell_count,
                        max(reconciled_at) AS reconciled_at
                 FROM paper_local_executions
                 WHERE cluster='localnet' AND status='reconciled'
                   AND signature IS NOT NULL AND reconciled_at IS NOT NULL
                   AND request_evidence->>'paper_account_id'=$1
                 GROUP BY regexp_replace(idempotency_key, ':(buy|sell)$', '')
                 HAVING count(*) FILTER (WHERE leg='buy')=1
                    AND count(*) FILTER (WHERE leg='sell')=1
                 ORDER BY max(reconciled_at) DESC
                 LIMIT $2
               )
               SELECT e.execution_id::text AS execution_id,e.idempotency_key,
                      e.mint,e.quote_mint,e.leg,e.status,e.signature,
                      e.final_evidence,e.request_evidence
               FROM paper_local_executions e
               JOIN paired p
                 ON regexp_replace(e.idempotency_key, ':(buy|sell)$', '')=p.round_trip_id
               WHERE e.cluster='localnet' AND e.status='reconciled'
                 AND e.request_evidence->>'paper_account_id'=$1
                 AND NOT (
                   EXISTS (SELECT 1 FROM paper_order_requests b
                           WHERE b.account_id=$1::uuid
                             AND b.idempotency_key=p.round_trip_id || ':buy'
                             AND b.status='filled')
                   AND
                   EXISTS (SELECT 1 FROM paper_order_requests x
                           WHERE x.account_id=$1::uuid
                             AND x.idempotency_key=p.round_trip_id || ':sell'
                             AND x.status='filled')
                 )
               ORDER BY p.reconciled_at,e.leg""",
            str(account_id), limit,
        )
    items = []
    for row in rows:
        final_evidence = _json_value(row["final_evidence"])
        request_evidence = _json_value(row["request_evidence"])
        if not isinstance(final_evidence, dict) or not isinstance(request_evidence, dict):
            continue
        envelope = request_evidence.get("strategy_input_envelope")
        digest = request_evidence.get("decision_digest")
        if not isinstance(envelope, str) or not isinstance(digest, str):
            continue
        items.append({
            "execution_id": row["execution_id"],
            "idempotency_key": row["idempotency_key"],
            "mint": row["mint"], "quote_mint": row["quote_mint"],
            "leg": row["leg"], "status": row["status"],
            "signature": row["signature"], "decision_digest": digest,
            "strategy_input_envelope": envelope,
            "final_evidence": final_evidence,
        })
    return web.json_response({
        "source": "postgresql_reconciled_localnet_execution_journal",
        "cluster": "localnet", "items": items,
    })


async def internal_strategy_health(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_strategy_health_account")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchrow(
            """SELECT CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'degraded' ELSE strategy_health_status END AS strategy_health_status,
                      strategy_health_updated_at,
                      CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'strategy_health_monitor_stale' ELSE strategy_health_reason END AS strategy_health_reason,
                      entries_frozen
               FROM paper_accounts WHERE account_id=$1""",
            account_id,
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        report = await conn.fetchrow(
            """SELECT status,recent_trade_count,baseline_trade_count,
                      recent_mean_return::text,baseline_mean_return::text,
                      recent_profit_factor::text,baseline_profit_factor::text,
                      recent_win_rate::text,recent_mean_profit_score::text,
                      recent_max_drawdown::text,shadow_5m_count,shadow_5m_mean_return::text,
                      shadow_15m_count,shadow_15m_mean_return::text,recommended_action,reasons,
                      (EXTRACT(EPOCH FROM evaluated_at)*1000)::BIGINT AS evaluated_at_ms
               FROM paper_strategy_health_reports
               WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
            account_id,
        )
    return web.json_response({
        "account_id": str(account_id),
        "status": account["strategy_health_status"],
        "entries_frozen": account["entries_frozen"],
        "updated_at": _json_time(account["strategy_health_updated_at"]),
        "reason": account["strategy_health_reason"],
        "report": dict(report) if report else None,
    })


async def internal_paper_trade_scores(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        offset = int(request.query.get("offset", "0"))
        limit = int(request.query.get("limit", "500"))
        if offset < 0 or not 1 <= limit <= 1000:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_trade_score_pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        rows = await conn.fetch(
            """SELECT position_id,net_pnl_sol::text,entry_notional_sol::text,
                      net_return_fraction::text,profit_score,grade,scoring_version,
                      onchain_evidence,(EXTRACT(EPOCH FROM closed_at)*1000)::BIGINT AS closed_at_ms
               FROM paper_trade_scores WHERE account_id=$1
               ORDER BY closed_at,position_id OFFSET $2 LIMIT $3""",
            account_id, offset, limit,
        )
        total = await conn.fetchval(
            "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1", account_id
        )
    return web.json_response({
        "reconciliation": "passed",
        "source": "postgresql_reconciled_paper_trade_scores",
        "scoring_version": "profit-score-v1",
        "offset": offset, "limit": limit, "total": total,
        "has_more": offset + len(rows) < total,
        "scores": [{
            "position_id": row["position_id"],
            "net_pnl_sol": row["net_pnl_sol"],
            "entry_notional_sol": row["entry_notional_sol"],
            "net_return_fraction": row["net_return_fraction"],
            "profit_score": row["profit_score"],
            "grade": row["grade"],
            "scoring_version": row["scoring_version"],
            "onchain_evidence": row["onchain_evidence"],
            "closed_at_ms": row["closed_at_ms"],
        } for row in rows],
    })


async def create_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    body = await _body(request)
    mode = body.get("mode")
    build_version = body.get("build_version", "unknown")
    if not isinstance(mode, str) or mode not in {"synthetic", "paper_replay", "live_observation"}:
        raise web.HTTPBadRequest(text="invalid lab mode")
    if not isinstance(build_version, str) or not 1 <= len(build_version) <= 64:
        raise web.HTTPBadRequest(text="invalid build_version")
    if body.get("consented_to_share") is not True:
        raise web.HTTPForbidden(text="explicit telemetry consent is required")
    session_id = uuid.uuid4()
    async with request.app[POOL_KEY].acquire() as conn:
        await conn.execute(
            """INSERT INTO lab_sessions
               (session_id,app_instance_id,started_at,mode,build_version,consented_to_share)
               VALUES($1,$2,now(),$3,$4,TRUE)""",
            session_id, claims["sub"], mode, build_version,
        )
    return web.json_response({
        "session_id": str(session_id),
        "websocket_path": f"/v1/lab/sessions/{session_id}/ws",
        "consented_to_share": True,
    }, status=201)


async def _owned_lab_session(pool, session_id: uuid.UUID, device_id: str):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            """SELECT session_id,app_instance_id,consented_to_share,ended_at
               FROM lab_sessions WHERE session_id=$1""", session_id
        )



async def _close_lab_session(pool, session_id: uuid.UUID, device_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2""",
            session_id, device_id,
        )


async def lab_events_socket(request: web.Request) -> web.StreamResponse:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    session = await _owned_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
    if (session is None or session["app_instance_id"] != claims["sub"]
            or not session["consented_to_share"] or session["ended_at"] is not None):
        raise web.HTTPForbidden(text="session unavailable or consent not active")
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=64 * 1024, autoping=True)
    await ws.prepare(request)
    try:
        while not ws.closed:
            try:
                message = await asyncio.wait_for(
                    ws.receive(), timeout=LAB_AUTH_RECHECK_SECONDS
                )
            except asyncio.TimeoutError:
                try:
                    await authenticate(request, "lab:write")
                except web.HTTPException:
                    await ws.send_json({"type": "error", "error": "session_auth_expired"})
                    await ws.close(code=1008, message=b"session authentication expired")
                    break
                continue
            if message.type in {WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING}:
                break
            if message.type == WSMsgType.TEXT:
                try:
                    try:
                        await authenticate(request, "lab:write")
                    except web.HTTPException:
                        await ws.send_json({"type": "error", "error": "session_auth_expired"})
                        await ws.close(code=1008, message=b"session authentication expired")
                        break
                    raw = json.loads(message.data)
                    if not isinstance(raw, dict):
                        raise ValueError("event message must be a JSON object")
                    event = validate_lab_event(raw)
                    async with request.app[POOL_KEY].acquire() as conn:
                        async with conn.transaction():
                            locked = await conn.fetchrow(
                                """SELECT ended_at,consented_to_share FROM lab_sessions
                                   WHERE session_id=$1 FOR UPDATE""", session_id
                            )
                            if locked is None or locked["ended_at"] is not None or not locked["consented_to_share"]:
                                await ws.send_json({"type": "error", "error": "session_closed"})
                                await ws.close()
                                break
                            last_sequence = await conn.fetchval(
                                "SELECT COALESCE(MAX(sequence_no),-1) FROM lab_events WHERE session_id=$1",
                                session_id,
                            )
                            sequence = event["sequence_no"]
                            if sequence <= last_sequence:
                                exists = await conn.fetchval(
                                    "SELECT EXISTS(SELECT 1 FROM lab_events WHERE session_id=$1 AND sequence_no=$2)",
                                    session_id, sequence,
                                )
                                if exists:
                                    await ws.send_json({"type": "ack", "sequence_no": sequence, "status": "duplicate"})
                                    continue
                                await ws.send_json({"type": "error", "error": "sequence_conflict"})
                                continue
                            if sequence != last_sequence + 1:
                                await ws.send_json({
                                    "type": "error", "error": "sequence_gap",
                                    "expected_sequence_no": last_sequence + 1,
                                })
                                continue
                            await conn.execute(
                                """INSERT INTO lab_events
                                   (session_id,sequence_no,event_type,occurred_at,scenario,payload)
                                   VALUES($1,$2,$3,$4,$5,$6::jsonb)""",
                                session_id, sequence, event["event_type"],
                                event["occurred_at"], event["scenario"],
                                json.dumps(event["payload"]),
                            )
                            if event["event_type"] == "session_ended":
                                await conn.execute(
                                    "UPDATE lab_sessions SET ended_at=now() WHERE session_id=$1",
                                    session_id,
                                )
                    await ws.send_json({"type": "ack", "sequence_no": event["sequence_no"], "status": "stored"})
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    await ws.send_json({"type": "error", "error": str(exc)[:160]})
            elif message.type == WSMsgType.ERROR:
                break
    finally:
        # The HTTP server may cancel this handler as the peer disconnects. Run
        # cleanup in its own task and shield it so cancellation cannot interrupt
        # the database update halfway through.
        cleanup_task = asyncio.create_task(
            _close_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
        )
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            try:
                await cleanup_task
            finally:
                raise
    return ws



async def end_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    async with request.app[POOL_KEY].acquire() as conn:
        result = await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2 AND consented_to_share=TRUE""",
            session_id, claims["sub"],
        )
    return web.json_response({"ended": result.endswith(" 1")})


async def list_lab_events(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:read")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
        after = int(request.query.get("after_sequence", "-1"))
        limit = max(1, min(int(request.query.get("limit", "200")), MAX_LAB_PAGE))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid session or pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        session = await conn.fetchrow(
            "SELECT app_instance_id,consented_to_share FROM lab_sessions WHERE session_id=$1",
            session_id,
        )
        if session is None or session["app_instance_id"] != claims["sub"] or not session["consented_to_share"]:
            raise web.HTTPNotFound(text="lab session not found")
        rows = await conn.fetch(
            """SELECT sequence_no,event_type,occurred_at,received_at,scenario,payload
               FROM lab_events WHERE session_id=$1 AND sequence_no>$2
               ORDER BY sequence_no LIMIT $3""",
            session_id, after, limit,
        )
    return web.json_response({"events": [{
        "sequence_no": row["sequence_no"], "event_type": row["event_type"],
        "occurred_at": _json_time(row["occurred_at"]),
        "received_at": _json_time(row["received_at"]),
        "scenario": row["scenario"], "payload": (json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]),
    } for row in rows]})


async def internal_devnet_pump_plan(request: web.Request) -> web.Response:
    """HMAC-authenticated unsigned-only Pump/PumpSwap Devnet plan compiler.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    required = {"request", "accounts", "account_evidence", "venue", "leg", "recent_blockhash"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_shape")
    if (not isinstance(body["request"], dict) or not isinstance(body["accounts"], dict)
            or not isinstance(body["account_evidence"], dict)
            or not isinstance(body["venue"], str) or not isinstance(body["leg"], str)
            or not isinstance(body["recent_blockhash"], str)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise web.HTTPServiceUnavailable(text="devnet_pump_cluster_not_approved")
    from .devnet_pump_runner import build_unsigned_devnet_pump_plan
    try:
        result = build_unsigned_devnet_pump_plan(
            request=body["request"], accounts=body["accounts"],
            account_evidence=body["account_evidence"], venue=body["venue"],
            leg=body["leg"], recent_blockhash=body["recent_blockhash"],
        )
    except (ValueError, KeyError) as exc:
        raise web.HTTPBadRequest(text=str(exc)) from None
    return web.json_response(result)


async def internal_devnet_pump_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Pump/PumpSwap Devnet runner.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_pump_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    from .devnet_pump_runner import execute_devnet_pump_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_pump_swap(
            conn, request=body["request"], unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id, rpc_a=rpc_a, rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_pump_recover(request: web.Request) -> web.Response:
    """Read-only Pump Devnet journal/RPC recovery; it never signs or broadcasts.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_pump_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_pump_execution_id_invalid") from None
    from .devnet_pump_runner import recover_devnet_pump_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_pump_execution(conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b)
    return web.json_response(result)


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_types")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_orca_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    from .devnet_orca_runner import execute_devnet_orca_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_orca_swap(
            conn,
            request=body["request"],
            unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id,
            rpc_a=rpc_a,
            rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_orca_recover(request: web.Request) -> web.Response:
    """Read-only journal/RPC recovery; it never broadcasts or signs.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_orca_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_orca_execution_id_invalid") from None
    from .devnet_orca_runner import recover_devnet_orca_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_orca_execution(
            conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b,
        )
    return web.json_response(result)


def _validate_internal_secrets(
    internal_paper_secret: str, internal_devnet_secret: str, internal_live_secret: str,
) -> None:
    """Fail startup when internal HMAC secrets are weak or shared (audit §6 F3).

    Each configured secret must be at least 32 bytes, and no two configured
    secrets may be equal: a leak of the PAPER secret must not authenticate
    Devnet or LIVE requests. Unset secrets stay disabled (their routes answer
    503) rather than falling back to another secret.
    """
    configured = [
        ("PUMPPILOT_INTERNAL_PAPER_SECRET", internal_paper_secret),
        ("PUMPPILOT_INTERNAL_DEVNET_SECRET", internal_devnet_secret),
        ("PUMPPILOT_INTERNAL_LIVE_SECRET", internal_live_secret),
    ]
    present = [(name, value) for name, value in configured if value]
    for name, value in present:
        if len(value.encode("utf-8")) < 32:
            raise ValueError(f"{name} must contain at least 32 bytes")
    seen: dict[str, str] = {}
    for name, value in present:
        if value in seen:
            raise ValueError(
                f"{name} must differ from {seen[value]}: internal HMAC secrets "
                "must be independent per execution surface"
            )
        seen[value] = name


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
    internal_devnet_secret: str = "", internal_live_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    _validate_internal_secrets(
        internal_paper_secret, internal_devnet_secret, internal_live_secret,
    )
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[INTERNAL_DEVNET_SECRET_KEY] = internal_devnet_secret
    app[INTERNAL_LIVE_SECRET_KEY] = internal_live_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app[EVIDENCE_DB_SLOTS_KEY] = asyncio.Semaphore(EVIDENCE_DB_SLOTS)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
    app.router.add_post("/v1/paper/control", paper_runtime_control)
    app.router.add_post("/v1/runtime/first-open", runtime_first_open)
    app.router.add_get("/internal/v1/runtime/calibration", internal_runtime_calibration_status)
    app.router.add_get("/v1/wallet/turnkey/status", turnkey_wallet_status)
    app.router.add_post("/v1/assistant/chat", assistant_chat)
    app.router.add_post("/v1/device/pair", pair_device)
    app.router.add_post("/v1/device/refresh", refresh_device)
    app.router.add_post("/v1/device/revoke", revoke_device)
    app.router.add_get("/v1/graph/cursor", graph_cursor)
    app.router.add_get("/v1/graph/neighborhood", graph_neighborhood)
    app.router.add_get("/v1/wallet/balance-ledger", wallet_balance_ledger)
    app.router.add_get("/v1/wallet/funding-paths", wallet_funding_paths)
    app.router.add_get("/v1/market/flow", market_flow_observation)
    app.router.add_get("/internal/v1/market/{mint}/context", internal_market_context)
    app.router.add_get("/internal/v1/market/{mint}/capital-flows", internal_capital_flows)
    app.router.add_get("/internal/v1/wallet/{wallet}/capital-rotation", internal_wallet_capital_rotation)
    app.router.add_get("/internal/v1/market/{mint}/ohlcv", internal_ohlcv_candles)
    app.router.add_get("/internal/v1/market/{mint}/strategy-input-evidence", internal_strategy_input_evidence)
    app.router.add_get("/internal/v1/market/{mint}/paper-round-trip-quote", internal_paper_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-curve-round-trip-quote", internal_paper_curve_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/pump/plan", internal_devnet_pump_plan)
    app.router.add_post("/internal/v1/devnet/pump/swap", internal_devnet_pump_swap)
    app.router.add_post("/internal/v1/devnet/pump/executions/{execution_id}/recover", internal_devnet_pump_recover)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/runtime-heartbeat", internal_paper_runtime_heartbeat)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/localnet-candidate-intent", internal_paper_localnet_candidate_intent)
    app.router.add_get("/internal/v1/paper/candidate-diagnostics", internal_paper_candidate_diagnostics)
    app.router.add_get("/internal/v1/paper/latency-diagnostics", internal_paper_latency_diagnostics)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/learner-snapshot", internal_paper_learner_snapshot)
    app.router.add_post("/internal/v1/paper/learner-snapshot", internal_paper_learner_snapshot_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/runtime/trade-events", internal_confirmed_trade_events)
    app.router.add_post("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_ingest)
    app.router.add_get("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/read", internal_trade_event_mirror_state_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/invalidate", internal_trade_event_mirror_state_invalidate)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/exit-engine-state", internal_paper_exit_engine_state)
    app.router.add_post("/internal/v1/paper/exit-engine-state", internal_paper_exit_engine_state_update)
    app.router.add_post("/internal/v1/paper/exit-intents", internal_paper_exit_intent_create)
    app.router.add_post("/internal/v1/paper/exit-intents/advance", internal_paper_exit_intent_advance)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/exit-intents/open", internal_paper_exit_intents_open)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/internal/v1/paper/entry-freeze", internal_paper_entry_freeze)
    app.router.add_post("/internal/v1/live/kill-switch/engage", internal_live_kill_switch_engage)
    app.router.add_post("/internal/v1/live/kill-switch/release", internal_live_kill_switch_release)
    app.router.add_get("/internal/v1/live/kill-switch/status", internal_live_kill_switch_status)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


def api_bind_host() -> str:
    """Bind host for a bare ``python -m collector.api`` run.

    Audit §6 F8: the default is loopback-only. Inside Docker Compose the
    service sets COLLECTOR_API_HOST=0.0.0.0 explicitly because the
    paper-runtime and localnet containers reach the API over the Docker
    network; the host port mapping stays loopback-only (see
    deployment/docker-compose.yml).
    """
    return os.getenv("COLLECTOR_API_HOST", "127.0.0.1").strip() or "127.0.0.1"


async def main() -> None:
    from .database_url_guard import validated_database_url
    from .turnkey_signer import describe_turnkey_credential_exposure

    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    internal_devnet_secret = os.getenv("PUMPPILOT_INTERNAL_DEVNET_SECRET", "")
    internal_live_secret = os.getenv("PUMPPILOT_INTERNAL_LIVE_SECRET", "")
    # The api spends the same providers' free-tier budget as the
    # collector (fresh decision-boundary quotes): validate the shared
    # COLLECTOR_RPC_* pacing config and claim global PostgreSQL slots
    # (migration 144) instead of pacing per process.
    validate_provider_rate_limit_config()
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    configure_global_rpc_pacing_pool(pool)
    app = create_app(
        pool, jwt_secret, internal_paper_secret,
        internal_devnet_secret, internal_live_secret,
    )
    # Audit §6 F5: Turnkey signing credentials live in this container. Flag
    # the exposure when they are configured but no Devnet signing path can
    # use them, so an operator notices credentials loaded without benefit.
    exposure = describe_turnkey_credential_exposure()
    if exposure["unused_signing_credential"]:
        LOG.warning(
            "turnkey signing credentials are configured but no Devnet signing "
            "path is enabled; remove TURNKEY_API_PRIVATE_KEY from this "
            "container or enable the intended Devnet runner"
        )

    async def close_pool(_app):
        configure_global_rpc_pacing_pool(None)
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    host = api_bind_host()
    if host == "0.0.0.0":
        LOG.warning(
            "collector api binding 0.0.0.0: reachable on all container "
            "interfaces; host exposure must stay loopback-only"
        )
    site = web.TCPSite(
        runner, host=host,
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())

                             THEN (d.evidence->'adaptive_edge'->>'setup')::INTEGER END AS setup,
                        BOOL_OR(i.state='reconciled') AS has_reconciled,
                        BOOL_OR(i.state='failed') AS has_failed,
                        COUNT(i.exit_intent_id)::BIGINT AS intent_count,
                        MAX(i.updated_at) AS latest_intent_at
                 FROM paper_positions p
                 JOIN paper_decisions d
                   ON d.decision_id=p.decision_id AND d.account_id=p.account_id
                 JOIN paper_exit_intents i
                   ON i.position_id=p.position_id AND i.account_id=p.account_id
                 WHERE p.account_id=$1
                 GROUP BY p.position_id,p.status,d.evidence
               ), classified AS (
                 SELECT *,
                        CASE
                          WHEN status='closed' AND has_reconciled THEN 'success'
                          WHEN status='open' AND has_failed AND NOT has_reconciled THEN 'failure'
                          ELSE 'censored'
                        END AS outcome
                 FROM per_position
                 WHERE regime IS NOT NULL AND setup IS NOT NULL
               )
               SELECT regime,setup,
                      COUNT(*) FILTER (WHERE outcome='success')::BIGINT AS successful_positions,
                      COUNT(*) FILTER (WHERE outcome='failure')::BIGINT AS failed_positions,
                      COUNT(*) FILTER (WHERE outcome='censored')::BIGINT AS censored_positions,
                      SUM(intent_count)::BIGINT AS exit_intent_count,
                      MAX(latest_intent_at) AS latest_observed_at
               FROM classified
               GROUP BY regime,setup
               ORDER BY regime,setup""",
            account_id,
        )
    return web.json_response({
        "source": "postgresql_paper_exit_intents",
        "scope": "position_level_terminal_intent_outcomes",
        "execution_semantics": "paper_model_intent_not_onchain_fill_probability",
        "items": [{
            "regime": row["regime"],
            "setup": row["setup"],
            "successful_positions": row["successful_positions"],
            "failed_positions": row["failed_positions"],
            "censored_positions": row["censored_positions"],
            "exit_intent_count": row["exit_intent_count"],
            "latest_observed_at": row["latest_observed_at"].isoformat()
                if row["latest_observed_at"] else None,
        } for row in rows],
    })


async def internal_paper_learner_snapshot(request: web.Request) -> web.Response:
    """Return the latest durable learner snapshot for the account (D6).

    The runtime loads this on startup instead of replaying the whole
    closed-trade history, then catches up from ``last_edge_outcome_id``
    with the keyset edge-history refresh. A missing row is a 404, never
    an empty snapshot: the caller falls back to the full replay.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_account")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        row = await conn.fetchrow(
            """SELECT snapshot,last_edge_outcome_id,recorded_count,updated_at
               FROM paper_learner_snapshots WHERE account_id=$1""",
            account_id,
        )
    if row is None:
        raise web.HTTPNotFound(text="learner_snapshot_not_found")
    snapshot = row["snapshot"]
    if not isinstance(snapshot, str):
        snapshot = json.dumps(snapshot)
    return web.json_response({
        "version": 1,
        "snapshot_json": snapshot,
        "last_edge_outcome_id": row["last_edge_outcome_id"],
        "recorded_count": row["recorded_count"],
        "updated_at": _json_time(row["updated_at"]),
    })


async def internal_paper_learner_snapshot_update(request: web.Request) -> web.Response:
    """Persist the versioned learner snapshot for the account (D6).

    The document is re-validated fail-closed before storage; a later
    snapshot overwrites the row. The write is idempotent for an
    identical document. This only ever stores learner state the runtime
    built from reconciled closed trades; it invents no edge, fill or
    outcome and never touches LIVE state.
    """
    body = await _internal_json_body(request)
    if set(body) != {"account_id", "snapshot_json"}:
        raise web.HTTPBadRequest(text="invalid_learner_snapshot_fields")
    try:
        if not isinstance(body["account_id"], str) or not isinstance(body["snapshot_json"], str):
            raise ValueError()
        account_id = uuid.UUID(body["account_id"])
        snapshot_json = body["snapshot_json"]
        if not 1 <= len(snapshot_json) <= MAX_LEARNER_SNAPSHOT_BYTES:
            raise ValueError()
        document = json.loads(snapshot_json)
        validated = validate_learner_snapshot(document)
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_learner_snapshot")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        await conn.execute(
            """INSERT INTO paper_learner_snapshots
               (account_id,version,snapshot,last_edge_outcome_id,recorded_count,updated_at)
               VALUES($1,1,$2::jsonb,$3,$4,now())
               ON CONFLICT(account_id) DO UPDATE SET
                 version=EXCLUDED.version, snapshot=EXCLUDED.snapshot,
                 last_edge_outcome_id=EXCLUDED.last_edge_outcome_id,
                 recorded_count=EXCLUDED.recorded_count, updated_at=now()""",
            account_id, snapshot_json,
            validated["last_edge_outcome_id"], validated["recorded_count"],
        )
    return web.json_response({
        "persisted": True,
        "recorded_count": validated["recorded_count"],
        "last_edge_outcome_id": validated["last_edge_outcome_id"],
    })


async def _runtime_calibration_status(conn, *, start_if_missing: bool = False, pool=None) -> dict:
    if start_if_missing:
        await conn.execute(
            """INSERT INTO runtime_learning_calibration(id,started_at)
               VALUES(1,now()) ON CONFLICT(id) DO NOTHING"""
        )
    config = await conn.fetchrow(
        """SELECT started_at,min_duration_seconds,required_decoded_events,
                  required_graph_edges,required_curve_quotes,required_market_snapshots,
                  completed_at
           FROM runtime_learning_calibration WHERE id=1"""
    )
    if config is None:
        return {
            "started": False, "ready": False, "remaining_seconds": 86400,
            "reason": "awaiting_first_app_open",
            "counts": {"decoded_events": 0, "graph_edges": 0,
                       "curve_quotes": 0, "market_snapshots": 0},
            "requirements": {"duration_seconds": 86400, "decoded_events": 5000,
                             "graph_edges": 500, "curve_quotes": 500,
                             "market_snapshots": 100},
        }
    provider_ids = configured_provider_ids()
    if len(provider_ids) != 2:
        # Do not scan decoded history with an empty provider filter. The API
        # process must be given the same stable provider IDs as the collector.
        return unavailable_calibration(
            "configured_provider_pair_missing",
            started=True, started_at=_json_time(config["started_at"]),
        )
    # Once calibration has completed, the duration and evidence counts are
    # proven historical facts recorded by completed_at; re-proving them on
    # every poll only burns the 3 s probe budget against live evidence
    # traffic and made ready oscillate false under load (2026-12-17) even
    # though nothing about the proof had changed. The live gate that must
    # be re-evaluated every poll is dual-feed health, checked below.
    # Counts are reported at their requirements: that is exactly what
    # completion proved, never an estimate of current table contents.
    if config["completed_at"] is not None:
        counts = {
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        }
    else:
        counts_started = time.monotonic()
        try:
            counts = await fetch_calibration_counts(
                conn, config["started_at"], provider_ids,
                decoded_cap=int(config["required_decoded_events"]) + 1,
                graph_cap=int(config["required_graph_edges"]) + 1,
                curve_cap=int(config["required_curve_quotes"]) + 1,
                market_cap=int(config["required_market_snapshots"]) + 1,
                pool=pool,
            )
        except (asyncio.TimeoutError, asyncpg.QueryCanceledError) as exc:
            LOG.warning(
                "calibration_counts_unavailable error=%s elapsed_ms=%d",
                type(exc).__name__,
                int((time.monotonic() - counts_started) * 1000),
            )
            counts = None
        if counts is None:
            LOG.warning(
                "calibration_counts_unprovable elapsed_ms=%d",
                int((time.monotonic() - counts_started) * 1000),
            )
            return unavailable_calibration(
                "calibration_counts_unavailable",
                started=True, started_at=_json_time(config["started_at"]),
            )
    provider_feeds = await conn.fetch(
        """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
           FROM collector_feeds
           WHERE enabled=TRUE AND provider_id=ANY($1::text[])
           ORDER BY provider_id""",
        list(provider_ids),
    ) if provider_ids else []
    calibration_now = datetime.now(timezone.utc)
    # Healthy count reflects pair slot dispersion (2026-12-19):
    # the old per-row sum reported 2 healthy feeds for two fresh
    # heartbeats >32 slots apart, a pair provider_pair_healthy
    # rightly rejects. healthy_provider_ids is the single
    # definition (fresh + connected + dispersion-bounded).
    healthy_feeds = len(healthy_provider_ids(
        provider_feeds, provider_ids, now=calibration_now,
        max_age_seconds=30))
    slot_dispersion = pair_slot_dispersion(provider_feeds, provider_ids)
    heartbeat_ages = {
        row["provider_id"]: (
            round((calibration_now
                   - row["last_heartbeat_at"]).total_seconds(), 1)
            if row["last_heartbeat_at"] is not None else None)
        for row in provider_feeds
    }
    dual_feeds_healthy = provider_pair_healthy(
        provider_feeds, provider_ids, now=calibration_now, max_age_seconds=30
    )
    elapsed = max(0, int((calibration_now-config["started_at"]).total_seconds()))
    remaining = max(0, int(config["min_duration_seconds"])-elapsed)
    checks = {
        "duration": remaining == 0,
        "decoded_events": int(counts["decoded_events"]) >= int(config["required_decoded_events"]),
        "graph_edges": int(counts["graph_edges"]) >= int(config["required_graph_edges"]),
        "curve_quotes": int(counts["curve_quotes"]) >= int(config["required_curve_quotes"]),
        "market_snapshots": int(counts["market_snapshots"]) >= int(config["required_market_snapshots"]),
        "dual_feeds_healthy": dual_feeds_healthy,
    }
    ready = all(checks.values())
    reasons = [name for name, passed in checks.items() if not passed]
    if not ready:
        LOG.warning(
            "learning_calibration_not_ready reasons=%s healthy_feeds=%d "
            "slot_dispersion=%s heartbeat_ages=%s counts=%s",
            ",".join(reasons), healthy_feeds, slot_dispersion,
            heartbeat_ages, counts,
        )
    if config["completed_at"] is not None:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
        return {
            "started": True, "ready": ready, "calibration_complete": True,
            "started_at": _json_time(config["started_at"]),
            "elapsed_seconds": elapsed, "remaining_seconds": remaining,
            "completed_at": _json_time(config["completed_at"]),
            "counts": {key: int(counts[key] or 0) for key in
                       ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
            "requirements": {
                "duration_seconds": int(config["min_duration_seconds"]),
                "decoded_events": int(config["required_decoded_events"]),
                "graph_edges": int(config["required_graph_edges"]),
                "curve_quotes": int(config["required_curve_quotes"]),
                "market_snapshots": int(config["required_market_snapshots"]),
            },
            "checks": checks, "blocking_reasons": reasons,
            "healthy_solana_providers": healthy_feeds,
        }
    if ready and config["completed_at"] is None:
        await conn.execute(
            """UPDATE runtime_learning_calibration SET completed_at=now(),
                      last_evaluated_at=now() WHERE id=1 AND completed_at IS NULL"""
        )
    else:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
    return {
        "started": True, "ready": ready, "calibration_complete": ready,
        "started_at": _json_time(config["started_at"]),
        "elapsed_seconds": elapsed, "remaining_seconds": remaining,
        "completed_at": _json_time(config["completed_at"]) if config["completed_at"] else (_json_time(datetime.now(timezone.utc)) if ready else None),
        "counts": {key: int(counts[key] or 0) for key in
                   ("decoded_events","graph_edges","curve_quotes","market_snapshots")},
        "requirements": {
            "duration_seconds": int(config["min_duration_seconds"]),
            "decoded_events": int(config["required_decoded_events"]),
            "graph_edges": int(config["required_graph_edges"]),
            "curve_quotes": int(config["required_curve_quotes"]),
            "market_snapshots": int(config["required_market_snapshots"]),
        },
        "checks": checks, "blocking_reasons": reasons,
        "healthy_solana_providers": healthy_feeds,
    }


async def paper_runtime_control(request: web.Request) -> web.Response:
    """Authenticated, audited PAPER account pause/resume; never controls LIVE or process lifecycle."""
    await authenticate(request, "strategy:control")
    try:
        body = await request.json()
        if not isinstance(body, dict) or set(body) != {"account_id", "action", "reason"}:
            raise ValueError("invalid_control_fields")
        account_id = uuid.UUID(body["account_id"])
        action = body["action"]
        reason = body["reason"]
        if action not in {"pause", "resume"}:
            raise ValueError("invalid_control_action")
        if (not isinstance(reason, str) or not 8 <= len(reason) <= 160
                or any(ch in reason for ch in "\r\n")):
            raise ValueError("control_reason_required")
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_paper_control_request") from None

    pool = request.app[POOL_KEY]
    if action == "pause":
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """SELECT account_mode,paused,entries_frozen,entry_freeze_cause
                       FROM paper_accounts WHERE account_id=$1 FOR UPDATE""",
                    account_id,
                )
                if row is None:
                    raise web.HTTPNotFound(text="paper_account_not_found")
                if row["account_mode"] not in {"research", "validated"}:
                    raise web.HTTPConflict(text="paper_account_mode_required")
                if row["paused"]:
                    status = "already_paused"
                else:
                    await conn.execute(
                        """UPDATE paper_accounts
                           SET paused=TRUE,entries_frozen=TRUE,
                               entry_freeze_cause=CASE
                                 WHEN entry_freeze_cause='risk_limit' THEN 'risk_limit'
                                 ELSE 'integrity' END
                           WHERE account_id=$1""",
                        account_id,
                    )
                    await conn.execute(
                        """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                           VALUES($1,'operator_pause',$2)""",
                        account_id, reason,
                    )
                    status = "paused"
    else:
        # Resume is deliberately delegated to the existing audited recovery
        # path: configured dual-provider quorum must be healthy, LIVE must be
        # disabled, integrity freezes need an explicit reason, and risk-limit
        # freezes require the separate reconciled risk-review workflow.
        from .paper_account_unpause import unpause_account
        try:
            result = await unpause_account(pool, account_id, reason)
        except ValueError as exc:
            code = str(exc)
            raise web.HTTPConflict(text=code[:160]) from None
        status = result["status"]

    async with pool.acquire() as conn:
        account = await conn.fetchrow(
            "SELECT account_mode,paused,entries_frozen,entry_freeze_cause FROM paper_accounts WHERE account_id=$1",
            account_id,
        )
        snapshot = await _paper_account_summary(conn, account_id)
    return web.json_response({
        "status": status,
        "account_id": str(account_id),
        "account_mode": account["account_mode"],
        "paused": bool(account["paused"]),
        "entries_frozen": bool(account["entries_frozen"]),
        "entry_freeze_cause": account["entry_freeze_cause"],
        "paper_account": snapshot,
        "execution_mode": "paper_only",
        "live_enabled": False,
    })


async def runtime_first_open(request: web.Request) -> web.Response:
    await authenticate(request, "strategy:read")
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, start_if_missing=True)
    return web.json_response(status)


async def internal_runtime_calibration_status(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, pool=request.app[POOL_KEY])
        status["calibration_mode"] = await _calibration_mode_status(conn)
    return web.json_response(status)


async def _calibration_mode_status(conn) -> dict:
    """Effective calibration-mode state for the runtime calibration payload.

    Fail-closed: a missing table or row reports the mode as disabled; the
    daemon only ever enters through an enabled row. The numbers are the
    ledger's own counters, read here for the daemon's pre-check; the
    authoritative enforcement lives in ``paper_ledger.record_entry``.
    """
    try:
        row = await conn.fetchrow(
            """SELECT enabled,enabled_at,enabled_by,enable_reason,expires_at,
                      max_trades,trades_opened,max_notional_sol,notional_opened_sol,
                      max_loss_sol,realized_loss_sol,disabled_at,disabled_reason
               FROM paper_calibration_mode WHERE id=1"""
        )
    except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError):
        return {"enabled": False, "reason": "calibration_mode_schema_missing"}
    if row is None:
        return {"enabled": False, "reason": "calibration_mode_row_missing"}
    now = datetime.now(timezone.utc)
    return {
        "enabled": calibration_mode_is_active(row, now=now),
        "enabled_at": _json_time(row["enabled_at"]),
        "expires_at": _json_time(row["expires_at"]),
        "enabled_by": row["enabled_by"],
        "enable_reason": row["enable_reason"],
        "max_trades": int(row["max_trades"]),
        "trades_opened": int(row["trades_opened"]),
        "max_notional_sol": float(row["max_notional_sol"]),
        "notional_opened_sol": float(row["notional_opened_sol"]),
        "max_loss_sol": float(row["max_loss_sol"]),
        "realized_loss_sol": float(row["realized_loss_sol"]),
        "disabled_at": _json_time(row["disabled_at"]),
        "disabled_reason": row["disabled_reason"],
    }

# Account risk is identical for every candidate of an account in a daemon
# cycle, yet recovery re-reads every position, fill and order key per mint
# (186 ms in the 2026-12-16 slow-section log, second only to candles).
# Coalesce concurrent reads per account and cache briefly like the cohort:
# 30 s of staleness cannot authorize anything the uncached read would not,
# because record_entry re-checks paused/frozen/max-open-positions and the
# calibration budgets atomically at the ledger. Failures are never cached.
_ACCOUNT_RISK_CACHE_TTL_SECONDS = 30.0
_account_risk_cache: dict = {}
_account_risk_inflight: dict = {}


async def _account_risk_snapshot(pool, account_id):
    """Recovered PAPER account risk for the envelope; (data, missing_reason)."""
    now = time.monotonic()
    cached = _account_risk_cache.get(account_id)
    if cached is not None and now - cached[0] < _ACCOUNT_RISK_CACHE_TTL_SECONDS:
        return cached[1]
    inflight = _account_risk_inflight.get(account_id)
    if inflight is not None:
        return await inflight
    task = asyncio.ensure_future(_account_risk_snapshot_uncached(pool, account_id))
    _account_risk_inflight[account_id] = task
    try:
        result = await task
    finally:
        _account_risk_inflight.pop(account_id, None)
    if result[0] is not None:
        _account_risk_cache[account_id] = (time.monotonic(), result)
    return result


async def _account_risk_snapshot_uncached(pool, account_id):
    try:
        recovered_account = await recover_account_snapshot(pool, account_id)
        recovered_risk = recovered_account["risk"]
        recovered_policy = recovered_account["account"]
        equity = Decimal(recovered_risk["equity_realized_only_sol"])
        daily_pnl = Decimal(recovered_risk["daily_realized_pnl_24h_sol"])
        if not equity.is_finite() or equity <= 0:
            raise ValueError("paper_account_equity_not_positive")
        max_position = equity * Decimal(recovered_policy["max_single_position_fraction"])
        max_exposure = equity * Decimal(recovered_policy["max_aggregate_exposure_fraction"])
        daily_loss_fraction = max(Decimal(0), -daily_pnl / equity)
        account_risk_data = {
            "account_id": recovered_account["account"]["account_id"],
            "account_mode": recovered_account["account"]["account_mode"],
            "paused": recovered_account["account"]["paused"],
            "entries_frozen": recovered_account["account"]["entries_frozen"],
            "reconciliation": recovered_account["reconciliation"],
            "source": recovered_account["source"],
            **recovered_risk,
            "equity_sol": str(equity),
            "risk_fraction": recovered_risk["risk_fraction"],
            "stop_distance_fraction": recovered_risk["stop_distance_fraction"],
            "max_position_sol": str(max_position),
            "current_exposure_sol": recovered_risk["open_cost_basis_exposure_sol"],
            "max_exposure_sol": str(max_exposure),
            "daily_loss_fraction": str(daily_loss_fraction),
            "mark_to_market_available": False,
            "snapshot_scope": "fictitious_paper_account_only",
        }
        return account_risk_data, "mark_to_market_and_executable_exit_quote_unavailable"
    except (PaperLedgerCorruption, PaperAccountUnavailable, ValueError, InvalidOperation):
        return None, "paper_ledger_recovery_or_risk_policy_invalid"

# Singleflight for strategy-input envelopes (2026-12-19): two
# runtimes ask for the same hot mints in the same cycle and each
# assembly costs ~25 DB reads. Concurrent asks share one assembly;
# no TTL cache, so freshness semantics are exactly as before.
# Auth is verified per request before joining a flight.
_strategy_input_inflight: dict = {}


def _jupiter_quote_admissible(route_quote, now) -> tuple[bool, int | None]:
    """(admissible, age_ms) for a Jupiter route quote as execution venue.

    Single definition for the envelope venue selection and the
    sell-depth ladder prewarm intention: a fresh (<=120 s),
    fee-complete, positive-amount quote whose measured round-trip
    cost and impacts are inside the entry bars. A quote that fails
    here must not mask a complete curve/PumpSwap tuple, and must not
    spend ladder turns prewarming a venue that will not be selected.
    Thresholds are the existing entry bars, unchanged.
    """
    if route_quote is None:
        return False, None
    age_ms = max(0, int((now - route_quote["observed_at"]).total_seconds() * 1000))
    fresh = (
        age_ms <= 120_000
        and bool(route_quote["network_fees_complete"])
        and bool(route_quote["transfer_fee_complete"])
        and str(route_quote["buy_out_amount_raw"] or "0").isdigit()
        and int(route_quote["buy_out_amount_raw"] or 0) > 0
        and str(route_quote["sell_out_amount_raw"] or "0").isdigit()
        and int(route_quote["sell_out_amount_raw"] or 0) > 0
    )
    if not fresh:
        return False, age_ms
    cost = jupiter_round_trip_cost_fraction(route_quote)

    def _impact_ok(value, cap):
        try:
            value = float(value)
        except (TypeError, ValueError):
            return False
        return value == value and 0.0 <= value <= cap

    admissible = (
        cost is not None and cost <= 0.20
        and _impact_ok(route_quote["buy_price_impact_pct"], 3.0)
        and _impact_ok(route_quote["sell_price_impact_pct"], 5.0)
    )
    return admissible, age_ms


async def internal_strategy_input_evidence(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    account_id = request.query.get("account_id", "")
    key = (mint, account_id)
    inflight = _strategy_input_inflight.get(key)
    if inflight is not None:
        body = await asyncio.shield(inflight)
        return web.Response(body=body, content_type="application/json")
    future = asyncio.get_running_loop().create_future()
    _strategy_input_inflight[key] = future
    try:
        response = await _internal_strategy_input_evidence_uncached(
            request, authenticated=True)
        body = response.body
        if not future.done():
            future.set_result(body)
        return response
    except BaseException as exc:
        if not future.done():
            future.set_exception(exc)
            # Avoid unretrieved-exception noise when no waiter joined.
            future.exception()
        raise
    finally:
        _strategy_input_inflight.pop(key, None)


def launch_flow_sql() -> str:
    """Strategy-envelope demand query (batch 37, 2026-12-26).

    Built on the canonical demand_flow_ctes_sql chain shared
    verbatim with candidate_discovery.demand_flow_lateral_sql
    (router / hot-activity view), so the envelope the Rust gate
    judges and the shadow/router view cannot drift apart. This
    final SELECT only adds envelope telemetry (reconciled, raw
    and excluded counts, creator_sold_60s, demand_as_of_ms) on
    top of the same events CTE. Params: $1 mint, $2 creator,
    $3 provider id array.
    """
    return f"""{demand_flow_ctes_sql(
        "$1", "$2::text", "($3::text[])[1]", "($3::text[])[2]")}
               SELECT
                 COUNT(DISTINCT (e.signature,e.event_index,e.program_id))
                   AS reconciled_events_5m,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.observed_at >= now()-interval '30 seconds'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS organic_buyers_30s,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.actor_wallet <> $2
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN (SELECT actor_wallet FROM cross_wash)
                   ) END AS unique_buyers_5m,
                 (SELECT known FROM related_known) AS demand_related_known,
                 -- Demand attribution funnel (batch 9): every dual
                 -- buyer is accounted raw -> excluded -> counted, so
                 -- a non-pass reads as market vs unmeasurable.
                 -- Telemetry only; gate counts above are unchanged.
                 (EXTRACT(EPOCH FROM now())*1000)::bigint
                   AS demand_as_of_ms,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought'
                     AND e.observed_at >= now()-interval '30 seconds')
                   AS raw_dual_buyers_30s,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought') AS raw_dual_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet=$2)
                   AS excluded_creator_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM related_actors))
                   AS excluded_related_buyers_5m,
                 COUNT(DISTINCT e.actor_wallet) FILTER (
                   WHERE e.relation='bought' AND e.actor_wallet<>$2
                     AND e.actor_wallet NOT IN
                       (SELECT actor_wallet FROM related_actors)
                     AND e.actor_wallet IN
                       (SELECT actor_wallet FROM wash))
                   AS excluded_wash_buyers_5m,
                 BOOL_OR(
                   e.relation='sold' AND e.actor_wallet=$2
                   AND e.observed_at >= now()-interval '60 seconds'
                 ) AS creator_sold_60s,
                 MAX(e.observed_at) AS latest_observed_at
               FROM events e"""


async def _internal_strategy_input_evidence_uncached(
        request: web.Request, *, authenticated: bool = False) -> web.Response:
    """Versioned, HMAC-authenticated evidence envelope. Partial observations stay partial."""
    evidence_started = time.monotonic()
    request_received_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    request_received_monotonic_ns = time.monotonic_ns()
    trace_id = uuid.uuid4().hex
    timings: dict[str, int] = {}
    raw = await request.read()
    if not authenticated:
        # The singleflight wrapper already verified HMAC+nonce;
        # verifying again would trip nonce replay protection.
        await authenticate_internal_paper(request, raw)
    timings["auth"] = round((time.monotonic() - evidence_started) * 1000)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")

    provider_ids = configured_provider_ids()
    # Holder rows come from the external dual providers (Alchemy C +
    # Helius D); ids only here, RPC URLs/keys stay on the collector.
    holder_provider_ids = configured_holder_provider_ids()
    # Validate the account before the heavy reads: a bad account_id must
    # fail fast instead of after ~25 evidence queries.
    raw_account_id = request.query.get("account_id", "")
    try:
        requested_account_id = uuid.UUID(raw_account_id)
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="valid account_id query parameter required")
    pool = request.app[POOL_KEY]
    slots = request.app[EVIDENCE_DB_SLOTS_KEY]
    async with pool.acquire() as conn:
        paper_account = await conn.fetchrow(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1",
            requested_account_id,
        )
    if paper_account is None:
        raise web.HTTPNotFound(text="paper account not found")

    async def _sec_launch(conn):
        return await conn.fetchrow(
            """SELECT creator,created_at,created_slot,decoder_version,completeness
               FROM token_launches WHERE mint=$1""", mint,
        )
        # Exact two-branch form of "prefer a fresh SOL-quoted snapshot, else
        # the latest": the boolean-expression ORDER BY forced sorting every
        # snapshot of the mint (6.1 GB table) per candidate. Each branch is
        # a bounded newest-first index probe; branch priority preserves the
        # original ordering semantics.
    async def _sec_market(conn):
        return await conn.fetchrow(
            """WITH fresh AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,0 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND quote_token_address='So11111111111111111111111111111111111111112'
                   AND price_native IS NOT NULL AND liquidity_quote IS NOT NULL
                   AND observed_at >= now()-interval '75 seconds'
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               ), latest AS (
                 SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                        liquidity_quote::text,price_usd::text,liquidity_usd::text,
                        volume_m5_usd::text,volume_h1_usd::text,
                        buys_m5,sells_m5,observed_at,source,1 AS branch
                 FROM collector_market_snapshots
                 WHERE token_mint=$1 AND target_is_base=TRUE
                   AND observed_at <= now()
                 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
               )
               SELECT pair_address,target_is_base,quote_token_address,price_native,
                      liquidity_quote,price_usd,liquidity_usd,
                      volume_m5_usd,volume_h1_usd,
                      buys_m5,sells_m5,observed_at,source
               FROM (SELECT * FROM fresh UNION ALL SELECT * FROM latest) ranked
               -- Batch 20: a SOL-quoted snapshot up to 75 s old masked
               -- a 1 s snapshot of another pair; no gate calls 75 s
               -- fresh (2 s strategy lag, 120 s component). The SOL
               -- branch only wins when it is within 2 s of the latest
               -- snapshot overall; otherwise the newest wins.
               ORDER BY (CASE WHEN branch=0 AND NOT EXISTS (
                           SELECT 1 FROM latest
                           WHERE latest.observed_at
                                 > ranked.observed_at
                                   + interval '2 seconds')
                         THEN 0 ELSE 1 END),
                        branch DESC LIMIT 1""", mint,
        )
    async def _sec_checkpoint(conn):
        return await conn.fetchrow(
            """SELECT checkpoint_name,captured_at,drift_ms,slot,liquidity_quote::text,
                      market_cap_quote::text,unique_buyers,unique_sellers,
                      creator_sold_supply_pct::text,related_wallet_sold_supply_pct::text,
                      top1_holder_pct::text,top5_holder_pct::text,top10_holder_pct::text,
                      sell_quote_available,sell_quote_age_ms,sell_price_impact_pct::text,
                      sell_depth_to_position_ratio::text,feed_coverage,completeness
               FROM launch_checkpoints WHERE mint=$1
               ORDER BY captured_at DESC LIMIT 1""", mint,
        )
    async def _sec_graph(conn):
        return await conn.fetchrow(
            """WITH graph AS (
                 SELECT COUNT(*) AS edge_count,
                        COUNT(DISTINCT CASE WHEN from_entity_id=$1 THEN to_entity_id
                                            ELSE from_entity_id END) AS connected_wallets,
                        COALESCE(SUM(event_count),0) AS event_count,
                        COUNT(DISTINCT relation) AS relation_types,
                        MAX(last_seen_at) AS latest_event_at
                 FROM wallet_graph_edges
                 WHERE from_entity_id=$1 OR to_entity_id=$1
               ), evidence AS (
                 SELECT COUNT(*) AS evidence_count,
                        COUNT(*) FILTER (WHERE provider_count=2) AS provider_confirmed_evidence_count,
                        -- Coverage over the last 30 minutes, not all history:
                        -- one historical single-provider evidence (or purged
                        -- sources) made 100% unreachable forever for a mint.
                        CASE WHEN COUNT(*) FILTER (WHERE recent)=0 THEN 0
                             ELSE COUNT(*) FILTER (WHERE recent AND provider_count=2)*100.0
                                  / COUNT(*) FILTER (WHERE recent) END
                          AS provider_agreement_coverage_pct
                 FROM (
                   SELECT e.signature,e.event_index,e.program_id,
                          BOOL_OR(e.observed_at >= now()-interval '30 minutes') AS recent,
                          CASE WHEN EXISTS (
                            SELECT 1
                            FROM collector_decoded_events de
                            JOIN collector_decoded_event_sources s
                              ON s.signature=de.signature AND s.event_index=de.event_index
                             AND s.program_id=de.program_id AND s.provider_id=ANY($2::text[])
                             AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                             AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                            WHERE de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                            GROUP BY de.program_id
                            HAVING COUNT(DISTINCT s.provider_id)=2
                          ) THEN 2 ELSE 0 END AS provider_count
                   FROM wallet_graph_evidence e
                   JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                   WHERE ge.from_entity_id=$1 OR ge.to_entity_id=$1
                   GROUP BY e.signature,e.event_index,e.program_id
                 ) verified
               )
               SELECT graph.*,evidence.evidence_count,evidence.provider_confirmed_evidence_count,
                      evidence.provider_agreement_coverage_pct
               FROM graph CROSS JOIN evidence""", mint, list(provider_ids),
        )
    async def _sec_candles(conn):
        # Bounded probes only (2026-12-16: candles was 4,440 ms of a 4,509 ms
        # envelope, most mints >15 s under contention). The sticky-pair
        # selection is the shared SQL from collector/gecko_ohlcv.py
        # (materialised 30-minute slice on idx_market_snapshots_recent_pair,
        # migration 099; a pair with persisted candles wins over a
        # liquidity flip so the envelope reads the pair the OHLCV
        # claim actually polls), and the candle probe is pair-led so
        # idx_ohlcv_candles_pair_covering (100) serves the newest 120
        # closed candles index-only.
        return await conn.fetch(
            f"""SELECT c.candle_opened_at,c.open_usd::text,c.high_usd::text,
                      c.low_usd::text,c.close_usd::text,c.volume_usd::text,
                      c.fetched_at,c.provider,c.pair_address
               FROM collector_ohlcv_candles c
               WHERE c.pair_address=({sticky_best_pair_sql("$1")})
                 AND c.token_mint=$1 AND c.timeframe_seconds=60
                 AND c.candle_opened_at <= now()-interval '60 seconds'
               ORDER BY c.candle_opened_at DESC LIMIT 120""", mint,
        )
    async def _sec_authority(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.mint_authority,latest.freeze_authority,latest.supply_raw,
                      latest.decimals,latest.initialized,
                      latest.token_2022_extensions_present,latest.account_data_len,
                      latest.permanent_delegate,latest.transfer_hook_present,
                      latest.default_frozen,latest.non_transferable,
                      latest.transfer_fee_bps,latest.extensions_parse_status
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,mint_authority,
                        freeze_authority,supply_raw::text AS supply_raw,decimals,initialized,
                        token_2022_extensions_present,account_data_len,
                        permanent_delegate,transfer_hook_present,default_frozen,
                        non_transferable,transfer_fee_bps,extensions_parse_status
                 FROM collector_mint_authority_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(provider_ids),
        )
    async def _sec_holder(conn):
        return await conn.fetch(
            """SELECT latest.provider_id,latest.slot,latest.observed_at,latest.owner_program,
                      latest.supply_raw,latest.account_count,latest.top10_account_balance_pct,
                      latest.mapped_owner_count,latest.mapped_account_count,
                      latest.owner_mapping_coverage_pct,latest.accounts,
                      latest.census_accounted_raw,latest.census_account_count,
                      latest.census_slot,latest.census_observed_at,
                      latest.census_status,latest.census_reason,latest.census_provider_id,
                      latest.census_supply_raw,latest.census_related_raw,
                      latest.census_related_digest
               FROM unnest($2::text[]) AS wanted(provider_id)
               JOIN LATERAL (
                 SELECT provider_id,slot,observed_at,owner_program,supply_raw::text AS supply_raw,
                        account_count,top10_account_balance_pct::text AS top10_account_balance_pct,
                        mapped_owner_count,mapped_account_count,
                        owner_mapping_coverage_pct::text AS owner_mapping_coverage_pct,accounts,
                        census_accounted_raw::text AS census_accounted_raw,
                        census_account_count,census_slot,census_observed_at,
                        census_status,census_reason,census_provider_id,
                        census_supply_raw::text AS census_supply_raw,
                        census_related_raw::text AS census_related_raw,
                        census_related_digest
                 FROM collector_holder_sample_observations
                 WHERE mint=$1 AND provider_id=wanted.provider_id
                 ORDER BY observed_at DESC LIMIT 1
               ) latest ON TRUE
               ORDER BY latest.provider_id""", mint, list(holder_provider_ids),
        )
    async def _sec_route_quote(conn):
        # Batch 22: LIMIT 8 like curve/PumpSwap. LIMIT 1 took the
        # newest row even when incomplete, masking an admissible
        # quote seconds older inside the 120 s window (trio null
        # with a valid quote in DB). Selection below picks the
        # first admissible row, else the newest.
        return await conn.fetch(
            """SELECT quote_provider,observed_at,quote_size_lamports,
                      buy_out_amount_raw::text,buy_router,buy_route_labels,
                      buy_price_impact_pct::text,buy_fee_bps::text,buy_fee_mint,
                      sell_out_amount_raw::text,sell_router,sell_route_labels,
                      sell_price_impact_pct::text,sell_fee_bps::text,sell_fee_mint,
                      round_trip_route_return_pct::text,quote_only,transaction_built,
                      simulated,signature_fee_lamports,priority_fee_estimate_lamports,
                      rent_and_ata_cost_lamports,network_fee_total_lamports,
                      network_fees_complete,buy_network_fees,sell_network_fees,
                      transfer_fee_complete,execution_ready,missing
               FROM collector_jupiter_route_quotes
               WHERE mint=$1 ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_curve_quote(conn):
        # Latest dual-RPC bonding-curve quote: the execution producer
        # for pre-graduation mints Jupiter cannot route. Indexed by
        # pumpfun_curve_quotes_latest_idx (mint, observed_at DESC).
        return await conn.fetch(
            """SELECT mint,curve_address,slot,virtual_token_reserves::text,
                      virtual_quote_reserves::text,real_token_reserves::text,
                      real_quote_reserves::text,token_total_supply::text,
                      curve_complete,creator,quote_mint,quote_size_lamports,
                      buy_impact_pct_gross::text,sell_impact_pct_gross::text,
                      provider_quorum,fee_schedule_complete,execution_ready,
                      net_quote_payload,observed_at
               FROM pumpfun_curve_quotes
               WHERE mint=$1
                 AND provider_quorum=TRUE AND fee_schedule_complete=TRUE
                 AND curve_complete=FALSE AND quote_mint IS NULL
                 AND net_quote_payload IS NOT NULL
                 AND observed_at >= now() - interval '120 seconds'
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_pumpswap_quote(conn):
        # Latest dual-RPC PumpSwap quotes: execution producer for
        # graduated (boost) mints Jupiter cannot route. Exact 0.03 SOL
        # size only; execution_venue recomputes the payload exactly.
        return await conn.fetch(
            """SELECT mint,pool_address,slot,quote_input_raw,
                      quote_payload,fee_provenance,observed_at
               FROM pumpfun_pumpswap_quotes
               WHERE mint=$1 AND quote_input_raw=30000000
                 AND observed_at >= now() - interval '120 seconds'
                 AND observed_at <= now()
               ORDER BY observed_at DESC,quote_id DESC LIMIT 8""", mint,
        )
    async def _sec_hot_candidate(conn):
        # Hot-set membership read in phase 1 (parallel) so the
        # sell-depth ladder prewarm intention can fire as soon as
        # the route quote and account risk land, instead of after
        # every component is built; also removes the old serial
        # hot-check query from the ladder section.
        return await conn.fetchval(
            "SELECT candidate_state='awaiting_engine_input' "
            "FROM paper_candidate_queue WHERE mint=$1", mint)
    async def _sec_vault_identity(conn):
        # Dual-RPC venue vault identity (migration 111): quorum curve
        # state or quorum pool state (boost pools included, recorded
        # on the quote-rejection path). Freshness/proof are judged in
        # strategy_evidence; a missing table is simply not proven.
        try:
            return await conn.fetch(
                """SELECT mint,venue,authority,vault_token_account,
                          token_program,slot,provider_a_slot,
                          provider_b_slot,source,observed_at
                   FROM collector_venue_vault_observations
                   WHERE mint=$1
                   ORDER BY observed_at DESC LIMIT 2""", mint,
            )
        except asyncpg.UndefinedTableError:
            return []
    async def _sec_feeds(conn):
        return await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE enabled=TRUE AND provider_id=ANY($1::text[])
               ORDER BY provider_id""",
            list(provider_ids),
        )
    async def _sec_event_trace(conn):
        # Bounded provenance for the exact dual-provider events contributing to
        # this mint's recent flow. UTC wall timestamps remain separate; Rust uses
        # the explicit monotonic anchor only after verifying boot/time-namespace identity.
        return await conn.fetch(
            """WITH selected AS (
                 SELECT e.signature,e.slot,
                        array_agg(DISTINCT e.event_index ORDER BY e.event_index)
                          AS event_indices,
                        array_agg(DISTINCT e.program_id ORDER BY e.program_id)
                          AS program_ids,
                        array_agg(DISTINCT e.relation ORDER BY e.relation)
                          AS relations,
                        MAX(e.observed_at) AS event_observed_at,
                        MAX(e.received_at) AS canonical_received_at
                 FROM collector_decoded_events e
                 JOIN collector_event_balance_deltas d
                   ON d.signature=e.signature AND d.event_index=e.event_index
                  AND d.program_id=e.program_id AND d.mint=e.mint
                  AND d.actor_wallet=e.actor_wallet AND d.relation=e.relation
                  AND d.direction_consistent=TRUE
                  AND d.balance_status IN ('complete','quote_delta_missing')
                  AND ((e.relation='bought' AND d.token_delta_raw>0)
                       OR (e.relation='sold' AND d.token_delta_raw<0))
                 WHERE e.mint=$1 AND e.relation IN ('bought','sold')
                   AND COALESCE(e.observed_at,e.received_at)
                         >= now()-interval '5 minutes'
                   AND COALESCE(e.observed_at,e.received_at) <= now()
                   AND EXISTS (
                     SELECT 1 FROM collector_decoded_event_sources source
                     WHERE source.signature=e.signature AND source.slot=e.slot
                       AND source.event_index=e.event_index
                       AND source.program_id=e.program_id
                       AND source.mint=e.mint AND source.actor_wallet=e.actor_wallet
                       AND source.relation=e.relation
                       AND source.provider_id=ANY($2::text[])
                     GROUP BY source.signature,source.slot,
                              source.event_index,source.program_id
                     HAVING COUNT(DISTINCT source.provider_id)=cardinality($2::text[])
                   )
                 GROUP BY e.signature,e.slot
                 ORDER BY MAX(COALESCE(e.observed_at,e.received_at)) DESC,e.slot DESC
                 LIMIT 12
               )
               SELECT e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                      floor(extract(epoch FROM e.event_observed_at)*1000)::bigint
                        AS event_observed_at_ms,
                      floor(extract(epoch FROM e.canonical_received_at)*1000)::bigint
                        AS canonical_received_at_ms,
                      jsonb_agg(jsonb_build_object(
                        'provider_id',p.provider_id,
                        'source_observed_at_ms',
                          floor(extract(epoch FROM p.source_observed_at)*1000)::bigint,
                        'collector_received_at_ms',
                          floor(extract(epoch FROM p.source_received_at)*1000)::bigint,
                        'raw_notification_received_at_ms',
                          floor(extract(epoch FROM p.raw_received_at)*1000)::bigint,
                        'stream_received_monotonic_ns',p.stream_received_monotonic_ns,
                        'host_boot_id',p.host_boot_id,
                        'time_namespace_id',p.time_namespace_id,
                        'transaction_fetched_at_ms',
                          floor(extract(epoch FROM p.transaction_fetched_at)*1000)::bigint,
                        'raw_notification_count',COALESCE(p.raw_notification_count,0),
                        'decode_attempts_max',p.decode_attempts_max,
                        'raw_persist_batch_us_max',p.raw_persist_batch_us_max,
                        'raw_persist_batch_size_max',p.raw_persist_batch_size_max,
                        'slot_offset_max',p.slot_offset_max,
                        'queue_dispatch_us_max',p.queue_dispatch_us_max,
                        'queue_wait_us_max',p.queue_wait_us_max,
                        'decode_semaphore_wait_us_max',p.decode_semaphore_wait_us_max,
                        'pre_hydration_setup_us_max',p.pre_hydration_setup_us_max,
                        'hydration_us_max',p.hydration_us_max,
                        'decode_persist_us_max',p.decode_persist_us_max,
                        'decode_started_at_ms',
                          floor(extract(epoch FROM p.decode_started_at)*1000)::bigint,
                        'decode_completed_at_ms',
                          floor(extract(epoch FROM p.decode_completed_at)*1000)::bigint,
                        'decode_attempt_db_elapsed_ms_max',p.decode_attempt_db_elapsed_ms_max,
                        'decode_statuses',COALESCE(p.decode_statuses,'[]'::jsonb)
                      ) ORDER BY p.provider_id) AS provider_observations
               FROM selected e
               JOIN LATERAL (
                 SELECT s.provider_id,
                        MAX(s.observed_at) AS source_observed_at,
                        MAX(s.received_at) AS source_received_at,
                        r.raw_received_at,r.transaction_fetched_at,
                        r.raw_notification_count,r.decode_attempts_max,
                        r.stream_received_monotonic_ns,r.host_boot_id,
                        r.time_namespace_id,r.raw_persist_batch_us_max,
                        r.raw_persist_batch_size_max,r.slot_offset_max,
                        r.queue_dispatch_us_max,r.queue_wait_us_max,
                        r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                        r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                        r.decode_persist_us_max,r.decode_started_at,
                        r.decode_completed_at,r.decode_statuses
                 FROM collector_decoded_event_sources s
                 LEFT JOIN LATERAL (
                   SELECT MIN(received_at) AS raw_received_at,
                          MAX(transaction_fetched_at) AS transaction_fetched_at,
                          COUNT(*)::integer AS raw_notification_count,
                          MAX(decode_attempts) AS decode_attempts_max,
                          (array_agg(yellowstone_stream_received_monotonic_ns
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS stream_received_monotonic_ns,
                          (array_agg(yellowstone_host_boot_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS host_boot_id,
                          (array_agg(yellowstone_time_namespace_id
                            ORDER BY received_at DESC,id DESC)
                            FILTER (WHERE yellowstone_stream_received_monotonic_ns IS NOT NULL))[1]
                            AS time_namespace_id,
                          MAX(yellowstone_raw_persist_batch_us)
                            AS raw_persist_batch_us_max,
                          MAX(yellowstone_raw_persist_batch_size)
                            AS raw_persist_batch_size_max,
                          MAX(yellowstone_slot_offset) AS slot_offset_max,
                          MAX(yellowstone_queue_dispatch_us)
                            AS queue_dispatch_us_max,
                          MAX(yellowstone_queue_wait_us) AS queue_wait_us_max,
                          MAX(yellowstone_decode_semaphore_wait_us)
                            AS decode_semaphore_wait_us_max,
                          MAX(yellowstone_pre_hydration_setup_us)
                            AS pre_hydration_setup_us_max,
                          MAX(EXTRACT(EPOCH FROM (
                            yellowstone_decode_completed_at-yellowstone_decode_started_at
                          ))*1000.0) AS decode_attempt_db_elapsed_ms_max,
                          MAX(yellowstone_hydration_us) AS hydration_us_max,
                          MAX(yellowstone_decode_persist_us)
                            AS decode_persist_us_max,
                          MIN(yellowstone_decode_started_at) AS decode_started_at,
                          MAX(yellowstone_decode_completed_at) AS decode_completed_at,
                          to_jsonb(array_agg(DISTINCT decode_status))
                            AS decode_statuses
                   FROM collector_raw_notifications raw
                   WHERE raw.signature=s.signature AND raw.slot=s.slot
                     AND raw.provider_id=s.provider_id
                 ) r ON TRUE
                 WHERE s.signature=e.signature AND s.slot=e.slot
                   AND s.mint=$1 AND s.provider_id=ANY($2::text[])
                 GROUP BY s.provider_id,r.raw_received_at,r.transaction_fetched_at,
                          r.raw_notification_count,r.decode_attempts_max,
                          r.stream_received_monotonic_ns,r.host_boot_id,
                          r.time_namespace_id,r.raw_persist_batch_us_max,
                          r.raw_persist_batch_size_max,r.slot_offset_max,
                          r.queue_dispatch_us_max,r.queue_wait_us_max,
                          r.decode_semaphore_wait_us_max,r.pre_hydration_setup_us_max,
                          r.decode_attempt_db_elapsed_ms_max,r.hydration_us_max,
                          r.decode_persist_us_max,r.decode_started_at,
                          r.decode_completed_at,r.decode_statuses
               ) p ON TRUE
               GROUP BY e.signature,e.slot,e.event_indices,e.program_ids,e.relations,
                        e.event_observed_at,e.canonical_received_at
               HAVING COUNT(DISTINCT p.provider_id)=cardinality($2::text[])
               ORDER BY COALESCE(e.canonical_received_at,e.event_observed_at) DESC,e.slot DESC""",
            mint, list(provider_ids),
        )

    async def _sec_launch_flow(conn):
        # Demand gate counts (organic 30s / unique 5m, thresholds
        # 8/20 unchanged) from dual-provider decoded events with
        # direction-consistent token deltas, not quote-notional
        # reconciliation: native-SOL PumpSwap quote legs never appear
        # in token balances, so reconciled-only counting made
        # unique_buyers_5m/organic_buyers_30s structurally 0 for
        # graduated pools with real activity (2026-12-18 production:
        # quote_delta_missing 322/349).
        #
        # Organic demand excludes the creator, creator-related
        # wallets (dual-agreement funding links creator->dest and
        # funder-of-creator->dest, plus provider-confirmed graph
        # edges funded_by/cluster_candidate involving the creator;
        # same definition as strategy_evidence._related_set and
        # holder_samples._load_related_set, venue wallets not
        # excluded so exclusion may overstate, never understate),
        # and current-window wash round-trippers (sold >=80% of
        # bought in the 5m window, inventory-matched like
        # strategy_evidence._wash_trade). If the creator is unknown
        # or the funding (>2000) / graph (>500) related fetch would
        # truncate, the related set is unknown and both counts are
        # NULL (missing evidence, fail-closed), never a partial
        # count and never 0.
        # Related membership, not enumeration (2026-12-23 batch
        # 8): enumeration truncated permanently for hyperactive
        # creators (>2000 funding pairs / >500 graph edges, table
        # only grows), reading demand NULL forever. Membership
        # classifies each distinct observed buyer exactly; unknown
        # means only an unknown creator. Batch 37: the SQL itself
        # is launch_flow_sql(), built on the canonical
        # demand_flow_ctes_sql chain shared with the router /
        # hot-activity lateral.
        return await conn.fetchrow(
            launch_flow_sql(),
            mint, launch["creator"] if launch else None,
            list(provider_ids),
        )

    # Phase 1: independent sections concurrently, slot-bounded globally.
    (launch, market, checkpoint, graph, candles, authority_rows,
     holder_rows, cohort_result, route_quote_rows, curve_quote_rows, feed_rows,
     account_risk, vault_identity_rows, pumpswap_quote_rows,
     hot_candidate) = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch", _sec_launch),
        _evidence_section(pool, slots, timings, "market", _sec_market),
        _evidence_section(pool, slots, timings, "checkpoint", _sec_checkpoint),
        _evidence_section(pool, slots, timings, "graph", _sec_graph),
        _evidence_section(pool, slots, timings, "candles", _sec_candles),
        _evidence_section(pool, slots, timings, "authority", _sec_authority),
        _evidence_section(pool, slots, timings, "holder", _sec_holder),
        _evidence_section(pool, slots, timings, "cohort",
                          lambda conn: _fetch_cohort_rows(conn, requested_account_id)),
        _evidence_section(pool, slots, timings, "route_quote", _sec_route_quote),
        _evidence_section(pool, slots, timings, "curve_quote", _sec_curve_quote),
        _evidence_section(pool, slots, timings, "feeds", _sec_feeds),
        _evidence_timed(slots, timings, "account_risk",
                        lambda: _account_risk_snapshot(pool, paper_account["account_id"])),
        _evidence_section(pool, slots, timings, "vault_identity",
                          _sec_vault_identity),
        _evidence_section(pool, slots, timings, "pumpswap_quote",
                          _sec_pumpswap_quote),
        _evidence_section(pool, slots, timings, "hot_candidate",
                          _sec_hot_candidate),
    )
    # Graduation is terminal: a fresh pool identity wins over a curve
    # identity from before migration; otherwise the freshest row.
    vault_identity = None
    if vault_identity_rows:
        _now = datetime.now(timezone.utc)
        fresh_rows = [
            dict(row) for row in vault_identity_rows
            if row["observed_at"] is not None
            and 0 <= (_now - row["observed_at"]).total_seconds() <= 120
        ]
        pool_rows = [row for row in fresh_rows
                     if row["venue"] == "pumpswap_pool"]
        vault_identity = (pool_rows[0] if pool_rows
                          else fresh_rows[0] if fresh_rows
                          else dict(vault_identity_rows[0]))
    account_risk_data, account_risk_missing_reason = account_risk
    # Batch 22 route-quote selection: first admissible row wins;
    # newest row is the fallback so age/no-spend telemetry still
    # names the latest observation. Same admissibility bars.
    route_quote = None
    _route_now = datetime.now(timezone.utc)
    for _row in route_quote_rows or []:
        if _jupiter_quote_admissible(_row, _route_now)[0]:
            route_quote = _row
            break
    if route_quote is None and route_quote_rows:
        route_quote = route_quote_rows[0]
    is_hot_candidate = bool(hot_candidate)
    position_lamports = intended_position_lamports(account_risk_data)
    # Sell-depth ladder prewarm intention (2026-12-22 batch 2): for a
    # hot mint whose execution venue will be Jupiter (same
    # admissibility definition as venue selection below), register
    # ladder interest now, before phase 2 and component assembly,
    # instead of only after every component is built. wait_seconds=0
    # never blocks the envelope: it starts/queues the one ladder
    # (cache, inflight coalescing and the 45 s refire throttle in
    # sell_depth dedupe it, so no extra Jupiter turns are spent) and
    # the bounded-wait call in the sell-depth section joins that
    # same fetch or its cache entry. Curve/PumpSwap venues keep
    # their deterministic reserve depth and never prewarm; an
    # inadmissible Jupiter quote does not spend ladder turns either.
    if is_hot_candidate and position_lamports is not None:
        _prewarm_now = datetime.now(timezone.utc)
        _jupiter_admissible, _ = _jupiter_quote_admissible(
            route_quote, _prewarm_now)
        if _jupiter_admissible:
            _prewarm_started = time.monotonic()
            try:
                from .jupiter_gateway import JupiterGateway
                await quote_sell_depth_ladder(
                    mint, position_lamports,
                    int(_prewarm_now.timestamp() * 1000),
                    wait_seconds=0,
                    gateway=JupiterGateway(request.app[POOL_KEY]),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            timings["sell_depth_prewarm"] = round(
                (time.monotonic() - _prewarm_started) * 1000)
    holder_owners = []
    for holder_row in holder_rows:
        holder_accounts = holder_row["accounts"]
        if isinstance(holder_accounts, str):
            holder_accounts = _json_value(holder_accounts)
        if isinstance(holder_accounts, list):
            holder_owners.extend(
                item.get("owner") for item in holder_accounts if isinstance(item, dict)
            )
    # Phase 2: reads that depend on launch/market/holder rows.
    async def _evidence_rows_timed():
        started = time.monotonic()
        try:
            return await fetch_strategy_evidence_rows(
                mint=mint, creator=launch["creator"] if launch else None,
                created_at=launch["created_at"] if launch else None,
                created_slot=int(launch["created_slot"]) if launch and launch["created_slot"] is not None else None,
                provider_ids=list(provider_ids), holder_owners=holder_owners,
                pair_address=market["pair_address"] if market else None,
                quote_mint=market["quote_token_address"] if market else None,
                now=datetime.now(timezone.utc),
                pool=pool, db_slots=slots, timings=timings,
            )
        finally:
            timings["evidence_rows"] = round((time.monotonic() - started) * 1000)

    launch_flow, evidence_rows, event_trace_rows = await asyncio.gather(
        _evidence_section(pool, slots, timings, "launch_flow", _sec_launch_flow),
        _evidence_rows_timed(),
        _evidence_section(pool, slots, timings, "event_trace", _sec_event_trace),
    )
    # Feed health is judged on one fresh single-statement read of
    # both provider rows taken at component-build time, not on the
    # phase-1 read that may be seconds old under load (2026-12-19:
    # a stale phase-1 heartbeat made healthy feeds look gapped and
    # stale_component masked the real blocker). A failed re-read
    # keeps the older phase-1 rows: fail-closed, never fresher.
    try:
        feed_rows = await _evidence_section(
            pool, slots, timings, "feeds_final", _sec_feeds)
    except Exception:
        pass

    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    # Healthy = fresh heartbeat (<=30 s) AND, for the pair, slot
    # dispersion <=32 (provider_pair); count and pair verdict agree.
    healthy_ids = set(healthy_provider_ids(
        feed_rows, provider_ids, now=now, max_age_seconds=30))
    healthy_feeds = [
        row for row in feed_rows if row["provider_id"] in healthy_ids
    ]
    feed_healthy = provider_pair_healthy(
        feed_rows, provider_ids, now=now, max_age_seconds=30
    )
    components = {}
    holder_data = None
    holder_data_raw = None
    authority_agreement = False
    authority_fresh = False
    authority_data = None
    if len(authority_rows) == 2 and authority_rows[0]["provider_id"] != authority_rows[1]["provider_id"]:
        first, second = authority_rows
        fields = ("owner_program", "mint_authority", "freeze_authority", "supply_raw", "decimals", "initialized")
        authority_agreement = all(first[field] == second[field] for field in fields)
        slot_spread = abs(int(first["slot"]) - int(second["slot"]))
        authority_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in authority_rows)
        if authority_agreement and slot_spread <= 32 and authority_fresh:
            authority_data = {
                "provider_ids": [first["provider_id"], second["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": slot_spread,
                "owner_program": first["owner_program"],
                "mint_authority": first["mint_authority"],
                "freeze_authority": first["freeze_authority"],
                "mint_authority_active": first["mint_authority"] is not None,
                "freeze_authority_active": first["freeze_authority"] is not None,
                "supply_raw": first["supply_raw"], "decimals": int(first["decimals"]),
                "initialized": bool(first["initialized"]),
                "token_2022_extensions_present": any(row["token_2022_extensions_present"] for row in authority_rows),
                "feed_gap_detected": not feed_healthy,
                "top10_holder_pct": None,
                "top10_account_balance_pct": holder_data["top10_account_balance_pct"] if holder_data else None,
                "holder_sample": holder_data,
                "ownership_distribution_status": "partial_top20_token_account_sample" if holder_data else "missing",
            }

    holder_gap_reason = None
    if len(holder_provider_ids) != 2:
        holder_gap_reason = "holder_provider_not_configured"
    elif len(holder_rows) != 2:
        holder_gap_reason = "holders_dual_sample_missing"
    if len(holder_rows) == 2 and holder_rows[0]["provider_id"] != holder_rows[1]["provider_id"]:
        first_holder, second_holder = holder_rows
        verdict = holder_agreement(dict(first_holder), dict(second_holder))
        holder_slot_spread = verdict["slot_spread"]
        holder_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in holder_rows)
        if not verdict["agreement"]:
            holder_gap_reason = verdict["reason"]
        elif not holder_fresh:
            holder_gap_reason = "holders_dual_sample_stale"
        if verdict["agreement"] and holder_fresh:
            holder_data = {
                "provider_ids": [first_holder["provider_id"], second_holder["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": holder_slot_spread,
                "account_count": int(first_holder["account_count"]),
                "top10_account_balance_pct": verdict["top10_account_balance_pct"],
                "mapped_owner_count": int(first_holder["mapped_owner_count"]),
                "mapped_account_count": int(first_holder["mapped_account_count"]),
                "owner_mapping_coverage_pct": first_holder["owner_mapping_coverage_pct"],
                "sample_scope": "top_20_token_accounts_only_not_complete_holder_distribution",
                "owner_program": first_holder["owner_program"],
                "supply_raw": first_holder["supply_raw"],
                # Raw top-20 accounts stay internal (build_evidence_input
                # receives holder_data_raw): embedding them here, twice
                # more via token_snapshot/authority duplicates, pushed
                # the daemon decision evidence past 48 KiB and depth 8,
                # so exactly the hot mints with fresh dual holders
                # failed to persist. Digest + counts keep provenance.
                "accounts_digest": _holder_accounts_digest(
                    first_holder["accounts"], second_holder["accounts"]),
                "accounts_by_provider_count": [
                    len(_json_value(first_holder["accounts"]) or []),
                    len(_json_value(second_holder["accounts"]) or [])],
            }
            census_rows = [first_holder, second_holder]
            # Full revalidation (distinct witnesses, spread <=32,
            # accounted tolerance 0.50pp, census_supply_raw = sample
            # supply, freshness <=120 s): status alone never raises
            # the accounted bound.
            census_ok, census_reason, census_accounted, \
                census_related, census_digest = \
                _census_revalidation(census_rows, now)
            if census_ok:
                holder_data["census"] = {
                    "status": "available",
                    "accounted_raw": census_accounted,
                    "account_counts": [row.get("census_account_count")
                                       for row in census_rows],
                    "provider_ids": [row.get("census_provider_id")
                                     for row in census_rows],
                    "slot_spread": abs(int(first_holder["census_slot"])
                                       - int(second_holder["census_slot"])),
                }
            elif any(row.get("census_status") for row in census_rows):
                holder_data["census"] = {
                    "status": "failed",
                    "reason": census_reason or next(
                        (row.get("census_reason") for row in census_rows
                         if row.get("census_reason")), "census_unavailable"),
                }
            holder_data_raw = {
                **holder_data,
                "census_accounted_raw": census_accounted,
                "census_related_raw": census_related,
                "census_related_digest": census_digest,
                "accounts": first_holder["accounts"],
                "accounts_by_provider": [
                    first_holder["accounts"], second_holder["accounts"]],
            }
    if authority_data is not None:
        authority_data["top10_account_balance_pct"] = holder_data["top10_account_balance_pct"] if holder_data else None
        authority_data["holder_sample"] = holder_data
        authority_data["holder_gap_reason"] = holder_gap_reason
        authority_data["ownership_distribution_status"] = (
            "partial_top20_token_account_sample" if holder_data else "missing"
        )

    if market is not None:
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0)) / Decimal(int(market["sells_m5"])))
        components["token_snapshot"] = {
            "status": "partial",
            "source": market["source"],
            "observed_at_ms": observed_ms,
            "field_path": "token_snapshot",
            "data": {
                "age_seconds": max(0, (now_ms - observed_ms) // 1000),
                "price_usd": market["price_usd"],
                "liquidity_usd": market["liquidity_usd"],
                "volume_m5_usd": market["volume_m5_usd"],
                "volume_h1_usd": market["volume_h1_usd"],
                "price_sol": sol_metrics["price_sol"],
                "liquidity_sol": sol_metrics["liquidity_sol"],
                "market_cap_sol": sol_metrics["market_cap_sol"],
                "market_quote_mint": market["quote_token_address"],
                "buy_sell_ratio": buy_sell_ratio,
                "buys_m5": market["buys_m5"],
                "sells_m5": market["sells_m5"],
                "mint_authority_active": authority_data["mint_authority_active"] if authority_data else None,
                "freeze_authority_active": authority_data["freeze_authority_active"] if authority_data else None,
                # Dual-agreement maximum; apply_strategy_evidence
                # only replaces it with a computed value, never None.
                "top10_holder_pct": (
                    float(holder_data["top10_account_balance_pct"])
                    if holder_data and holder_data.get("top10_account_balance_pct") is not None
                    else None),
                "top10_account_balance_pct": authority_data["top10_account_balance_pct"] if authority_data else None,
                "holder_sample_scope": authority_data["ownership_distribution_status"] if authority_data else "missing",
                "holder_gap_reason": authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason,
                "creator_rug_rate": None,
                "source_lag_ms": max(0, now_ms - observed_ms),
                "pair_address": market["pair_address"],
                "liquidity_semantics": (
                    "wrapped_sol_quote_side_reserve_not_executable_depth"
                    if sol_metrics["liquidity_sol"] is not None
                    else "displayed_market_liquidity_not_executable_depth"
                ),
            },
        }
    else:
        components["token_snapshot"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_snapshot", "data": None,
            "missing_reason": "no_market_snapshot",
        }

    if graph is not None and int(graph["evidence_count"] or 0) > 0:
        # Provenance is when this cumulative graph state was observed, not
        # when its newest event happened: a quiet mint has no new edges, so
        # timestamping by latest event made every candidate without a trade
        # in the last 120 s permanently stale in the Rust adapter even
        # though the graph was just evaluated against healthy dual feeds
        # (2026-12-17 funnel: stale_component-onchain_graph on 13-14 of 20).
        # Event recency stays explicit in latest_event_age_ms for the
        # strategy to judge. Provenance is the live evaluation time
        # even when feeds are unhealthy (2026-12-19): falling back
        # to the latest event/checkpoint made stale_component mask
        # the real blockers. A feed gap still hard-blocks entry via
        # launch_behaviour/token_control feed_gap_detected and the
        # None live-flow fields; freshness here authorizes nothing.
        latest_event_ms = int(graph["latest_event_at"].timestamp() * 1000) if graph["latest_event_at"] else None
        observed_ms = now_ms
        components["onchain_graph"] = {
            "status": "partial",
            "source": "wallet_graph_edges+wallet_graph_evidence",
            "observed_at_ms": observed_ms,
            "field_path": "onchain_graph",
            "data": {
                "edge_count": int(graph["edge_count"] or 0),
                "connected_wallets": int(graph["connected_wallets"] or 0),
                "event_count": int(graph["event_count"] or 0),
                "evidence_count": int(graph["evidence_count"] or 0),
                "provider_confirmed_evidence_count": int(graph["provider_confirmed_evidence_count"] or 0),
                "provider_agreement_coverage_pct": float(graph["provider_agreement_coverage_pct"] or 0),
                "relation_types": int(graph["relation_types"] or 0),
                "latest_event_age_ms": max(0, now_ms - latest_event_ms) if latest_event_ms else None,
                "latest_event_at_ms": latest_event_ms,
                "scope": "direct_wallet_token_edges_only",
            },
        }
    else:
        components["onchain_graph"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "onchain_graph", "data": None,
            "missing_reason": "no_wallet_graph_evidence",
        }

    if launch is not None or checkpoint is not None or feed_rows:
        # Same provenance rule as onchain_graph: checkpoints are captured
        # only at 1m/5m/15m milestones, so min(checkpoint, heartbeat) made
        # launch_behaviour stale 120 s after the last milestone forever,
        # while the live parts (dual-provider flow windows, feed health)
        # are evaluated at query time. Provenance follows the live feed
        # observation; the checkpoint keeps its own captured_at
        # inside data. When feeds are unhealthy the component is
        # still observed live (2026-12-19): falling back to the
        # old checkpoint made stale_component-launch_behaviour mask
        # feed_gap_detected and the None organic/unique/reconciled
        # fields, which are the real, hard-blocking reasons. Live
        # provenance authorizes nothing while feed_gap is true.
        observed_ms = now_ms
        components["launch_behaviour"] = {
            "status": "partial",
            "source": "collector_feeds+dual_provider_capital_flow+token_launches+launch_checkpoints",
            "observed_at_ms": observed_ms,
            "field_path": "launch_behaviour",
            "data": {
                "creator": launch["creator"] if launch else None,
                "created_at_ms": int(launch["created_at"].timestamp() * 1000)
                    if launch and launch["created_at"] else None,
                "created_slot": launch["created_slot"] if launch else None,
                "decoder_version": launch["decoder_version"] if launch else None,
                "launch_completeness": launch["completeness"] if launch else None,
                "feed_gap_detected": not feed_healthy,
                "healthy_provider_count": len(healthy_feeds),
                "reconciled_flow_events_5m": int(launch_flow["reconciled_events_5m"] or 0) if feed_healthy else None,
                # NULL demand counts (related set unknown) stay
                # None: missing evidence, never coerced to 0.
                "organic_buyers_30s": int(launch_flow["organic_buyers_30s"]) if feed_healthy and launch_flow["organic_buyers_30s"] is not None else None,
                "unique_buyers_5m": int(launch_flow["unique_buyers_5m"]) if feed_healthy and launch_flow["unique_buyers_5m"] is not None else None,
                "demand_related_known": bool(launch_flow["demand_related_known"]),
                "demand_as_of_ms": int(launch_flow["demand_as_of_ms"])
                    if launch_flow["demand_as_of_ms"] is not None else None,
                "demand_unknown_reason": (
                    None if launch_flow["demand_related_known"]
                    else "creator_unknown"),
                "demand_diagnostics": {
                    "raw_dual_buyers_30s": int(
                        launch_flow["raw_dual_buyers_30s"] or 0),
                    "raw_dual_buyers_5m": int(
                        launch_flow["raw_dual_buyers_5m"] or 0),
                    "excluded_creator_buyers_5m": int(
                        launch_flow["excluded_creator_buyers_5m"] or 0),
                    "excluded_related_buyers_5m": int(
                        launch_flow["excluded_related_buyers_5m"] or 0),
                    "excluded_wash_buyers_5m": int(
                        launch_flow["excluded_wash_buyers_5m"] or 0),
                },
                "creator_sold_within_60s": True if launch_flow["creator_sold_60s"] is True else None,
                "checkpoint": _json_safe(dict(checkpoint)) if checkpoint else None,
            },
            "missing_reason": (
                "partial_checkpoint_is_not_complete_launch_behaviour"
                if launch is not None or checkpoint is not None
                else "launch_metadata_unavailable_feed_health_only"
            ),
        }
    else:
        components["launch_behaviour"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "launch_behaviour", "data": None,
            "missing_reason": "no_launch_or_checkpoint_or_feed_health",
        }

    # The Rust StrategyInput decoder accepts at most 300 contiguous one-minute candles.
    # Keep the newest bounded window; never let a long-lived token history invalidate
    # the entire evidence envelope merely because the collector retains more history.
    # Newest contiguous mono-provider suffix (batch 20): mixed
    # provenance from an older provider prefix invalidated 238/314
    # hot OHLCV components in production while a complete recent
    # single-provider window sat behind it.
    ordered_candles = _mono_provider_candle_suffix(
        list(reversed(candles))[-300:])
    # Trim a stale-fetched prefix: one old fetch must not poison an
    # otherwise fresh >=35 window (Rust rejects per-row fetch >900 s).
    while len(ordered_candles) > 35 and (now - ordered_candles[0]["fetched_at"]).total_seconds() > 900:
        ordered_candles = ordered_candles[1:]
    # Component provenance must describe when the source data was observed,
    # not when the newest candle interval opened: the newest fetch in the
    # window is when this candle set was last observed. Using the oldest
    # fetch aged the component out whenever any closed (immutable) candle
    # had been fetched earlier, even with a fresh poll. This does not mask
    # stale rows: candle_fetches_fresh below still requires every fetch
    # <=900 s and the newest opened_at <=240 s for status=available, and
    # the Rust decoder independently rejects any per-row fetch >900 s.
    candle_observed_ms = (
        max(int(row["fetched_at"].timestamp() * 1000) for row in ordered_candles)
        if ordered_candles else None
    )
    candle_gaps = [
        int((b["candle_opened_at"] - a["candle_opened_at"]).total_seconds())
        for a, b in zip(ordered_candles, ordered_candles[1:])
    ]
    candle_providers = sorted({
        row["provider"] for row in ordered_candles
        if isinstance(row["provider"], str) and row["provider"].strip()
    })
    candle_provider_consistent = (
        len(candle_providers) == 1
        and all(row["provider"] == candle_providers[0] for row in ordered_candles)
    )
    # A recently fetched database row is not enough: every candle used by the
    # indicator window must itself have fresh provider provenance. Otherwise the
    # Rust decoder would reject the entire envelope instead of treating OHLCV as
    # an explicitly partial component.
    # Closed candles are immutable; per-row fetch age <=120 s was
    # provenance excess no free-tier cadence can sustain for 20 mints.
    # Recency is proven by the newest candle's opened_at; fetch age is
    # bounded at 900 s so a dead poller still fails closed.
    candle_fetches_fresh = bool(ordered_candles) and all(
        0 <= (now - row["fetched_at"]).total_seconds() <= 900
        for row in ordered_candles
    ) and 0 <= (now - ordered_candles[-1]["candle_opened_at"]).total_seconds() <= 240
    candle_history_complete = (
        len(ordered_candles) >= 35 and all(gap == 60 for gap in candle_gaps)
        and candle_provider_consistent and candle_fetches_fresh
    )
    components["ohlcv_history"] = {
        "status": "available" if candle_history_complete else "partial",
        "source": "collector_ohlcv_candles",
        "observed_at_ms": candle_observed_ms,
        "field_path": "ohlcv_history",
        "data": {
            "timeframe_seconds": 60,
            "provider_ids": candle_providers,
            "provider_consistent": candle_provider_consistent,
            "pair_address": ordered_candles[-1]["pair_address"] if ordered_candles else None,
            "count": len(ordered_candles),
            "max_gap_seconds": max(candle_gaps, default=0),
            "candles": [{
                "opened_at_ms": int(row["candle_opened_at"].timestamp() * 1000),
                "open": row["open_usd"], "high": row["high_usd"],
                "low": row["low_usd"], "close": row["close_usd"],
                "volume": row["volume_usd"], "provider": row["provider"],
                "fetched_at_ms": int(row["fetched_at"].timestamp() * 1000),
            } for row in ordered_candles],
        },
        "missing_reason": (
            "mixed_or_missing_candle_provider_provenance"
            if not candle_provider_consistent else
            "stale_candle_provider_provenance"
            if not candle_fetches_fresh else
            "insufficient_or_gapped_closed_candles"
            if not candle_history_complete else None
        ),
    }

    if authority_data is not None:
        authority_observed_ms = int(min(row["observed_at"] for row in authority_rows).timestamp() * 1000)
        components["token_control_and_ownership_risk"] = {
            "status": "partial",
            "source": "collector_mint_authority_observations",
            "observed_at_ms": authority_observed_ms,
            "field_path": "token_control_and_ownership_risk",
            "data": authority_data,
            "missing_reason": "complete_holder_census_beneficial_owner_clusters_and_full_rug_snapshot_unavailable",
        }
    else:
        components["token_control_and_ownership_risk"] = {
            "status": "missing", "source": None, "observed_at_ms": None,
            "field_path": "token_control_and_ownership_risk", "data": None,
            "missing_reason": "two_provider_fresh_mint_authority_quorum_unavailable",
        }

    # Execution venue semantics (collector/execution_venue.py): a fresh
    # Jupiter route quote proves executability for graduated/PumpSwap
    # mints; a pre-graduation bonding-curve mint is proven by the
    # dual-RPC curve net quote instead, because Jupiter does not route
    # it (jupiter_no_route_or_quote_error, hot blockers 2026-12-17).
    # Same thresholds either way; neither producer builds or simulates
    # a transaction, so the component stays partial, execution_ready
    # false. No fresh quote from either venue = missing, fail-closed.
    # Tuple admissibility (2026-12-22): a fresh Jupiter quote whose
    # measured cost is uncomputable/>0.20 or whose impacts exceed
    # the entry bars must not mask a complete curve/PumpSwap tuple
    # already fetched in parallel. Depth is ladder-derived later
    # and cannot be judged here. Same definition as the prewarm
    # intention above (_jupiter_quote_admissible).
    quote_is_fresh, quote_age_ms = _jupiter_quote_admissible(route_quote, now)
    graph_coverage_pct = (
        float(graph["provider_agreement_coverage_pct"])
        if graph is not None and int(graph["evidence_count"] or 0) > 0
        else None
    )
    execution_data = None
    curve_quote = dict(curve_quote_rows[0]) if curve_quote_rows else None
    pumpswap_quote = (
        dict(pumpswap_quote_rows[0]) if pumpswap_quote_rows else None)
    execution_venue = None
    execution_observed_at = None
    # Batch 21 complete-tuple venue choice: judge curve/PumpSwap
    # tuples (with deterministic reserve depth) even when Jupiter
    # is admissible. Jupiter admissible but with no cached ladder
    # depth used to mask a complete local tuple, leaving
    # sell_depth None for the whole envelope. Jupiter still wins
    # when its ladder depth is already cached (no extra turns) or
    # when no local tuple is complete.
    _quorum = execution_quorum_and_costs(
        feed_rows=feed_rows, provider_ids=provider_ids,
        authority_rows=authority_rows,
        graph_coverage_pct=graph_coverage_pct,
        route_quote=None, quote_fresh=False, now=now)
    curve_quote, curve_data = select_valid_curve_quote(
        [dict(row) for row in (curve_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    pumpswap_quote, pumpswap_data = select_valid_pumpswap_quote(
        [dict(row) for row in (pumpswap_quote_rows or [])],
        now=now, quorum_fields=_quorum)
    local_venue = local_data = local_quote = None
    if curve_data is not None and position_lamports is not None \
            and curve_sell_depth_ratio(
                dict(curve_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMP_BONDING_CURVE, curve_data, curve_quote)
    elif pumpswap_data is not None and position_lamports is not None \
            and pumpswap_sell_depth_ratio(
                dict(pumpswap_quote), position_lamports) is not None:
        local_venue, local_data, local_quote = (
            VENUE_PUMPSWAP, pumpswap_data, pumpswap_quote)
    jupiter_depth_cached = (
        position_lamports is not None
        and cached_sell_depth_ratio(mint, position_lamports, now_ms)
        is not None)
    if quote_is_fresh and (local_data is None or jupiter_depth_cached):
        # Provider quorum and measured all-in round-trip cost (Fix #1):
        # without these the Rust decoder applies fail-closed fallbacks and
        # every candidate fails the execution gates. Gross edge stays None by
        # design (uncalibrated, no closed cohort); see execution_quorum_and_costs.
        # Graph coverage is passed only when graph evidence exists: the
        # aggregate graph row is always present, so a 0.0 there would be a guess.
        execution_data = {
            **execution_quorum_and_costs(
                feed_rows=feed_rows,
                provider_ids=provider_ids,
                authority_rows=authority_rows,
                graph_coverage_pct=graph_coverage_pct,
                route_quote=route_quote,
                quote_fresh=True,
                now=now,
            ),
            "venue": VENUE_JUPITER,
            "quote_provider": route_quote["quote_provider"],
            "quote_age_ms": quote_age_ms,
            "quote_size_sol": str(Decimal(route_quote["quote_size_lamports"]) / Decimal(1_000_000_000)),
            "buy_out_amount_raw": route_quote["buy_out_amount_raw"],
            "buy_router": route_quote["buy_router"],
            "buy_route_labels": _json_value(route_quote["buy_route_labels"]),
            "buy_price_impact_pct": route_quote["buy_price_impact_pct"],
            "buy_fee_bps": route_quote["buy_fee_bps"],
            "buy_fee_mint": route_quote["buy_fee_mint"],
            "sell_out_amount_lamports": route_quote["sell_out_amount_raw"],
            "sell_router": route_quote["sell_router"],
            "sell_route_labels": _json_value(route_quote["sell_route_labels"]),
            "sell_price_impact_pct": route_quote["sell_price_impact_pct"],
            "sell_fee_bps": route_quote["sell_fee_bps"],
            "sell_fee_mint": route_quote["sell_fee_mint"],
            "round_trip_route_return_pct": route_quote["round_trip_route_return_pct"],
            "quote_only": bool(route_quote["quote_only"]),
            "transaction_built": bool(route_quote["transaction_built"]),
            "simulated": bool(route_quote["simulated"]),
            "signature_fee_lamports": route_quote["signature_fee_lamports"],
            "priority_fee_estimate_lamports": route_quote["priority_fee_estimate_lamports"],
            "rent_and_ata_cost_lamports": route_quote["rent_and_ata_cost_lamports"],
            "network_fee_total_lamports": route_quote["network_fee_total_lamports"],
            "network_fees_complete": bool(route_quote["network_fees_complete"]),
            "buy_network_fees": _json_value(route_quote["buy_network_fees"]),
            "sell_network_fees": _json_value(route_quote["sell_network_fees"]),
            "transfer_fee_complete": bool(route_quote["transfer_fee_complete"]),
            "execution_ready": bool(route_quote["execution_ready"]),
            "missing": _json_value(route_quote["missing"]),
            "scope": "jupiter_route_quote_not_simulated_or_fill_guarantee",
        }
        execution_venue = VENUE_JUPITER
        execution_observed_at = route_quote["observed_at"]
    elif curve_data is not None:
        execution_data = curve_data
        execution_venue = VENUE_PUMP_BONDING_CURVE
        execution_observed_at = curve_quote["observed_at"]
    elif pumpswap_data is not None:
        # Graduated (boost) mints: Jupiter cannot route them and
        # the curve is complete, so the dual-RPC PumpSwap producer
        # is the execution venue (2026-12-18). Same thresholds;
        # component stays partial, execution_ready false.
        execution_data = pumpswap_data
        execution_venue = VENUE_PUMPSWAP
        execution_observed_at = pumpswap_quote["observed_at"]
    components["execution_readiness"] = {
        "status": "partial" if execution_data is not None else "missing",
        "source": (
            "jupiter_swap_v2_order" if execution_venue == VENUE_JUPITER
            else CURVE_QUOTE_SOURCE if execution_venue == VENUE_PUMP_BONDING_CURVE
            else PUMPSWAP_QUOTE_SOURCE if execution_venue == VENUE_PUMPSWAP
            else None
        ),
        "observed_at_ms": (
            int(execution_observed_at.timestamp() * 1000)
            if execution_data is not None else None
        ),
        "field_path": "execution_readiness",
        "data": execution_data,
        "missing_reason": (
            "curve_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMP_BONDING_CURVE
            else "pumpswap_quote_simulation_and_landing_incomplete"
            if execution_venue == VENUE_PUMPSWAP
            else "transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None and execution_data["network_fees_complete"]
            else "network_fee_transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None
            else "no_fresh_size_specific_buy_sell_quote_any_venue"
        ),
    }
    account_risk_has_mark_to_market = bool(
        account_risk_data and account_risk_data.get("mark_to_market_available")
    )
    account_risk_has_open_positions = bool(
        account_risk_data and int(account_risk_data.get("open_position_count", 0)) > 0
    )
    account_risk_status = (
        "available" if account_risk_data is not None
        and (not account_risk_has_open_positions or account_risk_has_mark_to_market)
        else "partial" if account_risk_data is not None else "missing"
    )
    account_risk_reason = (
        "mark_to_market_required_for_open_exposure"
        if account_risk_status == "partial" else
        None if account_risk_data is not None else account_risk_missing_reason
    )
    components["account_risk_snapshot"] = {
        "status": account_risk_status,
        "source": "postgresql_reconciled_paper_fill_ledger" if account_risk_data is not None else None,
        "observed_at_ms": now_ms if account_risk_data is not None else None,
        "field_path": "account_risk_snapshot",
        "data": account_risk_data,
        "missing_reason": account_risk_reason,
    }
    sell_depth_quotes = None
    sell_depth_started = time.monotonic()
    # Sell-depth ladders only for the hot set: a ladder is 5 Jupiter
    # turns and the daemon evaluates 20 candidates/cycle, so laddering
    # everyone demanded ~100 turns/cycle from a ~28/min keyless
    # gateway and starved hot route quotes (2026-12-17). Non-hot
    # candidates cannot validate simultaneous freshness anyway; their
    # depth ratio stays None (fail-closed) until promoted.
    # is_hot_candidate and position_lamports were resolved in phase 1
    # for the ladder prewarm intention; this bounded-wait call joins
    # that same fetch/cache instead of starting a second ladder.
    # Bonding-curve depth is deterministic from the quorum reserves
    # (same multiples/impact cap as the ladder); spending 5 Jupiter
    # turns on a mint Jupiter cannot route only burns the keyless
    # gateway. The ladder remains the depth producer for Jupiter venue
    # (and for unknown venue, where a route may exist).
    curve_depth_ratio = None
    venue_depth_source = None
    if (execution_venue == VENUE_PUMP_BONDING_CURVE
            and position_lamports is not None and curve_quote is not None):
        curve_depth_ratio = curve_sell_depth_ratio(
            dict(curve_quote), position_lamports)
        venue_depth_source = (
            "pump_bonding_curve_quorum_reserves_at_1x_2x_3x_5x_position")
    elif (execution_venue == VENUE_PUMPSWAP
            and position_lamports is not None and pumpswap_quote is not None):
        # Same reserves as the quote, real-reserve payout check
        # included; no Jupiter ladder turns burned on an unroutable
        # boost pool.
        curve_depth_ratio = pumpswap_sell_depth_ratio(
            dict(pumpswap_quote), position_lamports)
        venue_depth_source = (
            "pumpswap_quorum_reserves_at_1x_2x_3x_5x_position")
    if (position_lamports is not None and is_hot_candidate
            and execution_venue not in (VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)):
        # Bounded wait: whatever of the envelope budget the database
        # sections left, capped short. Missing depth is fail-closed
        # (ratio None); queueing unbounded behind other mints' serialized
        # ladders degraded every candidate on the daemon's client
        # timeout, and waiting the full budget still cost ~65 s/cycle
        # (2026-12-17) because each batch waited for ladders that
        # keyless Jupiter completes at ~1 per 11 s. The fetch continues
        # in the background (FIFO interest = candidate score order) and
        # populates the cache for a later cycle; no cycle pays ladder
        # latency beyond the cap.
        wait_seconds = min(
            LADDER_WAIT_CAP_SECONDS,
            max(
                0.0,
                EVIDENCE_ENVELOPE_BUDGET_SECONDS
                - (sell_depth_started - evidence_started),
            ),
        )
        try:
            from .jupiter_gateway import JupiterGateway
            sell_depth_quotes = await quote_sell_depth_ladder(
                mint, position_lamports, now_ms, wait_seconds=wait_seconds,
                gateway=JupiterGateway(request.app[POOL_KEY]),
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            sell_depth_quotes = None
    timings["sell_depth"] = round((time.monotonic() - sell_depth_started) * 1000)
    # Final market re-read (batch 20): the snapshot was read in
    # phase 1, then phase 2 + ladder + assembly consumed the
    # strategy's 2 s source-lag window, so hot snapshots were born
    # stale although the DexScreener poller refreshes hot mints
    # every ~2 s (snapshot stale was the #1 funnel blocker,
    # 1065/2100). One bounded DB re-read at the end; a newer row
    # replaces the market-derived fields and feeds evidence
    # computation. A failed re-read keeps the phase-1 row:
    # fail-closed, never fresher than observed.
    try:
        market_final = await _evidence_section(
            pool, slots, timings, "market_final", _sec_market)
    except Exception:
        market_final = None
    if (market_final is not None and market_final["observed_at"] is not None
            and (market is None or market["observed_at"] is None
                 or market_final["observed_at"] > market["observed_at"])):
        market = market_final
        observed_ms = int(market["observed_at"].timestamp() * 1000)
        sol_metrics = _sol_market_metrics(dict(market), authority_data)
        buy_sell_ratio = None
        if market["sells_m5"] is not None and int(market["sells_m5"]) > 0:
            buy_sell_ratio = str(Decimal(int(market["buys_m5"] or 0))
                                 / Decimal(int(market["sells_m5"])))
        snapshot_component = components.get("token_snapshot") or {}
        snapshot_data = snapshot_component.get("data")
        if not isinstance(snapshot_data, dict):
            snapshot_data = {}
            snapshot_component["data"] = snapshot_data
            snapshot_component["field_path"] = "token_snapshot"
            components["token_snapshot"] = snapshot_component
        snapshot_component["status"] = "partial"
        snapshot_component["source"] = market["source"]
        snapshot_component["observed_at_ms"] = observed_ms
        snapshot_component.pop("missing_reason", None)
        snapshot_data.update({
            "price_usd": market["price_usd"],
            "liquidity_usd": market["liquidity_usd"],
            "volume_m5_usd": market["volume_m5_usd"],
            "volume_h1_usd": market["volume_h1_usd"],
            "price_sol": sol_metrics["price_sol"],
            "liquidity_sol": sol_metrics["liquidity_sol"],
            "market_cap_sol": sol_metrics["market_cap_sol"],
            "market_quote_mint": market["quote_token_address"],
            "buy_sell_ratio": buy_sell_ratio,
            "buys_m5": market["buys_m5"],
            "sells_m5": market["sells_m5"],
            "pair_address": market["pair_address"],
            "liquidity_semantics": (
                "wrapped_sol_quote_side_reserve_not_executable_depth"
                if sol_metrics["liquidity_sol"] is not None
                else "displayed_market_liquidity_not_executable_depth"),
        })
        # Batch 31: a snapshot rescued by this re-read (phase 1 had
        # no market row) was created with market fields only, so
        # authority/top10/holder fields stayed absent and the
        # builder blocked on complete_token_snapshot_controls_and_
        # market in exactly the cycle the re-read rescued. Fill
        # them from the same authority/holder evidence phase 1
        # uses; never overwrite a present value, never invent one.
        for _key, _value in (
            ("mint_authority_active",
             authority_data["mint_authority_active"] if authority_data else None),
            ("freeze_authority_active",
             authority_data["freeze_authority_active"] if authority_data else None),
            ("top10_holder_pct",
             float(holder_data["top10_account_balance_pct"])
             if holder_data and holder_data.get("top10_account_balance_pct") is not None
             else None),
            ("top10_account_balance_pct",
             authority_data["top10_account_balance_pct"] if authority_data else None),
            ("holder_sample_scope",
             authority_data["ownership_distribution_status"] if authority_data else "missing"),
            ("holder_gap_reason",
             authority_data.get("holder_gap_reason") if authority_data else holder_gap_reason),
            ("creator_rug_rate", None),
        ):
            if snapshot_data.get(_key) is None:
                snapshot_data[_key] = _value
    # Batch 21 single evidence clock: market_final is re-read
    # after `now` was fixed, so judging the newer snapshot
    # against the older clock made market_age negative and
    # nulled liquidity_quote/liquidity_60s_ago/drawdown in
    # exactly the hot envelopes batch 20 meant to rescue.
    evidence_now = datetime.now(timezone.utc)
    evidence_fields = compute_strategy_evidence(build_evidence_input(
        now=evidence_now, launch=launch, feed_healthy=feed_healthy, provider_ids=list(provider_ids),
        authority_rows=authority_rows, authority_quorum=authority_data is not None,
        holder_data=holder_data_raw, market=market, route_quote=route_quote,
        launch_flow=launch_flow, fetched=evidence_rows,
        sell_depth_quotes=sell_depth_quotes,
        curve_quote=dict(curve_quote) if curve_quote is not None else None,
        pumpswap_quote=(
            dict(pumpswap_quote) if pumpswap_quote is not None else None),
        sell_depth_ratio=curve_depth_ratio,
        sell_depth_source=venue_depth_source,
        mint=mint, vault_identity=vault_identity,
        # Batch 22: checkpoint sell-quote trio from the same venue
        # tuple as execution/depth, never a fresher-looking other
        # venue with a staler quote.
        preferred_venue=execution_venue,
    ))
    apply_strategy_evidence(components, evidence_fields)
    # Unified execution assessment (layer 5): per-component origin so
    # policy-zero (Jito not routed in PAPER) is distinct from unknown.
    # Batch 27: fee/rent/depth values come from an unsimulated quote
    # payload (priority fee is an estimate, rent is a reserve/deposit
    # figure, depth is ladder/reserve math), so they are estimated,
    # never observed; a complete set is partially_verified, not
    # executable, while simulated=False. Rust recomputes the state
    # from origins and blocks on InsufficientEvidence; entry_allowed
    # here is advisory only. Numbers and gates unchanged.
    _exec = components.get("execution_readiness", {}).get("data")
    if isinstance(_exec, dict):
        from .execution_assessment import assess_execution as _assess
        def _jito_policy(fees):
            return fees.get("jito_policy") if isinstance(fees, dict) else None
        _jito_ok = (_jito_policy(_exec.get("buy_network_fees")) == "not_routed_in_paper"
                    and _jito_policy(_exec.get("sell_network_fees")) == "not_routed_in_paper")
        _quorum_ok = (
            (_exec.get("provider_count") or 0) >= 2
            and (_exec.get("matching_provider_count") or 0) >= 2
            and (_exec.get("mismatched_provider_count") or 0) == 0
            and _exec.get("provider_agreement_coverage_pct") == 100.0)
        from .all_in_cost_model import DECLARED_FAILURE_PRIOR as _prior
        _exec["failure_cost_prior"] = dict(_prior)
        _exec["assessment"] = _assess({
            "route_quote": "observed",
            "network_fees": "estimated" if _exec.get("network_fees_complete") else "unknown",
            "transfer_fee": "observed" if _exec.get("transfer_fee_complete") else "unknown",
            "sell_depth": "estimated" if _exec.get("sell_depth_to_position_ratio") is not None else "unknown",
            "provider_quorum": "observed" if _quorum_ok else "unknown",
            "slot_continuity": "observed" if (_quorum_ok and _exec.get("slot_gap_detected") is False) else "unknown",
            "jito_tip": ({"origin": "policy_zero", "policy_id": "not_routed_in_paper"}
                         if _jito_ok else "unknown"),
            "rent": "estimated" if _exec.get("rent_and_ata_cost_lamports") is not None else "unknown",
        })
        # Batch 27: label the venue rent divergence instead of
        # unifying it (unifying would move costs): Jupiter folds
        # rent into the round-trip cost with no recoverable credit,
        # curve/PumpSwap exclude it as recoverable cash deposit.
        _exec["rent_treatment"] = (
            "included_in_round_trip_cost_not_credited_recoverable"
            if _exec.get("venue") == VENUE_JUPITER
            else "recoverable_cash_deposit_excluded_from_cost"
            if _exec.get("venue") in (
                VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP)
            else "unknown_venue_rent_treatment")
    cohort_rows, cohort_excluded_unverified = cohort_result
    cohort_data = _derive_paper_strategy_cohort(
        [dict(row) for row in cohort_rows],
        excluded_unverified=cohort_excluded_unverified)
    components["strategy_cohort"] = {
        "status": "available",
        "source": "postgresql_reconciled_paper_edge_outcomes",
        "observed_at_ms": now_ms,
        "field_path": "strategy_cohort",
        "data": cohort_data,
    }

    # The envelope timestamp is taken here, after the sell-depth ladder and
    # evidence assembly, not at the start of the handler. The ladder alone
    # takes ~8-11 s of paced Jupiter quotes, so a timestamp taken up front
    # arrives stale against the Rust decoder's 10 s envelope window. The
    # component observed_at_ms values keep the earlier evidence-collection
    # time; they are honestly older and are allowed 120 s.
    generated_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    # source_lag_ms recalculated at generation (2026-12-22 batch 2):
    # it was computed when the token_snapshot component was built,
    # before phase-2 reads, the ladder wait and evidence assembly,
    # so the strategy's 2 s lag gate judged a younger snapshot than
    # the one actually delivered. Recompute from the component's
    # observed_at_ms against generated_at_ms, before canonicalising
    # so the digest binds the delivered value. Threshold unchanged.
    _snapshot_component = components.get("token_snapshot") or {}
    _snapshot_data = _snapshot_component.get("data")
    _snapshot_observed_ms = _snapshot_component.get("observed_at_ms")
    if isinstance(_snapshot_data, dict) and isinstance(_snapshot_observed_ms, int):
        _source_lag_ms = max(0, generated_at_ms - _snapshot_observed_ms)
        _snapshot_data["source_lag_ms"] = _source_lag_ms
        _snapshot_data["age_seconds"] = _source_lag_ms // 1000

    # Content-address every component and its provenance. Downstream Rust
    # decisions can persist this digest to bind outcomes to the exact evidence set.
    canonical_components = _json_value(components)
    canonical_bytes = json.dumps(
        canonical_components, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    evidence_digest = hashlib.sha256(canonical_bytes).hexdigest()
    component_statuses = {
        name: value.get("status", "missing")
        for name, value in canonical_components.items()
        if isinstance(value, dict)
    }
    missing_components = sorted(
        name for name, status in component_statuses.items() if status != "available"
    )
    # Field-level diagnostic for the Rust decoder: which typed fields would
    # still fail its is_some()/type checks for this mint. Diagnostic only; it
    # never changes the envelope, the digest, or any gate.
    rust_completeness_gaps = missing_rust_completeness_fields(canonical_components)

    # Slow-envelope attribution at the end of the handler, after the
    # sell-depth ladder: the previous log sat before the ladder, so the
    # section that actually hung envelopes never appeared in it.
    evidence_total_ms = round((time.monotonic() - evidence_started) * 1000)
    launch_slot_coverage = build_launch_slot_coverage(
        int(launch["created_slot"])
        if launch and launch["created_slot"] is not None else None,
        evidence_rows.get("slot_rows") or [],
    )
    event_trace = [{
        "signature": row["signature"],
        "slot": int(row["slot"]),
        "event_indices": _json_value(row["event_indices"]),
        "program_ids": _json_value(row["program_ids"]),
        "relations": _json_value(row["relations"]),
        "event_observed_at_ms": (
            int(row["event_observed_at_ms"])
            if row["event_observed_at_ms"] is not None else None),
        "canonical_received_at_ms": (
            int(row["canonical_received_at_ms"])
            if row["canonical_received_at_ms"] is not None else None),
        "provider_observations": (
            _json_value(row["provider_observations"])
            if row["provider_observations"] is not None else []),
    } for row in event_trace_rows]
    LOG.debug(
        "strategy_input_trace trace_id=%s mint=%s total_ms=%s event_trace_count=%s",
        trace_id, mint[:8], evidence_total_ms, len(event_trace),
    )
    event_trace_digest = hashlib.sha256(json.dumps(
        event_trace, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")).hexdigest()
    if evidence_total_ms > EVIDENCE_SLOW_LOG_MS:
        LOG.warning(
            "strategy_input_evidence_slow mint=%s total_ms=%s sections=%s pending=%s",
            mint[:8], evidence_total_ms,
            " ".join(f"{k}={v}" for k, v in sorted(timings.items(), key=lambda kv: -kv[1])),
            ",".join(name for name in EVIDENCE_SECTIONS if name not in timings) or "-",
        )

    # Hot coincidence ledger (batch 6, observability only): per
    # decision cycle, which component is stale/missing for this hot
    # mint, which producer owns it, and the due->fresh latency when
    # it recovers, reusing the funnel blockers below. Logged for
    # every hot envelope, including a fully fresh one (recovery
    # samples only exist if the fresh cycle is observed).
    if is_hot_candidate:
        _typed_complete = typed_complete_components(
            canonical_components, generated_at_ms=generated_at_ms,
            typed_gaps=rust_completeness_gaps)
        _ledger = component_ledger(
            canonical_components, generated_at_ms=generated_at_ms)
        _recoveries = _HOT_COINCIDENCE_TRACKER.observe(
            mint, _ledger, generated_at_ms=generated_at_ms)
        # Batch 22: api logs at WARNING, so the INFO line never
        # appeared in production. WARNING only count>=5, gated
        # against per-cycle spam, with the missing component,
        # demand and recoveries folded in.
        _emit, _suppressed = _TYPED_COMPLETE_LOG_GATE.observe(
            mint, _typed_complete, generated_at_ms=generated_at_ms)
        if _emit:
            LOG.warning(
                "hot_typed_complete mint=%s count=%d/6 components=%s "
                "missing=%s organic=%s unique=%s gaps=%d "
                "suppressed=%d recovered=%s",
                mint[:8], len(_typed_complete),
                ",".join(_typed_complete) or "-",
                ",".join(name for name in TYPED_COMPONENTS
                         if name not in _typed_complete) or "-",
                evidence_fields.get("organic_buyers_30s"),
                evidence_fields.get("unique_buyers_5m"),
                len(rust_completeness_gaps), _suppressed,
                ",".join(
                    f"{r['component']}:due_to_fresh_ms="
                    f"{r['due_to_fresh_ms']}"
                    for r in _recoveries) or "-")

    # Hot-set field-level attribution: the daemon funnel only counts
    # component blockers, so production could not name which typed
    # field or component age kept a hot mint from validating
    # (2026-12-17: hot=2, evidence_validated=0, no field named).
    # One line per hot envelope with gaps; ages are honest component
    # observed_at ages at envelope generation.
    if is_hot_candidate and (rust_completeness_gaps or missing_components):
        ages = {}
        reasons = {}
        for name, value in canonical_components.items():
            if not isinstance(value, dict):
                continue
            observed = value.get("observed_at_ms")
            if isinstance(observed, int) and observed > 0:
                ages[name] = max(0, generated_at_ms - observed)
            if value.get("missing_reason"):
                reasons[name] = value["missing_reason"]
        holder_age_ms = (
            max(0, int((now - min(
                row["observed_at"] for row in holder_rows
            )).total_seconds() * 1000))
            if holder_rows and all(
                row["observed_at"] is not None for row in holder_rows)
            else None
        )
        coverage_gap_reason = "-"
        created_slot = launch["created_slot"] if launch else None
        if created_slot is not None:
            by_slot = {}
            for row in (evidence_rows.get("slot_rows") or []):
                slot = int(row["slot"])
                # Mint-scoped row wins over the global row for the
                # same slot when it is complete or names a reason.
                if slot not in by_slot or row.get("complete") or row.get("gap_reason"):
                    by_slot[slot] = row
            parts = []
            for offset in (0, 1, 2):
                slot = int(created_slot) + offset
                row = by_slot.get(slot)
                if row is None:
                    parts.append(f"+{offset}:no_coverage_row")
                elif not row.get("complete"):
                    parts.append(f"+{offset}:{row.get('gap_reason') or 'incomplete'}")
            coverage_gap_reason = ",".join(parts) or "complete"
        mint_age_ms = (
            max(0, int((now - launch["created_at"]).total_seconds() * 1000))
            if launch and launch["created_at"] is not None else None
        )
        age_gated = age_gated_missing_fields(
            rust_completeness_gaps, mint_age_ms)
        LOG.warning(
            "hot_evidence_gaps mint=%s missing_components=%s "
            "component_statuses=%s "
            "missing_fields=%s component_age_ms=%s missing_reasons=%s "
            "holder_gap_reason=%s holder_age_ms=%s "
            "holder_top20_accounted_pct=%s "
            "related_observed_pct=%s related_bound_pct=%s "
            "top1_pct=%s top5_pct=%s top10_pct=%s "
            "vault_exclusion=%s coverage_gap_reason=%s "
            "creator_rug_rate=%s creator_prior_count=%s "
            "creator_prior_detail_examined=%s permanent_delegate=%s "
            "unique_buyers_5m=%s organic_buyers_30s=%s "
            "dual_flow_events_5m=%s execution_venue=%s "
            "execution_quote_age_ms=%s mint_age_ms=%s "
            "age_gated_missing_fields=%s",
            mint[:8],
            ",".join(missing_components) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(component_statuses.items())) or "-",
            ",".join(rust_completeness_gaps) or "-",
            ",".join(f"{k}={v}" for k, v in sorted(ages.items())) or "-",
            ",".join(f"{k}:{v}" for k, v in sorted(reasons.items())) or "-",
            holder_gap_reason or "-",
            holder_age_ms if holder_age_ms is not None else "-",
            evidence_fields.get("holder_top20_accounted_pct"),
            evidence_fields.get("related_wallet_observed_supply_pct"),
            evidence_fields.get("related_wallet_residual_bound_pct"),
            evidence_fields.get("top1_holder_pct"),
            evidence_fields.get("top5_holder_pct"),
            evidence_fields.get("top10_holder_pct"),
            (
                lambda v: (
                    f"{v.get('venue')}:vault_pct={v.get('vault_supply_pct')}"
                    f":top10_incl={v.get('top10_incl_vault_pct')}"
                    if v.get("status") == "excluded_proven_dual_rpc"
                    else f"not_proven:{v.get('reason')}"
                )
            )(evidence_fields.get("holder_vault_exclusion") or {}),
            coverage_gap_reason,
            evidence_fields.get("creator_rug_rate"),
            evidence_fields.get("creator_prior_count"),
            evidence_fields.get("creator_prior_detail_examined"),
            evidence_fields.get("permanent_delegate"),
            evidence_fields.get("unique_buyers"),
            evidence_fields.get("organic_buyers_30s"),
            (int(launch_flow["reconciled_events_5m"] or 0)
             if launch_flow else None),
            execution_venue,
            (max(0, int((now - execution_observed_at).total_seconds() * 1000))
             if execution_observed_at is not None else None),
            mint_age_ms if mint_age_ms is not None else "-",
            ",".join(age_gated) or "-",
        )

    return web.json_response({
        "schema_version": 1,
        "contract_id": "pumppilot.strategy-input.v1",
        "mint": mint,
        "trace_id": trace_id,
        "trace_clock_domain": "collector_process_monotonic_for_durations_utc_wall_for_timestamps",
        "monotonic_clock_host_boot_id": API_HOST_BOOT_ID,
        "monotonic_clock_time_namespace_id": API_TIME_NAMESPACE_ID,
        "request_received_monotonic_ns": request_received_monotonic_ns,
        "trace_timestamp_clock_domains": {
            "request_received_at_ms": "collector_host_utc_wall",
            "request_received_monotonic_ns": "collector_linux_clock_monotonic",
            "monotonic_clock_host_boot_id": "linux_boot_id",
            "monotonic_clock_time_namespace_id": "linux_time_namespace_id",
            "generated_at_ms": "collector_host_utc_wall",
            "event_observed_at_ms": "chain_observed_utc",
            "canonical_received_at_ms": "collector_host_utc_wall",
            "source_observed_at_ms": "chain_observed_utc",
            "collector_received_at_ms": "collector_host_utc_wall",
            "raw_notification_received_at_ms": "collector_host_utc_wall",
            "stream_received_monotonic_ns": "collector_linux_clock_monotonic",
            "host_boot_id": "linux_boot_id",
            "time_namespace_id": "linux_time_namespace_id",
            "transaction_fetched_at_ms": "postgres_utc_wall",
            "decode_started_at_ms": "postgres_utc_wall",
            "decode_completed_at_ms": "postgres_utc_wall",
        },
        "request_received_at_ms": request_received_at_ms,
        "server_duration_ms": evidence_total_ms,
        "server_timings_ms": timings,
        "event_trace_status": "available" if event_trace else "unknown",
        "event_trace_window_seconds": 300,
        "event_trace_limit": 12,
        "event_trace_digest": event_trace_digest,
        "event_trace": event_trace,
        "launch_slot_coverage": launch_slot_coverage,
        "generated_at_ms": generated_at_ms,
        "evidence_digest": evidence_digest,
        "component_statuses": component_statuses,
        "missing_components": missing_components,
        "missing_rust_completeness_fields": rust_completeness_gaps,
        "components": canonical_components,
        "entry_authorization_supported": False,
        "decision": "WATCH_ONLY_UNTIL_ALL_TYPED_COMPONENTS_AND_PROVENANCE_VALIDATE",
        "limitations": {
            "displayed_liquidity_is_not_executable_depth": True,
            # Venue semantics: the bonding-curve net quote IS a
            # size-specific sell quote (dual-RPC quorum reserves + fee
            # schedule); it is still not a simulated/fill-guaranteed
            # execution, and neither is the Jupiter route quote.
            "bonding_curve_quote_is_not_a_size_specific_sell_quote": False,
            "execution_quote_is_not_simulated_or_fill_guarantee": True,
            "partial_launch_checkpoint_is_not_complete_behaviour": True,
            "absent_values_are_null_not_defaults": True,
            "sell_depth_to_position_ratio_from_quoted_multiples": True,
        },
    })


async def internal_confirmed_trade_events(request: web.Request) -> web.Response:
    """Read-only, keyset-paginated Pump TradeEvents corroborated by both active RPC providers.

    This endpoint is an observation feed only. It never authorizes StrategyInput,
    PAPER fills, quotes, or execution. Events without a deterministic transaction
    index or exact cross-provider field agreement are deliberately withheld.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = int(request.query.get("limit", "100"))
        if not 1 <= limit <= 500:
            raise ValueError
        cursor_values = [
            request.query.get("after_slot"),
            request.query.get("after_transaction_index"),
            request.query.get("after_event_index"),
        ]
        if any(value is not None for value in cursor_values):
            if any(value is None for value in cursor_values):
                raise ValueError
            after_slot, after_tx, after_event = (
                int(cursor_values[0]), int(cursor_values[1]), int(cursor_values[2])
            )
            if min(after_slot, after_tx, after_event) < 0:
                raise ValueError
        else:
            after_slot = after_tx = after_event = 0
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_cursor_or_limit")

    provider_ids = list(configured_provider_ids())
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": "two_configured_independent_providers_required",
            "provider_ids": [], "events": [], "next_cursor": None,
        })
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        providers = await conn.fetch(
            """SELECT provider_id, last_heartbeat_at
               FROM collector_feeds
               WHERE provider_id=ANY($1::text[]) AND enabled=TRUE
                 AND connected=TRUE AND integrity_blocked=FALSE
                 AND last_heartbeat_at >= now()-interval '30 seconds'
               ORDER BY provider_id""",
            provider_ids,
        )
        if len(providers) != 2:
            return web.json_response({
                "schema_version": 1, "status": "degraded",
                "reason": "two_fresh_independent_providers_required",
                "provider_ids": provider_ids, "events": [], "next_cursor": None,
            })
        # The block transaction index is ordering metadata observed by the
        # Yellowstone transport for provider A; provider B's HTTP view does
        # not carry it. Require exact dual-provider payload agreement plus at
        # least one index, and reject conflicting non-null indexes. Copying
        # A's index onto B's row would falsify provenance, while requiring it
        # on both rows makes the real worker output permanently unusable.
        gap = await conn.fetchrow(
            """WITH grouped AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        COUNT(DISTINCT slot) AS slot_variants,
                        MIN(transaction_index) AS transaction_index,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
               ), provider_gaps AS (
                 SELECT slot,transaction_index,event_index,
                        CASE
                          WHEN index_variants = 0
                            THEN 'recent_trade_event_missing_transaction_index'
                          WHEN index_variants <> 1
                            THEN 'provider_transaction_index_mismatch'
                          WHEN slot_variants <> 1 THEN 'provider_slot_mismatch'
                          WHEN provider_count <> 2
                            THEN 'provider_observation_missing'
                          ELSE 'provider_payload_mismatch' END AS reason
                 FROM grouped
                 WHERE (slot > $2 OR transaction_index IS NULL
                        OR (transaction_index,event_index) > ($3::bigint,$4::integer))
                   AND (provider_count <> 2 OR payload_variants <> 1
                        OR slot_variants <> 1 OR index_variants <> 1)
               ), coverage_gaps AS (
                 SELECT g.slot,g.transaction_index,g.event_index,
                        'slot_coverage_incomplete'::text AS reason
                 FROM grouped g
                 JOIN collector_slot_coverage sc ON sc.slot=g.slot
                 WHERE g.transaction_index IS NOT NULL AND sc.complete IS FALSE
                   AND (g.slot,g.transaction_index,g.event_index)>
                       ($2::bigint,$3::bigint,$4::integer)
               )
               SELECT slot,transaction_index,event_index,reason
               FROM (
                 SELECT * FROM provider_gaps
                 UNION ALL
                 SELECT * FROM coverage_gaps
               ) unresolved
               ORDER BY slot,transaction_index NULLS FIRST,event_index
               LIMIT 1""",
            provider_ids, after_slot, after_tx, after_event,
        )
        rows = await conn.fetch(
            """WITH corroborated AS (
                 SELECT signature,event_index,MIN(slot) AS slot,
                        MIN(transaction_index) AS transaction_index,
                        MIN(mint) AS mint, MIN(user_wallet) AS user_wallet,
                        MIN(fee_recipient) AS fee_recipient,
                        BOOL_AND(is_buy) AS is_buy,
                        MIN(sol_amount)::text AS sol_amount,
                        MIN(token_amount)::text AS token_amount,
                        MIN(virtual_sol_reserves)::text AS virtual_sol_reserves,
                        MIN(virtual_token_reserves)::text AS virtual_token_reserves,
                        MIN(real_sol_reserves)::text AS real_sol_reserves,
                        MIN(real_token_reserves)::text AS real_token_reserves,
                        MIN(fee_basis_points) AS fee_basis_points,
                        MIN(fee)::text AS fee, MIN(creator) AS creator,
                        MIN(creator_fee_basis_points) AS creator_fee_basis_points,
                        MIN(creator_fee)::text AS creator_fee,
                        MIN(block0_fee)::text AS block0_fee,
                        MIN(quote_mint) AS quote_mint, MIN(ix_name) AS ix_name,
                        MIN(event_timestamp) AS event_timestamp,
                        COUNT(DISTINCT provider_id) AS provider_count,
                        COUNT(DISTINCT slot) AS slot_variants,
                        COUNT(DISTINCT transaction_index) AS index_variants,
                        COUNT(DISTINCT ROW(
                          mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                          virtual_sol_reserves,virtual_token_reserves,
                          real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                          creator,creator_fee_basis_points,creator_fee,block0_fee,
                          quote_mint,ix_name,event_timestamp
                        )) AS payload_variants
                 FROM collector_pump_trade_events
                 WHERE provider_id=ANY($1::text[]) AND fee_recipient IS NOT NULL
                   AND slot >= $2
                 GROUP BY signature,event_index
                 HAVING COUNT(DISTINCT provider_id)=2
                    AND COUNT(DISTINCT slot)=1
                    AND COUNT(DISTINCT transaction_index)=1
                    AND COUNT(DISTINCT ROW(
                      mint,user_wallet,fee_recipient,is_buy,sol_amount,token_amount,
                      virtual_sol_reserves,virtual_token_reserves,
                      real_sol_reserves,real_token_reserves,fee_basis_points,fee,
                      creator,creator_fee_basis_points,creator_fee,block0_fee,
                      quote_mint,ix_name,event_timestamp
                    ))=1
               )
               SELECT c.*, sc.complete AS slot_coverage_complete,
                      sc.gap_reason AS slot_coverage_gap_reason
               FROM corroborated c
               LEFT JOIN collector_slot_coverage sc ON sc.slot=c.slot
               WHERE (c.slot,c.transaction_index,c.event_index)>($2::bigint,$3::bigint,$4::integer)
                 AND ($6::bigint IS NULL OR c.slot < $6::bigint OR
                      ($7::bigint IS NOT NULL AND
                       (c.slot,c.transaction_index,c.event_index)<($6::bigint,$7::bigint,$8::integer)))
               ORDER BY c.slot,c.transaction_index,c.event_index
               LIMIT $5""",
            provider_ids, after_slot, after_tx, after_event, limit,
            gap["slot"] if gap else None, gap["transaction_index"] if gap else None,
            gap["event_index"] if gap else None,
        )
    events = [{
        "signature": row["signature"], "event_index": int(row["event_index"]),
        "slot": int(row["slot"]), "transaction_index": int(row["transaction_index"]),
        "mint": row["mint"], "user_wallet": row["user_wallet"],
        "fee_recipient": row["fee_recipient"], "is_buy": row["is_buy"],
        "sol_amount": row["sol_amount"], "token_amount": row["token_amount"],
        "virtual_sol_reserves": row["virtual_sol_reserves"],
        "virtual_token_reserves": row["virtual_token_reserves"],
        "real_sol_reserves": row["real_sol_reserves"],
        "real_token_reserves": row["real_token_reserves"],
        "fee_basis_points": int(row["fee_basis_points"]), "fee": row["fee"],
        "creator": row["creator"],
        "creator_fee_basis_points": int(row["creator_fee_basis_points"]),
        "creator_fee": row["creator_fee"], "block0_fee": row["block0_fee"],
        "quote_mint": row["quote_mint"], "ix_name": row["ix_name"],
        "event_timestamp": int(row["event_timestamp"]), "provider_count": 2,
        "slot_coverage_complete": row["slot_coverage_complete"],
        "slot_coverage_gap_reason": row["slot_coverage_gap_reason"],
    } for row in rows]
    next_cursor = None
    if len(events) == limit:
        last = events[-1]
        next_cursor = {
            "after_slot": last["slot"],
            "after_transaction_index": last["transaction_index"],
            "after_event_index": last["event_index"],
        }
    if gap is not None and not events:
        return web.json_response({
            "schema_version": 1, "status": "degraded",
            "reason": gap["reason"], "blocking_gap": {
                "slot": int(gap["slot"]),
                "transaction_index": (
                    int(gap["transaction_index"])
                    if gap["transaction_index"] is not None else None
                ),
                "event_index": int(gap["event_index"]),
                "reason": gap["reason"],
            },
            "provider_ids": provider_ids, "events": [], "next_cursor": None,
            "execution_authorized": False,
        })
    return web.json_response({
        "schema_version": 1, "status": "ok", "provider_ids": provider_ids,
        "ordering": ["slot", "transaction_index", "event_index"],
        "events": events, "next_cursor": next_cursor,
        "blocking_gap": None if gap is None else {
            "slot": int(gap["slot"]),
            "transaction_index": (
                int(gap["transaction_index"])
                if gap["transaction_index"] is not None else None
            ),
            "event_index": int(gap["event_index"]),
            "reason": gap["reason"],
        },
        "execution_authorized": False,
    })



async def internal_trade_event_journal_ingest(request: web.Request) -> web.Response:
    """Atomically persist a corroborated feed page and advance its durable cursor.

    The journal is the recovery source for CurveMirror: a daemon restart must
    replay this append-only journal before consuming beyond the cursor.
    """
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        events = payload.get("events")
        cursor = payload.get("cursor")
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(events, list) or not 1 <= len(events) <= 100
                or not isinstance(cursor, dict)):
            raise ValueError
        last = tuple(cursor.get(key) for key in
                     ("slot", "transaction_index", "event_index"))
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in last):
            raise ValueError
        previous = None
        for event in events:
            if not isinstance(event, dict):
                raise ValueError
            key = (event.get("slot"), event.get("transaction_index"), event.get("event_index"))
            if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in key):
                raise ValueError
            required_fields = (
                "mint", "user_wallet", "fee_recipient", "is_buy", "sol_amount",
                "token_amount", "virtual_sol_reserves", "virtual_token_reserves",
                "real_sol_reserves", "real_token_reserves", "fee_basis_points",
                "fee", "creator", "creator_fee_basis_points", "creator_fee",
                "block0_fee", "quote_mint", "ix_name", "event_timestamp",
            )
            if (event.get("provider_count") != 2
                    or not isinstance(event.get("signature"), str)
                    or not event["signature"]
                    or any(field not in event for field in required_fields)
                    or not isinstance(event.get("is_buy"), bool)
                    or any(not isinstance(event.get(field), str) or not event[field]
                           for field in ("mint", "user_wallet", "fee_recipient", "creator"))
                    or any(isinstance(event.get(field), bool) or not isinstance(event.get(field), int)
                           or event[field] < 0 for field in
                           ("fee_basis_points", "creator_fee_basis_points", "event_timestamp"))):
                raise ValueError
            if previous is not None and key <= previous:
                raise ValueError
            if key > last:
                raise ValueError
            previous = key
        if previous is None or previous != last:
            raise ValueError
        if len(raw) > 60 * 1024:
            raise ValueError
    except (ValueError, TypeError, json.JSONDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_batch")

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors
                   (runtime_id,last_slot,last_transaction_index,last_event_index)
                   VALUES($1,0,0,0) ON CONFLICT(runtime_id) DO NOTHING""",
                runtime_id,
            )
            current = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          epoch_anchor_slot,epoch_status,epoch_mint_scope_policy
                   FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if current["epoch_status"] == "active_research" and (
                current["epoch_mint_scope_policy"] != "post_anchor_verified_launches"
                or any(event["slot"] <= int(current["epoch_anchor_slot"]) for event in events)
            ):
                raise web.HTTPConflict(text="trade_event_outside_research_epoch_scope")
            current_key = (current["last_slot"], current["last_transaction_index"],
                           current["last_event_index"])
            if last <= current_key:
                # A retry behind or at the durable cursor is accepted only when
                # every row already exists byte-for-byte; never backfill history.
                for event in events:
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2
                             AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"],
                    )
                    if stored is None:
                        raise web.HTTPConflict(text="trade_event_stale_batch_contains_new_rows")
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
            else:
                first_key = (events[0]["slot"], events[0]["transaction_index"],
                             events[0]["event_index"])
                if first_key <= current_key:
                    raise web.HTTPConflict(text="trade_event_batch_overlaps_cursor")
                for event in events:
                    event_payload = json.dumps(event, separators=(",", ":"), sort_keys=True)
                    await conn.execute(
                        """INSERT INTO collector_runtime_trade_event_journal
                           (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                           VALUES($1,$2,$3,$4,$5,$6::jsonb)
                           ON CONFLICT(runtime_id,slot,transaction_index,event_index) DO NOTHING""",
                        runtime_id, event["slot"], event["transaction_index"],
                        event["event_index"], event["signature"], event_payload,
                    )
                    stored = await conn.fetchrow(
                        """SELECT signature,event_payload FROM collector_runtime_trade_event_journal
                           WHERE runtime_id=$1 AND slot=$2 AND transaction_index=$3 AND event_index=$4""",
                        runtime_id, event["slot"], event["transaction_index"], event["event_index"],
                    )
                    stored_payload = (json.loads(stored["event_payload"])
                                      if isinstance(stored["event_payload"], str)
                                      else stored["event_payload"])
                    if stored["signature"] != event["signature"] or stored_payload != event:
                        raise web.HTTPConflict(text="trade_event_journal_idempotency_conflict")
                    # Preserve legacy append behavior while its checkpoint remains
                    # consumer-unauthorized; invalidated epochs never mutate snapshots.
                    epoch_mint_eligible = current["epoch_status"] != "invalidated"
                    if current["epoch_status"] == "active_research":
                        # A research epoch must never fall back to legacy
                        # snapshot insertion when the provider quorum is absent.
                        epoch_mint_eligible = False
                        providers = configured_provider_ids()
                        if len(providers) == 2:
                            epoch_mint_eligible = bool(await conn.fetchval(
                                """SELECT EXISTS(
                                     SELECT 1
                                     FROM token_launches l
                                     JOIN collector_decoded_events d
                                       ON d.mint=l.mint AND d.slot=l.created_slot
                                      AND d.relation='created' AND d.program_id=$3
                                     JOIN collector_global_finalized_slot_evidence e
                                       ON e.slot=l.created_slot AND e.status='complete'
                                     WHERE l.mint=$1 AND l.created_slot>$2
                                       AND l.completeness='complete' AND l.program_id=$3
                                       AND EXISTS (
                                         SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                                         WHERE tx->>'signature'=d.signature
                                       )
                                       AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.block_provider_ids)=2
                                       AND cardinality(e.block_operator_ids)=2
                                       AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                                       AND cardinality(e.block_endpoint_hosts)=2
                                       AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                                       AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                                       AND cardinality(e.decode_provider_ids)=2
                                       AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                                       AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                                       AND e.terminal_outcomes->d.signature->>$4='decoded'
                                       AND e.terminal_outcomes->d.signature->>$5='decoded'
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                                       AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                                       AND $6::bigint>=l.created_slot
                                   )""",
                                event["mint"], int(current["epoch_anchor_slot"]),
                                PUMP_PROGRAM_ID, providers[0], providers[1], event["slot"],
                            ))
                    if epoch_mint_eligible:
                        inserted = await conn.fetchval(
                            """INSERT INTO collector_runtime_trade_event_mirror_state
                               (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                               VALUES($1,$2,$3,$4,$5,$6::jsonb)
                               ON CONFLICT(runtime_id,mint) DO NOTHING
                               RETURNING 1""",
                            runtime_id, event["mint"], event["slot"], event["transaction_index"],
                            event["event_index"], event_payload,
                        )
                        if inserted:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_cursors
                                   SET mirror_state_count=mirror_state_count+1
                                   WHERE runtime_id=$1""",
                                runtime_id,
                            )
                        else:
                            await conn.execute(
                                """UPDATE collector_runtime_trade_event_mirror_state
                                   SET slot=$3,transaction_index=$4,event_index=$5,
                                       event_payload=$6::jsonb,updated_at=now()
                                   WHERE runtime_id=$1 AND mint=$2
                                     AND (slot,transaction_index,event_index)<($3,$4,$5)""",
                                runtime_id, event["mint"], event["slot"], event["transaction_index"],
                                event["event_index"], event_payload,
                            )
                # Prune only when a newly-seen mint pushes the durable snapshot
                # beyond 50k. The eviction index supplies the oldest excess keys.
                state_count = await conn.fetchval(
                    """SELECT mirror_state_count FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                excess = max(0, int(state_count or 0) - 50_000)
                if excess:
                    oldest = await conn.fetch(
                        """SELECT mint FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1
                           ORDER BY slot ASC,transaction_index ASC,event_index ASC,mint ASC
                           LIMIT $2""",
                        runtime_id, excess,
                    )
                    mints_to_prune = [row["mint"] for row in oldest]
                    if len(mints_to_prune) != excess:
                        raise web.HTTPInternalServerError(text="trade_event_mirror_state_count_mismatch")
                    await conn.execute(
                        """DELETE FROM collector_runtime_trade_event_mirror_state
                           WHERE runtime_id=$1 AND mint=ANY($2::text[])""",
                        runtime_id, mints_to_prune,
                    )
                    await conn.execute(
                        """UPDATE collector_runtime_trade_event_cursors
                           SET mirror_state_count=mirror_state_count-$2
                           WHERE runtime_id=$1""",
                        runtime_id, excess,
                    )
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET last_slot=$2,last_transaction_index=$3,last_event_index=$4,
                           updated_at=now()
                       WHERE runtime_id=$1""",
                    runtime_id, *last,
                )
    return web.json_response({"status": "persisted", "runtime_id": runtime_id,
                              "cursor": {"slot": last[0], "transaction_index": last[1],
                                         "event_index": last[2]},
                              "event_count": len(events)})


async def internal_trade_event_journal_read(request: web.Request) -> web.Response:
    """Read the durable append-only journal in deterministic keyset order."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        runtime_id = request.query.get("runtime_id", "")
        limit = int(request.query.get("limit", "100"))
        after = tuple(int(request.query.get(key, "0")) for key in
                      ("after_slot", "after_transaction_index", "after_event_index"))
        if (not runtime_id or len(runtime_id) > 96 or not 1 <= limit <= 500
                or min(after) < 0):
            raise ValueError
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text="invalid_trade_event_journal_cursor")
    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            rows = await conn.fetch(
                """SELECT event_payload FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1 AND
                     (slot,transaction_index,event_index)>($2,$3,$4)
                   ORDER BY slot,transaction_index,event_index LIMIT $5""",
                runtime_id, *after, limit,
            )
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
    events = [json.loads(row["event_payload"]) if isinstance(row["event_payload"], str) else row["event_payload"] for row in rows]
    next_cursor = None
    if len(events) == limit:
        last_event = events[-1]
        next_cursor = {"after_slot": last_event["slot"],
                       "after_transaction_index": last_event["transaction_index"],
                       "after_event_index": last_event["event_index"]}
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor,
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
    })


async def internal_trade_event_mirror_state_read(request: web.Request) -> web.Response:
    """Read the bounded latest-per-mint snapshot using an authenticated body cursor."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id", "")
        after_mint = payload.get("after_mint", "")
        if after_mint is None:
            after_mint = ""
        limit = payload.get("limit", 500)
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or not isinstance(after_mint, str) or len(after_mint) > 44
                or (after_mint and (
                    not 32 <= len(after_mint) <= 44
                    or any(char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
                           for char in after_mint)
                ))
                or isinstance(limit, bool) or not isinstance(limit, int)
                or not 1 <= limit <= 500):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_state_cursor")
    pool = request.app[POOL_KEY]
    snapshot_generation = None
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read"):
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,mirror_state_count,
                          checkpoint_version,snapshot_generation,safe_prefix_slot,
                          safe_prefix_transaction_index,safe_prefix_event_index,
                          safe_prefix_valid,checkpoint_invalidated,invalidation_reason,
                          provider_quorum_state,slot_coverage_state,checkpoint_updated_at,
                          active_epoch_id,epoch_anchor_slot,epoch_anchor_blockhash,
                          epoch_mint_scope_policy,epoch_consumer_authorized,epoch_status
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            if cursor is not None and cursor["epoch_status"] == "active_research":
                providers = configured_provider_ids()
                if len(providers) != 2:
                    providers = ("", "")
                # The append-only journal is authoritative for recovery. A
                # trade can be journaled before its launch/decode evidence is
                # complete; when that evidence arrives later, derive the
                # latest-per-mint snapshot from the journal instead of silently
                # losing that earlier trade because no snapshot row existed.
                eligible_latest = """
                    WITH eligible_latest AS (
                        SELECT DISTINCT ON (j.event_payload->>'mint')
                               j.event_payload->>'mint' AS mint,
                               j.slot,j.transaction_index,j.event_index,
                               j.event_payload
                        FROM collector_runtime_trade_event_journal j
                        JOIN token_launches l
                          ON l.mint=j.event_payload->>'mint'
                        JOIN collector_decoded_events d
                          ON d.mint=l.mint AND d.slot=l.created_slot
                         AND d.relation='created' AND d.program_id=$2
                        JOIN collector_global_finalized_slot_evidence e
                          ON e.slot=l.created_slot AND e.status='complete'
                        WHERE j.runtime_id=$1
                          AND l.created_slot>$3
                          AND l.completeness='complete' AND l.program_id=$2
                          AND EXISTS (
                              SELECT 1 FROM jsonb_array_elements(e.pump_transactions) tx
                              WHERE tx->>'signature'=d.signature
                          )
                          AND e.block_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.block_provider_ids)=2
                          AND cardinality(e.block_operator_ids)=2
                          AND e.block_operator_ids[1]<>e.block_operator_ids[2]
                          AND cardinality(e.block_endpoint_hosts)=2
                          AND e.block_endpoint_hosts[1]<>e.block_endpoint_hosts[2]
                          AND e.decode_provider_ids @> ARRAY[$4::text,$5::text]
                          AND cardinality(e.decode_provider_ids)=2
                          AND (e.provider_finalized_slots->>$4)::bigint>=l.created_slot
                          AND (e.provider_finalized_slots->>$5)::bigint>=l.created_slot
                          AND e.terminal_outcomes->d.signature->>$4='decoded'
                          AND e.terminal_outcomes->d.signature->>$5='decoded'
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$4::text)='[]'::jsonb
                          AND jsonb_extract_path(e.provider_event_sets,d.signature,$5::text)='[]'::jsonb
                          AND j.slot>=l.created_slot
                        ORDER BY j.event_payload->>'mint',
                                 j.slot DESC,j.transaction_index DESC,j.event_index DESC
                    ),
                    eligible_bounded AS (
                        SELECT mint,slot,transaction_index,event_index,event_payload
                        FROM eligible_latest
                        ORDER BY slot DESC,transaction_index DESC,event_index DESC,mint DESC
                        LIMIT 50000
                    )
                """
                rows = await conn.fetch(
                    eligible_latest + """
                    SELECT mint,event_payload FROM eligible_bounded
                    WHERE mint>$6 ORDER BY mint LIMIT $7
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1], after_mint, limit,
                )
                snapshot_meta = await conn.fetchrow(
                    eligible_latest + """
                    SELECT COUNT(*) AS state_count,
                           ('x'||substr(md5(COALESCE(
                               string_agg(mint||':'||event_payload::text,E'\\n' ORDER BY mint), ''
                           )),1,15))::bit(60)::bigint AS snapshot_generation
                    FROM eligible_bounded
                    """,
                    runtime_id, PUMP_PROGRAM_ID, int(cursor["epoch_anchor_slot"]),
                    providers[0], providers[1],
                )
                state_count = int(snapshot_meta["state_count"] or 0)
                # Research snapshots are derived from journal + eligibility
                # evidence. A finalized block-evidence insert can make an old
                # journal row eligible without mutating launch/decode rows or
                # the legacy materialized table, so fence page reads with a
                # deterministic content generation over the complete snapshot.
                snapshot_generation = int(snapshot_meta["snapshot_generation"] or 0)
            elif cursor is not None and cursor["epoch_status"] == "invalidated":
                rows = []
                state_count = 0
            else:
                rows = await conn.fetch(
                    """SELECT mint,event_payload
                       FROM collector_runtime_trade_event_mirror_state
                       WHERE runtime_id=$1 AND mint>$2
                       ORDER BY mint LIMIT $3""",
                    runtime_id, after_mint, limit,
                )
                state_count = 0 if cursor is None else int(cursor["mirror_state_count"])
    events = [
        json.loads(row["event_payload"]) if isinstance(row["event_payload"], str)
        else row["event_payload"] for row in rows
    ]
    next_cursor = events[-1]["mint"] if len(events) == limit else None
    return web.json_response({
        "status": "ok", "runtime_id": runtime_id, "events": events,
        "next_cursor": next_cursor, "state_count": int(state_count or 0),
        "ingest_cursor": None if cursor is None else {
            "slot": cursor["last_slot"],
            "transaction_index": cursor["last_transaction_index"],
            "event_index": cursor["last_event_index"],
        },
        "checkpoint": {
            "version": 1 if cursor is None else int(cursor["checkpoint_version"]),
            "snapshot_generation": (
                0 if cursor is None else int(cursor["snapshot_generation"])
            ) if snapshot_generation is None else snapshot_generation,
            "safe_prefix": None if cursor is None else {
                "slot": int(cursor["safe_prefix_slot"]),
                "transaction_index": int(cursor["safe_prefix_transaction_index"]),
                "event_index": int(cursor["safe_prefix_event_index"]),
            },
            "safe_prefix_valid": False if cursor is None else bool(cursor["safe_prefix_valid"]),
            "invalidated": True if cursor is None else bool(cursor["checkpoint_invalidated"]),
            "invalidation_reason": "checkpoint_missing" if cursor is None else cursor["invalidation_reason"],
            "provider_quorum_state": {} if cursor is None else cursor["provider_quorum_state"],
            "slot_coverage_state": {} if cursor is None else cursor["slot_coverage_state"],
            "updated_at": None if cursor is None else cursor["checkpoint_updated_at"].isoformat(),
            "epoch": None if cursor is None or cursor["active_epoch_id"] is None else {
                "epoch_id": str(cursor["active_epoch_id"]),
                "status": cursor["epoch_status"],
                "anchor_slot": int(cursor["epoch_anchor_slot"]),
                "anchor_blockhash": cursor["epoch_anchor_blockhash"],
                "mint_scope_policy": cursor["epoch_mint_scope_policy"],
                "consumer_authorized": bool(cursor["epoch_consumer_authorized"]),
            },
            "consumer_authorized": False if cursor is None else bool(cursor["epoch_consumer_authorized"]),
        },
    })


async def internal_trade_event_mirror_state_invalidate(request: web.Request) -> web.Response:
    """Fail closed on rollback, provider disagreement, late hydration or coverage revision."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        payload = json.loads(raw or b"{}")
        if not isinstance(payload, dict):
            raise ValueError
        runtime_id = payload.get("runtime_id")
        rollback_slot = payload.get("rollback_slot")
        reason = payload.get("reason")
        allowed = {"fork_rollback", "provider_disagreement", "late_hydration",
                   "slot_coverage_revision", "operator_invalidation"}
        if (not isinstance(runtime_id, str) or not runtime_id or len(runtime_id) > 96
                or isinstance(rollback_slot, bool) or not isinstance(rollback_slot, int)
                or rollback_slot < 0 or reason not in allowed):
            raise ValueError
    except (TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        raise web.HTTPBadRequest(text="invalid_trade_event_mirror_invalidation")
    async with request.app[POOL_KEY].acquire() as conn:
        async with conn.transaction():
            cursor = await conn.fetchrow(
                """SELECT runtime_id FROM collector_runtime_trade_event_cursors
                   WHERE runtime_id=$1 FOR UPDATE""", runtime_id,
            )
            if cursor is None:
                raise web.HTTPNotFound(text="trade_event_mirror_checkpoint_missing")
            deleted = await conn.fetchval(
                """WITH removed AS (
                     DELETE FROM collector_runtime_trade_event_mirror_state
                     WHERE runtime_id=$1 AND slot >= $2 RETURNING 1
                   ) SELECT count(*) FROM removed""",
                runtime_id, rollback_slot,
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET checkpoint_invalidated=TRUE,safe_prefix_valid=FALSE,
                       invalidation_reason=$2,
                       mirror_state_count=mirror_state_count-$3,
                       epoch_status=CASE WHEN active_epoch_id IS NULL
                                         THEN epoch_status ELSE 'invalidated' END,
                       epoch_consumer_authorized=FALSE,
                       checkpoint_updated_at=now()
                   WHERE runtime_id=$1""",
                runtime_id, reason, int(deleted or 0),
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_epochs
                   SET status='invalidated',consumer_authorized=FALSE,
                       invalidated_at=now(),invalidation_reason=$2
                   WHERE runtime_id=$1 AND status='active_research'""",
                runtime_id, reason,
            )
    return web.json_response({
        "status": "invalidated", "runtime_id": runtime_id,
        "reason": reason, "rollback_slot": rollback_slot,
        "removed_snapshot_mints": int(deleted or 0),
        "safe_prefix_valid": False, "execution_authorized": False,
    })


def _holder_accounts_digest(first, second) -> str:
    import hashlib
    payload = json.dumps([_json_value(first), _json_value(second)],
                         sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def _census_revalidation(rows, now):
    """Revalidate a persisted dual census before it may raise the bound.

    The producer's status='available' is never trusted alone
    (2026-12-19): both rows must carry distinct census witnesses,
    fresh (<=120 s) observations, slot spread <=32, accounted
    tolerance 0.50pp via census_agreement, and census_supply_raw
    (migration 122) exactly equal to the sample supply on each row.
    Anything else fails closed with a named reason and the top-20
    arithmetic bound stays. Returns (ok, reason, accounted_raw).
    """
    rows = [dict(row) for row in rows]
    if len(rows) != 2:
        return False, "census_witness_count", None, None, None
    witnesses = [row.get("census_provider_id") for row in rows]
    if not all(isinstance(w, str) and w for w in witnesses):
        return False, "census_witness_missing", None, None, None
    if witnesses[0] == witnesses[1]:
        return False, "census_witness_not_distinct", None, None, None
    for row in rows:
        if row.get("census_status") != "available":
            return False, row.get("census_reason") or "census_unavailable", None, None, None
        observed = row.get("census_observed_at")
        if observed is None or not 0 <= (now - observed).total_seconds() <= 120:
            return False, "census_stale", None, None, None
        if row.get("census_accounted_raw") is None \
                or row.get("census_slot") is None \
                or row.get("census_supply_raw") is None:
            return False, "census_fields_missing", None, None, None
        if str(row["census_supply_raw"]) != str(row.get("supply_raw")):
            return False, "census_supply_mismatch", None, None, None
        try:
            accounted = int(row["census_accounted_raw"])
            supply = int(row["census_supply_raw"])
        except (TypeError, ValueError):
            return False, "census_fields_unparseable", None, None, None
        if supply <= 0 or not 0 < accounted <= supply:
            return False, "census_accounted_out_of_range", None, None, None
    verdict = census_agreement(
        {"slot": rows[0]["census_slot"],
         "supply_raw": str(rows[0]["census_supply_raw"]),
         "accounted_raw": str(rows[0]["census_accounted_raw"]),
         "related_raw": rows[0].get("census_related_raw"),
         "related_digest": rows[0].get("census_related_digest")},
        {"slot": rows[1]["census_slot"],
         "supply_raw": str(rows[1]["census_supply_raw"]),
         "accounted_raw": str(rows[1]["census_accounted_raw"]),
         "related_raw": rows[1].get("census_related_raw"),
         "related_digest": rows[1].get("census_related_digest")})
    if not verdict["agreement"]:
        return False, verdict["reason"], None, None, None
    return True, None, verdict["accounted_raw"], verdict["related_raw"], verdict["related_digest"]


async def internal_candidate_queue(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = max(1, min(int(request.query.get("limit", "50")), 200))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_candidate_queue_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        # Cheap queue read (batch 6): the graph counts come from the
        # readiness_evidence snapshot discovery persisted (with its
        # as_of_ms), labelled with explicit age/staleness, instead
        # of a per-candidate lateral OR aggregate over
        # wallet_graph_edges + evidence on every poll. This is the
        # preselection snapshot only: the strategy-input envelope
        # still computes graph evidence live and every freshness
        # gate judges it there, so gate semantics are unchanged.
        # Legacy rows without as_of_ms report age_ms=null and
        # stale=true (unknown age never reads as fresh).
        rows = await conn.fetch(
            """SELECT c.mint,c.candidate_state,c.preselection_score,c.dual_provider_flow_events,
                      c.unique_buyers_5m,c.unique_sellers_5m,c.candles_1m_count,
                      c.market_data_age_ms,c.missing_evidence,
                      jsonb_set(c.readiness_evidence,'{onchain_graph}',
                        COALESCE(c.readiness_evidence->'onchain_graph','{}'::jsonb)
                        || jsonb_build_object(
                          'age_ms',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN GREATEST(0,
                              (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT)
                            ELSE NULL END,
                          'age_basis',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN 'discovery_as_of_ms' ELSE 'unknown_legacy_row' END,
                          'stale',CASE
                            WHEN (c.readiness_evidence->'onchain_graph'->>'as_of_ms')
                                   ~ '^[0-9]+$'
                            THEN (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                              - (c.readiness_evidence->'onchain_graph'->>'as_of_ms')::BIGINT
                              > 120000
                            ELSE TRUE END,
                          'snapshot_source','persisted_discovery_snapshot'
                        ),TRUE) AS readiness_evidence,
                      c.strategy_input_ready,c.entry_authorized,
                      COALESCE((NEAR_GATE_SQL),FALSE) AS near_gate,
                      (EXTRACT(EPOCH FROM c.last_seen_at)*1000)::BIGINT AS last_seen_at_ms,
                      q.curve_address,q.slot AS curve_slot,q.quote_size_lamports,
                      q.buy_tokens_raw_gross::text AS buy_tokens_raw_gross,
                      q.sell_quote_lamports_gross::text AS sell_quote_lamports_gross,
                      q.buy_impact_pct_gross::text AS buy_impact_pct_gross,
                      q.sell_impact_pct_gross::text AS sell_impact_pct_gross,
                      q.provider_quorum AS curve_provider_quorum,
                      q.fee_schedule_complete,q.execution_ready AS curve_execution_ready,
                      q.net_quote_payload AS curve_net_quote_payload,
                      (EXTRACT(EPOCH FROM q.observed_at)*1000)::BIGINT AS curve_observed_at_ms,
                      ps.pool_address AS pumpswap_pool_address,ps.slot AS pumpswap_slot,
                      ps.quote_input_raw::text AS pumpswap_quote_input_raw,
                      ps.quote_payload AS pumpswap_quote_payload,
                      ps.fee_provenance AS pumpswap_fee_provenance,
                      (EXTRACT(EPOCH FROM ps.observed_at)*1000)::BIGINT AS pumpswap_observed_at_ms
               FROM paper_candidate_queue c
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_pumpswap_quotes
                 WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) ps ON TRUE
               WHERE c.candidate_state<>'expired'
                 AND c.readiness_evidence->>'reason' IS DISTINCT FROM 'quote_asset_not_candidate'
                 -- A mint with an active localnet intent must not be
                 -- re-observed by the daemon: the new Watch observation
                 -- superseded the intent before the worker could execute
                 -- it (manifest + validator startup vs 15 s cycle).
                 AND NOT EXISTS (
                   SELECT 1 FROM paper_localnet_candidate_intents i
                   WHERE i.mint=c.mint AND i.status IN ('queued','claimed')
                 )
               ORDER BY (c.candidate_state='awaiting_engine_input') DESC,near_gate DESC,c.preselection_score DESC,c.last_seen_at DESC LIMIT $1""".replace("NEAR_GATE_SQL", near_gate_sql("c")),
            limit,
        )
        counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked,
                      count(*) FILTER (WHERE NEAR_GATE_SQL) AS near_gate
               FROM paper_candidate_queue c WHERE c.candidate_state<>'expired'""".replace("NEAR_GATE_SQL", near_gate_sql("c"))
        )
    return web.json_response({
        "source": "collector_autonomous_candidate_preselection",
        "entry_authorization_supported": False,
        "counts": dict(counts),
        "candidates": [{
            "mint": row["mint"], "state": row["candidate_state"],
            "near_gate": row["near_gate"],
            "preselection_score": row["preselection_score"],
            "dual_provider_flow_events": row["dual_provider_flow_events"],
            "unique_buyers_5m": row["unique_buyers_5m"],
            "unique_sellers_5m": row["unique_sellers_5m"],
            "candles_1m_count": row["candles_1m_count"],
            "market_data_age_ms": row["market_data_age_ms"],
            # asyncpg returns json/jsonb columns as strings unless a custom codec
            # is installed. Emit native JSON values so the Rust candidate parser
            # receives an object/array instead of a quoted JSON string.
            "missing_evidence": _json_value(row["missing_evidence"]),
            "readiness_evidence": _json_value(row["readiness_evidence"]),
            "strategy_input_ready": row["strategy_input_ready"],
            "entry_authorized": row["entry_authorized"],
            "last_seen_at_ms": row["last_seen_at_ms"],
            "pumpfun_curve_quote": ({
                "source": "pumpfun_bonding_curve_onchain_rpc",
                "curve_address": row["curve_address"],
                "slot": row["curve_slot"],
                "quote_size_lamports": row["quote_size_lamports"],
                "buy_tokens_raw_gross": row["buy_tokens_raw_gross"],
                "sell_quote_lamports_gross": row["sell_quote_lamports_gross"],
                "buy_impact_pct_gross": row["buy_impact_pct_gross"],
                "sell_impact_pct_gross": row["sell_impact_pct_gross"],
                "provider_quorum": row["curve_provider_quorum"],
                "fee_schedule_complete": row["fee_schedule_complete"],
                "execution_ready": row["curve_execution_ready"],
                "observed_at_ms": row["curve_observed_at_ms"],
                "net_quote": _json_value(row["curve_net_quote_payload"]),
            } if row["curve_address"] else None),
            "pumpfun_pumpswap_quote": ({
                "source": "pumpfun_pumpswap_dual_rpc",
                "pool_address": row["pumpswap_pool_address"],
                "slot": row["pumpswap_slot"],
                "quote_input_raw": row["pumpswap_quote_input_raw"],
                "quote": _json_value(row["pumpswap_quote_payload"]),
                "fee_provenance": _json_value(row["pumpswap_fee_provenance"]),
                "observed_at_ms": row["pumpswap_observed_at_ms"],
                "execution_ready": False,
            } if row["pumpswap_pool_address"] else None),
        } for row in rows],
    })


async def internal_local_execution_evidence(request: web.Request) -> web.Response:
    """Return only complete, reconciled localnet BUY/SELL pairs for one PAPER account."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.query.get("account_id", ""))
        limit = max(1, min(int(request.query.get("limit", "10")), 10))
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="invalid_local_execution_evidence_account_or_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """WITH paired AS (
                 SELECT regexp_replace(idempotency_key, ':(buy|sell)$', '') AS round_trip_id,
                        count(*) FILTER (WHERE leg='buy') AS buy_count,
                        count(*) FILTER (WHERE leg='sell') AS sell_count,
                        max(reconciled_at) AS reconciled_at
                 FROM paper_local_executions
                 WHERE cluster='localnet' AND status='reconciled'
                   AND signature IS NOT NULL AND reconciled_at IS NOT NULL
                   AND request_evidence->>'paper_account_id'=$1
                 GROUP BY regexp_replace(idempotency_key, ':(buy|sell)$', '')
                 HAVING count(*) FILTER (WHERE leg='buy')=1
                    AND count(*) FILTER (WHERE leg='sell')=1
                 ORDER BY max(reconciled_at) DESC
                 LIMIT $2
               )
               SELECT e.execution_id::text AS execution_id,e.idempotency_key,
                      e.mint,e.quote_mint,e.leg,e.status,e.signature,
                      e.final_evidence,e.request_evidence
               FROM paper_local_executions e
               JOIN paired p
                 ON regexp_replace(e.idempotency_key, ':(buy|sell)$', '')=p.round_trip_id
               WHERE e.cluster='localnet' AND e.status='reconciled'
                 AND e.request_evidence->>'paper_account_id'=$1
                 AND NOT (
                   EXISTS (SELECT 1 FROM paper_order_requests b
                           WHERE b.account_id=$1::uuid
                             AND b.idempotency_key=p.round_trip_id || ':buy'
                             AND b.status='filled')
                   AND
                   EXISTS (SELECT 1 FROM paper_order_requests x
                           WHERE x.account_id=$1::uuid
                             AND x.idempotency_key=p.round_trip_id || ':sell'
                             AND x.status='filled')
                 )
               ORDER BY p.reconciled_at,e.leg""",
            str(account_id), limit,
        )
    items = []
    for row in rows:
        final_evidence = _json_value(row["final_evidence"])
        request_evidence = _json_value(row["request_evidence"])
        if not isinstance(final_evidence, dict) or not isinstance(request_evidence, dict):
            continue
        envelope = request_evidence.get("strategy_input_envelope")
        digest = request_evidence.get("decision_digest")
        if not isinstance(envelope, str) or not isinstance(digest, str):
            continue
        items.append({
            "execution_id": row["execution_id"],
            "idempotency_key": row["idempotency_key"],
            "mint": row["mint"], "quote_mint": row["quote_mint"],
            "leg": row["leg"], "status": row["status"],
            "signature": row["signature"], "decision_digest": digest,
            "strategy_input_envelope": envelope,
            "final_evidence": final_evidence,
        })
    return web.json_response({
        "source": "postgresql_reconciled_localnet_execution_journal",
        "cluster": "localnet", "items": items,
    })


async def internal_strategy_health(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_strategy_health_account")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchrow(
            """SELECT CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'degraded' ELSE strategy_health_status END AS strategy_health_status,
                      strategy_health_updated_at,
                      CASE WHEN strategy_health_updated_at IS NULL
                                  OR strategy_health_updated_at < now()-interval '120 seconds'
                             THEN 'strategy_health_monitor_stale' ELSE strategy_health_reason END AS strategy_health_reason,
                      entries_frozen
               FROM paper_accounts WHERE account_id=$1""",
            account_id,
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        report = await conn.fetchrow(
            """SELECT status,recent_trade_count,baseline_trade_count,
                      recent_mean_return::text,baseline_mean_return::text,
                      recent_profit_factor::text,baseline_profit_factor::text,
                      recent_win_rate::text,recent_mean_profit_score::text,
                      recent_max_drawdown::text,shadow_5m_count,shadow_5m_mean_return::text,
                      shadow_15m_count,shadow_15m_mean_return::text,recommended_action,reasons,
                      (EXTRACT(EPOCH FROM evaluated_at)*1000)::BIGINT AS evaluated_at_ms
               FROM paper_strategy_health_reports
               WHERE account_id=$1 ORDER BY evaluated_at DESC,report_id DESC LIMIT 1""",
            account_id,
        )
    return web.json_response({
        "account_id": str(account_id),
        "status": account["strategy_health_status"],
        "entries_frozen": account["entries_frozen"],
        "updated_at": _json_time(account["strategy_health_updated_at"]),
        "reason": account["strategy_health_reason"],
        "report": dict(report) if report else None,
    })


async def internal_paper_trade_scores(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        offset = int(request.query.get("offset", "0"))
        limit = int(request.query.get("limit", "500"))
        if offset < 0 or not 1 <= limit <= 1000:
            raise ValueError()
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_trade_score_pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        account = await conn.fetchval(
            "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
        )
        if account is None:
            raise web.HTTPNotFound(text="paper_account_not_found")
        rows = await conn.fetch(
            """SELECT position_id,net_pnl_sol::text,entry_notional_sol::text,
                      net_return_fraction::text,profit_score,grade,scoring_version,
                      onchain_evidence,(EXTRACT(EPOCH FROM closed_at)*1000)::BIGINT AS closed_at_ms
               FROM paper_trade_scores WHERE account_id=$1
               ORDER BY closed_at,position_id OFFSET $2 LIMIT $3""",
            account_id, offset, limit,
        )
        total = await conn.fetchval(
            "SELECT count(*) FROM paper_trade_scores WHERE account_id=$1", account_id
        )
    return web.json_response({
        "reconciliation": "passed",
        "source": "postgresql_reconciled_paper_trade_scores",
        "scoring_version": "profit-score-v1",
        "offset": offset, "limit": limit, "total": total,
        "has_more": offset + len(rows) < total,
        "scores": [{
            "position_id": row["position_id"],
            "net_pnl_sol": row["net_pnl_sol"],
            "entry_notional_sol": row["entry_notional_sol"],
            "net_return_fraction": row["net_return_fraction"],
            "profit_score": row["profit_score"],
            "grade": row["grade"],
            "scoring_version": row["scoring_version"],
            "onchain_evidence": row["onchain_evidence"],
            "closed_at_ms": row["closed_at_ms"],
        } for row in rows],
    })


async def create_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    body = await _body(request)
    mode = body.get("mode")
    build_version = body.get("build_version", "unknown")
    if not isinstance(mode, str) or mode not in {"synthetic", "paper_replay", "live_observation"}:
        raise web.HTTPBadRequest(text="invalid lab mode")
    if not isinstance(build_version, str) or not 1 <= len(build_version) <= 64:
        raise web.HTTPBadRequest(text="invalid build_version")
    if body.get("consented_to_share") is not True:
        raise web.HTTPForbidden(text="explicit telemetry consent is required")
    session_id = uuid.uuid4()
    async with request.app[POOL_KEY].acquire() as conn:
        await conn.execute(
            """INSERT INTO lab_sessions
               (session_id,app_instance_id,started_at,mode,build_version,consented_to_share)
               VALUES($1,$2,now(),$3,$4,TRUE)""",
            session_id, claims["sub"], mode, build_version,
        )
    return web.json_response({
        "session_id": str(session_id),
        "websocket_path": f"/v1/lab/sessions/{session_id}/ws",
        "consented_to_share": True,
    }, status=201)


async def _owned_lab_session(pool, session_id: uuid.UUID, device_id: str):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            """SELECT session_id,app_instance_id,consented_to_share,ended_at
               FROM lab_sessions WHERE session_id=$1""", session_id
        )



async def _close_lab_session(pool, session_id: uuid.UUID, device_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2""",
            session_id, device_id,
        )


async def lab_events_socket(request: web.Request) -> web.StreamResponse:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    session = await _owned_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
    if (session is None or session["app_instance_id"] != claims["sub"]
            or not session["consented_to_share"] or session["ended_at"] is not None):
        raise web.HTTPForbidden(text="session unavailable or consent not active")
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=64 * 1024, autoping=True)
    await ws.prepare(request)
    try:
        while not ws.closed:
            try:
                message = await asyncio.wait_for(
                    ws.receive(), timeout=LAB_AUTH_RECHECK_SECONDS
                )
            except asyncio.TimeoutError:
                try:
                    await authenticate(request, "lab:write")
                except web.HTTPException:
                    await ws.send_json({"type": "error", "error": "session_auth_expired"})
                    await ws.close(code=1008, message=b"session authentication expired")
                    break
                continue
            if message.type in {WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING}:
                break
            if message.type == WSMsgType.TEXT:
                try:
                    try:
                        await authenticate(request, "lab:write")
                    except web.HTTPException:
                        await ws.send_json({"type": "error", "error": "session_auth_expired"})
                        await ws.close(code=1008, message=b"session authentication expired")
                        break
                    raw = json.loads(message.data)
                    if not isinstance(raw, dict):
                        raise ValueError("event message must be a JSON object")
                    event = validate_lab_event(raw)
                    async with request.app[POOL_KEY].acquire() as conn:
                        async with conn.transaction():
                            locked = await conn.fetchrow(
                                """SELECT ended_at,consented_to_share FROM lab_sessions
                                   WHERE session_id=$1 FOR UPDATE""", session_id
                            )
                            if locked is None or locked["ended_at"] is not None or not locked["consented_to_share"]:
                                await ws.send_json({"type": "error", "error": "session_closed"})
                                await ws.close()
                                break
                            last_sequence = await conn.fetchval(
                                "SELECT COALESCE(MAX(sequence_no),-1) FROM lab_events WHERE session_id=$1",
                                session_id,
                            )
                            sequence = event["sequence_no"]
                            if sequence <= last_sequence:
                                exists = await conn.fetchval(
                                    "SELECT EXISTS(SELECT 1 FROM lab_events WHERE session_id=$1 AND sequence_no=$2)",
                                    session_id, sequence,
                                )
                                if exists:
                                    await ws.send_json({"type": "ack", "sequence_no": sequence, "status": "duplicate"})
                                    continue
                                await ws.send_json({"type": "error", "error": "sequence_conflict"})
                                continue
                            if sequence != last_sequence + 1:
                                await ws.send_json({
                                    "type": "error", "error": "sequence_gap",
                                    "expected_sequence_no": last_sequence + 1,
                                })
                                continue
                            await conn.execute(
                                """INSERT INTO lab_events
                                   (session_id,sequence_no,event_type,occurred_at,scenario,payload)
                                   VALUES($1,$2,$3,$4,$5,$6::jsonb)""",
                                session_id, sequence, event["event_type"],
                                event["occurred_at"], event["scenario"],
                                json.dumps(event["payload"]),
                            )
                            if event["event_type"] == "session_ended":
                                await conn.execute(
                                    "UPDATE lab_sessions SET ended_at=now() WHERE session_id=$1",
                                    session_id,
                                )
                    await ws.send_json({"type": "ack", "sequence_no": event["sequence_no"], "status": "stored"})
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    await ws.send_json({"type": "error", "error": str(exc)[:160]})
            elif message.type == WSMsgType.ERROR:
                break
    finally:
        # The HTTP server may cancel this handler as the peer disconnects. Run
        # cleanup in its own task and shield it so cancellation cannot interrupt
        # the database update halfway through.
        cleanup_task = asyncio.create_task(
            _close_lab_session(request.app[POOL_KEY], session_id, claims["sub"])
        )
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            try:
                await cleanup_task
            finally:
                raise
    return ws



async def end_lab_session(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:write")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
    except ValueError:
        raise web.HTTPBadRequest(text="invalid session_id")
    async with request.app[POOL_KEY].acquire() as conn:
        result = await conn.execute(
            """UPDATE lab_sessions SET ended_at=COALESCE(ended_at,now())
               WHERE session_id=$1 AND app_instance_id=$2 AND consented_to_share=TRUE""",
            session_id, claims["sub"],
        )
    return web.json_response({"ended": result.endswith(" 1")})


async def list_lab_events(request: web.Request) -> web.Response:
    claims = await authenticate(request, "lab:read")
    try:
        session_id = uuid.UUID(request.match_info["session_id"])
        after = int(request.query.get("after_sequence", "-1"))
        limit = max(1, min(int(request.query.get("limit", "200")), MAX_LAB_PAGE))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid session or pagination")
    async with request.app[POOL_KEY].acquire() as conn:
        session = await conn.fetchrow(
            "SELECT app_instance_id,consented_to_share FROM lab_sessions WHERE session_id=$1",
            session_id,
        )
        if session is None or session["app_instance_id"] != claims["sub"] or not session["consented_to_share"]:
            raise web.HTTPNotFound(text="lab session not found")
        rows = await conn.fetch(
            """SELECT sequence_no,event_type,occurred_at,received_at,scenario,payload
               FROM lab_events WHERE session_id=$1 AND sequence_no>$2
               ORDER BY sequence_no LIMIT $3""",
            session_id, after, limit,
        )
    return web.json_response({"events": [{
        "sequence_no": row["sequence_no"], "event_type": row["event_type"],
        "occurred_at": _json_time(row["occurred_at"]),
        "received_at": _json_time(row["received_at"]),
        "scenario": row["scenario"], "payload": (json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]),
    } for row in rows]})


async def internal_devnet_pump_plan(request: web.Request) -> web.Response:
    """HMAC-authenticated unsigned-only Pump/PumpSwap Devnet plan compiler.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    required = {"request", "accounts", "account_evidence", "venue", "leg", "recent_blockhash"}
    if set(body) != required:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_shape")
    if (not isinstance(body["request"], dict) or not isinstance(body["accounts"], dict)
            or not isinstance(body["account_evidence"], dict)
            or not isinstance(body["venue"], str) or not isinstance(body["leg"], str)
            or not isinstance(body["recent_blockhash"], str)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_plan_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet":
        raise web.HTTPServiceUnavailable(text="devnet_pump_cluster_not_approved")
    from .devnet_pump_runner import build_unsigned_devnet_pump_plan
    try:
        result = build_unsigned_devnet_pump_plan(
            request=body["request"], accounts=body["accounts"],
            account_evidence=body["account_evidence"], venue=body["venue"],
            leg=body["leg"], recent_blockhash=body["recent_blockhash"],
        )
    except (ValueError, KeyError) as exc:
        raise web.HTTPBadRequest(text=str(exc)) from None
    return web.json_response(result)


async def internal_devnet_pump_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Pump/PumpSwap Devnet runner.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_pump_request_types")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_pump_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    from .devnet_pump_runner import execute_devnet_pump_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_pump_swap(
            conn, request=body["request"], unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id, rpc_a=rpc_a, rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_pump_recover(request: web.Request) -> web.Response:
    """Read-only Pump Devnet journal/RPC recovery; it never signs or broadcasts.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_pump_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_pump_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_pump_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_pump_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_pump_execution_id_invalid") from None
    from .devnet_pump_runner import recover_devnet_pump_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_pump_execution(conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b)
    return web.json_response(result)


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3); the PAPER
    secret cannot call this route.
    """
    body = await _internal_devnet_json_body(request)
    if set(body) != {"request", "unsigned_plan", "confirm_devnet_execution"}:
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_shape")
    if (not isinstance(body["request"], dict)
            or not isinstance(body["unsigned_plan"], dict)
            or not isinstance(body["confirm_devnet_execution"], bool)):
        raise web.HTTPBadRequest(text="invalid_devnet_orca_request_types")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    if (os.getenv("PUMPPILOT_EXECUTION_CLUSTER", "").strip().lower() != "devnet"
            or os.getenv("PUMPPILOT_DEVNET_SIGNING_APPROVED", "").strip().lower() != "true"):
        raise web.HTTPServiceUnavailable(text="devnet_orca_signing_not_approved")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    account_id = os.getenv("TURNKEY_DEVNET_PUMP_ACCOUNT_ID", "").strip()
    if not rpc_a or not rpc_b or not account_id:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    from .devnet_orca_runner import execute_devnet_orca_swap
    async with request.app[POOL_KEY].acquire() as conn:
        result = await execute_devnet_orca_swap(
            conn,
            request=body["request"],
            unsigned_plan=body["unsigned_plan"],
            expected_account_id=account_id,
            rpc_a=rpc_a,
            rpc_b=rpc_b,
            confirm_devnet_execution=body["confirm_devnet_execution"],
        )
    return web.json_response(result)


async def internal_devnet_orca_recover(request: web.Request) -> web.Response:
    """Read-only journal/RPC recovery; it never broadcasts or signs.

    Authenticated with the Devnet-only HMAC secret (audit §6 F3).
    """
    body = await _internal_devnet_json_body(request)
    if body:
        raise web.HTTPBadRequest(text="devnet_orca_recovery_body_must_be_empty")
    if os.getenv("PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED", "").strip().lower() != "true":
        raise web.HTTPServiceUnavailable(text="devnet_orca_runner_disabled")
    rpc_a = os.getenv("PUMPPILOT_DEVNET_RPC_URL_A", "").strip()
    rpc_b = os.getenv("PUMPPILOT_DEVNET_RPC_URL_B", "").strip()
    if not rpc_a or not rpc_b:
        raise web.HTTPServiceUnavailable(text="devnet_orca_runtime_configuration_missing")
    from urllib.parse import urlparse
    parsed_a, parsed_b = urlparse(rpc_a), urlparse(rpc_b)
    if (parsed_a.scheme != "https" or parsed_b.scheme != "https"
            or not parsed_a.hostname or not parsed_b.hostname
            or parsed_a.hostname == parsed_b.hostname):
        raise web.HTTPServiceUnavailable(text="devnet_orca_two_independent_https_rpcs_required")
    try:
        from uuid import UUID
        execution_id = UUID(request.match_info["execution_id"])
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="devnet_orca_execution_id_invalid") from None
    from .devnet_orca_runner import recover_devnet_orca_execution
    async with request.app[POOL_KEY].acquire() as conn:
        result = await recover_devnet_orca_execution(
            conn, execution_id, rpc_a=rpc_a, rpc_b=rpc_b,
        )
    return web.json_response(result)


def _validate_internal_secrets(
    internal_paper_secret: str, internal_devnet_secret: str, internal_live_secret: str,
) -> None:
    """Fail startup when internal HMAC secrets are weak or shared (audit §6 F3).

    Each configured secret must be at least 32 bytes, and no two configured
    secrets may be equal: a leak of the PAPER secret must not authenticate
    Devnet or LIVE requests. Unset secrets stay disabled (their routes answer
    503) rather than falling back to another secret.
    """
    configured = [
        ("PUMPPILOT_INTERNAL_PAPER_SECRET", internal_paper_secret),
        ("PUMPPILOT_INTERNAL_DEVNET_SECRET", internal_devnet_secret),
        ("PUMPPILOT_INTERNAL_LIVE_SECRET", internal_live_secret),
    ]
    present = [(name, value) for name, value in configured if value]
    for name, value in present:
        if len(value.encode("utf-8")) < 32:
            raise ValueError(f"{name} must contain at least 32 bytes")
    seen: dict[str, str] = {}
    for name, value in present:
        if value in seen:
            raise ValueError(
                f"{name} must differ from {seen[value]}: internal HMAC secrets "
                "must be independent per execution surface"
            )
        seen[value] = name


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
    internal_devnet_secret: str = "", internal_live_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    _validate_internal_secrets(
        internal_paper_secret, internal_devnet_secret, internal_live_secret,
    )
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[INTERNAL_DEVNET_SECRET_KEY] = internal_devnet_secret
    app[INTERNAL_LIVE_SECRET_KEY] = internal_live_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app[EVIDENCE_DB_SLOTS_KEY] = asyncio.Semaphore(EVIDENCE_DB_SLOTS)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
    app.router.add_post("/v1/paper/control", paper_runtime_control)
    app.router.add_post("/v1/runtime/first-open", runtime_first_open)
    app.router.add_get("/internal/v1/runtime/calibration", internal_runtime_calibration_status)
    app.router.add_get("/v1/wallet/turnkey/status", turnkey_wallet_status)
    app.router.add_post("/v1/assistant/chat", assistant_chat)
    app.router.add_post("/v1/device/pair", pair_device)
    app.router.add_post("/v1/device/refresh", refresh_device)
    app.router.add_post("/v1/device/revoke", revoke_device)
    app.router.add_get("/v1/graph/cursor", graph_cursor)
    app.router.add_get("/v1/graph/neighborhood", graph_neighborhood)
    app.router.add_get("/v1/wallet/balance-ledger", wallet_balance_ledger)
    app.router.add_get("/v1/wallet/funding-paths", wallet_funding_paths)
    app.router.add_get("/v1/market/flow", market_flow_observation)
    app.router.add_get("/internal/v1/market/{mint}/context", internal_market_context)
    app.router.add_get("/internal/v1/market/{mint}/capital-flows", internal_capital_flows)
    app.router.add_get("/internal/v1/wallet/{wallet}/capital-rotation", internal_wallet_capital_rotation)
    app.router.add_get("/internal/v1/market/{mint}/ohlcv", internal_ohlcv_candles)
    app.router.add_get("/internal/v1/market/{mint}/strategy-input-evidence", internal_strategy_input_evidence)
    app.router.add_get("/internal/v1/market/{mint}/paper-round-trip-quote", internal_paper_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-curve-round-trip-quote", internal_paper_curve_round_trip_quote)
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/pump/plan", internal_devnet_pump_plan)
    app.router.add_post("/internal/v1/devnet/pump/swap", internal_devnet_pump_swap)
    app.router.add_post("/internal/v1/devnet/pump/executions/{execution_id}/recover", internal_devnet_pump_recover)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/runtime-heartbeat", internal_paper_runtime_heartbeat)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/localnet-candidate-intent", internal_paper_localnet_candidate_intent)
    app.router.add_get("/internal/v1/paper/candidate-diagnostics", internal_paper_candidate_diagnostics)
    app.router.add_get("/internal/v1/paper/latency-diagnostics", internal_paper_latency_diagnostics)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/learner-snapshot", internal_paper_learner_snapshot)
    app.router.add_post("/internal/v1/paper/learner-snapshot", internal_paper_learner_snapshot_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/runtime/trade-events", internal_confirmed_trade_events)
    app.router.add_post("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_ingest)
    app.router.add_get("/internal/v1/runtime/trade-events/journal", internal_trade_event_journal_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/read", internal_trade_event_mirror_state_read)
    app.router.add_post("/internal/v1/runtime/trade-events/mirror-state/invalidate", internal_trade_event_mirror_state_invalidate)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/exit-engine-state", internal_paper_exit_engine_state)
    app.router.add_post("/internal/v1/paper/exit-engine-state", internal_paper_exit_engine_state_update)
    app.router.add_post("/internal/v1/paper/exit-intents", internal_paper_exit_intent_create)
    app.router.add_post("/internal/v1/paper/exit-intents/advance", internal_paper_exit_intent_advance)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/exit-intents/open", internal_paper_exit_intents_open)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/internal/v1/paper/entry-freeze", internal_paper_entry_freeze)
    app.router.add_post("/internal/v1/live/kill-switch/engage", internal_live_kill_switch_engage)
    app.router.add_post("/internal/v1/live/kill-switch/release", internal_live_kill_switch_release)
    app.router.add_get("/internal/v1/live/kill-switch/status", internal_live_kill_switch_status)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


def api_bind_host() -> str:
    """Bind host for a bare ``python -m collector.api`` run.

    Audit §6 F8: the default is loopback-only. Inside Docker Compose the
    service sets COLLECTOR_API_HOST=0.0.0.0 explicitly because the
    paper-runtime and localnet containers reach the API over the Docker
    network; the host port mapping stays loopback-only (see
    deployment/docker-compose.yml).
    """
    return os.getenv("COLLECTOR_API_HOST", "127.0.0.1").strip() or "127.0.0.1"


async def main() -> None:
    from .database_url_guard import validated_database_url
    from .turnkey_signer import describe_turnkey_credential_exposure

    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    internal_devnet_secret = os.getenv("PUMPPILOT_INTERNAL_DEVNET_SECRET", "")
    internal_live_secret = os.getenv("PUMPPILOT_INTERNAL_LIVE_SECRET", "")
    # The api spends the same providers' free-tier budget as the
    # collector (fresh decision-boundary quotes): validate the shared
    # COLLECTOR_RPC_* pacing config and claim global PostgreSQL slots
    # (migration 144) instead of pacing per process.
    validate_provider_rate_limit_config()
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    configure_global_rpc_pacing_pool(pool)
    app = create_app(
        pool, jwt_secret, internal_paper_secret,
        internal_devnet_secret, internal_live_secret,
    )
    # Audit §6 F5: Turnkey signing credentials live in this container. Flag
    # the exposure when they are configured but no Devnet signing path can
    # use them, so an operator notices credentials loaded without benefit.
    exposure = describe_turnkey_credential_exposure()
    if exposure["unused_signing_credential"]:
        LOG.warning(
            "turnkey signing credentials are configured but no Devnet signing "
            "path is enabled; remove TURNKEY_API_PRIVATE_KEY from this "
            "container or enable the intended Devnet runner"
        )

    async def close_pool(_app):
        configure_global_rpc_pacing_pool(None)
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    host = api_bind_host()
    if host == "0.0.0.0":
        LOG.warning(
            "collector api binding 0.0.0.0: reachable on all container "
            "interfaces; host exposure must stay loopback-only"
        )
    site = web.TCPSite(
        runner, host=host,
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
