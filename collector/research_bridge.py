"""Private, read-only research API for an explicitly allow-listed PAPER account.

All data queries are parameterized SELECTs inside PostgreSQL read-only
transactions. Authentication uses a dedicated HMAC secret, separate from
PAPER/Devnet/LIVE secrets. The only DB write is the shared nonce ledger used
to reject replayed requests.
"""
from __future__ import annotations

import base64
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from aiohttp import web

from .auth import verify_internal_request

LOG = logging.getLogger(__name__)
MAX_PAGE_SIZE = 500
MAX_WINDOW_MS = 7 * 24 * 60 * 60 * 1000
RESEARCH_SECRET_ENV = "PUMPPILOT_RESEARCH_BRIDGE_SECRET"
RESEARCH_ACCOUNTS_ENV = "PUMPPILOT_RESEARCH_BRIDGE_ACCOUNT_IDS"
RESEARCH_DB_SLOTS_KEY = web.AppKey("research_bridge_db_slots", object)


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    return value


def _response(value: dict, status: int = 200) -> web.Response:
    return web.Response(
        text=json.dumps(_json_value(value), separators=(",", ":"), allow_nan=False),
        status=status,
        content_type="application/json",
        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )


def _decode_cursor(raw: str, expected_fields: int) -> list:
    if not raw:
        return []
    if len(raw) > 512:
        raise web.HTTPBadRequest(text="invalid_cursor")
    try:
        padded = raw + "=" * (-len(raw) % 4)
        value = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
    except (ValueError, UnicodeError):
        raise web.HTTPBadRequest(text="invalid_cursor") from None
    if not isinstance(value, list) or len(value) != expected_fields:
        raise web.HTTPBadRequest(text="invalid_cursor")
    return value


def _encode_cursor(values: list) -> str:
    raw = json.dumps(values, separators=(",", ":"), default=str).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _account_id(request: web.Request, allowed_accounts: frozenset[str]) -> uuid.UUID:
    raw = request.query.get("account_id", "")
    try:
        account_id = str(uuid.UUID(raw))
    except (ValueError, TypeError, AttributeError):
        raise web.HTTPBadRequest(text="account_id_required_or_invalid") from None
    if account_id not in allowed_accounts:
        raise web.HTTPForbidden(text="account_not_allow_listed")
    return uuid.UUID(account_id)


def _page_limit(request: web.Request) -> int:
    raw = request.query.get("limit", "100")
    try:
        value = int(raw)
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_limit") from None
    if not 1 <= value <= MAX_PAGE_SIZE:
        raise web.HTTPBadRequest(text="limit_out_of_range")
    return value


def _time_window(request: web.Request) -> tuple[int, int]:
    now_ms = int(time.time() * 1000)
    try:
        end_ms = int(request.query.get("to_ms", str(now_ms)))
        start_ms = int(request.query.get("from_ms", str(end_ms - 24 * 60 * 60 * 1000)))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_time_window") from None
    if start_ms <= 0 or end_ms < start_ms or end_ms > now_ms + 30_000:
        raise web.HTTPBadRequest(text="invalid_time_window")
    if end_ms - start_ms > MAX_WINDOW_MS:
        raise web.HTTPBadRequest(text="time_window_exceeds_seven_days")
    return start_ms, end_ms


def register_routes(app: web.Application, pool_key: web.AppKey,
                    secret: str, account_ids: str) -> None:
    """Register routes; unset secret/allow-list leaves the bridge disabled."""
    allowed_accounts = frozenset(
        str(uuid.UUID(value.strip()))
        for value in account_ids.split(",") if value.strip()
    ) if account_ids.strip() else frozenset()
    slots = __import__("asyncio").Semaphore(4)
    app[RESEARCH_DB_SLOTS_KEY] = slots

    async def authenticate(request: web.Request) -> None:
        if len(secret.encode("utf-8")) < 32 or not allowed_accounts:
            raise web.HTTPServiceUnavailable(text="research_bridge_disabled")
        timestamp = request.headers.get("X-PumpPilot-Timestamp", "")
        nonce = request.headers.get("X-PumpPilot-Nonce", "")
        signature = request.headers.get("X-PumpPilot-Signature", "")
        try:
            # Sign the raw path including the query string so pagination,
            # account scope and time bounds cannot be altered in transit.
            verify_internal_request(
                secret, timestamp, nonce, request.method,
                request.raw_path, b"", signature,
            )
        except ValueError:
            raise web.HTTPUnauthorized(text="invalid_research_request") from None
        pool = request.app[pool_key]
        async with pool.acquire() as conn:
            async with conn.transaction():
                inserted = await conn.fetchval(
                    """INSERT INTO paper_internal_nonces(nonce,expires_at)
                       VALUES($1,now()+interval '2 minutes')
                       ON CONFLICT(nonce) DO NOTHING RETURNING nonce""",
                    nonce,
                )
                if inserted is None:
                    raise web.HTTPUnauthorized(text="research_request_replayed")
                if hash(nonce) % 64 == 0:
                    await conn.execute(
                        "DELETE FROM paper_internal_nonces WHERE expires_at < now()"
                    )

    async def health(request: web.Request) -> web.Response:
        await authenticate(request)
        pool = request.app[pool_key]
        async with slots:
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    await conn.fetchval("SELECT 1")
        return _response({
            "status": "ok", "service": "pumppilot-research-bridge",
            "schema_version": 1, "read_only": True,
            "chain_id": "solana-mainnet",
        })

    async def capabilities(request: web.Request) -> web.Response:
        await authenticate(request)
        return _response({
            "schema_version": 1,
            "read_only": True,
            "chain_id": "solana-mainnet",
            "account_scope": "explicit_allow_list",
            "available": [
                "health", "capabilities", "metrics",
                "opportunities", "trades", "data-quality",
            ],
            "not_yet_available": ["events", "latency", "experiments", "wallet-graph"],
            "mutation_endpoints": [],
            "execution_authority": False,
            "signing_authority": False,
            "live_authorization": False,
        })

    async def metrics(request: web.Request) -> web.Response:
        await authenticate(request)
        account_id = _account_id(request, allowed_accounts)
        start_ms, end_ms = _time_window(request)
        pool = request.app[pool_key]
        async with slots:
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    opportunities = await conn.fetchrow(
                        """SELECT count(*) AS total,
                                  count(*) FILTER (WHERE action IN ('EnterPaper','EnterPaperResearch')) AS enter_candidates,
                                  count(*) FILTER (WHERE action='Watch') AS watch,
                                  count(*) FILTER (WHERE action='Reject') AS rejected
                           FROM paper_strategy_observations
                           WHERE account_id=$1 AND observed_at_ms BETWEEN $2 AND $3""",
                        account_id, start_ms, end_ms,
                    )
                    positions = await conn.fetchrow(
                        """SELECT count(*) AS total,
                                  count(*) FILTER (WHERE status='open') AS open,
                                  count(*) FILTER (WHERE status='closed') AS closed,
                                  COALESCE(sum(realized_net_pnl_sol) FILTER (WHERE status='closed'),0)::text AS realized_net_pnl_sol
                           FROM paper_positions
                           WHERE account_id=$1
                             AND opened_at BETWEEN to_timestamp($2/1000.0)
                                               AND to_timestamp($3/1000.0)""",
                        account_id, start_ms, end_ms,
                    )
        return _response({
            "schema_version": 1, "chain_id": "solana-mainnet",
            "account_id": str(account_id), "from_ms": start_ms, "to_ms": end_ms,
            "opportunities": dict(opportunities), "positions": dict(positions),
            "pnl_semantics": "paper_ledger_realized_net_not_onchain_profit",
        })

    async def opportunities(request: web.Request) -> web.Response:
        await authenticate(request)
        account_id = _account_id(request, allowed_accounts)
        start_ms, end_ms = _time_window(request)
        limit = _page_limit(request)
        cursor = _decode_cursor(request.query.get("cursor", ""), 2)
        cursor_ms = None
        cursor_id = None
        if cursor:
            try:
                cursor_ms = int(cursor[0])
                cursor_id = str(cursor[1])
                if not cursor_id or len(cursor_id) > 128:
                    raise ValueError("invalid observation cursor id")
            except (ValueError, TypeError):
                raise web.HTTPBadRequest(text="invalid_cursor") from None
        pool = request.app[pool_key]
        async with slots:
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    rows = await conn.fetch(
                        """SELECT observation_id,mint,action,score,research_mode,
                                  stages_passed,stages_total,reasons,engine_version,observed_at_ms
                           FROM paper_strategy_observations
                           WHERE account_id=$1 AND observed_at_ms BETWEEN $2 AND $3
                             AND ($4::bigint IS NULL OR
                                  (observed_at_ms,observation_id)>($4,$5::text))
                           ORDER BY observed_at_ms,observation_id LIMIT $6""",
                        account_id, start_ms, end_ms, cursor_ms, cursor_id, limit + 1,
                    )
        has_more = len(rows) > limit
        rows = rows[:limit]
        items = [{
            "observation_id": str(row["observation_id"]),
            "mint": row["mint"], "action": row["action"], "score": row["score"],
            "research_mode": row["research_mode"],
            "stages_passed": row["stages_passed"], "stages_total": row["stages_total"],
            "reasons": row["reasons"], "engine_version": row["engine_version"],
            "observed_at_ms": row["observed_at_ms"],
        } for row in rows]
        next_cursor = _encode_cursor([rows[-1]["observed_at_ms"], str(rows[-1]["observation_id"])]) if has_more and rows else None
        return _response({
            "schema_version": 1, "chain_id": "solana-mainnet",
            "account_id": str(account_id), "items": items,
            "next_cursor": next_cursor, "has_more": has_more,
            "limit": limit, "evidence_payload_included": False,
        })

    async def trades(request: web.Request) -> web.Response:
        await authenticate(request)
        account_id = _account_id(request, allowed_accounts)
        start_ms, end_ms = _time_window(request)
        limit = _page_limit(request)
        cursor = _decode_cursor(request.query.get("cursor", ""), 2)
        cursor_time = None
        cursor_id = None
        if cursor:
            try:
                cursor_time = datetime.fromisoformat(str(cursor[0]))
                cursor_id = str(cursor[1])
                if not cursor_id or len(cursor_id) > 128:
                    raise ValueError()
            except ValueError:
                raise web.HTTPBadRequest(text="invalid_cursor") from None
        pool = request.app[pool_key]
        async with slots:
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    rows = await conn.fetch(
                        """SELECT p.position_id,p.mint,p.position_mode,p.status,
                                  p.opened_at,p.closed_at,p.realized_net_pnl_sol::text AS realized_net_pnl_sol,
                                  COALESCE(f.fill_count,0)::int AS fill_count,
                                  COALESCE(f.buy_fill_count,0)::int AS buy_fill_count,
                                  COALESCE(f.sell_fill_count,0)::int AS sell_fill_count,
                                  COALESCE(f.fees_sol,'0') AS fees_sol,
                                  COALESCE(f.sell_fill_pnl_sol,'0') AS sell_fill_pnl_sol
                           FROM paper_positions p
                           LEFT JOIN LATERAL (
                             SELECT count(*) AS fill_count,
                                    count(*) FILTER (WHERE side='buy') AS buy_fill_count,
                                    count(*) FILTER (WHERE side='sell') AS sell_fill_count,
                                    sum(fee_sol)::text AS fees_sol,
                                    sum(realized_net_pnl_sol) FILTER (WHERE side='sell')::text AS sell_fill_pnl_sol
                             FROM paper_fills WHERE position_id=p.position_id
                           ) f ON TRUE
                           WHERE p.account_id=$1
                             AND p.opened_at BETWEEN to_timestamp($2/1000.0) AND to_timestamp($3/1000.0)
                             AND ($4::timestamptz IS NULL OR (p.opened_at,p.position_id)>($4,$5::text))
                           ORDER BY p.opened_at,p.position_id LIMIT $6""",
                        account_id, start_ms, end_ms, cursor_time, cursor_id, limit + 1,
                    )
        has_more = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            pnl = Decimal(str(row["realized_net_pnl_sol"]))
            sell_pnl = Decimal(str(row["sell_fill_pnl_sol"] or "0"))
            delta = pnl - sell_pnl if row["status"] == "closed" else None
            items.append({
                "position_id": row["position_id"], "mint": row["mint"],
                "mode": row["position_mode"], "status": row["status"],
                "opened_at": row["opened_at"], "closed_at": row["closed_at"],
                "realized_net_pnl_sol": row["realized_net_pnl_sol"],
                "fill_count": row["fill_count"], "buy_fill_count": row["buy_fill_count"],
                "sell_fill_count": row["sell_fill_count"], "fees_sol": row["fees_sol"],
                "sell_fill_pnl_sol": row["sell_fill_pnl_sol"],
                "pnl_reconciliation_delta_sol": str(delta) if delta is not None else None,
                "pnl_reconciliation_valid": (
                    abs(delta) <= Decimal("0.000000000001") if delta is not None else None
                ),
            })
        next_cursor = _encode_cursor([rows[-1]["opened_at"].isoformat(), rows[-1]["position_id"]]) if has_more and rows else None
        return _response({
            "schema_version": 1, "chain_id": "solana-mainnet",
            "account_id": str(account_id), "items": items,
            "next_cursor": next_cursor, "has_more": has_more,
            "limit": limit, "pnl_semantics": "paper_ledger_not_onchain_fills",
        })

    async def data_quality(request: web.Request) -> web.Response:
        await authenticate(request)
        account_id = _account_id(request, allowed_accounts)
        pool = request.app[pool_key]
        async with slots:
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    rows = await conn.fetch(
                        """SELECT f.provider_id,f.connected,f.last_heartbeat_at,f.last_slot,
                                  (f.last_error IS NOT NULL) AS has_last_error,
                                  f.integrity_blocked,c.last_notification_at,c.latest_seen_slot,
                                  c.last_observed_slot,c.last_reconciled_slot
                           FROM collector_feeds f
                           LEFT JOIN collector_provider_checkpoints c USING(provider_id)
                           ORDER BY f.provider_id"""
                    )
        return _response({
            "schema_version": 1, "chain_id": "solana-mainnet",
            "account_id": str(account_id),
            "providers": [dict(row) for row in rows],
            "provider_rows_are_current_database_observations": True,
        })

    app.router.add_get("/research/v1/health", health, allow_head=False)
    app.router.add_get("/research/v1/capabilities", capabilities, allow_head=False)
    app.router.add_get("/research/v1/metrics", metrics, allow_head=False)
    app.router.add_get("/research/v1/opportunities", opportunities, allow_head=False)
    app.router.add_get("/research/v1/trades", trades, allow_head=False)
    app.router.add_get("/research/v1/data-quality", data_quality, allow_head=False)
