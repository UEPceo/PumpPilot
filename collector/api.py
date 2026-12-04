"""Authenticated read-only graph API and consented lab event relay."""
from __future__ import annotations

import asyncio
import json
import math
import os
import secrets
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
    IdempotencyConflict, PaperAccountUnavailable, freeze_paper_account, record_entry, record_exit,
)
from .paper_recovery import PaperLedgerCorruption, recover_account_snapshot

REFRESH_TTL_DAYS = 30
MAX_GRAPH_EDGES = 100
MAX_LAB_PAGE = 500
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
LAB_AUTH_RECHECK_SECONDS = 30
POOL_KEY = web.AppKey("pool", object)
JWT_SECRET_KEY = web.AppKey("jwt_secret", str)
INTERNAL_PAPER_SECRET_KEY = web.AppKey("internal_paper_secret", str)
GRAPH_STREAM_SLOTS_KEY = web.AppKey("graph_stream_slots", asyncio.Semaphore)


def _json_time(value):
    return value.isoformat() if value is not None else None


def _json_value(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return value
    return value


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
               WHERE f.enabled=TRUE ORDER BY f.provider_id"""
        )
        agreement = await conn.fetchrow(
            """WITH event_keys AS (
                 SELECT signature,event_index,program_id,COUNT(DISTINCT provider_id) AS providers
                 FROM collector_decoded_event_sources
                 WHERE received_at>=now()-interval '5 minutes'
                 GROUP BY signature,event_index,program_id
               )
               SELECT COUNT(*) AS observed_event_keys_5m,
                      COUNT(*) FILTER (WHERE providers>=2) AS dual_provider_event_keys_5m,
                      COUNT(*) FILTER (WHERE providers=1) AS single_provider_event_keys_5m,
                      CASE WHEN COUNT(*)=0 THEN NULL
                           ELSE COUNT(*) FILTER (WHERE providers>=2)*100.0/COUNT(*)
                      END AS agreement_coverage_pct
               FROM event_keys"""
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
    return web.json_response({
        "account_id": str(account["account_id"]) if account else None,
        "strategy_health_status": account["strategy_health_status"] if account else "unavailable",
        "strategy_health_reason": account["strategy_health_reason"] if account else None,
        "strategy_health_updated_at": _json_time(account["strategy_health_updated_at"]) if account else None,
        "entries_frozen": bool(account["entries_frozen"]) if account else True,
        "learning_calibration": learning_calibration,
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
                      q.execution_ready AS liquidity_execution_ready,q.observed_at AS liquidity_observed_at
               FROM wallet_graph_edges g
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes
                 WHERE curve_address=$1 OR curve_address=CASE
                   WHEN g.from_entity_id=$1 THEN g.to_entity_id ELSE g.from_entity_id END
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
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
                """SELECT edge_id,provider_id,signature,slot,event_index,observed_at,
                          received_at,confidence,note
                   FROM wallet_graph_evidence WHERE edge_id=ANY($1::bigint[])
                   ORDER BY observed_at DESC LIMIT 300""",
                edge_ids,
            )
    evidence_by_edge = {}
    for item in evidence:
        evidence_by_edge.setdefault(int(item["edge_id"]), []).append({
            "provider_id": item["provider_id"], "signature": item["signature"],
            "slot": item["slot"], "event_index": item["event_index"],
            "observed_at": _json_time(item["observed_at"]),
            "received_at": _json_time(item["received_at"]),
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
                "observed_at": _json_time(e["liquidity_observed_at"]),
            } if e["curve_address"] else None),
            "evidence": evidence_by_edge.get(int(e["id"]), []),
        } for e in edges],
        "stream_cursor": int(stream_cursor or 0),
        "confidence_semantics": "Observed instruction evidence strength, not beneficial ownership or a calibrated probability.",
        "scope": "one-hop neighborhood",
        "requested_by": claims["sub"],
    })



async def graph_stream(request: web.Request) -> web.StreamResponse:
    await authenticate(request, "graph:read")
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
                                 AND q.relation=s.relation AND q.instruction_name=s.instruction_name) AS provider_agreement_count
                       FROM collector_decoded_event_sources s
                       JOIN collector_decoded_events e
                         ON e.signature=s.signature AND e.event_index=s.event_index
                        AND e.program_id=s.program_id
                       WHERE s.id>$1
                       ORDER BY s.id LIMIT 100""",
                    cursor,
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
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT source_wallet,destination_wallet,asset_mint,amount_raw::text AS amount_raw,
                      decimals,transfer_kind,observed_at,evidence_status
               FROM collector_wallet_funding_links
               WHERE provider_agreement_count=2
                 AND observed_at >= now()-($1::int * interval '1 second')
                 AND observed_at <= now()
               ORDER BY observed_at DESC LIMIT 5000""",
            max_age_seconds,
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
        pair = await conn.fetchrow(
            """SELECT pair_address FROM (
                 SELECT s.pair_address,s.liquidity_usd,s.observed_at,
                        row_number() OVER (PARTITION BY s.pair_address
                          ORDER BY s.observed_at DESC) AS rn
                 FROM collector_market_snapshots s
                 WHERE s.token_mint=$1 AND s.target_is_base=TRUE
                   AND s.price_usd>0 AND s.liquidity_usd>0
                   AND s.observed_at >= now()-interval '30 minutes'
               ) latest
               WHERE rn=1
               ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC
               LIMIT 1""",
            mint,
        )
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
                 AND candle_opened_at + interval '60 seconds' <= now()
               ORDER BY candle_opened_at DESC LIMIT $3""",
            mint, pair["pair_address"], limit,
        )
    ordered = list(reversed(rows))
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
        feeds = await conn.fetch(
            """SELECT connected,integrity_blocked,last_heartbeat_at
               FROM collector_feeds WHERE enabled=TRUE"""
        )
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
                     AND s.program_id=e.program_id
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
            mint,
        )
        capital_flow = await conn.fetchrow(
            """WITH evidence AS (
                 SELECT f.*,COALESCE(src.provider_count,0) AS provider_count
                 FROM collector_capital_flow_events f
                 LEFT JOIN LATERAL (
                   SELECT COUNT(DISTINCT provider_id) AS provider_count
                   FROM collector_decoded_event_sources s
                   WHERE s.signature=f.signature AND s.event_index=f.event_index
                     AND s.program_id=f.program_id
                 ) src ON TRUE
                 WHERE f.token_mint=$1
                   AND f.observed_at >= now()-interval '5 minutes'
                   AND f.observed_at <= now()
               )
               SELECT
                 COUNT(*) FILTER (WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                                   AND provider_count=2) AS valid_events_5m,
                 COUNT(*) AS all_events_5m,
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
                 CASE WHEN COUNT(*)=0 THEN NULL
                      ELSE COUNT(*) FILTER (
                        WHERE attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact') AND provider_count=2
                      )*100.0/COUNT(*) END AS provider_coverage_pct
               FROM evidence""",
            mint,
        )
        flow_metrics = await conn.fetchrow(
            """WITH valid AS (
                 SELECT f.* FROM collector_capital_flow_events f
                 WHERE f.token_mint=$1 AND f.attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                   AND f.observed_at >= now()-interval '5 minutes' AND f.observed_at <= now()
                   AND (SELECT COUNT(DISTINCT s.provider_id) FROM collector_decoded_event_sources s
                        WHERE s.signature=f.signature AND s.event_index=f.event_index
                          AND s.program_id=f.program_id)=2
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
            , mint,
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
        and (now-row["last_heartbeat_at"]).total_seconds() <= 30
        for row in feeds
    )
    # Only quote-reconciled swap flow with two matching provider observations
    # is allowed to drive the supervisor's buyer/seller breadth measurements.
    latest_onchain_event = capital_flow["latest_valid_event_at"]
    previous_buyers = int(capital_flow["buyers_previous_30s"] or 0)
    current_buyers = int(capital_flow["buyers_30s"] or 0)
    current_sellers = int(capital_flow["sellers_30s"] or 0)
    valid_flow_events = int(capital_flow["valid_events_5m"] or 0)
    all_flow_events = int(capital_flow["all_events_5m"] or 0)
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
        and all_flow_events == valid_flow_events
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
                      COUNT(*) FILTER (WHERE provider_count>=2) AS provider_confirmed_evidence_count,
                      CASE WHEN COUNT(*)=0 THEN NULL
                           ELSE (100.0*COUNT(*) FILTER (WHERE provider_count>=2)/COUNT(*)) END
                        AS provider_agreement_coverage_pct
               FROM (
                 SELECT e.id,COUNT(DISTINCT s.provider_id) AS provider_count
                 FROM wallet_graph_evidence e
                 JOIN wallet_graph_edges g ON g.id=e.edge_id
                 LEFT JOIN collector_decoded_event_sources s
                   ON s.signature=e.signature AND s.event_index=e.event_index
                 WHERE g.from_entity_id=$1 OR g.to_entity_id=$1
                 GROUP BY e.id
               ) evidence""", mint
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
        "feed_healthy": len(feeds) == 2 and fresh_feeds == 2,
        "price_usd": current["price_usd"] if current else None,
        "previous_price_usd": previous["price_usd"] if previous else None,
        "liquidity_usd": current["liquidity_usd"] if current else None,
        "previous_liquidity_usd": previous["liquidity_usd"] if previous else None,
        "price_change_pct": price_change_pct,
        "liquidity_drop_pct": liquidity_drop_pct,
        "onchain_evidence_fresh": onchain_evidence_fresh,
        "onchain_event_count_5m": valid_flow_events,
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
                        AND s.program_id=f.program_id)=2
               GROUP BY f.token_mint,f.quote_mint,f.quote_decimals
               ORDER BY MAX(f.observed_at) DESC LIMIT 100""",
            wallet, window_seconds,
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
            mint, window_seconds,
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
                        AND s.program_id=f.program_id)=2
               GROUP BY f.actor_wallet,f.quote_mint,f.quote_decimals
               ORDER BY SUM(f.quote_amount_raw) DESC LIMIT 20""",
            mint, window_seconds,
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
            "excluded_event_count": int(row["excluded_events"] or 0),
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
            mint, window_minutes,
        )
        feeds = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at
               FROM collector_feeds WHERE enabled=TRUE ORDER BY provider_id"""
        )
    now = datetime.now(timezone.utc)
    feed_states = [{
        "provider_id": row["provider_id"],
        "connected": bool(row["connected"]),
        "integrity_blocked": bool(row["integrity_blocked"]),
        "heartbeat_age_seconds": (
            max(0, int((now - row["last_heartbeat_at"]).total_seconds()))
            if row["last_heartbeat_at"] is not None else None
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
            "configured_provider_count": len(feed_states),
            "fresh_connected_provider_count": healthy_feeds,
            "healthy_for_two_provider_observation": len(feed_states) == 2 and healthy_feeds == 2,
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


async def authenticate_internal_paper(request: web.Request, body: bytes) -> None:
    secret = request.app[INTERNAL_PAPER_SECRET_KEY]
    if len(secret.encode("utf-8")) < 32:
        raise web.HTTPServiceUnavailable(text="internal paper runtime is disabled")
    timestamp = request.headers.get("X-PumpPilot-Timestamp", "")
    nonce = request.headers.get("X-PumpPilot-Nonce", "")
    signature = request.headers.get("X-PumpPilot-Signature", "")
    try:
        verify_internal_request(
            secret, timestamp, nonce, request.method, request.path, body, signature,
        )
    except ValueError:
        raise web.HTTPUnauthorized(text="invalid internal paper request")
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
            await conn.execute(
                "DELETE FROM paper_internal_nonces WHERE expires_at < now()"
            )


async def _internal_json_body(request: web.Request) -> dict:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        value = json.loads(raw)
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid internal paper JSON")
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text="internal paper body must be an object")
    return value


def _required_object(body: dict, key: str) -> dict:
    value = body.get(key)
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text=f"{key} must be an object")
    return value


async def internal_strategy_observation(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    required = {"account_id", "observation_id", "mint", "decision", "evidence",
                "engine_version", "observed_at_ms"}
    if set(body) != required:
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
        if contains_sensitive_key(evidence):
            raise ValueError("sensitive_evidence_field_rejected")
        if len(json.dumps(evidence, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > 48 * 1024:
            raise ValueError("strategy_observation_evidence_too_large")
        expected = {"action", "score", "research_mode", "stages_passed", "stages_total", "reasons"}
        if set(decision) != expected:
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
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(text="invalid_internal_strategy_observation")

    pool = request.app[POOL_KEY]
    async with pool.acquire() as conn:
        async with conn.transaction():
            account = await conn.fetchval(
                "SELECT account_id FROM paper_accounts WHERE account_id=$1", account_id
            )
            if account is None:
                raise web.HTTPNotFound(text="paper_account_not_found")
            existing = await conn.fetchrow(
                """SELECT mint,action,score,research_mode,stages_passed,stages_total,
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
                    and existing["stages_passed"] == stages_passed and existing["stages_total"] == stages_total
                    and stored_reasons == reasons and stored_evidence == evidence
                    and existing["engine_version"] == engine_version
                )
                if not same:
                    raise web.HTTPConflict(text="strategy_observation_idempotency_conflict")
                return web.json_response({"persisted": True, "idempotent_replay": True})
            await conn.execute(
                """INSERT INTO paper_strategy_observations
                   (observation_id,account_id,mint,action,score,research_mode,
                    stages_passed,stages_total,reasons,evidence,engine_version,observed_at_ms)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11,$12)""",
                observation_id, account_id, mint, action, score, research_mode,
                stages_passed, stages_total, json.dumps(reasons), json.dumps(evidence),
                engine_version, observed_at_ms,
            )
    return web.json_response({"persisted": True, "idempotent_replay": False}, status=201)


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
                 AND observed_at>=now()-interval '45 seconds'""",
            mint,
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
        and not decimals["token_2022_extensions_present"]
    )
    if not classic_spl:
        raise web.HTTPConflict(text="position_exit_quote_transfer_fee_unverified")

    from .jupiter_route_quotes import fetch_order_quote
    timeout = ClientTimeout(total=10)
    # Measure quote age from before the provider request. This is conservative:
    # network latency is counted rather than incorrectly reporting every quote as age zero.
    quote_started_at = datetime.now(timezone.utc)
    try:
        async with ClientSession(timeout=timeout) as session:
            quote = await fetch_order_quote(session, mint, WRAPPED_SOL_MINT, str(token_amount_raw))
    except Exception as exc:
        raise web.HTTPBadGateway(text=f"position_exit_quote_unavailable:{type(exc).__name__}") from exc
    quote_age_ms = max(0, int((datetime.now(timezone.utc) - quote_started_at).total_seconds() * 1000))
    if quote_age_ms > 3_000:
        raise web.HTTPConflict(text="position_exit_quote_stale")
    fee_keys = ("signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports")
    fees_complete = all(quote.get(key) is not None for key in fee_keys)
    if not fees_complete:
        raise web.HTTPConflict(text="position_exit_quote_network_fees_incomplete")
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
        },
        "network_fees_complete": True,
        "quote_only": True,
        "transaction_built": False,
        "simulated": False,
        "execution_ready": False,
        "indicative_only": True,
    })

async def internal_paper_round_trip_quote(request: web.Request) -> web.Response:
    """Return one fresh exact-notional Jupiter quote and dual-provider mint metadata."""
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
    if expected_size <= 0 or not 1 <= max_age <= 30:
        raise web.HTTPBadRequest(text="quote_size_positive_and_age_1_to_30_required")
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
               WHERE mint=$1 AND quote_size_lamports=$2 AND observed_at<=now()
               ORDER BY observed_at DESC,quote_id DESC LIMIT 1""",
            mint, expected_size,
        )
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
                 AND observed_at>=now()-interval '45 seconds'""",
            mint,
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
    transfer_fee_verified = bool(
        row is not None
        and row["transfer_fee_complete"]
        and decimals_verified
        and decimals is not None
        and decimals["owner_program"] == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        and not decimals["token_2022_extensions_present"]
    )
    if row is None:
        raise web.HTTPNotFound(text="exact_size_round_trip_quote_not_found")
    if row["age_ms"] > max_age * 1000:
        raise web.HTTPConflict(text="round_trip_quote_stale")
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
            **(row["buy_network_fees"] or {}),
        },
        "sell": {
            "in_amount": row["sell_in_amount_raw"], "out_amount": row["sell_out_amount_raw"],
            "router": row["sell_router"],
            "price_impact_pct": row["sell_price_impact_pct"],
            **(row["sell_network_fees"] or {}),
        },
        "quote_only": bool(row["quote_only"]),
        "transaction_built": bool(row["transaction_built"]),
        "simulated": bool(row["simulated"]),
        "network_fees_complete": bool(row["network_fees_complete"]),
        "transfer_fee_complete": transfer_fee_verified,
        "execution_ready": bool(row["execution_ready"]),
        "missing": row["missing"],
        "indicative_only": True,
        "token_decimals": int(decimals["min_decimals"]) if decimals_verified else None,
        "token_decimals_verified": decimals_verified,
        "token_2022_extensions_present": (
            bool(decimals["token_2022_extensions_present"]) if decimals is not None else None
        ),
    })


async def internal_paper_entry(request: web.Request) -> web.Response:
    body = await _internal_json_body(request)
    async with request.app[POOL_KEY].acquire() as conn:
        calibration = await _runtime_calibration_status(conn)
    if not calibration.get("ready", False):
        return web.json_response(
            {"error":"learning_calibration_locked",
             "remaining_seconds":calibration.get("remaining_seconds"),
             "blocking_reasons":calibration.get("blocking_reasons",
                 ["awaiting_first_app_open"])},
            status=409,
        )
    required = {"account_id", "decision", "evidence", "request", "fill",
                "position", "engine_version"}
    if not required.issubset(body) or set(body) - (required | {"observed_at"}):
        raise web.HTTPBadRequest(text="invalid internal paper entry fields")
    try:
        account_id = uuid.UUID(body["account_id"])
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
                "SELECT account_id,status FROM paper_positions WHERE position_id=$1 FOR UPDATE", position_id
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
                return web.json_response({"persisted": True, "idempotent_replay": True})
            await conn.execute(
                "INSERT INTO paper_position_directives(directive_id,account_id,position_id,action,basis_points,reason) VALUES($1,$2,$3,$4,$5,$6)",
                directive_id, account_id, position_id, action, basis_points, reason,
            )
            if action == "freeze_new_entries":
                await conn.execute("UPDATE paper_accounts SET paused=TRUE,entries_frozen=TRUE WHERE account_id=$1", account_id)
            elif action == "pause_strategy":
                await conn.execute("UPDATE paper_accounts SET paused=TRUE,entries_frozen=TRUE WHERE account_id=$1", account_id)
            elif action == "reduce_exposure":
                await conn.execute("UPDATE paper_positions SET requested_reduction_bps=GREATEST(requested_reduction_bps,$2),version=version+1,updated_at=now() WHERE position_id=$1", position_id, basis_points)
            elif action == "exit_review":
                await conn.execute("UPDATE paper_positions SET exit_review_required=TRUE,version=version+1,updated_at=now() WHERE position_id=$1", position_id)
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
    return web.json_response({"frozen": True, "paused": True})


async def internal_paper_edge_history(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        account_id = uuid.UUID(request.match_info["account_id"])
        offset = int(request.query.get("offset", "0"))
        limit = int(request.query.get("limit", "500"))
        if offset < 0 or not 1 <= limit <= 1000:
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
        rows = await conn.fetch(
            """SELECT o.outcome_id,o.position_id,o.regime,o.setup,o.net_return_fraction,o.indicator_features,
                      s.profit_score,s.grade AS profit_grade,
                      (EXTRACT(EPOCH FROM o.closed_at)*1000)::BIGINT AS closed_at_ms
               FROM paper_edge_outcomes o
               LEFT JOIN paper_trade_scores s ON s.position_id=o.position_id
               WHERE o.account_id=$1
               ORDER BY outcome_id
               OFFSET $2 LIMIT $3""",
            account_id, offset, limit,
        )
        total = await conn.fetchval(
            "SELECT count(*) FROM paper_edge_outcomes WHERE account_id=$1", account_id
        )
    return web.json_response({
        "reconciliation": "passed",
        "source": "postgresql_reconciled_paper_edge_outcomes",
        "offset": offset,
        "limit": limit,
        "total": total,
        "has_more": offset + len(rows) < total,
        "outcomes": [{
            "outcome_id": row["outcome_id"],
            "position_id": row["position_id"],
            "regime": row["regime"],
            "setup": row["setup"],
            "net_return_fraction": str(row["net_return_fraction"]),
            "profit_score": row["profit_score"],
            "profit_grade": row["profit_grade"],
            "closed_at_ms": row["closed_at_ms"],
            "indicator_features": (json.loads(row["indicator_features"])
                if isinstance(row["indicator_features"], str) else row["indicator_features"]),
        } for row in rows],
    })



async def _runtime_calibration_status(conn, *, start_if_missing: bool = False) -> dict:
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
    counts = await conn.fetchrow(
        """SELECT
             (SELECT count(*) FROM collector_decoded_events WHERE observed_at >= $1) AS decoded_events,
             (SELECT count(DISTINCT edge_id) FROM wallet_graph_evidence WHERE observed_at >= $1) AS graph_edges,
             (SELECT count(*) FROM pumpfun_curve_quotes WHERE observed_at >= $1) AS curve_quotes,
             (SELECT count(*) FROM collector_market_snapshots WHERE observed_at >= $1) AS market_snapshots""",
        config["started_at"],
    )
    feeds = await conn.fetchrow(
        """SELECT count(*) FILTER (WHERE connected AND NOT integrity_blocked
                    AND last_heartbeat_at >= now()-interval '30 seconds') AS healthy
           FROM collector_feeds WHERE enabled=TRUE"""
    )
    elapsed = max(0, int((datetime.now(timezone.utc)-config["started_at"]).total_seconds()))
    remaining = max(0, int(config["min_duration_seconds"])-elapsed)
    if config["completed_at"] is not None:
        return {
            "started": True, "ready": True,
            "started_at": _json_time(config["started_at"]),
            "elapsed_seconds": elapsed, "remaining_seconds": 0,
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
            "checks": {"duration": True, "decoded_events": True, "graph_edges": True,
                       "curve_quotes": True, "market_snapshots": True, "dual_feeds_healthy": True},
            "blocking_reasons": [], "healthy_solana_providers": int(feeds["healthy"] or 0),
        }
    checks = {
        "duration": remaining == 0,
        "decoded_events": int(counts["decoded_events"]) >= int(config["required_decoded_events"]),
        "graph_edges": int(counts["graph_edges"]) >= int(config["required_graph_edges"]),
        "curve_quotes": int(counts["curve_quotes"]) >= int(config["required_curve_quotes"]),
        "market_snapshots": int(counts["market_snapshots"]) >= int(config["required_market_snapshots"]),
        "dual_feeds_healthy": int(feeds["healthy"] or 0) >= 2,
    }
    ready = all(checks.values())
    if ready and config["completed_at"] is None:
        await conn.execute(
            """UPDATE runtime_learning_calibration SET completed_at=now(),
                      last_evaluated_at=now() WHERE id=1 AND completed_at IS NULL"""
        )
    else:
        await conn.execute(
            "UPDATE runtime_learning_calibration SET last_evaluated_at=now() WHERE id=1"
        )
    reasons = [name for name, passed in checks.items() if not passed]
    return {
        "started": True, "ready": ready,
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
        "healthy_solana_providers": int(feeds["healthy"] or 0),
    }


async def runtime_first_open(request: web.Request) -> web.Response:
    await authenticate(request, "strategy:read")
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn, start_if_missing=True)
    return web.json_response(status)


async def internal_runtime_calibration_status(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    async with request.app[POOL_KEY].acquire() as conn:
        status = await _runtime_calibration_status(conn)
    return web.json_response(status)

async def internal_strategy_input_evidence(request: web.Request) -> web.Response:
    """Versioned, HMAC-authenticated evidence envelope. Partial observations stay partial."""
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    mint = request.match_info.get("mint", "")
    if not 32 <= len(mint) <= 44 or any(
        char not in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        for char in mint
    ):
        raise web.HTTPBadRequest(text="mint must be a base58 public key")

    async with request.app[POOL_KEY].acquire() as conn:
        launch = await conn.fetchrow(
            """SELECT creator,created_at,created_slot,decoder_version,completeness
               FROM token_launches WHERE mint=$1""", mint,
        )
        market = await conn.fetchrow(
            """SELECT pair_address,target_is_base,quote_token_address,price_native::text,
                      liquidity_quote::text,price_usd::text,liquidity_usd::text,
                      volume_m5_usd::text,volume_h1_usd::text,
                      buys_m5,sells_m5,observed_at,source
               FROM collector_market_snapshots
               WHERE token_mint=$1 AND target_is_base=TRUE
                 AND observed_at <= now()
               ORDER BY (
                   quote_token_address='So11111111111111111111111111111111111111112'
                   AND price_native IS NOT NULL AND liquidity_quote IS NOT NULL
                   AND observed_at >= now()-interval '75 seconds'
               ) DESC, observed_at DESC,snapshot_id DESC LIMIT 1""", mint,
        )
        checkpoint = await conn.fetchrow(
            """SELECT checkpoint_name,captured_at,drift_ms,slot,liquidity_quote::text,
                      market_cap_quote::text,unique_buyers,unique_sellers,
                      creator_sold_supply_pct::text,related_wallet_sold_supply_pct::text,
                      top1_holder_pct::text,top5_holder_pct::text,top10_holder_pct::text,
                      sell_quote_available,sell_quote_age_ms,sell_price_impact_pct::text,
                      sell_depth_to_position_ratio::text,feed_coverage,completeness
               FROM launch_checkpoints WHERE mint=$1
               ORDER BY captured_at DESC LIMIT 1""", mint,
        )
        graph = await conn.fetchrow(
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
                        COUNT(*) FILTER (WHERE provider_count>=2) AS provider_confirmed_evidence_count,
                        CASE WHEN COUNT(*)=0 THEN 0
                             ELSE COUNT(*) FILTER (WHERE provider_count>=2)*100.0/COUNT(*) END
                          AS provider_agreement_coverage_pct
                 FROM (
                   SELECT e.id,COUNT(DISTINCT s.provider_id) AS provider_count
                   FROM wallet_graph_evidence e
                   JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                   LEFT JOIN collector_decoded_event_sources s
                     ON s.signature=e.signature AND s.event_index=e.event_index
                   WHERE ge.from_entity_id=$1 OR ge.to_entity_id=$1
                   GROUP BY e.id
                 ) verified
               )
               SELECT graph.*,evidence.evidence_count,evidence.provider_confirmed_evidence_count,
                      evidence.provider_agreement_coverage_pct
               FROM graph CROSS JOIN evidence""", mint,
        )
        candles = await conn.fetch(
            """SELECT candle_opened_at,open_usd::text,high_usd::text,
                      low_usd::text,close_usd::text,volume_usd::text,
                      fetched_at,provider,pair_address
               FROM collector_ohlcv_candles
               WHERE token_mint=$1 AND timeframe_seconds=60
                 AND candle_opened_at + interval '60 seconds' <= now()
               ORDER BY candle_opened_at DESC LIMIT 120""", mint,
        )
        authority_rows = await conn.fetch(
            """SELECT provider_id,slot,observed_at,owner_program,mint_authority,
                      freeze_authority,supply_raw::text,decimals,initialized,
                      token_2022_extensions_present
               FROM collector_mint_authority_observations
               WHERE mint=$1 ORDER BY observed_at DESC LIMIT 2""", mint,
        )
        holder_rows = await conn.fetch(
            """SELECT provider_id,slot,observed_at,owner_program,supply_raw::text,
                      account_count,top10_account_balance_pct::text,mapped_owner_count,
                      mapped_account_count,owner_mapping_coverage_pct::text,accounts
               FROM collector_holder_sample_observations
               WHERE mint=$1 ORDER BY observed_at DESC LIMIT 2""", mint,
        )
        paper_account = await conn.fetchrow(
            """SELECT account_id FROM paper_accounts ORDER BY created_at DESC LIMIT 1"""
        )
        route_quote = await conn.fetchrow(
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
               WHERE mint=$1 ORDER BY observed_at DESC,quote_id DESC LIMIT 1""", mint,
        )
        feed_rows = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at
               FROM collector_feeds
               WHERE enabled=TRUE
                 AND provider_id IN (
                   SELECT DISTINCT provider_id FROM collector_decoded_event_sources
                   WHERE mint=$1
                 )
               ORDER BY provider_id""",
            mint,
        )
        launch_flow = await conn.fetchrow(
            """SELECT
                 COUNT(*) AS reconciled_events_5m,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE direction='inflow_to_token'
                     AND observed_at >= now()-interval '30 seconds'
                 ) AS organic_buyers_30s,
                 COUNT(DISTINCT actor_wallet) FILTER (
                   WHERE direction='inflow_to_token'
                 ) AS unique_buyers_5m,
                 BOOL_OR(
                   direction='outflow_from_token' AND actor_wallet=$2
                   AND observed_at >= now()-interval '60 seconds'
                 ) AS creator_sold_60s,
                 MAX(observed_at) AS latest_observed_at
               FROM collector_capital_flow_events f
               WHERE token_mint=$1
                 AND attribution_status IN ('single_swap_quote_reconciled','single_swap_instruction_quote_exact')
                 AND observed_at >= now()-interval '5 minutes'
                 AND observed_at <= now()
                 AND (SELECT COUNT(DISTINCT provider_id)
                      FROM collector_decoded_event_sources s
                      WHERE s.signature=f.signature AND s.event_index=f.event_index
                        AND s.program_id=f.program_id)=2""",
            mint, launch["creator"] if launch else None,
        )


    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    healthy_feeds = [
        row for row in feed_rows
        if bool(row["connected"]) and not bool(row["integrity_blocked"])
        and row["last_heartbeat_at"] is not None
        and 0 <= (now - row["last_heartbeat_at"]).total_seconds() <= 30
    ]
    feed_healthy = len(feed_rows) == 2 and len(healthy_feeds) == 2
    feed_observed_at = (
        min(row["last_heartbeat_at"] for row in feed_rows if row["last_heartbeat_at"] is not None)
        if feed_rows and all(row["last_heartbeat_at"] is not None for row in feed_rows) else None
    )
    components = {}
    holder_data = None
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

    if len(holder_rows) == 2 and holder_rows[0]["provider_id"] != holder_rows[1]["provider_id"]:
        first_holder, second_holder = holder_rows
        holder_agreement = (
            first_holder["owner_program"] == second_holder["owner_program"]
            and first_holder["supply_raw"] == second_holder["supply_raw"]
            and first_holder["accounts"] == second_holder["accounts"]
        )
        holder_slot_spread = abs(int(first_holder["slot"]) - int(second_holder["slot"]))
        holder_fresh = all(0 <= (now - row["observed_at"]).total_seconds() <= 120 for row in holder_rows)
        if holder_agreement and holder_slot_spread <= 32 and holder_fresh:
            holder_data = {
                "provider_ids": [first_holder["provider_id"], second_holder["provider_id"]],
                "provider_agreement_count": 2, "slot_spread": holder_slot_spread,
                "account_count": int(first_holder["account_count"]),
                "top10_account_balance_pct": first_holder["top10_account_balance_pct"],
                "mapped_owner_count": int(first_holder["mapped_owner_count"]),
                "mapped_account_count": int(first_holder["mapped_account_count"]),
                "owner_mapping_coverage_pct": first_holder["owner_mapping_coverage_pct"],
                "sample_scope": "top_20_token_accounts_only_not_complete_holder_distribution",
                "accounts": first_holder["accounts"],
            }
    if authority_data is not None:
        authority_data["top10_account_balance_pct"] = holder_data["top10_account_balance_pct"] if holder_data else None
        authority_data["holder_sample"] = holder_data
        authority_data["ownership_distribution_status"] = (
            "partial_top20_token_account_sample" if holder_data else "missing"
        )

    account_risk_data = None
    account_risk_missing_reason = "no_paper_account_available"
    if paper_account is not None:
        try:
            recovered_account = await recover_account_snapshot(
                request.app[POOL_KEY], paper_account["account_id"],
            )
            account_risk_data = {
                "account_id": recovered_account["account"]["account_id"],
                "account_mode": recovered_account["account"]["account_mode"],
                "paused": recovered_account["account"]["paused"],
                "entries_frozen": recovered_account["account"]["entries_frozen"],
                "reconciliation": recovered_account["reconciliation"],
                "source": recovered_account["source"],
                **recovered_account["risk"],
                "snapshot_scope": "fictitious_paper_account_only",
            }
            account_risk_missing_reason = "mark_to_market_and_executable_exit_quote_unavailable"
        except (PaperLedgerCorruption, PaperAccountUnavailable):
            account_risk_missing_reason = "paper_ledger_recovery_or_reconciliation_failed"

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
                "top10_holder_pct": None,
                "top10_account_balance_pct": authority_data["top10_account_balance_pct"] if authority_data else None,
                "holder_sample_scope": authority_data["ownership_distribution_status"] if authority_data else "missing",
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
        observed_ms = int(graph["latest_event_at"].timestamp() * 1000) if graph["latest_event_at"] else None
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
                "latest_event_age_ms": max(0, now_ms - observed_ms) if observed_ms else None,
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
        launch_observed = checkpoint["captured_at"] if checkpoint else (launch["created_at"] if launch else None)
        component_times = [value for value in (launch_observed, feed_observed_at) if value is not None]
        observed_ms = int(min(component_times).timestamp() * 1000) if component_times else None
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
                "organic_buyers_30s": int(launch_flow["organic_buyers_30s"] or 0) if feed_healthy else None,
                "unique_buyers_5m": int(launch_flow["unique_buyers_5m"] or 0) if feed_healthy else None,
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
    ordered_candles = list(reversed(candles))[-300:]
    candle_latest_ms = (
        int(ordered_candles[-1]["candle_opened_at"].timestamp() * 1000)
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
    candle_fetches_fresh = all(
        0 <= (now - row["fetched_at"]).total_seconds() <= 120
        for row in ordered_candles
    )
    candle_history_complete = (
        len(ordered_candles) >= 35 and all(gap == 60 for gap in candle_gaps)
        and candle_provider_consistent and candle_fetches_fresh
    )
    components["ohlcv_history"] = {
        "status": "available" if candle_history_complete else "partial",
        "source": "collector_ohlcv_candles",
        "observed_at_ms": candle_latest_ms,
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

    # Jupiter /order without a taker provides a current size-specific route quote,
    # not a signed/simulated transaction or a guaranteed fill.
    quote_age_ms = (
        max(0, int((now - route_quote["observed_at"]).total_seconds() * 1000))
        if route_quote is not None else None
    )
    quote_is_fresh = route_quote is not None and quote_age_ms <= 120_000
    execution_data = None
    if quote_is_fresh:
        execution_data = {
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
    components["execution_readiness"] = {
        "status": "partial" if execution_data is not None else "missing",
        "source": "jupiter_swap_v2_order" if execution_data is not None else None,
        "observed_at_ms": int(route_quote["observed_at"].timestamp() * 1000) if execution_data is not None else None,
        "field_path": "execution_readiness",
        "data": execution_data,
        "missing_reason": (
            "transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None and execution_data["network_fees_complete"]
            else "network_fee_transfer_fee_simulation_and_landing_incomplete"
            if execution_data is not None
            else "no_fresh_size_specific_buy_sell_route_quote"
        ),
    }
    components["account_risk_snapshot"] = {
        "status": "partial" if account_risk_data is not None else "missing",
        "source": "postgresql_paper_fill_ledger" if account_risk_data is not None else None,
        "observed_at_ms": now_ms if account_risk_data is not None else None,
        "field_path": "account_risk_snapshot",
        "data": account_risk_data,
        "missing_reason": account_risk_missing_reason,
    }

    return web.json_response({
        "schema_version": 1,
        "mint": mint,
        "generated_at_ms": now_ms,
        "components": components,
        "entry_authorization_supported": False,
        "decision": "WATCH_ONLY_UNTIL_ALL_TYPED_COMPONENTS_AND_PROVENANCE_VALIDATE",
        "limitations": {
            "displayed_liquidity_is_not_executable_depth": True,
            "bonding_curve_quote_is_not_a_size_specific_sell_quote": True,
            "partial_launch_checkpoint_is_not_complete_behaviour": True,
            "absent_values_are_null_not_defaults": True,
        },
    })


async def internal_candidate_queue(request: web.Request) -> web.Response:
    raw = await request.read()
    await authenticate_internal_paper(request, raw)
    try:
        limit = max(1, min(int(request.query.get("limit", "50")), 200))
    except (ValueError, TypeError):
        raise web.HTTPBadRequest(text="invalid_candidate_queue_limit")
    async with request.app[POOL_KEY].acquire() as conn:
        rows = await conn.fetch(
            """SELECT c.mint,c.candidate_state,c.preselection_score,c.dual_provider_flow_events,
                      c.unique_buyers_5m,c.unique_sellers_5m,c.candles_1m_count,
                      c.market_data_age_ms,c.missing_evidence,
                      jsonb_set(c.readiness_evidence,'{onchain_graph}',
                        jsonb_build_object(
                          'edge_count',g.edge_count,
                          'connected_wallets',g.connected_wallets,
                          'event_count',g.event_count,
                          'evidence_count',g.evidence_count,
                          'relation_types',g.relation_types,
                          'latest_event_age_ms',CASE WHEN g.latest_event_at IS NULL THEN NULL
                            ELSE GREATEST(0,(EXTRACT(EPOCH FROM (now()-g.latest_event_at))*1000)::BIGINT) END,
                          'scope','direct_wallet_token_edges_only',
                          'confidence_semantics','observed instruction evidence, not beneficial ownership'
                        ),TRUE) AS readiness_evidence,
                      c.strategy_input_ready,c.entry_authorized,
                      (EXTRACT(EPOCH FROM c.last_seen_at)*1000)::BIGINT AS last_seen_at_ms,
                      q.curve_address,q.slot AS curve_slot,q.quote_size_lamports,
                      q.buy_tokens_raw_gross::text AS buy_tokens_raw_gross,
                      q.sell_quote_lamports_gross::text AS sell_quote_lamports_gross,
                      q.buy_impact_pct_gross::text AS buy_impact_pct_gross,
                      q.sell_impact_pct_gross::text AS sell_impact_pct_gross,
                      q.provider_quorum AS curve_provider_quorum,
                      q.fee_schedule_complete,q.execution_ready AS curve_execution_ready,
                      (EXTRACT(EPOCH FROM q.observed_at)*1000)::BIGINT AS curve_observed_at_ms
               FROM paper_candidate_queue c
               LEFT JOIN LATERAL (
                 SELECT * FROM pumpfun_curve_quotes WHERE mint=c.mint
                 ORDER BY observed_at DESC,quote_id DESC LIMIT 1
               ) q ON TRUE
               LEFT JOIN LATERAL (
                 SELECT COUNT(*) AS edge_count,
                        COUNT(DISTINCT CASE WHEN from_entity_id=c.mint THEN to_entity_id
                                            ELSE from_entity_id END) AS connected_wallets,
                        COALESCE(SUM(event_count),0) AS event_count,
                        COUNT(DISTINCT relation) AS relation_types,
                        MAX(last_seen_at) AS latest_event_at,
                        (SELECT COUNT(*) FROM wallet_graph_evidence e
                         JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                         WHERE ge.from_entity_id=c.mint OR ge.to_entity_id=c.mint) AS evidence_count
                 FROM wallet_graph_edges
                 WHERE from_entity_id=c.mint OR to_entity_id=c.mint
               ) g ON TRUE
               WHERE c.candidate_state<>'expired'
               ORDER BY c.preselection_score DESC,c.last_seen_at DESC LIMIT $1""",
            limit,
        )
        counts = await conn.fetchrow(
            """SELECT count(*) FILTER (WHERE candidate_state='awaiting_evidence') AS awaiting_evidence,
                      count(*) FILTER (WHERE candidate_state='awaiting_engine_input') AS awaiting_engine_input,
                      count(*) FILTER (WHERE candidate_state='blocked') AS blocked
               FROM paper_candidate_queue WHERE candidate_state<>'expired'"""
        )
    return web.json_response({
        "source": "collector_autonomous_candidate_preselection",
        "entry_authorization_supported": False,
        "counts": dict(counts),
        "candidates": [{
            "mint": row["mint"], "state": row["candidate_state"],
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
            } if row["curve_address"] else None),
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
                 ORDER BY max(reconciled_at) ASC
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


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients."""
    body = await _internal_json_body(request)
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
    account_id = os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip()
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
    """Read-only journal/RPC recovery; it never broadcasts or signs."""
    body = await _internal_json_body(request)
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


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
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
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    app = create_app(pool, jwt_secret, internal_paper_secret)

    async def close_pool(_app):
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(
        runner, host=os.getenv("COLLECTOR_API_HOST", "0.0.0.0"),
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
, '') AS round_trip_id,
                        MIN(reconciled_at) AS ready_at
                 FROM paper_local_executions
                 WHERE cluster='localnet' AND status='reconciled'
                   AND request_evidence->>'paper_account_id'=$1::text
                   AND signature IS NOT NULL AND reconciled_at IS NOT NULL
                 GROUP BY regexp_replace(idempotency_key, ':(buy|sell)
    items = []
    for row in rows:
        final_evidence = row["final_evidence"]
        request_evidence = row["request_evidence"]
        if isinstance(final_evidence, str):
            final_evidence = json.loads(final_evidence)
        if isinstance(request_evidence, str):
            request_evidence = json.loads(request_evidence)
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


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients."""
    body = await _internal_json_body(request)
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
    account_id = os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip()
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
    """Read-only journal/RPC recovery; it never broadcasts or signs."""
    body = await _internal_json_body(request)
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


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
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
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    app = create_app(pool, jwt_secret, internal_paper_secret)

    async def close_pool(_app):
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(
        runner, host=os.getenv("COLLECTOR_API_HOST", "0.0.0.0"),
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
, '')
                 HAVING COUNT(*) FILTER (WHERE leg='buy')=1
                    AND COUNT(*) FILTER (WHERE leg='sell')=1
               ), pending AS (
                 SELECT ready.round_trip_id, ready.ready_at
                 FROM ready
                 WHERE NOT EXISTS (
                   SELECT 1
                   FROM paper_order_requests buy_request
                   JOIN paper_order_requests sell_request
                     ON sell_request.account_id=buy_request.account_id
                   WHERE buy_request.account_id=$1
                     AND buy_request.idempotency_key=ready.round_trip_id || ':buy'
                     AND sell_request.idempotency_key=ready.round_trip_id || ':sell'
                     AND buy_request.status='filled' AND sell_request.status='filled'
                 )
                 ORDER BY ready.ready_at ASC
                 LIMIT $2
               )
               SELECT e.execution_id::text AS execution_id,e.idempotency_key,e.mint,e.quote_mint,
                      e.leg,e.status,e.signature,e.final_evidence,e.request_evidence
               FROM paper_local_executions e
               JOIN pending p
                 ON regexp_replace(e.idempotency_key, ':(buy|sell)
    items = []
    for row in rows:
        final_evidence = row["final_evidence"]
        request_evidence = row["request_evidence"]
        if isinstance(final_evidence, str):
            final_evidence = json.loads(final_evidence)
        if isinstance(request_evidence, str):
            request_evidence = json.loads(request_evidence)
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


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients."""
    body = await _internal_json_body(request)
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
    account_id = os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip()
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
    """Read-only journal/RPC recovery; it never broadcasts or signs."""
    body = await _internal_json_body(request)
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


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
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
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    app = create_app(pool, jwt_secret, internal_paper_secret)

    async def close_pool(_app):
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(
        runner, host=os.getenv("COLLECTOR_API_HOST", "0.0.0.0"),
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
, '')=p.round_trip_id
               WHERE e.cluster='localnet' AND e.status='reconciled'
                 AND e.request_evidence->>'paper_account_id'=$1::text
                 AND e.signature IS NOT NULL AND e.reconciled_at IS NOT NULL
               ORDER BY p.ready_at,e.leg""",
            account_id, limit,
        )
    items = []
    for row in rows:
        final_evidence = row["final_evidence"]
        request_evidence = row["request_evidence"]
        if isinstance(final_evidence, str):
            final_evidence = json.loads(final_evidence)
        if isinstance(request_evidence, str):
            request_evidence = json.loads(request_evidence)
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


async def internal_devnet_orca_swap(request: web.Request) -> web.Response:
    """HMAC-authenticated server-only Devnet Orca runner; never callable by Android clients."""
    body = await _internal_json_body(request)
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
    account_id = os.getenv("TURNKEY_PAPER_ACCOUNT_ID", "").strip()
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
    """Read-only journal/RPC recovery; it never broadcasts or signs."""
    body = await _internal_json_body(request)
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


def create_app(
    pool: asyncpg.Pool, jwt_secret: str, internal_paper_secret: str = "",
) -> web.Application:
    if len(jwt_secret.encode("utf-8")) < 32:
        raise ValueError("PUMPPILOT_JWT_SECRET must contain at least 32 bytes")
    app = web.Application(client_max_size=64 * 1024)
    app[POOL_KEY] = pool
    app[JWT_SECRET_KEY] = jwt_secret
    app[INTERNAL_PAPER_SECRET_KEY] = internal_paper_secret
    app[GRAPH_STREAM_SLOTS_KEY] = asyncio.Semaphore(50)
    app.router.add_get("/health", health)
    app.router.add_get("/v1/strategy/telemetry", strategy_telemetry)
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
    app.router.add_get("/internal/v1/market/{mint}/paper-position-exit-quote", internal_paper_position_exit_quote)
    app.router.add_get("/v1/graph/stream", graph_stream)
    app.router.add_post("/internal/v1/devnet/orca/swap", internal_devnet_orca_swap)
    app.router.add_post("/internal/v1/devnet/orca/executions/{execution_id}/recover", internal_devnet_orca_recover)
    app.router.add_post("/internal/v1/paper/observation", internal_strategy_observation)
    app.router.add_post("/internal/v1/paper/entry", internal_paper_entry)
    app.router.add_post("/internal/v1/paper/exit", internal_paper_exit)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/snapshot", internal_paper_account_snapshot)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/edge-history", internal_paper_edge_history)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/trade-scores", internal_paper_trade_scores)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/strategy-health", internal_strategy_health)
    app.router.add_get("/internal/v1/candidates/queue", internal_candidate_queue)
    app.router.add_get("/internal/v1/paper/local-executions/reconciled", internal_local_execution_evidence)
    app.router.add_post("/internal/v1/paper/position-directive", internal_paper_position_directive)
    app.router.add_get("/internal/v1/paper/accounts/{account_id}/positions/{position_id}/controller-state", internal_paper_controller_state)
    app.router.add_post("/internal/v1/paper/controller-state", internal_paper_controller_state_update)
    app.router.add_post("/internal/v1/paper/freeze", internal_paper_freeze)
    app.router.add_post("/v1/lab/sessions", create_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/events", list_lab_events)
    app.router.add_post("/v1/lab/sessions/{session_id}/end", end_lab_session)
    app.router.add_get("/v1/lab/sessions/{session_id}/ws", lab_events_socket)
    return app


async def main() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    jwt_secret = os.getenv("PUMPPILOT_JWT_SECRET", "")
    internal_paper_secret = os.getenv("PUMPPILOT_INTERNAL_PAPER_SECRET", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=15)
    app = create_app(pool, jwt_secret, internal_paper_secret)

    async def close_pool(_app):
        await pool.close()

    app.on_cleanup.append(close_pool)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(
        runner, host=os.getenv("COLLECTOR_API_HOST", "0.0.0.0"),
        port=int(os.getenv("COLLECTOR_API_PORT", "8080")),
    )
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
