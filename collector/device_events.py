"""Durable, validated operational events for paired PumpPilot devices.

The monitor remains the source of truth. This module only persists typed
transitions and provides bounded replay; it never evaluates monitor thresholds.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

from .auth import contains_sensitive_key

EVENT_TYPES = frozenset({
    "monitor.alert.opened", "monitor.alert.escalated", "monitor.alert.recovered",
})
SEVERITIES = frozenset({"critical", "warning", "info"})
MAX_EVENT_BYTES = 8 * 1024
MAX_TITLE = 120
MAX_SUMMARY = 800


def validate_monitor_event(value: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("event_must_be_object")
    required = {
        "schema_version", "event_type", "severity", "occurred_at",
        "source", "title", "summary", "dedupe_key", "requires_ack",
    }
    if not required.issubset(value):
        raise ValueError("event_missing_required_fields")
    allowed = required | {"entity", "expires_at", "alert_id"}
    if set(value) - allowed:
        raise ValueError("unsupported_event_fields")
    if not isinstance(value["schema_version"], int) or value["schema_version"] != 1 or isinstance(value["schema_version"], bool):
        raise ValueError("unsupported_schema_version")
    if not isinstance(value["event_type"], str) or value["event_type"] not in EVENT_TYPES:
        raise ValueError("unsupported_event_type")
    if not isinstance(value["severity"], str) or value["severity"] not in SEVERITIES:
        raise ValueError("invalid_severity")
    if not isinstance(value["source"], str) or value["source"] != "monitor":
        raise ValueError("invalid_event_source")
    if not isinstance(value["title"], str) or not value["title"].strip() or len(value["title"]) > MAX_TITLE:
        raise ValueError("invalid_title")
    if not isinstance(value["summary"], str) or not value["summary"].strip() or len(value["summary"]) > MAX_SUMMARY:
        raise ValueError("invalid_summary")
    if not isinstance(value["dedupe_key"], str) or not 1 <= len(value["dedupe_key"]) <= 192:
        raise ValueError("invalid_dedupe_key")
    if not isinstance(value["requires_ack"], bool):
        raise ValueError("invalid_requires_ack")
    if contains_sensitive_key(value):
        raise ValueError("sensitive_fields_not_allowed")
    try:
        occurred_at = datetime.fromisoformat(str(value["occurred_at"]).replace("Z", "+00:00"))
        if occurred_at.tzinfo is None:
            raise ValueError()
        occurred_at = occurred_at.astimezone(timezone.utc)
    except (TypeError, ValueError):
        raise ValueError("occurred_at_must_be_timezone_aware") from None
    expires_at = value.get("expires_at")
    if expires_at is not None:
        try:
            expires_at = datetime.fromisoformat(str(expires_at).replace("Z", "+00:00"))
            if expires_at.tzinfo is None or expires_at <= occurred_at:
                raise ValueError()
            expires_at = expires_at.astimezone(timezone.utc)
        except (TypeError, ValueError):
            raise ValueError("invalid_expires_at") from None
    entity = value.get("entity")
    if entity is not None and (
        not isinstance(entity, dict) or set(entity) - {"kind", "id"}
        or not isinstance(entity.get("kind"), str) or not isinstance(entity.get("id"), str)
        or len(entity["kind"]) > 64 or len(entity["id"]) > 192
    ):
        raise ValueError("invalid_entity")
    alert_id = value.get("alert_id")
    if not isinstance(alert_id, str) or not 1 <= len(alert_id) <= 64:
        raise ValueError("invalid_alert_id")
    normalized = {
        "schema_version": 1,
        "event_type": value["event_type"],
        "severity": value["severity"],
        "occurred_at": occurred_at,
        "source": "monitor",
        "title": value["title"].strip(),
        "summary": value["summary"].strip(),
        "entity": entity,
        "dedupe_key": value["dedupe_key"],
        "requires_ack": value["requires_ack"],
        "expires_at": expires_at,
        "alert_id": alert_id,
    }
    encoded = json.dumps({
        **normalized,
        "occurred_at": occurred_at.isoformat(),
        "expires_at": expires_at.isoformat() if expires_at else None,
    }, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(encoded) > MAX_EVENT_BYTES:
        raise ValueError("event_too_large")
    return normalized


async def persist_monitor_event(conn, event: dict[str, Any]) -> dict[str, Any]:
    """Persist idempotently with a transaction-serialized commit-order cursor.

    Caller must own a transaction. The singleton cursor row lock is held until
    commit, so a later cursor cannot commit before an earlier cursor.
    """
    normalized = validate_monitor_event(event)
    # Acquire the singleton lock before checking the idempotency key. This
    # serializes concurrent duplicate producers and keeps cursor order aligned
    # with transaction commit order.
    await conn.fetchval(
        "SELECT last_cursor FROM collector_device_event_cursor WHERE singleton=TRUE FOR UPDATE"
    )
    existing = await conn.fetchrow(
        """SELECT event_id,cursor FROM collector_device_events
           WHERE dedupe_key=$1 AND event_type=$2""",
        normalized["dedupe_key"], normalized["event_type"],
    )
    if existing:
        return {"event_id": str(existing["event_id"]), "cursor": int(existing["cursor"]), "duplicate": True}
    await conn.execute(
        "UPDATE collector_device_event_cursor SET last_cursor=last_cursor+1 WHERE singleton=TRUE"
    )
    cursor = await conn.fetchval(
        "SELECT last_cursor FROM collector_device_event_cursor WHERE singleton=TRUE"
    )
    event_id = uuid.uuid4()
    await conn.execute(
        """INSERT INTO collector_device_events
           (event_id,cursor,event_type,severity,occurred_at,source,title,summary,
            entity,dedupe_key,requires_ack,expires_at,alert_id)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12,$13)""",
        event_id, cursor, normalized["event_type"], normalized["severity"],
        normalized["occurred_at"], normalized["source"], normalized["title"],
        normalized["summary"],
        json.dumps(normalized["entity"]) if normalized["entity"] is not None else None,
        normalized["dedupe_key"], normalized["requires_ack"],
        normalized["expires_at"], normalized["alert_id"],
    )
    return {"event_id": str(event_id), "cursor": int(cursor), "duplicate": False}


def event_to_json(row: Any, acknowledged: bool = False) -> dict[str, Any]:
    entity = row["entity"]
    if isinstance(entity, str):
        entity = json.loads(entity)
    return {
        "schema_version": 1,
        "event_id": str(row["event_id"]),
        "cursor": int(row["cursor"]),
        "event_type": row["event_type"],
        "severity": row["severity"],
        "occurred_at": row["occurred_at"].isoformat(),
        "source": row["source"],
        "title": row["title"],
        "summary": row["summary"],
        "entity": entity,
        "dedupe_key": row["dedupe_key"],
        "requires_ack": bool(row["requires_ack"]),
        "expires_at": row["expires_at"].isoformat() if row["expires_at"] else None,
        "alert_id": row["alert_id"],
        "acknowledged": acknowledged,
    }


async def publish_monitor_event(pool, event: dict[str, Any]) -> dict[str, Any]:
    """Public adapter contract for the monitor process; commits before delivery."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            return await persist_monitor_event(conn, event)


async def persist_muse_reply(conn, session_id: uuid.UUID, request_id: uuid.UUID, message: str) -> dict[str, Any]:
    """Persist an explicitly user-shared Muse reply for delivery to paired glasses."""
    if not isinstance(session_id, uuid.UUID) or not isinstance(request_id, uuid.UUID):
        raise ValueError("invalid_reply_identity")
    if not isinstance(message, str):
        raise ValueError("invalid_reply_message")
    normalized = message.strip()
    if not normalized or len(normalized) > 2000:
        raise ValueError("invalid_reply_message")
    await conn.fetchval(
        "SELECT last_cursor FROM collector_device_event_cursor WHERE singleton=TRUE FOR UPDATE"
    )
    dedupe_key = "muse:reply:" + str(request_id)
    existing = await conn.fetchrow(
        "SELECT event_id,cursor,device_session_id,summary FROM collector_device_events WHERE dedupe_key=$1 AND event_type='muse.reply.received'",
        dedupe_key,
    )
    if existing:
        if existing["device_session_id"] != session_id:
            raise ValueError("reply_request_id_conflict")
        if existing["summary"] != normalized:
            raise ValueError("reply_request_payload_conflict")
        return {"event_id": str(existing["event_id"]), "cursor": int(existing["cursor"]), "duplicate": True}
    await conn.execute(
        "UPDATE collector_device_event_cursor SET last_cursor=last_cursor+1 WHERE singleton=TRUE"
    )
    cursor = await conn.fetchval(
        "SELECT last_cursor FROM collector_device_event_cursor WHERE singleton=TRUE"
    )
    event_id = uuid.uuid4()
    await conn.execute(
        """INSERT INTO collector_device_events
           (event_id,cursor,event_type,severity,occurred_at,source,title,summary,
            entity,dedupe_key,requires_ack,expires_at,alert_id,device_session_id)
           VALUES($1,$2,'muse.reply.received','info',now(),'muse',
                  'Respuesta de Muse',$3,NULL,$4,TRUE,NULL,$5,$6)""",
        event_id, cursor, normalized, dedupe_key, "muse-reply-" + str(request_id), session_id,
    )
    return {"event_id": str(event_id), "cursor": int(cursor), "duplicate": False}
