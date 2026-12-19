"""Fail-closed staging preflight for the dual-provider Solana collector.

This verifies connectivity and schema readiness only. It never submits transactions.
"""
from __future__ import annotations

import asyncio
import os
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import asyncpg
import websockets

from .decoder import load_registry
from .publicnode_yellowstone import (
    load_publicnode_yellowstone_config,
    ping_publicnode_yellowstone,
    validate_publicnode_provider_binding,
)
from .worker import load_providers


async def probe_provider(
    provider, program_ids: list[str], timeout: float = 8.0, *, probe_websocket: bool = True,
) -> dict:
    client_timeout = aiohttp.ClientTimeout(total=timeout)
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else {}
    async with aiohttp.ClientSession(timeout=client_timeout) as session:
        async with session.post(
            provider.http_url,
            headers=headers,
            json={"jsonrpc": "2.0", "id": 1, "method": "getVersion", "params": []},
        ) as response:
            response.raise_for_status()
            body = await response.json(content_type=None)
            if body.get("error") or not isinstance(body.get("result"), dict):
                raise RuntimeError("RPC getVersion failed")
            version = body["result"].get("solana-core")
        async with session.post(
            provider.http_url,
            headers=headers,
            json={"jsonrpc": "2.0", "id": 2, "method": "getSlot",
                  "params": [{"commitment": "confirmed"}]},
        ) as response:
            response.raise_for_status()
            body = await response.json(content_type=None)
            if body.get("error") or not isinstance(body.get("result"), int):
                raise RuntimeError("RPC getSlot failed")
            slot = body["result"]

    if not probe_websocket:
        return {
            "provider_id": provider.provider_id,
            "host": urlparse(provider.http_url).hostname,
            "solana_core": version,
            "confirmed_slot": slot,
            "websocket_probe": "skipped_replaced_by_yellowstone",
        }

    ws_headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    async with websockets.connect(
        provider.ws_url, open_timeout=timeout, close_timeout=3,
        ping_interval=20, ping_timeout=20, max_size=2**20,
        additional_headers=ws_headers,
    ) as ws:
        subscriptions = list(enumerate(program_ids, start=1))
        for request_id, program_id in subscriptions:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": request_id, "method": "logsSubscribe",
                "params": [{"mentions": [program_id]}, {"commitment": "confirmed"}],
            }))
        slot_request_id = len(subscriptions) + 1
        await ws.send(__import__("json").dumps({
            "jsonrpc": "2.0", "id": slot_request_id, "method": "slotSubscribe", "params": [],
        }))
        pending = set(range(1, slot_request_id + 1))
        while pending:
            message = json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))
            if message.get("id") in pending:
                if message.get("error") or not isinstance(message.get("result"), int):
                    raise RuntimeError("WebSocket subscription rejected")
                pending.remove(message["id"])
    return {"provider_id": provider.provider_id, "host": urlparse(provider.http_url).hostname,
            "solana_core": version, "confirmed_slot": slot, "subscriptions_acknowledged": slot_request_id}


async def check_database(database_url: str, expected_provider_ids: set[str]) -> dict:
    conn = await asyncpg.connect(database_url, timeout=8)
    try:
        applied = set(await conn.fetch("SELECT version FROM schema_migrations"))
        expected = {path.name for path in (Path(__file__).with_name("migrations")).glob("*.sql")}
        missing = sorted(expected - {row["version"] for row in applied})
        if missing:
            raise RuntimeError("database migrations missing: " + ", ".join(missing))
        feeds = await conn.fetch(
            """SELECT provider_id,enabled,connected,integrity_blocked,last_heartbeat_at,last_slot
               FROM collector_feeds
               WHERE provider_id=ANY($1::text[]) ORDER BY provider_id""",
            sorted(expected_provider_ids),
        )
        if len(feeds) != 2:
            raise RuntimeError("database is missing one or more configured provider registrations")
        registered = {row["provider_id"] for row in feeds}
        if registered != expected_provider_ids:
            raise RuntimeError("database provider IDs do not match configured provider IDs")
        disabled = [row["provider_id"] for row in feeds if not row["enabled"]]
        if disabled:
            raise RuntimeError("configured provider is disabled: " + ", ".join(disabled))
        now = datetime.now(timezone.utc)
        unhealthy = [
            row["provider_id"] for row in feeds
            if not row["enabled"] or not row["connected"] or row["integrity_blocked"]
            or row["last_heartbeat_at"] is None
            or not -30 <= (now - row["last_heartbeat_at"]).total_seconds() <= 30
        ]
        slots = [row["last_slot"] for row in feeds]
        if any(not isinstance(v, int) or v <= 0 for v in slots) \
                or abs(slots[0] - slots[1]) > 32:
            unhealthy = unhealthy or ["slot_dispersion"]
        if unhealthy:
            raise RuntimeError("configured provider pair is not healthy: " + ", ".join(unhealthy))
        return {"migrations": len(expected), "registered_providers": len(feeds),
                "currently_connected": sum(bool(row["connected"]) for row in feeds)}
    finally:
        await conn.close()


async def run_preflight() -> dict:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    providers = load_providers()
    yellowstone_config = load_publicnode_yellowstone_config()
    if yellowstone_config.enabled:
        validate_publicnode_provider_binding(
            providers[0].provider_id, providers[0].ws_url,
            providers[0].http_url, yellowstone_config.endpoint,
        )
    registry = load_registry()
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    if not program_ids:
        raise RuntimeError("decoder registry contains no program IDs")
    # Probe providers independently; a failure in either blocks staging readiness.
    async def probe_active_transport(provider):
        if yellowstone_config.enabled and provider.provider_id == "publicnode":
            return await probe_provider(provider, program_ids, probe_websocket=False)
        return await probe_provider(provider, program_ids)

    results = await asyncio.gather(
        *(probe_active_transport(provider) for provider in providers)
    )
    yellowstone = await ping_publicnode_yellowstone(yellowstone_config)
    database = await check_database(database_url, {p.provider_id for p in providers})
    return {"ready_for_observation": True, "mode": "read-only-observation",
            "providers": results, "publicnode_yellowstone": yellowstone,
            "database": database,
            "limitations": ["No price/liquidity oracle or executable sell quote is validated.",
                            "No paper orders, signing, or live trading are enabled."]}


async def main() -> None:
    import json
    result = await run_preflight()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
