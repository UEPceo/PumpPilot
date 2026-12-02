"""Fail-closed staging preflight for the dual-provider Solana collector.

This verifies connectivity and schema readiness only. It never submits transactions.
"""
from __future__ import annotations

import asyncio
import os
from urllib.parse import urlparse

import aiohttp
import asyncpg
import websockets

from .decoder import load_registry
from .worker import load_providers


async def probe_provider(provider, program_ids: list[str], timeout: float = 8.0) -> dict:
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

    ws_headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    async with websockets.connect(
        provider.ws_url, open_timeout=timeout, close_timeout=3,
        ping_interval=20, ping_timeout=20, max_size=2**20,
        additional_headers=ws_headers,
    ) as ws:
        subscriptions = list(enumerate(program_ids, start=1))
        for request_id, program_id in subscriptions:
            await ws.send(__import__("json").dumps({
                "jsonrpc": "2.0", "id": request_id, "method": "logsSubscribe",
                "params": [{"mentions": [program_id]}, {"commitment": "confirmed"}],
            }))
        slot_request_id = len(subscriptions) + 1
        await ws.send(__import__("json").dumps({
            "jsonrpc": "2.0", "id": slot_request_id, "method": "slotSubscribe", "params": [],
        }))
        pending = set(range(1, slot_request_id + 1))
        while pending:
            message = __import__("json").loads(await asyncio.wait_for(ws.recv(), timeout=timeout))
            if message.get("id") in pending:
                if message.get("error") or not isinstance(message.get("result"), int):
                    raise RuntimeError("WebSocket subscription rejected")
                pending.remove(message["id"])
    return {"provider_id": provider.provider_id, "host": urlparse(provider.http_url).hostname,
            "solana_core": version, "confirmed_slot": slot, "subscriptions_acknowledged": slot_request_id}


async def check_database(database_url: str) -> dict:
    conn = await asyncpg.connect(database_url, timeout=8)
    try:
        applied = set(await conn.fetch("SELECT version FROM schema_migrations"))
        expected = {"000_base_schema.sql", "001_durable_solana_ingestion.sql",
                    "002_raw_retry_state.sql", "003_provider_integrity_latch.sql",
                    "004_provider_observed_slot.sql", "005_retry_exhaustion.sql",
                    "006_raw_transaction_payload.sql", "007_device_pairing_sessions.sql",
                    "008_event_balance_deltas.sql"}
        missing = sorted(expected - {row["version"] for row in applied})
        if missing:
            raise RuntimeError("database migrations missing: " + ", ".join(missing))
        feeds = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at
               FROM collector_feeds ORDER BY provider_id"""
        )
        if len(feeds) != 2:
            raise RuntimeError("database must contain exactly two registered providers")
        blocked = [row["provider_id"] for row in feeds if row["integrity_blocked"]]
        if blocked:
            raise RuntimeError("provider integrity latch is active: " + ", ".join(blocked))
        return {"migrations": len(expected), "registered_providers": len(feeds),
                "currently_connected": sum(bool(row["connected"]) for row in feeds)}
    finally:
        await conn.close()


async def run_preflight() -> dict:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    providers = load_providers()
    registry = load_registry()
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    if not program_ids:
        raise RuntimeError("decoder registry contains no program IDs")
    # Probe providers independently; a failure in either blocks staging readiness.
    results = await asyncio.gather(
        *(probe_provider(provider, program_ids) for provider in providers)
    )
    database = await check_database(database_url)
    return {"ready_for_observation": True, "mode": "read-only-observation",
            "providers": results, "database": database,
            "limitations": ["No price/liquidity oracle or executable sell quote is validated.",
                            "No paper orders, signing, or live trading are enabled."]}


async def main() -> None:
    import json
    result = await run_preflight()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
