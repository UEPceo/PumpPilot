"""Fail-closed staging preflight for the dual-provider Solana collector.

This verifies connectivity and schema readiness only. It never submits transactions.
"""
from __future__ import annotations

import asyncio
import os
import json
from pathlib import Path
from decimal import Decimal
from urllib.parse import urlparse

import aiohttp
import asyncpg
import websockets

from .decoder import load_registry
from .worker import load_providers
from .jupiter_route_quotes import QUOTE_SIZE_SOL, SOL_MINT, fetch_order_quote
from .turnkey_signer import turnkey_connection_status

USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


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
        account_id = await conn.fetchval(
            "SELECT account_id::text FROM paper_accounts ORDER BY created_at DESC LIMIT 1"
        )
        controls = await conn.fetchrow(
            """SELECT mode,cluster,max_trade_sol::text,max_daily_loss_sol::text,
                      max_open_positions,armed_by_user
               FROM live_execution_controls WHERE account_id=$1::uuid""",
            account_id,
        ) if account_id else None
        feeds = await conn.fetch(
            """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at
               FROM collector_feeds ORDER BY provider_id"""
        )
        if len(feeds) != 2:
            raise RuntimeError("database must contain exactly two registered providers")
        registered = {row["provider_id"] for row in feeds}
        if registered != expected_provider_ids:
            raise RuntimeError("database provider IDs do not match configured provider IDs")
        blocked = [row["provider_id"] for row in feeds if row["integrity_blocked"]]
        if blocked:
            raise RuntimeError("provider integrity latch is active: " + ", ".join(blocked))
        return {"migrations": len(expected), "registered_providers": len(feeds),
                "currently_connected": sum(bool(row["connected"]) for row in feeds),
                "latest_paper_account_id": account_id,
                "live_controls": dict(controls) if controls else None}
    finally:
        await conn.close()


async def probe_jupiter_quote() -> dict:
    """Check the public Jupiter quote endpoint with a wallet-free SOL/USDC quote."""
    if not QUOTE_SIZE_SOL.is_finite() or not Decimal("0.001") <= QUOTE_SIZE_SOL <= Decimal("5"):
        raise RuntimeError("JUPITER_QUOTE_SIZE_SOL_invalid")
    amount = str(int(QUOTE_SIZE_SOL * Decimal(1_000_000_000)))
    timeout = aiohttp.ClientTimeout(total=12)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        quote = await fetch_order_quote(session, SOL_MINT, USDC_MINT, amount)
    return {
        "status": "connected",
        "quote_only": True,
        "router": quote["router"],
        "input_amount_lamports": amount,
        "output_amount_raw": quote["out_amount"],
        "price_impact_pct": quote["price_impact_pct"],
    }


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
    database = await check_database(database_url, {p.provider_id for p in providers})
    try:
        jupiter = await probe_jupiter_quote()
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        # Keep staging observation status distinct from LIVE readiness; do not leak URLs,
        # response bodies, API keys or SDK exception text.
        jupiter = {"status": "unavailable", "error": type(exc).__name__}
    turnkey = await turnkey_connection_status(
        expected_account_id=database.get("latest_paper_account_id"),
        force_refresh=True,
    )
    controls = database.get("live_controls") or {}
    live_blockers = [
        "persisted_chronological_oos_evidence_not_loaded",
        "collector_to_rust_live_snapshot_adapter_missing",
        "real_wallet_balance_and_mark_to_market_reconciliation_missing",
        "turnkey_signing_adapter_not_implemented",
        "solana_transaction_builder_and_simulation_missing",
        "mainnet_broadcast_and_confirmation_reconciliation_missing",
        "restart_safe_learning_window_and_order_recovery_missing",
    ]
    if jupiter.get("status") != "connected":
        live_blockers.append("jupiter_quote_endpoint_unavailable")
    if not turnkey.get("available"):
        live_blockers.append("turnkey_wallet_preflight_not_connected")
    if controls.get("mode") != "disabled":
        live_blockers.append("live_control_row_not_disabled")
    return {"ready_for_observation": True, "mode": "read-only-observation",
            "providers": results, "database": database, "jupiter": jupiter,
            "turnkey": turnkey, "live_execution_ready": False,
            "live_blockers": live_blockers,
            "limitations": ["Jupiter probe is a wallet-free SOL/USDC quote, not a token-specific executable sell quote.",
                            "Turnkey check validates connectivity/key binding only; it never signs.",
                            "No paper orders, signing, transaction construction or live trading are enabled."]}


async def main() -> None:
    import json
    result = await run_preflight()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
