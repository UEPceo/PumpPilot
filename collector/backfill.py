"""Bounded, resumable historical Solana transaction backfill.

This command uses the same three configured RPC providers as the live collector.
It stores each provider's raw transaction evidence before decoding, and reuses the
pinned Pump/PumpSwap decoder and idempotent persistence path. It never submits txs.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import aiohttp
import asyncpg

from .decoder import load_registry
from .rpc_rate_limit import wait_for_provider_slot, record_provider_rate_limit
from .worker import (
    Provider,
    decode_and_persist,
    load_providers,
    register_provider,
    store_raw_notification,
)

LOG = logging.getLogger("pumppilot.backfill")
PAGE_SIZE = 1000


async def rpc_call(
    session: aiohttp.ClientSession, provider: Provider, method: str, params: list,
    request_id: int = 1,
) -> object:
    request = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    last_error = "rpc_request_failed"
    for attempt in range(5):
        try:
            await wait_for_provider_slot(provider.provider_id)
            async with session.post(provider.http_url, json=request, headers=headers) as response:
                if response.status == 429:
                    record_provider_rate_limit(provider.provider_id, response.headers.get("Retry-After"))
                    last_error = "transient_http_429"
                    raise RuntimeError(last_error)
                if response.status >= 500:
                    last_error = f"transient_http_{response.status}"
                    raise RuntimeError(last_error)
                response.raise_for_status()
                body = await response.json(content_type=None)
                if not isinstance(body, dict) or body.get("error"):
                    error = body.get("error", {}) if isinstance(body, dict) else {}
                    last_error = f"rpc_error_{error.get('code', 'unknown')}"
                    raise RuntimeError(last_error)
                if body.get("id") != request_id or "result" not in body:
                    raise RuntimeError("malformed_rpc_response")
                return body["result"]
        except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError) as exc:
            last_error = type(exc).__name__ + ":" + str(exc)
            if attempt == 4:
                raise RuntimeError(last_error) from None
            await asyncio.sleep(min(0.5 * (2 ** attempt), 8))
    raise RuntimeError(last_error)


def parse_signature_page(page: object) -> list[dict]:
    if not isinstance(page, list):
        raise RuntimeError("getSignaturesForAddress returned a non-array")
    records = []
    seen = set()
    for item in page:
        if not isinstance(item, dict):
            raise RuntimeError("malformed_signature_record")
        signature = item.get("signature")
        slot = item.get("slot")
        if not isinstance(signature, str) or not signature or not isinstance(slot, int) or slot < 0:
            raise RuntimeError("malformed_signature_record")
        if signature in seen:
            raise RuntimeError("duplicate_signature_in_page")
        seen.add(signature)
        records.append(item)
    return records


def reached_provider_history_end(page_count: int, requested_limit: int) -> bool:
    if requested_limit < 1 or page_count < 0 or page_count > requested_limit:
        raise ValueError("invalid_signature_page_bounds")
    # A short page may be a provider-specific cap; only an empty follow-up proves exhaustion.
    return page_count == 0


async def load_cursor(pool: asyncpg.Pool, provider_id: str, program_id: str) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT before_signature,pages_completed,signatures_seen,complete
               FROM collector_backfill_cursors
               WHERE provider_id=$1 AND program_id=$2""",
            provider_id, program_id,
        )
        return dict(row) if row else {
            "before_signature": None, "pages_completed": 0,
            "signatures_seen": 0, "complete": False,
        }


async def save_cursor(
    pool: asyncpg.Pool, provider_id: str, program_id: str, before: str | None,
    page_count: int, complete: bool,
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_backfill_cursors
               (provider_id,program_id,before_signature,pages_completed,signatures_seen,
                complete,last_page_at,updated_at)
               VALUES($1,$2,$3,1,$4,$5,now(),now())
               ON CONFLICT(provider_id,program_id) DO UPDATE SET
                 before_signature=EXCLUDED.before_signature,
                 pages_completed=collector_backfill_cursors.pages_completed+1,
                 signatures_seen=collector_backfill_cursors.signatures_seen+EXCLUDED.signatures_seen,
                 complete=EXCLUDED.complete,last_page_at=now(),updated_at=now()""",
            provider_id, program_id, before, page_count, complete,
        )


async def scan_provider_program(
    pool: asyncpg.Pool, session: aiohttp.ClientSession, provider: Provider,
    program_id: str, registry: dict, max_signatures: int,
    providers: dict[str, Provider] | None = None,
) -> dict:
    cursor = await load_cursor(pool, provider.provider_id, program_id)
    if cursor["complete"]:
        return {"provider_id": provider.provider_id, "program_id": program_id,
                "new_signatures": 0, "complete": True, "already_complete": True}

    before = cursor["before_signature"]
    new_count = 0
    pages = 0
    complete = False
    while new_count < max_signatures:
        requested_limit = min(PAGE_SIZE, max_signatures - new_count)
        params = [{"commitment": "confirmed", "limit": requested_limit}]
        if before:
            params[0]["before"] = before
        page = await rpc_call(session, provider, "getSignaturesForAddress", [program_id, params[0]])
        page = parse_signature_page(page)
        if not page:
            await save_cursor(pool, provider.provider_id, program_id, before, 0, True)
            complete = True
            break
        received_at = datetime.now(timezone.utc)
        for item in page:
            signature = item["signature"]
            slot = item["slot"]
            if not isinstance(signature, str) or not signature or not isinstance(slot, int):
                raise RuntimeError("malformed_signature_record")
            # Failed transactions are retained as raw evidence and explicitly
            # marked by the normal decoder path; they are not silently dropped.
            raw_id = await store_raw_notification(
                pool, provider.provider_id, signature, slot, program_id,
                {"source": "historical_backfill", "signature": signature,
                 "slot": slot, "err": item.get("err"), "confirmationStatus": item.get("confirmationStatus")},
            )
            if raw_id is not None:
                await decode_and_persist(
                    pool, session, provider, raw_id, signature, slot, received_at, registry, providers,
                )
            new_count += 1
            if new_count >= max_signatures:
                break
        before = page[-1].get("signature")
        if not isinstance(before, str) or not before:
            raise RuntimeError("missing_page_cursor_signature")
        pages += 1
        reached_end = False  # Continue with before=last signature; a later empty page proves exhaustion.
        await save_cursor(pool, provider.provider_id, program_id, before, len(page), reached_end)
        # A short run is deliberately bounded. Restarting resumes from the last
        # fully persisted page rather than scanning the same history from genesis.
    return {"provider_id": provider.provider_id, "program_id": program_id,
            "new_signatures": new_count, "pages": pages, "complete": complete,
            "cursor": before}


async def run(max_signatures: int, timeout: float) -> dict:
    if max_signatures < 1 or max_signatures > 1_000_000:
        raise ValueError("max-signatures must be between 1 and 1000000")
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    providers = load_providers()
    registry = load_registry()
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    if not program_ids:
        raise RuntimeError("decoder registry is empty")
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=12, command_timeout=30)
    try:
        for provider in providers:
            await register_provider(pool, provider)
        client_timeout = aiohttp.ClientTimeout(total=timeout)
        connector = aiohttp.TCPConnector(limit=8, ttl_dns_cache=300)
        results = []
        async with aiohttp.ClientSession(timeout=client_timeout, connector=connector) as session:
            # Sequential per provider/program: bounded RPC pressure and durable
            # page checkpoints take priority over maximum throughput.
            provider_map = {provider.provider_id: provider for provider in providers}
            for provider in providers:
                for program_id in program_ids:
                    try:
                        results.append(await scan_provider_program(
                            pool, session, provider, program_id, registry, max_signatures, provider_map,
                        ))
                    except Exception as exc:
                        # One provider outage must not prevent bounded scans from the other two.
                        results.append({
                            "provider_id": provider.provider_id,
                            "program_id": program_id,
                            "status": "provider_unavailable",
                            "error_type": type(exc).__name__,
                        })
        return {"mode": "read-only-historical-backfill", "providers": len(providers),
                "programs": len(program_ids), "results": results,
                "note": "Historical coverage is bounded by provider retention and RPC limits; this is not proof of complete chain coverage."}
    finally:
        await pool.close()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-signatures", type=int, default=10000,
                        help="maximum additional signatures per provider and program")
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    result = await run(args.max_signatures, args.timeout_seconds)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
