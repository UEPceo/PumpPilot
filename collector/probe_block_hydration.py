"""Read-only getBlock probe for measuring provider-B block hydration feasibility."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from typing import Any

import aiohttp
import asyncpg

from .decoder import load_registry
from .worker import load_providers


META_FIELDS_REQUIRED = (
    "fee", "err", "preBalances", "postBalances", "innerInstructions",
    "logMessages", "preTokenBalances", "postTokenBalances",
)


def _account_key(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("pubkey"), str):
        return value["pubkey"]
    return None


def summarize_block_result(
    block: Any,
    *,
    slot: int,
    candidate_signature: str,
    program_ids: list[str],
    response_bytes: int,
    latency_ms: float,
) -> dict:
    """Summarize one getBlock result without returning transaction payloads or signatures."""
    if not isinstance(block, dict):
        return {
            "slot": slot,
            "block_returned": False,
            "response_bytes": response_bytes,
            "latency_ms": round(latency_ms, 2),
        }
    entries = block.get("transactions")
    if not isinstance(entries, list):
        entries = []
    watched = set(program_ids)
    matching_count = 0
    candidate_found = False
    candidate_missing_fields: list[str] | None = None
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        transaction = entry.get("transaction")
        meta = entry.get("meta")
        if not isinstance(transaction, dict):
            continue
        signatures = transaction.get("signatures")
        signature = signatures[0] if isinstance(signatures, list) and signatures else None
        message = transaction.get("message")
        if not isinstance(message, dict):
            continue
        keys = {
            key for key in (_account_key(item) for item in (message.get("accountKeys") or []))
            if key is not None
        }
        loaded = meta.get("loadedAddresses") if isinstance(meta, dict) else None
        if isinstance(loaded, dict):
            for field in ("writable", "readonly"):
                values = loaded.get(field)
                if isinstance(values, list):
                    keys.update(key for key in (_account_key(item) for item in values) if key)
        if watched.intersection(keys) and isinstance(meta, dict):
            matching_count += 1
        if signature == candidate_signature:
            candidate_found = True
            required_fields = list(META_FIELDS_REQUIRED)
            if message.get("addressTableLookups") and (
                not isinstance(meta, dict) or "loadedAddresses" not in meta
            ):
                required_fields.append("loadedAddresses")
            candidate_missing_fields = [
                field for field in required_fields
                if not isinstance(meta, dict) or field not in meta
            ]
    return {
        "slot": slot,
        "block_returned": True,
        "blockhash_present": isinstance(block.get("blockhash"), str) and bool(block["blockhash"]),
        "block_time": block.get("blockTime"),
        "transaction_entries": len(entries),
        "watched_program_transactions_with_meta": matching_count,
        "candidate_signature_found": candidate_found,
        "candidate_meta_complete": candidate_found and candidate_missing_fields == [],
        "candidate_meta_missing_fields": candidate_missing_fields,
        "response_bytes": response_bytes,
        "latency_ms": round(latency_ms, 2),
    }


async def _get_block(
    session: aiohttp.ClientSession,
    provider,
    slot: int,
    *,
    max_response_bytes: int,
) -> tuple[dict | None, int, float, str | None]:
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlock",
        "params": [slot, {
            "commitment": "confirmed",
            "encoding": "json",
            "transactionDetails": "full",
            "maxSupportedTransactionVersion": 1,
            "rewards": False,
        }],
    }
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    started = time.monotonic()
    try:
        async with session.post(provider.http_url, json=request, headers=headers) as response:
            if response.content_length is not None and response.content_length > max_response_bytes:
                return None, int(response.content_length), (time.monotonic() - started) * 1000, "response_size_cap_exceeded"
            chunks = []
            total_bytes = 0
            async for chunk in response.content.iter_chunked(64 * 1024):
                total_bytes += len(chunk)
                if total_bytes > max_response_bytes:
                    return None, total_bytes, (time.monotonic() - started) * 1000, "response_size_cap_exceeded"
                chunks.append(chunk)
            body = b"".join(chunks)
            elapsed_ms = (time.monotonic() - started) * 1000
            if response.status != 200:
                return None, len(body), elapsed_ms, f"http_{response.status}"
            try:
                payload = json.loads(body)
            except (TypeError, ValueError):
                return None, len(body), elapsed_ms, "invalid_json"
            if not isinstance(payload, dict):
                return None, len(body), elapsed_ms, "invalid_rpc_envelope"
            if payload.get("error"):
                error = payload["error"]
                code = error.get("code") if isinstance(error, dict) else "unknown"
                return None, len(body), elapsed_ms, f"rpc_error_{code}"
            result = payload.get("result")
            if result is None:
                return None, len(body), elapsed_ms, "block_null"
            if not isinstance(result, dict):
                return None, len(body), elapsed_ms, "block_shape_invalid"
            return result, len(body), elapsed_ms, None
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        return None, 0, (time.monotonic() - started) * 1000, type(exc).__name__


async def run_probe(args) -> int:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL_required")
    providers = load_providers()
    provider_by_id = {provider.provider_id: provider for provider in providers}
    provider_id = args.provider_id or os.getenv("SOLANA_PROVIDER_B_ID", "").strip()
    source_provider_id = args.source_provider_id or os.getenv("SOLANA_PROVIDER_A_ID", "").strip()
    if provider_id not in provider_by_id or source_provider_id not in provider_by_id:
        raise RuntimeError("probe_provider_id_not_configured")
    if provider_id == source_provider_id:
        raise RuntimeError("probe_requires_independent_source_and_target_providers")
    provider = provider_by_id[provider_id]
    registry = load_registry()
    program_ids = sorted({entry["program_id"] for entry in registry.values()})
    if not program_ids:
        raise RuntimeError("decoder_registry_empty")

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT DISTINCT ON (slot) slot, signature
                   FROM collector_raw_notifications
                   WHERE provider_id=$1
                     AND slot > 0
                     AND received_at >= now() - ($2::int * interval '1 minute')
                     AND decode_status IN ('pending','transaction_unavailable','decoded')
                   ORDER BY slot DESC, received_at DESC
                   LIMIT $3""",
                source_provider_id, args.lookback_minutes, args.samples,
            )
    finally:
        await pool.close()

    if not rows:
        print(json.dumps({
            "status": "no_recent_source_signatures",
            "source_provider_id": source_provider_id,
            "provider_id": provider_id,
        }, sort_keys=True))
        return 2

    timeout = aiohttp.ClientTimeout(total=args.timeout_seconds)
    results = []
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for index, row in enumerate(rows):
            if index:
                await asyncio.sleep(args.delay_seconds)
            slot = int(row["slot"])
            signature = str(row["signature"])
            block, response_bytes, latency_ms, error = await _get_block(
                session, provider, slot, max_response_bytes=args.max_response_bytes,
            )
            if error:
                result = {
                    "slot": slot,
                    "block_returned": False,
                    "error": error,
                    "response_bytes": response_bytes,
                    "latency_ms": round(latency_ms, 2),
                }
            else:
                result = summarize_block_result(
                    block, slot=slot, candidate_signature=signature,
                    program_ids=program_ids, response_bytes=response_bytes,
                    latency_ms=latency_ms,
                )
            results.append(result)
            print(json.dumps({
                "provider_id": provider_id,
                "source_provider_id": source_provider_id,
                **result,
            }, sort_keys=True))
            if error and (error.startswith("http_429") or error == "response_size_cap_exceeded"):
                break

    returned = [item for item in results if item.get("block_returned")]
    summary = {
        "status": "completed",
        "provider_id": provider_id,
        "source_provider_id": source_provider_id,
        "slots_sampled": len(results),
        "blocks_returned": len(returned),
        "candidate_signatures_found": sum(bool(item.get("candidate_signature_found")) for item in returned),
        "candidate_metadata_complete": sum(bool(item.get("candidate_meta_complete")) for item in returned),
        "total_response_bytes": sum(item.get("response_bytes", 0) for item in results),
        "average_response_bytes": round(
            sum(item.get("response_bytes", 0) for item in returned) / len(returned)
        ) if returned else None,
        "average_watched_program_transactions": round(
            sum(item.get("watched_program_transactions_with_meta", 0) for item in returned) / len(returned), 2
        ) if returned else None,
    }
    print(json.dumps({"summary": summary}, sort_keys=True))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read-only provider-B getBlock probe; no writes, signing or broadcasts.",
    )
    parser.add_argument("--provider-id", default=None, help="Target provider ID; defaults to SOLANA_PROVIDER_B_ID.")
    parser.add_argument("--source-provider-id", default=None, help="Signature source ID; defaults to SOLANA_PROVIDER_A_ID.")
    parser.add_argument("--lookback-minutes", type=int, default=10)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--delay-seconds", type=float, default=3.0)
    parser.add_argument("--timeout-seconds", type=float, default=30.0)
    parser.add_argument("--max-response-mb", type=int, default=16)
    args = parser.parse_args()
    if not 1 <= args.lookback_minutes <= 1440:
        parser.error("--lookback-minutes must be between 1 and 1440")
    if not 1 <= args.samples <= 5:
        parser.error("--samples must be between 1 and 5")
    if not 1 <= args.delay_seconds <= 30:
        parser.error("--delay-seconds must be between 1 and 30")
    if not 5 <= args.timeout_seconds <= 120:
        parser.error("--timeout-seconds must be between 5 and 120")
    if not 1 <= args.max_response_mb <= 32:
        parser.error("--max-response-mb must be between 1 and 64")
    args.max_response_bytes = args.max_response_mb * 1024 * 1024
    try:
        raise SystemExit(asyncio.run(run_probe(args)))
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
