"""Dual-RPC, confirmed-block coverage for launch-adjacent slots.

A slot is complete only when two independent providers return the same
confirmed block identity and signature set, and every transaction touching a
watched program has a terminal raw-notification row from both providers.
Transport failures never manufacture completeness.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from typing import Any

import aiohttp

from .rpc_rate_limit import record_provider_rate_limit, wait_for_provider_slot

LOG = logging.getLogger("pumppilot.slot_coverage")
POLL_SECONDS = max(30, int(os.getenv("COLLECTOR_SLOT_COVERAGE_POLL_SECONDS", "60")))
# Hot set is 4 mints x 3 launch-adjacent slots = 12 slots; at the old
# 2 slots/min a full hot set needed 6 min > the 5 min hot lease, so
# launch-behaviour fields could never complete for the whole set.
# 4/min covers it in 3 min; getBlock is background-class RPC and the
# scheduler still bounds total provider rate.
BATCH_SIZE = max(1, min(8, int(os.getenv("COLLECTOR_SLOT_COVERAGE_BATCH_SIZE", "4"))))
LOOKBACK_MINUTES = max(5, min(1440, int(os.getenv("COLLECTOR_SLOT_COVERAGE_LOOKBACK_MINUTES", "240"))))
MAX_RESPONSE_BYTES = max(1, min(32, int(os.getenv("COLLECTOR_SLOT_COVERAGE_MAX_RESPONSE_MB", "8")))) * 1024 * 1024
TERMINAL_STATUSES = ("decoded", "no_matching_instruction", "failed_transaction")


def _key(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("pubkey"), str):
        return value["pubkey"]
    return None



def prioritize_slots(
    slots: list[int], coverage_rows: list[dict],
    hot_slots: set[int] | None = None,
) -> list[int]:
    """Hot-set slots first, then uncovered, then oldest incomplete/complete.

    The SQL already ranks hot mints first, but reordering here by
    uncovered/newest discarded that: hot launch slots (older, by
    construction) starved behind every fresh launch. Within the hot
    tier the uncovered-first rule still applies.
    """
    coverage = {int(row["slot"]): row for row in coverage_rows}
    hot = hot_slots or set()

    def order(slot: int) -> tuple[int, int, float, int]:
        tier = 0 if slot in hot else 1
        row = coverage.get(slot)
        if row is None:
            return (tier, 0, 0.0, -slot)
        seen = row.get("last_seen_at")
        seen_at = seen.timestamp() if seen is not None else 0.0
        if not row.get("complete"):
            # Incomplete slots (e.g. watched notifications not yet
            # terminal) were rechecked every cycle and consumed the
            # whole batch; a slot seen in the last 2 minutes waits
            # behind uncovered slots so the hot set can complete.
            import time as _time
            if seen_at and _time.time() - seen_at < 120:
                return (tier, 2, seen_at, -slot)
            return (tier, 1, seen_at, -slot)
        return (tier, 3, seen_at, -slot)

    return sorted(set(slots), key=order)


def block_evidence(block: Any, program_ids: set[str]) -> dict | None:
    """Return canonical block identity and watched signature/program pairs."""
    if not isinstance(block, dict):
        return None
    blockhash = block.get("blockhash")
    parent_slot = block.get("parentSlot")
    transactions = block.get("transactions")
    if not isinstance(blockhash, str) or not blockhash:
        return None
    if not isinstance(parent_slot, int) or parent_slot < 0:
        return None
    if not isinstance(transactions, list):
        return None

    signatures: list[str] = []
    watched_pairs: set[tuple[str, str]] = set()
    for entry in transactions:
        if not isinstance(entry, dict):
            return None
        transaction = entry.get("transaction")
        if not isinstance(transaction, dict):
            return None
        signature_list = transaction.get("signatures")
        message = transaction.get("message")
        if not isinstance(signature_list, list) or not signature_list:
            return None
        if not all(isinstance(sig, str) and sig for sig in signature_list):
            return None
        if not isinstance(message, dict):
            return None
        signature = signature_list[0]
        signatures.append(signature)

        keys = {
            key for key in (_key(item) for item in (message.get("accountKeys") or []))
            if key is not None
        }
        meta = entry.get("meta")
        if not isinstance(meta, dict):
            return None
        lookups = message.get("addressTableLookups")
        loaded = meta.get("loadedAddresses")
        if lookups and (not isinstance(loaded, dict)
                        or not isinstance(loaded.get("writable"), list)
                        or not isinstance(loaded.get("readonly"), list)):
            return None
        if isinstance(loaded, dict):
            for field in ("writable", "readonly"):
                values = loaded.get(field)
                if isinstance(values, list):
                    keys.update(key for key in (_key(item) for item in values) if key)
        for program_id in program_ids.intersection(keys):
            watched_pairs.add((signature, program_id))

    if len(signatures) != len(set(signatures)):
        return None
    return {
        "blockhash": blockhash,
        "parent_slot": parent_slot,
        "signatures": frozenset(signatures),
        "watched_pairs": frozenset(watched_pairs),
    }


async def _get_block(session: aiohttp.ClientSession, provider, slot: int) -> dict | None:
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
    try:
        await wait_for_provider_slot(
            provider.provider_id, priority="background", caller="slot_coverage",
        )
        async with session.post(provider.http_url, json=request, headers=headers) as response:
            if response.status != 200:
                if response.status == 429:
                    record_provider_rate_limit(
                        provider.provider_id, response.headers.get("Retry-After"),
                    )
                LOG.info("slot_coverage_rpc_http provider=%s status=%s slot=%s",
                         provider.provider_id, response.status, slot)
                return None
            if response.content_length is not None and response.content_length > MAX_RESPONSE_BYTES:
                LOG.info("slot_coverage_response_cap provider=%s slot=%s", provider.provider_id, slot)
                return None
            chunks: list[bytes] = []
            size = 0
            async for chunk in response.content.iter_chunked(64 * 1024):
                size += len(chunk)
                if size > MAX_RESPONSE_BYTES:
                    LOG.info("slot_coverage_response_cap provider=%s slot=%s", provider.provider_id, slot)
                    return None
                chunks.append(chunk)
        payload = json.loads(b"".join(chunks))
        if not isinstance(payload, dict) or payload.get("error"):
            error = payload.get("error") if isinstance(payload, dict) else None
            if isinstance(error, dict) and error.get("code") == -32005:
                record_provider_rate_limit(provider.provider_id)
            return None
        result = payload.get("result")
        return result if isinstance(result, dict) else None
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, TypeError):
        return None


async def _raw_pairs_terminal(pool, pairs: frozenset[tuple[str, str]], provider_ids: list[str]) -> bool:
    if not pairs:
        return True
    signatures = [pair[0] for pair in sorted(pairs)]
    programs = [pair[1] for pair in sorted(pairs)]
    expected = len(pairs) * len(provider_ids)
    async with pool.acquire() as conn:
        found = await conn.fetchval(
            """WITH expected(signature, program_id) AS (
                   SELECT * FROM unnest($1::text[], $2::text[])
               ), required AS (
                   SELECT p.provider_id, e.signature, e.program_id
                   FROM unnest($3::text[]) AS p(provider_id)
                   CROSS JOIN expected e
               )
               SELECT COUNT(*)::integer
               FROM required r
               WHERE EXISTS (
                   SELECT 1 FROM collector_raw_notifications n
                   WHERE n.provider_id=r.provider_id
                     AND n.signature=r.signature
                     AND n.program_id=r.program_id
                     AND n.decode_status=ANY($4::text[])
               )""",
            signatures, programs, provider_ids, list(TERMINAL_STATUSES),
        )
    return int(found or 0) == expected


async def _persist_coverage(pool, slot: int, provider_ids: list[str],
                            complete: bool, gap_reason: str | None) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_slot_coverage
                 (slot, observed_by, complete, first_seen_at, last_seen_at, gap_reason)
               VALUES ($1,$2,$3,now(),now(),$4)
               ON CONFLICT(slot) DO UPDATE SET
                 observed_by=EXCLUDED.observed_by,
                 complete=EXCLUDED.complete,
                 last_seen_at=now(),
                 gap_reason=EXCLUDED.gap_reason""",
            slot, provider_ids, complete, gap_reason,
        )


async def cover_slot(pool, session: aiohttp.ClientSession, providers: list,
                     slot: int, program_ids: set[str]) -> None:
    provider_ids = [provider.provider_id for provider in providers]
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        raise RuntimeError("slot_coverage_requires_two_independent_providers")

    blocks = await asyncio.gather(*(_get_block(session, provider, slot) for provider in providers))
    # A transport/provider failure is not evidence of a gap in the chain and
    # must not erase a previously verified coverage record.
    if any(block is None for block in blocks):
        return
    evidence = [block_evidence(block, program_ids) for block in blocks]
    if any(item is None for item in evidence):
        await _persist_coverage(pool, slot, provider_ids, False, "block_shape_incomplete")
        return
    left, right = evidence
    if (left["blockhash"] != right["blockhash"]
            or left["parent_slot"] != right["parent_slot"]
            or left["signatures"] != right["signatures"]):
        await _persist_coverage(pool, slot, provider_ids, False, "provider_block_disagreement")
        return
    # Backfill raw rows a provider's websocket lost: dual-verified
    # block identity proves the watched signature set, so creating
    # the missing pending row only restores the decode work the
    # notification would have created. Evidence requirements are
    # unchanged: the row must still decode via dual-provider quorum
    # before the slot can complete. Without this, one lost
    # logsNotification condemned the slot (and every launch field
    # gated on its coverage) permanently (2026-12-17).
    if left["watched_pairs"]:
        pairs = sorted(left["watched_pairs"])
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_raw_notifications
                     (provider_id, signature, slot, program_id, raw_payload)
                   SELECT p.provider_id, e.signature, $3, e.program_id,
                          jsonb_build_object(
                            'source', 'slot_coverage_getblock_backfill',
                            'slot', $3)
                   FROM unnest($1::text[], $2::text[]) AS e(signature, program_id)
                   CROSS JOIN unnest($4::text[]) AS p(provider_id)
                   ON CONFLICT (provider_id, signature, program_id) DO NOTHING""",
                [pair[0] for pair in pairs], [pair[1] for pair in pairs],
                slot, provider_ids,
            )
    if not await _raw_pairs_terminal(pool, left["watched_pairs"], provider_ids):
        await _persist_coverage(pool, slot, provider_ids, False, "watched_notifications_not_terminal")
        return
    await _persist_coverage(pool, slot, provider_ids, True, None)


async def run_with_pool(pool, providers: list, registry: dict) -> None:
    """Continuously verify a small, recent set of launch slots and their next two slots."""
    program_ids = {
        entry["program_id"] for entry in registry.values()
        if isinstance(entry, dict) and isinstance(entry.get("program_id"), str)
    }
    if not program_ids:
        raise RuntimeError("slot_coverage_decoder_registry_empty")
    timeout = aiohttp.ClientTimeout(total=20)
    connector = aiohttp.TCPConnector(limit=4, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        LOG.info("slot_coverage_started providers=%s batch=%s",
                 ",".join(p.provider_id for p in providers), BATCH_SIZE)
        while True:
            try:
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        """SELECT l.created_slot,
                                  min(CASE WHEN c.candidate_state='awaiting_engine_input' THEN 0
                                           WHEN c.candidate_state='awaiting_evidence' THEN 1 ELSE 2 END) AS priority
                           FROM token_launches l
                           LEFT JOIN paper_candidate_queue c ON c.mint=l.mint
                           WHERE l.created_slot > 0
                             AND l.created_at >= now() - ($1::int * interval '1 minute')
                           GROUP BY l.created_slot
                           ORDER BY min(CASE WHEN c.candidate_state='awaiting_engine_input' THEN 0
                                             WHEN c.candidate_state='awaiting_evidence' THEN 1 ELSE 2 END),
                                    max(c.preselection_score) DESC NULLS LAST, l.created_slot DESC
                           LIMIT 12""",
                        LOOKBACK_MINUTES,
                    )
                slots = sorted({
                    int(row["created_slot"]) + offset
                    for row in rows for offset in (0, 1, 2)
                    if int(row["created_slot"]) > 0
                }, reverse=True)
                hot_slots = {
                    int(row["created_slot"]) + offset
                    for row in rows if int(row["priority"]) == 0
                    for offset in (0, 1, 2)
                    if int(row["created_slot"]) > 0
                }
                coverage_rows = []
                if slots:
                    async with pool.acquire() as conn:
                        coverage_rows = [dict(row) for row in await conn.fetch(
                            """SELECT slot, complete, last_seen_at
                               FROM collector_slot_coverage
                               WHERE slot = ANY($1::bigint[])""",
                            slots,
                        )]
                slots = prioritize_slots(slots, coverage_rows, hot_slots)
                # Complete coverage is historical: never re-cover it.
                # Re-covering complete hot slots every cycle starved
                # pre-warming the next cohort (2026-12-17).
                complete_slots = {int(r["slot"]) for r in coverage_rows
                                  if r.get("complete")}
                slots = [slot for slot in slots if slot not in complete_slots]
                processed = 0
                for slot in slots:
                    if processed >= BATCH_SIZE:
                        break
                    await cover_slot(pool, session, providers, slot, program_ids)
                    processed += 1
                    await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("slot_coverage_cycle_failed error_type=%s", type(exc).__name__)
            await asyncio.sleep(POLL_SECONDS)
