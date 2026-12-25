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
from dataclasses import dataclass
from typing import Any

import aiohttp

from .candidate_discovery import (
    KNOWN_IRRECOVERABLE_SQL, KNOWN_NONQUOTABLE_EXISTS_SQL,
    maturity_reachable_sql,
)
# Batch 30: proven-impossible exclusion, alias q->c for this query.
_KNOWN_NONQUOTABLE_C = KNOWN_NONQUOTABLE_EXISTS_SQL.replace('q.mint', 'c.mint')
_KNOWN_IRRECOVERABLE_C = KNOWN_IRRECOVERABLE_SQL.replace('q.mint', 'c.mint')
from .rpc_rate_limit import record_provider_rate_limit, wait_for_provider_slot

LOG = logging.getLogger("pumppilot.slot_coverage")
POLL_SECONDS = max(30, int(os.getenv("COLLECTOR_SLOT_COVERAGE_POLL_SECONDS", "60")))
# Hot set is 4 mints x 3 launch-adjacent slots = 12 slots; at the old
# 2 slots/min a full hot set needed 6 min > the 5 min hot lease, so
# launch-behaviour fields could never complete for the whole set.
# 4/min covers it in 3 min; getBlock is background-class RPC and the
# scheduler still bounds total provider rate.
# Batch 25 aggressive allocation: slot coverage completed_db=0
# in 7/7 production cycles while spending 4 getBlock/min/provider
# (10% of the shared 40/min ceiling) and evidence/quote waits
# accumulated 80-100 s/min. Halve the default batch; the freed
# grants stay inside the same ceiling for hot decode/evidence.
# Coverage still progresses every minute, hot/near-gate first.
BATCH_SIZE = max(1, min(8, int(os.getenv("COLLECTOR_SLOT_COVERAGE_BATCH_SIZE", "2"))))
LOOKBACK_MINUTES = max(5, min(1440, int(os.getenv("COLLECTOR_SLOT_COVERAGE_LOOKBACK_MINUTES", "240"))))
MAX_RESPONSE_BYTES = max(1, min(32, int(os.getenv("COLLECTOR_SLOT_COVERAGE_MAX_RESPONSE_MB", "8")))) * 1024 * 1024
TERMINAL_STATUSES = ("decoded", "no_matching_instruction", "failed_transaction")
# Pending-retry only claims rows received within its max age (900 s
# default in worker.PENDING_MAX_AGE_SECONDS). A mint pair whose raw row
# was evicted from the live decode queue hours ago is therefore never
# claimed again, and a plain ON CONFLICT DO NOTHING backfill left it
# pending forever: the slot could never reach terminal-dual. Refreshing
# received_at only for already-stale, non-terminal, non-exhausted rows
# re-queues it once per max-age window; decode_attempts<20 in the retry
# selection still bounds total work.
STALE_PENDING_REFRESH_SECONDS = 900

# Fallback block witnesses (2026-12-18): publicnode (A) fails getBlock
# on old launch slots (12/12 archival) while solana-public (B) serves
# them, so dual A/B block agreement was unreachable for exactly the
# mature hot mints that need launch coverage. When exactly one of A/B
# fails to return a block, one configured external provider (D first,
# OrbitFlare; then C, Alchemy) may witness the block alongside the
# survivor. The bar is unchanged: two independent providers must agree
# on block identity and the full signature set, and backfill/terminal
# decode proof still requires both A and B raw rows -- the fallback
# only witnesses the block, it never joins the decode quorum.
# Consumption bound: fallback is offered only to hot /
# maturity-reachable rows inside the BATCH_SIZE-per-minute RPC batch,
# so worst case is BATCH_SIZE getBlock/min on D (~173k/month at batch
# 4 if every hot slot failed A every cycle), and each attempt is
# charged against the shared holders monthly cap for that provider
# kind (collector_holder_provider_usage) before the call, so the
# free-tier cap -- not this loop -- is the hard ceiling.
FALLBACK_GETBLOCK_COSTS = {
    "orbitflare": 1,
    "alchemy": 40,  # Alchemy getBlock CU
    "helius": 1,
    "solanatracker": 1,
    "ankr": 500,
}


@dataclass(frozen=True)
class FallbackProvider:
    provider_id: str
    http_url: str
    kind: str | None = None
    bearer_token: str | None = None


def normalize_fallback_providers(items, exclude_ids=()) -> list[FallbackProvider]:
    """Coerce configured fallback providers, fail-closed per entry.

    Accepts objects with provider_id/http_url (and optional kind /
    bearer_token) or (provider_id, http_url[, kind[, bearer_token]])
    tuples as configured_holder_providers returns. Entries colliding
    with the A/B pair, duplicated, or without an HTTPS URL are
    dropped: a fallback that is not provably independent of A/B must
    never witness a block.
    """
    excluded = set(exclude_ids)
    normalized: list[FallbackProvider] = []
    seen: set[str] = set()
    for item in items or ():
        if isinstance(item, (tuple, list)):
            provider_id = item[0] if len(item) > 0 else None
            http_url = item[1] if len(item) > 1 else None
            kind = item[2] if len(item) > 2 else None
            bearer = item[3] if len(item) > 3 else None
        else:
            provider_id = getattr(item, "provider_id", None)
            http_url = getattr(item, "http_url", None)
            kind = getattr(item, "kind", None)
            bearer = getattr(item, "bearer_token", None)
        if not isinstance(provider_id, str) or not provider_id:
            continue
        if not isinstance(http_url, str) or not http_url.startswith("https://"):
            continue
        if provider_id in excluded or provider_id in seen:
            continue
        seen.add(provider_id)
        normalized.append(FallbackProvider(
            provider_id, http_url,
            kind if isinstance(kind, str) and kind else None,
            bearer if isinstance(bearer, str) and bearer else None,
        ))
    return normalized

# NOTE: the VALUES alias column must not be named "offset" -- OFFSET is
# a reserved word in PostgreSQL and every selection cycle died with
# PostgresSyntaxError after migration 108 deployed (2026-12-17: 7/7
# cycles failed, collector_mint_slot_coverage stayed empty, both hot
# mints incomplete). Keep the alias slot_offset.
# Hot first, then maturity-reachable awaiting before young awaiting
# (2026-12-18): getBlock coverage spent on a young mint cannot make
# it validate inside the hot lease, while a mature mint's launch
# fields wait on exactly these slots.
#
# RPC and DB-recheck selection are separate queries (2026-12-18):
# one wide selection let persisted-pair rows (DB-only recheck, no
# grants) consume the whole window ahead of unproven rows, so the
# RPC batch starved behind work that needed no RPC. RPC selection
# excludes slots with a persisted pair set; recheck selection is
# exactly those slots. Each is bounded on its own.
def _selection_sql(*, recheck: bool) -> str:
    pair_predicate = (
        "EXISTS (SELECT 1 FROM collector_mint_slot_pairs pair"
        " WHERE pair.mint=c.mint"
        " AND pair.slot=l.created_slot + o.slot_offset)"
        if recheck else
        "NOT EXISTS (SELECT 1 FROM collector_mint_slot_pairs pair"
        " WHERE pair.mint=c.mint"
        " AND pair.slot=l.created_slot + o.slot_offset)")
    # Backoff by gap_reason (2026-12-18): only block_unavailable
    # backed off, so disagreement/shape slots re-spent two getBlock
    # grants every minute. Every proven-failure reason backs off
    # (hot 5 min, rest 30 min); watched_notifications_not_terminal
    # needs no RPC at all once pairs persist (recheck selection),
    # and an exhausted pair set only rechecks every 30 min -- it
    # cannot turn terminal without operator action. NULL-safe:
    # COALESCE both sides so a missing coverage row means "never
    # attempted", never "backed off" (the LEFT JOIN NULL trap).
    # Near-gate proximity (batch 20): an awaiting mature mint with
    # fresh unique>=20 shares hot priority for slot coverage and
    # the 5-minute backoff; slot coverage ordered blind to demand,
    # so a proven-dead hot re-probe consumed the 4-slot batch ahead
    # of the mint one spike from the gate. Same batch, same grants.
    near_gate = ("(c.unique_buyers_as_of >= now()-interval '60 seconds'"
                 " AND COALESCE(c.unique_buyers_5m,0) >= 20)")
    if recheck:
        backoff = """AND NOT (
              COALESCE(cov.gap_reason, '')
                LIKE 'watched_notifications_retry_exhausted%'
              AND COALESCE(cov.last_seen_at,
                           now() - interval '100 years')
                  > now() - interval '30 minutes')"""
    else:
        backoff = f"""AND NOT (
              COALESCE(cov.gap_reason, '') IN
                ('block_unavailable','provider_block_disagreement',
                 'block_shape_incomplete')
              AND COALESCE(cov.last_seen_at,
                           now() - interval '100 years')
                  > now() - CASE
                    WHEN c.candidate_state='awaiting_engine_input'
                         OR {near_gate}
                    THEN interval '5 minutes'
                    ELSE interval '30 minutes' END)"""
    return f"""SELECT c.mint, l.created_slot + o.slot_offset AS slot,
          CASE WHEN c.candidate_state='awaiting_engine_input'
                    OR ({maturity_reachable_sql('c', 'l')}
                        AND {near_gate})
               THEN 0 ELSE 1 END AS priority,
          CASE WHEN {maturity_reachable_sql('c', 'l')}
               THEN TRUE ELSE FALSE END AS maturity_reachable,
          cov.complete, cov.last_seen_at, cov.gap_reason
   FROM paper_candidate_queue c
   JOIN token_launches l ON l.mint=c.mint
   CROSS JOIN (VALUES (0),(1),(2)) AS o(slot_offset)
   LEFT JOIN collector_mint_slot_coverage cov
     ON cov.mint=c.mint
    AND cov.slot=l.created_slot + o.slot_offset
   WHERE c.candidate_state IN
           ('awaiting_engine_input','awaiting_evidence')
     AND l.completeness='complete'
     AND l.created_slot > 0
     AND (c.candidate_state='awaiting_engine_input'
          OR {maturity_reachable_sql('c', 'l')}
          OR l.created_at >= now()
               - ($1::int * interval '1 minute'))
     AND COALESCE(cov.complete, FALSE) = FALSE
     AND NOT {_KNOWN_NONQUOTABLE_C}
     AND NOT {_KNOWN_IRRECOVERABLE_C}
     AND {pair_predicate}
     {backoff}
   ORDER BY priority,
            (CASE WHEN {maturity_reachable_sql('c', 'l')}
                  THEN 0 ELSE 1 END) ASC,
            -- Closest to complete first (2026-12-23 batch 3):
            -- score-first spread the 4-slot batch across mints, so
            -- several mints sat at 2/3 covered while none finished
            -- and launch fields stayed incomplete for all of them.
            -- A mint missing one slot now completes before a mint
            -- missing three starts, inside the same priority /
            -- maturity tier and the same batch budget.
            (3 - (SELECT count(*)
                  FROM collector_mint_slot_coverage done
                  WHERE done.mint=c.mint
                    AND done.slot IN (l.created_slot,
                                      l.created_slot+1,
                                      l.created_slot+2)
                    AND done.complete=TRUE)) ASC,
            -- Batch 31: inside the same tier, demand proximity
            -- before preselection score -- the mint already over
            -- the unique bar completes coverage before a
            -- higher-score mint with no demand. Same batch/grants.
            COALESCE(c.unique_buyers_5m,0) DESC,
            c.unique_buyers_as_of DESC NULLS LAST,
            c.preselection_score DESC NULLS LAST,
            c.mint ASC,
            slot ASC
   LIMIT $2"""


RPC_SELECTION_SQL = _selection_sql(recheck=False)
RECHECK_SELECTION_SQL = _selection_sql(recheck=True)
# Back-compat name: the RPC selection is the grant-spending one.
SELECTION_SQL = RPC_SELECTION_SQL

BACKFILL_SQL = """INSERT INTO collector_raw_notifications
     (provider_id, signature, slot, program_id, raw_payload)
   SELECT p.provider_id, e.signature, $3::bigint, e.program_id,
          jsonb_build_object(
            'source', 'slot_coverage_getblock_backfill',
            'slot', $3::bigint)
   FROM unnest($1::text[], $2::text[]) AS e(signature, program_id)
   CROSS JOIN unnest($4::text[]) AS p(provider_id)
   ON CONFLICT (provider_id, signature, program_id) DO UPDATE
     SET received_at=now()
     WHERE collector_raw_notifications.decode_status
             IN ('pending','transaction_unavailable')
       AND collector_raw_notifications.received_at
             < now() - ($5::int * interval '1 second')
       AND collector_raw_notifications.retry_exhausted=FALSE
       AND collector_raw_notifications.decode_attempts < 20"""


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


def block_evidence(block: Any, program_ids: set[str],
                   mint: str | None = None) -> dict | None:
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
    mint_pairs: set[tuple[str, str]] = set()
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
            if mint is not None and mint in keys:
                mint_pairs.add((signature, program_id))

    if len(signatures) != len(set(signatures)):
        return None
    return {
        "blockhash": blockhash,
        "parent_slot": parent_slot,
        "signatures": frozenset(signatures),
        "watched_pairs": frozenset(watched_pairs),
        "mint_pairs": frozenset(mint_pairs),
    }


async def _get_block(session: aiohttp.ClientSession, provider, slot: int,
                     caller: str = "slot_coverage",
                     priority: str = "background") -> tuple[dict | None, str | None]:
    """Fetch one confirmed block; return (block, failure_reason).

    Exactly one element is non-None. The reason is classified --
    http_429 / http_<status> / rpc_<code> / timeout / response_cap /
    transport / shape -- because "block_unavailable" alone could not
    distinguish archival retention (permanent on that provider) from
    rate limiting (transient), and the fallback decision and the
    backoff both depend on which it was.
    """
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
    bearer = getattr(provider, "bearer_token", None)
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else None

    def fail(reason: str) -> tuple[None, str]:
        LOG.info("slot_coverage_rpc_failed provider=%s slot=%s reason=%s",
                 provider.provider_id, slot, reason)
        return None, reason

    try:
        await wait_for_provider_slot(
            provider.provider_id, priority=priority, caller=caller,
            cu_cost=40, method="getBlock", deadline_seconds=20.0 if priority == "evidence" else 45.0,
        )
        async with session.post(provider.http_url, json=request, headers=headers) as response:
            if response.status != 200:
                if response.status == 429:
                    record_provider_rate_limit(
                        provider.provider_id, response.headers.get("Retry-After"),
                        method="getBlock",
                    )
                    return fail("http_429")
                return fail(f"http_{response.status}")
            if response.content_length is not None and response.content_length > MAX_RESPONSE_BYTES:
                return fail("response_cap")
            chunks: list[bytes] = []
            size = 0
            async for chunk in response.content.iter_chunked(64 * 1024):
                size += len(chunk)
                if size > MAX_RESPONSE_BYTES:
                    return fail("response_cap")
                chunks.append(chunk)
    except asyncio.TimeoutError:
        return fail("timeout")
    except aiohttp.ClientError:
        return fail("transport")
    try:
        payload = json.loads(b"".join(chunks))
    except (ValueError, TypeError):
        return fail("shape")
    if not isinstance(payload, dict):
        return fail("shape")
    error = payload.get("error")
    if error:
        code = error.get("code") if isinstance(error, dict) else None
        if code == -32005:
            record_provider_rate_limit(provider.provider_id, method="getBlock")
        return fail(f"rpc_{code}" if isinstance(code, int) else "rpc_error")
    result = payload.get("result")
    if not isinstance(result, dict):
        # A null result is the archival answer for a pruned slot on
        # some providers; it is not a block and not a shape we can
        # verify, so it stays unavailable with its own reason.
        return fail("shape" if result is not None else "rpc_null_result")
    return result, None


def _unpack_block_result(value) -> tuple[dict | None, str | None]:
    """Accept _get_block's (block, reason) tuple (and bare blocks)."""
    if isinstance(value, tuple) and len(value) == 2:
        block, reason = value
        return (block if isinstance(block, dict) else None,
                reason if isinstance(reason, str) else None)
    return (value if isinstance(value, dict) else None,
            None if isinstance(value, dict) else "transport")


async def _charge_fallback_budget(pool, provider: FallbackProvider) -> bool:
    """Charge one fallback getBlock against the holders monthly cap.

    Reuses the holders usage counter (collector_holder_provider_usage)
    so fallback spend can never hide from the free-tier meter. A kind
    without a known cost/cap never falls back (2026-12-18): an
    uncharged fallback is exactly how a free tier gets burned.
    Cap exhausted or a charging error fails closed: no fallback
    call is made. The charge itself is atomic (advisory-locked
    check-and-charge in _charge_holder_budget).
    """
    cost = FALLBACK_GETBLOCK_COSTS.get(provider.kind or "")
    if cost is None:
        LOG.warning(
            "slot_coverage_fallback_unknown_kind provider=%s kind=%s",
            provider.provider_id, provider.kind)
        return False
    from .holder_samples import HolderProvider, _charge_holder_budget
    try:
        return bool(await _charge_holder_budget(
            pool,
            HolderProvider(provider.provider_id, provider.http_url,
                           provider.kind),
            {"getBlock": cost},
        ))
    except Exception as exc:
        LOG.warning("slot_coverage_fallback_charge_failed provider=%s "
                    "error_type=%s", provider.provider_id,
                    type(exc).__name__)
        return False

PAIRS_PERSIST_SQL = """INSERT INTO collector_mint_slot_pairs
     (mint, slot, signature, program_id)
   SELECT $1, $2, e.signature, e.program_id
   FROM unnest($3::text[], $4::text[]) AS e(signature, program_id)
   ON CONFLICT (mint, slot, signature, program_id) DO UPDATE
     SET last_seen_at=now()"""

PAIRS_LOAD_SQL = """SELECT signature, program_id
   FROM collector_mint_slot_pairs
   WHERE mint=$1 AND slot=$2"""


async def _persist_pairs(pool, mint: str, slot: int,
                         pairs: list[tuple[str, str]]) -> None:
    """Persist the dual-verified pair set (migration 110).

    The pair set was proven by dual getBlock agreement; storing it
    makes the decode-wait survive restarts and lets pending-retry
    claim exactly these raw rows instead of competing by slot alone.
    An empty set stores nothing: completeness of an empty set is
    decided in the same cover_slot call that proved it.
    """
    if not pairs:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            PAIRS_PERSIST_SQL, mint, slot,
            [pair[0] for pair in pairs], [pair[1] for pair in pairs],
        )


async def load_persisted_pairs(pool, mint: str, slot: int) -> frozenset[tuple[str, str]]:
    """Dual-verified pairs stored for (mint, slot); empty if none proven."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(PAIRS_LOAD_SQL, mint, slot)
    return frozenset((row["signature"], row["program_id"]) for row in rows)


async def _raw_pairs_terminal(pool, pairs: frozenset[tuple[str, str]] | None,
                              provider_ids: list[str], *,
                              mint: str | None = None,
                              slot: int | None = None) -> bool:
    # Mint-scoped terminal proof reads the persisted pair set from the
    # DB, not caller memory: after a restart the in-memory cache is
    # empty but the proven pairs (and the raw rows they name) remain.
    if mint is not None and slot is not None:
        pairs = await load_persisted_pairs(pool, mint, slot)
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


async def _exhausted_pair_count(pool, pairs, provider_ids: list[str]) -> int:
    """Required pair rows that can never turn terminal.

    A raw row with retry_exhausted or decode_attempts>=20 is never
    claimed again, so coverage waiting on it is not "not terminal
    yet" -- it is permanently incomplete and must be named as such
    (watched_notifications_retry_exhausted:<n>) instead of rechecking
    forever under the transient reason (2026-12-18).
    """
    if not pairs:
        return 0
    signatures = [pair[0] for pair in sorted(pairs)]
    programs = [pair[1] for pair in sorted(pairs)]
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
               JOIN collector_raw_notifications n
                 ON n.provider_id=r.provider_id
                AND n.signature=r.signature
                AND n.program_id=r.program_id
               WHERE n.decode_status<>ALL($4::text[])
                 AND (n.retry_exhausted=TRUE OR n.decode_attempts>=20)""",
            signatures, programs, provider_ids, list(TERMINAL_STATUSES),
        )
    return int(found or 0)


def _not_terminal_gap_reason(exhausted: int) -> str:
    if exhausted > 0:
        return f"watched_notifications_retry_exhausted:{exhausted}"
    return "watched_notifications_not_terminal"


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
                 gap_reason=EXCLUDED.gap_reason
               WHERE NOT collector_slot_coverage.complete
                  OR EXCLUDED.complete""",
            slot, provider_ids, complete, gap_reason,
        )


async def _persist_mint_coverage(pool, mint: str, slot: int,
                                 provider_ids: list[str], complete: bool,
                                 gap_reason: str | None) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_mint_slot_coverage
                 (mint, slot, observed_by, complete, first_seen_at,
                  last_seen_at, gap_reason)
               VALUES ($1,$2,$3,$4,now(),now(),$5)
               ON CONFLICT(mint, slot) DO UPDATE SET
                 observed_by=EXCLUDED.observed_by,
                 complete=EXCLUDED.complete,
                 last_seen_at=now(),
                 gap_reason=EXCLUDED.gap_reason
               WHERE NOT collector_mint_slot_coverage.complete
                  OR EXCLUDED.complete""",
            mint, slot, provider_ids, complete, gap_reason,
        )


async def _backfill_pairs(pool, slot: int, provider_ids: list[str],
                          pairs: list[tuple[str, str]]) -> None:
    """Create missing dual raw rows; revive stale non-terminal ones.

    Dual-verified block identity proves the watched signature set, so
    creating the missing pending row only restores the decode work the
    notification would have created. Evidence requirements are
    unchanged: the row must still decode via dual-provider quorum
    before the slot can complete. Without this, one lost
    logsNotification condemned the slot (and every launch field gated
    on its coverage) permanently (2026-12-17). The received_at refresh
    is bounded to rows already outside the pending-retry max-age
    window (see STALE_PENDING_REFRESH_SECONDS).
    """
    if not pairs:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            BACKFILL_SQL,
            [pair[0] for pair in pairs], [pair[1] for pair in pairs],
            slot, provider_ids, STALE_PENDING_REFRESH_SECONDS,
        )


async def recheck_pairs(pool, mint: str, slot: int,
                        provider_ids: list[str],
                        pairs: frozenset[tuple[str, str]]) -> bool:
    """DB-only completion check for an already dual-verified pair set.

    The block identity and mint pair set were proven by dual getBlock
    agreement when the pairs were cached; re-fetching the block every
    cycle only to ask whether decode finished burned two background
    grants per slot per cycle (half the background budget at batch 4)
    and delayed completion past the hot lease. Completeness still
    requires every pair terminal from both providers: fail-closed,
    negative proof unchanged. Returns True when coverage completed.
    """
    await _persist_pairs(pool, mint, slot, sorted(pairs))
    await _backfill_pairs(pool, slot, provider_ids, sorted(pairs))
    # observed_by records who actually witnessed the block (A/B, or
    # survivor+fallback); a DB-only recheck must not rewrite it to
    # the A/B decode pair. Preserve the recorded witnesses when the
    # coverage row carries them.
    witnesses = list(provider_ids)
    async with pool.acquire() as conn:
        recorded = await conn.fetchval(
            "SELECT observed_by FROM collector_mint_slot_coverage "
            "WHERE mint=$1 AND slot=$2", mint, slot)
    if (isinstance(recorded, (list, tuple))
            and len({str(item) for item in recorded if item}) >= 2):
        witnesses = [str(item) for item in recorded if item]
    if await _raw_pairs_terminal(pool, pairs, provider_ids,
                                 mint=mint, slot=slot):
        await _persist_mint_coverage(pool, mint, slot, witnesses, True, None)
        LOG.info("slot_coverage_complete slot=%s mint=%s pairs=%s recheck=db",
                 slot, mint[:8], len(pairs))
        return True
    exhausted = await _exhausted_pair_count(pool, pairs, provider_ids)
    await _persist_mint_coverage(
        pool, mint, slot, witnesses, False,
        _not_terminal_gap_reason(exhausted))
    return False


async def cover_slot(pool, session: aiohttp.ClientSession, providers: list,
                     slot: int, program_ids: set[str],
                     mint: str | None = None,
                     fallback_providers=(),
                     fallback_allowed: bool = True,
                     priority: str = "background") -> frozenset[tuple[str, str]] | None:
    """Verify one launch slot, optionally scoped to one mint.

    Mint-scoped coverage is the reachable proof launch fields need:
    dual getBlock agreement on block identity/signature set, plus every
    watched transaction whose account keys touch the mint terminal from
    both providers. Global coverage demanded every watched transaction
    in the block terminal dual -- hundreds of unrelated Pump trades
    against a ~32-40/min decode ceiling -- so it never completed once
    (291/291 watched_notifications_not_terminal, 2026-12-17) and every
    launch field gated on it stayed unknown. Mint-scoped pairs are
    enumerable from the dual-verified block itself, so no mint-touching
    transaction can hide: the negative proof is unchanged.

    Block witnesses vs decode quorum (2026-12-18): the two block
    witnesses are normally A and B. If exactly one of A/B fails to
    return a block and fallback is allowed, configured fallback
    providers (D first, then C) are tried once each, in order, until
    one returns a block; that block must still agree with the
    survivor on identity and the full signature set. A returned block
    that disagrees (or is malformed) ends the attempt -- witnesses
    are never shopped until one agrees. Backfill and terminal decode
    proof always require both A and B raw rows, and observed_by
    records the real witnesses.

    Returns the dual-verified pair set when coverage is only waiting
    on decode, so the caller can recheck terminal status DB-only
    (recheck_pairs) instead of re-spending background getBlock grants.
    Returns None when complete or when no pair set was proven.
    """
    provider_ids = [provider.provider_id for provider in providers]
    fallbacks = normalize_fallback_providers(fallback_providers, provider_ids)
    if len(provider_ids) != 2 or provider_ids[0] == provider_ids[1]:
        raise RuntimeError("slot_coverage_requires_two_independent_providers")
    fallbacks = normalize_fallback_providers(fallback_providers, provider_ids)

    def persist(complete: bool, reason: str | None, witnesses: list[str]):
        if mint is not None:
            return _persist_mint_coverage(
                pool, mint, slot, witnesses, complete, reason)
        return _persist_coverage(pool, slot, witnesses, complete, reason)

    results = await asyncio.gather(*(
        _get_block(session, provider, slot, priority=priority)
        for provider in providers))
    blocks: list[dict | None] = []
    reasons: list[str | None] = []
    for value in results:
        block, reason = _unpack_block_result(value)
        blocks.append(block)
        reasons.append(reason)
    witnesses = [provider_ids[i] for i, block in enumerate(blocks)
                 if block is not None]
    # A transport/provider failure is not evidence of a gap in the chain
    # and must not erase a previously verified coverage record (the
    # persist guard never downgrades a complete row). It must still be
    # recorded: silently returning left last_seen_at NULL, so the same
    # unavailable slot sorted first (NULLS FIRST) and consumed the
    # batch every cycle while other hot slots starved.
    if any(block is None for block in blocks):
        missing = [i for i, block in enumerate(blocks) if block is None]
        fallback_block = None
        fallback_id = None
        fallback_reason = None
        if len(missing) == 1 and fallback_allowed and fallbacks:
            for fallback in fallbacks:
                if not await _charge_fallback_budget(pool, fallback):
                    fallback_reason = "fallback_budget_exhausted"
                    LOG.info(
                        "slot_coverage_fallback_skipped slot=%s mint=%s "
                        "provider=%s reason=%s", slot, (mint or "-")[:8],
                        fallback.provider_id, fallback_reason)
                    continue
                value = await _get_block(
                    session, fallback, slot,
                    caller="slot_coverage_fallback", priority=priority)
                fallback_block, fallback_reason = _unpack_block_result(value)
                if fallback_block is not None:
                    fallback_id = fallback.provider_id
                    break
                LOG.info(
                    "slot_coverage_fallback_failed slot=%s mint=%s "
                    "provider=%s reason=%s", slot, (mint or "-")[:8],
                    fallback.provider_id, fallback_reason)
        if fallback_block is None or fallback_id is None:
            LOG.info(
                "slot_coverage_block_unavailable slot=%s mint=%s "
                "missing=%s reasons=%s fallback_reason=%s",
                slot, (mint or "-")[:8],
                ",".join(provider_ids[i] for i in missing),
                ",".join(f"{provider_ids[i]}:{reasons[i]}" for i in missing),
                fallback_reason)
            await persist(False, "block_unavailable", witnesses)
            return None
        survivor = 1 - missing[0]
        blocks[missing[0]] = fallback_block
        witnesses = [provider_ids[survivor], fallback_id]
        LOG.info(
            "slot_coverage_fallback_witness slot=%s mint=%s witnesses=%s "
            "failed=%s reason=%s", slot, (mint or "-")[:8],
            ",".join(witnesses), provider_ids[missing[0]],
            reasons[missing[0]])
    evidence = [block_evidence(block, program_ids, mint) for block in blocks]
    if any(item is None for item in evidence):
        await persist(False, "block_shape_incomplete", witnesses)
        return None
    left, right = evidence
    # Watched/mint pair sets must agree too: the pair set is the
    # negative proof, and a witness that omits a mint-touching
    # watched transaction while matching the signature set would
    # otherwise hide it from terminal-decode proof.
    if (left["blockhash"] != right["blockhash"]
            or left["parent_slot"] != right["parent_slot"]
            or left["signatures"] != right["signatures"]
            or left["watched_pairs"] != right["watched_pairs"]
            or left["mint_pairs"] != right["mint_pairs"]):
        await persist(False, "provider_block_disagreement", witnesses)
        return None
    pairs = sorted(left["mint_pairs"] if mint is not None else left["watched_pairs"])
    if mint is not None:
        await _persist_pairs(pool, mint, slot, pairs)
    # Backfill/terminal stay on the A/B decode pair even when a
    # fallback witnessed the block.
    await _backfill_pairs(pool, slot, provider_ids, pairs)
    if not await _raw_pairs_terminal(pool, frozenset(pairs), provider_ids,
                                     mint=mint, slot=slot):
        exhausted = await _exhausted_pair_count(
            pool, frozenset(pairs), provider_ids)
        await persist(False, _not_terminal_gap_reason(exhausted), witnesses)
        return frozenset(pairs)
    await persist(True, None, witnesses)
    LOG.info("slot_coverage_complete slot=%s mint=%s pairs=%s witnesses=%s",
             slot, (mint or "-")[:8], len(pairs), ",".join(witnesses))
    return None

async def run_with_pool(pool, providers: list, registry: dict,
                        fallback_providers=None) -> None:
    """Continuously verify a small, recent set of launch slots and their next two slots.

    fallback_providers: optional external block witnesses (D first,
    then C; objects or id/url/kind tuples). Offered only to hot or
    maturity-reachable rows, at most one attempt per provider per
    slot inside the BATCH_SIZE/min batch, charged to the shared
    holders cap. Young awaiting rows never spend fallback budget.
    """
    program_ids = {
        entry["program_id"] for entry in registry.values()
        if isinstance(entry, dict) and isinstance(entry.get("program_id"), str)
    }
    if not program_ids:
        raise RuntimeError("slot_coverage_decoder_registry_empty")
    timeout = aiohttp.ClientTimeout(total=20)
    # Concurrent batch covers queue their background waiters together,
    # so the scheduler's bounded background share reaches this loop in
    # its first turns instead of re-queueing behind other background
    # callers after every sequential slot. Total provider rate is
    # unchanged: the scheduler still bounds grants (decode:background
    # 4:1, 1.5 s/provider) and the batch is still BATCH_SIZE getBlock
    # per provider per POLL_SECONDS period.
    connector = aiohttp.TCPConnector(limit=3 * BATCH_SIZE, ttl_dns_cache=300)
    provider_ids = [provider.provider_id for provider in providers]
    fallbacks = normalize_fallback_providers(fallback_providers, provider_ids)
    # Dual-verified pairs waiting only on decode are persisted
    # (collector_mint_slot_pairs, migration 110): a restart rechecks
    # them DB-only instead of re-spending getBlock grants or losing
    # the pair set while its raw rows sit unclaimed.
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        LOG.info("slot_coverage_started providers=%s batch=%s fallbacks=%s",
                 ",".join(provider_ids), BATCH_SIZE,
                 ",".join(item.provider_id for item in fallbacks) or "-")
        while True:
            cycle_started = time.monotonic()
            try:
                async with pool.acquire() as conn:
                    # Separate bounded selections (2026-12-18):
                    # persisted-pair rows recheck DB-only and must
                    # not consume the RPC window; unproven rows get
                    # this period's grants regardless of how many
                    # rechecks are pending.
                    recheck_rows = await conn.fetch(
                        RECHECK_SELECTION_SQL, LOOKBACK_MINUTES,
                        BATCH_SIZE * 4,
                    )
                    rpc_rows = await conn.fetch(
                        RPC_SELECTION_SQL, LOOKBACK_MINUTES, BATCH_SIZE,
                    )
                rows = list(recheck_rows) + list(rpc_rows)
                rechecked = completed = 0
                for row in recheck_rows:
                    key = (row["mint"], int(row["slot"]))
                    pairs = await load_persisted_pairs(pool, key[0], key[1])
                    if not pairs:
                        continue
                    rechecked += 1
                    if await recheck_pairs(
                            pool, key[0], key[1], provider_ids, pairs):
                        completed += 1
                if rpc_rows:
                    results = await asyncio.gather(*(
                        cover_slot(
                            pool, session, providers, int(row["slot"]),
                            program_ids, mint=row["mint"],
                            fallback_providers=fallbacks,
                            fallback_allowed=(
                                int(row["priority"]) == 0
                                or bool(row["maturity_reachable"])),
                            # Hot/mature getBlock joins the bounded
                            # evidence class so both providers answer
                            # inside the lease; young rows stay
                            # background. Same batch, same ceiling.
                            priority=(
                                "evidence"
                                if int(row["priority"]) == 0
                                or bool(row["maturity_reachable"])
                                else "background"),
                        ) for row in rpc_rows
                    ), return_exceptions=True)
                    for row, result in zip(rpc_rows, results):
                        if isinstance(result, asyncio.CancelledError):
                            raise result
                        if isinstance(result, BaseException):
                            LOG.warning(
                                "slot_coverage_cover_failed slot=%s "
                                "error_type=%s",
                                int(row["slot"]), type(result).__name__)
                        # A non-None result is the pair set cover_slot
                        # already persisted; next cycle rechecks it
                        # DB-only via load_persisted_pairs.
                # Logged every cycle, selected=0 included: a silent
                # empty selection hid the NULL-backoff exclusion of
                # the whole hot set (2026-12-18).
                LOG.info(
                    "slot_coverage_cycle selected=%s rpc=%s "
                    "rechecked_db=%s completed_db=%s hot=%s",
                    len(rows), len(rpc_rows), rechecked, completed,
                    sum(1 for r in rows if int(r["priority"]) == 0))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("slot_coverage_cycle_failed error_type=%s", type(exc).__name__)
            # Anchor the period at cycle start: sleeping a full poll
            # after processing made the effective rate
            # BATCH/(processing+60 s) -- with background grant waits of
            # 10-38 s/slot in production that is ~2 slots/min, so the
            # 6 hot slots plus a decode recheck could not finish
            # inside the 8-minute hot lease. Period anchoring keeps
            # the same <=BATCH getBlock/provider/minute budget.
            elapsed = time.monotonic() - cycle_started
            await asyncio.sleep(max(0.0, POLL_SECONDS - elapsed))
