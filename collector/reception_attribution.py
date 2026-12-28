"""Reception-time mint attribution for PumpSwap log notifications (batch 61).

The M3 graduated shadow's binding constraint, measured by batch 60:
dual-provider reconciled flow was absent in 442/449 shadow
evaluations (present in ~1.6%), because PumpSwap trades of mints
outside the candidate queue are never hydrated or decoded -- every
claim phase is funnel-guided, and the pending pool carried no
mint attribution before decode, so off-queue signatures could not
even be selected.

The attribution was already crossing the door. A PumpSwap swap's
log notification carries the AMM program's own Anchor events as
``Program data:`` lines, emitted while the AMM is on top of the
invocation stack:

* ``BuyEvent`` / ``SellEvent`` carry the pool pubkey at byte
  offset 120 of the event payload (validated against decoder
  ground truth on 254 production transactions, 2026-12-28:
  pool offset exact in 112/118 buy and 46/47 sell events -- the
  misses are multi-swap transactions whose ground-truth row came
  from a different instruction of the same signature; every pool
  of the signature is recorded, so per-signature attribution is
  unaffected).
* ``CreatePoolEvent`` carries base_mint at offset 50, quote_mint
  at 82 and the pool at 173 (97/97 exact), so a pool creation is
  attributable directly, with the traded mint resolved by the
  decoder's own base/quote resolution.

~99% of sampled PumpSwap signatures (1069/1078) carried a
pool-bearing event. This module parses those events at reception
-- from the payload already in memory, no transaction decode, no
provider calls -- and persists a light index (migration 165):
signature -> pool, plus the direct base/quote/mint when the event
carries them, with the method and a confidence label
(``direct`` for the create-pool event, ``pool_mapped`` when the
mint still has to be resolved through the in-house pool->mint
map at claim time).

The index is a SELECTION index only. It is never evidence: the
evidence for any mint remains the dual-provider decoded event set
produced by the unchanged hydration/decode path, and the claim
phase below only changes WHICH pending rows the existing decode
budget reaches first. The curve PAPER authorization route never
reads this table.

The claim phase (wired in ``worker.reprocess_pending``) resolves
recent attributions to the M3 graduated universe -- the same
latest-snapshot, volume-floored mint set the graduated shadow
judges, plus open watchlist episodes when that table exists --
and claims those signatures' pending rows newest-first. In
unpaused cycles its claims are carved out of the general claim's
existing batch budget; under live-queue backpressure it is
yield-exempt and bounded like the coverage/fresh-create phases
(production measurement at deployment: the live queue sits
permanently at 1000/1000 and the general claim is reduced to its
fair-share row, so an unpaused-only phase would starve exactly
like the phases batches 53/58 had to exempt). All claims still
pass through the shared decode semaphore and the dual-provider
gates, so provider pacing is unchanged.
"""
from __future__ import annotations

import base64
import logging
import os
import time
from datetime import datetime
from typing import Any

from .decoder import _resolve_trade_and_quote_mints, b58encode

LOG = logging.getLogger("pumppilot.reception_attribution")

PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"

# Anchor event discriminators: sha256("event:<Name>")[:8] of the
# official PumpSwap (pump_amm) program events.
BUY_EVENT_DISCRIMINATOR = bytes.fromhex("67f4521f2cf57777")
SELL_EVENT_DISCRIMINATOR = bytes.fromhex("3e2f370aa503dc2a")
CREATE_POOL_EVENT_DISCRIMINATOR = bytes.fromhex("b1310cd2a076a774")
# Byte offsets inside the event payloads (discriminator included),
# validated against decoder ground truth as described above.
TRADE_EVENT_POOL_OFFSET = 120
CREATE_POOL_BASE_MINT_OFFSET = 50
CREATE_POOL_QUOTE_MINT_OFFSET = 82
CREATE_POOL_POOL_OFFSET = 173
_PUBKEY_BYTES = 32

METHOD_TRADE_EVENT_POOL = "trade_event_pool"
METHOD_CREATE_POOL_EVENT = "create_pool_event"
CONFIDENCE_POOL_MAPPED = "pool_mapped"
CONFIDENCE_DIRECT = "direct"


def reception_attribution_enabled(environ: dict | None = None) -> bool:
    """Env master switch for the reception index writes; default on."""
    raw = (environ or os.environ).get(
        "COLLECTOR_RECEPTION_ATTRIBUTION_ENABLED")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def m3_claim_enabled(environ: dict | None = None) -> bool:
    """Env master switch for the M3-guided claim phase; default on."""
    raw = (environ or os.environ).get("COLLECTOR_M3_CLAIM_ENABLED")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def notification_logs(payload: Any) -> list[str] | None:
    """The logs array of a logsNotification payload, or None.

    The websocket consumer and the Yellowstone envelope builder
    produce the same params.result.value.logs shape; anything
    else (including a payload pruned to the admission stub, which
    has no logs path) fails closed to no attribution.
    """
    if not isinstance(payload, dict):
        return None
    try:
        logs = payload["params"]["result"]["value"]["logs"]
    except (KeyError, TypeError):
        return None
    if isinstance(logs, list) and all(
            isinstance(line, str) for line in logs):
        return logs
    return None


def _amm_scoped_program_data(logs: list[str]):
    """Yield base64 payloads of `Program data:` lines emitted while
    the PumpSwap program is on top of the invocation stack.

    Events of other programs (and aggregator wrappers logging at
    their own stack level) are not the AMM's events and are never
    attributed to it.
    """
    stack: list[str] = []
    for line in logs:
        if line.startswith("Program ") and " invoke [" in line:
            parts = line.split(" ")
            if len(parts) >= 3:
                stack.append(parts[1])
        elif line.startswith("Program ") and (
                " success" in line or " failed" in line):
            parts = line.split(" ")
            if len(parts) >= 3:
                program_id = parts[1]
                if program_id in stack:
                    while stack and stack[-1] != program_id:
                        stack.pop()
                    if stack:
                        stack.pop()
        elif line.startswith("Program data: ") and stack \
                and stack[-1] == PUMPSWAP_PROGRAM_ID:
            yield line[len("Program data: "):].strip()


def _b58(raw: bytes, offset: int) -> str | None:
    chunk = raw[offset:offset + _PUBKEY_BYTES]
    if len(chunk) != _PUBKEY_BYTES:
        return None
    return b58encode(chunk)


def extract_attributions(payload: Any) -> list[dict]:
    """Parse the reception attributions of one log notification.

    Returns one entry per distinct pool touched by the
    transaction's PumpSwap events. A create-pool event for a pool
    wins over trade events for the same pool (it carries the
    mints directly). Malformed payloads and events fail closed:
    they simply contribute no attribution.
    """
    logs = notification_logs(payload)
    if logs is None:
        return []
    by_pool: dict[str, dict] = {}
    for encoded in _amm_scoped_program_data(logs):
        try:
            raw = base64.b64decode(encoded, validate=True)
        except (ValueError, TypeError):
            continue
        if len(raw) < 8:
            continue
        discriminator = raw[:8]
        if discriminator in (BUY_EVENT_DISCRIMINATOR,
                             SELL_EVENT_DISCRIMINATOR):
            pool = _b58(raw, TRADE_EVENT_POOL_OFFSET)
            if pool is None or pool in by_pool:
                continue
            by_pool[pool] = {
                "pool_address": pool,
                "base_mint": None,
                "quote_mint": None,
                "mint": None,
                "method": METHOD_TRADE_EVENT_POOL,
                "confidence": CONFIDENCE_POOL_MAPPED,
            }
        elif discriminator == CREATE_POOL_EVENT_DISCRIMINATOR:
            base_mint = _b58(raw, CREATE_POOL_BASE_MINT_OFFSET)
            quote_mint = _b58(raw, CREATE_POOL_QUOTE_MINT_OFFSET)
            pool = _b58(raw, CREATE_POOL_POOL_OFFSET)
            if base_mint is None or quote_mint is None or pool is None:
                continue
            if base_mint == quote_mint or pool in (
                    base_mint, quote_mint):
                continue
            mint, _resolved_quote = _resolve_trade_and_quote_mints(
                {"base_mint": base_mint, "quote_mint": quote_mint},
                "create_pool")
            by_pool[pool] = {
                "pool_address": pool,
                "base_mint": base_mint,
                "quote_mint": quote_mint,
                "mint": mint,
                "method": METHOD_CREATE_POOL_EVENT,
                "confidence": CONFIDENCE_DIRECT,
            }
    return list(by_pool.values())


def attribution_rows(
    *, provider_id: str, signature: str, slot: int, program_id: str,
    payload: Any, received_at: datetime,
) -> list[tuple]:
    """UPSERT-ready rows for one persisted raw notification."""
    if program_id != PUMPSWAP_PROGRAM_ID:
        return []
    return [
        (signature, provider_id, program_id, entry["pool_address"],
         entry["base_mint"], entry["quote_mint"], entry["mint"],
         entry["method"], entry["confidence"], slot, received_at)
        for entry in extract_attributions(payload)
    ]


UPSERT_SQL = """INSERT INTO collector_reception_attributions
                   (signature, provider_id, program_id, pool_address,
                    base_mint, quote_mint, mint, method, confidence,
                    slot, received_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                ON CONFLICT (signature, provider_id, pool_address)
                DO NOTHING"""


async def persist_attribution_rows(pool, rows: list[tuple]) -> int:
    """Write attribution rows in one statement batch.

    Reception calls this only after the raw rows are durable; a
    failure here loses nothing (the caller logs and continues),
    exactly like stream launch registration (batch 57).
    """
    if not rows:
        return 0
    async with pool.acquire() as conn:
        await conn.executemany(UPSERT_SQL, rows)
    return len(rows)


# M3-guided claim (phase in worker.reprocess_pending): pending rows
# whose reception attribution resolves to the graduated universe.
# Resolution is pair-driven: the bounded prefilter of recent
# attributions names a few hundred pools, their latest snapshot
# (pair index) names the mint, and the mint's own latest snapshot
# must clear the same volume floor the graduated shadow judges
# with -- the claim never widens the universe, it only reaches the
# shadow's own mints' trades sooner. Open watchlist episodes (when
# the watchlist table exists) are targets on the same terms.
# $1 = batch, $2 = program_id, $3 = attribution window seconds,
# $4 = prefilter, $5 = min volume_h1_usd, $6 = universe snapshot
# max age minutes, $7 = excluded quote mints.
_WATCHLIST_TARGET_SQL = """
        OR EXISTS (
          SELECT 1 FROM paper_graduated_watchlist w
          WHERE w.left_at IS NULL
            AND (w.mint = r2.mint OR w.pair_address = r2.pool_address)
        )"""


def m3_claim_sql(include_watchlist: bool) -> str:
    watchlist = _WATCHLIST_TARGET_SQL if include_watchlist else ""
    return f"""WITH recent_attr AS MATERIALIZED (
     SELECT a.signature, a.provider_id, a.pool_address, a.mint
     FROM collector_reception_attributions a
     WHERE a.program_id=$2
       AND a.received_at >= now() - ($3::int * interval '1 second')
     ORDER BY a.received_at DESC
     LIMIT $4
   ), pair_mints AS MATERIALIZED (
     -- A LATERAL LIMIT 1 probe per distinct pool: a DISTINCT ON
     -- join reads each pair's whole snapshot history (~74 rows
     -- and ~157 ms per pool measured), the probe stops at the
     -- newest row (~0.04 ms per pool).
     SELECT p.pool_address, s.token_mint
     FROM (SELECT DISTINCT pool_address FROM recent_attr) p
     CROSS JOIN LATERAL (
       SELECT s.token_mint
       FROM collector_market_snapshots s
       WHERE s.pair_address = p.pool_address
         AND s.dex_id='pumpswap' AND s.target_is_base=TRUE
       ORDER BY s.observed_at DESC, s.snapshot_id DESC
       LIMIT 1
     ) s
   ), resolved AS MATERIALIZED (
     SELECT ra.signature, ra.provider_id, ra.pool_address,
            COALESCE(ra.mint, pm.token_mint) AS mint
     FROM recent_attr ra
     LEFT JOIN pair_mints pm ON pm.pool_address = ra.pool_address
   ), target_sigs AS MATERIALIZED (
     SELECT DISTINCT r2.signature, r2.provider_id
     FROM resolved r2
     WHERE r2.mint IS NOT NULL
       AND r2.mint <> ALL($7::text[])
       AND (
         (SELECT s.volume_h1_usd
          FROM collector_market_snapshots s
          WHERE s.token_mint=r2.mint AND s.dex_id='pumpswap'
            AND s.target_is_base=TRUE
            AND s.observed_at >= now()-($6::int*interval '1 minute')
          ORDER BY s.observed_at DESC, s.snapshot_id DESC
          LIMIT 1) >= $5
         {watchlist}
       )
   )
   SELECT r.id, r.provider_id, r.signature, r.slot, r.received_at
   FROM target_sigs ts
   JOIN collector_raw_notifications r
     ON r.provider_id = ts.provider_id
    AND r.signature = ts.signature
    AND r.program_id = $2
   WHERE r.decode_status IN ('pending','transaction_unavailable')
     AND r.retry_exhausted=FALSE AND r.decode_attempts < 20
     AND NOT (r.id = ANY($8::bigint[]))
     AND NOT (r.signature = ANY($9::text[]))
     AND (
       r.last_decode_attempt_at IS NULL
       OR r.last_decode_attempt_at < now() - make_interval(
            secs => LEAST(300.0, 30.0 * power(2.0, LEAST(r.decode_attempts, 4)))
          )
     )
   ORDER BY r.received_at DESC, r.id DESC
   LIMIT $1 FOR UPDATE OF r SKIP LOCKED"""


M3_CLAIM_SQL = m3_claim_sql(True)
M3_CLAIM_SQL_NO_WATCHLIST = m3_claim_sql(False)

_WATCHLIST_REGCLASS = "paper_graduated_watchlist"
_watchlist_present_cache: tuple[float, bool] | None = None
WATCHLIST_CHECK_TTL_SECONDS = 300.0


async def watchlist_table_present(conn) -> bool:
    """Whether the graduated watchlist table exists yet.

    The watchlist ships in a parallel front (migration 164); this
    batch's merge is sequenced after it, but the claim must not
    break if that ordering ever changes: the check is cached for
    a few minutes and the no-watchlist SQL is used meanwhile.
    """
    global _watchlist_present_cache
    now = time.monotonic()
    if _watchlist_present_cache is not None:
        checked_at, present = _watchlist_present_cache
        if now - checked_at < WATCHLIST_CHECK_TTL_SECONDS:
            return present
    rows = await conn.fetch(
        "SELECT to_regclass($1) IS NOT NULL AS present",
        _WATCHLIST_REGCLASS)
    present = bool(rows) and bool(rows[0]["present"])
    _watchlist_present_cache = (now, present)
    return present


PRUNE_SQL = """DELETE FROM collector_reception_attributions
               WHERE received_at < now() - ($1::int * interval '1 hour')"""

_last_prune_monotonic = 0.0
PRUNE_INTERVAL_SECONDS = 900.0


async def prune_attributions(conn, retention_hours: int) -> int:
    """Bounded-retention prune of the index, throttled by callers'
    cycles: the index only serves selection of recent pending
    rows, so rows older than the retention window are dead weight.
    Returns the number of rows deleted (0 when throttled)."""
    global _last_prune_monotonic
    now = time.monotonic()
    if now - _last_prune_monotonic < PRUNE_INTERVAL_SECONDS:
        return 0
    _last_prune_monotonic = now
    result = await conn.execute(PRUNE_SQL, retention_hours)
    try:
        return int(str(result).rsplit(" ", 1)[-1])
    except (ValueError, IndexError):
        return 0
