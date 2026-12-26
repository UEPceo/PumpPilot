"""Autonomous candidate discovery and conservative preselection queue.

The queue is informational only: it cannot authorize an entry. Full Rust StrategyInput
construction and execution-readiness validation remain separate mandatory gates.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import time
from decimal import Decimal, InvalidOperation

from collector.balance_deltas import QUOTE_MINTS
from collector.funding_links_sql import related_membership_sql
from collector.gecko_ohlcv import (
    contiguous_candle_suffix_sql, sticky_best_pair_sql,
)
from collector.provider_pair import configured_provider_ids

LOG = logging.getLogger("pumppilot.candidate_discovery")
DISCOVERY_INTERVAL_SECONDS = 10
# Batch 9: pending retry may decode up to 900 s after receipt;
# a 10 min received_at lookback made a create decoded at 12 min
# invisible to discovery forever. 20 min covers retry horizon.
CANDIDATE_LOOKBACK_MINUTES = 20
# The Jupiter poller refreshes sell quotes every 30 s, so a 3 s freshness bar
# rejected almost every candidate on quote age alone. 30 s matches the
# poller cadence; the daemon still re-validates with a fresh quote before
# Enter (it requests one whenever the rugpull screen is the only blocker),
# and the strategy's own exitability stage is untouched.
SELL_QUOTE_MAX_AGE_MS = 30_000
EXCLUDED_QUOTE_MINTS = tuple(QUOTE_MINTS)
# Hot set (awaiting_engine_input) cap, sized from the shared free-tier
# budgets with slack, not at the mathematical boundary (2026-12-17
# production: hot=4, evidence_validated=0 sustained). Token-risk
# refreshes 2 mints/min and authority evidence must be <=120 s old:
# 4 mints cycle in exactly 120 s (zero slack for RPC queueing). Each
# token-risk mint also costs 2 holder-sample RPCs/provider, so one
# 2-mint cycle is 6 background grants/provider (~45 s span at the
# 8/min background share) plus the 60 s sleep: period ~100 s, and
# only ~2 mints can hold simultaneously fresh authority+holders.
# Slot coverage needs 3 launch slots/mint at 4 slots/min
# (6 slots = 2 batches), route quotes 2 Jupiter turns/mint and
# sell-depth ladders 5 turns/mint against a keyless gateway capacity
# of ~28 turns/min shared with entry/exit quotes. Background RPC is
# ~8 grants/min/provider (40 total, decode:background 4:1): token risk
# 2 mints x (authority+holder) = 4, slot coverage 4 getBlock = 4,
# which saturates it; route-quote authority therefore reuses fresh
# token-risk observations instead of re-observing quorum. Members keep
# their slot for an 8-minute lease (hot_since_at) instead of being
# re-ranked by score every 10 s discovery cycle, so producers can
# finish refreshing one provable set before it rotates; the lease must
# exceed slot-coverage completion (3 batches x ~90 s cycle) plus one
# full freshness window.
HOT_SET_MAX = 2
HOT_LEASE_MINUTES = 8
# Router DB cost (2026-12-23 batch 4, production load 12-17 with
# Postgres at ~325% CPU after #706): the eligibility funnel counts
# are pure logging, yet recomputing them (quotable x3 EXISTS,
# known-irrecoverable, coverage per awaiting mint) on every 10 s
# maintenance + discovery route rivalled the router itself. Counts
# are cached for a minute and labelled with their age in the log;
# the router still runs every cycle. Maintenance also skips a
# route discovery just performed (<8 s ago): expire+route there is
# a duplicate, and if discovery hangs/fails the stamp ages out and
# maintenance resumes on its next tick.
HOT_ELIGIBILITY_COUNTS_CACHE_SECONDS = 60.0
HOT_ROUTER_MAINTENANCE_MIN_INTERVAL_SECONDS = 8.0
# Router budget above the worker pool's 10 s command timeout
# (batch 7): routing is the only path into the hot set, and a
# cold-cache cycle that needs 11 s must finish instead of leaving
# hot empty forever (2026-12-23: expire_route=10.2 s TimeoutError
# every cycle, hot_received=0 sustained). Bounded well under the
# 8-minute lease; the funding seq-scan that made it slow is fixed
# in funding_links_sql, this is the resilience margin. The
# eligibility counts are pure logging: a counts failure/timeout
# must never block routing, so they get a short budget and fall
# back to the stale cache (or unknown) while the router runs.
HOT_ROUTER_TIMEOUT_SECONDS = 25
HOT_ELIGIBILITY_COUNTS_TIMEOUT_SECONDS = 5
_HOT_ELIGIBILITY_COUNTS_CACHE: dict = {}
_LAST_HOT_ROUTE_AT: float | None = None

# Resilient discovery (2026-12-23 batch 6): the awaiting/hot refresh
# and the new-mint scan are separate fetches with separate budgets,
# so a heavy new-mint aggregate timing out can no longer starve the
# refresh that keeps the hot set's evidence current (and vice
# versa). After DISCOVERY_DEGRADED_AFTER_FAILURES consecutive failed
# cycles the loop switches to degraded scope: refresh-only, reduced
# limit, full per-mint evidence (absent evidence stays marked
# missing by assess_candidate, never fabricated), which keeps the
# hot set routed while the database recovers. Expiry is suspended
# while discovery is unhealthy (see expire_stale_candidates): a
# discovery outage must not empty the queue and collapse the funnel
# to received=0 while eligible mints sit in it; stale evidence is
# still judged by every downstream freshness gate, and queue
# presence never authorizes an entry.
DISCOVERY_DEGRADED_AFTER_FAILURES = 3
DISCOVERY_DEGRADED_LIMIT = 20
DISCOVERY_REFRESH_SHARE = 0.7
DISCOVERY_HEALTHY_WINDOW_SECONDS = 120.0
_LAST_DISCOVERY_SUCCESS_AT: float | None = None
_DISCOVERY_CONSECUTIVE_FAILURES = 0


class DiscoveryStageError(RuntimeError):
    """One discovery stage failed; carries stage name + stage timings.

    The loop log names the failing stage and how long each stage
    took, instead of a bare error_type that cannot distinguish a
    refresh timeout from an upsert or router failure.
    """

    def __init__(self, stage: str, timings_ms: dict, original: BaseException):
        super().__init__(f"candidate_discovery_stage_failed:{stage}")
        self.stage = stage
        self.timings_ms = dict(timings_ms)
        self.original = original


def note_discovery_success(now: float | None = None) -> None:
    global _LAST_DISCOVERY_SUCCESS_AT, _DISCOVERY_CONSECUTIVE_FAILURES
    _LAST_DISCOVERY_SUCCESS_AT = time.monotonic() if now is None else now
    _DISCOVERY_CONSECUTIVE_FAILURES = 0


def note_discovery_failure() -> int:
    global _DISCOVERY_CONSECUTIVE_FAILURES
    _DISCOVERY_CONSECUTIVE_FAILURES += 1
    return _DISCOVERY_CONSECUTIVE_FAILURES


def discovery_degraded(failures: int | None = None) -> bool:
    count = (_DISCOVERY_CONSECUTIVE_FAILURES if failures is None
             else failures)
    return count >= DISCOVERY_DEGRADED_AFTER_FAILURES


def discovery_unhealthy(now: float | None = None) -> bool:
    """True when refresh has not succeeded recently after failures.

    Before the first recorded failure the process may simply be
    starting, so expiry keeps its ordinary behaviour; once cycles
    are failing and the last success ages past the healthy window,
    expiry suspends instead of draining the queue.
    """
    if _DISCOVERY_CONSECUTIVE_FAILURES <= 0:
        return False
    checked_at = time.monotonic() if now is None else now
    if _LAST_DISCOVERY_SUCCESS_AT is None:
        return True
    return (checked_at - _LAST_DISCOVERY_SUCCESS_AT
            > DISCOVERY_HEALTHY_WINDOW_SECONDS)

# Maturity: evidence validation needs 35 one-minute candles, i.e. a
# mint at least ~35 minutes old, but the hot lease is only 8 minutes.
# The reachability layer (2026-12-17) optimised quotable \u2229
# launch-complete without asking whether maturity was reachable
# inside the lease, so freshly repaired young mints (candles=0)
# burned the whole lease plus the holder-sample quota while mature
# candidates waited outside (2026-12-18). A mint is maturity-
# reachable when it already has the candles, is already old enough
# for them to exist, or will mature inside the lease with a buffer
# to spare (lease 8m - buffer 2m = matures within 6m, so at least
# 35-6=29 candles already). Thresholds are unchanged: this only
# ranks who can possibly validate first. Partials without
# created_at can only prove maturity through the candle count
# (NULL created_at makes the age clauses NULL, never true).
MATURITY_CANDLES_1M = 35
MATURITY_AGE_MINUTES = 35
MATURITY_LEASE_BUFFER_MINUTES = 2
MATURITY_REACHABLE_WITHIN_MINUTES = (
    HOT_LEASE_MINUTES - MATURITY_LEASE_BUFFER_MINUTES)
MATURITY_NEAR_CANDLES_1M = (
    MATURITY_CANDLES_1M - MATURITY_REACHABLE_WITHIN_MINUTES)


def maturity_reachable_sql(queue_alias: str = "q",
                           launch_alias: str = "l") -> str:
    """Shared maturity-reachable predicate for router and producers.

    ``queue_alias`` is the paper_candidate_queue row (candles_1m_count)
    and ``launch_alias`` the token_launches row (created_at, may be a
    LEFT JOIN: a missing/partial launch without created_at can only
    qualify through candles). Aliases are code constants, never input.
    """
    if not queue_alias.isidentifier() or not launch_alias.isidentifier():
        raise ValueError("maturity_reachable_alias_invalid")
    return f"""({queue_alias}.candles_1m_count>={MATURITY_CANDLES_1M}
      OR {launch_alias}.created_at
           <= now()-interval '{MATURITY_AGE_MINUTES} minutes'
      OR ({launch_alias}.created_at
            + interval '{MATURITY_AGE_MINUTES} minutes'
            <= now()+interval '{MATURITY_REACHABLE_WITHIN_MINUTES} minutes'
          AND {queue_alias}.candles_1m_count>={MATURITY_NEAR_CANDLES_1M}))"""


MATURITY_REACHABLE_SQL = maturity_reachable_sql()

# Quotable predicates mirror the envelope producers exactly
# (collector/api.py quote_is_fresh + _sec_curve_quote, execution_venue
# validation): a fresh (<=120 s) size-specific quote the envelope
# would accept. Curve rows must additionally carry the fee-complete
# net payload with complete chain costs; Jupiter rows must carry
# complete network+transfer fees and positive in/out amounts. These
# fragments are shared by the hot router, its funnel counts and
# launch repair so "quotable" means one thing everywhere. Alias q is
# the paper_candidate_queue row.
CURVE_QUOTABLE_EXISTS_SQL = """EXISTS (
    SELECT 1 FROM pumpfun_curve_quotes cq
    WHERE cq.mint=q.mint
      AND cq.provider_quorum=TRUE AND cq.fee_schedule_complete=TRUE
      AND cq.curve_complete=FALSE AND cq.quote_mint IS NULL
      AND cq.net_quote_payload IS NOT NULL
      AND cq.net_quote_payload->>'venue'='pump_bonding_curve'
      AND cq.net_quote_payload->'execution_ready'='false'::jsonb
      AND cq.net_quote_payload->'chain_costs'->>'execution_costs_complete'='true'
      AND cq.net_quote_payload->'chain_costs'->>'cash_requirements_complete'='true'
      AND cq.observed_at >= now()-interval '120 seconds'
      AND cq.observed_at <= now()
  )"""
ROUTE_QUOTABLE_EXISTS_SQL = """EXISTS (
    SELECT 1 FROM collector_jupiter_route_quotes jq
    WHERE jq.mint=q.mint
      AND jq.observed_at >= now()-interval '120 seconds'
      AND jq.observed_at <= now()
      AND jq.network_fees_complete=TRUE
      AND jq.transfer_fee_complete=TRUE
      AND jq.buy_out_amount_raw > 0 AND jq.sell_out_amount_raw > 0
  )"""
# PumpSwap graduated pools (boost included, 2026-12-18): the envelope
# accepts a fresh exact-0.03-SOL dual-RPC quote whose payload carries
# the quorum reserves and complete chain costs (execution_venue
# recomputes it exactly; SQL mirrors the cheap predicates).
PUMPSWAP_QUOTABLE_EXISTS_SQL = """EXISTS (
    SELECT 1 FROM pumpfun_pumpswap_quotes pq
    WHERE pq.mint=q.mint
      AND pq.quote_input_raw=30000000
      AND pq.quote_payload->'execution_ready'='false'::jsonb
      AND pq.quote_payload->'costs_complete'='true'::jsonb
      AND pq.quote_payload->'cash_requirements_complete'='true'::jsonb
      AND pq.quote_payload->'priority_fee_error'='null'::jsonb
      AND pq.quote_payload ? 'boost_sigma_raw'
      AND pq.quote_payload ? 'effective_quote_reserves_raw'
      AND pq.quote_payload ? 'real_quote_reserves_raw'
      AND (pq.quote_payload->>'sell_quote_net_raw')::bigint > 0
      AND pq.observed_at >= now()-interval '120 seconds'
      AND pq.observed_at <= now()
  )"""
QUOTABLE_EXISTS_SQL = (
    f"({CURVE_QUOTABLE_EXISTS_SQL} OR {ROUTE_QUOTABLE_EXISTS_SQL}"
    f" OR {PUMPSWAP_QUOTABLE_EXISTS_SQL})")
# Venue traits no producer can quote today, proven by the curve/PumpSwap
# poll state: special-fee (mayhem/cashback) pools are rejected by the
# PumpSwap producer and Jupiter does not route them, and a non-SOL
# quote mint is rejected by the curve producer. Boost pools left this
# set on 2026-12-18 when the PumpSwap producer learned their reserve
# semantics. Promoting such a mint burned the whole 8-minute hot lease
# on an empty intersection while quotable young mints sat partial
# outside the hot set (2026-12-17 22:32 UTC).
# Both producers record the real venue's poll state (curve loop and
# PumpSwap loop cross-record, 2026-12-18), so a special-fee verdict
# proven by either one counts: reading only the curve table missed
# PumpSwap-proven non-quotable mints and burned hot leases on them.
# Terminal venue verdicts (2026-12-23 batch 3): the only outcomes a
# quote producer may cross-record into the other venue's poll state.
# A non-terminal cross-record (ok/transient) overwrote the owning
# producer's schedule (next_attempt_at/backoff) with the visitor's
# cadence, so the curve owner could be parked by a PumpSwap probe
# (and vice versa) while its own quote aged out. Each mint has one
# owning producer by proven venue; only a terminal verdict proven
# by either side is shared, because KNOWN_NONQUOTABLE reads both
# tables and must not miss it.
TERMINAL_QUOTE_OUTCOMES = (
    "pumpswap_special_fee_mode_not_supported",
    "pump_curve_non_sol_quote_not_supported",
)


def is_terminal_quote_outcome(outcome: str) -> bool:
    return outcome in TERMINAL_QUOTE_OUTCOMES


_TERMINAL_QUOTE_OUTCOMES_SQL = ",".join(
    f"'{outcome}'" for outcome in TERMINAL_QUOTE_OUTCOMES)
KNOWN_NONQUOTABLE_EXISTS_SQL = f"""(
    EXISTS (
      SELECT 1 FROM pump_quote_poll_state ps
      WHERE ps.mint=q.mint
        AND ps.last_result IN ({_TERMINAL_QUOTE_OUTCOMES_SQL}))
    OR EXISTS (
      SELECT 1 FROM pumpswap_quote_poll_state pps
      WHERE pps.mint=q.mint
        AND pps.last_result IN ({_TERMINAL_QUOTE_OUTCOMES_SQL}))
  )"""


def demand_flow_lateral_sql(mint_expr: str, creator_expr: str,
                            provider_a_expr: str,
                            provider_b_expr: str) -> str:
    """Gate-identical organic/unique demand counts as a LATERAL.

    Mirrors collector/api.py _sec_launch_flow exactly (2026-12-23
    batch 3): the router and the hot-activity focus counted every
    dual-source buyer, including the creator, creator-related
    wallets (dual-agreement funding + provider-confirmed graph
    edges) and current-window wash round-trippers (sold >=80% of
    bought in 5m, inventory-matched), so a mint could jump the hot
    queue / hold decode focus on demand the gate then counted as
    zero. Unknown related set (creator unknown or the funding
    >2000 / graph >500 fetch would truncate) yields NULL counts,
    never a partial count: ranking comparisons against NULL are
    false, so such a mint neither jumps nor is proven-dead.
    Expressions are trusted SQL fragments (columns/params), never
    user input. Returns one row: organic_buyers_30s,
    unique_buyers_5m.
    """
    # Related membership, not enumeration (2026-12-23 batch 8):
    # the enumerated related set truncated permanently once a
    # hyperactive creator passed 2000 funding pairs / 500 graph
    # edges (the funding table only grows), so every future mint
    # of theirs read demand NULL forever. Membership probes
    # classify each observed buyer exactly at any degree; unknown
    # now means only an unknown creator.
    membership_sql = related_membership_sql(creator_expr, "b.actor_wallet")
    return f"""(WITH related_known AS (
                 SELECT ({creator_expr} IS NOT NULL
                         AND {creator_expr} <> '') AS known
               ), events AS (
                 SELECT e.signature, e.event_index, e.program_id,
                        e.actor_wallet, e.relation, e.slot,
                        COALESCE(e.observed_at,e.received_at)
                          AS observed_at,
                        d.token_delta_raw, d.fee_payer_wallet
                 FROM collector_decoded_events e
                 JOIN collector_event_balance_deltas d
                   ON d.signature=e.signature
                  AND d.event_index=e.event_index
                  AND d.program_id=e.program_id AND d.mint=e.mint
                  AND d.actor_wallet=e.actor_wallet
                  AND d.relation=e.relation
                  AND d.direction_consistent=TRUE
                  AND d.balance_status IN ('complete','quote_delta_missing')
                  AND ((e.relation='bought' AND d.token_delta_raw>0)
                       OR (e.relation='sold' AND d.token_delta_raw<0))
                 WHERE e.mint={mint_expr}
                   AND e.relation IN ('bought','sold')
                   AND COALESCE(e.observed_at,e.received_at)
                         >= now()-interval '5 minutes'
                   AND COALESCE(e.observed_at,e.received_at) <= now()
                   AND EXISTS (SELECT 1
                        FROM collector_decoded_event_sources s
                        WHERE s.signature=e.signature
                          AND s.event_index=e.event_index
                          AND s.program_id=e.program_id
                          AND s.provider_id={provider_a_expr}
                          AND s.slot=e.slot
                          AND s.mint=e.mint
                          AND s.actor_wallet=e.actor_wallet
                          AND s.relation=e.relation)
                   AND EXISTS (SELECT 1
                        FROM collector_decoded_event_sources s
                        WHERE s.signature=e.signature
                          AND s.event_index=e.event_index
                          AND s.program_id=e.program_id
                          AND s.provider_id={provider_b_expr}
                          AND s.slot=e.slot
                          AND s.mint=e.mint
                          AND s.actor_wallet=e.actor_wallet
                          AND s.relation=e.relation)
               ), quarantined AS (
                 -- Batch 10 intra-tx wash: the delta is net per
                 -- owner/tx, so buy+sell in one signature used to
                 -- count the buy as organic and silently drop the
                 -- sell. Any actor with >1 swap of this mint in one
                 -- signature, or swaps on both sides of one
                 -- signature, is quarantined from demand entirely.
                 -- Judged on raw decoded swaps, not the filtered
                 -- events: the intra-tx sell is direction_mismatch
                 -- and never reaches events, which is exactly how
                 -- it used to hide.
                 SELECT actor_wallet FROM collector_decoded_events
                 WHERE mint={mint_expr} AND relation IN ('bought','sold')
                   AND COALESCE(observed_at,received_at)
                         >= now()-interval '5 minutes'
                 GROUP BY signature, actor_wallet
                 HAVING COUNT(*) > 1
                     OR COUNT(DISTINCT relation) > 1
                 UNION
                 -- Batch 11: a known sell that is single-source or
                 -- delta-incomplete never reaches events, so the
                 -- actor counted organic while the sell was known.
                 -- Quarantine until dual proof completes it (then
                 -- it enters matched_sold and judges wash itself).
                 SELECT actor_wallet FROM collector_decoded_events e2
                 WHERE e2.mint={mint_expr} AND e2.relation='sold'
                   AND COALESCE(e2.observed_at,e2.received_at)
                         >= now()-interval '5 minutes'
                   AND NOT EXISTS (SELECT 1 FROM events ev
                     WHERE ev.signature=e2.signature
                       AND ev.actor_wallet=e2.actor_wallet
                       AND ev.relation='sold')
               ), deduped AS (
                 -- One net delta per (signature, actor): the same
                 -- owner-net delta attached to N instructions used
                 -- to multiply bought/matched_sold by N.
                 SELECT DISTINCT ON (signature, actor_wallet, relation)
                        signature, event_index, program_id,
                        actor_wallet, relation, slot, observed_at,
                        token_delta_raw, fee_payer_wallet
                 FROM events
                 ORDER BY signature, actor_wallet, relation,
                          event_index, program_id
               ), ordered AS (
                 SELECT actor_wallet, relation, token_delta_raw,
                        SUM(token_delta_raw) OVER (
                          PARTITION BY actor_wallet
                          ORDER BY slot, observed_at,
                            CASE WHEN relation='bought' THEN 0 ELSE 1 END,
                            signature, event_index, program_id
                          ROWS UNBOUNDED PRECEDING) AS prefix
                 FROM deduped
               ), per_actor AS (
                 SELECT actor_wallet,
                        COALESCE(SUM(token_delta_raw) FILTER (
                          WHERE relation='bought'),0) AS bought,
                        LEAST(
                          COALESCE(SUM(token_delta_raw) FILTER (
                            WHERE relation='bought'),0),
                          COALESCE(-SUM(token_delta_raw) FILTER (
                            WHERE relation='sold'),0)
                            + LEAST(MIN(prefix),0)) AS matched_sold
                 FROM ordered GROUP BY actor_wallet
               ), transfer_out AS (
                 -- Batch 11 cross-wallet: buy -> transfer -> sell
                 -- elsewhere. Dual-agreement SPL transfers out of
                 -- an observed buyer count as exit (excluding the
                 -- SPL leg of a deduped sell signature itself).
                 SELECT fl.source_wallet AS actor_wallet,
                        SUM(fl.amount_raw) AS amount
                 FROM collector_wallet_funding_links fl
                 WHERE fl.transfer_kind='spl_token'
                   AND fl.asset_mint={mint_expr}
                   AND fl.provider_agreement_count>=2
                   AND fl.observed_at >= now()-interval '5 minutes'
                   AND fl.source_wallet IN (SELECT actor_wallet FROM per_actor)
                   AND NOT EXISTS (SELECT 1 FROM deduped dd
                     WHERE dd.signature=fl.signature
                       AND dd.actor_wallet=fl.source_wallet
                       AND dd.relation='sold')
                 GROUP BY fl.source_wallet
               ), wash AS (
                 SELECT actor_wallet FROM per_actor
                 WHERE bought > 0 AND matched_sold * 100 >= bought * 80
                 UNION
                 SELECT pa.actor_wallet FROM per_actor pa
                 JOIN transfer_out t ON t.actor_wallet=pa.actor_wallet
                 WHERE pa.bought > 0
                   AND LEAST(pa.bought, pa.matched_sold + t.amount)
                         * 100 >= pa.bought * 80
               ), cross_wash AS (
                 -- Fee-payer cluster: >=2 buyers sharing a payer
                 -- whose aggregate exit is >=80% of aggregate
                 -- bought (A buys, B sells, one payer), plus any
                 -- buyer whose payer is the creator.
                 SELECT DISTINCT dd.actor_wallet
                 FROM deduped dd
                 WHERE dd.relation='bought'
                   AND dd.fee_payer_wallet IS NOT NULL
                   AND (dd.fee_payer_wallet = {creator_expr}
                        OR dd.fee_payer_wallet IN (
                          SELECT d2.fee_payer_wallet FROM deduped d2
                          JOIN per_actor pa2
                            ON pa2.actor_wallet=d2.actor_wallet
                          WHERE d2.relation='bought'
                            AND d2.fee_payer_wallet IS NOT NULL
                          GROUP BY d2.fee_payer_wallet
                          HAVING COUNT(DISTINCT d2.actor_wallet) >= 2
                             AND SUM(pa2.bought) > 0
                             AND SUM(pa2.matched_sold) * 100
                                   >= SUM(pa2.bought) * 80))
               ), related_actors AS (
                 -- Classify each distinct observed buyer once, not
                 -- per event row and never by enumerating the
                 -- creator's whole related set (batch 8).
                 SELECT b.actor_wallet FROM (
                   SELECT DISTINCT actor_wallet FROM events
                   WHERE relation='bought') b
                 WHERE {membership_sql}
               )
               SELECT
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.observed_at >= now()-interval '30 seconds'
                       AND e.actor_wallet <> {creator_expr}
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM cross_wash)
                   ) END AS organic_buyers_30s,
                 CASE WHEN (SELECT known FROM related_known) THEN
                   COUNT(DISTINCT e.actor_wallet) FILTER (
                     WHERE e.relation='bought'
                       AND e.actor_wallet <> {creator_expr}
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM related_actors)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM wash)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM quarantined)
                       AND e.actor_wallet NOT IN
                             (SELECT actor_wallet FROM cross_wash)
                   ) END AS unique_buyers_5m
               FROM events e)"""


def activity_buys_m5_sql(queue_alias: str = "q") -> str:
    """Proven-activity buys_m5: max over liquid pairs, latest window.

    The old latest-snapshot-any-pair read let a dust pair's stale/low
    buys_m5 (or a dust pair's inflated count) rank the mint
    (2026-12-18). Only pairs with real liquidity count
    (liquidity_usd>=50, the PumpSwap producer's own floor), only
    snapshots within 60 s of the mint's latest snapshot (one poll
    batch, not a 10-minute-old spike), and the max across those
    liquid pairs is the mint's proven activity. NULL when no liquid
    pair snapshot is fresh: unknown never evicts or demotes.
    """
    if not queue_alias.isidentifier():
        raise ValueError("activity_buys_alias_invalid")
    return f"""(SELECT MAX(ms.buys_m5)
            FROM collector_market_snapshots ms
            WHERE ms.token_mint={queue_alias}.mint
              AND ms.target_is_base=TRUE
              AND ms.liquidity_usd>=50
              AND ms.observed_at >= now()-interval '10 minutes'
              AND ms.observed_at <= now()
              AND ms.observed_at >= (
                SELECT MAX(ms2.observed_at)
                FROM collector_market_snapshots ms2
                WHERE ms2.token_mint={queue_alias}.mint
                  AND ms2.target_is_base=TRUE
                  AND ms2.observed_at <= now())
                - interval '60 seconds')"""


ACTIVITY_BUYS_M5_SQL = activity_buys_m5_sql()
# Launch fields need dual coverage of created_slot AND +1/+2
# (snipers window); tiering on +0 alone promoted mints whose
# remaining slots were archival-unavailable on the free pair.
COVERAGE_COMPLETE_EXISTS_SQL = """(
    SELECT count(*) FROM collector_mint_slot_coverage cov
    WHERE cov.mint=q.mint
      AND cov.slot IN (l.created_slot,l.created_slot+1,l.created_slot+2)
      AND cov.complete=TRUE
  ) = 3"""
# Related bound = observed + (100 - top20_accounted); it can only
# pass <25 when the top-20 accounts for >75% of supply. A dispersed
# mature mint (accounted 1-19% in production) is mathematically
# impossible under that bound, so prefer accounted-reachable mints
# for the lease instead of burning it. Unknown (no sample yet)
# ranks between reachable and proven-unreachable.
ACCOUNTED_TIER_SQL = """COALESCE((
    SELECT CASE WHEN hs.supply_raw > 0 AND (
             SELECT COALESCE(sum((a->>'amount_raw')::numeric),0)
             FROM jsonb_array_elements(hs.accounts) a
           ) * 100 / hs.supply_raw > 75 THEN 0 ELSE 2 END
    FROM collector_holder_sample_observations hs
    WHERE hs.mint=q.mint
    ORDER BY hs.observed_at DESC LIMIT 1
  ), 1)"""

# Known-irrecoverable traits (2026-12-18): a mint whose blocking
# value is already proven cannot validate inside the lease, so it
# must not burn it ahead of recoverable candidates. Only proven
# values count -- unknown (no observation/sample/coverage row) never
# deprioritizes:
# - permanent_delegate=TRUE observed by two distinct providers
#   (critical block until the delegate identity is proven; the
#   extension's presence does not expire),
# - top1 holder >=20% (the preselection concentration limit) in the
#   latest holder sample, excluding the proven venue vault account
#   (authority-owned; identity from collector_venue_vault_observations),
# - a launch slot (created+0/+1/+2) proven block_unavailable
#   (archival-dead on the free pair): launch fields can never
#   complete without that coverage.
KNOWN_IRRECOVERABLE_SQL = """(
    (SELECT count(DISTINCT mao.provider_id)
     FROM collector_mint_authority_observations mao
     WHERE mao.mint=q.mint AND mao.permanent_delegate=TRUE) >= 2
    OR EXISTS (
      SELECT 1 FROM collector_mint_slot_coverage cov
      WHERE cov.mint=q.mint AND cov.complete=FALSE
        AND (cov.gap_reason='block_unavailable'
             -- A first-3-slot row proven by a single witness with
             -- a block gap/disagreement/shape failure cannot
             -- complete dual coverage inside the lease either:
             -- the missing witness is the archival-dead provider.
             OR (cov.gap_reason IN ('provider_block_disagreement',
                                    'block_shape_incomplete')
                 AND (SELECT count(DISTINCT w)
                      FROM unnest(COALESCE(cov.observed_by,
                                           ARRAY[]::text[])) w) < 2)
             -- A launch pair row that exhausted decode retries can
             -- never turn terminal, so coverage can never complete:
             -- named exhausted, same lease consequence as archival.
             OR cov.gap_reason
                  LIKE 'watched_notifications_retry_exhausted%')
        AND cov.slot IN (l.created_slot,l.created_slot+1,l.created_slot+2)
    )
    OR COALESCE((
      -- Creator bought >=20% of supply in the creation slot: immutable
      -- launch risk that blocks forever (bundle flag), so the mint must
      -- not burn the hot lease when alternatives exist (2026-12-18).
      SELECT SUM(d.token_delta_raw) * 100 / MAX(hs.supply_raw) >= 20
      FROM collector_event_balance_deltas d
      JOIN collector_holder_sample_observations hs
        ON hs.mint=q.mint AND hs.supply_raw > 0
      WHERE d.mint=q.mint AND d.actor_wallet=l.creator
        AND d.slot=l.created_slot AND d.relation='bought'
        AND d.token_delta_raw > 0
        AND hs.observed_at = (
          SELECT MAX(hs2.observed_at)
          FROM collector_holder_sample_observations hs2
          WHERE hs2.mint=q.mint)
    ), FALSE)
    OR COALESCE((
      -- Only judged when a vault identity exists to exclude: without
      -- it the largest account may be the venue vault itself, i.e.
      -- concentration ex-vault is unknown and must not deprioritize.
      SELECT MAX((a->>'amount_raw')::numeric) * 100 / MAX(hs.supply_raw) >= 20
      FROM collector_holder_sample_observations hs
      CROSS JOIN LATERAL jsonb_array_elements(hs.accounts) a
      WHERE hs.mint=q.mint AND hs.supply_raw > 0
        AND hs.observed_at = (
          SELECT MAX(hs2.observed_at)
          FROM collector_holder_sample_observations hs2
          WHERE hs2.mint=q.mint)
        AND NOT EXISTS (
          SELECT 1 FROM collector_venue_vault_observations v
          WHERE v.mint=q.mint
            AND a->>'owner' = v.authority
            AND (v.vault_token_account IS NULL
                 OR a->>'token_account' = v.vault_token_account)
        )
        AND EXISTS (
          SELECT 1 FROM collector_venue_vault_observations v2
          WHERE v2.mint=q.mint)
    ), FALSE)
  )"""

# Runs in the discovery transaction after the per-cycle upsert, which
# overwrites candidate_state from assess_candidate every cycle; the lease
# survives because the upsert never touches hot_since_at. Ranking is by
# reachability tier first, quotable \u00d7 maturity-reachable (2026-12-18):
#   0 quotable \u2227 mature, 1 unknown \u2227 mature, 2 quotable \u2227 young,
#   3 unknown \u2227 young, 4 known-non-quotable (poll-proven boost /
#   special-fee / non-SOL venue, any maturity).
# A young quotable mint cannot reach 35 candles inside the 8-minute
# lease, so it must not displace a mature candidate that can validate
# now; it only fills the set when no mature candidate exists. Lease
# stickiness requires maturity (tiers 0-1 are mature by construction),
# so a young member never blocks a mature arrival and a
# known-non-quotable member is evicted as soon as any better tier
# exists. Within a tier, lease-sticky members rank first, then proven
# activity (latest market snapshot buys_m5, <=10 min), then
# created-slot coverage complete (launch fields can populate), then
# old enough for the 5m window, then preselection score. The router
# was blind to activity (2026-12-18): hot mints sat dead at
# buys_m5 5-36 while >=100-buy mints waited outside, and no producer
# can manufacture buyers inside a lease. A sticky lease whose mint
# is proven dead (known buys_m5<20 and zero unique buyers in the
# queue's 5m count) loses stickiness; a missing snapshot never
# evicts. Activity only ranks: every evidence gate is unchanged.
# Proven-dead exclusion (2026-12-19): a mint hot for >=2 min with
# organic_buyers_30s<=2 previously only lost stickiness, kept
# eligibility and was re-leased forever, occupying a hot slot
# (top1 51% / organic 0 in production). It is now excluded from
# the hot set like tier 4. Demotion keeps its hot_since_at stamp
# (only for proven-dead rows) so the exclusion persists across
# cycles instead of resetting the 2 min grace every demotion;
# re-entry is automatic once organic_buyers_30s>=3. A fresh mint
# (no stamp) is never proven-dead. Top1 alone never excludes:
# that stays tier 4 only with a proven vault identity.
# Every other awaiting row is demoted to awaiting_evidence with its lease cleared.
# Blocked/expired rows are never promoted or demoted here. Promotion
# stamps hot_since_at=now() only when it was NULL or the lease had
# expired, so a sticky member's lease is not renewed by merely
# surviving a cycle. This queue cannot authorize an entry; Rust gates
# still judge the real evidence.
HOT_ROUTER_SQL = f"""WITH base AS MATERIALIZED (
    -- Demand lateral bounded to mints whose demand can change the
    -- outcome (2026-12-23 batch 4): the gate-identical lateral
    -- (funding + graph + dual-source events + wash window) ran for
    -- every awaiting mint every 10 s, twice (maintenance +
    -- discovery), while production demand was weak (max organic
    -- 6/30 s, unique 7/5 min) and Postgres saturated. It now runs
    -- only for the probed subset below; every other mint ranks
    -- with organic=0 / unique=raw, which preserves every ranking
    -- threshold it could cross at its last discovery refresh
    -- (raw unique<3 cannot reach organic>=3/5/8 or unique>=14, and
    -- the discovery raw count is a superset of the gate count).
    -- A demand surge after that refresh is picked up at the next
    -- discovery refresh (awaiting mints rotate oldest-stamp-first)
    -- or immediately when snapshot activity is already >=120.
    -- Hot/latched mints are always probed, so lease stickiness
    -- and the proven-dead latch judge exact demand; tier 4 is
    -- never probed (it never fills or jumps, and the organic=0
    -- placeholder only retains its latch, the conservative side).
    -- Ranking only: no gate, threshold or quota changes.
    SELECT q.mint,q.candidate_state,q.preselection_score,q.last_seen_at,
           q.hot_since_at,q.candles_1m_count,l.created_at,l.creator,
           q.dual_provider_flow_events,
           q.unique_buyers_5m AS raw_unique_buyers_5m,
           q.unique_buyers_as_of,
           {ACTIVITY_BUYS_M5_SQL} AS buys_m5,
           {QUOTABLE_EXISTS_SQL} AS is_quotable,
           {KNOWN_NONQUOTABLE_EXISTS_SQL} AS is_known_nonquotable,
           {KNOWN_IRRECOVERABLE_SQL} AS is_known_irrecoverable,
           {MATURITY_REACHABLE_SQL} AS is_mature,
           -- Coverage state, not just complete/incomplete
           -- (2026-12-19): 0 = first-3-slots dual coverage
           -- complete, 1 = never attempted (producible inside the
           -- lease), 2 = attempted and still incomplete (single-
           -- provider/block-gap rows included; proven-dead reasons
           -- are already tier 4 via KNOWN_IRRECOVERABLE_SQL).
           CASE WHEN {COVERAGE_COMPLETE_EXISTS_SQL} THEN 0
                WHEN EXISTS (
                  SELECT 1 FROM collector_mint_slot_coverage cov2
                  WHERE cov2.mint=q.mint
                    AND cov2.slot IN (l.created_slot,
                                      l.created_slot+1,
                                      l.created_slot+2))
                THEN 2 ELSE 1 END
             AS coverage_tier,
           {ACCOUNTED_TIER_SQL} AS accounted_tier
    FROM paper_candidate_queue q
    -- A mint whose launch record is partial (creator/created_slot/
    -- created_at missing) can never complete launch-behaviour
    -- fields, which require completeness='complete' plus covered
    -- creation slots; promoting it by score burns the whole hot
    -- lease on a mathematically impossible set (2026-12-17).
    JOIN token_launches l ON l.mint=q.mint
      AND l.completeness='complete'
      AND l.created_slot IS NOT NULL AND l.created_at IS NOT NULL
    WHERE q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
), probed AS MATERIALIZED (
    SELECT mint,creator FROM base
    WHERE NOT is_known_nonquotable AND NOT is_known_irrecoverable
      AND (candidate_state='awaiting_engine_input'
           OR hot_since_at IS NOT NULL
           OR COALESCE(raw_unique_buyers_5m,0) >= 3
           OR unique_buyers_as_of IS NULL
           OR buys_m5 >= 120
           -- Surge trigger (batch 8): a mature mint surging from
           -- raw_unique=2 to the demand bars with buys_m5 40-119
           -- was invisible until the next refresh rotation, longer
           -- than the 30 s organic window. Mature subset only, so
           -- the lateral cost stays bounded.
           OR (is_mature AND buys_m5 >= 40)
           -- Probe-by-age (batch 9): a mature mint whose exact
           -- demand was last measured >30 s ago can surge past
           -- both bars inside one organic window while raw/buys
           -- triggers stay below their cliffs (buys_m5 NULL or
           -- 39, raw_unique=2). Age alone re-probes it; mature
           -- subset bounds the lateral cost.
           OR (is_mature AND unique_buyers_as_of IS NOT NULL
               AND unique_buyers_as_of < now()-interval '30 seconds'))
), flow AS MATERIALIZED (
    -- Gate-identical counts (creator/related/wash excluded, NULL
    -- when the related set is unknown; 2026-12-23 batch 3) for
    -- the probed subset only. MATERIALIZED (batch 7): without it
    -- the planner nested-looped eligible over base and re-ran
    -- this lateral once per (base x probed) pair -- 180 executions
    -- for 4 probed mints in production -- instead of once per
    -- probed mint. Unprobed mints never pay it either way.
    SELECT p.mint,
           f.unique_buyers_5m AS unique_buyers_5m,
           f.organic_buyers_30s AS organic_buyers_30s
    FROM probed p
    JOIN LATERAL {demand_flow_lateral_sql('p.mint', 'p.creator', '$3', '$4')}
      f ON TRUE
), eligible AS (
    SELECT base.*,
           CASE WHEN flow.mint IS NOT NULL
                THEN flow.unique_buyers_5m
                ELSE COALESCE(base.raw_unique_buyers_5m,0)
           END AS unique_buyers_5m,
           CASE WHEN flow.mint IS NOT NULL
                THEN flow.organic_buyers_30s ELSE 0
           END AS organic_buyers_30s
    FROM base
    LEFT JOIN flow ON flow.mint=base.mint
), tiered AS MATERIALIZED (
    -- MATERIALIZED (batch 7): tiered is read by ranked and by the
    -- demotion update; compute it once.
    SELECT *,
           CASE WHEN is_known_nonquotable OR is_known_irrecoverable THEN 4
                WHEN is_quotable AND is_mature THEN 0
                WHEN is_mature THEN 1
                WHEN is_quotable THEN 2
                ELSE 3 END AS reachability_tier,
           CASE WHEN hot_since_at IS NOT NULL
                     AND hot_since_at >= now()-($2::int*interval '1 minute')
                     AND is_mature AND NOT is_known_irrecoverable
                     AND NOT is_known_nonquotable
                     -- Proven-dead lease loses stickiness: known
                     -- buys_m5<20 with zero unique buyers in 5m
                     -- cannot reach the activity gates inside the
                     -- lease. buys_m5 NULL (no fresh snapshot)
                     -- never evicts.
                     AND NOT (buys_m5 IS NOT NULL AND buys_m5 < 40
                              -- Batch 15: proven unique>=12/5m is
                              -- demand evidence a stale buys
                              -- snapshot cannot override; unique
                              -- reached 12 in production and the
                              -- lease still rotated away.
                              AND COALESCE(unique_buyers_5m,0) < 12)
                     -- Sustained weak organic demand loses
                     -- stickiness (2026-12-19): a lease held >=2 min
                     -- with organic_buyers_30s<=2 cannot pass the
                     -- rugpull WeakOrganicDemand bar; a fresh lease
                     -- keeps its grace period to be decoded.
                     AND NOT (organic_buyers_30s IS NOT NULL
                              AND organic_buyers_30s <= 2
                              AND COALESCE(unique_buyers_5m,0) < 12
                              AND hot_since_at
                                    <= now()-interval '2 minutes')
                     -- Batch 27 lease progress: unique>=12 used to
                     -- keep stickiness forever while organic stayed
                     -- <=2, and the lease stamp renewed on every
                     -- promotion, so a stagnant lease could block a
                     -- unique>=20 mint outside indefinitely (the
                     -- near-miss jump needs organic>=3). Half a
                     -- lease (4 min) of focused decode with no
                     -- organic progress loses stickiness whatever
                     -- unique says; the mint still ranks by tier
                     -- and activity and readmits on organic>=3.
                     AND NOT (organic_buyers_30s IS NOT NULL
                              AND organic_buyers_30s <= 2
                              AND hot_since_at
                                    <= now()-interval '4 minutes')
                THEN 0 ELSE 1 END AS lease_tier,
           -- Proven dead (2026-12-19): hot >=2 min and organic
           -- demand still <=2. Excluded from hot like tier 4;
           -- organic>=3 readmits automatically (see header).
           -- Aggressive coincidence (2026-12-20): when snapshot
           -- activity is KNOWN below the activity-reachable bar
           -- (buys_m5<120), 90 s of focused decode with organic
           -- still <=2 is proof enough and the slot rotates to
           -- the next candidate sooner; unknown/high activity
           -- keeps the full 2 min grace (decode may still catch
           -- up). Ranking/rotation only, no gate changes.
           (hot_since_at IS NOT NULL
            -- Latch expiry (batch 8): a latch older than 60 min no
            -- longer proves current weak demand (production hot
            -- sat on 12 h latches). The mint re-enters as live,
            -- gets a fresh lease if promoted, and re-latches only
            -- on fresh <=2 evidence. Batch 14: known-weak
            -- activity (buys_m5<40, the bar that already kills
            -- stickiness) gets no fresh grace at latch expiry --
            -- production 2026-12-23 had a buys_m5=6/organic=0
            -- mint holding a hot slot ~58 min as re-probe, about
            -- to reset as live for another hour. Unknown buys
            -- still expires (unknown never expels) and buys>=40
            -- keeps the batch-8 re-entry.
            AND (hot_since_at >= now()-interval '60 minutes'
                 OR (buys_m5 IS NOT NULL AND buys_m5 < 40))
            AND organic_buyers_30s <= 2
            AND COALESCE(unique_buyers_5m,0) < 12
            AND (hot_since_at <= now()-interval '2 minutes'
                 OR (buys_m5 IS NOT NULL AND buys_m5 < 120
                     AND hot_since_at
                           <= now()-interval '90 seconds')))
             AS proven_dead
    FROM eligible
), ranked AS (
    SELECT mint,reachability_tier,proven_dead,ROW_NUMBER() OVER (
             ORDER BY -- Proven-dead rows rank behind every live row
                      -- but are no longer ranked out entirely
                      -- (2026-12-22): organic_buyers_30s can only
                      -- rise inside the hot set, so excluding them
                      -- forever while their stamp is retained made
                      -- re-admission (organic>=3) unreachable and
                      -- left the hot set empty for hours (15 hot
                      -- cycles in 6 h, stamps days old) while
                      -- eligible mints waited. A proven-dead mint
                      -- now only fills a slot no live mint takes,
                      -- as a re-probe; oldest latch first. The
                      -- latch stamp is never refreshed by the
                      -- re-probe (see promoted), so the mint
                      -- stays behind live candidates until its
                      -- organic demand actually recovers.
                      -- Gates unchanged.
                      (CASE WHEN proven_dead THEN 1 ELSE 0 END) ASC,
                      -- Batch 14: among proven-dead re-probes,
                      -- snapshot activity first, oldest latch
                      -- second. Oldest-latch-first let a
                      -- buys_m5=0 latch monopolize the empty
                      -- slot while a buys_m5>=120 complete mint
                      -- (organic unmeasured outside hot) waited
                      -- behind it for decode focus.
                      (CASE WHEN proven_dead THEN buys_m5 END)
                        DESC NULLS LAST,
                      (CASE WHEN proven_dead THEN hot_since_at END)
                        ASC NULLS LAST,
                      -- Proven organic demand at the strategy bar
                      -- (>=8 buyers/30 s) jumps reachability: buyers
                      -- cannot be manufactured inside a lease.
                      -- Tier 4 (known-nonquotable/irrecoverable)
                      -- never jumps: organic demand cannot make an
                      -- unquotable mint quotable (audit 2026-12-19).
                      -- Batch 8: the jump requires maturity (or
                      -- near-maturity inside the lease). A young
                      -- mint's 30 s demand window cannot coincide
                      -- with 35 candles 25 min later; jumping it
                      -- displaced a tier-0 mint whose window could
                      -- close now.
                      -- Batch 36: a FULL coincidence (unique>=20
                      -- also proven by the gate-identical probe)
                      -- jumps without maturity: both entry bars
                      -- are already proven, so decode focus and
                      -- evidence assembly are the only things the
                      -- hot set can still buy, and the 30 s
                      -- organic window is shorter than any
                      -- maturity wait. The maturity/candle gates
                      -- still judge the entry itself in Rust;
                      -- this is promotion to focus only.
                      (CASE WHEN organic_buyers_30s >= 8
                                 AND reachability_tier < 4
                                 AND (is_mature
                                      OR candles_1m_count >= 29
                                      OR unique_buyers_5m >= 20)
                            THEN 0 ELSE 1 END) ASC,
                      -- Near-miss jump (2026-12-20 aggressive
                      -- coincidence): proven demand close to the
                      -- unchanged entry bars (organic>=5/30 s and
                      -- unique_buyers_5m>=14) enters the hot set
                      -- ahead of lease stickiness so focused decode
                      -- can close the remaining gap inside the
                      -- window. Tier 4 never jumps; ranking only.
                      -- Batch 8: no unique_buyers_as_of freshness
                      -- gate -- probed counts are exact and current
                      -- by construction; the proxy stamp only
                      -- blocked the mints the jump exists to rescue.
                      -- Maturity required, as above.
                      (CASE WHEN ((organic_buyers_30s >= 5
                                 AND unique_buyers_5m >= 14)
                                -- Batch 15: unique 12 with organic
                                -- 3 is one focused decode burst from
                                -- both bars; jump it like 14/5.
                                OR (organic_buyers_30s >= 3
                                    AND unique_buyers_5m >= 12))
                                 AND reachability_tier < 4
                                 AND (is_mature
                                      OR candles_1m_count >= 29)
                            THEN 0 ELSE 1 END) ASC,
                      reachability_tier ASC,
                      -- Lease stickiness before raw activity
                      -- (batch 8): buys>=120 / organic>=3 ranked
                      -- ahead of lease_tier, so a newcomer evicted
                      -- the sticky mint whose evidence producers
                      -- had almost completed; demotion cleared the
                      -- lease and the fresh evidence aged out
                      -- outside the hot set. A sticky lease now
                      -- yields only to the mature demand jumps
                      -- above or proven-dead. Activity still orders
                      -- non-sticky candidates.
                      lease_tier ASC,
                      -- Batch 27: proven unique>=20 (the entry bar)
                      -- orders ahead of other non-sticky candidates
                      -- so the mint one organic burst from the gate
                      -- wins the slot a stagnant lease released.
                      (CASE WHEN COALESCE(unique_buyers_5m,0) >= 20
                            THEN 0 ELSE 1 END) ASC,
                      -- Candle-proven maturity before age-only
                      -- maturity (batch 8): tier 0/1 by age alone
                      -- (35 min, 0 candles) cannot validate; 35
                      -- contiguous candles can.
                      (CASE WHEN candles_1m_count >= 35
                            THEN 0 ELSE 1 END) ASC,
                      (CASE WHEN buys_m5 >= 120 THEN 0 ELSE 1 END) ASC,
                      (CASE WHEN organic_buyers_30s >= 3
                            THEN 0 ELSE 1 END) ASC,
                      -- Coverage state before non-lease activity
                      -- (2026-12-19): a coverage-complete mint can
                      -- validate now, while an attempted-incomplete
                      -- first-3-slots mint may never complete launch
                      -- fields; sticky lease members are unaffected
                      -- (lease_tier ranks first).
                      coverage_tier ASC,
                      (CASE WHEN lease_tier=1 THEN buys_m5 END)
                        DESC NULLS LAST,
                      accounted_tier ASC,
                      -- 5m window fields cannot close before created+5m;
                      -- prefer mints old enough to validate (lease sticky
                      -- members are unaffected within their tier).
                      (CASE WHEN lease_tier=1 AND created_at <= now()-interval '5 minutes' THEN 0 ELSE 1 END) ASC,
                      (CASE WHEN lease_tier=0 THEN hot_since_at END) ASC NULLS LAST,
                      (CASE WHEN lease_tier=1 THEN preselection_score END) DESC NULLS LAST,
                      last_seen_at DESC,mint ASC
           ) AS rn
    FROM tiered
    -- Tier 4 must not consume rn slots (2026-12-22 improvement plan):
    -- two live tier-4 rows ranked rn=1,2 left hot empty while a
    -- tier<4 re-probe sat at rn=3 and was discarded.
    -- Batch 14 re-probe dwell cap: a proven-dead mint fills an
    -- empty slot for at most one lease ($2 minutes); after that
    -- the slot stays empty (costs nothing) or rotates to the
    -- next proven-dead mint instead of monopolizing hot-only
    -- producer quota. Snapshot-proven high activity
    -- (buys_m5>=120) is exempt: activity contradicts death and
    -- decode focus is exactly what it needs to prove organic.
    -- Organic>=3 still readmits instantly at any latch age:
    -- proven_dead is then false and this clause cannot bite.
    WHERE reachability_tier < 4
      AND NOT (proven_dead
               AND NOT (buys_m5 IS NOT NULL AND buys_m5 >= 120)
               AND hot_since_at
                     < now()-($2::int*interval '1 minute'))
), hot AS (
    -- Tier 4 (known-nonquotable / known-irrecoverable, including
    -- single-provider first-3-slots launches) never fills the hot
    -- set (2026-12-19): promoting it burned the lease and the
    -- free-tier producer quota (token-risk, census, quotes) on a
    -- mint that cannot validate, while an empty slot costs
    -- nothing and discovery re-routes every cycle. The set may
    -- legitimately hold fewer than $1 mints.
    SELECT mint,proven_dead FROM ranked
    WHERE rn <= $1::int AND reachability_tier < 4
), promoted AS (
    UPDATE paper_candidate_queue q
    SET candidate_state='awaiting_engine_input',
        -- Proven-dead latch separated from the re-probe
        -- (2026-12-23 batch 3): hot_since_at is the latch that
        -- proves >=2 min of weak organic demand. Refreshing it
        -- on re-probe promotion (2026-12-22) erased the proof:
        -- next cycle the mint read as a fresh live lease (not
        -- proven-dead, lease-sticky) and held the slot ahead of
        -- live candidates for a full lease. A proven-dead mint
        -- now keeps its latch stamp through promotion and
        -- demotion, so it stays ranked behind every live mint
        -- and only fills a slot no live mint takes; the lease
        -- expiry refresh also exempts it, or an 8-minute-old
        -- latch would reset the same way. Re-entry as live is
        -- automatic once organic>=3 (proven_dead false), and
        -- only then does the normal lease stamp apply.
        hot_since_at=CASE WHEN EXISTS (SELECT 1 FROM hot h
                                       WHERE h.mint=q.mint
                                         AND h.proven_dead)
                          THEN q.hot_since_at
                          WHEN q.hot_since_at IS NULL
                               OR q.hot_since_at
                                    < now()-($2::int*interval '1 minute')
                          THEN now() ELSE q.hot_since_at END,
        updated_at=now()
    WHERE q.mint IN (SELECT mint FROM hot)
      AND (q.candidate_state<>'awaiting_engine_input'
           OR q.hot_since_at IS NULL
           OR (q.hot_since_at < now()-($2::int*interval '1 minute')
               AND NOT EXISTS (SELECT 1 FROM hot h
                               WHERE h.mint=q.mint
                                 AND h.proven_dead)))
    RETURNING q.mint
)
UPDATE paper_candidate_queue q
SET candidate_state='awaiting_evidence',
    -- Proven-dead rows keep hot_since_at: clearing it would reset
    -- the >=2 min grace and re-lease the mint next cycle while
    -- organic is still <=2. Every other demotion clears the lease.
    hot_since_at=CASE WHEN COALESCE(t.proven_dead,FALSE)
                      THEN q.hot_since_at ELSE NULL END,
    updated_at=now()
FROM paper_candidate_queue q2
LEFT JOIN tiered t ON t.mint=q2.mint
WHERE q.mint=q2.mint
  AND q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
  AND q.mint NOT IN (SELECT mint FROM hot)
  AND (q.candidate_state<>'awaiting_evidence'
       OR (q.hot_since_at IS NOT NULL
           AND NOT COALESCE(t.proven_dead,FALSE)))"""


HOT_ELIGIBILITY_COUNTS_SQL = f"""SELECT
    count(*) AS awaiting,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL) AS eligible_complete,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {QUOTABLE_EXISTS_SQL}) AS quotable,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {MATURITY_REACHABLE_SQL}) AS mature_complete,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {QUOTABLE_EXISTS_SQL}
                       AND {MATURITY_REACHABLE_SQL}) AS quotable_mature,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {QUOTABLE_EXISTS_SQL}
                       AND NOT {MATURITY_REACHABLE_SQL}) AS quotable_young,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND NOT {QUOTABLE_EXISTS_SQL}
                       AND {KNOWN_NONQUOTABLE_EXISTS_SQL})
        AS known_nonquotable,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND NOT {QUOTABLE_EXISTS_SQL}
                       AND NOT {KNOWN_NONQUOTABLE_EXISTS_SQL})
        AS unknown_quotable,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {COVERAGE_COMPLETE_EXISTS_SQL})
        AS coverage_complete,
    count(*) FILTER (WHERE l.completeness='complete'
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NOT NULL
                       AND {KNOWN_IRRECOVERABLE_SQL})
        AS known_irrecoverable,
    count(*) FILTER (WHERE l.mint IS NOT NULL
                       AND l.completeness<>'complete') AS partial,
    count(*) FILTER (WHERE l.completeness<>'complete'
                       AND l.creator IS NOT NULL
                       AND l.created_slot IS NOT NULL
                       AND l.created_at IS NULL) AS partial_creator_slot_no_created_at,
    count(*) FILTER (WHERE l.mint IS NOT NULL AND l.creator IS NULL)
        AS partial_missing_creator,
    count(*) FILTER (WHERE l.mint IS NOT NULL AND l.created_slot IS NULL)
        AS partial_missing_slot,
    count(*) FILTER (WHERE l.mint IS NULL) AS no_launch_row,
    count(*) FILTER (WHERE q.candles_1m_count>=35) AS candles_ge_35,
    count(*) FILTER (WHERE q.candles_1m_count>=35
                       AND l.completeness='complete') AS candles_ge_35_complete
FROM paper_candidate_queue q
LEFT JOIN token_launches l ON l.mint=q.mint
WHERE q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')"""


def _hot_route_recent(now: float) -> bool:
    """True when a route completed <8 s ago (batch 4 maintenance skip)."""
    return (_LAST_HOT_ROUTE_AT is not None
            and now - _LAST_HOT_ROUTE_AT
            < HOT_ROUTER_MAINTENANCE_MIN_INTERVAL_SECONDS)


async def route_hot_candidates(conn, *, maintenance: bool = False,
                               now: float | None = None) -> bool:
    """Cap awaiting_engine_input at HOT_SET_MAX with lease stickiness.

    Always log the eligibility funnel by condition, including when
    eligible_complete=0: production 2026-12-17 had 64 awaiting
    candidates, all partial launches, and a silently empty hot set
    that only a manual query could name. The funnel counts are pure
    logging, so they are cached for
    HOT_ELIGIBILITY_COUNTS_CACHE_SECONDS and labelled with their age
    (batch 4 constants, wired 2026-12-23 batch 5); the router itself
    still runs on every call. A maintenance call skips entirely when
    a route completed <HOT_ROUTER_MAINTENANCE_MIN_INTERVAL_SECONDS
    ago (discovery just routed; expire+route would be a duplicate).
    Discovery never skips: it carries fresh upserts. The stamp is
    written only after the router execute succeeds, so a hung/failed
    discovery ages out and maintenance resumes on its next tick.
    Selection semantics and thresholds are unchanged. Returns True
    when the router ran, False when maintenance skipped.
    """
    global _LAST_HOT_ROUTE_AT
    routed_at = time.monotonic() if now is None else now
    if maintenance and _hot_route_recent(routed_at):
        LOG.info(
            "hot_router_maintenance_skipped last_route_age_seconds=%.1f",
            routed_at - _LAST_HOT_ROUTE_AT)
        return False
    cached_at = _HOT_ELIGIBILITY_COUNTS_CACHE.get("fetched_at")
    if (cached_at is not None
            and routed_at - cached_at
            < HOT_ELIGIBILITY_COUNTS_CACHE_SECONDS):
        counts = _HOT_ELIGIBILITY_COUNTS_CACHE["counts"]
        counts_age_seconds = routed_at - cached_at
    else:
        try:
            counts = dict(await conn.fetchrow(
                HOT_ELIGIBILITY_COUNTS_SQL,
                timeout=HOT_ELIGIBILITY_COUNTS_TIMEOUT_SECONDS))
            _HOT_ELIGIBILITY_COUNTS_CACHE.clear()
            _HOT_ELIGIBILITY_COUNTS_CACHE.update(
                fetched_at=routed_at, counts=counts)
            counts_age_seconds = 0.0
        except Exception as exc:
            # Logging-only counts must never block routing (batch 7).
            LOG.warning(
                "hot_eligibility_counts_failed error_type=%s "
                "routing_continues=true", type(exc).__name__)
            counts = _HOT_ELIGIBILITY_COUNTS_CACHE.get("counts") or {}
            counts_age_seconds = (
                routed_at - cached_at if cached_at is not None else -1.0)
    provider_ids = configured_provider_ids()
    provider_a = provider_ids[0] if len(provider_ids) == 2 else ""
    provider_b = provider_ids[1] if len(provider_ids) == 2 else ""
    await conn.execute(
        HOT_ROUTER_SQL, HOT_SET_MAX, HOT_LEASE_MINUTES,
        provider_a, provider_b, timeout=HOT_ROUTER_TIMEOUT_SECONDS)
    _LAST_HOT_ROUTE_AT = routed_at
    hot_after = await conn.fetchval(
        "SELECT count(*) FROM paper_candidate_queue "
        "WHERE candidate_state='awaiting_engine_input'"
    )
    LOG.info(
        "hot_eligibility awaiting=%s eligible_complete=%s quotable=%s "
        "mature_complete=%s quotable_mature=%s quotable_young=%s "
        "unknown_quotable=%s known_nonquotable=%s coverage_complete=%s "
        "known_irrecoverable=%s "
        "partial=%s "
        "partial_creator_slot_no_created_at=%s partial_missing_creator=%s "
        "partial_missing_slot=%s no_launch_row=%s candles_ge_35=%s "
        "candles_ge_35_complete=%s hot_after=%s counts_age_seconds=%.1f",
        counts.get("awaiting"), counts.get("eligible_complete"), counts.get("quotable"),
        counts.get("mature_complete"), counts.get("quotable_mature"),
        counts.get("quotable_young"),
        counts.get("unknown_quotable"), counts.get("known_nonquotable"),
        counts.get("coverage_complete"), counts.get("known_irrecoverable"),
        counts.get("partial"),
        counts.get("partial_creator_slot_no_created_at"),
        counts.get("partial_missing_creator"), counts.get("partial_missing_slot"),
        counts.get("no_launch_row"), counts.get("candles_ge_35"),
        counts.get("candles_ge_35_complete"), hot_after, counts_age_seconds,
    )
    return True


def is_candidate_mint(mint: str) -> bool:
    """Quote assets are liquidity legs, never token candidates."""
    return isinstance(mint, str) and bool(mint) and mint not in EXCLUDED_QUOTE_MINTS


async def block_stale_quote_asset_candidates(conn) -> None:
    """Fail closed for quote-asset rows created before candidate filtering was deployed."""
    if not EXCLUDED_QUOTE_MINTS:
        return
    await conn.execute(
        """UPDATE paper_candidate_queue SET
             candidate_state='blocked',
             missing_evidence=jsonb_build_array('quote_asset_not_candidate'),
             readiness_evidence=jsonb_build_object(
               'source','collector_candidate_discovery',
               'reason','quote_asset_not_candidate'
             ),
             strategy_input_ready=FALSE,entry_authorized=FALSE,updated_at=now()
           WHERE mint=ANY($1::text[]) AND candidate_state<>'blocked'""",
        list(EXCLUDED_QUOTE_MINTS),
    )


async def expire_stale_candidates(conn, *, now: float | None = None) -> int:
    """Expire stale research candidates without overwriting quote-asset blocks.

    Batch 6 guards: expiry never touches a hot member inside its
    lease, and it suspends entirely while discovery is unhealthy
    (failing cycles + no recent refresh success), so a discovery
    outage cannot empty the queue / hot set and collapse the funnel
    to received=0 with eligible mints present. Rows kept by the
    suspension carry ageing evidence that every freshness gate
    still judges; presence in the queue authorizes nothing.
    Returns rows expired (0 when suspended).
    """
    if discovery_unhealthy(now):
        LOG.warning(
            "candidate_expiry_suspended_discovery_unhealthy "
            "failures=%s last_success_age_seconds=%s",
            _DISCOVERY_CONSECUTIVE_FAILURES,
            ("never" if _LAST_DISCOVERY_SUCCESS_AT is None else
             f"{(time.monotonic() if now is None else now) - _LAST_DISCOVERY_SUCCESS_AT:.1f}"),
        )
        return 0
    # Batch 8: the 15-minute expiry fought the 35-minute maturity
    # horizon. last_seen_at froze while awaiting (refresh rewrote
    # it identically), expire ran before route, and a mature
    # launch-complete mint -- or a hot member whose lease had just
    # lapsed but who still ranked top-2 -- expired before it could
    # coincide or renew. A launch-complete maturity-reachable mint
    # now gets a 6-hour horizon (still bounded; presence in the
    # queue authorizes nothing and every freshness gate judges its
    # evidence), and discovery advances last_seen_at on fresh
    # market snapshots.
    status = await conn.execute(
        f"""UPDATE paper_candidate_queue
           SET candidate_state='expired',updated_at=now()
           WHERE last_seen_at < now()-interval '15 minutes'
             AND candidate_state<>'expired'
             AND mint<>ALL($1::text[])
             AND NOT (candidate_state='awaiting_engine_input'
                      AND hot_since_at IS NOT NULL
                      AND hot_since_at
                            >= now()-($2::int*interval '1 minute'))
             AND (last_seen_at < now()-interval '6 hours'
                  OR NOT EXISTS (
                    SELECT 1 FROM token_launches l
                    WHERE l.mint=paper_candidate_queue.mint
                      AND l.completeness='complete'
                      AND {maturity_reachable_sql('paper_candidate_queue', 'l')}))""",
        list(EXCLUDED_QUOTE_MINTS), HOT_LEASE_MINUTES,
    )
    try:
        return int(str(status).rsplit(" ", 1)[-1])
    except (TypeError, ValueError):
        return 0


def assess_candidate(row: dict) -> dict:
    missing = []
    score = 0
    age = row.get("market_data_age_ms")
    try:
        price = Decimal(str(row.get("price_usd")))
        liquidity = Decimal(str(row.get("liquidity_usd")))
        price_ok = price.is_finite() and price > 0
        liquidity_ok = liquidity.is_finite() and liquidity > 0
    except (InvalidOperation, TypeError, ValueError, KeyError):
        price_ok = liquidity_ok = False
    if age is None or age < 0 or age > 75_000 or not price_ok or not liquidity_ok:
        missing.append("fresh_market_snapshot")
    else:
        score += 20
    if int(row.get("dual_provider_flow_events") or 0) < 8:
        missing.append("dual_provider_reconciled_flow")
    else:
        score += 25
    if int(row.get("unique_buyers_5m") or 0) < 3:
        missing.append("minimum_unique_buyers")
    else:
        score += 10
    if int(row.get("candles_1m_count") or 0) < 35:
        missing.append("one_minute_candle_history")
    else:
        score += 15
    if row.get("launch_completeness") != "complete":
        missing.append("complete_launch_metadata")
    else:
        score += 10
    risk_values = [
        row.get("creator_sold_supply_pct"), row.get("related_wallet_sold_supply_pct"),
        row.get("top1_holder_pct"), row.get("top5_holder_pct"), row.get("top10_holder_pct"),
    ]
    try:
        risk_values = [Decimal(str(value)) if value is not None else None for value in risk_values]
        risk_valid = all(value is not None and value.is_finite() and 0 <= value <= 100 for value in risk_values)
    except Exception:
        risk_valid = False
    blocked_reasons = []
    # Launch checkpoints are partial/censored by construction (milestone
    # records with NULL risk fields, never promoted to complete), so
    # requiring checkpoint_completeness='complete' plus checkpoint sell
    # quote made awaiting_engine_input unreachable for every candidate and
    # silently disabled every hot-tier refresh keyed on that state
    # (2026-12-17 audit). Risk values still block when a producer supplies
    # them; their absence is judged by the Rust rugpull gate on live
    # holder/authority evidence, not by this router.
    if risk_valid:
        creator_sold, related_sold, top1, top5, top10 = risk_values
        if creator_sold >= Decimal("3"):
            blocked_reasons.append("creator_distribution_detected")
        if related_sold >= Decimal("4"):
            blocked_reasons.append("related_wallet_distribution_detected")
        if top1 >= Decimal("20") or top5 >= Decimal("45") or top10 >= Decimal("60"):
            blocked_reasons.append("holder_concentration_above_preselection_limits")
        if blocked_reasons:
            missing.extend(blocked_reasons)
        else:
            score += 10
    if row.get("sell_quote_available") is True and (
            row.get("sell_quote_age_ms") is None or row["sell_quote_age_ms"] > SELL_QUOTE_MAX_AGE_MS
          or row.get("sell_depth_to_position_ratio") is None
          or row["sell_depth_to_position_ratio"] < 2
          or row.get("sell_price_impact_pct") is None
          or row["sell_price_impact_pct"] > 5):
        missing.append("fresh_exit_quote_depth_and_impact")
    elif row.get("sell_quote_available") is True:
        score += 10
    # Graph evidence is cumulative; requiring its newest event <=120 s
    # dropped quiet candidates from the hot tier exactly when their other
    # evidence was being refreshed. The mint itself is recent (discovery
    # lookback), and event recency is judged in Rust via
    # latest_event_age_ms.
    try:
        graph_complete = (
            int(row.get("graph_edge_count") or 0) > 0
            and int(row.get("graph_evidence_count") or 0) > 0
        )
    except (TypeError, ValueError):
        graph_complete = False
    if not graph_complete:
        missing.append("fresh_onchain_wallet_graph")

    # This is an evidence-completeness router, not a strategy gate. The legacy
    # fixed score >=70 threshold duplicated a second, non-adaptive strategy filter
    # ahead of the Rust evaluator. Keep the score as diagnostic telemetry only:
    # every candidate with complete mandatory evidence is handed to Rust, where
    # regime/setup cohorts and closed-trade net-edge learning make the decision.
    # Missing safety, data-integrity or executable-exit evidence still fails closed.
    engine_handoff = not blocked_reasons and not missing
    return {
        "candidate_state": "blocked" if blocked_reasons else ("awaiting_engine_input" if engine_handoff else "awaiting_evidence"),
        "preselection_score": min(100, score),
        "engine_handoff_reason": "mandatory_evidence_complete" if engine_handoff else "mandatory_evidence_incomplete",
        "missing_evidence": missing,
        "strategy_input_ready": False,
        "entry_authorized": False,
    }


async def discover_candidates(pool, *, limit: int = 100,
                              degraded: bool = False) -> int:
    """One discovery cycle: refresh awaiting/hot first, then scan new.

    Batch 6 split (see DISCOVERY_* constants): the refresh fetch and
    the new-mint scan are separate queries with separate timeouts,
    upserts commit in one short batch transaction per scope, and
    expire+route runs after the refresh even when the new scan then
    fails, so a heavy aggregate timeout keeps the hot set routed
    instead of freezing it. Degraded scope (after consecutive
    failures) is refresh-only with a reduced limit; per-mint
    evidence is still computed in full and absent evidence stays
    marked missing, never fabricated. Stage timings ride along on
    DiscoveryStageError and in the success log. Returns rows
    upserted across scopes.
    """
    if not 1 <= limit <= 500:
        raise ValueError("candidate_discovery_limit_out_of_range")
    provider_ids = configured_provider_ids()
    timings_ms: dict[str, int] = {}

    async def _stage(name, factory):
        started = time.monotonic()
        try:
            return await factory()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            timings_ms[name] = round((time.monotonic() - started) * 1000)
            raise DiscoveryStageError(name, timings_ms, exc) from exc
        finally:
            timings_ms.setdefault(
                name, round((time.monotonic() - started) * 1000))

    def _recent_cte(scope: str) -> str:
        if scope == "refresh":
            # Awaiting queue mints stay in the refresh universe even
            # when generic decode produced no event for them inside
            # the lookback: otherwise their unique_buyers_5m froze
            # at the last decoded value and the router judged leases
            # on a stale count (2026-12-18). Flow is recomputed
            # from dual decoded events either way; a mint with no
            # fresh flow honestly reads zero with a fresh as_of.
            # $1 stays referenced so both scopes share one arg list.
            return """SELECT q.mint,q.last_seen_at AS last_seen,
                          q.last_event_slot AS last_slot,
                          CASE WHEN q.candidate_state='awaiting_engine_input'
                               THEN 2 ELSE 1 END AS queue_priority,
                          q.unique_buyers_as_of AS buyers_as_of
                   FROM paper_candidate_queue q
                   WHERE q.candidate_state IN
                           ('awaiting_engine_input','awaiting_evidence')
                     AND q.mint <> ALL($2::text[])
                     AND $1::int > 0"""
        # New-mint scan: decoded mints not already awaiting (those
        # are the refresh scope's job). Blocked/expired mints may
        # re-enter here exactly as before the split.
        return """SELECT mint,max(COALESCE(observed_at,received_at)) AS last_seen,
                          max(slot) AS last_slot,0 AS queue_priority,
                          NULL::timestamptz AS buyers_as_of
                   FROM collector_decoded_events
                   WHERE received_at >= now()-($1::int*interval '1 minute')
                     AND mint <> ALL($2::text[])
                     AND NOT EXISTS (
                       SELECT 1 FROM paper_candidate_queue q
                       WHERE q.mint=collector_decoded_events.mint
                         AND q.candidate_state IN
                               ('awaiting_engine_input','awaiting_evidence'))
                   GROUP BY mint"""

    def _fetch_sql(scope: str) -> str:
        return f"""-- discovery_scope:{scope}
            WITH recent AS MATERIALIZED (
                 SELECT mint,MAX(last_seen) AS last_seen,
                        MAX(last_slot) AS last_slot,
                        MAX(queue_priority) AS queue_priority,
                        MAX(buyers_as_of) AS buyers_as_of
                 FROM (
                   {_recent_cte(scope)}
                 ) sources
                 GROUP BY mint
               ),
               selected AS MATERIALIZED (
                 -- Preselect the exact returned universe before the
                 -- expensive flow/candle/graph aggregates
                 -- (2026-12-19: aggregates ran for every mint seen
                 -- in 10 min, then LIMIT discarded most of them;
                 -- discovery timed out 179/h at the pool's 10 s
                 -- command timeout and the hot router never ran).
                 -- Ordering is the final ordering, so the returned
                 -- set is unchanged; only discarded work is gone.
                 SELECT mint,last_seen,last_slot,queue_priority,buyers_as_of
                 FROM recent
                 ORDER BY queue_priority DESC,
                          (CASE WHEN queue_priority>0
                                THEN buyers_as_of END)
                            ASC NULLS FIRST,
                          last_seen DESC,mint ASC
                 LIMIT $3
               ),
               recent_flow_events AS MATERIALIZED (
                 SELECT e.mint,e.signature,e.event_index,e.program_id,
                        e.actor_wallet,e.relation,e.slot
                 FROM selected r
                 JOIN collector_decoded_events e ON e.mint=r.mint
                 WHERE e.relation IN ('bought','sold')
                   AND COALESCE(e.observed_at,e.received_at) >= now()-interval '5 minutes'
                   AND COALESCE(e.observed_at,e.received_at) <= now()
               ),
               flow AS (
                 -- Buyer/seller counts from dual-provider decoded
                 -- events with direction-consistent token deltas
                 -- (2026-12-18): requiring quote-notional
                 -- reconciliation made unique_buyers_5m structurally
                 -- 0 for native-SOL PumpSwap pools, whose quote leg
                 -- never appears in pre/post token balances
                 -- (quote_delta_missing 322/349 events in production;
                 -- hot mint 19 buys/25 sells in 2 h, flow=0). A
                 -- count needs actor+direction proof, not notional;
                 -- capital-flow notional gates elsewhere unchanged.
                 SELECT e.mint AS token_mint,
                        count(DISTINCT (e.signature,e.event_index,e.program_id)) AS event_count,
                        count(DISTINCT e.actor_wallet) FILTER (WHERE e.relation='bought') AS buyers,
                        count(DISTINCT e.actor_wallet) FILTER (WHERE e.relation='sold') AS sellers
                 FROM recent_flow_events e
                 JOIN collector_event_balance_deltas d
                   ON d.signature=e.signature AND d.event_index=e.event_index
                  AND d.program_id=e.program_id AND d.mint=e.mint
                  AND d.actor_wallet=e.actor_wallet AND d.relation=e.relation
                  AND d.direction_consistent=TRUE
                  AND d.balance_status IN ('complete','quote_delta_missing')
                  AND ((e.relation='bought' AND d.token_delta_raw>0)
                       OR (e.relation='sold' AND d.token_delta_raw<0))
                 WHERE (SELECT count(DISTINCT s.provider_id)
                        FROM collector_decoded_event_sources s
                        WHERE s.signature=e.signature AND s.event_index=e.event_index
                          AND s.program_id=e.program_id
                          AND s.provider_id=ANY($4::text[]) AND s.slot=e.slot
                          AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
                          AND s.relation=e.relation) = 2
                 GROUP BY e.mint
               ),
               candles AS (
                 -- Contiguous suffix on the sticky pair only
                 -- (2026-12-23 batch 3): counting every pair's
                 -- candles in 45 min let two half histories (or a
                 -- gappy one) read as 35 mature candles while the
                 -- envelope, which reads the sticky pair's
                 -- contiguous closed window, saw far fewer. The
                 -- router maturity tier and launch repair judge
                 -- this count, so it must be the gate's count.
                 SELECT r.mint AS token_mint,
                        {contiguous_candle_suffix_sql('r.mint', 's.pair_address')}
                          AS candle_count
                 FROM selected r
                 LEFT JOIN LATERAL ({sticky_best_pair_sql('r.mint')})
                   s ON TRUE
               ),
               graph AS (
                 SELECT r.mint,
                        COUNT(DISTINCT g.id) AS edge_count,
                        COUNT(DISTINCT CASE WHEN g.from_entity_id=r.mint
                                            THEN g.to_entity_id ELSE g.from_entity_id END) AS connected_wallets,
                        COALESCE(SUM(g.event_count),0) AS event_count,
                        COUNT(DISTINCT g.relation) AS relation_types,
                        MAX(g.last_seen_at) AS latest_event_at,
                        CASE WHEN EXISTS (
                          SELECT 1 FROM wallet_graph_evidence e
                          JOIN wallet_graph_edges ge ON ge.id=e.edge_id
                           AND (ge.from_entity_id=r.mint OR ge.to_entity_id=r.mint)
                          JOIN collector_decoded_events de
                            ON de.signature=e.signature AND de.event_index=e.event_index
                            AND (e.program_id IS NULL OR de.program_id=e.program_id)
                          JOIN collector_decoded_event_sources s
                            ON s.signature=de.signature AND s.event_index=de.event_index
                           AND s.program_id=de.program_id AND s.provider_id=ANY($4::text[])
                           AND s.slot=de.slot AND s.mint=de.mint AND s.actor_wallet=de.actor_wallet
                           AND s.relation=de.relation AND s.instruction_name=de.instruction_name
                          GROUP BY de.program_id
                          HAVING COUNT(DISTINCT s.provider_id)=2
                        ) THEN 1 ELSE 0 END AS evidence_count
                 FROM selected r
                 -- Indexed branches instead of an OR join over the
                 -- whole edge table (discovery still timed out
                 -- every ~20 s after preselection, 2026-12-19).
                 -- The to-branch excludes self-loops already counted
                 -- by the from-branch, preserving counts exactly.
                 JOIN (
                   SELECT r2.mint,g.id,g.from_entity_id,g.to_entity_id,
                          g.event_count,g.relation,g.last_seen_at
                   FROM selected r2
                   JOIN wallet_graph_edges g ON g.from_entity_id=r2.mint
                   UNION ALL
                   SELECT r2.mint,g.id,g.from_entity_id,g.to_entity_id,
                          g.event_count,g.relation,g.last_seen_at
                   FROM selected r2
                   JOIN wallet_graph_edges g ON g.to_entity_id=r2.mint
                    AND g.from_entity_id<>r2.mint
                 ) g ON g.mint=r.mint
                 GROUP BY r.mint
               )
               -- last_seen advances on a fresh market snapshot
               -- (batch 8): it froze while awaiting, so the
               -- 15-minute expiry killed mints discovery had just
               -- refreshed on the way to 35-candle maturity.
               SELECT r.mint,GREATEST(r.last_seen,m.observed_at)
                        AS last_seen,r.last_slot,
                      m.snapshot_id,m.price_usd::text,m.liquidity_usd::text,
                      CASE WHEN m.observed_at IS NULL THEN NULL
                           ELSE (EXTRACT(EPOCH FROM (now()-m.observed_at))*1000)::BIGINT END AS market_data_age_ms,
                      COALESCE(f.event_count,0) AS dual_provider_flow_events,
                      COALESCE(f.buyers,0) AS unique_buyers_5m,
                      COALESCE(f.sellers,0) AS unique_sellers_5m,
                      COALESCE(c.candle_count,0) AS candles_1m_count,
                      COALESCE(g.edge_count,0) AS graph_edge_count,
                      COALESCE(g.connected_wallets,0) AS graph_connected_wallets,
                      COALESCE(g.event_count,0) AS graph_event_count,
                      COALESCE(g.relation_types,0) AS graph_relation_types,
                      COALESCE(g.evidence_count,0) AS graph_evidence_count,
                      CASE WHEN g.latest_event_at IS NULL THEN NULL
                           ELSE (EXTRACT(EPOCH FROM (now()-g.latest_event_at))*1000)::BIGINT END AS graph_latest_event_age_ms,
                      COALESCE(t.completeness,'partial') AS launch_completeness,
                      COALESCE(k.completeness,'partial') AS checkpoint_completeness,
                      k.sell_quote_available,k.sell_quote_age_ms,
                      k.sell_depth_to_position_ratio,k.sell_price_impact_pct,
                      k.creator_sold_supply_pct,k.related_wallet_sold_supply_pct,
                      k.top1_holder_pct,k.top5_holder_pct,k.top10_holder_pct
               FROM selected r
               LEFT JOIN LATERAL (
                 SELECT snapshot_id,price_usd,liquidity_usd,observed_at
                 FROM collector_market_snapshots m0
                 WHERE m0.token_mint=r.mint AND m0.target_is_base=TRUE
                 ORDER BY m0.observed_at DESC,m0.snapshot_id DESC LIMIT 1
               ) m ON TRUE
               LEFT JOIN flow f ON f.token_mint=r.mint
               LEFT JOIN candles c ON c.token_mint=r.mint
               LEFT JOIN graph g ON g.mint=r.mint
               LEFT JOIN token_launches t ON t.mint=r.mint
               LEFT JOIN LATERAL (
                 SELECT completeness,sell_quote_available,sell_quote_age_ms,
                        sell_depth_to_position_ratio,sell_price_impact_pct,
                        creator_sold_supply_pct,related_wallet_sold_supply_pct,
                        top1_holder_pct,top5_holder_pct,top10_holder_pct
                 FROM launch_checkpoints k0
                 WHERE k0.mint=r.mint
                 ORDER BY k0.captured_at DESC,k0.checkpoint_name DESC LIMIT 1
               ) k ON TRUE
               -- Awaiting refresh rotates oldest-stamp-first inside
               -- its priority: last_seen-first re-refreshed the same
               -- recent mints every cycle while older awaiting rows
               -- kept a frozen unique_buyers_5m past the limit.
               ORDER BY r.queue_priority DESC,
                        (CASE WHEN r.queue_priority>0
                              THEN r.buyers_as_of END)
                          ASC NULLS FIRST,
                        r.last_seen DESC,r.mint ASC LIMIT $3"""

    _UPSERT_SQL = """INSERT INTO paper_candidate_queue
                       (mint,last_seen_at,last_event_slot,latest_market_snapshot_id,
                        candidate_state,preselection_score,dual_provider_flow_events,
                        unique_buyers_5m,unique_sellers_5m,unique_buyers_as_of,
                        candles_1m_count,market_data_age_ms,
                        missing_evidence,readiness_evidence,strategy_input_ready,entry_authorized)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,now(),$10,$11,$12::jsonb,$13::jsonb,FALSE,FALSE)
                       ON CONFLICT(mint) DO UPDATE SET
                         last_seen_at=EXCLUDED.last_seen_at,last_event_slot=EXCLUDED.last_event_slot,
                         latest_market_snapshot_id=EXCLUDED.latest_market_snapshot_id,
                         candidate_state=EXCLUDED.candidate_state,
                         preselection_score=EXCLUDED.preselection_score,
                         dual_provider_flow_events=EXCLUDED.dual_provider_flow_events,
                         unique_buyers_5m=EXCLUDED.unique_buyers_5m,
                         unique_sellers_5m=EXCLUDED.unique_sellers_5m,
                         unique_buyers_as_of=EXCLUDED.unique_buyers_as_of,
                         candles_1m_count=EXCLUDED.candles_1m_count,
                         market_data_age_ms=EXCLUDED.market_data_age_ms,
                         missing_evidence=EXCLUDED.missing_evidence,
                         readiness_evidence=EXCLUDED.readiness_evidence,
                         strategy_input_ready=FALSE,entry_authorized=FALSE,updated_at=now()"""

    def _upsert_args(rows, scope: str) -> list[tuple]:
        as_of_ms = int(time.time() * 1000)
        args = []
        for source in rows:
            row = dict(source)
            readiness = assess_candidate(row)
            args.append((
                row["mint"], row["last_seen"], int(row["last_slot"] or 0),
                row["snapshot_id"], readiness["candidate_state"],
                readiness["preselection_score"],
                int(row["dual_provider_flow_events"] or 0),
                int(row["unique_buyers_5m"] or 0),
                int(row["unique_sellers_5m"] or 0),
                int(row["candles_1m_count"] or 0), row["market_data_age_ms"],
                json.dumps(readiness["missing_evidence"]),
                json.dumps({
                    "price_usd": row["price_usd"],
                    "liquidity_usd": row["liquidity_usd"],
                    "launch_completeness": row["launch_completeness"],
                    "checkpoint_completeness": row["checkpoint_completeness"],
                    # Persisted graph with explicit as_of (batch 6):
                    # the candidate-queue read serves this snapshot
                    # with its age instead of recomputing a lateral
                    # OR aggregate per candidate per poll.
                    "onchain_graph": {
                        "source": "wallet_graph_evidence",
                        "as_of_ms": as_of_ms,
                        "edge_count": int(row["graph_edge_count"] or 0),
                        "connected_wallets": int(row["graph_connected_wallets"] or 0),
                        "event_count": int(row["graph_event_count"] or 0),
                        "evidence_count": int(row["graph_evidence_count"] or 0),
                        "relation_types": int(row["graph_relation_types"] or 0),
                        "latest_event_age_ms": row["graph_latest_event_age_ms"],
                        "scope": "direct_wallet_token_edges_only",
                        "confidence_semantics": "observed_instruction_evidence_not_beneficial_ownership",
                    },
                    "sell_quote_available": row["sell_quote_available"],
                    "sell_quote_age_ms": row["sell_quote_age_ms"],
                    "sell_depth_to_position_ratio": row["sell_depth_to_position_ratio"],
                    "sell_price_impact_pct": row["sell_price_impact_pct"],
                    "creator_sold_supply_pct": row["creator_sold_supply_pct"],
                    "related_wallet_sold_supply_pct": row["related_wallet_sold_supply_pct"],
                    "top1_holder_pct": row["top1_holder_pct"],
                    "top5_holder_pct": row["top5_holder_pct"],
                    "top10_holder_pct": row["top10_holder_pct"],
                    "checkpoint_risk_sell_quote": "checkpoint_null_by_design",
                    "discovery_scope": scope,
                    "discovery_degraded": degraded,
                    "source": "collector_preselection_only",
                }),
            ))
        return args

    refresh_limit = (min(limit, DISCOVERY_DEGRADED_LIMIT) if degraded
                     else max(1, round(limit * DISCOVERY_REFRESH_SHARE)))
    new_limit = max(1, limit - refresh_limit)
    total = 0
    async with pool.acquire() as conn:
        await _stage(
            "block_quote_assets",
            lambda: block_stale_quote_asset_candidates(conn))

        async def _run_scope(scope: str, scope_limit: int,
                             fetch_timeout: int) -> int:
            rows = await _stage(
                f"fetch_{scope}",
                lambda: conn.fetch(
                    _fetch_sql(scope),
                    CANDIDATE_LOOKBACK_MINUTES, list(EXCLUDED_QUOTE_MINTS),
                    scope_limit, list(provider_ids),
                    # Explicit budget above the pool's 10 s command
                    # timeout (2026-12-22): after a deploy/backup
                    # the cold-cache aggregate exceeded 10 s every
                    # cycle, discovery never refreshed, the queue
                    # expired wholesale (awaiting=0) and the hot set
                    # stayed empty. Refresh gets timeout=30 (smaller
                    # universe), the new scan keeps timeout=60; the
                    # loop's exponential backoff still bounds how
                    # often a slow fetch can run.
                    timeout=fetch_timeout,
                ))
            args = _upsert_args(rows, scope)
            if args:
                async def _batch_upsert():
                    # One short batch transaction per scope instead
                    # of a row-at-a-time loop holding the discovery
                    # transaction (and its locks) across the router.
                    async with conn.transaction():
                        await conn.executemany(_UPSERT_SQL, args)
                await _stage(f"upsert_{scope}", _batch_upsert)
            return len(args)

        async def _expire_and_route():
            async with conn.transaction():
                await expire_stale_candidates(conn)
                # Hot-tier router (see HOT_ROUTER_SQL): keep a
                # small provable hot set producers can actually
                # keep fresh: at most HOT_SET_MAX members, sticky
                # for HOT_LEASE_MINUTES.
                await route_hot_candidates(conn)

        refresh_rows = await _run_scope("refresh", refresh_limit, 30)
        total += refresh_rows
        # Refresh success alone proves discovery healthy for expiry
        # purposes, even if the new scan below then fails.
        note_discovery_success()
        if degraded:
            await _stage("expire_route", _expire_and_route)
            LOG.info(
                "candidate_discovery_cycle degraded=true refresh_rows=%s "
                "new_rows=0 stage_ms=%s", refresh_rows,
                " ".join(f"{k}={v}" for k, v in timings_ms.items()))
            return total
        try:
            new_rows = await _run_scope("new", new_limit, 60)
        except DiscoveryStageError:
            # Hot set first: route the refreshed awaiting set
            # before surfacing the new-scan failure to the loop.
            await _stage("expire_route", _expire_and_route)
            raise
        total += new_rows
        await _stage("expire_route", _expire_and_route)
        LOG.info(
            "candidate_discovery_cycle degraded=false refresh_rows=%s "
            "new_rows=%s stage_ms=%s", refresh_rows, new_rows,
            " ".join(f"{k}={v}" for k, v in timings_ms.items()))
        return total




WAKEUP_PAYLOAD = b"candidate_queue_committed"
TRADE_EVENT_WAKEUP_PAYLOAD = b"confirmed_trade_events_committed"
# Bound the fan-out: wakeup is advisory, and a typo'd host list must
# never turn one commit into a datagram storm.
WAKEUP_MAX_HOSTS = 8


def wakeup_hosts(env) -> list[str]:
    """Wakeup destinations: HOSTS (comma-separated) wins, HOST is fallback.

    The decision-quote spender is paper-runtime-research, not
    paper-runtime, so a single hardcoded destination woke the wrong
    runtime and the spender only synced on its poll cycle
    (2026-12-22). ``PAPER_RUNTIME_WAKEUP_HOSTS`` lists every runtime
    to wake; empty/unset falls back to the single
    ``PAPER_RUNTIME_WAKEUP_HOST`` (default paper-runtime). Invalid
    lists (empty entries, whitespace inside a host, too many hosts)
    return [] so the caller sends nothing rather than guessing.
    Duplicates are dropped, order preserved.
    """
    raw_hosts = str(env.get("PAPER_RUNTIME_WAKEUP_HOSTS", "") or "").strip()
    if raw_hosts:
        hosts = [part.strip() for part in raw_hosts.split(",")]
    else:
        hosts = [str(env.get("PAPER_RUNTIME_WAKEUP_HOST",
                             "paper-runtime") or "").strip()]
    if not hosts or len(hosts) > WAKEUP_MAX_HOSTS:
        return []
    deduped: list[str] = []
    for host in hosts:
        if not host or any(ch.isspace() for ch in host):
            return []
        if host not in deduped:
            deduped.append(host)
    return deduped


def _emit_wakeup(payload: bytes, count: int, *, env, socket_factory,
                 log_prefix: str) -> bool:
    """Best-effort advisory datagram to every configured runtime.

    Returns True when at least one destination accepted the
    datagram: one runtime being down (e.g. research profile off)
    must not stop the others from waking, and the durable
    PostgreSQL queue remains authoritative either way.
    """
    enabled = str(env.get("PAPER_RUNTIME_WAKEUP_ENABLED", "false")).strip().lower()
    if enabled not in {"true", "false", "1", "0"}:
        LOG.warning("%s_wakeup_config_invalid reason=enabled", log_prefix)
        return False
    if enabled not in {"true", "1"} or count <= 0:
        return False
    try:
        port = int(env.get("PAPER_RUNTIME_WAKEUP_PORT", "8091"))
    except (TypeError, ValueError):
        LOG.warning("%s_wakeup_config_invalid reason=port", log_prefix)
        return False
    hosts = wakeup_hosts(env)
    if not hosts or not 1 <= port <= 65535:
        LOG.warning("%s_wakeup_config_invalid reason=destination", log_prefix)
        return False
    factory = socket.socket if socket_factory is None else socket_factory
    sent = False
    for host in hosts:
        try:
            with factory(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.setblocking(False)
                sock.sendto(payload, (host, port))
            sent = True
        except OSError as exc:
            LOG.warning("%s_wakeup_send_failed host=%s error_type=%s",
                        log_prefix, host, type(exc).__name__)
    return sent


def emit_trade_event_wakeup(count: int, *, environ=None, socket_factory=None) -> bool:
    """Wake PAPER after committed confirmed TradeEvents; Postgres/API remain authoritative."""
    env = os.environ if environ is None else environ
    if str(env.get("PAPER_TRADE_EVENT_FEED_ENABLED", "false")).strip().lower() not in {"true", "1"}:
        return False
    return _emit_wakeup(
        TRADE_EVENT_WAKEUP_PAYLOAD, count, env=env,
        socket_factory=socket_factory, log_prefix="trade_event")


def emit_candidate_wakeup(count: int, *, environ=None, socket_factory=None) -> bool:
    """Best-effort wakeup after commit; the durable PostgreSQL queue is authoritative."""
    env = os.environ if environ is None else environ
    return _emit_wakeup(
        WAKEUP_PAYLOAD, count, env=env,
        socket_factory=socket_factory, log_prefix="candidate")


async def hot_router_maintenance(pool, *,
                                 now: float | None = None) -> bool:
    """Expire + route independently of the heavy discovery fetch.

    Production 2026-12-19: discovery timed out every cycle under DB
    load and, because expire/route lived at the end of its
    transaction, the hot lease never rotated for >2 h. Maintenance
    is cheap (router ~52 ms) and must run even when discovery fails.
    It skips (batch 4, wired batch 5) when a route completed <8 s
    ago: discovery just expired+routed, so repeating it is pure DB
    cost. The stamp only advances on a successful route, so when
    discovery hangs/fails it ages out and maintenance resumes.
    Returns True when expire+route ran, False when skipped.
    """
    checked_at = time.monotonic() if now is None else now
    if _hot_route_recent(checked_at):
        LOG.info(
            "hot_router_maintenance_skipped last_route_age_seconds=%.1f",
            checked_at - _LAST_HOT_ROUTE_AT)
        return False
    async with pool.acquire() as conn:
        async with conn.transaction():
            await expire_stale_candidates(conn)
            return await route_hot_candidates(
                conn, maintenance=True, now=checked_at)


async def discovery_loop(pool) -> None:
    async def maintenance_loop() -> None:
        while True:
            try:
                await hot_router_maintenance(pool)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("hot_router_maintenance_failed error_type=%s", type(exc).__name__)
            await asyncio.sleep(DISCOVERY_INTERVAL_SECONDS)

    maintenance = asyncio.create_task(maintenance_loop(), name="hot-router-maintenance")
    failures = 0
    try:
        while True:
            cycle_started = asyncio.get_running_loop().time()
            try:
                # Degraded scope after consecutive failures (batch
                # 6): refresh-only reduced limit keeps the hot set
                # routed fail-closed while the heavy scan recovers;
                # a degraded success resets the failure count.
                count = await discover_candidates(
                    pool, degraded=discovery_degraded(failures))
                failures = 0
                if count:
                    LOG.info("candidate_discovery_refresh_count=%s", count)
                    if emit_candidate_wakeup(count):
                        LOG.info("candidate_runtime_wakeup_sent candidates=%s", count)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failures = note_discovery_failure()
                if isinstance(exc, DiscoveryStageError):
                    LOG.warning(
                        "candidate_discovery_failed stage=%s "
                        "error_type=%s failures=%s degraded_next=%s "
                        "stage_ms=%s",
                        exc.stage, type(exc.original).__name__, failures,
                        str(discovery_degraded(failures)).lower(),
                        " ".join(f"{k}={v}"
                                 for k, v in exc.timings_ms.items()))
                else:
                    LOG.warning(
                        "candidate_discovery_failed stage=unknown "
                        "error_type=%s failures=%s degraded_next=%s",
                        type(exc).__name__, failures,
                        str(discovery_degraded(failures)).lower())
            elapsed = asyncio.get_running_loop().time() - cycle_started
            interval = min(120.0, DISCOVERY_INTERVAL_SECONDS * (2 ** min(failures, 4)))
            await asyncio.sleep(max(0.0, interval - elapsed))
    finally:
        maintenance.cancel()
