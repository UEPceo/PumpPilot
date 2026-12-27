"""Index-driven creator funding-link lookup shared by every related set.

The related-wallet definition is one thing everywhere (demand gate,
hot router, holder census, strategy evidence): dual-agreement
funding links creator->dest, dest=creator (funders of the creator),
and funder-of-creator->dest, plus provider-confirmed graph edges
involving the creator. It was spelled as one OR predicate:

    source_wallet=$creator OR destination_wallet=$creator
    OR source_wallet IN (SELECT source_wallet ... destination=$creator)

PostgreSQL cannot BitmapOr that shape (the IN-subplan branch), so
every call seq-scanned collector_wallet_funding_links: 1.68 M rows /
1.6 GB, 6.4 s per creator in production 2026-12-23. Batch 7 spelled
it as a UNION of index-driven branches (33 ms measured).

Batch 8 (2026-12-23) fixes what the UNION still left open for a
hyperactive creator:

- The caller's LIMIT n+1 sat outside the UNION, so the dedup hash
  still consumed the creator's whole degree before the limit could
  cut: cost was O(degree), unbounded, for a creator (or a funder,
  e.g. an exchange hot wallet) with tens of thousands of pairs.
  Each branch now carries its own DISTINCT ... LIMIT n+1. If any
  branch reaches n+1 distinct pairs the union is >= n+1 and the
  caller reads truncated/unknown exactly as before; if none does,
  every branch is complete and the union is exact. Same set, same
  fail-closed truncation semantics, bounded work. Migration 150
  adds partial covering indexes (source,destination) and
  (destination,source) WHERE provider_agreement_count>=2 so the
  distinct probes are index-only with early stop.
- The strategy-evidence owners branches (links touching any
  holder-owner) never fed the related set -- _related_set only
  reads creator/funder links, already covered by the three creator
  branches -- but a hyperactive holder in the top-20 truncated the
  fetch and poisoned funding_query_ok for a normal creator. They
  are gone.
- Demand counting no longer enumerates the related set at all:
  related_membership_sql classifies one observed buyer with bounded
  EXISTS probes. The funding table only grows (no retention, no
  agreement downgrade), so enumeration truncation was permanent:
  once a creator passed 2000 pairs, every future mint read
  organic/unique NULL forever, selecting for fresh disposable
  creators over verifiable history. Membership is exact for any
  degree, so a hyperactive creator's demand is measured, not
  unknown. Unknown now means only "creator unknown".

Expressions are trusted SQL fragments (columns/params), never user
input.
"""
from __future__ import annotations


def creator_funding_links_sql(
    creator_expr: str,
    *,
    columns: str = "source_wallet, destination_wallet",
    branch_limit: int = 2001,
) -> str:
    """SELECT <columns> of dual-agreement links touching the creator.

    The caller appends its own LIMIT n+1 truncation probe with
    ``branch_limit == n + 1``; each branch is separately capped at
    the same n+1 distinct pairs (see module docstring for the
    equivalence). ``columns`` may add provider_agreement_count.
    """
    if not isinstance(branch_limit, int) or branch_limit < 2:
        raise ValueError("funding_branch_limit_invalid")
    guard = f"{creator_expr} IS NOT NULL AND {creator_expr} <> ''"
    prefixed = ", ".join("f." + c.strip() for c in columns.split(","))
    branches = [
        f"""SELECT DISTINCT {columns} FROM collector_wallet_funding_links
            WHERE provider_agreement_count >= 2 AND {guard}
              AND source_wallet={creator_expr}
            LIMIT {branch_limit}""",
        f"""SELECT DISTINCT {columns} FROM collector_wallet_funding_links
            WHERE provider_agreement_count >= 2 AND {guard}
              AND destination_wallet={creator_expr}
            LIMIT {branch_limit}""",
        # Funders are capped too: >n funders alone already proves
        # the union truncates (branch 2 returns those same pairs),
        # and an uncapped funder set (exchange wallet) would fan
        # the join out over its whole out-degree.
        f"""SELECT DISTINCT {prefixed}
            FROM collector_wallet_funding_links f
            JOIN (SELECT DISTINCT source_wallet
                  FROM collector_wallet_funding_links
                  WHERE provider_agreement_count >= 2 AND {guard}
                    AND destination_wallet={creator_expr}
                  LIMIT {branch_limit}) funders
              ON funders.source_wallet=f.source_wallet
            WHERE f.provider_agreement_count >= 2
            LIMIT {branch_limit}""",
    ]
    # Parenthesised: a bare SELECT ... LIMIT cannot be a UNION arm.
    union = "\n            UNION\n            ".join(
        f"({branch})" for branch in branches)
    return f"SELECT {columns} FROM (\n            {union}\n          ) funding_links"


def related_membership_sql(creator_expr: str, wallet_expr: str) -> str:
    """Boolean: is ``wallet_expr`` creator-related? (batch 8)

    Exact membership twin of the enumerated related set: funding
    creator->wallet, funding funder-of-creator->wallet, or a
    provider-confirmed (>=2 providers) funded_by/cluster_candidate
    graph edge between creator and wallet. Each probe is an index
    equality; the funder hop joins on destination=wallet sources
    intersected with destination=creator sources, so cost is
    bounded by the smaller in-degree, never by enumerating the
    creator's whole related set. Callers gate on the creator being
    known; with an unknown creator every probe is false and the
    caller must read demand as NULL, not zero.
    """
    return f"""(
        EXISTS (SELECT 1 FROM collector_wallet_funding_links fl
                WHERE fl.provider_agreement_count >= 2
                  AND fl.source_wallet={creator_expr}
                  AND fl.destination_wallet={wallet_expr})
        OR EXISTS (SELECT 1
                   FROM collector_wallet_funding_links fw
                   JOIN collector_wallet_funding_links fc
                     ON fc.source_wallet=fw.source_wallet
                    AND fc.provider_agreement_count >= 2
                    AND fc.destination_wallet={creator_expr}
                   WHERE fw.provider_agreement_count >= 2
                     AND fw.destination_wallet={wallet_expr})
        OR EXISTS (SELECT 1 FROM wallet_graph_edges e
                   WHERE e.relation IN ('funded_by','cluster_candidate')
                     AND ((e.from_entity_id={creator_expr}
                           AND e.to_entity_id={wallet_expr})
                          OR (e.from_entity_id={wallet_expr}
                              AND e.to_entity_id={creator_expr}))
                     AND (SELECT COUNT(DISTINCT provider_id)
                          FROM wallet_graph_evidence ev
                          WHERE ev.edge_id=e.id) >= 2)
      )"""


def demand_flow_ctes_sql(mint_expr: str, creator_expr: str,
                         provider_a_expr: str,
                         provider_b_expr: str) -> str:
    """Canonical gate demand CTE chain (batch 37, 2026-12-26).

    THE definition of organic_buyers_30s / unique_buyers_5m: dual-
    provider decoded events with direction-consistent deltas,
    creator / creator-related / wash / intra-tx-quarantined /
    fee-payer-cluster buyers excluded, NULL counts when the creator
    is unknown. It used to be hand-copied in two places
    (candidate_discovery.demand_flow_lateral_sql for the router and
    hot-activity focus, api._sec_launch_flow for the strategy
    envelope the Rust gate judges); the copies claimed to mirror
    each other but nothing enforced it, and the views could drift
    apart silently. Both callers now build their final SELECT on
    this one chain; a parity test renders both queries and compares
    the chain verbatim. Expressions are trusted SQL fragments
    (columns/params), never user input. The chain ends at the
    related_actors CTE; the caller appends its SELECT FROM events e.
    """
    membership_sql = related_membership_sql(creator_expr, "b.actor_wallet")
    return f"""WITH related_known AS (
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
               )"""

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

    Batch 41: moved here from candidate_discovery so every consumer
    (discovery, quote pollers, worker, candidate queue API) shares
    one definition from the same SQL home as the demand CTEs.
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


def near_gate_sql(queue_alias: str = "c") -> str:
    """Near-gate predicate shared by quote pollers and the queue API.

    Batch 37: one definition for the curve and PumpSwap pollers
    (they had drifted into separate hand copies). A mature
    awaiting mint is near the gate when the queue's exact unique
    count is fresh at the entry bar, OR when snapshot-proven
    activity is at the router's own surge bar (buys_m5>=120):
    the queue count is refreshed by a 70-row rotation over
    ~2.4 k awaiting mints, so its as_of can be minutes old
    exactly while a mint surges, and the pre-warm then missed
    the mint whose sell quote had to be fresh at promotion
    (first post-batch-36 trace: sell quote 26-78 s old at the
    coincidence). Snapshot activity is fresh by construction.
    Pre-warm/selection only: it orders work inside existing
    batches and pacing; it never authorizes a spend the gate
    would not already allow, and thresholds are unchanged.

    Batch 41: also the candidate queue's second ordering tier
    (after hot), so a near-gate mint is always inside the daemon's
    per-cycle batch and its StrategyInput envelope is constructed
    and evaluated every cycle.
    """
    if not queue_alias.isidentifier():
        raise ValueError("near_gate_alias_invalid")
    return f"""({queue_alias}.candidate_state='awaiting_evidence'
       AND {queue_alias}.candles_1m_count>=29
       AND ((COALESCE({queue_alias}.unique_buyers_5m,0)>=20
             AND {queue_alias}.unique_buyers_as_of
                   >= now()-interval '60 seconds')
            OR COALESCE({activity_buys_m5_sql(queue_alias)},0)>=120))"""
