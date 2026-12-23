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
