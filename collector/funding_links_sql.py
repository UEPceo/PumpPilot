"""Index-driven creator funding-link lookup shared by every related set.

The related-wallet definition is one thing everywhere (demand gate,
hot router, holder census, strategy evidence): dual-agreement
funding links creator->dest, dest=creator (funders of the creator),
and funder-of-creator->dest. It was spelled as one OR predicate:

    source_wallet=$creator OR destination_wallet=$creator
    OR source_wallet IN (SELECT source_wallet ... destination=$creator)

PostgreSQL cannot BitmapOr that shape (the IN-subplan branch), so
every call seq-scanned collector_wallet_funding_links: 1.68 M rows /
1.6 GB, 6.4 s per creator in production 2026-12-23. The hot router
probes ~5 latched mints per cycle, so routing exceeded the pool's
10 s command timeout every cycle, hot_received stayed 0 for hours,
and the same scan made api launch_flow evidence take 5-8 s.

The UNION spelling below is the same set, branch by branch, each
driven by the existing (source_wallet, observed_at) /
(destination_wallet, observed_at) indexes: 33 ms measured for the
same creator. UNION dedups (source, destination[, agreement])
triples, so a caller's LIMIT n+1 truncation probe now counts
distinct links: <=n distinct links returned means the related set
is complete (duplicate evidence rows for one pair never added a
wallet), and >n still reads as truncated/unknown, fail-closed.
Expressions are trusted SQL fragments (columns/params), never user
input.
"""
from __future__ import annotations


def creator_funding_links_sql(
    creator_expr: str,
    *,
    columns: str = "source_wallet, destination_wallet",
    owners_expr: str | None = None,
) -> str:
    """SELECT <columns> of dual-agreement links touching the creator.

    ``owners_expr`` (strategy evidence only) additionally unions the
    links touching any holder-owner wallet in that text[] expression.
    The caller appends its own LIMIT truncation probe.
    """
    guard = f"{creator_expr} IS NOT NULL AND {creator_expr} <> ''"
    branches = [
        f"""SELECT {columns} FROM collector_wallet_funding_links
            WHERE provider_agreement_count >= 2 AND {guard}
              AND source_wallet={creator_expr}""",
        f"""SELECT {columns} FROM collector_wallet_funding_links
            WHERE provider_agreement_count >= 2 AND {guard}
              AND destination_wallet={creator_expr}""",
        f"""SELECT {", ".join("f." + c.strip() for c in columns.split(","))}
            FROM collector_wallet_funding_links f
            JOIN (SELECT DISTINCT source_wallet
                  FROM collector_wallet_funding_links
                  WHERE provider_agreement_count >= 2 AND {guard}
                    AND destination_wallet={creator_expr}) funders
              ON funders.source_wallet=f.source_wallet
            WHERE f.provider_agreement_count >= 2""",
    ]
    if owners_expr is not None:
        branches.append(
            f"""SELECT {columns} FROM collector_wallet_funding_links
                WHERE provider_agreement_count >= 2
                  AND source_wallet = ANY({owners_expr})""")
        branches.append(
            f"""SELECT {columns} FROM collector_wallet_funding_links
                WHERE provider_agreement_count >= 2
                  AND destination_wallet = ANY({owners_expr})""")
    union = "\n            UNION\n            ".join(branches)
    return f"SELECT {columns} FROM (\n            {union}\n          ) funding_links"
