"""Frente B (2026-12-22): demand gate excludes creator/related/wash.

Organic/unique buyer counts in api._sec_launch_flow must exclude the
creator, creator-related wallets and current-window wash
round-trippers, and must be NULL (missing evidence) when the related
set is unknown (creator unknown, funding >2000 or graph >500 would
truncate). Thresholds 8/20 are unchanged. Graph-edge truncation is
flagged in strategy_evidence, and a launch window truncated at the
2000-row cap still yields exact creator/related/bundle/wash
aggregates instead of losing the fields.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

from collector.strategy_evidence import (
    build_evidence_input,
    compute_strategy_evidence,
    fetch_strategy_evidence_rows,
)

ROOT = Path(__file__).resolve().parents[2]
CREATED_MS = 1_700_000_000_000
SUPPLY = 1_000_000


def _launch_flow_sql() -> str:
    source = (ROOT / "collector/api.py").read_text(encoding="utf-8")
    start = source.index("async def _sec_launch_flow")
    end = source.index("# Phase 1: independent sections", start)
    return source[start:end]


def test_launch_flow_excludes_creator_related_and_wash():
    sql = _launch_flow_sql()
    # Related definition mirrors strategy_evidence._related_set:
    # dual funding creator->dest and funder-of-creator->dest, plus
    # provider-confirmed funded_by/cluster_candidate graph edges.
    # Batch 8: related classification is exact membership via the
    # shared helper, never enumerated-set truncation.
    assert "related_membership_sql" in sql
    from collector.funding_links_sql import related_membership_sql
    funding_sql = related_membership_sql("$2::text", "b.actor_wallet")
    assert "collector_wallet_funding_links" in funding_sql
    assert "provider_agreement_count >= 2" in funding_sql
    assert "OR destination_wallet" not in funding_sql
    assert "wallet_graph_edges" in funding_sql
    assert "'funded_by','cluster_candidate'" in funding_sql
    assert "COUNT(DISTINCT provider_id)" in funding_sql
    # Wash round-trippers in the current window: >=80% sold back,
    # inventory-matched (prefix minimum), like _wash_trade.
    assert "matched_sold * 100 >= bought * 80" in sql
    assert "LEAST(MIN(prefix),0)" in sql
    # Both demand counts exclude creator, related and wash.
    assert sql.count("e.actor_wallet <> $2") == 2
    assert sql.count(
        "e.actor_wallet NOT IN (SELECT actor_wallet FROM related_actors)") == 2
    assert sql.count(
        "e.actor_wallet NOT IN (SELECT actor_wallet FROM wash)") == 2
    # Windows unchanged: organic 30s inside the 5m event window.
    assert "interval '30 seconds'" in sql
    assert "interval '5 minutes'" in sql


def test_launch_flow_unknown_related_is_null_not_zero():
    sql = _launch_flow_sql()
    # Batch 8: no enumeration caps -- hyperactive creators are
    # classified exactly; unknown means only an unknown creator.
    assert "LIMIT 2001" not in sql
    assert "LIMIT 501" not in sql
    assert "related_actors AS" in sql
    # Counts are CASE-gated on related_known: unknown -> NULL.
    assert sql.count("CASE WHEN (SELECT known FROM related_known) THEN") == 2
    assert "demand_related_known" in sql
    # Component propagation never coerces NULL demand to 0.
    source = (ROOT / "collector/api.py").read_text(encoding="utf-8")
    assert 'launch_flow["organic_buyers_30s"] is not None' in source
    assert 'launch_flow["unique_buyers_5m"] is not None' in source


def _evidence(**overrides):
    evidence = {
        "now_ms": CREATED_MS + 600_000,
        "creator": "creator-wallet",
        "created_at_ms": CREATED_MS,
        "created_slot": 100,
        "launch_completeness": "complete",
        "supply_raw": SUPPLY,
        "holder_supply_raw": SUPPLY,
        "holder_accounts": [
            {"owner": "h1", "amount_raw": "200000"},
            {"owner": "h2", "amount_raw": "800000"},
        ],
        "prior_count": 0,
        "prior_60m_complete": 0,
        "prior_60m_other": 0,
        "priors": [],
        "slot_covered": {100: True, 101: True, 102: True},
        "first_block_events": [],
        "first_block_truncated": False,
        "window_deltas": [],
        "window_deltas_truncated": False,
        "flows": [],
        "flows_truncated": False,
        "funding_links": [
            {"source": "funder", "destination": "creator-wallet",
             "agreement": 2},
        ],
        "funding_query_ok": True,
        "graph_edges": [],
        "graph_edges_truncated": False,
        "organic_buyers_30s": 12,
        "unique_buyers_5m": 40,
    }
    evidence.update(overrides)
    return evidence


def test_graph_truncated_related_unknown_fail_closed():
    fields = compute_strategy_evidence(
        _evidence(graph_edges_truncated=True))
    # Absence of observed related wallets proves nothing now.
    assert fields["creator_funding_cluster_detected"] is None
    assert fields["related_wallet_supply_pct"] is None
    # Bundle falls back to the all-first-slot-buys bound.
    buy = {
        "slot": 100, "relation": "bought", "provider_count": 2,
        "token_delta": 10_000, "delta_complete": True,
        "observed_at_ms": CREATED_MS + 1_000,
    }
    fields = compute_strategy_evidence(_evidence(
        graph_edges_truncated=True,
        first_block_events=[
            {**buy, "actor": "creator-wallet"},
            {**buy, "actor": "ext-1"},
            {**buy, "actor": "ext-2"},
        ],
    ))
    assert fields["creator_bundle_supply_pct"] == 3.0
    # Observed related holder: detected stays true, bound unknown
    # (held+residual could understate with related holders hidden
    # inside the accounted top-20).
    fields = compute_strategy_evidence(_evidence(
        graph_edges_truncated=True,
        funding_links=[
            {"source": "funder", "destination": "creator-wallet",
             "agreement": 2},
            {"source": "funder", "destination": "h1", "agreement": 2},
        ],
    ))
    assert fields["creator_funding_cluster_detected"] is True
    assert fields["related_wallet_supply_pct"] is None
    assert fields["related_wallet_observed_supply_pct"] == 20.0


def _window_aggregate(**overrides):
    aggregate = {
        "creator_sold_60s_raw": "0",
        "creator_sold_60s_complete_count": 0,
        "creator_sold_60s_flag_incomplete_count": 0,
        "creator_sold_60s_invalid_count": 0,
        "creator_sold_5m_raw": "0",
        "creator_sold_5m_complete_count": 0,
        "creator_sold_5m_flag_incomplete_count": 0,
        "creator_sold_5m_invalid_count": 0,
        "creator_flow_60s_reconciled_count": 0,
        "creator_flow_60s_unreconciled_count": 0,
        "creator_flow_5m_reconciled_count": 0,
        "creator_flow_5m_unreconciled_count": 0,
        "related_sold_5m_raw": "0",
        "related_sold_5m_incomplete_count": 0,
        "total_sold_5m_raw": "0",
        "total_sold_5m_incomplete_count": 0,
        "wash_incomplete_count": 0,
    }
    aggregate.update(overrides)
    return aggregate


def test_truncated_launch_exact_aggregates_creator_related_bundle():
    fields = compute_strategy_evidence(_evidence(
        first_block_truncated=True,
        window_deltas_truncated=True,
        flows_truncated=True,
        funding_links=[
            {"source": "funder", "destination": "creator-wallet",
             "agreement": 2},
            {"source": "funder", "destination": "h1", "agreement": 2},
        ],
        launch_aggregates={
            "window": _window_aggregate(
                creator_sold_60s_raw="100000",
                creator_sold_60s_complete_count=3,
                creator_sold_5m_raw="150000",
                creator_sold_5m_complete_count=4,
                creator_flow_60s_reconciled_count=3,
                creator_flow_5m_reconciled_count=4,
                related_sold_5m_raw="50000",
                total_sold_5m_raw="900000",
            ),
            "first_block": {
                "bought_provider_incomplete_count": 0,
                "first_block_external_buyers": 1500,
                "sniper_wallets_first_3_blocks": 2100,
                "bundle_raw": "20000",
                "bundle_incomplete_count": 0,
            },
            "wash": {
                "incomplete_count": 0,
                "round_trippers_truncated": False,
                "round_trippers": [],
            },
        },
    ))
    assert fields["creator_sold_within_60s"] is True
    assert fields["creator_sold_supply_pct_60s"] == 10.0
    assert fields["creator_sold_supply_pct_5m"] == 15.0
    assert fields["related_wallet_sold_supply_pct_5m"] == 5.0
    assert fields["creator_bundle_supply_pct"] == 2.0
    assert fields["first_block_external_buyers"] == 1500
    assert fields["sniper_wallets_first_3_blocks"] == 2100
    assert fields["wash_trade_suspected"] is False


def test_truncated_launch_without_aggregates_stays_unknown():
    fields = compute_strategy_evidence(_evidence(
        first_block_truncated=True,
        window_deltas_truncated=True,
        flows_truncated=True,
    ))
    assert fields["creator_bundle_supply_pct"] is None
    assert fields["first_block_external_buyers"] is None
    assert fields["creator_sold_within_60s"] is None
    assert fields["related_wallet_sold_supply_pct_5m"] is None
    assert fields["wash_trade_suspected"] is None


def test_truncated_wash_aggregate_round_trippers():
    trippers = [{
        "actor": f"wash-{index}",
        "buy_at_ms": CREATED_MS + 1_000 + index * 1_000,
        "sell_at_ms": CREATED_MS + 10_000 + index * 1_000,
    } for index in range(3)]
    base = _evidence(
        window_deltas_truncated=True,
        launch_aggregates={
            "window": _window_aggregate(),
            "wash": {
                "incomplete_count": 0,
                "round_trippers_truncated": False,
                "round_trippers": trippers,
            },
        },
    )
    coordinated = {**base, "wash_funding_query_ok": True,
                   "wash_funding_links": [
                       {"source": "common", "destination": "wash-0",
                        "agreement": 2},
                       {"source": "common", "destination": "wash-1",
                        "agreement": 2},
                   ]}
    assert compute_strategy_evidence(
        coordinated)["wash_trade_suspected"] is True
    unlinked = {**base, "wash_funding_query_ok": True,
                "wash_funding_links": []}
    assert compute_strategy_evidence(
        unlinked)["wash_trade_suspected"] is False
    unknown = {**base, "wash_funding_query_ok": False}
    assert compute_strategy_evidence(
        unknown)["wash_trade_suspected"] is None


class _FakeConn:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    async def fetchrow(self, query, *args):
        self.calls.append((query, args))
        return self.responses.pop(0)

    async def fetch(self, query, *args):
        self.calls.append((query, args))
        return self.responses.pop(0)


def _delta_row(actor, relation, at, amount, signature):
    return {
        "actor_wallet": actor, "relation": relation, "observed_at": at,
        "signature": signature, "token_delta_raw": str(amount),
        "balance_status": "complete", "direction_consistent": True,
    }


def test_fetch_wash_seed_only_round_trippers_over_256_actors():
    now = datetime.now(timezone.utc)
    created = now - timedelta(minutes=10)
    rows = [
        _delta_row(f"buyer-{index}", "bought",
                   created + timedelta(seconds=30), 100, f"buy-{index}")
        for index in range(300)
    ]
    for index in range(3):
        rows.append(_delta_row(
            f"wash-{index}", "bought",
            created + timedelta(seconds=1 + index), 1000, f"wb-{index}"))
        rows.append(_delta_row(
            f"wash-{index}", "sold",
            created + timedelta(seconds=10 + index), -950, f"ws-{index}"))
    conn = _FakeConn([
        {"prior_count": 0},
        {"complete_count": 0, "other_count": 0},
        [],          # slot rows
        [],          # first block
        rows,        # window deltas
        [],          # wash funding walk
        [],          # flows
        [],          # funding links
        [],          # graph edges
        None,        # liquidity then
    ])
    fetched = asyncio.run(fetch_strategy_evidence_rows(
        conn, mint="mint", creator="creator", created_at=created,
        created_slot=100, provider_ids=["a", "b"], holder_owners=[],
        pair_address="pair", quote_mint="quote", now=now,
    ))
    walk = [args for query, args in conn.calls if "funding_walk" in query]
    assert len(walk) == 1
    # Seed is exactly the round-trippers, not the 303 window actors.
    assert walk[0][0] == ["wash-0", "wash-1", "wash-2"]
    assert fetched["wash_funding_query_ok"] is True
    assert fetched["graph_edges_truncated"] is False
    assert fetched["launch_aggregates"] is None


def test_fetch_graph_truncation_flag_and_aggregate_phase():
    now = datetime.now(timezone.utc)
    created = now - timedelta(minutes=10)
    window_rows = [
        _delta_row(f"buyer-{index}", "bought",
                   created + timedelta(seconds=30), 100, f"buy-{index}")
        for index in range(2001)
    ]
    graph_rows = [{
        "from_entity_id": "creator", "to_entity_id": f"w-{index}",
        "relation": "funded_by", "provider_count": 2,
    } for index in range(501)]
    conn = _FakeConn([
        {"prior_count": 0},
        {"complete_count": 0, "other_count": 0},
        [],              # slot rows
        [],              # first block
        window_rows,     # window deltas (truncated)
        [],              # flows
        [],              # funding links
        graph_rows,      # graph edges (truncated)
        None,            # liquidity then
        _window_aggregate(creator_sold_5m_raw="0"),   # window aggregate
        {                # flows aggregate
            "creator_flow_60s_reconciled_count": 0,
            "creator_flow_60s_unreconciled_count": 0,
            "creator_flow_5m_reconciled_count": 0,
            "creator_flow_5m_unreconciled_count": 0,
        },
        [],              # wash round-trippers aggregate
    ])
    fetched = asyncio.run(fetch_strategy_evidence_rows(
        conn, mint="mint", creator="creator", created_at=created,
        created_slot=100, provider_ids=["a", "b"], holder_owners=[],
        pair_address="pair", quote_mint="quote", now=now,
    ))
    assert fetched["window_deltas_truncated"] is True
    assert fetched["graph_edges_truncated"] is True
    assert len(fetched["graph_edges"]) == 500
    assert fetched["launch_aggregates"]["wash"]["round_trippers"] == []
    queries = "\n".join(query for query, _ in conn.calls)
    assert "creator_sold_60s_raw" in queries
    assert "matched_sold" in queries


def test_build_evidence_input_null_demand_and_graph_flag():
    now = datetime.now(timezone.utc)
    evidence = build_evidence_input(
        now=now,
        launch={"creator": "creator",
                "created_at": now - timedelta(minutes=10),
                "created_slot": 100, "completeness": "complete"},
        feed_healthy=True,
        provider_ids=["a", "b"],
        authority_rows=[],
        authority_quorum=False,
        holder_data=None,
        market=None,
        route_quote=None,
        launch_flow={"organic_buyers_30s": None,
                     "unique_buyers_5m": None,
                     "demand_related_known": False},
        fetched={
            "prior_count": 0, "prior_60m_complete": 0,
            "prior_60m_other": 0, "priors": [], "slot_rows": [],
            "first_block_events": [], "window_deltas": [], "flows": [],
            "funding_links": [], "funding_query_ok": True,
            "graph_edges": [], "graph_edges_truncated": True,
            "launch_aggregates": {"wash": {"incomplete_count": 0}},
            "liquidity_then": None,
        },
    )
    assert evidence["organic_buyers_30s"] is None
    assert evidence["unique_buyers_5m"] is None
    assert evidence["graph_edges_truncated"] is True
    assert evidence["launch_aggregates"] == {"wash": {"incomplete_count": 0}}
    fields = compute_strategy_evidence(evidence)
    assert fields["organic_buyers_30s"] is None
    assert fields["unique_buyers"] is None
