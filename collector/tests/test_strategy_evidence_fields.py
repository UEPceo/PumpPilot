"""Fail-closed coverage for live strategy-input fields Rust requires.

Each field has a present path and an unavailable path. Unavailable inputs stay
None; they are not coerced to false or zero. The contract test checks the JSON
paths collector_strategy_input.rs reads, including JSON numbers for the two
fields that decoder accepts only via as_f64().
"""
from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone

import pytest
from unittest.mock import AsyncMock

from collector.strategy_evidence import (
    apply_strategy_evidence,
    build_evidence_input,
    build_launch_slot_coverage,
    compute_strategy_evidence,
    execution_provider_quorum,
    execution_quorum_and_costs,
    fetch_strategy_evidence_rows,
    holder_concentration,
    holder_concentration_from_rpc,
    jupiter_round_trip_cost_fraction,
    mint_controls_from_authority_rows,
    missing_execution_completeness_fields,
    missing_rust_completeness_fields,
)
from collector.jupiter_route_quotes import SOL_MINT, JupiterQuoteError
from collector.sell_depth import (
    clear_depth_cache, executable_sell_depth_ratio, intended_position_lamports,
    quote_sell_depth_ladder,
)
from collector.token2022_extensions import (
    TOKEN_2022_PROGRAM,
    TOKEN_PROGRAM,
    parse_mint_extensions,
    parse_mint_extensions_from_rpc,
)


CREATED_MS = 1_700_000_000_000
SUPPLY = 1_000_000


def _depth_quote(multiple, impact, *, successful=True, age_ms=200, sell_out=None):
    return {
        "multiple": multiple,
        "successful": successful,
        "age_ms": age_ms,
        "sell_impact_pct": impact,
        "buy_in_lamports": 100_000_000 * multiple,
        "sell_out_lamports": sell_out if sell_out is not None else 99_000_000 * multiple,
    }


def _depth_quotes():
    # 5x impact is over the engine's 2% route-impact cap, so the ratio stops at 3.
    return [
        _depth_quote(1, "0.4"),
        _depth_quote(2, "0.9"),
        _depth_quote(3, "1.6"),
        _depth_quote(5, "4.0"),
    ]


def _accounts():
    amounts = {
        "h1": 200_000, "h2": 150_000, "h3": 150_000, "h4": 100_000,
        "h5": 100_000, "h6": 100_000, "h7": 100_000, "h8": 100_000,
    }
    return [{"owner": owner, "amount_raw": str(amount)} for owner, amount in amounts.items()]


def _buy(slot, actor, amount):
    return {
        "slot": slot, "relation": "bought", "actor": actor, "provider_count": 2,
        "token_delta": amount, "delta_complete": True, "observed_at_ms": CREATED_MS + 1_000,
    }


@pytest.fixture
def complete_evidence():
    return {
        "now_ms": CREATED_MS + 600_000,
        "creator": "creator-wallet",
        "created_at_ms": CREATED_MS,
        "created_slot": 100,
        "launch_completeness": "complete",
        "feed_healthy": True,
        "supply_raw": SUPPLY,
        "holder_supply_raw": SUPPLY,
        "holder_accounts": _accounts(),
        "mint_controls": {
            "permanent_delegate": False,
            "transfer_hook_present": False,
            "default_frozen": False,
            "non_transferable": False,
            "transfer_fee_pct": 0.0,
        },
        "prior_count": 0,
        "prior_60m_complete": 0,
        "prior_60m_other": 0,
        "priors": [],
        "slot_covered": {100: True, 101: True, 102: True},
        "first_block_events": [
            _buy(100, "creator-wallet", 20_000),
            _buy(100, "ext-1", 10_000),
            _buy(100, "ext-2", 10_000),
            _buy(100, "ext-3", 10_000),
            _buy(101, "sniper-4", 5_000),
        ],
        "first_block_truncated": False,
        "window_deltas": [],
        "window_deltas_truncated": False,
        "flows": [],
        "flows_truncated": False,
        "funding_links": [
            {"source": "funder", "destination": "creator-wallet", "agreement": 2},
            {"source": "funder", "destination": "not-a-holder", "agreement": 2},
        ],
        "funding_query_ok": True,
        "graph_edges": [],
        "market_age_ms": 1_000,
        "liquidity_now_quote": "40",
        "liquidity_then_quote": "50",
        "liquidity_then_age_ms": 60_000,
        "liquidity_then_same_market": True,
        "price_now": "1",
        "price_then": "2",
        "sell_quote_out_raw": "1000",
        "sell_quote_impact_pct": "1.25",
        "sell_quote_observed_at_ms": CREATED_MS + 599_000,
        "organic_buyers_30s": 12,
        "unique_buyers_5m": 40,
        "sell_depth_quotes": _depth_quotes(),
    }


@pytest.fixture
def empty_components():
    return {
        "token_snapshot": {"status": "partial", "data": {}},
        "launch_behaviour": {
            "status": "partial",
            "data": {"feed_gap_detected": False, "organic_buyers_30s": 12},
        },
        "token_control_and_ownership_risk": {
            "status": "partial",
            "data": {
                "mint_authority_active": False,
                "freeze_authority_active": False,
                "feed_gap_detected": False,
            },
        },
    }


def _tlv(extension_type: int, value: bytes) -> bytes:
    return extension_type.to_bytes(2, "little") + len(value).to_bytes(2, "little") + value


def _rpc_account(owner: str, raw: bytes):
    return {"result": {"context": {"slot": 10}, "value": {
        "owner": owner,
        "data": [base64.b64encode(raw).decode(), "base64"],
    }}}


def test_top10_holder_pct_from_complete_largest_accounts(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["top1_holder_pct"] == 20.0
    assert fields["top5_holder_pct"] == 70.0
    assert fields["top10_holder_pct"] == 100.0
    assert fields["sources"]["top10_holder_pct"] == "getTokenLargestAccounts_supply_share"


def test_top10_holder_pct_unavailable_when_sample_does_not_match_supply():
    # Residual bound: unseen supply is added whole to the top-N share.
    partial = holder_concentration(
        [{"owner": "h1", "amount_raw": "250000"}], 1_000_000,
    )
    assert partial is not None
    assert partial["top10_holder_pct"] == 100.0
    truncated = holder_concentration(
        [{"owner": f"h{i}", "amount_raw": "1"} for i in range(20)], 1_000_000,
    )
    assert truncated is not None
    assert truncated["top10_holder_pct"] == 0.001
    inconsistent = holder_concentration_from_rpc(
        {"error": {"code": -32600, "message": "failed"}}, 1_000_000,
    )
    assert inconsistent is None


def test_top10_holder_pct_from_mocked_largest_accounts_rpc():
    body = {"result": {"context": {"slot": 4}, "value": [
        {"address": "acct-a", "amount": "250000"},
        {"address": "acct-b", "amount": "750000"},
    ]}}
    parsed = holder_concentration_from_rpc(body, "1000000")
    assert parsed["top1_holder_pct"] == 75.0
    assert parsed["top10_holder_pct"] == 100.0
    assert holder_concentration_from_rpc({"result": {}}, 100) is None


def test_holder_top_n_is_max_across_dual_providers():
    provider_a = [
        {"owner": f"a{i}", "amount_raw": "10000"} for i in range(20)]
    provider_b = [{"owner": "vault", "amount_raw": "300000"}] + [
        {"owner": f"b{i}", "amount_raw": "10000"} for i in range(19)]
    fields = compute_strategy_evidence({
        "supply_raw": "1000000",
        "holder_supply_raw": "1000000",
        "holder_accounts": provider_a,
        "holder_accounts_by_provider": [provider_a, provider_b],
        "funding_query_ok": True,
    })
    # Maximum across the agreement, not the first provider (10/5/1%).
    assert fields["top1_holder_pct"] == 30.0
    assert fields["top5_holder_pct"] == 34.0
    assert fields["top10_holder_pct"] == 39.0
    # Related diagnostics: observed 0, residual bound from the
    # smaller-accounted sample (20% accounted -> 80% bound).
    assert fields["related_wallet_observed_supply_pct"] == 0.0
    assert fields["related_wallet_residual_bound_pct"] == 80.0
    assert fields["holder_top20_accounted_pct"] == 20.0


def test_apply_does_not_overwrite_snapshot_top10_with_none(empty_components):
    empty_components["token_snapshot"]["data"]["top10_holder_pct"] = 55.0
    apply_strategy_evidence(empty_components, compute_strategy_evidence({}))
    assert empty_components["token_snapshot"]["data"]["top10_holder_pct"] == 55.0


def test_creator_rug_rate_zero_only_for_complete_launch_with_no_priors(complete_evidence):
    assert compute_strategy_evidence(complete_evidence)["creator_rug_rate"] == 0.0
    partial = {**complete_evidence, "launch_completeness": "partial"}
    assert compute_strategy_evidence(partial)["creator_rug_rate"] is None
    missing_history = {**complete_evidence, "prior_count": None}
    assert compute_strategy_evidence(missing_history)["creator_rug_rate"] is None


def test_creator_rug_rate_from_classified_priors_and_unknown_prior():
    created = CREATED_MS - 3_600_000
    clean = {
        "completeness": "complete", "created_slot_covered": True, "supply_raw": 100,
        "created_at_ms": created, "sells": [],
    }
    dumped = {
        "completeness": "complete", "created_slot_covered": True, "supply_raw": 100,
        "created_at_ms": created,
        "sells": [{
            "relation": "sold", "delta_complete": True, "token_delta": -25,
            "observed_at_ms": created + 1_000,
        }],
    }
    base = {
        "creator": "creator-wallet", "created_at_ms": CREATED_MS,
        "launch_completeness": "complete", "prior_60m_complete": 0, "prior_60m_other": 0,
    }
    rated = compute_strategy_evidence({
        **base, "prior_count": 2, "priors": [clean, dumped],
    })
    assert rated["creator_rug_rate"] == 0.5
    unknown = compute_strategy_evidence({
        **base, "prior_count": 1, "priors": [{**clean, "created_slot_covered": False}],
    })
    assert unknown["creator_rug_rate"] == 1.0  # conservative upper bound
    # >40 priors: newest-40 detail examined clean, unexamined still
    # count as rugged, but the bound is no longer a permanent 1.0.
    prolific = compute_strategy_evidence({
        **base, "prior_count": 50, "priors": [clean] * 40,
    })
    assert prolific["creator_rug_rate"] == 0.2
    assert prolific["creator_prior_count"] == 50
    assert prolific["creator_prior_detail_examined"] == 40


def test_creator_prior_launches_60m_counts_only_complete_rows(complete_evidence):
    counted = {**complete_evidence, "prior_60m_complete": 2, "prior_60m_other": 0}
    assert compute_strategy_evidence(counted)["creator_prior_launches_60m"] == 2
    censored = {**complete_evidence, "prior_60m_complete": 2, "prior_60m_other": 1}
    assert compute_strategy_evidence(censored)["creator_prior_launches_60m"] == 3  # complete+other bound
    partial = {**complete_evidence, "launch_completeness": "partial", "prior_60m_complete": 0, "prior_60m_other": 0}
    assert compute_strategy_evidence(partial)["creator_prior_launches_60m"] is None


def test_creator_sold_within_60s_false_only_after_covered_window(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["creator_sold_within_60s"] is False
    assert fields["creator_sold_supply_pct_60s"] == 0.0
    assert fields["creator_sold_supply_pct_5m"] == 0.0
    too_soon = {**complete_evidence, "now_ms": CREATED_MS + 30_000}
    assert compute_strategy_evidence(too_soon)["creator_sold_within_60s"] is None
    uncovered = {**complete_evidence, "slot_covered": {}}
    assert compute_strategy_evidence(uncovered)["creator_sold_within_60s"] is None


def test_creator_sold_within_60s_true_when_reconciled_sell_is_observed(complete_evidence):
    sold = {**complete_evidence, "flows": [{
        "actor": "creator-wallet", "direction": "outflow_from_token",
        "observed_at_ms": CREATED_MS + 5_000, "reconciled": True,
    }], "window_deltas": [{
        "actor": "creator-wallet", "relation": "sold", "delta_complete": True,
        "token_delta": -100_000, "observed_at_ms": CREATED_MS + 5_000,
    }]}
    fields = compute_strategy_evidence(sold)
    assert fields["creator_sold_within_60s"] is True
    assert fields["creator_sold_supply_pct_60s"] == 10.0


def test_creator_bundle_external_buyers_and_snipers(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["creator_bundle_supply_pct"] == 2.0
    assert fields["first_block_external_buyers"] == 3
    assert fields["sniper_wallets_first_3_blocks"] == 4


def test_launch_counts_unavailable_without_slot_coverage_or_when_unreconciled(complete_evidence):
    uncovered = {**complete_evidence, "slot_covered": {100: False, 101: True, 102: True}}
    fields = compute_strategy_evidence(uncovered)
    assert fields["first_block_external_buyers"] is None
    assert fields["creator_bundle_supply_pct"] is None
    assert fields["sniper_wallets_first_3_blocks"] is None
    dirty = {**complete_evidence, "first_block_events": [
        *_buy_list(), {"slot": 100, "relation": "bought", "actor": "mystery", "provider_count": 1},
    ]}
    assert compute_strategy_evidence(dirty)["first_block_external_buyers"] is None


def _buy_list():
    return [
        _buy(100, "creator-wallet", 20_000),
        _buy(100, "ext-1", 10_000),
    ]


def test_bundle_pct_bounded_by_all_first_slot_buys_when_funding_unknown(complete_evidence):
    unknown_funding = {**complete_evidence, "funding_query_ok": False, "funding_links": []}
    # All first-slot buys: 20k creator + 3x10k external = 5% of supply.
    assert compute_strategy_evidence(unknown_funding)["creator_bundle_supply_pct"] == 5.0
    only_creator = {**unknown_funding, "first_block_events": [_buy(100, "creator-wallet", 20_000)]}
    assert compute_strategy_evidence(only_creator)["creator_bundle_supply_pct"] == 2.0


def _wash_round_trip_rows(actors):
    deltas, flows = [], []
    for index, actor in enumerate(actors):
        buy_at = CREATED_MS + 1_000 + index * 1_000
        sell_at = CREATED_MS + 10_000 + index * 1_000
        for relation, observed, amount, signature, direction in (
            ("bought", buy_at, 1_000, f"{actor}-buy", "inflow_to_token"),
            ("sold", sell_at, -950, f"{actor}-sell", "outflow_from_token"),
        ):
            deltas.append({
                "actor": actor, "relation": relation, "observed_at_ms": observed,
                "token_delta": amount, "delta_complete": True, "signature": signature,
            })
            flows.append({
                "actor": actor, "direction": direction, "observed_at_ms": observed,
                "signature": signature, "reconciled": True,
            })
    return deltas, flows


def test_wash_trade_requires_coordinated_multi_wallet_shared_funder(complete_evidence):
    assert compute_strategy_evidence(complete_evidence)["wash_trade_suspected"] is False

    # A single wallet buying and selling is not enough to label manipulation.
    deltas, flows = _wash_round_trip_rows(["ext-1"])
    single = {**complete_evidence, "window_deltas": deltas, "flows": flows}
    assert compute_strategy_evidence(single)["wash_trade_suspected"] is False

    # Three synchronized round-trippers without a confirmed shared funder
    # remain non-positive; funding-query failures are unknown, not clean.
    deltas, flows = _wash_round_trip_rows(["ext-1", "ext-2", "ext-3"])
    unlinked = {
        **complete_evidence, "window_deltas": deltas, "flows": flows,
        "wash_funding_query_ok": True, "wash_funding_links": [],
    }
    assert compute_strategy_evidence(unlinked)["wash_trade_suspected"] is False

    coordinated = {
        **unlinked,
        "wash_funding_links": [
            {"source": "common-funder", "destination": "ext-1", "agreement": 2, "hops": 2},
            {"source": "common-funder", "destination": "ext-2", "agreement": 2, "hops": 2},
        ],
    }
    assert compute_strategy_evidence(coordinated)["wash_trade_suspected"] is True

    # Wash is measured in token units: unreconciled quote flows do not
    # hide exact token round-trips (native-SOL curve trades).
    unreconciled = {
        **coordinated,
        "flows": [{**row, "reconciled": False} for row in flows],
    }
    assert compute_strategy_evidence(unreconciled)["wash_trade_suspected"] is True
    incomplete = {
        **coordinated,
        "window_deltas": [{**row, "delta_complete": False} for row in deltas],
    }
    assert compute_strategy_evidence(incomplete)["wash_trade_suspected"] is None

    unknown_funding = {**coordinated, "wash_funding_query_ok": False}
    assert compute_strategy_evidence(unknown_funding)["wash_trade_suspected"] is None


def test_funding_cluster_false_when_known_funder_does_not_hold(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["creator_funding_cluster_detected"] is False
    assert fields["related_wallet_supply_pct"] == 0.0
    assert fields["related_wallet_sold_supply_pct_5m"] == 0.0


def test_funding_cluster_true_from_shared_funder_and_unknown_without_links(complete_evidence):
    linked = {**complete_evidence, "funding_links": [
        {"source": "funder", "destination": "creator-wallet", "agreement": 2},
        {"source": "funder", "destination": "h1", "agreement": 2},
    ], "window_deltas": [{
        "actor": "h1", "relation": "sold", "delta_complete": True,
        "token_delta": -50_000, "observed_at_ms": CREATED_MS + 120_000,
    }]}
    fields = compute_strategy_evidence(linked)
    assert fields["creator_funding_cluster_detected"] is True
    assert fields["related_wallet_supply_pct"] == 20.0
    assert fields["related_wallet_sold_supply_pct_5m"] == 5.0
    unknown = {**complete_evidence, "funding_links": [], "funding_query_ok": True}
    assert compute_strategy_evidence(unknown)["creator_funding_cluster_detected"] is False  # residual-bound proof


def test_mint_controls_absent_on_classic_spl_and_unknown_when_extensions_unparsed():
    spl = {"owner_program": TOKEN_PROGRAM, "token_2022_extensions_present": False, "account_data_len": 82}
    controls = mint_controls_from_authority_rows([spl, dict(spl)])
    assert controls == {
        "permanent_delegate": False,
        "transfer_hook_present": False,
        "default_frozen": False,
        "non_transferable": False,
        "transfer_fee_pct": 0.0,
    }
    flagged = {**spl, "token_2022_extensions_present": True}
    assert mint_controls_from_authority_rows([flagged, flagged]) is None
    assert mint_controls_from_authority_rows([spl]) is None


def test_token2022_extensions_from_mocked_get_account_info():
    permanent = bytes([7]) * 32
    hook = bytes(32) + bytes([9]) * 32
    fee = bytearray(108)
    fee[72 + 16:72 + 18] = (250).to_bytes(2, "little")
    fee[90:98] = (0).to_bytes(8, "little")
    fee[90 + 16:90 + 18] = (250).to_bytes(2, "little")
    raw = bytearray(166)
    raw[165] = 1
    raw += _tlv(12, permanent)
    raw += _tlv(14, hook)
    raw += _tlv(6, bytes([2]))
    raw += _tlv(9, b"")
    raw += _tlv(1, bytes(fee))
    parsed = parse_mint_extensions_from_rpc(_rpc_account(TOKEN_2022_PROGRAM, bytes(raw)))
    assert parsed["extensions_parse_status"] == "parsed"
    assert parsed["permanent_delegate"] is True
    assert parsed["transfer_hook_present"] is True
    assert parsed["default_frozen"] is True
    assert parsed["non_transferable"] is True
    assert parsed["transfer_fee_bps"] == 250


def test_token2022_extensions_absent_and_unparsed_paths():
    classic = parse_mint_extensions(TOKEN_PROGRAM, bytes(82))
    assert classic["permanent_delegate"] is False
    assert classic["transfer_fee_bps"] == 0
    assert classic["extensions_parse_status"] == "spl_no_extensions"
    base_only = parse_mint_extensions(TOKEN_2022_PROGRAM, bytes(82))
    assert base_only["transfer_hook_present"] is False
    assert base_only["extensions_parse_status"] == "token2022_no_extensions"
    bare_extended = bytearray(166)
    bare_extended[165] = 1
    assert parse_mint_extensions(
        TOKEN_2022_PROGRAM, bytes(bare_extended)
    )["extensions_parse_status"] == "parsed"
    dirty_padding = bytearray(bare_extended)
    dirty_padding[100] = 1
    assert parse_mint_extensions(
        TOKEN_2022_PROGRAM, bytes(dirty_padding)
    )["extensions_parse_status"] == "unparsed"
    truncated = parse_mint_extensions_from_rpc(_rpc_account(TOKEN_2022_PROGRAM, bytes(90)))
    assert truncated["extensions_parse_status"] == "unparsed"
    assert truncated["permanent_delegate"] is None
    assert parse_mint_extensions_from_rpc({"error": {"code": -1}})["transfer_fee_bps"] is None
    ambiguous = bytearray(108)
    ambiguous[72 + 16:72 + 18] = (100).to_bytes(2, "little")
    ambiguous[90:98] = (50).to_bytes(8, "little")
    ambiguous[90 + 16:90 + 18] = (900).to_bytes(2, "little")
    raw = bytearray(166)
    raw[165] = 1
    raw += _tlv(1, bytes(ambiguous))
    parsed = parse_mint_extensions(TOKEN_2022_PROGRAM, bytes(raw))
    assert parsed["extensions_parse_status"] == "parsed"
    assert parsed["transfer_fee_bps"] is None
    assert parsed["permanent_delegate"] is False


def test_liquidity_drawdown_and_sell_quote_present_or_stale(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["liquidity_quote"] == 40.0
    assert fields["liquidity_60s_ago_quote"] == 50.0
    assert fields["price_drawdown_60s_pct"] == 50.0
    assert isinstance(fields["liquidity_60s_ago_quote"], float)
    assert isinstance(fields["price_drawdown_60s_pct"], float)
    assert fields["sell_quote_available"] is True
    assert fields["sell_quote_age_ms"] == 1_000
    assert fields["sell_price_impact_pct"] == 1.25
    stale = {**complete_evidence, "market_age_ms": 200_000}
    assert compute_strategy_evidence(stale)["liquidity_quote"] is None
    assert compute_strategy_evidence(stale)["price_drawdown_60s_pct"] is None
    old_quote = {**complete_evidence, "sell_quote_observed_at_ms": CREATED_MS}
    assert compute_strategy_evidence(old_quote)["sell_quote_available"] is None
    rising = {**complete_evidence, "price_now": "3", "price_then": "2"}
    assert compute_strategy_evidence(rising)["price_drawdown_60s_pct"] == 0.0


def test_sell_depth_ratio_is_largest_quoted_multiple_inside_impact_cap(complete_evidence):
    fields = compute_strategy_evidence(complete_evidence)
    assert fields["sell_depth_to_position_ratio"] == 3.0
    assert fields["sources"]["sell_depth_to_position_ratio"] == "jupiter_sell_quotes_at_1x_2x_3x_5x_position"
    without_quotes = {**complete_evidence, "sell_depth_quotes": None}
    assert compute_strategy_evidence(without_quotes)["sell_depth_to_position_ratio"] is None


def test_sell_depth_partial_and_unavailable_quotes():
    assert executable_sell_depth_ratio(None) is None
    assert executable_sell_depth_ratio([]) is None
    only_one = [_depth_quote(1, "0.2"), _depth_quote(2, None, successful=False)]
    assert executable_sell_depth_ratio(only_one) is None
    two_sizes = [_depth_quote(1, "0.5"), _depth_quote(2, "1.5"), _depth_quote(3, None, successful=False)]
    assert executable_sell_depth_ratio(two_sizes) == 2.0
    none_inside_cap = [_depth_quote(1, "3.0"), _depth_quote(2, "6.0")]
    assert executable_sell_depth_ratio(none_inside_cap) == 0.0
    # Completed batch stays usable through the 55 s cache TTL /
    # depth evidence age (raised from 40 s so depth duty cycle
    # covers the 45 s refire throttle plus the ~11 s ladder);
    # beyond it depth is missing, fail-closed.
    from collector.sell_depth import CACHE_TTL_MS, DEPTH_EVIDENCE_MAX_AGE_MS
    assert CACHE_TTL_MS == 55_000
    assert DEPTH_EVIDENCE_MAX_AGE_MS == 55_000
    cached = [_depth_quote(1, "0.2", age_ms=50_000), _depth_quote(2, "0.4", age_ms=50_000)]
    assert executable_sell_depth_ratio(cached) == 2.0
    stale = [_depth_quote(1, "0.2", age_ms=56_000), _depth_quote(2, "0.4", age_ms=56_000)]
    assert executable_sell_depth_ratio(stale) is None
    invented = [_depth_quote(1, "0.2"), _depth_quote(4, "0.2"), _depth_quote(10, "0.1")]
    assert executable_sell_depth_ratio(invented) is None
    loss_only = [
        _depth_quote(1, None, sell_out=99_000_000),
        _depth_quote(2, None, sell_out=196_000_000),
        _depth_quote(3, None, sell_out=270_000_000),
    ]
    assert executable_sell_depth_ratio(loss_only) == 2.0


def test_intended_position_uses_account_risk_and_stays_unknown_without_it():
    lamports = intended_position_lamports({
        "equity_sol": "10", "risk_fraction": "0.005", "stop_distance_fraction": "0.15",
        "max_position_sol": "1", "current_exposure_sol": "0.2", "max_exposure_sol": "0.5",
    })
    # Research caps risk at 0.001 and the quote size at 0.03 SOL, so depth
    # is probed at the notional an entry would actually take.
    assert lamports == 30_000_000
    assert intended_position_lamports(None) is None
    assert intended_position_lamports({"equity_sol": "0", "risk_fraction": "0.01",
                                       "stop_distance_fraction": "0.1", "max_position_sol": "1",
                                       "current_exposure_sol": "0", "max_exposure_sol": "1"}) is None


def test_empty_input_does_not_default_booleans_or_zeros():
    fields = compute_strategy_evidence({})
    for key, value in fields.items():
        if key in ("sources", "holder_vault_exclusion"):
            # Provenance, not a value: empty input explicitly records
            # that no vault exclusion was proven.
            continue
        assert value is None, key
    assert fields["holder_vault_exclusion"]["status"] == (
        "not_proven_counted_as_holder")
    assert fields["creator_sold_within_60s"] is None
    assert fields["wash_trade_suspected"] is None
    assert fields["permanent_delegate"] is None
    assert fields["creator_rug_rate"] is None
    assert fields["top10_holder_pct"] is None


def test_complete_payload_satisfies_rust_completeness_except_sell_depth(complete_evidence, empty_components):
    fields = compute_strategy_evidence(complete_evidence)
    apply_strategy_evidence(empty_components, fields)
    missing = missing_rust_completeness_fields(empty_components)
    assert missing == []
    assert empty_components["launch_behaviour"]["data"]["checkpoint"]["sell_depth_to_position_ratio"] == 3.0
    risk = empty_components["token_control_and_ownership_risk"]["data"]
    assert isinstance(risk["liquidity_60s_ago_quote"], float)
    assert isinstance(risk["price_drawdown_60s_pct"], float)
    assert empty_components["launch_behaviour"]["data"]["checkpoint"]["unique_buyers"] == 40
    string_price = {**risk, "price_drawdown_60s_pct": "50"}
    broken = {
        **empty_components,
        "token_control_and_ownership_risk": {"data": string_price},
    }
    assert "token_control.price_drawdown_60s_pct" in missing_rust_completeness_fields(broken)


def test_unavailable_payload_leaves_rust_fields_missing(empty_components):
    apply_strategy_evidence(empty_components, compute_strategy_evidence({}))
    missing = missing_rust_completeness_fields(empty_components)
    assert "token_snapshot.top10_holder_pct" in missing
    assert "token_snapshot.creator_rug_rate" in missing
    assert "launch_behaviour.creator_sold_within_60s" in missing
    assert "token_control.permanent_delegate" in missing
    assert "token_control.creator_funding_cluster_detected" in missing
    assert "launch_behaviour.creator_bundle_supply_pct" in missing
    launch = empty_components["launch_behaviour"]["data"]
    assert launch["creator_sold_within_60s"] is None
    assert launch["wash_trade_suspected"] is None
    # unique_buyers is written explicitly as None without a live
    # count, so no stale checkpoint value can pass the gate.
    assert launch["checkpoint"]["unique_buyers"] is None


class _FakeConn:
    def __init__(self, responses):
        self.responses = list(responses)
        self.queries = []

    async def fetchrow(self, query, *args):
        self.queries.append(query)
        return self.responses.pop(0)

    async def fetch(self, query, *args):
        self.queries.append(query)
        return self.responses.pop(0)


def test_fetch_uses_collector_tables_and_keeps_zero_priors():
    now = datetime.now(timezone.utc)
    conn = _FakeConn([
        {"prior_count": 0},
        {"complete_count": 0, "other_count": 0},
        [],
        [],
        [],
        [],
        [],
        [],
        None,
    ])
    fetched = asyncio.run(fetch_strategy_evidence_rows(
        conn, mint="mint", creator="creator", created_at=now - timedelta(minutes=10),
        created_slot=100, provider_ids=["a", "b"], holder_owners=["h1"],
        pair_address="pair", quote_mint="So11111111111111111111111111111111111111112",
        now=now,
    ))
    assert fetched["prior_count"] == 0
    assert fetched["funding_query_ok"] is True
    assert fetched["first_block_truncated"] is False
    joined = "\n".join(conn.queries)
    assert "token_launches" in joined
    # Priors are bounded to launches before this mint.
    assert "created_at < $3" in joined
    assert "collector_slot_coverage" in joined
    assert "collector_wallet_funding_links" in joined
    assert "getTokenLargestAccounts" not in joined


def test_build_evidence_input_normalizes_rows_without_filling_gaps():
    now = datetime.now(timezone.utc)
    created = now - timedelta(minutes=10)
    evidence = build_evidence_input(
        now=now,
        launch={"creator": "creator", "created_at": created, "created_slot": 100, "completeness": "complete"},
        feed_healthy=True,
        provider_ids=["prov-a", "prov-b"],
        authority_rows=[
            {"supply_raw": "1000", "owner_program": TOKEN_PROGRAM, "token_2022_extensions_present": False,
             "account_data_len": 82, "extensions_parse_status": None},
            {"supply_raw": "1000", "owner_program": TOKEN_PROGRAM, "token_2022_extensions_present": False,
             "account_data_len": 82, "extensions_parse_status": None},
        ],
        authority_quorum=True,
        holder_data={"accounts": [{"owner": "h1", "amount_raw": "1000"}], "supply_raw": "1000"},
        market={"observed_at": now - timedelta(seconds=2), "liquidity_quote": "3", "price_native": "1",
                "quote_token_address": "quote"},
        route_quote=None,
        launch_flow={"organic_buyers_30s": 4, "unique_buyers_5m": 9},
        fetched={
            "prior_count": 0, "prior_60m_complete": 0, "prior_60m_other": 0, "priors": [],
            "slot_rows": [{"slot": 100, "complete": True, "observed_by": ["prov-a", "prov-b"]},
                          {"slot": 101, "complete": True, "observed_by": ["prov-a", "prov-b"]},
                          {"slot": 102, "complete": True, "observed_by": ["prov-a", "prov-b"]}],
            "first_block_events": [], "window_deltas": [], "flows": [],
            "funding_links": [{"source_wallet": "funder", "destination_wallet": "creator", "provider_agreement_count": 2}],
            "funding_query_ok": True, "graph_edges": [], "liquidity_then": None,
        },
    )
    fields = compute_strategy_evidence(evidence)
    assert fields["top10_holder_pct"] == 100.0
    assert fields["permanent_delegate"] is False
    assert fields["transfer_fee_pct"] == 0.0
    assert fields["creator_rug_rate"] == 0.0
    assert fields["organic_buyers_30s"] == 4
    assert fields["sell_quote_available"] is None
    assert fields["liquidity_60s_ago_quote"] is None
    assert fields["sell_depth_to_position_ratio"] is None


def test_ladder_uses_quoted_sizes_only_and_caches(monkeypatch):
    clear_depth_cache()
    calls = []

    async def fake_quote(session, input_mint, output_mint, amount, **kwargs):
        calls.append((input_mint, output_mint, amount, kwargs.get("throttle_after")))
        if input_mint == SOL_MINT:
            return {"out_amount": "1000", "price_impact_pct": "0.2"}
        multiple = int(amount) // 1000
        if multiple == 5:
            raise JupiterQuoteError("jupiter_no_route_or_quote_error")
        return {"out_amount": "100", "price_impact_pct": {1: "0.4", 2: "0.9", 3: "1.5"}[multiple]}

    monkeypatch.setattr("collector.sell_depth.wait_for_jupiter_request_turn", AsyncMock())
    monkeypatch.setattr("collector.sell_depth.fetch_order_quote", fake_quote)
    first = asyncio.run(quote_sell_depth_ladder("mint", 50_000_000, 1_000))
    second = asyncio.run(quote_sell_depth_ladder("mint", 50_000_000, 1_500))
    assert executable_sell_depth_ratio(first) == 3.0
    assert executable_sell_depth_ratio(second) == 3.0
    assert len(calls) == 5
    assert all(call[3] is False for call in calls)
    assert [int(call[2]) // 1000 for call in calls if call[0] != SOL_MINT] == [1, 2, 3, 5]


def test_ladder_buy_failure_does_not_invent_depth(monkeypatch):
    clear_depth_cache()
    calls = []

    async def fake_quote(session, input_mint, output_mint, amount, **kwargs):
        calls.append(input_mint)
        raise JupiterQuoteError("jupiter_upstream_unavailable")

    monkeypatch.setattr("collector.sell_depth.wait_for_jupiter_request_turn", AsyncMock())
    monkeypatch.setattr("collector.sell_depth.fetch_order_quote", fake_quote)
    assert asyncio.run(quote_sell_depth_ladder("mint", 50_000_000, 2_000)) is None
    assert calls == [SOL_MINT]


def test_ladder_wait_is_bounded_and_background_fetch_populates_cache(monkeypatch):
    # Regression 2026-12-16/17: the ladder wait was unbounded and held the
    # cache lock across the fetch, so envelopes queued behind each other's
    # serialized ladders and every candidate degraded on the daemon's 15 s
    # client timeout. The wait must expire fail-closed (None) while the
    # fetch finishes in the background and populates the cache.
    import time as time_module

    clear_depth_cache()
    release = {}

    async def slow_ladder(mint, position_lamports):
        await release["event"].wait()
        return [{"multiple": 1, "successful": True, "age_ms": 0,
                 "sell_impact_pct": "0.4", "buy_in_lamports": position_lamports,
                 "sell_out_lamports": position_lamports}]

    monkeypatch.setattr("collector.sell_depth._fetch_ladder", slow_ladder)

    async def scenario():
        release["event"] = asyncio.Event()
        started = time_module.monotonic()
        result = await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_000, wait_seconds=0.1,
        )
        waited = time_module.monotonic() - started
        assert result is None
        assert waited < 1.0
        release["event"].set()
        await asyncio.sleep(0.05)
        cached = await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_500, wait_seconds=0.1,
        )
        assert cached is not None and cached[0]["multiple"] == 1

    asyncio.run(scenario())
    clear_depth_cache()


def test_ladder_admission_cap_returns_none_instead_of_queueing(monkeypatch):
    # Provider throughput is one serialized ladder at a time; mints beyond
    # the in-system cap must fail closed immediately, not queue unbounded.
    import time as time_module

    clear_depth_cache()
    release = {}

    async def slow_ladder(mint, position_lamports):
        await release["event"].wait()
        return None

    monkeypatch.setattr("collector.sell_depth._fetch_ladder", slow_ladder)

    async def scenario():
        release["event"] = asyncio.Event()
        first = asyncio.ensure_future(quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_000, wait_seconds=5,
        ))
        # MAX_LADDERS_IN_SYSTEM=1: mint-b registers interest and
        # returns None immediately instead of interleaving legs.
        second = asyncio.ensure_future(quote_sell_depth_ladder(
            "mint-b", 50_000_000, 10_000, wait_seconds=5,
        ))
        await asyncio.sleep(0.05)
        started = time_module.monotonic()
        third = await quote_sell_depth_ladder(
            "mint-c", 50_000_000, 10_000, wait_seconds=5,
        )
        assert third is None
        assert time_module.monotonic() - started < 1.0
        # Same key coalesces onto the in-flight fetch instead of a new one.
        same = asyncio.ensure_future(quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_000, wait_seconds=5,
        ))
        await asyncio.sleep(0.05)
        assert not same.done()
        release["event"].set()
        assert await first is None
        assert await second is None
        assert await same is None

    asyncio.run(scenario())
    clear_depth_cache()


def test_ladder_interest_queue_is_fifo_and_populates_cache(monkeypatch):
    # 2026-12-17: waiting the full envelope budget per batch kept prefetch
    # ~65 s/cycle. Mints beyond admission now register FIFO interest
    # (arrival order = candidate score order) and the background fetch
    # populates the cache; the envelope itself returns None immediately.
    from collector.sell_depth import ladder_stats

    clear_depth_cache()
    release = {}
    fetched = []

    async def slow_ladder(mint, position_lamports):
        fetched.append(mint)
        await release["event"].wait()
        return [{"multiple": 2, "successful": True, "age_ms": 0,
                 "sell_impact_pct": "0.4", "buy_in_lamports": position_lamports,
                 "sell_out_lamports": position_lamports}]

    monkeypatch.setattr("collector.sell_depth._fetch_ladder", slow_ladder)

    async def scenario():
        release["event"] = asyncio.Event()
        first = asyncio.ensure_future(quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_000, wait_seconds=0.05,
        ))
        second = asyncio.ensure_future(quote_sell_depth_ladder(
            "mint-b", 50_000_000, 10_000, wait_seconds=0.05,
        ))
        assert await first is None
        assert await second is None
        # Admission full: interest queued in arrival (score) order.
        assert await quote_sell_depth_ladder(
            "mint-c", 50_000_000, 10_000, wait_seconds=5,
        ) is None
        assert await quote_sell_depth_ladder(
            "mint-d", 50_000_000, 10_000, wait_seconds=5,
        ) is None
        assert ladder_stats()["queued"] == 3
        release["event"].set()
        await asyncio.sleep(0.1)
        # Both queued mints were fetched in FIFO order after slots freed.
        assert fetched == ["mint-a", "mint-b", "mint-c", "mint-d"]
        cached = await quote_sell_depth_ladder(
            "mint-c", 50_000_000, 10_500, wait_seconds=0.05,
        )
        assert cached is not None and cached[0]["multiple"] == 2
        assert ladder_stats()["cache_hits"] >= 1

    asyncio.run(scenario())
    clear_depth_cache()


def test_ladder_cache_anchored_at_completion_not_request(monkeypatch):
    # A keyless ladder takes ~11 s; anchoring the cache entry at request
    # time made it older than CACHE_TTL_MS on arrival, so background
    # completion could never serve a later cycle. Completion anchoring
    # keeps quote age exact: age_ms plus cache age.
    clear_depth_cache()

    async def slow_ladder(mint, position_lamports):
        await asyncio.sleep(0.2)
        return [{"multiple": 1, "successful": True, "age_ms": 100,
                 "sell_impact_pct": "0.4", "buy_in_lamports": position_lamports,
                 "sell_out_lamports": position_lamports}]

    monkeypatch.setattr("collector.sell_depth._fetch_ladder", slow_ladder)

    async def scenario():
        assert await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 10_000, wait_seconds=0.01,
        ) is None
        await asyncio.sleep(0.3)
        # 9 s after the request the entry is ~8.8 s old from completion:
        # inside TTL, and the reported quote age stays truthful.
        cached = await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 19_000, wait_seconds=0.01,
        )
        assert cached is not None
        assert 8_000 <= cached[0]["age_ms"] <= 10_000
        # Still served at ~50 s quote age under the 55 s TTL/depth
        # age bound (the old 40 s bound dropped it here).
        older = await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 60_000, wait_seconds=0.01,
        )
        assert older is not None
        assert 49_000 <= older[0]["age_ms"] <= 51_000
        # Beyond the 55 s bound depth is missing again. Clear the
        # refire throttle so this proves the TTL, not the throttle:
        # a fresh ladder starts but cannot land inside the wait.
        import collector.sell_depth as sell_depth_module
        sell_depth_module._last_ladder_started.clear()
        stale = await quote_sell_depth_ladder(
            "mint-a", 50_000_000, 70_000, wait_seconds=0.01,
        )
        assert stale is None

    asyncio.run(scenario())
    clear_depth_cache()


# --- Fix #1: provider quorum + measured round-trip cost in execution_data ---
# The API used to emit neither, so the Rust decoder's fail-closed fallbacks
# blocked every candidate. These tests pin the fail-closed rules: only
# already-observed, fresh, agreeing provider evidence counts.

def _quorum_feed(provider_id, *, now, blocked=False, connected=True, age_seconds=2):
    return {
        "provider_id": provider_id,
        "connected": connected,
        "integrity_blocked": blocked,
        "last_heartbeat_at": now - timedelta(seconds=age_seconds),
        "last_slot": 1000,
    }


def _quorum_authority(provider_id, *, now, slot, age_seconds=10, **overrides):
    row = {
        "provider_id": provider_id,
        "slot": slot,
        "observed_at": now - timedelta(seconds=age_seconds),
        "owner_program": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        "mint_authority": "mint-auth",
        "freeze_authority": None,
        "supply_raw": "1000000000",
        "decimals": 6,
        "initialized": True,
    }
    row.update(overrides)
    return row


def _quorum_route_quote(**overrides):
    quote = {
        "quote_size_lamports": 100_000_000,
        "sell_out_amount_raw": "99000000",
        "network_fee_total_lamports": 60_000,
        "network_fees_complete": True,
        "transfer_fee_complete": True,
        "buy_network_fees": {"signature_fee_lamports": 5000,
                             "priority_fee_lamports": 25000},
        "sell_network_fees": {"signature_fee_lamports": 5000,
                              "priority_fee_lamports": 25000},
    }
    quote.update(overrides)
    return quote


def _quorum_inputs(now, *, second_blocked=False, second_slot=110, **authority_overrides):
    return {
        "feed_rows": [
            _quorum_feed("publicnode", now=now),
            _quorum_feed("solana-public", now=now, blocked=second_blocked),
        ],
        "provider_ids": ("publicnode", "solana-public"),
        "authority_rows": [
            _quorum_authority("publicnode", now=now, slot=100),
            _quorum_authority(
                "solana-public", now=now, slot=second_slot, **authority_overrides
            ),
        ],
        "graph_coverage_pct": 100.0,
        "route_quote": _quorum_route_quote(),
        "quote_fresh": True,
        "now": now,
    }


def test_execution_quorum_and_cost_complete_quorum():
    now = datetime.now(timezone.utc)
    fields = execution_quorum_and_costs(**_quorum_inputs(now))
    assert fields["provider_count"] == 2
    assert fields["matching_provider_count"] == 2
    assert fields["mismatched_provider_count"] == 0
    assert fields["provider_agreement_coverage_pct"] == 100.0
    assert fields["slot_gap_detected"] is False
    # route loss + fees + ex-ante failure (2 legs x ceil(0.1/0.9*30_000)
    # = 6_668) + 0.01 slippage reserve.
    assert fields["round_trip_cost_fraction"] == pytest.approx(0.02066668)
    assert fields["minimum_net_edge_fraction"] == 0.01
    assert fields["expected_gross_edge_fraction"] is None
    assert fields["edge_estimate_status"] == "uncalibrated_no_closed_cohort"
    assert fields["edge_estimate_source"] is None
    execution_data = {
        **fields,
        "quote_age_ms": 2_000,
        "sell_depth_to_position_ratio": 3.0,
        "buy_price_impact_pct": "1.2",
        "sell_price_impact_pct": "2.1",
    }
    assert missing_execution_completeness_fields(execution_data) == [
        "execution_readiness.expected_gross_edge_fraction"
    ]


def test_execution_coverage_is_authority_agreement_not_graph_coverage():
    # Graph coverage is event-decode agreement, structurally <100 under
    # sampled admission; it must not gate the execution quorum when both
    # providers agree on every authority field.
    now = datetime.now(timezone.utc)
    inputs = _quorum_inputs(now)
    inputs["graph_coverage_pct"] = 37.5
    fields = execution_quorum_and_costs(**inputs)
    assert fields["provider_agreement_coverage_pct"] == 100.0
    assert fields["matching_provider_count"] == 2
    # One disagreeing authority field drops coverage below 100.
    fields = execution_quorum_and_costs(
        **_quorum_inputs(now, supply_raw="2000000000")
    )
    assert fields["provider_agreement_coverage_pct"] < 100.0


def test_execution_quorum_blocked_provider_mirrors_vps_state():
    now = datetime.now(timezone.utc)
    fields = execution_quorum_and_costs(**_quorum_inputs(now, second_blocked=True))
    assert fields["provider_count"] == 1
    assert fields["matching_provider_count"] == 0
    assert fields["slot_gap_detected"] is True
    missing = missing_execution_completeness_fields({
        **fields, "quote_age_ms": 2_000, "sell_depth_to_position_ratio": 3.0,
        "buy_price_impact_pct": "1.2", "sell_price_impact_pct": "2.1",
    })
    assert "execution_readiness.provider_count" in missing
    assert "execution_readiness.matching_provider_count" in missing
    assert "execution_readiness.slot_gap_detected" in missing


def test_execution_quorum_authority_disagreement_counts_both_providers():
    now = datetime.now(timezone.utc)
    fields = execution_quorum_and_costs(
        **_quorum_inputs(now, supply_raw="2000000000")
    )
    assert fields["provider_count"] == 2
    assert fields["matching_provider_count"] == 0
    assert fields["mismatched_provider_count"] == 2
    # Slot continuity is separate from field agreement: slots are close.
    assert fields["slot_gap_detected"] is False


def test_execution_quorum_slot_spread_blocks_without_disagreement():
    now = datetime.now(timezone.utc)
    fields = execution_quorum_and_costs(**_quorum_inputs(now, second_slot=200))
    assert fields["matching_provider_count"] == 0
    assert fields["mismatched_provider_count"] == 0
    assert fields["slot_gap_detected"] is True


def test_execution_quorum_empty_inputs_stay_fail_closed():
    now = datetime.now(timezone.utc)
    fields = execution_provider_quorum([], ("publicnode", "solana-public"), [])
    assert fields["provider_count"] == 0
    assert fields["matching_provider_count"] == 0
    assert fields["mismatched_provider_count"] == 0
    assert fields["provider_agreement_coverage_pct"] is None
    assert fields["slot_gap_detected"] is True


def test_execution_cost_none_when_fees_incomplete():
    assert jupiter_round_trip_cost_fraction(
        _quorum_route_quote(network_fees_complete=False)
    ) is None
    assert jupiter_round_trip_cost_fraction(
        _quorum_route_quote(transfer_fee_complete=False)
    ) is None


def test_execution_cost_zero_route_loss_when_sell_exceeds_buy():
    cost = jupiter_round_trip_cost_fraction(
        _quorum_route_quote(sell_out_amount_raw="101000000")
    )
    assert cost == pytest.approx(0.0006 + 0.00006668 + 0.01)


def test_execution_cost_none_when_quote_stale():
    now = datetime.now(timezone.utc)
    inputs = _quorum_inputs(now)
    inputs["quote_fresh"] = False
    fields = execution_quorum_and_costs(**inputs)
    assert fields["round_trip_cost_fraction"] is None
    assert fields["provider_count"] == 2


def test_related_sold_bound_without_holders_and_curve_settlement_excluded(complete_evidence):
    # No holder concentration: related supply/cluster stay unknown, but
    # total sold in the closed 5m window bounds related sold.
    no_holders = {**complete_evidence, "holder_accounts": None,
                  "window_deltas": [{
                      "actor": "anyone", "relation": "sold",
                      "delta_complete": True, "token_delta": -50_000,
                      "observed_at_ms": CREATED_MS + 120_000,
                  }]}
    fields = compute_strategy_evidence(no_holders)
    assert fields["creator_funding_cluster_detected"] is None
    assert fields["related_wallet_sold_supply_pct_5m"] == 5.0
    # Curve settlement transfers are not funding links.
    settled = {**complete_evidence, "excluded_wallets": ["curve-pda"],
               "funding_links": [
                   {"source": "curve-pda", "destination": "creator-wallet", "agreement": 2},
                   {"source": "curve-pda", "destination": "h1", "agreement": 2},
               ]}
    fields = compute_strategy_evidence(settled)
    assert fields["creator_funding_cluster_detected"] is False


def test_census_accounted_replaces_residual_bound_only():
    from collector.strategy_evidence import related_set_digest
    provider = [{"owner": f"a{i}", "amount_raw": "10000"} for i in range(20)]
    base = {
        "supply_raw": "1000000",
        "holder_supply_raw": "1000000",
        "holder_accounts": provider,
        "holder_accounts_by_provider": [provider, provider],
        "funding_query_ok": True,
        "creator": "creator",
    }
    # Accounted-only census must NOT lower the bound: related
    # wallets outside the top-20 hide inside the census total
    # (60 x 0.5% cluster counterexample, 2026-12-22).
    fields = compute_strategy_evidence(
        {**base, "holder_census_accounted_raw": "900000"})
    assert fields["top10_holder_pct"] == 10.0
    assert fields["related_wallet_residual_bound_pct"] == 80.0
    # Owner-aware census: related summed by both witnesses and
    # digest-matched to the current related set (empty here).
    fields = compute_strategy_evidence({
        **base,
        "holder_census_accounted_raw": "900000",
        "holder_census_related_raw": "0",
        "holder_census_related_digest": related_set_digest("creator", set()),
    })
    assert fields["holder_top20_accounted_pct"] == 90.0
    assert fields["related_wallet_residual_bound_pct"] == 10.0
    assert fields["creator_funding_cluster_detected"] is False
    # Related cluster outside top-20 proven by census: bound counts
    # it, detected true, even though top-20 observed is 0.
    fields = compute_strategy_evidence({
        **base,
        "holder_census_accounted_raw": "1000000",
        "holder_census_related_raw": "300000",
        "holder_census_related_digest": related_set_digest("creator", set()),
    })
    assert fields["related_wallet_residual_bound_pct"] == 30.0
    assert fields["creator_funding_cluster_detected"] is True
    # Digest mismatch (related set changed since census): no proof.
    bad = compute_strategy_evidence({
        **base,
        "holder_census_accounted_raw": "900000",
        "holder_census_related_raw": "0",
        "holder_census_related_digest": "0" * 64,
    })
    assert bad["related_wallet_residual_bound_pct"] == 80.0


def _evidence_input(slot_rows, launch_flow):
    now = datetime.now(timezone.utc)
    return build_evidence_input(
        now=now,
        launch={"creator": "creator",
                "created_at": now - timedelta(minutes=10),
                "created_slot": 100, "completeness": "complete"},
        feed_healthy=True,
        provider_ids=["prov-a", "prov-b"],
        authority_rows=[], authority_quorum=False,
        holder_data=None, market=None, route_quote=None,
        launch_flow=launch_flow,
        fetched={"slot_rows": slot_rows},
    )


def test_slot_covered_accepts_survivor_plus_fallback_witnesses():
    # Complete row witnessed by B + OrbitFlare (A archival-dead):
    # dual agreement + A/B terminal proof already gated the row.
    evidence = _evidence_input(
        [{"slot": 100, "complete": True,
          "observed_by": ["prov-b", "orbitflare"]}],
        {"organic_buyers_30s": 4, "unique_buyers_5m": 9})
    assert evidence["slot_covered"][100] is True


def test_slot_covered_rejects_single_or_duplicated_witness():
    for observed in (["prov-b"], ["prov-b", "prov-b"], [], None):
        evidence = _evidence_input(
            [{"slot": 100, "complete": True, "observed_by": observed}],
            {"organic_buyers_30s": 4, "unique_buyers_5m": 9})
        assert evidence["slot_covered"][100] is False
    incomplete = _evidence_input(
        [{"slot": 100, "complete": False,
          "observed_by": ["prov-a", "prov-b"]}],
        {"organic_buyers_30s": 4, "unique_buyers_5m": 9})
    assert incomplete["slot_covered"][100] is False


def test_unique_buyers_none_is_explicit_not_zero_or_stale(empty_components):
    # No live count in the flow row: stays None, never coerced to 0.
    evidence = _evidence_input([], {"organic_buyers_30s": None,
                                    "unique_buyers_5m": None})
    assert evidence["unique_buyers_5m"] is None
    assert evidence["organic_buyers_30s"] is None
    # Overlay overwrites a stale checkpoint value with explicit None.
    launch = empty_components["launch_behaviour"]["data"]
    launch["checkpoint"] = {"unique_buyers": 40}
    apply_strategy_evidence(empty_components, compute_strategy_evidence({}))
    assert launch["checkpoint"]["unique_buyers"] is None
    assert "launch_behaviour.checkpoint.unique_buyers" in (
        missing_rust_completeness_fields(empty_components))


def test_launch_slot_coverage_preserves_missing_and_mint_scope_gaps() -> None:
    coverage = build_launch_slot_coverage(100, [
        {"slot": 100, "complete": True, "observed_by": ["a", "b"],
         "gap_reason": None, "coverage_scope": "global"},
        {"slot": 100, "complete": False, "observed_by": ["a"],
         "gap_reason": "provider_block_disagreement", "coverage_scope": "mint"},
        {"slot": 101, "complete": True, "observed_by": ["a", "b"],
         "gap_reason": None, "coverage_scope": "global"},
    ])
    assert coverage["status"] == "incomplete"
    assert coverage["complete_count"] == 1
    assert coverage["incomplete_count"] == 1
    assert coverage["missing_count"] == 1
    assert coverage["slots"][0]["coverage_scope"] == "mint"
    assert coverage["slots"][0]["gap_reason"] == "provider_block_disagreement"
    assert coverage["slots"][1]["status"] == "complete"
    assert coverage["slots"][2]["status"] == "missing_row"
    assert coverage["slots"][2]["gap_reason"] == "no_coverage_row"


def test_launch_slot_coverage_without_created_slot_is_unavailable() -> None:
    coverage = build_launch_slot_coverage(None, [
        {"slot": 100, "complete": True, "observed_by": ["a", "b"],
         "coverage_scope": "global"},
    ])
    assert coverage["status"] == "unavailable_no_created_slot"
    assert coverage["created_slot"] is None
    assert coverage["slots"] == []
    assert coverage["missing_count"] is None
