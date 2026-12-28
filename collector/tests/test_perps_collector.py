"""Perps P1 collector unit tests (migration 168, spec section 6.2).

The pure surface: env config fail-closed, venue payload parsing
(missing data stays missing, never fabricated), L2 depth/imbalance
aggregates, mark/oracle coherence and the funding-hour grid. The
PostgreSQL persistence and loop behaviour live in
test_perps_collector_integration.py.
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from collector.perps_collector import (
    DEFAULT_ASSETS,
    coherence_deviation_bps,
    expected_funding_hours,
    l2_aggregates,
    load_perps_collector_config,
    parse_asset_contexts,
    parse_funding_rows,
)


def _ctx_payload():
    meta = {
        "universe": [
            {"name": "BTC", "szDecimals": 5, "maxLeverage": 40,
             "marginTableId": 56},
            {"name": "ETH", "szDecimals": 4, "maxLeverage": 25,
             "marginTableId": 55},
            {"name": "DOGE", "szDecimals": 0, "maxLeverage": 10,
             "marginTableId": 52, "isDelisted": True},
        ],
    }
    ctxs = [
        {"funding": "0.0000125", "openInterest": "27412.5",
         "prevDayPx": "87000.0", "dayNtlVlm": "123456789.5",
         "premium": "0.0004", "oraclePx": "88100.0", "markPx": "88123.4",
         "midPx": "88122.0", "impactPxs": ["88100.1", "88145.9"]},
        {"funding": "-0.00003", "openInterest": "390000",
         "prevDayPx": "2900.0", "dayNtlVlm": "45678901.25",
         "premium": "-0.0002", "oraclePx": "2950.5", "markPx": "2950.9",
         "midPx": None, "impactPxs": None},
        {"funding": "0.0001", "openInterest": "1", "prevDayPx": "1",
         "dayNtlVlm": "1", "premium": "0", "oraclePx": "1",
         "markPx": "1", "midPx": "1", "impactPxs": None},
    ]
    return [meta, ctxs]


def test_parse_asset_contexts_keeps_wanted_listed_assets():
    rows = parse_asset_contexts(_ctx_payload(), DEFAULT_ASSETS)
    assert [r["asset"] for r in rows] == ["BTC", "ETH"]
    btc = rows[0]
    assert btc["funding_rate"] == Decimal("0.0000125")
    assert btc["open_interest"] == Decimal("27412.5")
    assert btc["open_interest_usd"] == (
        Decimal("27412.5") * Decimal("88123.4"))
    assert btc["mark_px"] == Decimal("88123.4")
    assert btc["oracle_px"] == Decimal("88100.0")
    assert btc["impact_bid_px"] == Decimal("88100.1")
    assert btc["impact_ask_px"] == Decimal("88145.9")
    assert btc["max_leverage"] == 40
    assert btc["sz_decimals"] == 5
    assert btc["margin_table_id"] == 56


def test_parse_asset_contexts_missing_fields_stay_missing():
    rows = parse_asset_contexts(_ctx_payload(), ["ETH"])
    eth = rows[0]
    assert eth["mid_px"] is None
    assert eth["impact_bid_px"] is None
    assert eth["impact_ask_px"] is None
    # A garbled numeric is missing data, not a zero.
    payload = _ctx_payload()
    payload[1][0]["markPx"] = "not-a-number"
    payload[1][0]["openInterest"] = "NaN"
    rows = parse_asset_contexts(payload, ["BTC"])
    assert rows[0]["mark_px"] is None
    assert rows[0]["open_interest"] is None
    assert rows[0]["open_interest_usd"] is None


def test_parse_asset_contexts_rejects_bad_shapes():
    with pytest.raises(ValueError):
        parse_asset_contexts({"not": "a list"}, ["BTC"])
    with pytest.raises(ValueError):
        parse_asset_contexts([{"universe": []}, []], ["BTC"])
    payload = _ctx_payload()
    payload[1] = payload[1][:2]  # ctxs shorter than universe
    with pytest.raises(ValueError):
        parse_asset_contexts(payload, ["BTC"])


def test_parse_funding_rows_sorts_and_skips_garbage():
    payload = [
        {"coin": "BTC", "fundingRate": "0.0001", "premium": "0.0002",
         "time": 1767000000000},
        {"coin": "BTC", "fundingRate": "-0.00005", "premium": None,
         "time": 1766996400000},
        {"coin": "BTC", "fundingRate": "garbage", "time": 1767003600000},
        {"coin": "BTC", "time": 1767003600000},
        "not-a-dict",
    ]
    rows = parse_funding_rows(payload)
    assert len(rows) == 2
    assert rows[0]["funding_time"] < rows[1]["funding_time"]
    assert rows[0]["funding_rate"] == Decimal("-0.00005")
    assert rows[0]["premium"] is None
    assert rows[1]["premium"] == Decimal("0.0002")


def _book(bids, asks):
    def levels(side):
        return [{"px": str(px), "sz": str(sz), "n": 1} for px, sz in side]
    return {"coin": "BTC", "time": 1767000000000,
            "levels": [levels(bids), levels(asks)]}


def test_l2_aggregates_top_of_book_and_depth():
    # Mid 100.05; 10 bps band = +/-0.10, 25 bps band = +/-0.25.
    payload = _book(
        bids=[(100.0, 2.0), (99.9, 3.0), (99.5, 10.0)],
        asks=[(100.1, 1.0), (100.2, 4.0), (101.0, 10.0)],
    )
    agg = l2_aggregates(payload)
    assert agg is not None
    assert agg["best_bid_px"] == Decimal("100.0")
    assert agg["best_ask_px"] == Decimal("100.1")
    assert agg["spread_bps"] == (
        Decimal("0.1") / Decimal("100.05") * Decimal("10000"))
    # 10 bps band = mid +/- 0.10005: bids >= 99.94995 -> only the
    # 100.0 level; asks <= 100.15005 -> only the 100.1 level (100.2
    # is +14.99 bps away and falls outside).
    assert agg["bid_depth_10bps_usd"] == Decimal("100.0") * 2
    assert agg["ask_depth_10bps_usd"] == Decimal("100.1")
    # 25 bps band = mid +/- 0.250125: bids >= 99.799875 -> 100.0 and
    # 99.9; asks <= 100.300125 -> 100.1 and 100.2.
    assert agg["bid_depth_25bps_usd"] == (
        Decimal("100.0") * 2 + Decimal("99.9") * 3)
    assert agg["ask_depth_25bps_usd"] == (
        Decimal("100.1") + Decimal("100.2") * 4)
    expected_imbalance = (
        (agg["bid_depth_25bps_usd"] - agg["ask_depth_25bps_usd"])
        / (agg["bid_depth_25bps_usd"] + agg["ask_depth_25bps_usd"]))
    assert agg["imbalance_25bps"] == expected_imbalance
    assert Decimal("-1") <= agg["imbalance_25bps"] <= Decimal("1")
    assert agg["bid_levels"] == 3
    assert agg["ask_levels"] == 3


def test_l2_aggregates_rejects_unusable_books():
    assert l2_aggregates(None) is None
    assert l2_aggregates({"levels": []}) is None
    assert l2_aggregates(_book([], [(100.0, 1.0)])) is None
    assert l2_aggregates(_book([(100.0, 1.0)], [])) is None
    # Crossed book: data failure, not a negative spread row.
    assert l2_aggregates(
        _book([(101.0, 1.0)], [(100.0, 1.0)])) is None


def test_coherence_deviation_bps():
    assert coherence_deviation_bps(
        {"mark_px": Decimal("101"), "oracle_px": Decimal("100")}
    ) == Decimal("100")
    assert coherence_deviation_bps(
        {"mark_px": None, "oracle_px": Decimal("100")}) is None
    assert coherence_deviation_bps(
        {"mark_px": Decimal("100"), "oracle_px": Decimal("0")}) is None


def test_expected_funding_hours_grid():
    start = datetime(2026, 12, 28, 10, 30, tzinfo=timezone.utc)
    end = datetime(2026, 12, 28, 13, 0, tzinfo=timezone.utc)
    assert expected_funding_hours(start, end) == [
        datetime(2026, 12, 28, 11, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc),
    ]
    aligned = datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)
    assert expected_funding_hours(aligned, aligned + timedelta(hours=1)) == [
        aligned]
    assert expected_funding_hours(end, start) == []


def test_config_defaults_off_and_bounds_enforced():
    enabled, cycle = load_perps_collector_config({})
    assert enabled is False
    assert cycle == 300.0
    enabled, cycle = load_perps_collector_config({
        "COLLECTOR_PERPS_ENABLED": "true",
        "COLLECTOR_PERPS_CYCLE_SECONDS": "600",
    })
    assert enabled is True
    assert cycle == 600.0
    with pytest.raises(RuntimeError):
        load_perps_collector_config({"COLLECTOR_PERPS_ENABLED": "yes"})
    with pytest.raises(RuntimeError):
        load_perps_collector_config(
            {"COLLECTOR_PERPS_CYCLE_SECONDS": "30"})
    with pytest.raises(RuntimeError):
        load_perps_collector_config(
            {"COLLECTOR_PERPS_CYCLE_SECONDS": "abc"})
