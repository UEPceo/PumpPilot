"""Perps cohort report unit tests (pure, no database).

The report is the read-only surface over perps_learner's promotion
gates: bucketing, verdict rendering, the liquidation bar, and the
data_gap class (an evidence failure sealed as 'closed', never a
liquidation).
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.perps_cohort_report import build_report, render_text

T0 = datetime(2026, 12, 28, tzinfo=timezone.utc)


def _outcome(i, strategy="premium_reversion", asset="BTC", net_r="0.5",
             outcome_class="closed", exit_reason="signal_normalized",
             vol_regime="low", days=0, variant="strict", leverage=1):
    return {
        "strategy": strategy, "asset": asset, "leverage": leverage,
        "variant": variant,
        "entry_time": T0 + timedelta(days=days, hours=i),
        "net_r": Decimal(net_r),
        "funding_paid_usd": Decimal("0.01"),
        "entry_fee_usd": Decimal("0.11"),
        "exit_fee_usd": Decimal("0.11"),
        "outcome_class": outcome_class, "exit_reason": exit_reason,
        "features": {"vol_regime": vol_regime},
    }


def test_empty_cohort_renders_no_buckets():
    report = build_report([])
    assert report["total_outcomes"] == 0
    text = render_text(report)
    assert "total_outcomes=0" in text
    assert "no sealed outcomes yet" in text


def test_bucket_below_min_n_is_not_promoted_with_reason():
    outcomes = [_outcome(i) for i in range(5)]
    report = build_report(outcomes)
    stats = report["buckets"]["premium_reversion|strict|BTC|low|1x"]
    assert stats["verdict"] == "NOT_PROMOTED"
    assert any("n=5 < 30" in r for r in stats["verdict_reasons"])
    text = render_text(report)
    assert "bucket premium_reversion|strict|BTC|low|1x" in text
    assert "verdict=NOT_PROMOTED" in text


def test_data_gap_outcome_is_not_a_liquidation():
    outcomes = [
        _outcome(0, outcome_class="closed", exit_reason="data_gap"),
        _outcome(1),
    ]
    stats = build_report(outcomes)["buckets"][
        "premium_reversion|strict|BTC|low|1x"]
    assert stats["liquidations"] == 0
    assert stats["verdict"] != "NOT_PROMOTED_LIQUIDATION_BAR"


def test_liquidation_bars_promotion_regardless_of_n():
    outcomes = [_outcome(i) for i in range(40)]
    outcomes.append(_outcome(
        99, outcome_class="liquidated_book",
        exit_reason="liquidated_book", net_r="-1"))
    stats = build_report(outcomes)["buckets"][
        "premium_reversion|strict|BTC|low|1x"]
    assert stats["liquidations"] == 1
    assert stats["verdict"] == "NOT_PROMOTED_LIQUIDATION_BAR"


def test_buckets_split_by_strategy_asset_regime_leverage():
    outcomes = [
        _outcome(0),
        _outcome(1, strategy="funding_contrarian"),
        _outcome(2, asset="ETH"),
        _outcome(3, vol_regime="high"),
    ]
    buckets = build_report(outcomes)["buckets"]
    assert set(buckets) == {
        "premium_reversion|strict|BTC|low|1x",
        "funding_contrarian|strict|BTC|low|1x",
        "premium_reversion|strict|ETH|low|1x",
        "premium_reversion|strict|BTC|high|1x",
    }


def test_buckets_split_by_variant():
    # The aggressive arm (addendum 2026-12-29) reports as its own
    # bucket next to the strict baseline, never merged into it.
    outcomes = [
        _outcome(0),
        _outcome(1, variant="aggressive", leverage=2),
    ]
    buckets = build_report(outcomes)["buckets"]
    assert set(buckets) == {
        "premium_reversion|strict|BTC|low|1x",
        "premium_reversion|aggressive|BTC|low|2x",
    }
    assert buckets[
        "premium_reversion|aggressive|BTC|low|2x"]["n"] == 1


def test_cohort_counter_renders_when_active():
    # Migration 175: with an active calibration cohort the report
    # carries its counter block (entries = sealed + still-open,
    # against the pre-registered cap) ahead of the buckets.
    cohort = {
        "started_at": "2027-01-01T18:00:00+00:00",
        "max_entries": 100, "sealed": 3, "open": 1, "entries": 4,
    }
    report = build_report([_outcome(0)], cohort=cohort)
    assert report["cohort"]["entries"] == 4
    text = render_text(report)
    assert "cohort_started_at=2027-01-01T18:00:00+00:00" in text
    assert "cohort_entries=4/100 (sealed=3 open=1)" in text


def test_no_cohort_block_without_active_cohort():
    report = build_report([_outcome(0)])
    assert "cohort" not in report
    assert "cohort_entries" not in render_text(report)
