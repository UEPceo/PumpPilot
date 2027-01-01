"""Perps strategy + risk mirror + learner unit tests.

The pre-registered rules (premium reversion, funding contrarian,
momentum control), the point-in-time features, the isolated-margin
mirror ported from the offline simulator, and the promotion gates.
PostgreSQL behaviour of the shadow runtime lives in
test_perps_shadow_integration.py.
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from collector.perps_learner import bucket_stats, evaluate_cohort
from collector.perps_position import (
    PerpPosition, apply_slippage, mmr_for, slippage_bps)
from collector.perps_strategy import (
    build_features, entry_signal, exit_signal, liq_distance_ok,
    percentile_rank, realized_vol_pct, rule_params, stop_price_for,
    zscore)

NOW = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)


def _snaps(premiums, mid=Decimal("100")):
    # Premiums sit inside the trailing 7-day feature window; the
    # latest row is stamped exactly at NOW (the decision point).
    return [
        {"observed_at": NOW - timedelta(minutes=5 * (len(premiums) - 1 - i)),
         "premium": p, "mid_px": mid, "mark_px": mid,
         "oracle_px": mid, "open_interest": Decimal("1000")}
        for i, p in enumerate(premiums)]


def _funding(rates):
    start = NOW - timedelta(hours=len(rates))
    return [
        {"funding_time": start + timedelta(hours=i),
         "funding_rate": r, "premium": Decimal("0")}
        for i, r in enumerate(rates)]


# --- statistics helpers -------------------------------------------------

def test_zscore_and_percentile():
    series = [Decimal("1"), Decimal("2"), Decimal("3"), Decimal("4")]
    assert zscore(series, Decimal("4")) is not None
    assert zscore([Decimal("1")], Decimal("1")) is None
    assert zscore([Decimal("2"), Decimal("2")], Decimal("2")) is None
    assert percentile_rank(series, Decimal("3")) == Decimal("75")
    assert percentile_rank([], Decimal("1")) is None


def test_realized_vol_scales_to_daily():
    # Alternating +/-1% steps: per-step sd ~1%, daily ~ sqrt(288)*1%.
    mids = [Decimal("100") * (Decimal("1.01") if i % 2 else Decimal(1))
            for i in range(50)]
    rv = realized_vol_pct(mids, 300.0)
    assert rv is not None and rv > Decimal("10")
    assert realized_vol_pct([Decimal("100")], 300.0) is None


# --- features ------------------------------------------------------------

def test_features_premium_z_needs_history():
    snaps = _snaps([Decimal("0.001")] * 100)
    features = build_features(NOW, snaps, [])
    assert features["premium_z"] is None  # < 200 samples
    # A constant series has zero dispersion: z stays undefined
    # (honest None), it does not become a signal.
    snaps = _snaps([Decimal("0.001")] * 250)
    features = build_features(NOW, snaps, [])
    assert features["premium_z"] is None
    # Alternating base with an extreme last print: z is large.
    base = [Decimal("0.001"), Decimal("0.002")] * 125
    snaps = _snaps(base + [Decimal("0.01")])
    features = build_features(NOW, snaps, [])
    assert features["premium_z"] is not None
    assert features["premium_z"] > Decimal("2")


def test_features_funding_percentile_needs_two_weeks():
    features = build_features(NOW, _snaps([Decimal("0")] * 3),
                              _funding([Decimal("0.0001")] * 100))
    assert features["funding_pct"] is None
    rates = [Decimal("0.0001")] * 400 + [Decimal("0.001")]
    features = build_features(NOW, _snaps([Decimal("0")] * 3),
                              _funding(rates))
    assert features["funding_pct"] == Decimal("100")


# --- entry rules ----------------------------------------------------------

def _features(**overrides):
    base = {"data_status": "ok", "premium_z": None, "funding_pct": None,
            "control_ret": None, "rv_24h_pct": Decimal("2")}
    base.update(overrides)
    return base


def test_premium_reversion_signals():
    sig = entry_signal("premium_reversion",
                       _features(premium_z=Decimal("2.5")))
    assert sig["enter"] and sig["side"] == "short"
    sig = entry_signal("premium_reversion",
                       _features(premium_z=Decimal("-3")))
    assert sig["enter"] and sig["side"] == "long"
    sig = entry_signal("premium_reversion",
                       _features(premium_z=Decimal("0.3")))
    assert not sig["enter"] and sig["reason"] == "premium_z_inside_band"
    sig = entry_signal("premium_reversion", _features())
    assert not sig["enter"]
    assert sig["reason"] == "premium_history_insufficient"


def test_funding_contrarian_signals():
    sig = entry_signal("funding_contrarian",
                       _features(funding_pct=Decimal("99")))
    assert sig["enter"] and sig["side"] == "short"
    sig = entry_signal("funding_contrarian",
                       _features(funding_pct=Decimal("1")))
    assert sig["enter"] and sig["side"] == "long"
    sig = entry_signal("funding_contrarian",
                       _features(funding_pct=Decimal("50")))
    assert not sig["enter"]


def test_momentum_control_signals():
    sig = entry_signal("momentum_control",
                       _features(control_ret=Decimal("0.05")))
    assert sig["enter"] and sig["side"] == "long"
    sig = entry_signal("momentum_control",
                       _features(control_ret=Decimal("-0.02")))
    assert sig["enter"] and sig["side"] == "short"


# --- aggressive variant (pre-registered 2026-12-29) ----------------------

def test_rule_params_match_preregistered_bands():
    assert rule_params("premium_reversion", "strict") == {
        "z_enter": Decimal("2"), "z_exit": Decimal("0.5")}
    assert rule_params("premium_reversion", "aggressive") == {
        "z_enter": Decimal("1.5"), "z_exit": Decimal("0.5")}
    assert rule_params("funding_contrarian", "strict") == {
        "pct_high": Decimal("97.5"), "pct_low": Decimal("2.5"),
        "pct_exit_low": Decimal("25"), "pct_exit_high": Decimal("75")}
    assert rule_params("funding_contrarian", "aggressive") == {
        "pct_high": Decimal("95"), "pct_low": Decimal("5"),
        "pct_exit_low": Decimal("25"), "pct_exit_high": Decimal("75")}
    # The control has exactly one rule, whatever the variant says.
    assert rule_params("momentum_control", "aggressive") == {}


def test_aggressive_variant_enters_where_strict_does_not():
    # z = 1.7: inside the strict band, outside the aggressive one.
    feats = _features(premium_z=Decimal("1.7"))
    assert not entry_signal("premium_reversion", feats)["enter"]
    sig = entry_signal("premium_reversion", feats,
                       variant="aggressive")
    assert sig["enter"] and sig["side"] == "short"
    feats = _features(premium_z=Decimal("-1.6"))
    sig = entry_signal("premium_reversion", feats,
                       variant="aggressive")
    assert sig["enter"] and sig["side"] == "long"
    # Percentile 96 / 4: the same story for the funding arm.
    feats = _features(funding_pct=Decimal("96"))
    assert not entry_signal("funding_contrarian", feats)["enter"]
    sig = entry_signal("funding_contrarian", feats,
                       variant="aggressive")
    assert sig["enter"] and sig["side"] == "short"
    feats = _features(funding_pct=Decimal("4"))
    sig = entry_signal("funding_contrarian", feats,
                       variant="aggressive")
    assert sig["enter"] and sig["side"] == "long"
    # And the aggressive band is still a band: 1.2 / 90 stay out.
    assert not entry_signal(
        "premium_reversion", _features(premium_z=Decimal("1.2")),
        variant="aggressive")["enter"]
    assert not entry_signal(
        "funding_contrarian", _features(funding_pct=Decimal("90")),
        variant="aggressive")["enter"]


def test_control_ignores_the_variant_axis():
    feats = _features(control_ret=Decimal("0.05"))
    strict = entry_signal("momentum_control", feats)
    aggressive = entry_signal("momentum_control", feats,
                              variant="aggressive")
    assert strict == aggressive and strict["enter"]


def test_aggressive_exit_reversal_uses_its_own_band():
    pos = _position(side="short")
    feats = _features(premium_z=Decimal("-1.7"))
    # Strict arm: -1.7 has not crossed the -2 reversal band.
    out = exit_signal("premium_reversion", feats, pos, NOW)
    assert not out["exit"]
    # Aggressive arm: the same print is a full reversal.
    out = exit_signal("premium_reversion", feats, pos, NOW,
                      variant="aggressive")
    assert out["exit"] and out["reason"] == "signal_reversed"
    # Normalization exit is shared by both arms.
    feats = _features(premium_z=Decimal("0.2"))
    for variant in ("strict", "aggressive"):
        out = exit_signal("premium_reversion", feats, pos, NOW,
                          variant=variant)
        assert out["exit"] and out["reason"] == "signal_normalized"


def test_features_rv_uses_real_snapshot_spacing():
    # 721 snapshots 120 s apart (24 h), mids alternating +-0.5%:
    # per-step sd ~0.5%, scaled by sqrt(720) steps/day -> ~13.4%.
    # A hard-coded 300 s step would report ~8.5% instead.
    snaps = []
    for i in range(721):
        mid = Decimal("100") if i % 2 == 0 else Decimal("100.5")
        snaps.append({
            "observed_at": NOW - timedelta(seconds=120 * (720 - i)),
            "premium": Decimal("0.001"), "mid_px": mid,
            "mark_px": mid, "oracle_px": mid,
            "open_interest": Decimal("1000")})
    features = build_features(NOW, snaps, [])
    rv = features["rv_24h_pct"]
    assert rv is not None
    assert Decimal("12") < rv < Decimal("15")


# --- exit rules -----------------------------------------------------------

def _position(side="short", strategy="premium_reversion", hours=1):
    return {"side": side,
            "max_hold_until": NOW + timedelta(hours=hours)}


def test_exit_rules():
    pos = _position()
    out = exit_signal("premium_reversion",
                      _features(premium_z=Decimal("0.2")), pos, NOW)
    assert out["exit"] and out["reason"] == "signal_normalized"
    out = exit_signal("premium_reversion",
                      _features(premium_z=Decimal("1.5")), pos, NOW)
    assert not out["exit"]
    out = exit_signal("premium_reversion", _features(),
                      _position(hours=-1), NOW)
    assert out["exit"] and out["reason"] == "time_stop"
    out = exit_signal("funding_contrarian",
                      _features(funding_pct=Decimal("50")),
                      _position(strategy="funding_contrarian"), NOW)
    assert out["exit"] and out["reason"] == "signal_normalized"
    out = exit_signal("momentum_control",
                      _features(control_ret=Decimal("-0.01")),
                      _position(side="long",
                                strategy="momentum_control"), NOW)
    assert out["exit"] and out["reason"] == "signal_reversed"


def test_stop_price_and_liq_gate():
    assert stop_price_for(Decimal("100"), "long") == Decimal("97")
    assert stop_price_for(Decimal("100"), "short") == Decimal("103")
    ok, _ = liq_distance_ok(Decimal("100"), Decimal("80"),
                            Decimal("2"))
    assert ok  # 20% away >= 4 * 2%
    ok, reason = liq_distance_ok(Decimal("100"), Decimal("97"),
                                 Decimal("2"))
    assert not ok and reason == "liq_distance_too_close"
    ok, reason = liq_distance_ok(Decimal("100"), Decimal("80"), None)
    assert not ok and reason == "vol_unknown"


# --- risk mirror ------------------------------------------------------------

def _pos(side="long", leverage=1, max_leverage=40, margin="250",
         entry="100"):
    size = Decimal(margin) * leverage / Decimal(entry)
    fee = size * Decimal(entry) * Decimal("0.00045")
    return PerpPosition(
        asset="BTC", side=side, leverage=leverage,
        max_leverage=max_leverage, margin_usd=Decimal(margin),
        size=size, entry_price=Decimal(entry), entry_fee_usd=fee)


def test_mmr_and_liq_price_long_short():
    assert mmr_for(40) == Decimal(1) / Decimal(80)
    long_pos = _pos("long")
    short_pos = _pos("short")
    # 1x: liquidation sits ~margin away, slightly inside by fees/mmr.
    assert Decimal("0") < long_pos.liq_price() < Decimal("2")
    assert short_pos.liq_price() > Decimal("190")
    # The backstop price (value = (2/3)*mmr*notional) sits just
    # beyond the liquidation price: value reaches (2/3)*mmr only
    # after passing the mmr line, so for a long it is the lower one.
    assert long_pos.backstop_price() < long_pos.liq_price()
    assert short_pos.backstop_price() > short_pos.liq_price()


def test_funding_accrues_with_sign():
    pos = _pos("long")
    pos.apply_funding(Decimal("0.001"), Decimal("100"))
    assert pos.funding_paid_usd > 0  # long pays positive funding
    pos2 = _pos("short")
    pos2.apply_funding(Decimal("0.001"), Decimal("100"))
    assert pos2.funding_paid_usd < 0  # short receives


def test_observe_detects_liquidation_and_buffer():
    pos = _pos("long", leverage=3, max_leverage=10)
    assert pos.observe(Decimal("95")) is None
    # 3x with maxLev 10 (mmr 5%): liq distance ~28%; a 40% drop
    # gaps through the liquidation price with the account nearly
    # empty -> backstop class.
    result = pos.observe(Decimal("60"))
    assert result in ("liquidated_book", "liquidated_backstop")
    pos2 = _pos("long", leverage=3, max_leverage=10)
    # Buffer band for maxLev 10: 1.5*mmr = 7.5% margin ratio. The
    # ratio reaches 7.5% at ~71.05, just above the ~70.2
    # liquidation price: at 71 the position is inside the band,
    # flagged, and still open.
    assert pos2.observe(Decimal("71")) is None
    assert pos2.buffer_breached


def test_seal_close_nets_fees_and_funding():
    pos = _pos("long")
    pos.apply_funding(Decimal("0.001"), Decimal("100"))
    seal = pos.seal_close(Decimal("110"), Decimal("5"), "time_stop")
    gross = (Decimal("110") * (Decimal(1) - Decimal("0.0005"))
             - Decimal("100")) * pos.size
    assert seal["outcome_class"] == "closed"
    assert seal["gross_pnl_usd"] == gross
    assert seal["net_pnl_usd"] == (
        gross - pos.entry_fee_usd - seal["exit_fee_usd"]
        - pos.funding_paid_usd)
    assert seal["net_pnl_usd"] > 0


def test_seal_liquidation_backstop_loses_margin():
    pos = _pos("long", leverage=3, max_leverage=10)
    seal = pos.seal_liquidation("liquidated_backstop")
    assert seal["net_pnl_usd"] == -pos.margin_usd
    assert seal["outcome_class"] == "liquidated_backstop"


def test_slippage_from_book_and_floor():
    assert slippage_bps(None) == Decimal("5")
    assert slippage_bps({"spread_bps": Decimal("30")}) == Decimal("15")
    assert slippage_bps({"spread_bps": Decimal("4"),
                         "impact_bps": Decimal("3")}) == Decimal("8")
    assert apply_slippage(Decimal("100"), "long", Decimal("10"),
                          entering=True) == Decimal("100.10")
    assert apply_slippage(Decimal("100"), "long", Decimal("10"),
                          entering=False) == Decimal("99.90")
    assert apply_slippage(Decimal("100"), "short", Decimal("10"),
                          entering=True) == Decimal("99.90")


# --- learner -----------------------------------------------------------------

def _outcome(net_r, days_ago=0, strategy="premium_reversion",
             asset="BTC", liq=False, regime="mid", variant=None,
             leverage=1):
    outcome = {
        "strategy": strategy, "asset": asset, "leverage": leverage,
        "entry_time": NOW - timedelta(days=days_ago),
        "net_r": Decimal(str(net_r)),
        "net_pnl_usd": Decimal("0"), "entry_fee_usd": Decimal("1"),
        "exit_fee_usd": Decimal("1"), "funding_paid_usd": Decimal("0"),
        "outcome_class": "liquidated_book" if liq else "closed",
        "features": {"vol_regime": regime},
    }
    if variant is not None:
        outcome["variant"] = variant
    return outcome


def test_bucket_gates_small_cohort():
    stats = bucket_stats([_outcome(0.5) for _ in range(10)])
    assert stats["verdict"] == "NOT_PROMOTED"
    assert stats["n"] == 10


def test_bucket_liquidation_bars_promotion():
    outcomes = [_outcome(0.5, days_ago=i % 60) for i in range(40)]
    outcomes.append(_outcome(-1, liq=True))
    stats = bucket_stats(outcomes)
    assert stats["verdict"] == "NOT_PROMOTED_LIQUIDATION_BAR"


def test_bucket_promotable_when_all_gates_pass():
    # 40 outcomes of +0.2R spread over two 30-day windows.
    outcomes = ([_outcome(0.2, days_ago=40 + i) for i in range(20)]
                + [_outcome(0.2, days_ago=i) for i in range(20)])
    stats = bucket_stats(outcomes)
    assert stats["verdict"] == "PROMOTABLE", stats["verdict_reasons"]
    cohort = evaluate_cohort(outcomes)
    assert list(cohort) == ["premium_reversion|strict|BTC|mid|1x"]


def test_learner_buckets_split_by_variant():
    # The aggressive arm accrues its own cohort: identical outcomes
    # under two variant labels land in two buckets, and an outcome
    # without a variant label is the strict baseline (everything
    # sealed before migration 171).
    outcomes = [
        _outcome(0.5),
        _outcome(0.5, variant="strict"),
        _outcome(0.5, variant="aggressive", leverage=2),
    ]
    cohort = evaluate_cohort(outcomes)
    assert set(cohort) == {
        "premium_reversion|strict|BTC|mid|1x",
        "premium_reversion|aggressive|BTC|mid|2x",
    }
    assert cohort["premium_reversion|strict|BTC|mid|1x"]["n"] == 2
    assert cohort["premium_reversion|aggressive|BTC|mid|2x"]["n"] == 1


def test_shadow_config_fail_closed():
    from collector.perps_shadow import load_perps_shadow_config
    enabled, cycle = load_perps_shadow_config({})
    assert enabled is False and cycle == 300.0
    with pytest.raises(RuntimeError):
        load_perps_shadow_config({"COLLECTOR_PERPS_SHADOW_ENABLED": "y"})
    with pytest.raises(RuntimeError):
        load_perps_shadow_config(
            {"COLLECTOR_PERPS_SHADOW_CYCLE_SECONDS": "10"})


def test_impact_bps_walk2_two_segment_marginal():
    from collector.perps_shadow import impact_bps_for
    book = {"bid_depth_10bps_usd": Decimal("1000"),
            "bid_depth_25bps_usd": Decimal("3000"),
            "ask_depth_10bps_usd": Decimal("2000"),
            "ask_depth_25bps_usd": Decimal("4000")}
    # No book reads as zero impact (the slippage floor applies
    # in slippage_bps, not here).
    assert impact_bps_for(None, "long", Decimal("500")) == 0
    # Inside the +/-10 bps band: marginal price within the band.
    assert impact_bps_for(book, "long", Decimal("500")) == Decimal("5")
    assert impact_bps_for(book, "long", Decimal("1000")) == Decimal("10")
    # Second band: 10 -> 25 bps across its depth.
    assert impact_bps_for(book, "long", Decimal("2000")) == Decimal("17.5")
    assert impact_bps_for(book, "long", Decimal("3000")) == Decimal("25")
    # Beyond the collected book: second band's slope, uncapped.
    assert impact_bps_for(book, "long", Decimal("5000")) == Decimal("40")
    # Side convention: a short walks the ask side.
    assert impact_bps_for(book, "short", Decimal("1000")) == Decimal("5")
    # Missing depth reads as the documented 25 bps.
    assert impact_bps_for({"bid_depth_25bps_usd": None},
                          "long", Decimal("500")) == Decimal("25")
    # Rows without the 10 bps band price exactly as walk-1 did.
    legacy = {"bid_depth_25bps_usd": Decimal("3000")}
    assert impact_bps_for(legacy, "long", Decimal("1500")) == (
        Decimal("12.5"))
    assert impact_bps_for(legacy, "long", Decimal("9000")) == (
        Decimal("25"))


def test_resolve_shadow_assets_follows_collection_row():
    # The collection mode row is the single source of truth for
    # the universe (spec addendum 2026-12-29, competitive
    # program): the shadow evaluates exactly what is collected.
    from collector.perps_shadow import resolve_shadow_assets
    assert resolve_shadow_assets(
        {"assets": ["BTC", "ETH", "ZEC"]}) == ["BTC", "ETH", "ZEC"]
    # Missing row / empty list fall back to the collector's own
    # default majors, never to an empty universe.
    assert resolve_shadow_assets(None) == ["BTC", "ETH", "SOL", "HYPE"]
    assert resolve_shadow_assets({"assets": []}) == [
        "BTC", "ETH", "SOL", "HYPE"]
    assert resolve_shadow_assets({"assets": None}) == [
        "BTC", "ETH", "SOL", "HYPE"]
    assert resolve_shadow_assets({}) == ["BTC", "ETH", "SOL", "HYPE"]


# --- adaptation 2027-01-01 (calibration-driven) --------------------------

from collector.perps_strategy import _vol_regime


def _confirmed_features(last_three, base_cycles=250):
    base = [Decimal("0.0004"), Decimal("0.0006")] * (base_cycles // 2)
    return build_features(NOW, _snaps(base + list(last_three)), [])


def test_confirmed_arm_enters_on_sustained_cost_covering_dislocation():
    feats = _confirmed_features([Decimal("0.0015")] * 3)
    sig = entry_signal("premium_reversion", feats, variant="confirmed")
    assert sig["enter"] and sig["side"] == "short"
    assert sig["reason"] == "premium_confirmed_high"


def test_confirmed_arm_rejects_below_cost_floor():
    # z is extreme and sustained, but 9 bps cannot pay ~9 bps of
    # round-trip cost: the retired arms died exactly here.
    feats = _confirmed_features([Decimal("0.0009")] * 3)
    sig = entry_signal("premium_reversion", feats, variant="confirmed")
    assert not sig["enter"]
    assert sig["reason"] == "confirmed_premium_below_cost_floor"


def test_confirmed_arm_rejects_unsustained_spike():
    feats = _confirmed_features(
        [Decimal("0.0005"), Decimal("0.0005"), Decimal("0.0015")])
    sig = entry_signal("premium_reversion", feats, variant="confirmed")
    assert not sig["enter"]
    assert sig["reason"] == "confirmed_not_sustained"


def test_confirmed_min_hold_blocks_signal_exit_only():
    feats = {"premium_z": Decimal("0")}
    pos = {"side": "short", "entry_time": NOW - timedelta(minutes=10),
           "max_hold_until": NOW + timedelta(hours=24)}
    out = exit_signal("premium_reversion", feats, pos, NOW,
                      variant="confirmed")
    assert not out["exit"] and out["reason"] == "confirmed_min_hold"
    pos["entry_time"] = NOW - timedelta(minutes=31)
    out = exit_signal("premium_reversion", feats, pos, NOW,
                      variant="confirmed")
    assert out["exit"] and out["reason"] == "signal_normalized"


def test_control_feature_is_quantized_to_the_utc_day():
    day_start = NOW.replace(hour=0, minute=0, second=0, microsecond=0)
    snaps = []
    # 300 pre-midnight points, mid rising 100 -> 110 (positive
    # trailing return as of the last closed day).
    for i in range(300):
        t = day_start - timedelta(minutes=30 * (300 - i))
        mid = Decimal("100") + Decimal(i) / Decimal("30")
        snaps.append({"observed_at": t, "premium": Decimal("0.001"),
                      "mid_px": mid, "mark_px": mid, "oracle_px": mid,
                      "open_interest": Decimal("1000")})
    # Today the mid has crashed: a same-day evaluation would flip
    # the control short; the daily-quantized feature must not.
    for h in range(12):
        t = day_start + timedelta(hours=h)
        snaps.append({"observed_at": t, "premium": Decimal("0.001"),
                      "mid_px": Decimal("50"), "mark_px": Decimal("50"),
                      "oracle_px": Decimal("50"),
                      "open_interest": Decimal("1000")})
    feats = build_features(NOW, snaps, [])
    assert feats["control_ret"] is not None
    assert feats["control_ret"] > 0


def test_regime_bands_recalibrated():
    # Old bands (2/5) put the observed ~2.65% rv and everything
    # like it in "mid"; the recalibrated bands must separate.
    assert _vol_regime(Decimal("1.2")) == "low"
    assert _vol_regime(Decimal("1.7")) == "mid"
    assert _vol_regime(Decimal("2.65")) == "mid"
    assert _vol_regime(Decimal("4")) == "high"


def test_guarded_stop_is_half_the_designed_stop():
    assert stop_price_for(Decimal("100"), "short",
                          variant="guarded") == Decimal("101.50")
    assert stop_price_for(Decimal("100"), "long",
                          variant="guarded") == Decimal("98.50")
    assert stop_price_for(Decimal("100"), "short") == Decimal("103.00")
    # Guarded entry bands are the strict bands (isolated A/B).
    assert (rule_params("funding_contrarian", "guarded")
            == rule_params("funding_contrarian", "strict"))


def test_funding_intensity_features():
    rates = [Decimal("0.0001")] * 399 + [Decimal("0.001")]
    feats = build_features(NOW, _snaps([Decimal("0.001")] * 10),
                           _funding(rates))
    assert feats["funding_pct"] == Decimal("100")
    assert feats["funding_bps_per_hour"] == Decimal("10.000")
    assert feats["funding_tail_distance"] == Decimal("2.5")


def test_learner_shrinkage_and_exit_mix():
    outcomes = []
    for i, r in enumerate((0.5, -0.25, 0.25)):
        o = _outcome(r, days_ago=i, strategy="funding_contrarian")
        o["exit_reason"] = ("signal_normalized" if r > 0
                            else "price_stop")
        outcomes.append(o)
    stats = bucket_stats(outcomes)
    # Posterior is pulled toward zero relative to the raw mean
    # and the prior adds pseudo-observations; gates untouched.
    assert abs(stats["post_mean_R"]) < abs(stats["mean_R"])
    assert stats["n_effective"] > stats["n"]
    assert stats["exit_mix"] == {"signal_normalized": 2,
                                  "price_stop": 1}
