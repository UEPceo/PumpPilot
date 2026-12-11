//! Deterministic market-regime adaptation and open-position risk response.
//! This module emits risk instructions only; it never submits orders or loosens risk.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarketRegime {
    Expansion,
    Range,
    Distribution,
    Capitulation,
    HighVolatility,
    Unknown,
}

#[derive(Clone, Debug)]
pub struct RegimeObservation {
    pub feed_healthy: bool,
    /// A fresh, exact-quantity indicative sell quote exists; this is not execution readiness.
    pub sell_quote_fresh: bool,
    /// Positive values mean liquidity has fallen by this percentage over the observation window.
    pub liquidity_drop_pct: Option<f64>,
    /// Drawdown from the observed local high, 0..=100.
    pub drawdown_from_peak_pct: Option<f64>,
    /// Percentage price change over the short observation window.
    pub price_change_pct: Option<f64>,
    /// Percentage change in unique organic buyers over the same window.
    pub organic_buyers_change_pct: Option<f64>,
    /// Current realized volatility divided by its rolling baseline.
    pub volatility_ratio: Option<f64>,
    /// Fresh, closed, contiguous OHLCV history was validated for this position.
    pub indicator_data_fresh: bool,
    /// 0=bullish, 1=mixed, 2=bearish, as computed by the multi-indicator analyzer.
    pub indicator_alignment: Option<u8>,
    pub indicator_conflict_ratio: Option<f64>,
    pub indicator_trend_strength: Option<f64>,
    /// Strategy's rolling net expectancy in basis points, only from fully closed trades.
    pub strategy_expectancy_bps: Option<f64>,
    pub strategy_closed_trade_count: u32,
    pub onchain_evidence_fresh: bool,
    pub onchain_event_count_5m: u32,
    pub unique_buyers_30s: u32,
    pub unique_sellers_30s: u32,
    pub creator_sold_60s: Option<bool>,
    pub provider_agreement_coverage_pct: Option<f64>,
    pub net_quote_flow_ratio_pct: Option<f64>,
    pub top_wallet_flow_share_pct: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionAction {
    Hold,
    TightenRisk,
    ReduceExposure { basis_points: u16 },
    ExitReview,
    FreezeNewEntries,
    PauseStrategy,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AdaptiveDecision {
    pub regime: MarketRegime,
    pub actions: Vec<PositionAction>,
    pub adverse_observations: u8,
    pub reasons: Vec<&'static str>,
}

#[derive(Clone, Debug)]
pub struct AdaptiveConfig {
    pub distribution_liquidity_drop_pct: f64,
    pub critical_liquidity_drop_pct: f64,
    pub distribution_drawdown_pct: f64,
    pub critical_drawdown_pct: f64,
    pub organic_buyer_drop_pct: f64,
    pub high_volatility_ratio: f64,
    pub poor_expectancy_bps: f64,
    pub minimum_closed_trades: u32,
    pub adverse_samples_before_reduction: u8,
}

impl Default for AdaptiveConfig {
    fn default() -> Self {
        Self {
            distribution_liquidity_drop_pct: 20.0,
            critical_liquidity_drop_pct: 40.0,
            distribution_drawdown_pct: 20.0,
            critical_drawdown_pct: 35.0,
            organic_buyer_drop_pct: 50.0,
            high_volatility_ratio: 2.5,
            poor_expectancy_bps: -5.0,
            minimum_closed_trades: 20,
            adverse_samples_before_reduction: 2,
        }
    }
}

#[derive(Clone, Debug)]
pub struct AdaptiveController {
    config: AdaptiveConfig,
    adverse_observations: u8,
}

impl Default for AdaptiveController {
    fn default() -> Self {
        Self::new(AdaptiveConfig::default())
    }
}

impl AdaptiveController {
    pub fn new(config: AdaptiveConfig) -> Self {
        Self { config, adverse_observations: 0 }
    }

    /// Durable hysteresis state; bounded to the controller's u8 counter.
    pub fn adverse_observations(&self) -> u8 { self.adverse_observations }

    /// Restore only a validated persisted counter. Missing state is represented by zero
    /// only when the caller has confirmed that the position has no persisted row.
    pub fn restore_adverse_observations(&mut self, value: u8) {
        self.adverse_observations = value;
    }

    pub fn evaluate(&mut self, x: &RegimeObservation) -> AdaptiveDecision {
        let mut actions = Vec::new();
        let mut reasons = Vec::new();

        // Invalid or missing measurements never get interpreted as healthy conditions.
        let numeric = [
            x.liquidity_drop_pct,
            x.drawdown_from_peak_pct,
            x.price_change_pct,
            x.organic_buyers_change_pct,
            x.volatility_ratio,
            x.indicator_conflict_ratio,
            x.indicator_trend_strength,
            x.strategy_expectancy_bps,
            x.provider_agreement_coverage_pct,
            x.net_quote_flow_ratio_pct,
            x.top_wallet_flow_share_pct,
        ];
        let malformed = numeric.iter().flatten().any(|v| !v.is_finite())
            || x.liquidity_drop_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false)
            || x.drawdown_from_peak_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false)
            || x.volatility_ratio.map(|v| v < 0.0).unwrap_or(false)
            || x.indicator_conflict_ratio.map(|v| !(0.0..=0.5).contains(&v)).unwrap_or(false)
            || x.indicator_trend_strength.map(|v| !(0.0..=1.0).contains(&v)).unwrap_or(false)
            || x.indicator_alignment.map(|v| v > 2).unwrap_or(false)
            || x.provider_agreement_coverage_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false)
            || x.net_quote_flow_ratio_pct.map(|v| !(-100.0..=100.0).contains(&v)).unwrap_or(false)
            || x.top_wallet_flow_share_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false);

        let onchain_quorum_valid = x.onchain_evidence_fresh
            && x.onchain_event_count_5m > 0
            && x.provider_agreement_coverage_pct == Some(100.0)
            && x.creator_sold_60s.is_some();
        if !x.feed_healthy || malformed || !onchain_quorum_valid {
            self.adverse_observations = self.adverse_observations.saturating_add(1);
            actions.push(PositionAction::FreezeNewEntries);
            if !x.feed_healthy {
                reasons.push("feed_unhealthy");
            } else if malformed {
                reasons.push("invalid_market_measurement");
            } else {
                reasons.push("onchain_evidence_stale_incomplete_or_unconfirmed");
            }
            // Missing or mismatched chain evidence freezes entries; it is not
            // sufficient evidence for an automated market sell.
            actions.push(PositionAction::Hold);
            return AdaptiveDecision {
                regime: MarketRegime::Unknown,
                actions,
                adverse_observations: self.adverse_observations,
                reasons,
            };
        }

        let indicator_valid = x.indicator_data_fresh
            && x.indicator_alignment.is_some()
            && x.indicator_conflict_ratio.is_some()
            && x.indicator_trend_strength.is_some()
            && x.volatility_ratio.is_some();
        if !indicator_valid {
            actions.push(PositionAction::FreezeNewEntries);
            reasons.push("indicator_candles_stale_incomplete_or_unavailable");
        }
        let bearish_indicator = indicator_valid
            && x.indicator_alignment == Some(2)
            && x.indicator_trend_strength.map(|v| v >= 0.25).unwrap_or(false)
            && x.indicator_conflict_ratio.map(|v| v <= 0.20).unwrap_or(false);
        let conflicting_indicators = indicator_valid
            && x.indicator_conflict_ratio.map(|v| v >= 0.35).unwrap_or(false);

        let liquidity_drop = x.liquidity_drop_pct;
        let drawdown = x.drawdown_from_peak_pct;
        let buyer_drop = x.organic_buyers_change_pct.map(|v| v <= -self.config.organic_buyer_drop_pct).unwrap_or(false);
        let creator_selling = x.creator_sold_60s == Some(true);
        let seller_dominance = x.unique_sellers_30s > x.unique_buyers_30s;
        let quote_flow_distribution = x.net_quote_flow_ratio_pct.map(|v| v <= -30.0).unwrap_or(false)
            && x.price_change_pct.map(|v| v < 0.0).unwrap_or(false);
        let critical = creator_selling
            || liquidity_drop.map(|v| v >= self.config.critical_liquidity_drop_pct).unwrap_or(false)
            || drawdown.map(|v| v >= self.config.critical_drawdown_pct).unwrap_or(false);
        let distribution = liquidity_drop.map(|v| v >= self.config.distribution_liquidity_drop_pct).unwrap_or(false)
            || drawdown.map(|v| v >= self.config.distribution_drawdown_pct).unwrap_or(false)
            || seller_dominance
            || quote_flow_distribution
            || (buyer_drop && x.price_change_pct.map(|v| v < 0.0).unwrap_or(false))
            || bearish_indicator;
        let high_volatility = x.volatility_ratio
            .map(|v| v >= self.config.high_volatility_ratio).unwrap_or(false)
            || conflicting_indicators;

        let poor_strategy = x.strategy_closed_trade_count >= self.config.minimum_closed_trades
            && x.strategy_expectancy_bps
                .map(|v| v <= self.config.poor_expectancy_bps).unwrap_or(false);

        let regime = if critical {
            if creator_selling { reasons.push("creator_wallet_selling_detected"); }
            reasons.push("critical_liquidity_or_price_deterioration");
            MarketRegime::Capitulation
        } else if distribution {
            reasons.push("market_distribution_detected");
            if quote_flow_distribution { reasons.push("dual_provider_quote_flow_negative_with_price_weakness"); }
            if bearish_indicator { reasons.push("multi_indicator_bearish_alignment"); }
            MarketRegime::Distribution
        } else if high_volatility {
            if conflicting_indicators { reasons.push("multi_indicator_signal_conflict"); }
            if x.volatility_ratio.map(|v| v >= self.config.high_volatility_ratio).unwrap_or(false) {
                reasons.push("volatility_regime_shift");
            }
            MarketRegime::HighVolatility
        } else if x.price_change_pct.map(|v| v > 0.0).unwrap_or(false) && !buyer_drop {
            MarketRegime::Expansion
        } else {
            MarketRegime::Range
        };

        if critical || distribution || poor_strategy {
            self.adverse_observations = self.adverse_observations.saturating_add(1);
        } else {
            self.adverse_observations = self.adverse_observations.saturating_sub(1);
        }

        if critical {
            actions.push(PositionAction::FreezeNewEntries);
            actions.push(PositionAction::ExitReview);
        } else if self.adverse_observations >= self.config.adverse_samples_before_reduction {
            actions.push(PositionAction::FreezeNewEntries);
            actions.push(PositionAction::TightenRisk);
            actions.push(PositionAction::ReduceExposure { basis_points: if poor_strategy { 5_000 } else { 2_500 } });
        } else if distribution || high_volatility {
            actions.push(PositionAction::FreezeNewEntries);
            actions.push(PositionAction::TightenRisk);
        } else {
            actions.push(PositionAction::Hold);
        }

        if poor_strategy {
            actions.push(PositionAction::PauseStrategy);
            reasons.push("rolling_net_expectancy_below_threshold");
        }

        // Without a fresh exact-quantity indicative sell quote, do not model
        // an exit price or permit new entries. This is not executable readiness.
        if !x.sell_quote_fresh {
            actions.push(PositionAction::FreezeNewEntries);
            reasons.push("sell_quote_stale_or_unavailable");
        }

        AdaptiveDecision { regime, actions, adverse_observations: self.adverse_observations, reasons }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy() -> RegimeObservation {
        RegimeObservation {
            feed_healthy: true, sell_quote_fresh: true,
            liquidity_drop_pct: Some(2.0), drawdown_from_peak_pct: Some(3.0),
            price_change_pct: Some(4.0), organic_buyers_change_pct: Some(12.0),
            volatility_ratio: Some(1.1), indicator_data_fresh: true,
            indicator_alignment: Some(0), indicator_conflict_ratio: Some(0.05),
            indicator_trend_strength: Some(0.5), strategy_expectancy_bps: Some(8.0),
            strategy_closed_trade_count: 40,
            onchain_evidence_fresh: true, onchain_event_count_5m: 12,
            unique_buyers_30s: 8, unique_sellers_30s: 3,
            creator_sold_60s: Some(false), provider_agreement_coverage_pct: Some(100.0),
            net_quote_flow_ratio_pct: Some(20.0), top_wallet_flow_share_pct: Some(25.0),
        }
    }

    #[test]
    fn restored_adverse_counter_preserves_hysteresis_across_restart() {
        let mut controller = AdaptiveController::default();
        controller.restore_adverse_observations(1);
        let mut adverse = healthy();
        adverse.liquidity_drop_pct = Some(25.0);
        let decision = controller.evaluate(&adverse);
        assert_eq!(decision.adverse_observations, 2);
        assert!(decision.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
    }

    #[test]
    fn restored_counter_is_bounded_by_its_storage_type() {
        let mut controller = AdaptiveController::default();
        controller.restore_adverse_observations(u8::MAX);
        assert_eq!(controller.adverse_observations(), u8::MAX);
        let decision = controller.evaluate(&healthy());
        assert_eq!(decision.adverse_observations, u8::MAX - 1);
    }

    #[test]
    fn healthy_market_holds_position() {
        let mut c = AdaptiveController::default();
        let d = c.evaluate(&healthy());
        assert_eq!(d.regime, MarketRegime::Expansion);
        assert!(d.actions.contains(&PositionAction::Hold));
        assert!(!d.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
    }

    #[test]
    fn one_distribution_sample_is_hysteresis_not_panic() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.liquidity_drop_pct = Some(25.0);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Distribution);
        assert!(d.actions.contains(&PositionAction::TightenRisk));
        assert!(!d.actions.iter().any(|a| matches!(a, PositionAction::ReduceExposure { .. })));
    }

    #[test]
    fn persistent_distribution_reduces_exposure() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.liquidity_drop_pct = Some(25.0);
        c.evaluate(&x);
        let d = c.evaluate(&x);
        assert!(d.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
    }

    #[test]
    fn critical_liquidity_drop_triggers_exit_review_immediately() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.liquidity_drop_pct = Some(45.0);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Capitulation);
        assert!(d.actions.contains(&PositionAction::ExitReview));
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
    }

    #[test]
    fn broken_feed_freezes_entries_but_does_not_fake_an_exit() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.feed_healthy = false;
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Unknown);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(d.actions.contains(&PositionAction::Hold));
        assert!(!d.actions.contains(&PositionAction::ExitReview));
    }

    #[test]
    fn poor_closed_trade_expectancy_pauses_strategy_and_cuts_more_risk() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.strategy_expectancy_bps = Some(-12.0);
        c.evaluate(&x);
        let d = c.evaluate(&x);
        assert!(d.actions.contains(&PositionAction::PauseStrategy));
        assert!(d.actions.contains(&PositionAction::ReduceExposure { basis_points: 5_000 }));
    }

    #[test]
    fn insufficient_closed_trades_do_not_pause_strategy() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.strategy_expectancy_bps = Some(-100.0); x.strategy_closed_trade_count = 3;
        let d = c.evaluate(&x);
        assert!(!d.actions.contains(&PositionAction::PauseStrategy));
    }

    #[test]
    fn stale_sell_quote_blocks_entries_and_is_reported() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.sell_quote_fresh = false;
        let d = c.evaluate(&x);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(d.reasons.contains(&"sell_quote_stale_or_unavailable"));
    }

    #[test]
    fn creator_sale_triggers_immediate_exit_review_and_freezes_entries() {
        let mut c = AdaptiveController::default();
        let mut x = healthy();
        x.creator_sold_60s = Some(true);
        let d = c.evaluate(&x);
        assert!(d.actions.contains(&PositionAction::ExitReview));
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(d.reasons.contains(&"creator_wallet_selling_detected"));
    }

    #[test]
    fn negative_dual_provider_quote_flow_with_price_weakness_triggers_distribution() {
        let mut controller = AdaptiveController::default();
        let mut x = healthy();
        x.net_quote_flow_ratio_pct = Some(-45.0);
        x.top_wallet_flow_share_pct = Some(72.0);
        x.price_change_pct = Some(-3.0);
        let decision = controller.evaluate(&x);
        assert_eq!(decision.regime, MarketRegime::Distribution);
        assert!(decision.reasons.contains(&"dual_provider_quote_flow_negative_with_price_weakness"));
        assert!(decision.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(decision.actions.contains(&PositionAction::TightenRisk));
    }

    #[test]
    fn falling_onchain_buyer_momentum_with_price_weakness_triggers_distribution() {
        let mut c = AdaptiveController::default();
        let mut x = healthy();
        x.organic_buyers_change_pct = Some(-65.0);
        x.price_change_pct = Some(-4.0);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Distribution);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(d.actions.contains(&PositionAction::TightenRisk));
    }

    #[test]
    fn seller_dominance_triggers_distribution_and_hysteresis() {
        let mut c = AdaptiveController::default();
        let mut x = healthy();
        x.unique_buyers_30s = 2;
        x.unique_sellers_30s = 7;
        let first = c.evaluate(&x);
        assert_eq!(first.regime, MarketRegime::Distribution);
        assert!(first.actions.contains(&PositionAction::TightenRisk));
        let second = c.evaluate(&x);
        assert!(second.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
    }

    #[test]
    fn missing_provider_quorum_freezes_entries_without_fabricating_exit() {
        let mut c = AdaptiveController::default();
        let mut x = healthy();
        x.provider_agreement_coverage_pct = Some(75.0);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Unknown);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(d.actions.contains(&PositionAction::Hold));
        assert!(!d.actions.contains(&PositionAction::ExitReview));
    }

    #[test]
    fn bearish_indicator_alignment_uses_hysteresis_before_paper_reduction() {
        let mut controller = AdaptiveController::default();
        let mut x = healthy();
        x.indicator_alignment = Some(2);
        x.indicator_conflict_ratio = Some(0.05);
        x.indicator_trend_strength = Some(0.7);
        let first = controller.evaluate(&x);
        assert_eq!(first.regime, MarketRegime::Distribution);
        assert!(first.reasons.contains(&"multi_indicator_bearish_alignment"));
        assert!(first.actions.contains(&PositionAction::TightenRisk));
        assert!(!first.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
        let second = controller.evaluate(&x);
        assert!(second.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 }));
    }

    #[test]
    fn conflicting_indicator_votes_freeze_entries_and_tighten_risk() {
        let mut controller = AdaptiveController::default();
        let mut x = healthy();
        x.indicator_conflict_ratio = Some(0.4);
        let decision = controller.evaluate(&x);
        assert_eq!(decision.regime, MarketRegime::HighVolatility);
        assert!(decision.reasons.contains(&"multi_indicator_signal_conflict"));
        assert!(decision.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(decision.actions.contains(&PositionAction::TightenRisk));
    }

    #[test]
    fn stale_indicator_history_freezes_new_entries_but_does_not_invent_exit() {
        let mut controller = AdaptiveController::default();
        let mut x = healthy();
        x.indicator_data_fresh = false;
        x.indicator_alignment = None;
        x.indicator_conflict_ratio = None;
        x.indicator_trend_strength = None;
        x.volatility_ratio = None;
        let decision = controller.evaluate(&x);
        assert!(decision.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(decision.actions.contains(&PositionAction::Hold));
        assert!(decision.reasons.contains(&"indicator_candles_stale_incomplete_or_unavailable"));
        assert!(!decision.actions.contains(&PositionAction::ExitReview));
    }

    #[test]
    fn malformed_measurement_fails_closed() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.drawdown_from_peak_pct = Some(f64::NAN);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Unknown);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
    }
}
