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
    /// Strategy's rolling net expectancy in basis points, only from fully closed trades.
    pub strategy_expectancy_bps: Option<f64>,
    pub strategy_closed_trade_count: u32,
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
            x.strategy_expectancy_bps,
        ];
        let malformed = numeric.iter().flatten().any(|v| !v.is_finite())
            || x.liquidity_drop_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false)
            || x.drawdown_from_peak_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false)
            || x.volatility_ratio.map(|v| v < 0.0).unwrap_or(false);

        if !x.feed_healthy || malformed {
            self.adverse_observations = self.adverse_observations.saturating_add(1);
            actions.push(PositionAction::FreezeNewEntries);
            reasons.push(if !x.feed_healthy { "feed_unhealthy" } else { "invalid_market_measurement" });
            // A stale or broken feed is not a valid basis for an automated market sell.
            actions.push(PositionAction::Hold);
            return AdaptiveDecision {
                regime: MarketRegime::Unknown,
                actions,
                adverse_observations: self.adverse_observations,
                reasons,
            };
        }

        let liquidity_drop = x.liquidity_drop_pct;
        let drawdown = x.drawdown_from_peak_pct;
        let buyer_drop = x.organic_buyers_change_pct.map(|v| v <= -self.config.organic_buyer_drop_pct).unwrap_or(false);
        let critical = liquidity_drop.map(|v| v >= self.config.critical_liquidity_drop_pct).unwrap_or(false)
            || drawdown.map(|v| v >= self.config.critical_drawdown_pct).unwrap_or(false);
        let distribution = liquidity_drop.map(|v| v >= self.config.distribution_liquidity_drop_pct).unwrap_or(false)
            || drawdown.map(|v| v >= self.config.distribution_drawdown_pct).unwrap_or(false)
            || (buyer_drop && x.price_change_pct.map(|v| v < 0.0).unwrap_or(false));
        let high_volatility = x.volatility_ratio
            .map(|v| v >= self.config.high_volatility_ratio).unwrap_or(false);

        let poor_strategy = x.strategy_closed_trade_count >= self.config.minimum_closed_trades
            && x.strategy_expectancy_bps
                .map(|v| v <= self.config.poor_expectancy_bps).unwrap_or(false);

        let regime = if critical {
            reasons.push("critical_liquidity_or_price_deterioration");
            MarketRegime::Capitulation
        } else if distribution {
            reasons.push("market_distribution_detected");
            MarketRegime::Distribution
        } else if high_volatility {
            reasons.push("volatility_regime_shift");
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

        // Without a fresh sell quote, never imply that an exit can be executed.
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
            volatility_ratio: Some(1.1), strategy_expectancy_bps: Some(8.0),
            strategy_closed_trade_count: 40,
        }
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
    fn malformed_measurement_fails_closed() {
        let mut c = AdaptiveController::default();
        let mut x = healthy(); x.drawdown_from_peak_pct = Some(f64::NAN);
        let d = c.evaluate(&x);
        assert_eq!(d.regime, MarketRegime::Unknown);
        assert!(d.actions.contains(&PositionAction::FreezeNewEntries));
    }
}
