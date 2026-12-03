//! Versioned boundary between authenticated collector transport and the Rust strategy engine.
//! HTTP/HMAC transport stays outside this deterministic crate. Its decoder maps JSON into
//! this typed envelope without filling absent values. This module validates schema, mint,
//! per-component provenance and freshness before invoking the sole StrategyInput builder.
//! Displayed liquidity and bonding-curve quotes are never promoted to executable depth.
use crate::strategy_input_builder::{build_strategy_input, StrategyInputBuild, StrategyInputParts};

pub const COLLECTOR_STRATEGY_INPUT_SCHEMA_VERSION: u16 = 1;
pub const MAX_ENVELOPE_AGE_MS: u64 = 10_000;
pub const MAX_COMPONENT_AGE_MS: u64 = 120_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvidenceProvenance {
    pub source: String,
    pub observed_at_ms: u64,
    pub field_path: String,
}

#[derive(Clone, Debug)]
pub struct CollectorStrategyInputEnvelope {
    pub schema_version: u16,
    pub mint: String,
    pub generated_at_ms: u64,
    /// Absent collector values must remain None; never construct benign defaults.
    pub parts: StrategyInputParts,
    pub provenance: Vec<EvidenceProvenance>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectorAdapterError {
    UnsupportedSchemaVersion,
    InvalidMint,
    InvalidEnvelopeClock,
    StaleEnvelope,
    MissingProvenance(&'static str),
    InvalidProvenance,
    FutureObservation,
    StaleComponent(&'static str),
    MissingComponents(Vec<&'static str>),
}

fn valid_base58_pubkey(value: &str) -> bool {
    (32..=44).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_alphanumeric()
            && !matches!(b, b'0' | b'O' | b'I' | b'l'))
}

fn provenance_for<'a>(
    records: &'a [EvidenceProvenance],
    component: &'static str,
) -> Result<Vec<&'a EvidenceProvenance>, CollectorAdapterError> {
    let matching: Vec<_> = records.iter().filter(|p| p.field_path == component).collect();
    if matching.is_empty() {
        return Err(CollectorAdapterError::MissingProvenance(component));
    }
    if matching.iter().any(|p| p.source.trim().is_empty() || p.observed_at_ms == 0) {
        return Err(CollectorAdapterError::InvalidProvenance);
    }
    Ok(matching)
}

/// Validate a decoded collector envelope and assemble the only supported StrategyInputBuild.
pub fn adapt_collector_strategy_input(
    envelope: CollectorStrategyInputEnvelope,
    expected_mint: &str,
    now_ms: u64,
) -> Result<StrategyInputBuild, CollectorAdapterError> {
    if envelope.schema_version != COLLECTOR_STRATEGY_INPUT_SCHEMA_VERSION {
        return Err(CollectorAdapterError::UnsupportedSchemaVersion);
    }
    if !valid_base58_pubkey(expected_mint) || envelope.mint != expected_mint {
        return Err(CollectorAdapterError::InvalidMint);
    }
    if envelope.generated_at_ms == 0 || envelope.generated_at_ms > now_ms {
        return Err(CollectorAdapterError::InvalidEnvelopeClock);
    }
    if now_ms.saturating_sub(envelope.generated_at_ms) > MAX_ENVELOPE_AGE_MS {
        return Err(CollectorAdapterError::StaleEnvelope);
    }

    let required = [
        ("token_snapshot", envelope.parts.snapshot.is_some()),
        ("onchain_graph", envelope.parts.onchain_graph.is_some()),
        ("launch_behaviour", envelope.parts.behaviour.is_some()),
        ("token_control_and_ownership_risk", envelope.parts.rugpull.is_some()),
        ("ohlcv_history", envelope.parts.candles.is_some()),
        ("execution_readiness", envelope.parts.execution.is_some()),
        ("account_risk_snapshot", envelope.parts.account.is_some()),
    ];
    let mut missing = Vec::new();
    for (component, present) in required {
        if !present {
            missing.push(component);
            continue;
        }
        let sources = provenance_for(&envelope.provenance, component)?;
        if sources.iter().any(|p| p.observed_at_ms > now_ms) {
            return Err(CollectorAdapterError::FutureObservation);
        }
        if sources.iter().all(|p| now_ms.saturating_sub(p.observed_at_ms) > MAX_COMPONENT_AGE_MS) {
            return Err(CollectorAdapterError::StaleComponent(component));
        }
    }
    if !missing.is_empty() {
        return Err(CollectorAdapterError::MissingComponents(missing));
    }
    build_strategy_input(envelope.parts, now_ms).map_err(CollectorAdapterError::MissingComponents)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::behavior::LaunchBehaviour;
    use crate::rugpull::RugpullSnapshot;
    use crate::strategy::{AccountRisk, ExecutionReadiness, OnchainGraphEvidence};

    fn envelope() -> CollectorStrategyInputEnvelope {
        let names = [
            "token_snapshot", "onchain_graph", "launch_behaviour",
            "token_control_and_ownership_risk", "ohlcv_history",
            "execution_readiness", "account_risk_snapshot",
        ];
        CollectorStrategyInputEnvelope {
            schema_version: 1,
            mint: "11111111111111111111111111111111".into(),
            generated_at_ms: 9_990,
            parts: StrategyInputParts {
                snapshot: Some(crate::TokenSnapshot {
                    age_seconds: 90, liquidity_sol: Some(50.0), market_cap_sol: Some(500.0),
                    mint_authority_active: Some(false), freeze_authority_active: Some(false),
                    top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
                    buy_sell_ratio: Some(1.5), volume_5m_sol: Some(20.0),
                    volume_1h_sol: Some(100.0), source_lag_ms: 100,
                }),
                onchain_graph: Some(OnchainGraphEvidence::default()),
                behaviour: Some(LaunchBehaviour::default()),
                rugpull: Some(RugpullSnapshot::default()),
                candles: Some(Vec::new()),
                execution: Some(ExecutionReadiness {
                    provider_count: 0, matching_provider_count: 0, mismatched_provider_count: 0,
                    provider_agreement_coverage_pct: None, slot_gap_detected: false,
                    sell_quote_fresh: false, sell_quote_age_ms: None,
                    sell_depth_to_position_ratio: None, round_trip_cost_fraction: None,
                    expected_gross_edge_fraction: None, minimum_net_edge_fraction: None,
                    estimated_entry_impact_pct: None, estimated_exit_impact_pct: None,
                }),
                account: Some(AccountRisk {
                    equity_sol: 10.0, risk_fraction: 0.005, stop_distance_fraction: 0.15,
                    max_position_sol: 0.25, current_exposure_sol: 0.0,
                    max_exposure_sol: 1.0, daily_loss_fraction: 0.0,
                }),
                strategy_cohort: None,
            },
            provenance: names.iter().map(|name| EvidenceProvenance {
                source: format!("collector:{}", name), observed_at_ms: 9_990,
                field_path: (*name).into(),
            }).collect(),
        }
    }

    #[test]
    fn rejects_wrong_schema_and_mint() {
        let mut data = envelope();
        data.schema_version += 1;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::UnsupportedSchemaVersion);
        assert_eq!(adapt_collector_strategy_input(envelope(), "22222222222222222222222222222222", 10_000).unwrap_err(),
            CollectorAdapterError::InvalidMint);
    }

    #[test]
    fn rejects_stale_envelope_and_missing_provenance() {
        let mut data = envelope();
        data.generated_at_ms = 1;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 20_000).unwrap_err(),
            CollectorAdapterError::StaleEnvelope);
        let mut data = envelope();
        data.provenance.retain(|p| p.field_path != "onchain_graph");
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::MissingProvenance("onchain_graph"));
    }

    #[test]
    fn rejects_future_or_stale_component_observations() {
        let mut data = envelope();
        data.provenance[0].observed_at_ms = 10_001;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::FutureObservation);
        let mut data = envelope();
        data.provenance[0].observed_at_ms = 1;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::StaleComponent("token_snapshot"));
    }

    #[test]
    fn missing_typed_parts_never_get_defaulted() {
        let mut data = envelope();
        data.parts.account = None;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::MissingComponents(vec!["account_risk_snapshot"]));
    }

    #[test]
    fn incomplete_observations_remain_watch_only() {
        let built = adapt_collector_strategy_input(envelope(), "11111111111111111111111111111111", 10_000).unwrap();
        let decision = built.evaluate();
        assert_eq!(decision.action, crate::strategy::EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
    }
}
