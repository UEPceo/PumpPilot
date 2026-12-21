//! Versioned boundary between authenticated collector transport and the Rust strategy engine.
//! HTTP/HMAC transport stays outside this deterministic crate. Its decoder maps JSON into
//! this typed envelope without filling absent values. This module validates schema, mint,
//! per-component provenance and freshness before invoking the sole StrategyInput builder.
//! Displayed liquidity and bonding-curve quotes are never promoted to executable depth.
use crate::behavior::LaunchBehaviour;
use crate::rugpull::{MarketExitRisk, OwnershipRisk, RugpullSnapshot, TokenControlRisk};
use crate::strategy_input_builder::{build_strategy_input, EvidenceProvenance, StrategyInputBuild, StrategyInputParts};

pub const COLLECTOR_STRATEGY_INPUT_SCHEMA_VERSION: u16 = 1;
pub const MAX_ENVELOPE_AGE_MS: u64 = 10_000;
pub const MAX_COMPONENT_AGE_MS: u64 = 120_000;
/// Closed 1m candles are immutable and the API already bounds the newest
/// candle's open (<=240 s) and per-row fetch age (<=900 s). A 120 s
/// provenance bound made one GeckoTerminal 429 + retry guarantee stale
/// OHLCV (2026-12-18); 300 s tolerates that without weakening recency,
/// which the candle timestamps themselves prove.
pub const MAX_OHLCV_COMPONENT_AGE_MS: u64 = 300_000;

pub use crate::strategy_input_builder::EvidenceProvenance;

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
    InvalidJson,
    InvalidComponentData(&'static str),
    InvalidEvidenceManifest,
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



#[derive(Clone, Debug, PartialEq)]
enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(std::collections::BTreeMap<String, JsonValue>),
}

struct JsonParser<'a> { bytes: &'a [u8], cursor: usize }

impl<'a> JsonParser<'a> {
    fn new(bytes: &'a [u8]) -> Self { Self { bytes, cursor: 0 } }
    fn whitespace(&mut self) {
        while self.cursor < self.bytes.len() && self.bytes[self.cursor].is_ascii_whitespace() { self.cursor += 1; }
    }
    fn consume(&mut self, expected: u8) -> Result<(), ()> {
        self.whitespace();
        if self.bytes.get(self.cursor) != Some(&expected) { return Err(()); }
        self.cursor += 1; Ok(())
    }
    fn string(&mut self) -> Result<String, ()> {
        self.consume(b'"')?;
        let mut out = String::new();
        while let Some(&byte) = self.bytes.get(self.cursor) {
            self.cursor += 1;
            match byte {
                b'"' => return Ok(out),
                b'\\' => {
                    let escaped = *self.bytes.get(self.cursor).ok_or(())?;
                    self.cursor += 1;
                    match escaped {
                        b'"' => out.push('"'), b'\\' => out.push('\\'), b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'), b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'), b'r' => out.push('\r'), b't' => out.push('\t'),
                        b'u' => {
                            let digits = self.bytes.get(self.cursor..self.cursor + 4).ok_or(())?;
                            let hex = std::str::from_utf8(digits).map_err(|_| ())?;
                            let mut code = u32::from_str_radix(hex, 16).map_err(|_| ())?;
                            self.cursor += 4;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if self.bytes.get(self.cursor..self.cursor + 2) != Some(b"\\u") { return Err(()); }
                                self.cursor += 2;
                                let low_digits = self.bytes.get(self.cursor..self.cursor + 4).ok_or(())?;
                                let low_hex = std::str::from_utf8(low_digits).map_err(|_| ())?;
                                let low = u32::from_str_radix(low_hex, 16).map_err(|_| ())?;
                                if !(0xDC00..=0xDFFF).contains(&low) { return Err(()); }
                                self.cursor += 4;
                                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(());
                            }
                            out.push(char::from_u32(code).ok_or(())?);
                        }
                        _ => return Err(()),
                    }
                }
                0..=31 => return Err(()),
                value if value.is_ascii() => out.push(value as char),
                _ => {
                    let begin = self.cursor - 1;
                    let width = if byte & 0xE0 == 0xC0 { 2 } else if byte & 0xF0 == 0xE0 { 3 } else if byte & 0xF8 == 0xF0 { 4 } else { return Err(()); };
                    let end = begin + width;
                    let slice = self.bytes.get(begin..end).ok_or(())?;
                    out.push_str(std::str::from_utf8(slice).map_err(|_| ())?);
                    self.cursor = end;
                }
            }
        }
        Err(())
    }
    fn value(&mut self, depth: usize) -> Result<JsonValue, ()> {
        if depth > 32 { return Err(()); }
        self.whitespace();
        match self.bytes.get(self.cursor).copied().ok_or(())? {
            b'{' => {
                self.cursor += 1;
                let mut map = std::collections::BTreeMap::new();
                self.whitespace();
                if self.bytes.get(self.cursor) == Some(&b'}') { self.cursor += 1; return Ok(JsonValue::Object(map)); }
                loop {
                    let key = self.string()?;
                    self.consume(b':')?;
                    let value = self.value(depth + 1)?;
                    if map.insert(key, value).is_some() { return Err(()); }
                    self.whitespace();
                    if self.bytes.get(self.cursor) == Some(&b'}') { self.cursor += 1; break; }
                    self.consume(b',')?;
                }
                Ok(JsonValue::Object(map))
            }
            b'[' => {
                self.cursor += 1;
                let mut values = Vec::new();
                self.whitespace();
                if self.bytes.get(self.cursor) == Some(&b']') { self.cursor += 1; return Ok(JsonValue::Array(values)); }
                loop {
                    values.push(self.value(depth + 1)?);
                    self.whitespace();
                    if self.bytes.get(self.cursor) == Some(&b']') { self.cursor += 1; break; }
                    self.consume(b',')?;
                }
                Ok(JsonValue::Array(values))
            }
            b'"' => Ok(JsonValue::String(self.string()?)),
            b't' if self.bytes.get(self.cursor..self.cursor+4) == Some(b"true") => { self.cursor += 4; Ok(JsonValue::Bool(true)) }
            b'f' if self.bytes.get(self.cursor..self.cursor+5) == Some(b"false") => { self.cursor += 5; Ok(JsonValue::Bool(false)) }
            b'n' if self.bytes.get(self.cursor..self.cursor+4) == Some(b"null") => { self.cursor += 4; Ok(JsonValue::Null) }
            b'-' | b'0'..=b'9' => {
                let start = self.cursor;
                while self.cursor < self.bytes.len() && matches!(self.bytes[self.cursor], b'-'|b'+'|b'.'|b'e'|b'E'|b'0'..=b'9') { self.cursor += 1; }
                let raw = std::str::from_utf8(&self.bytes[start..self.cursor]).map_err(|_| ())?;
                let number = raw.parse::<f64>().map_err(|_| ())?;
                if !number.is_finite() { return Err(()); }
                Ok(JsonValue::Number(raw.to_owned()))
            }
            _ => Err(()),
        }
    }
    fn parse(mut self) -> Result<JsonValue, ()> {
        let value = self.value(0)?;
        self.whitespace();
        if self.cursor != self.bytes.len() { return Err(()); }
        Ok(value)
    }
}

impl JsonValue {
    fn get(&self, key: &str) -> Option<&JsonValue> {
        match self { Self::Object(map) => map.get(key), _ => None }
    }
    fn as_str(&self) -> Option<&str> {
        match self { Self::String(value) => Some(value), _ => None }
    }
    fn as_u64(&self) -> Option<u64> {
        match self { Self::Number(value) => value.parse::<u64>().ok(), _ => None }
    }
    fn as_f64(&self) -> Option<f64> {
        match self { Self::Number(value) => value.parse::<f64>().ok(), _ => None }
    }
    fn as_object(&self) -> Option<&std::collections::BTreeMap<String, JsonValue>> {
        match self { Self::Object(value) => Some(value), _ => None }
    }
    fn as_bool(&self) -> Option<bool> {
        match self { Self::Bool(value) => Some(*value), _ => None }
    }
    fn as_array(&self) -> Option<&[JsonValue]> {
        match self { Self::Array(values) => Some(values), _ => None }
    }
    fn is_null(&self) -> bool { matches!(self, Self::Null) }
    fn is_object(&self) -> bool { matches!(self, Self::Object(_)) }
}


fn canonical_json(value: &JsonValue, out: &mut String) {
    use std::fmt::Write;
    match value {
        JsonValue::Null => out.push_str("null"),
        JsonValue::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        JsonValue::Number(value) => out.push_str(value),
        JsonValue::String(value) => {
            out.push('"');
            for ch in value.chars() {
                match ch {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\u{0008}' => out.push_str("\\b"),
                    '\u{000c}' => out.push_str("\\f"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    ch if (ch as u32) < 0x20 => { let _ = write!(out, "\\u{:04x}", ch as u32); }
                    ch => out.push(ch),
                }
            }
            out.push('"');
        }
        JsonValue::Array(values) => {
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 { out.push(','); }
                canonical_json(item, out);
            }
            out.push(']');
        }
        JsonValue::Object(values) => {
            out.push('{');
            for (index, (key, item)) in values.iter().enumerate() {
                if index > 0 { out.push(','); }
                canonical_json(&JsonValue::String(key.clone()), out);
                out.push(':');
                canonical_json(item, out);
            }
            out.push('}');
        }
    }
}

fn verify_evidence_manifest(root: &JsonValue, components: &JsonValue) -> Result<(), CollectorAdapterError> {
    if root.get("contract_id").and_then(JsonValue::as_str) != Some("pumppilot.strategy-input.v1") {
        return Err(CollectorAdapterError::InvalidEvidenceManifest);
    }
    let supplied = root.get("evidence_digest").and_then(JsonValue::as_str)
        .filter(|value| value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))
        .ok_or(CollectorAdapterError::InvalidEvidenceManifest)?;
    let mut canonical = String::new();
    canonical_json(components, &mut canonical);
    if crate::paper_ledger_client::sha256_hex(canonical.as_bytes()) != supplied {
        return Err(CollectorAdapterError::InvalidEvidenceManifest);
    }
    let component_map = components.as_object().ok_or(CollectorAdapterError::InvalidEvidenceManifest)?;
    let status_map = root.get("component_statuses").and_then(JsonValue::as_object)
        .ok_or(CollectorAdapterError::InvalidEvidenceManifest)?;
    if status_map.len() != component_map.len() {
        return Err(CollectorAdapterError::InvalidEvidenceManifest);
    }
    let mut expected_missing = Vec::new();
    for (name, component) in component_map {
        let status = component.get("status").and_then(JsonValue::as_str).unwrap_or("missing");
        if status_map.get(name).and_then(JsonValue::as_str) != Some(status) {
            return Err(CollectorAdapterError::InvalidEvidenceManifest);
        }
        if status != "available" { expected_missing.push(name.as_str()); }
    }
    expected_missing.sort_unstable();
    let supplied_missing = root.get("missing_components").and_then(JsonValue::as_array)
        .ok_or(CollectorAdapterError::InvalidEvidenceManifest)?;
    if supplied_missing.len() != expected_missing.len()
        || supplied_missing.iter().zip(expected_missing.iter())
            .any(|(actual, expected)| actual.as_str() != Some(*expected)) {
        return Err(CollectorAdapterError::InvalidEvidenceManifest);
    }
    Ok(())
}

fn json_u64(value: &JsonValue, key: &str) -> Option<u64> {
    value.get(key)?.as_u64()
}

fn json_f64(value: &JsonValue, key: &str) -> Option<f64> {
    let field = value.get(key)?;
    field.as_f64().or_else(|| field.as_str()?.parse::<f64>().ok())
        .filter(|number| number.is_finite())
}

fn json_u8(value: &JsonValue, key: &str) -> Option<u8> {
    u8::try_from(value.get(key)?.as_u64()?).ok()
}

/// Absent, null, or non-boolean slot continuity is a gap. Only an explicit false is continuous.
fn json_slot_gap_detected(value: &JsonValue) -> bool {
    match value.get("slot_gap_detected") {
        Some(JsonValue::Bool(detected)) => *detected,
        _ => true,
    }
}

/// Recompute the unified assessment from per-component origins.
/// Missing/malformed assessment is InsufficientEvidence (unknown is
/// never zero); policy-zero only counts for allowlisted components
/// with the declared policy identity, distinct from unknown.
fn json_execution_assessment(
    data: &JsonValue,
) -> (crate::strategy::ExecutionAssessmentState, Vec<String>) {
    use crate::strategy::ExecutionAssessmentState as State;
    const MANDATORY: [&str; 8] = [
        "route_quote", "network_fees", "transfer_fee", "sell_depth",
        "provider_quorum", "slot_continuity", "jito_tip", "rent",
    ];
    let Some(assessment) = data.get("assessment") else {
        return (State::InsufficientEvidence,
                MANDATORY.iter().map(|n| n.to_string()).collect());
    };
    if assessment.get("schema_version").and_then(|v| v.as_u64()) != Some(1) {
        return (State::InsufficientEvidence,
                MANDATORY.iter().map(|n| n.to_string()).collect());
    }
    if assessment.get("state").and_then(|v| v.as_str()) == Some("rejected") {
        return (State::Rejected, Vec::new());
    }
    let components = assessment.get("components");
    let mut unknown = Vec::new();
    let mut estimated = false;
    for name in MANDATORY {
        let entry = components.and_then(|c| c.get(name));
        let origin = entry.and_then(|e| e.get("origin")).and_then(|v| v.as_str());
        let policy_id = entry.and_then(|e| e.get("policy_id")).and_then(|v| v.as_str());
        match origin {
            Some("observed") => {}
            Some("estimated") => estimated = true,
            Some("policy_zero") if (name == "jito_tip"
                    && policy_id == Some("not_routed_in_paper"))
                || (name == "transfer_fee"
                    && policy_id == Some("classic_spl_zero_transfer_fee")) => {}
            _ => unknown.push(name.to_string()),
        }
    }
    if !unknown.is_empty() {
        (State::InsufficientEvidence, unknown)
    } else if estimated {
        (State::PartiallyVerified, unknown)
    } else {
        (State::Executable, unknown)
    }
}

fn component_data<'a>(
    components: &'a JsonValue,
    name: &'static str,
) -> Result<Option<&'a JsonValue>, CollectorAdapterError> {
    let component = components.get(name)
        .ok_or(CollectorAdapterError::InvalidComponentData(name))?;
    if component.get("status").and_then(|v| v.as_str()) == Some("missing") {
        return Ok(None);
    }
    let data = component.get("data")
        .ok_or(CollectorAdapterError::InvalidComponentData(name))?;
    if data.is_null() { return Ok(None); }
    if !data.is_object() {
        return Err(CollectorAdapterError::InvalidComponentData(name));
    }
    let source = component.get("source").and_then(|v| v.as_str()).unwrap_or("");
    let observed_at_ms = component.get("observed_at_ms").and_then(|v| v.as_u64()).unwrap_or(0);
    let field_path = component.get("field_path").and_then(|v| v.as_str()).unwrap_or("");
    if source.is_empty() || field_path != name {
        return Err(CollectorAdapterError::InvalidComponentData(name));
    }
    // A non-empty component without an observation timestamp is not evidence.
    if observed_at_ms == 0 { return Ok(None); }
    Ok(Some(data))
}

/// Decode collector JSON into typed Rust evidence. Only safe semantic/unit mappings are used.
/// USD liquidity/volume never populate SOL-denominated fields. Partial launch and token-control
/// observations become typed Option-rich components; unknown values remain None and block review.
/// Execution readiness remains partial until a size-specific, dual-provider executable quote is proven.
/// Account risk is decoded only from a reconciled PAPER ledger plus persisted risk policy.
pub fn decode_collector_strategy_input_json(
    raw: &[u8],
    expected_mint: &str,
) -> Result<CollectorStrategyInputEnvelope, CollectorAdapterError> {
    let root = JsonParser::new(raw).parse().map_err(|_| CollectorAdapterError::InvalidJson)?;
    let schema_raw = root.get("schema_version").and_then(|v| v.as_u64())
        .ok_or(CollectorAdapterError::InvalidJson)?;
    if schema_raw > u16::MAX as u64 {
        return Err(CollectorAdapterError::UnsupportedSchemaVersion);
    }
    let schema_version = schema_raw as u16;
    let mint = root.get("mint").and_then(|v| v.as_str())
        .ok_or(CollectorAdapterError::InvalidJson)?.to_owned();
    let generated_at_ms = root.get("generated_at_ms").and_then(|v| v.as_u64())
        .ok_or(CollectorAdapterError::InvalidJson)?;
    if mint != expected_mint || !valid_base58_pubkey(expected_mint) {
        return Err(CollectorAdapterError::InvalidMint);
    }
    let components = root.get("components").ok_or(CollectorAdapterError::InvalidJson)?;
    verify_evidence_manifest(&root, components)?;

    let snapshot = component_data(components, "token_snapshot")?.map(|data| crate::TokenSnapshot {
        age_seconds: json_u64(data, "age_seconds").unwrap_or(u64::MAX),
        liquidity_sol: json_f64(data, "liquidity_sol"),
        market_cap_sol: json_f64(data, "market_cap_sol"),
        mint_authority_active: data.get("mint_authority_active").and_then(|v| v.as_bool()),
        freeze_authority_active: data.get("freeze_authority_active").and_then(|v| v.as_bool()),
        top10_holder_pct: json_f64(data, "top10_holder_pct"),
        creator_rug_rate: json_f64(data, "creator_rug_rate"),
        buy_sell_ratio: json_f64(data, "buy_sell_ratio"),
        volume_5m_sol: json_f64(data, "volume_5m_sol"),
        volume_1h_sol: json_f64(data, "volume_1h_sol"),
        source_lag_ms: json_u64(data, "source_lag_ms").unwrap_or(u64::MAX),
    });

    let onchain_graph = component_data(components, "onchain_graph")?.map(|data| crate::strategy::OnchainGraphEvidence {
        edge_count: json_u64(data, "edge_count").unwrap_or(0),
        connected_wallets: json_u64(data, "connected_wallets").unwrap_or(0),
        event_count: json_u64(data, "event_count").unwrap_or(0),
        evidence_count: json_u64(data, "evidence_count").unwrap_or(0),
        provider_confirmed_evidence_count: json_u64(data, "provider_confirmed_evidence_count").unwrap_or(0),
        provider_agreement_coverage_pct: json_f64(data, "provider_agreement_coverage_pct"),
        relation_types: json_u64(data, "relation_types").unwrap_or(0),
        latest_event_age_ms: json_u64(data, "latest_event_age_ms"),
    });

    // Build typed, explicitly partial launch features from fields the collector
    // actually observed. Unknown feed integrity is represented as a blocking gap,
    // never as a benign false value.
    let launch_behaviour = component_data(components, "launch_behaviour")?.map(|data| {
        let checkpoint = data.get("checkpoint");
        let created_at_ms = json_u64(data, "created_at_ms");
        let age_seconds = json_u64(data, "age_seconds").or_else(|| {
            created_at_ms.map(|created| generated_at_ms.saturating_sub(created) / 1_000)
        }).unwrap_or(u64::MAX);
        LaunchBehaviour {
            age_seconds,
            feed_gap_detected: data.get("feed_gap_detected").and_then(|v| v.as_bool()).unwrap_or(true),
            creator_prior_launches_60m: json_u64(data, "creator_prior_launches_60m").and_then(|v| u32::try_from(v).ok()),
            creator_sold_within_60s: data.get("creator_sold_within_60s").and_then(|v| v.as_bool()),
            creator_bundle_supply_pct: json_f64(data, "creator_bundle_supply_pct"),
            first_block_external_buyers: json_u64(data, "first_block_external_buyers").and_then(|v| u32::try_from(v).ok()),
            sniper_wallets_first_3_blocks: json_u64(data, "sniper_wallets_first_3_blocks").and_then(|v| u32::try_from(v).ok()),
            organic_buyers_30s: json_u64(data, "organic_buyers_30s").and_then(|v| u32::try_from(v).ok()),
            unique_buyers_5m: checkpoint.and_then(|v| json_u64(v, "unique_buyers")).and_then(|v| u32::try_from(v).ok()),
            top10_holder_pct: checkpoint.and_then(|v| json_f64(v, "top10_holder_pct")),
            sell_depth_to_position_ratio: checkpoint.and_then(|v| json_f64(v, "sell_depth_to_position_ratio")),
            wash_trade_suspected: data.get("wash_trade_suspected").and_then(|v| v.as_bool()),
            metadata_host: data.get("metadata_host").and_then(|v| v.as_str()).map(str::to_owned),
        }
    });

    // Rugpull risk receives only independently observed controls and checkpoint
    // fields. Token-2022 extensions, full holder census and unmeasured risk fields
    // remain None so assess_rugpull() blocks rather than assuming they are absent.
    let rugpull = component_data(components, "token_control_and_ownership_risk")?.map(|data| {
        let checkpoint = components.get("launch_behaviour")
            .and_then(|v| v.get("data"))
            .and_then(|v| v.get("checkpoint"));
        let observed_at_ms = components.get("token_control_and_ownership_risk")
            .and_then(|v| v.get("observed_at_ms"))
            .and_then(|v| v.as_u64()).unwrap_or(0);
        let sell_quote_available = checkpoint.and_then(|v| v.get("sell_quote_available"))
            .and_then(|v| v.as_bool());
        RugpullSnapshot {
            observed_at_ms,
            controls: TokenControlRisk {
                mint_authority_active: data.get("mint_authority_active").and_then(|v| v.as_bool()),
                freeze_authority_active: data.get("freeze_authority_active").and_then(|v| v.as_bool()),
                permanent_delegate: data.get("permanent_delegate").and_then(|v| v.as_bool()),
                transfer_hook_present: data.get("transfer_hook_present").and_then(|v| v.as_bool()),
                default_frozen: data.get("default_frozen").and_then(|v| v.as_bool()),
                non_transferable: data.get("non_transferable").and_then(|v| v.as_bool()),
                transfer_fee_pct: json_f64(data, "transfer_fee_pct"),
                metadata_mutable: data.get("metadata_mutable").and_then(|v| v.as_bool()),
            },
            ownership: OwnershipRisk {
                creator_sold_supply_pct_60s: json_f64(data, "creator_sold_supply_pct_60s"),
                creator_sold_supply_pct_5m: json_f64(data, "creator_sold_supply_pct_5m"),
                related_wallet_supply_pct: json_f64(data, "related_wallet_supply_pct"),
                related_wallet_sold_supply_pct_5m: json_f64(data, "related_wallet_sold_supply_pct_5m"),
                top1_holder_pct: checkpoint.and_then(|v| json_f64(v, "top1_holder_pct")),
                top5_holder_pct: checkpoint.and_then(|v| json_f64(v, "top5_holder_pct")),
                top10_holder_pct: checkpoint.and_then(|v| json_f64(v, "top10_holder_pct")),
                creator_funding_cluster_detected: data.get("creator_funding_cluster_detected").and_then(|v| v.as_bool()),
            },
            market: MarketExitRisk {
                liquidity_now_quote: checkpoint.and_then(|v| json_f64(v, "liquidity_quote")),
                liquidity_60s_ago_quote: data.get("liquidity_60s_ago_quote").and_then(|v| v.as_f64()),
                price_drawdown_60s_pct: data.get("price_drawdown_60s_pct").and_then(|v| v.as_f64()),
                organic_buyers_30s: json_u64(data, "organic_buyers_30s").and_then(|v| u32::try_from(v).ok()),
                wash_trading_suspected: data.get("wash_trade_suspected").and_then(|v| v.as_bool()),
                sell_quote_available,
                sell_quote_age_ms: checkpoint.and_then(|v| json_u64(v, "sell_quote_age_ms")),
                sell_price_impact_pct: checkpoint.and_then(|v| json_f64(v, "sell_price_impact_pct")),
                sell_depth_to_position_ratio: checkpoint.and_then(|v| json_f64(v, "sell_depth_to_position_ratio")),
                feed_gap_detected: data.get("feed_gap_detected").and_then(|v| v.as_bool()).unwrap_or(true),
            },
        }
    });

    // Account risk is sourced from the reconciled fictitious PAPER ledger and
    // persisted account policy. Never synthesize missing risk fields.
    let account_risk_component = component_data(components, "account_risk_snapshot")?;
    let account_risk_is_complete = components.get("account_risk_snapshot")
        .and_then(|component| component.get("status"))
        .and_then(|status| status.as_str()) == Some("available");
    let account_risk = if account_risk_is_complete {
        if let Some(data) = account_risk_component {
        Some(crate::strategy::AccountRisk {
            equity_sol: json_f64(data, "equity_sol")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            risk_fraction: json_f64(data, "risk_fraction")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            stop_distance_fraction: json_f64(data, "stop_distance_fraction")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            max_position_sol: json_f64(data, "max_position_sol")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            current_exposure_sol: json_f64(data, "current_exposure_sol")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            max_exposure_sol: json_f64(data, "max_exposure_sol")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
            daily_loss_fraction: json_f64(data, "daily_loss_fraction")
                .ok_or(CollectorAdapterError::InvalidComponentData("account_risk_snapshot"))?,
        })
        } else { None }
    } else { None };

    // No closed outcomes is a valid, explicit Unproven cohort; it is not the
    // same as missing/untrusted cohort evidence. Only closed reconciled outcomes
    // can ever promote this to ConsistentlyProfitable or Losing.
    let strategy_cohort = if components.get("strategy_cohort").is_some() {
        component_data(components, "strategy_cohort")?.map(|data| {
            match data.get("cohort").and_then(|value| value.as_str()) {
                Some("consistently_profitable") => Ok(crate::behavior::TraderCohort::ConsistentlyProfitable),
                Some("losing") => Ok(crate::behavior::TraderCohort::Losing),
                Some("unproven") => Ok(crate::behavior::TraderCohort::Unproven),
                _ => Err(CollectorAdapterError::InvalidComponentData("strategy_cohort")),
            }
        }).transpose()?
    } else { None };

    // Route quotes become a typed partial ExecutionReadiness record. Provider
    // quorum, coverage and slot continuity are taken from the payload when
    // present. A single Jupiter quote_provider is not a second provider, and
    // absent quorum fields stay fail-closed. Missing size-specific exit depth
    // and all-in costs remain None and are explicit blocking gates.
    let execution_readiness = component_data(components, "execution_readiness")?.map(|data| {
        let quote_age_ms = json_u64(data, "quote_age_ms");
        let quoted_provider_present = data.get("quote_provider")
            .and_then(|v| v.as_str())
            .is_some_and(|value| !value.trim().is_empty());
        let provider_count = match data.get("provider_count") {
            None | Some(JsonValue::Null) => u8::from(quoted_provider_present),
            Some(_) => json_u8(data, "provider_count").unwrap_or(0),
        };
        // An invalid mismatch count is treated as a disagreement, not as zero.
        // Missing mismatch count is unknown, not zero agreement.
        let mismatched_provider_count = match data.get("mismatched_provider_count") {
            None | Some(JsonValue::Null) => u8::MAX,
            Some(_) => json_u8(data, "mismatched_provider_count").unwrap_or(u8::MAX),
        };
        let provider_agreement_coverage_pct = json_f64(data, "provider_agreement_coverage_pct")
            .filter(|coverage| (0.0..=100.0).contains(coverage));
        let (assessment_state, assessment_unknown_components) =
            json_execution_assessment(data);
        crate::strategy::ExecutionReadiness {
            provider_count,
            matching_provider_count: json_u8(data, "matching_provider_count").unwrap_or(0),
            mismatched_provider_count,
            provider_agreement_coverage_pct,
            slot_gap_detected: json_slot_gap_detected(data),
            sell_quote_fresh: quote_age_ms.map(|age| age <= 3_000).unwrap_or(false),
            sell_quote_age_ms: quote_age_ms,
            sell_depth_to_position_ratio: json_f64(data, "sell_depth_to_position_ratio"),
            round_trip_cost_fraction: json_f64(data, "round_trip_cost_fraction"),
            expected_gross_edge_fraction: json_f64(data, "expected_gross_edge_fraction"),
            minimum_net_edge_fraction: json_f64(data, "minimum_net_edge_fraction"),
            estimated_entry_impact_pct: json_f64(data, "buy_price_impact_pct"),
            estimated_exit_impact_pct: json_f64(data, "sell_price_impact_pct"),
            assessment_state,
            assessment_unknown_components,
        }
    });

    // OHLCV is an optional indicator input. A malformed or internally inconsistent
    // candle window must be downgraded to unavailable rather than discarding the
    // other independently authenticated evidence in the envelope. StrategyInput
    // adaptation still requires candles and therefore remains WATCH-only.
    let candles = component_data(components, "ohlcv_history").ok().flatten().and_then(|data| {
        let decoded = (|| -> Result<Option<Vec<crate::market::Candle>>, CollectorAdapterError> {
            let component_status = components.get("ohlcv_history")
                .and_then(|v| v.get("status")).and_then(|v| v.as_str()).unwrap_or("");
            if component_status != "available" {
                return Ok(None);
            }
            if json_u64(data, "timeframe_seconds") != Some(60)
                || data.get("provider_consistent").and_then(|v| v.as_bool()) != Some(true) {
                return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
            }
            let providers = data.get("provider_ids").and_then(|v| v.as_array())
                .ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?;
            if providers.len() != 1 {
                return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
            }
            let expected_provider = providers[0].as_str()
                .filter(|value| !value.trim().is_empty() && value.len() <= 128)
                .ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?;
            let rows = data.get("candles").and_then(|v| v.as_array())
                .ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?;
            if rows.len() < 35 || rows.len() > 300 {
                return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
            }
            let mut decoded = Vec::with_capacity(rows.len());
            let mut previous_opened_at_ms = None;
            for row in rows {
                if row.get("provider").and_then(|v| v.as_str()) != Some(expected_provider) {
                    return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
                }
                let fetched_at_ms = json_u64(row, "fetched_at_ms")
                    .ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?;
                if fetched_at_ms > generated_at_ms || generated_at_ms - fetched_at_ms > 900_000 {
                    return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
                }
                let opened_at_ms = json_u64(row, "opened_at_ms")
                    .ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?;
                if previous_opened_at_ms.is_some_and(|previous| opened_at_ms <= previous || opened_at_ms - previous != 60_000) {
                    return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
                }
                previous_opened_at_ms = Some(opened_at_ms);
                let candle = crate::market::Candle {
                    open: json_f64(row, "open").ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?,
                    high: json_f64(row, "high").ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?,
                    low: json_f64(row, "low").ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?,
                    close: json_f64(row, "close").ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?,
                    volume: json_f64(row, "volume").ok_or(CollectorAdapterError::InvalidComponentData("ohlcv_history"))?,
                };
                if !candle.is_valid() {
                    return Err(CollectorAdapterError::InvalidComponentData("ohlcv_history"));
                }
                decoded.push(candle);
            }
            Ok(Some(decoded))
        })();
        decoded.ok().flatten()
    });

    let mut provenance = Vec::new();
    for name in [
        "token_snapshot", "onchain_graph", "launch_behaviour",
        "token_control_and_ownership_risk", "ohlcv_history",
        "execution_readiness", "account_risk_snapshot",
    ] {
        let component = components.get(name).ok_or(CollectorAdapterError::InvalidComponentData(name))?;
        let observed_at_ms = component.get("observed_at_ms").and_then(|v| v.as_u64()).unwrap_or(0);
        if observed_at_ms > 0 && component.get("data").is_some_and(|v| !v.is_null()) {
            provenance.push(EvidenceProvenance {
                source: component.get("source").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                observed_at_ms,
                field_path: component.get("field_path").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                slot: component.get("slot").and_then(|v| v.as_u64()),
            });
        }
    }
    if let Some(component) = components.get("strategy_cohort") {
        let observed_at_ms = component.get("observed_at_ms").and_then(|v| v.as_u64()).unwrap_or(0);
        if observed_at_ms > 0 && component.get("data").is_some_and(|v| !v.is_null()) {
            provenance.push(EvidenceProvenance {
                source: component.get("source").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                observed_at_ms,
                field_path: component.get("field_path").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                slot: component.get("slot").and_then(|v| v.as_u64()),
            });
        }
    }

    Ok(CollectorStrategyInputEnvelope {
        schema_version, mint, generated_at_ms,
        parts: StrategyInputParts {
            snapshot, onchain_graph, behaviour: launch_behaviour, rugpull, candles,
            execution: execution_readiness, account: account_risk, strategy_cohort,
        },
        provenance,
    })
}

/// Validate a decoded collector envelope and assemble the only supported StrategyInputBuild.
pub const MAX_LOCALNET_INTENT_ENVELOPE_AGE_MS: u64 = 120_000;

pub fn adapt_collector_strategy_input(
    envelope: CollectorStrategyInputEnvelope,
    expected_mint: &str,
    now_ms: u64,
) -> Result<StrategyInputBuild, CollectorAdapterError> {
    adapt_collector_strategy_input_with_max_age(
        envelope, expected_mint, now_ms, MAX_ENVELOPE_AGE_MS,
    )
}

/// Revalidate the exact immutable StrategyInput carried by a fresh localnet
/// intent. Its envelope may be older than the 10 s live-decision fetch window,
/// but never older than 120 s; every component's own provenance freshness gate
/// remains enforced below.
pub fn adapt_collector_strategy_input_with_max_age(
    envelope: CollectorStrategyInputEnvelope,
    expected_mint: &str,
    now_ms: u64,
    max_envelope_age_ms: u64,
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
    if now_ms.saturating_sub(envelope.generated_at_ms) > max_envelope_age_ms {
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
        let max_age_ms = if component == "ohlcv_history" {
            MAX_OHLCV_COMPONENT_AGE_MS
        } else {
            MAX_COMPONENT_AGE_MS
        };
        if sources.iter().all(|p| now_ms.saturating_sub(p.observed_at_ms) > max_age_ms) {
            return Err(CollectorAdapterError::StaleComponent(component));
        }
    }
    // When the seven-component draft is still incomplete, inspect any typed
    // partial behaviour/risk components as well. This gives the candidate audit
    // actionable field-level blockers without pretending a StrategyInput is ready.
    if !missing.is_empty() {
        if let Some(behaviour) = envelope.parts.behaviour.as_ref() {
            if !crate::behavior::assess_launch_behaviour(behaviour).eligible_for_paper_review {
                missing.push("incomplete_launch_behaviour_fields");
            }
        }
        if let Some(rugpull) = envelope.parts.rugpull.as_ref() {
            if crate::rugpull::assess_rugpull(rugpull).block_new_entries {
                missing.push("incomplete_token_control_ownership_or_exit_risk_fields");
            }
        }
        if let Some(execution) = envelope.parts.execution.as_ref() {
            if execution.provider_count < 2 || execution.matching_provider_count < 2
                || execution.mismatched_provider_count != 0
                || execution.provider_agreement_coverage_pct != Some(100.0)
                || execution.slot_gap_detected {
                missing.push("incomplete_execution_provider_quorum_and_slot_continuity");
            }
            if !execution.sell_quote_fresh
                || execution.sell_quote_age_ms.map(|age| age > 3_000).unwrap_or(true)
                || execution.sell_depth_to_position_ratio.map(|v| !v.is_finite() || v < 2.0).unwrap_or(true)
                || execution.round_trip_cost_fraction.map(|v| !v.is_finite() || v < 0.0).unwrap_or(true)
                || execution.expected_gross_edge_fraction.map(|v| !v.is_finite() || v <= 0.0).unwrap_or(true)
                || execution.minimum_net_edge_fraction.map(|v| !v.is_finite() || v < 0.0).unwrap_or(true) {
                missing.push("incomplete_execution_exit_depth_and_all_in_costs");
            }
        }
        return Err(CollectorAdapterError::MissingComponents(missing));
    }
    let generated_at_ms = envelope.generated_at_ms;
    let provenance = envelope.provenance;
    build_strategy_input(envelope.parts, now_ms)
        .map(|mut build| {
            build.evidence_generated_at_ms = generated_at_ms;
            build.provenance = provenance;
            build
        })
        .map_err(CollectorAdapterError::MissingComponents)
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
                    assessment_state: crate::strategy::ExecutionAssessmentState::InsufficientEvidence,
                    assessment_unknown_components: Vec::new(),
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
                field_path: (*name).into(), slot: None,
            }).collect(),
        }
    }



    fn with_valid_manifest(raw: &[u8]) -> String {
        let root = JsonParser::new(raw).parse().unwrap();
        let components = root.get("components").unwrap();
        let mut canonical = String::new();
        canonical_json(components, &mut canonical);
        let digest = crate::paper_ledger_client::sha256_hex(canonical.as_bytes());
        let component_map = components.as_object().unwrap();
        let statuses = component_map.iter().map(|(name, component)| {
            let status = component.get("status").and_then(JsonValue::as_str).unwrap_or("missing");
            let mut key = String::new();
            canonical_json(&JsonValue::String(name.clone()), &mut key);
            let mut value = String::new();
            canonical_json(&JsonValue::String(status.to_owned()), &mut value);
            format!("{key}:{value}")
        }).collect::<Vec<_>>().join(",");
        let missing = component_map.iter().filter_map(|(name, component)| {
            let status = component.get("status").and_then(JsonValue::as_str).unwrap_or("missing");
            if status == "available" { None } else {
                let mut value = String::new();
                canonical_json(&JsonValue::String(name.clone()), &mut value);
                Some(value)
            }
        }).collect::<Vec<_>>().join(",");
        let prefix = format!(
            r#""contract_id":"pumppilot.strategy-input.v1","evidence_digest":"{digest}","component_statuses":{{{statuses}}},"missing_components":[{missing}],"#
        );
        let source = std::str::from_utf8(raw).unwrap();
        source.replacen(r#""components":"#, &format!("{prefix}\"components\":"), 1)
    }

    #[test]
    fn decodes_reconciled_account_risk_and_unproven_bootstrap_cohort() {
        let raw = br#"{
          "schema_version":1,
          "mint":"11111111111111111111111111111111",
          "generated_at_ms":10000,
          "components":{
            "token_snapshot":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_snapshot","data":null},
            "onchain_graph":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"onchain_graph","data":null},
            "launch_behaviour":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"launch_behaviour","data":null},
            "token_control_and_ownership_risk":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_control_and_ownership_risk","data":null},
            "ohlcv_history":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"ohlcv_history","data":null},
            "execution_readiness":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"execution_readiness","data":null},
            "account_risk_snapshot":{"status":"available","source":"postgresql_reconciled_paper_fill_ledger","observed_at_ms":9990,"field_path":"account_risk_snapshot","data":{
              "equity_sol":"10","risk_fraction":"0.005","stop_distance_fraction":"0.15",
              "max_position_sol":"1","current_exposure_sol":"0","max_exposure_sol":"6",
              "daily_loss_fraction":"0"
            }},
            "strategy_cohort":{"status":"available","source":"postgresql_reconciled_paper_edge_outcomes","observed_at_ms":9990,"field_path":"strategy_cohort","data":{
              "cohort":"unproven","closed_trades":0,"net_pnl_sol":"0",
              "profit_factor":null,"active_30d_periods":0,"positive_30d_periods":0
            }}
          }
        }"#;
        let manifested = with_valid_manifest(raw);
        let decoded = decode_collector_strategy_input_json(
            manifested.as_bytes(), "11111111111111111111111111111111",
        ).unwrap();
        let risk = decoded.parts.account.unwrap();
        assert_eq!(risk.equity_sol, 10.0);
        assert_eq!(risk.risk_fraction, 0.005);
        assert_eq!(risk.stop_distance_fraction, 0.15);
        assert_eq!(risk.max_exposure_sol, 6.0);
        assert_eq!(decoded.parts.strategy_cohort, Some(crate::behavior::TraderCohort::Unproven));

        let partial_raw = String::from_utf8_lossy(raw).replace(
            "\"account_risk_snapshot\":{\"status\":\"available\"",
            "\"account_risk_snapshot\":{\"status\":\"partial\""
        );
        let partial_manifest = with_valid_manifest(partial_raw.as_bytes());
        let partial = decode_collector_strategy_input_json(
            partial_manifest.as_bytes(), "11111111111111111111111111111111",
        ).unwrap();
        assert!(partial.parts.account.is_none());
    }

    #[test]
    fn rejects_tampered_strategy_input_manifest_digest() {
        let raw = br#"{"schema_version":1,"mint":"11111111111111111111111111111111","generated_at_ms":10000,"components":{"token_snapshot":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_snapshot","data":null}}}"#;
        let mut manifested = with_valid_manifest(raw);
        manifested = manifested.replace(r#""status":"missing""#, r#""status":"partial""#);
        assert_eq!(
            decode_collector_strategy_input_json(manifested.as_bytes(), "11111111111111111111111111111111").unwrap_err(),
            CollectorAdapterError::InvalidEvidenceManifest
        );
    }

    #[test]
    fn json_decoder_preserves_missing_components_and_maps_only_safe_units() {
        let json = br#"{
          "schema_version":1,
          "mint":"11111111111111111111111111111111",
          "generated_at_ms":10000,
          "components":{
            "token_snapshot":{"status":"partial","source":"dexscreener","observed_at_ms":9990,"field_path":"token_snapshot","data":{"age_seconds":30,"source_lag_ms":10,"liquidity_usd":"1000","volume_m5_usd":"20","liquidity_sol":"12.5","market_cap_sol":"340.0","buy_sell_ratio":"1.4","mint_authority_active":null}},
            "onchain_graph":{"status":"partial","source":"wallet_graph","observed_at_ms":9990,"field_path":"onchain_graph","data":{"edge_count":3,"connected_wallets":2,"event_count":4,"evidence_count":4,"provider_confirmed_evidence_count":2,"provider_agreement_coverage_pct":50.0,"relation_types":2,"latest_event_age_ms":10}},
            "ohlcv_history":{"status":"partial","source":"collector_ohlcv_candles","observed_at_ms":9990,"field_path":"ohlcv_history","data":{"timeframe_seconds":60,"candles":[{"opened_at_ms":9990,"open":"1.0","high":"1.2","low":"0.9","close":"1.1","volume":"5"}]}},
            "launch_behaviour":{"status":"partial","source":"launch","observed_at_ms":9990,"field_path":"launch_behaviour","data":{"created_at_ms":9000,"checkpoint":{"unique_buyers":14,"top10_holder_pct":"55","sell_depth_to_position_ratio":"2.2","sell_quote_available":true}}},
            "token_control_and_ownership_risk":{"status":"partial","source":"mint_authority_quorum","observed_at_ms":9990,"field_path":"token_control_and_ownership_risk","data":{"mint_authority_active":false,"freeze_authority_active":false}},
            "execution_readiness":{"status":"partial","source":"jupiter_swap_v2_order","observed_at_ms":9990,"field_path":"execution_readiness","data":{"quote_provider":"jupiter","quote_age_ms":2000,"buy_price_impact_pct":"1.2","sell_price_impact_pct":"2.1","quote_only":true,"transaction_built":false,"simulated":false,"network_fees_complete":true,"transfer_fee_complete":false,"execution_ready":false}},
            "account_risk_snapshot":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"account_risk_snapshot","data":null}
          }
        }"#;
        let manifested = with_valid_manifest(json);
        let decoded = decode_collector_strategy_input_json(manifested.as_bytes(), "11111111111111111111111111111111").unwrap();
        let snapshot = decoded.parts.snapshot.unwrap();
        assert_eq!(snapshot.liquidity_sol, Some(12.5));
        assert_eq!(snapshot.market_cap_sol, Some(340.0));
        assert_eq!(snapshot.buy_sell_ratio, Some(1.4));
        assert_eq!(snapshot.volume_5m_sol, None, "USD volume is never converted into SOL without an FX source");
        assert_eq!(decoded.parts.onchain_graph.unwrap().edge_count, 3);
        assert!(decoded.parts.candles.is_none(), "partial OHLCV must not enter StrategyInput");
        let behaviour = decoded.parts.behaviour.expect("partial launch data is typed, not discarded");
        assert!(behaviour.feed_gap_detected, "unknown feed integrity must block review");
        assert_eq!(behaviour.age_seconds, 1);
        assert_eq!(behaviour.unique_buyers_5m, Some(14));
        assert_eq!(behaviour.top10_holder_pct, Some(55.0));
        assert!(behaviour.organic_buyers_30s.is_none(), "absent buyer breadth is not defaulted");
        let rugpull = decoded.parts.rugpull.expect("observed token controls are typed");
        assert_eq!(rugpull.controls.mint_authority_active, Some(false));
        assert_eq!(rugpull.controls.freeze_authority_active, Some(false));
        assert!(rugpull.controls.permanent_delegate.is_none(), "unobserved Token-2022 controls remain unknown");
        assert_eq!(rugpull.ownership.top10_holder_pct, Some(55.0));
        assert!(rugpull.ownership.creator_sold_supply_pct_60s.is_none());
        assert_eq!(rugpull.market.sell_quote_available, Some(true));
        assert!(rugpull.market.liquidity_60s_ago_quote.is_none());
        let execution = decoded.parts.execution.expect("route quote is preserved as typed partial execution evidence");
        assert_eq!(execution.provider_count, 1);
        assert_eq!(execution.matching_provider_count, 0);
        assert!(execution.slot_gap_detected, "single quote cannot establish independent provider continuity");
        assert!(execution.sell_quote_fresh);
        assert_eq!(execution.sell_quote_age_ms, Some(2_000));
        assert_eq!(execution.estimated_entry_impact_pct, Some(1.2));
        assert_eq!(execution.estimated_exit_impact_pct, Some(2.1));
        assert!(execution.sell_depth_to_position_ratio.is_none());
        assert!(execution.round_trip_cost_fraction.is_none());
        assert!(decoded.parts.account.is_none());
        assert!(quorum_blocks(&execution), "absent quorum stays below the unchanged 2-provider, 100% coverage gate");
    }

    fn quorum_blocks(execution: &crate::strategy::ExecutionReadiness) -> bool {
        execution.provider_count < 2
            || execution.matching_provider_count < 2
            || execution.mismatched_provider_count != 0
            || execution.provider_agreement_coverage_pct != Some(100.0)
            || execution.slot_gap_detected
    }

    fn decode_execution(execution_data: &str) -> crate::strategy::ExecutionReadiness {
        let json = format!(r#"{{
          "schema_version":1,
          "mint":"11111111111111111111111111111111",
          "generated_at_ms":10000,
          "components":{{
            "token_snapshot":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_snapshot","data":null}},
            "onchain_graph":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"onchain_graph","data":null}},
            "ohlcv_history":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"ohlcv_history","data":null}},
            "launch_behaviour":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"launch_behaviour","data":null}},
            "token_control_and_ownership_risk":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_control_and_ownership_risk","data":null}},
            "execution_readiness":{{"status":"partial","source":"jupiter_swap_v2_order","observed_at_ms":9990,"field_path":"execution_readiness","data":{execution_data}}},
            "account_risk_snapshot":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"account_risk_snapshot","data":null}}
          }}
        }}"#);
        let manifested = with_valid_manifest(json.as_bytes());
        decode_collector_strategy_input_json(manifested.as_bytes(), "11111111111111111111111111111111")
            .unwrap().parts.execution.unwrap()
    }

    #[test]
    fn json_decoder_accepts_emitted_quorum_cost_and_edge_buffer() {
        // Payload shaped exactly like the collector's execution_data after
        // Fix #1: quorum + measured cost + policy buffer. With a fixture
        // gross edge (the collector emits None until a cohort is calibrated),
        // the adapt gates for quorum and exit depth/costs both clear.
        let execution = decode_execution(r#"{
            "quote_provider":"jupiter","quote_age_ms":2000,
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":100,"slot_gap_detected":false,
            "sell_depth_to_position_ratio":3.0,
            "round_trip_cost_fraction":0.0206,
            "expected_gross_edge_fraction":0.05,
            "minimum_net_edge_fraction":0.01,
            "buy_price_impact_pct":"1.2","sell_price_impact_pct":"2.1"
        }"#);
        assert_eq!(execution.provider_count, 2);
        assert_eq!(execution.matching_provider_count, 2);
        assert_eq!(execution.mismatched_provider_count, 0);
        assert_eq!(execution.provider_agreement_coverage_pct, Some(100.0));
        assert!(!execution.slot_gap_detected);
        assert!(execution.sell_quote_fresh);
        assert_eq!(execution.sell_depth_to_position_ratio, Some(3.0));
        assert!((execution.round_trip_cost_fraction.unwrap() - 0.0206).abs() < 1e-9);
        assert_eq!(execution.expected_gross_edge_fraction, Some(0.05));
        assert_eq!(execution.minimum_net_edge_fraction, Some(0.01));
        assert!(!quorum_blocks(&execution));
        assert!(
            execution.sell_quote_age_ms.map(|age| age <= 3_000).unwrap_or(false)
                && execution.round_trip_cost_fraction.map(|v| v.is_finite() && v >= 0.0).unwrap_or(false)
                && execution.expected_gross_edge_fraction.map(|v| v.is_finite() && v > 0.0).unwrap_or(false)
                && execution.minimum_net_edge_fraction.map(|v| v.is_finite() && v >= 0.0).unwrap_or(false),
            "emitted quorum/cost/edge fields clear the adapt exit-depth/cost gate"
        );

        // What the collector actually emits today: gross edge is None by
        // design (uncalibrated, no closed cohort), so the exit-depth/cost
        // gate still fails even though quorum and measured cost now pass.
        let uncalibrated = decode_execution(r#"{
            "quote_provider":"jupiter","quote_age_ms":2000,
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":100,"slot_gap_detected":false,
            "sell_depth_to_position_ratio":3.0,
            "round_trip_cost_fraction":0.0206,
            "expected_gross_edge_fraction":null,
            "minimum_net_edge_fraction":0.01,
            "buy_price_impact_pct":"1.2","sell_price_impact_pct":"2.1"
        }"#);
        assert!(!quorum_blocks(&uncalibrated));
        assert_eq!(uncalibrated.round_trip_cost_fraction, Some(0.0206));
        assert_eq!(uncalibrated.expected_gross_edge_fraction, None);
        assert!(
            uncalibrated.expected_gross_edge_fraction
                .map(|v| v.is_finite() && v > 0.0).unwrap_or(true),
            "a missing gross edge still blocks the exit-depth/cost gate by design"
        );
    }

    #[test]
    fn json_decoder_propagates_real_provider_quorum_and_does_not_weaken_it() {
        let quorum = decode_execution(r#"{
            "quote_provider":"jupiter","quote_age_ms":2000,
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":"100","slot_gap_detected":false
        }"#);
        assert_eq!(quorum.provider_count, 2);
        assert_eq!(quorum.matching_provider_count, 2);
        assert_eq!(quorum.mismatched_provider_count, 0);
        assert_eq!(quorum.provider_agreement_coverage_pct, Some(100.0));
        assert!(!quorum.slot_gap_detected);
        assert!(!quorum_blocks(&quorum));

        let partial = decode_execution(r#"{
            "quote_provider":"jupiter","quote_age_ms":2000,
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":99.9,"slot_gap_detected":false
        }"#);
        assert_eq!(partial.provider_agreement_coverage_pct, Some(99.9));
        assert!(quorum_blocks(&partial), "99.9% coverage is propagated and still blocks");

        let disagreement = decode_execution(r#"{
            "quote_provider":"jupiter",
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":1,
            "provider_agreement_coverage_pct":100,"slot_gap_detected":false
        }"#);
        assert_eq!(disagreement.mismatched_provider_count, 1);
        assert!(quorum_blocks(&disagreement));

        let gap = decode_execution(r#"{
            "quote_provider":"jupiter",
            "provider_count":2,"matching_provider_count":2,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":100,"slot_gap_detected":true
        }"#);
        assert!(gap.slot_gap_detected);
        assert!(quorum_blocks(&gap));

        let single = decode_execution(r#"{
            "quote_provider":"jupiter",
            "provider_count":2,"matching_provider_count":1,"mismatched_provider_count":0,
            "provider_agreement_coverage_pct":100,"slot_gap_detected":false
        }"#);
        assert_eq!(single.matching_provider_count, 1);
        assert!(quorum_blocks(&single), "the two-provider requirement is unchanged");

        let untyped_gap = decode_execution(r#"{"quote_provider":"jupiter","slot_gap_detected":"false"}"#);
        assert!(untyped_gap.slot_gap_detected, "a non-boolean continuity flag stays fail-closed");
        assert_eq!(untyped_gap.matching_provider_count, 0);
        assert!(untyped_gap.provider_agreement_coverage_pct.is_none());
        assert!(quorum_blocks(&untyped_gap));

        let invalid_mismatch = decode_execution(
            r#"{"provider_count":2,"matching_provider_count":2,"mismatched_provider_count":"many","provider_agreement_coverage_pct":100,"slot_gap_detected":false}"#,
        );
        assert_eq!(invalid_mismatch.mismatched_provider_count, u8::MAX);
        assert!(quorum_blocks(&invalid_mismatch));
    }

    #[test]
    fn json_decoder_accepts_only_complete_single_provider_ohlcv() {
        let candles = (0..35).map(|i| format!(
            r#"{{"opened_at_ms":{},"open":"1.0","high":"1.2","low":"0.9","close":"1.1","volume":"5","provider":"provider-a","fetched_at_ms":3099000}}"#,
            1_000_000u64 + i * 60_000
        )).collect::<Vec<_>>().join(",");
        let json = format!(r#"{{
          "schema_version":1,"mint":"11111111111111111111111111111111","generated_at_ms":3100000,
          "components":{{
            "token_snapshot":{{"status":"partial","source":"dex","observed_at_ms":3099000,"field_path":"token_snapshot","data":{{"age_seconds":1,"source_lag_ms":10}}}},
            "onchain_graph":{{"status":"partial","source":"graph","observed_at_ms":3099000,"field_path":"onchain_graph","data":{{}}}},
            "ohlcv_history":{{"status":"available","source":"collector_ohlcv_candles","observed_at_ms":3099000,"field_path":"ohlcv_history","data":{{"timeframe_seconds":60,"provider_ids":["provider-a"],"provider_consistent":true,"candles":[{}]}}}},
            "launch_behaviour":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"launch_behaviour","data":null}},
            "token_control_and_ownership_risk":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_control_and_ownership_risk","data":null}},
            "execution_readiness":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"execution_readiness","data":null}},
            "account_risk_snapshot":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"account_risk_snapshot","data":null}}
          }}
        }}"#, candles);
        let manifested = with_valid_manifest(json.as_bytes());
        let decoded = decode_collector_strategy_input_json(manifested.as_bytes(), "11111111111111111111111111111111").unwrap();
        assert_eq!(decoded.parts.candles.unwrap().len(), 35);
    }

    #[test]
    fn json_decoder_downgrades_candle_provider_mismatch_without_discarding_envelope() {
        let candles = (0..35).map(|i| format!(
            r#"{{"opened_at_ms":{},"open":1,"high":1.2,"low":0.9,"close":1.1,"volume":5,"provider":"{}","fetched_at_ms":3099000}}"#,
            1_000_000u64 + i * 60_000,
            if i == 17 { "provider-b" } else { "provider-a" }
        )).collect::<Vec<_>>().join(",");
        let json = format!(r#"{{
          "schema_version":1,"mint":"11111111111111111111111111111111","generated_at_ms":3100000,
          "components":{{
            "token_snapshot":{{"status":"partial","source":"dex","observed_at_ms":3099000,"field_path":"token_snapshot","data":{{"age_seconds":1,"source_lag_ms":10}}}},
            "onchain_graph":{{"status":"partial","source":"graph","observed_at_ms":3099000,"field_path":"onchain_graph","data":{{}}}},
            "ohlcv_history":{{"status":"available","source":"collector_ohlcv_candles","observed_at_ms":3099000,"field_path":"ohlcv_history","data":{{"timeframe_seconds":60,"provider_ids":["provider-a"],"provider_consistent":true,"candles":[{}]}}}},
            "launch_behaviour":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"launch_behaviour","data":null}},
            "token_control_and_ownership_risk":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_control_and_ownership_risk","data":null}},
            "execution_readiness":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"execution_readiness","data":null}},
            "account_risk_snapshot":{{"status":"missing","source":null,"observed_at_ms":null,"field_path":"account_risk_snapshot","data":null}}
          }}
        }}"#, candles);
        let decoded = decode_collector_strategy_input_json(
            with_valid_manifest(json.as_bytes()).as_bytes(),
            "11111111111111111111111111111111",
        ).expect("invalid optional OHLCV must not discard the authenticated envelope");
        assert!(decoded.parts.candles.is_none());
        assert!(decoded.parts.snapshot.is_some());
    }

    #[test]
    fn json_decoder_downgrades_malformed_ohlcv_without_discarding_envelope() {
        let json = br#"{
          "schema_version":1,"mint":"11111111111111111111111111111111","generated_at_ms":10000,
          "components":{
            "token_snapshot":{"status":"partial","source":"dex","observed_at_ms":9990,"field_path":"token_snapshot","data":{"age_seconds":1,"source_lag_ms":10}},
            "onchain_graph":{"status":"partial","source":"graph","observed_at_ms":9990,"field_path":"onchain_graph","data":{}},
            "ohlcv_history":{"status":"available","source":"candles","observed_at_ms":9990,"field_path":"ohlcv_history","data":{"timeframe_seconds":60,"candles":[
              {"opened_at_ms":9000,"open":"1","high":"1.2","low":"0.9","close":"1.1","volume":"5"},
              {"opened_at_ms":15000,"open":"1","high":"1.2","low":"0.9","close":"1.1","volume":"5"}
            ]}},
            "launch_behaviour":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"launch_behaviour","data":null},
            "token_control_and_ownership_risk":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"token_control_and_ownership_risk","data":null},
            "execution_readiness":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"execution_readiness","data":null},
            "account_risk_snapshot":{"status":"missing","source":null,"observed_at_ms":null,"field_path":"account_risk_snapshot","data":null}
          }
        }"#;
        let decoded = decode_collector_strategy_input_json(
            with_valid_manifest(json).as_bytes(),
            "11111111111111111111111111111111",
        ).expect("gapped optional OHLCV must not discard the authenticated envelope");
        assert!(decoded.parts.candles.is_none());
        assert!(decoded.parts.snapshot.is_some());
    }

    #[test]
    fn json_parser_handles_escaped_unicode_surrogate_pairs() {
        let parsed = JsonParser::new(br#"{ "label":"launch-\uD83D\uDE80" }"#).parse().unwrap();
        assert_eq!(parsed.get("label").and_then(|v| v.as_str()), Some("launch-🚀"));
    }

    #[test]
    fn json_decoder_rejects_malformed_payload_and_wrong_mint() {
        assert_eq!(decode_collector_strategy_input_json(b"not-json", "11111111111111111111111111111111").unwrap_err(),
            CollectorAdapterError::InvalidJson);
        let payload = br#"{"schema_version":1,"mint":"22222222222222222222222222222222","generated_at_ms":10000,"components":{}}"#;
        assert_eq!(decode_collector_strategy_input_json(payload, "11111111111111111111111111111111").unwrap_err(),
            CollectorAdapterError::InvalidMint);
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
        data.generated_at_ms = 200_000;
        data.provenance[0].observed_at_ms = 1;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 200_000).unwrap_err(),
            CollectorAdapterError::StaleComponent("token_snapshot"));
    }

    #[test]
    fn missing_typed_parts_never_get_defaulted() {
        let mut data = envelope();
        data.parts.account = None;
        assert_eq!(adapt_collector_strategy_input(data, "11111111111111111111111111111111", 10_000).unwrap_err(),
            CollectorAdapterError::MissingComponents(vec![
                "account_risk_snapshot",
                "incomplete_launch_behaviour_fields",
                "incomplete_token_control_ownership_or_exit_risk_fields",
                "incomplete_execution_provider_quorum_and_slot_continuity",
                "incomplete_execution_exit_depth_and_all_in_costs",
            ]));
    }

    #[test]
    fn incomplete_observations_remain_watch_only() {
        let built = adapt_collector_strategy_input(envelope(), "11111111111111111111111111111111", 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"closed_trade_strategy_cohort"));
        let decision = built.evaluate();
        assert_eq!(decision.action, crate::strategy::EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
    }
}
