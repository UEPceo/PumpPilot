//! Strict, bounded JSON decoding for the authenticated paper-account recovery payload.
//! No third-party parser dependency; unknown fields are ignored after full syntax validation.
use std::collections::HashMap;
use crate::paper_execution::{PaperRecoverySnapshot, RecoveredPaperPosition};
use crate::market::Candle;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value { Object(HashMap<String, Value>), Array(Vec<Value>), String(String), Number(String), Bool(bool), Null }

pub(crate) struct Parser<'a> { input: &'a str, pos: usize, depth: usize, large: bool }

impl<'a> Parser<'a> {
    pub(crate) fn new(input: &'a str) -> Self { Self { input, pos: 0, depth: 0, large: false } }
    /// Parser for the versioned learner snapshot, whose dedup sets legitimately
    /// grow with closed-trade history. Same grammar, larger size budgets only.
    pub(crate) fn new_large(input: &'a str) -> Self { Self { input, pos: 0, depth: 0, large: true } }
    fn ws(&mut self) { while self.pos < self.input.len() && self.input.as_bytes()[self.pos].is_ascii_whitespace() { self.pos += 1; } }
    fn byte(&self) -> Option<u8> { self.input.as_bytes().get(self.pos).copied() }
    fn take(&mut self, expected: u8) -> Result<(), String> {
        self.ws();
        if self.byte() == Some(expected) { self.pos += 1; Ok(()) } else { Err("invalid_recovery_json_syntax".into()) }
    }
    fn string(&mut self) -> Result<String, String> {
        self.take(b'"')?;
        let mut out = String::new();
        loop {
            let b = self.byte().ok_or("unterminated_recovery_json_string")?;
            if b == b'"' { self.pos += 1; return Ok(out); }
            if b == b'\\' {
                self.pos += 1;
                let esc = self.byte().ok_or("invalid_recovery_json_escape")?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'), b'\\' => out.push('\\'), b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'), b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'), b'r' => out.push('\r'), b't' => out.push('\t'),
                    b'u' => {
                        if self.pos + 4 > self.input.len() { return Err("invalid_recovery_json_unicode".into()); }
                        let hex = &self.input[self.pos..self.pos + 4];
                        let code = u16::from_str_radix(hex, 16).map_err(|_| "invalid_recovery_json_unicode")?;
                        self.pos += 4;
                        let ch = char::from_u32(code as u32).ok_or("invalid_recovery_json_unicode")?;
                        if (0xD800..=0xDFFF).contains(&code) { return Err("unsupported_recovery_json_surrogate".into()); }
                        out.push(ch);
                    }
                    _ => return Err("invalid_recovery_json_escape".into()),
                }
            } else {
                if b < 0x20 { return Err("invalid_recovery_json_control_character".into()); }
                let tail = &self.input[self.pos..];
                let ch = tail.chars().next().ok_or("invalid_recovery_json_utf8")?;
                out.push(ch);
                self.pos += ch.len_utf8();
            }
            if out.len() > if self.large { 1_048_576 } else { 4096 } { return Err("recovery_json_string_too_long".into()); }
        }
    }
    fn value(&mut self) -> Result<Value, String> {
        self.ws();
        self.depth += 1;
        if self.depth > 32 { return Err("recovery_json_too_deep".into()); }
        let result = match self.byte().ok_or("empty_recovery_json")? {
            b'{' => {
                self.pos += 1;
                let mut map = HashMap::new();
                self.ws();
                if self.byte() == Some(b'}') { self.pos += 1; Value::Object(map) }
                else {
                    loop {
                        let key = self.string()?;
                        self.take(b':')?;
                        let value = self.value()?;
                        if map.insert(key, value).is_some() { return Err("duplicate_recovery_json_key".into()); }
                        self.ws();
                        match self.byte() {
                            Some(b',') => self.pos += 1,
                            Some(b'}') => { self.pos += 1; break; }
                            _ => return Err("invalid_recovery_json_object".into()),
                        }
                    }
                    Value::Object(map)
                }
            }
            b'[' => {
                self.pos += 1;
                let mut values = Vec::new();
                self.ws();
                if self.byte() == Some(b']') { self.pos += 1; Value::Array(values) }
                else {
                    loop {
                        let limit = if self.large { 1_000_000 } else { 20_000 };
                        if values.len() >= limit { return Err("too_many_recovery_json_items".into()); }
                        values.push(self.value()?);
                        self.ws();
                        match self.byte() {
                            Some(b',') => self.pos += 1,
                            Some(b']') => { self.pos += 1; break; }
                            _ => return Err("invalid_recovery_json_array".into()),
                        }
                    }
                    Value::Array(values)
                }
            }
            b'"' => Value::String(self.string()?),
            b't' if self.input[self.pos..].starts_with("true") => { self.pos += 4; Value::Bool(true) }
            b'f' if self.input[self.pos..].starts_with("false") => { self.pos += 5; Value::Bool(false) }
            b'n' if self.input[self.pos..].starts_with("null") => { self.pos += 4; Value::Null }
            b'-' | b'0'..=b'9' => {
                let start = self.pos;
                while matches!(self.byte(), Some(b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')) { self.pos += 1; }
                let raw = &self.input[start..self.pos];
                let number: f64 = raw.parse().map_err(|_| "invalid_recovery_json_number")?;
                if !number.is_finite() { return Err("non_finite_recovery_json_number".into()); }
                Value::Number(raw.to_string())
            }
            _ => return Err("invalid_recovery_json_value".into()),
        };
        self.depth -= 1;
        Ok(result)
    }
    pub(crate) fn finish(mut self) -> Result<Value, String> {
        let limit = if self.large { 10_485_760 } else { 1_048_576 };
        if self.input.len() > limit { return Err("recovery_json_too_large".into()); }
        let value = self.value()?;
        self.ws();
        if self.pos != self.input.len() { return Err("trailing_recovery_json_data".into()); }
        Ok(value)
    }
}

/// Parse any JSON value with the shared strict grammar (normal size budgets).
pub(crate) fn parse_json_value(input: &str) -> Result<Value, String> {
    Parser::new(input).finish()
}

/// Parse any JSON value with the snapshot size budgets (up to 10 MiB).
pub(crate) fn parse_json_value_large(input: &str) -> Result<Value, String> {
    Parser::new_large(input).finish()
}

/// Escape a string for embedding in a hand-built JSON document. The learner
/// snapshot is built without a serializer dependency, like every other
/// JSON payload in this crate.
pub(crate) fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Format a finite f64 so it round-trips exactly through the strict parser.
/// Rust's Display for f64 never emits scientific notation and is shortest-round-trip.
pub(crate) fn json_number(value: f64) -> Result<String, String> {
    if !value.is_finite() { return Err("non_finite_snapshot_number".into()); }
    Ok(value.to_string())
}

/// Read an integer-valued JSON number field, rejecting fractions and overflow.
pub(crate) fn integer_field(map: &HashMap<String, Value>, key: &str) -> Result<i64, String> {
    let value = number(map, key)?;
    if value.fract() != 0.0 || value < i64::MIN as f64 || value > i64::MAX as f64 {
        return Err(format!("recovery_field_not_integer:{key}"));
    }
    Ok(value as i64)
}

/// Strictly parse a JSON object using the recovery parser (no external dependency).
pub fn json_object_is_valid(input: &str) -> bool {
    matches!(Parser::new(input).finish(), Ok(Value::Object(_)))
}

pub(crate) fn object(value: &Value) -> Result<&HashMap<String, Value>, String> {
    if let Value::Object(v) = value { Ok(v) } else { Err("recovery_field_not_object".into()) }
}
pub(crate) fn array(value: &Value) -> Result<&[Value], String> {
    if let Value::Array(v) = value { Ok(v) } else { Err("recovery_field_not_array".into()) }
}
pub(crate) fn field<'a>(map: &'a HashMap<String, Value>, key: &str) -> Result<&'a Value, String> {
    map.get(key).ok_or_else(|| format!("recovery_field_missing:{key}"))
}
pub(crate) fn string(map: &HashMap<String, Value>, key: &str) -> Result<String, String> {
    if let Value::String(v) = field(map, key)? { Ok(v.clone()) } else { Err(format!("recovery_field_not_string:{key}")) }
}
pub(crate) fn boolean(map: &HashMap<String, Value>, key: &str) -> Result<bool, String> {
    if let Value::Bool(v) = field(map, key)? { Ok(*v) } else { Err(format!("recovery_field_not_boolean:{key}")) }
}
pub(crate) fn number(map: &HashMap<String, Value>, key: &str) -> Result<f64, String> {
    let raw = match field(map, key)? {
        Value::String(v) | Value::Number(v) => v,
        _ => return Err(format!("recovery_field_not_numeric:{key}")),
    };
    let value: f64 = raw.parse().map_err(|_| format!("recovery_field_invalid_number:{key}"))?;
    if !value.is_finite() { return Err(format!("recovery_field_non_finite:{key}")); }
    Ok(value)
}

/// Optional unsigned integer: a missing field or explicit `null` means the
/// position predates the bucket (legacy pooled fallback). A present value
/// must be plain digits in range; anything else fails the snapshot closed.
fn optional_exact_unsigned<T: std::str::FromStr>(map: &HashMap<String, Value>, key: &str) -> Result<Option<T>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) | Some(Value::Number(value)) => {
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(format!("recovery_field_invalid_integer:{key}"));
            }
            value.parse::<T>().map(Some)
                .map_err(|_| format!("recovery_field_integer_out_of_range:{key}"))
        }
        Some(_) => Err(format!("recovery_field_not_integer:{key}")),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LocalExecutionRoundTrip {
    pub idempotency_key: String,
    pub mint: String,
    pub decision_digest: String,
    pub strategy_input_envelope: String,
    pub buy_signature: String,
    pub sell_signature: String,
    pub round_trip: crate::paper_execution_evidence::ValidatedRoundTrip,
}

fn exact_unsigned<T: std::str::FromStr>(map: &HashMap<String, Value>, key: &str) -> Result<T, String> {
    let raw = match field(map, key)? {
        Value::String(value) | Value::Number(value) => value,
        _ => return Err(format!("local_execution_invalid_integer:{key}")),
    };
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("local_execution_invalid_integer:{key}"));
    }
    raw.parse::<T>().map_err(|_| format!("local_execution_integer_out_of_range:{key}"))
}

fn local_execution_report(
    wrapper: &HashMap<String, Value>,
) -> Result<crate::paper_execution_evidence::ValidatedExecutionEvidence, String> {
    use crate::paper_execution_evidence::{ExecutionEvidenceReport, ExecutionLeg, SimulationOrigin};
    let evidence = object(field(wrapper, "final_evidence")?)?;
    if string(wrapper, "status")? != "reconciled" {
        return Err("local_execution_not_reconciled".into());
    }
    if string(wrapper, "signature")? != string(evidence, "transaction_signature")? {
        return Err("local_execution_signature_mismatch".into());
    }
    if string(wrapper, "mint")? != string(evidence, "mint")?
        || string(wrapper, "quote_mint")? != string(evidence, "quote_mint")?
        || string(wrapper, "leg")? != string(evidence, "leg")? {
        return Err("local_execution_identity_mismatch".into());
    }
    if string(evidence, "origin")? != "local_validator_confirmed_execution"
        || string(evidence, "cluster")? != "localnet" {
        return Err("local_execution_origin_not_localnet".into());
    }
    let leg = match string(evidence, "leg")?.as_str() {
        "buy" => ExecutionLeg::Buy,
        "sell" => ExecutionLeg::Sell,
        _ => return Err("local_execution_leg_invalid".into()),
    };
    let report = ExecutionEvidenceReport {
        origin: SimulationOrigin::LocalValidatorConfirmedExecution,
        leg,
        mint: string(evidence, "mint")?,
        quote_mint: string(evidence, "quote_mint")?,
        quote_decimals: exact_unsigned(evidence, "quote_decimals")?,
        transaction_digest: string(evidence, "transaction_digest")?,
        pre_state_digest: string(evidence, "pre_state_digest")?,
        post_state_digest: string(evidence, "post_state_digest")?,
        observed_slot: exact_unsigned(evidence, "slot")?,
        simulated_slot: exact_unsigned(evidence, "simulation_slot")?,
        blockhash_valid: boolean(evidence, "blockhash_valid")?,
        transaction_built: boolean(evidence, "transaction_built")?,
        simulation_succeeded: boolean(evidence, "simulation_succeeded")?,
        exact_account_delta_verified: boolean(evidence, "exact_account_delta_verified")?,
        input_amount_raw: exact_unsigned(evidence, "input_amount_raw")?,
        output_amount_raw: exact_unsigned(evidence, "output_amount_raw")?,
        token_decimals: exact_unsigned(evidence, "token_decimals")?,
        token_program_verified: boolean(evidence, "token_program_verified")?,
        network_fees_lamports: exact_unsigned(evidence, "network_fee_lamports")?,
        priority_fees_lamports: exact_unsigned(evidence, "priority_fees_lamports")?,
        rent_lamports: exact_unsigned(evidence, "rent_lamports")?,
        jito_tip_lamports: exact_unsigned(evidence, "jito_tip_lamports")?,
        protocol_fees_lamports: exact_unsigned(evidence, "protocol_fees_lamports")?,
        creator_fees_lamports: exact_unsigned(evidence, "creator_fees_lamports")?,
        lp_fees_lamports: exact_unsigned(evidence, "lp_fees_lamports")?,
        block0_fees_lamports: exact_unsigned(evidence, "block0_fees_lamports")?,
        transfer_fee_raw: exact_unsigned(evidence, "transfer_fee_raw")?,
        quote_age_ms: exact_unsigned(evidence, "quote_age_ms")?,
        max_quote_age_ms: exact_unsigned(evidence, "max_quote_age_ms")?,
    };
    report.validate().map_err(|error| format!("local_execution_evidence_invalid:{error}"))
}

pub fn parse_local_execution_evidence_page(input: &str) -> Result<Vec<LocalExecutionRoundTrip>, String> {
    use crate::paper_execution_evidence::ValidatedRoundTrip;
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "source")? != "postgresql_reconciled_localnet_execution_journal"
        || string(root, "cluster")? != "localnet" {
        return Err("local_execution_journal_source_invalid".into());
    }
    #[derive(Default)]
    struct Pair {
        mint: Option<String>,
        decision_digest: Option<String>,
        strategy_input_envelope: Option<String>,
        buy_signature: Option<String>,
        sell_signature: Option<String>,
        buy: Option<crate::paper_execution_evidence::ValidatedExecutionEvidence>,
        sell: Option<crate::paper_execution_evidence::ValidatedExecutionEvidence>,
    }
    let mut pairs: HashMap<String, Pair> = HashMap::new();
    for value in array(field(root, "items")?)? {
        let row = object(value)?;
        let key = string(row, "idempotency_key")?;
        let (round_trip_id, leg) = if let Some(value) = key.strip_suffix(":buy") {
            (value.to_string(), "buy")
        } else if let Some(value) = key.strip_suffix(":sell") {
            (value.to_string(), "sell")
        } else {
            return Err("local_execution_idempotency_key_suffix_invalid".into());
        };
        if round_trip_id.len() < 16 || round_trip_id.len() > 123 {
            return Err("local_execution_round_trip_id_invalid".into());
        }
        let mint = string(row, "mint")?;
        let digest = string(row, "decision_digest")?;
        let strategy_input_envelope = string(row, "strategy_input_envelope")?;
        if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            || crate::paper_ledger_client::sha256_hex(strategy_input_envelope.as_bytes()) != digest {
            return Err("local_execution_decision_digest_invalid".into());
        }
        let signature = string(row, "signature")?;
        if signature.is_empty() || signature.len() > 90 {
            return Err("local_execution_signature_invalid".into());
        }
        let report = local_execution_report(row)?;
        let pair = pairs.entry(round_trip_id).or_default();
        if pair.mint.as_ref().map(|value| value != &mint).unwrap_or(false)
            || pair.decision_digest.as_ref().map(|value| value != &digest).unwrap_or(false)
            || pair.strategy_input_envelope.as_ref().map(|value| value != &strategy_input_envelope).unwrap_or(false) {
            return Err("local_execution_round_trip_identity_conflict".into());
        }
        pair.mint = Some(mint);
        pair.decision_digest = Some(digest);
        pair.strategy_input_envelope = Some(strategy_input_envelope);
        let (target, signature_target) = if leg == "buy" {
            (&mut pair.buy, &mut pair.buy_signature)
        } else {
            (&mut pair.sell, &mut pair.sell_signature)
        };
        if signature_target.replace(signature).is_some() {
            return Err("local_execution_duplicate_round_trip_signature".into());
        }
        if target.replace(report).is_some() {
            return Err("local_execution_duplicate_round_trip_leg".into());
        }
    }
    let mut result = Vec::new();
    for (idempotency_key, pair) in pairs {
        let (Some(buy), Some(sell), Some(mint), Some(decision_digest), Some(strategy_input_envelope),
             Some(buy_signature), Some(sell_signature)) =
            (pair.buy, pair.sell, pair.mint, pair.decision_digest, pair.strategy_input_envelope,
             pair.buy_signature, pair.sell_signature) else {
                continue;
            };
        if buy.report().mint != mint || sell.report().mint != mint
            || buy.report().quote_mint != sell.report().quote_mint {
            return Err("local_execution_round_trip_mint_or_quote_mismatch".into());
        }
        if buy_signature == sell_signature {
            return Err("local_execution_round_trip_signature_reused".into());
        }
        let round_trip = ValidatedRoundTrip::validate(buy, sell)
            .map_err(|error| format!("local_execution_round_trip_invalid:{error}"))?;
        result.push(LocalExecutionRoundTrip {
            idempotency_key, mint, decision_digest, strategy_input_envelope,
            buy_signature, sell_signature, round_trip,
        });
    }
    result.sort_by(|a,b| a.idempotency_key.cmp(&b.idempotency_key));
    Ok(result)
}

#[derive(Clone, Debug, PartialEq)]
pub struct PaperEdgeHistoryPage {
    pub outcomes: Vec<crate::edge_optimizer::ClosedTradeOutcome>,
    pub indicator_samples: Vec<crate::indicator_intelligence::IndicatorTrainingSample>,
    pub next_cursor: Option<u64>,
    pub has_more: bool,
}

/// Versioned durable learner snapshot envelope, as served by
/// `GET /internal/v1/paper/accounts/{account_id, manifest_digest: "a".repeat(64) }/learner-snapshot`.
/// `snapshot_json` is the opaque versioned runtime snapshot document
/// (see `AdaptiveNetEdgeRuntime::snapshot_json`); the envelope repeats
/// the resume cursor and the net-edge count so the client can cross-check
/// them against the document before trusting it.
#[derive(Clone, Debug, PartialEq)]
pub struct LearnerSnapshot {
    pub snapshot_json: String,
    pub last_edge_outcome_id: Option<u64>,
    pub recorded_count: usize,
}

pub fn parse_learner_snapshot(input: &str) -> Result<LearnerSnapshot, String> {
    let root = parse_json_value(input)?;
    let root = object(&root)?;
    if integer_field(root, "version")? != 1 {
        return Err("unsupported_learner_snapshot_version".into());
    }
    let snapshot_json = string(root, "snapshot_json")?;
    if snapshot_json.is_empty() || snapshot_json.len() > 10_485_760 {
        return Err("invalid_learner_snapshot_document".into());
    }
    // The document itself must be a JSON object; its inner schema is
    // validated by the runtime restore, which fails closed on any mismatch.
    if !matches!(parse_json_value_large(&snapshot_json), Ok(Value::Object(_))) {
        return Err("invalid_learner_snapshot_document".into());
    }
    let last_edge_outcome_id = match field(root, "last_edge_outcome_id")? {
        Value::Null => None,
        Value::Number(_) | Value::String(_) => {
            let cursor = integer_field(root, "last_edge_outcome_id")?;
            if cursor < 1 {
                return Err("invalid_learner_snapshot_cursor".into());
            }
            Some(cursor as u64)
        }
        _ => return Err("invalid_learner_snapshot_cursor".into()),
    };
    let recorded = integer_field(root, "recorded_count")?;
    if recorded < 0 {
        return Err("invalid_learner_snapshot_recorded_count".into());
    }
    Ok(LearnerSnapshot {
        snapshot_json,
        last_edge_outcome_id,
        recorded_count: recorded as usize,
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct MarketContextSnapshot {
    pub feed_healthy: bool,
    pub market_data_fresh: bool,
    pub price_change_pct: Option<f64>,
    pub liquidity_drop_pct: Option<f64>,
    pub onchain_evidence_fresh: bool,
    pub onchain_event_count_5m: u32,
    pub onchain_unique_buyers_30s: u32,
    pub onchain_unique_sellers_30s: u32,
    pub onchain_buyer_change_pct: Option<f64>,
    pub onchain_creator_sold_60s: Option<bool>,
    pub onchain_provider_agreement_coverage_pct: Option<f64>,
    pub onchain_net_flow_ratio_pct: Option<f64>,
    pub onchain_top_wallet_share_pct: Option<f64>,
    pub graph_edge_count: u64,
    pub graph_connected_wallets: u64,
    pub graph_event_count: u64,
    pub graph_evidence_count: u64,
    pub graph_provider_confirmed_evidence_count: u64,
    pub graph_provider_agreement_coverage_pct: Option<f64>,
    pub graph_relation_types: u64,
    pub graph_latest_event_age_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JupiterRoundTripQuote {
    pub quote_id: u64,
    pub mint: String,
    pub age_ms: u64,
    pub quote_size_lamports: u64,
    pub buy_input_raw: u64,
    pub buy_output_raw: u128,
    pub sell_input_raw: u128,
    pub sell_output_lamports: u64,
    pub buy_router: String,
    pub sell_router: String,
    pub buy_price_impact_pct: f64,
    pub sell_price_impact_pct: f64,
    pub network_fees_complete: bool,
    pub transfer_fee_complete: bool,
    pub quote_only: bool,
    pub transaction_built: bool,
    pub simulated: bool,
    pub execution_ready: bool,
    pub indicative_only: bool,
    pub token_decimals: Option<u8>,
    pub token_decimals_verified: bool,
    pub buy_signature_fee_lamports: Option<u64>,
    pub buy_priority_fee_lamports: Option<u64>,
    pub buy_rent_fee_lamports: Option<u64>,
    pub sell_signature_fee_lamports: Option<u64>,
    pub sell_priority_fee_lamports: Option<u64>,
    pub sell_rent_fee_lamports: Option<u64>,
    /// Explicit Jito tip per leg. `Some(0)` is a declared no-bundle policy
    /// (PAPER does not route Jito bundles); `None` on both legs is a legacy
    /// producer that has not declared a tip policy yet and is governed by
    /// `network_fees_complete` as before -- never silently read as zero.
    /// Exactly one leg present is asymmetric evidence and fails closed.
    pub buy_jito_tip_lamports: Option<u64>,
    pub sell_jito_tip_lamports: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JupiterPositionExitQuote {
    pub mint: String,
    pub token_amount_raw: u128,
    pub token_decimals: u8,
    pub out_amount_lamports: u64,
    pub age_ms: u64,
    pub price_impact_pct: f64,
    pub signature_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_fee_lamports: u64,
    /// Explicit route tip cost; None means the Jito/non-Jito transport cost is unknown.
    pub jito_tip_lamports: Option<u64>,
    pub network_fees_complete: bool,
    pub transfer_fee_complete: bool,
    pub quote_only: bool,
    pub transaction_built: bool,
    pub simulated: bool,
    pub execution_ready: bool,
    pub indicative_only: bool,
}

/// Fresh decision-boundary bonding-curve round trip (venue counterpart
/// of `JupiterRoundTripQuote` for pre-graduation mints Jupiter cannot
/// route). Produced by the collector's dual-RPC curve producer and
/// persisted before responding; quote-only, never execution_ready.
#[derive(Clone, Debug, PartialEq)]
pub struct CurveRoundTripQuote {
    pub quote_id: u64,
    pub mint: String,
    pub curve_address: String,
    pub slot: u64,
    pub age_ms: u64,
    /// Wall-clock observation time; daemon recomputes honest age
    /// from it instead of trusting age_ms at DB-read time.
    pub observed_at_ms: Option<u64>,
    pub quote_size_lamports: u64,
    pub sell_output_lamports: u64,
    pub sell_price_impact_pct: f64,
    /// Complete execution tuple from the same reserves (2026-12-19);
    /// None when the producer could not prove the field.
    pub buy_price_impact_pct: Option<f64>,
    pub round_trip_cost_fraction: Option<f64>,
    pub sell_depth_to_position_ratio: Option<f64>,
    pub network_fees_complete: bool,
    pub transfer_fee_complete: bool,
    pub quote_only: bool,
    pub transaction_built: bool,
    pub simulated: bool,
    pub execution_ready: bool,
    pub indicative_only: bool,
}

/// A route quote is not an executable PAPER exit. This stays false for the
/// current quote-only adapter and becomes true only for a built, simulated route.
pub fn paper_exit_quote_execution_ready(quote: &JupiterPositionExitQuote) -> bool {
    !quote.quote_only && quote.execution_ready
}

/// Total explicit network cost of a Jupiter round trip, or `None` when any
/// component is unknown. Signature/priority/rent must be present on both
/// legs and the producer must flag `network_fees_complete`. A declared Jito
/// tip (including an explicit zero for the no-bundle PAPER policy) is
/// charged; a tip declared on only one leg is incomplete evidence. Both
/// legs absent keeps the legacy producer behaviour documented on
/// `JupiterRoundTripQuote`: the producer flag governs, no zero is invented.
fn jupiter_round_trip_fee_lamports(quote: &JupiterRoundTripQuote) -> Option<u128> {
    if !quote.network_fees_complete {
        return None;
    }
    let fees = [
        quote.buy_signature_fee_lamports, quote.buy_priority_fee_lamports,
        quote.buy_rent_fee_lamports, quote.sell_signature_fee_lamports,
        quote.sell_priority_fee_lamports, quote.sell_rent_fee_lamports,
    ];
    if fees.iter().any(Option::is_none) {
        return None;
    }
    let mut total: u128 = fees.iter().map(|value| value.unwrap() as u128).sum();
    match (quote.buy_jito_tip_lamports, quote.sell_jito_tip_lamports) {
        (Some(buy_tip), Some(sell_tip)) => total += buy_tip as u128 + sell_tip as u128,
        (None, None) => {}
        _ => return None,
    }
    Some(total)
}

/// Fee fraction of an exact-quantity PAPER exit quote: signature, priority,
/// rent and the declared Jito tip over the quoted proceeds net of the
/// 50 bps execution-variance reserve. `None` when the tip is undeclared --
/// an unknown transport cost is never treated as zero. Partial exits must
/// use this too: their quote is for the partial quantity, so the full
/// per-transaction tip belongs in the partial fee fraction.
pub fn paper_exit_quote_fee_fraction(quote: &JupiterPositionExitQuote) -> Option<f64> {
    let tip = quote.jito_tip_lamports?;
    if quote.out_amount_lamports == 0 {
        return None;
    }
    let fees = quote.signature_fee_lamports as u128
        + quote.priority_fee_lamports as u128
        + quote.rent_fee_lamports as u128
        + tip as u128;
    let fraction = fees as f64 / (quote.out_amount_lamports as f64 * (1.0 - 0.005));
    if fraction.is_finite() && fraction >= 0.0 { Some(fraction) } else { None }
}

#[derive(Clone, Debug, PartialEq)]
pub struct JupiterRoundTripAssessment {
    pub route_return_pct: f64,
    pub stressed_net_return_pct: Option<f64>,
    /// Live/executable entry readiness. Quote-only observations never satisfy this.
    pub entry_eligible: bool,
    /// Separate permission to model a PAPER fill from a validated execution simulation.
    /// Indicative route quotes alone never satisfy this gate.
    pub paper_simulation_eligible: bool,
    pub reasons: Vec<&'static str>,
}

pub fn assess_jupiter_round_trip_quote(
    quote: &JupiterRoundTripQuote,
) -> Result<JupiterRoundTripAssessment, String> {
    if quote.mint.len() < 32 || quote.mint.len() > 44
        || quote.quote_size_lamports == 0
        || quote.buy_input_raw != quote.quote_size_lamports
        || quote.buy_output_raw == 0
        || quote.sell_input_raw != quote.buy_output_raw
        || quote.sell_output_lamports == 0
        || quote.buy_router.trim().is_empty() || quote.sell_router.trim().is_empty()
        || !quote.buy_price_impact_pct.is_finite()
        || !quote.sell_price_impact_pct.is_finite()
        || quote.buy_price_impact_pct.abs() > 100.0
        || quote.sell_price_impact_pct.abs() > 100.0 {
        return Err("invalid_jupiter_round_trip_quote".into());
    }
    let route_return_pct =
        (quote.sell_output_lamports as f64 / quote.buy_input_raw as f64 - 1.0) * 100.0;
    if !route_return_pct.is_finite() {
        return Err("invalid_jupiter_round_trip_return".into());
    }
    let fee_lamports_total = jupiter_round_trip_fee_lamports(quote);
    let fees_complete = fee_lamports_total.is_some();
    let mut reasons = Vec::new();
    if quote.age_ms > 20_000 { reasons.push("quote_stale"); }
    if !quote.token_decimals_verified || quote.token_decimals.is_none() {
        reasons.push("token_decimals_unverified");
    }
    if !fees_complete { reasons.push("network_fees_incomplete"); }
    if !quote.transfer_fee_complete { reasons.push("transfer_fee_incomplete"); }
    if quote.quote_only { reasons.push("quote_is_indicative_only"); }
    if !quote.transaction_built { reasons.push("transaction_not_built"); }
    if !quote.simulated { reasons.push("transaction_not_simulated"); }
    if !quote.execution_ready { reasons.push("execution_readiness_not_proven"); }
    if quote.buy_price_impact_pct.abs() > 2.0 || quote.sell_price_impact_pct.abs() > 2.0 {
        reasons.push("route_impact_exceeds_limit");
    }
    let stressed_net_return_pct = if let Some(fee_lamports) = fee_lamports_total {
        let fee_drag = fee_lamports as f64 / quote.buy_input_raw as f64 * 100.0;
        Some(route_return_pct - fee_drag - 1.0
            - quote.buy_price_impact_pct.abs() - quote.sell_price_impact_pct.abs())
    } else { None };
    if stressed_net_return_pct.is_some_and(|value| value <= 0.0) {
        reasons.push("stressed_net_edge_non_positive");
    }
    // This quote contract is observational. A separate, validated execution model
    // is required before any quote may authorize a PAPER fill.
    // A route quote, even with complete fee metadata, is not a fill model.
    // Until a separately validated transaction-build + simulation adapter exists,
    // do not let indicative Jupiter quotes create PAPER positions.
    let paper_simulation_eligible = quote.age_ms <= 3_000
        && quote.token_decimals_verified
        && quote.token_decimals.is_some()
        && fees_complete
        && quote.transfer_fee_complete
        && !quote.quote_only
        && !quote.indicative_only
        && quote.transaction_built
        && quote.simulated
        && quote.execution_ready
        && quote.buy_price_impact_pct.abs() <= 2.0
        && quote.sell_price_impact_pct.abs() <= 2.0
        && stressed_net_return_pct.is_some_and(|value| value > 0.0);
    if !paper_simulation_eligible {
        reasons.push("validated_paper_execution_model_unavailable");
    }
    // PAPER simulation readiness is separate from LIVE execution authorization.
    // The signer/broadcast path is not implemented, so this must remain false.
    let entry_eligible = false;
    Ok(JupiterRoundTripAssessment {
        route_return_pct, stressed_net_return_pct, entry_eligible,
        paper_simulation_eligible, reasons,
    })
}

/// 50 bps adverse fill reserve on each leg. The quoted route already includes
/// its own price impact, so this reserve is not a second impact charge.
pub const PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG: u16 = 50;

/// A collector PumpSwap quote is a poller snapshot, refreshed at most once
/// per PumpSwap quote cycle (180 s default), not a fresh decision-boundary
/// quote. Route identity and the PumpSwap economics model both accept it up
/// to one full refresh cycle old; the 1,500 ms sell-quote rugpull gate still
/// measures the fresh Jupiter decision-boundary quote.
pub const MAX_PUMPSWAP_ROUTE_QUOTE_AGE_MS: u64 = 120_000;

/// All-in round-trip cost ceiling used by strategy entry. Tighter than the
/// allocator's [`crate::portfolio_allocator::MAX_FEE_DRAG`] gross-PnL ceiling,
/// and both must hold before a measured quote can authorize a PAPER model fill.
const MAX_STRATEGY_ROUND_TRIP_COST_FRACTION: f64 = 0.20;

/// Conservative PAPER-only model for a fresh indicative Jupiter quote pair.
/// The buy-then-sell quote is a measured cost, not a required profit.
/// This is a deterministic stress model, not an RPC transaction simulation or LIVE permission.
#[derive(Clone, Debug, PartialEq)]
pub struct JupiterPaperQuoteModelAssessment {
    pub route_return_pct: f64,
    /// Route loss, explicit network fees and the two-leg slippage reserve,
    /// as a fraction of the quoted buy notional. A positive instantaneous
    /// route return is not credited as negative cost.
    pub round_trip_cost_fraction: Option<f64>,
    /// Observational quote return after fees and the slippage reserve.
    /// A realistic round trip is negative here. Eligibility does not require it to be positive.
    pub stressed_net_return_pct: Option<f64>,
    pub slippage_reserve_bps_per_leg: u16,
    pub paper_model_eligible: bool,
    pub reasons: Vec<&'static str>,
}

/// Shared round-trip cost ceiling: finite, within the strategy's 20%
/// ceiling and the allocator's fee-drag ceiling. The quote-model
/// assessments and the daemon's resized-cost check judge the same bound;
/// PAPER calibration mode (D1) admits a measured cost only inside it.
pub fn paper_round_trip_cost_is_admissible(cost: f64) -> bool {
    cost.is_finite()
        && (0.0..=crate::portfolio_allocator::MAX_FEE_DRAG).contains(&cost)
        && (0.0..=MAX_STRATEGY_ROUND_TRIP_COST_FRACTION).contains(&cost)
}

/// Expected gross edge must clear the measured round-trip cost plus the
/// existing minimum-net-edge buffer. Missing, stale, or oversized costs fail closed.
pub fn paper_round_trip_cost_admits_entry(
    cost: f64,
    expected_gross_edge_fraction: f64,
    minimum_net_edge_fraction: f64,
) -> bool {
    paper_round_trip_cost_is_admissible(cost)
        && crate::cost_model::net_edge_clears(
            expected_gross_edge_fraction,
            cost,
            minimum_net_edge_fraction,
        )
}

/// Measured all-in cost of one indicative round trip, as a fraction of `notional_lamports`.
/// Fixed network fees are normalized by the notional actually modeled, so a smaller
/// fill is a larger cost fraction. Returns None when the quote cannot be measured.
pub fn jupiter_round_trip_cost_fraction(
    quote: &JupiterRoundTripQuote,
    notional_lamports: f64,
) -> Option<f64> {
    if !notional_lamports.is_finite() || notional_lamports <= 0.0
        || quote.buy_input_raw == 0
        || quote.sell_output_lamports == 0
        || !quote.network_fees_complete {
        return None;
    }
    let fee_lamports = jupiter_round_trip_fee_lamports(quote)?;
    let fee_fraction = fee_lamports as f64 / notional_lamports;
    // Do not credit an instantaneous route gain. A real round trip is a cost.
    let route_loss_fraction = (1.0 - quote.sell_output_lamports as f64 / quote.buy_input_raw as f64)
        .max(0.0);
    let slippage_fraction = (PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG as f64) * 2.0 / 10_000.0;
    let cost = route_loss_fraction + fee_fraction + slippage_fraction;
    if cost.is_finite() && cost >= 0.0 { Some(cost) } else { None }
}

/// Missing quote, stale quote, unmeasured cost, cost above the existing ceilings,
/// or non-positive expected net edge all return false.
pub fn jupiter_round_trip_quote_model_eligible(
    quote: Option<&JupiterRoundTripQuote>,
    expected_gross_edge_fraction: Option<f64>,
    minimum_net_edge_fraction: Option<f64>,
    calibration_mode_allowed: bool,
) -> bool {
    quote.and_then(|quote| assess_jupiter_round_trip_quote_model(
        quote, expected_gross_edge_fraction, minimum_net_edge_fraction,
        calibration_mode_allowed,
    ).ok()).is_some_and(|model| model.paper_model_eligible)
}

pub fn assess_jupiter_round_trip_quote_model(
    quote: &JupiterRoundTripQuote,
    expected_gross_edge_fraction: Option<f64>,
    minimum_net_edge_fraction: Option<f64>,
    calibration_mode_allowed: bool,
) -> Result<JupiterPaperQuoteModelAssessment, String> {
    if quote.mint.len() < 32 || quote.mint.len() > 44
        || quote.quote_size_lamports == 0
        || quote.buy_input_raw != quote.quote_size_lamports
        || quote.buy_output_raw == 0
        || quote.sell_input_raw != quote.buy_output_raw
        || quote.sell_output_lamports == 0
        || quote.buy_router.trim().is_empty() || quote.sell_router.trim().is_empty()
        || !quote.buy_price_impact_pct.is_finite()
        || !quote.sell_price_impact_pct.is_finite()
        || quote.buy_price_impact_pct.abs() > 100.0
        || quote.sell_price_impact_pct.abs() > 100.0 {
        return Err("invalid_jupiter_round_trip_quote".into());
    }
    let route_return_pct =
        (quote.sell_output_lamports as f64 / quote.buy_input_raw as f64 - 1.0) * 100.0;
    if !route_return_pct.is_finite() {
        return Err("invalid_jupiter_round_trip_return".into());
    }
    let fee_lamports_total = jupiter_round_trip_fee_lamports(quote);
    let fees_complete = fee_lamports_total.is_some();
    let mut reasons = Vec::new();
    if quote.age_ms > 3_000 { reasons.push("quote_stale"); }
    if !quote.token_decimals_verified || quote.token_decimals.is_none()
        || quote.token_decimals.is_some_and(|decimals| decimals > 18) {
        reasons.push("token_decimals_unverified");
    }
    if !fees_complete { reasons.push("network_fees_incomplete"); }
    if !quote.transfer_fee_complete { reasons.push("transfer_fee_incomplete"); }
    // This model accepts only the expected read-only quote contract. It never
    // relabels a built or simulated transaction as an indicative model.
    if !quote.quote_only || quote.transaction_built || quote.simulated
        || quote.execution_ready || !quote.indicative_only {
        reasons.push("quote_model_source_contract_mismatch");
    }
    if quote.buy_price_impact_pct.abs() > 2.0 || quote.sell_price_impact_pct.abs() > 2.0 {
        reasons.push("route_impact_exceeds_limit");
    }
    // Jupiter's quoted outputs already include route price impact and route fees.
    // Charge explicit network fees once, then add a separate 50 bps adverse
    // fill reserve to each leg. Never subtract reported price impact a second time.
    // The reserve is 1.0 percentage point in total (50 bps on each leg).
    let stressed_net_return_pct = if let Some(fee_lamports) = fee_lamports_total {
        let fee_drag = fee_lamports as f64 / quote.buy_input_raw as f64 * 100.0;
        Some(route_return_pct - fee_drag - 1.0)
    } else { None };
    let round_trip_cost_fraction = jupiter_round_trip_cost_fraction(
        quote, quote.buy_input_raw as f64,
    );
    match (round_trip_cost_fraction, expected_gross_edge_fraction, minimum_net_edge_fraction) {
        (Some(cost), _, _) if !paper_round_trip_cost_is_admissible(cost) => {
            reasons.push("round_trip_cost_exceeds_limit");
        }
        (None, _, _) => {
            reasons.push("round_trip_cost_unmeasured");
        }
        (Some(_), None, _) | (Some(_), _, None) => {
            // Calibration mode (D1): only a missing expected edge is
            // excused, and only when the mode allows it. A missing
            // minimum-net-edge floor still fails closed — the mode excuses
            // uncalibrated edge, not an unconfigured floor. No reason is
            // pushed for the excused case: a reason here would flip
            // eligibility for the wrong cause at the callers.
            if !(calibration_mode_allowed && expected_gross_edge_fraction.is_none()) {
                reasons.push("expected_net_edge_missing");
            }
        }
        (Some(cost), Some(gross), Some(buffer)) => {
            if !crate::cost_model::net_edge_clears(gross, cost, buffer) {
                reasons.push("expected_net_edge_not_positive");
            }
        }
    }
    let paper_model_eligible = reasons.is_empty();
    if !paper_model_eligible {
        reasons.push("conservative_quote_paper_model_gate_closed");
    }
    Ok(JupiterPaperQuoteModelAssessment {
        route_return_pct,
        round_trip_cost_fraction,
        stressed_net_return_pct,
        slippage_reserve_bps_per_leg: PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG,
        paper_model_eligible,
        reasons,
    })
}

/// Fee-aware PumpSwap round-trip quote, as persisted by the collector
/// (`collector/pumpswap_quotes.py: quote_pumpswap_round_trip`) and carried in
/// `pumpfun_pumpswap_quote.quote`. The buy leg is an exact-input
/// constant-product quote and the sell leg re-sells the whole received base
/// balance back into the same pool at post-buy reserves, so the sell leg
/// measures depth at the quoted size instead of assuming it. Amounts are raw
/// lamports / raw base units. Network, priority and Jito-tip costs are separate
/// components; every execution-cost component must be present before entry
/// eligibility. The slippage reserve is not a substitute for missing fees.
#[derive(Clone, Debug, PartialEq)]
pub struct PumpswapRoundTripQuote {
    pub quote_input_raw: u64,
    pub buy_base_gross_raw: u64,
    pub buy_transfer_fee_raw: u64,
    pub base_received_raw: u64,
    pub sell_transfer_fee_raw: u64,
    pub base_delivered_to_pool_raw: u64,
    pub sell_quote_gross_raw: u64,
    pub buy_protocol_fee_raw: u64,
    pub buy_lp_fee_raw: u64,
    pub buy_creator_fee_raw: u64,
    pub sell_protocol_fee_raw: u64,
    pub sell_lp_fee_raw: u64,
    pub sell_creator_fee_raw: u64,
    pub sell_quote_net_raw: u64,
    pub trading_net_pnl_raw: i64,
    pub trading_net_return_bps: i64,
    pub buy_network_fee_raw: Option<u64>,
    pub sell_network_fee_raw: Option<u64>,
    pub buy_priority_fee_raw: Option<u64>,
    pub sell_priority_fee_raw: Option<u64>,
    pub buy_jito_tip_raw: Option<u64>,
    pub sell_jito_tip_raw: Option<u64>,
    /// ATA rent deposits per leg, when the producer measured them. Rent is
    /// recoverable cash locked until account close, not an economic loss,
    /// so it is not added to the round-trip cost fraction; but eligibility
    /// requires the cash requirement to be known (see
    /// `pumpswap_cash_requirements_satisfied`).
    pub buy_rent_deposit_raw: Option<u64>,
    pub sell_rent_deposit_raw: Option<u64>,
    /// Producer's cash-completeness flag. The collector producer
    /// (`collector/pumpswap_quotes.py`, dataclass `asdict`) always emits
    /// this field plus both rent fields, so `Some(false)` with unproven
    /// rent fails closed. `None` only occurs for legacy payloads that
    /// predate the field; those keep the previous behaviour (documented
    /// here rather than silently breaking stored quotes).
    pub cash_requirements_complete: Option<bool>,
    pub costs_complete: bool,
    pub execution_ready: bool,
    pub quote_age_ms: u64,
}

/// Conservative PAPER-only model for a dual-RPC PumpSwap round-trip quote.
/// Mirrors `assess_jupiter_round_trip_quote_model`: the measured round-trip
/// cost is a cost, never a profit, and eligibility needs an expected gross
/// edge that clears it plus the minimum-net-edge buffer. This is a
/// deterministic stress model, not an RPC transaction simulation or LIVE permission.
#[derive(Clone, Debug, PartialEq)]
pub struct PumpswapPaperQuoteModelAssessment {
    pub route_return_pct: f64,
    /// Route loss, known network fees and the two-leg slippage reserve, as a
    /// fraction of the modeled notional. A positive instantaneous route
    /// return is not credited as negative cost.
    pub round_trip_cost_fraction: Option<f64>,
    /// Observational quote return after known fees and the slippage reserve.
    /// A realistic round trip is negative here. Eligibility does not require it to be positive.
    pub stressed_net_return_pct: Option<f64>,
    pub slippage_reserve_bps_per_leg: u16,
    pub paper_model_eligible: bool,
    pub reasons: Vec<&'static str>,
}

/// Measured all-in cost of one PumpSwap round trip, as a fraction of
/// `notional_lamports`. Fixed network fees are normalized by the notional
/// actually modeled, so a smaller fill is a larger cost fraction. The route
/// loss measured at the quote size is a conservative bound only for a fill
/// no larger than the quote input, so a larger modeled notional is
/// unmeasured and returns None. Returns None when the quote cannot be measured.
/// Cash/rent gate for PumpSwap eligibility. Satisfied when the producer
/// declares cash requirements complete, or when both rent deposits are
/// proven zero (no ATA creation cash needed). A declared-incomplete cash
/// requirement with unknown or non-zero rent is not satisfied: the entry
/// would lock unmeasured cash. Legacy payloads without the field
/// (`None`) keep the pre-field behaviour, as documented on the struct.
pub fn pumpswap_cash_requirements_satisfied(quote: &PumpswapRoundTripQuote) -> bool {
    match quote.cash_requirements_complete {
        None | Some(true) => true,
        Some(false) => {
            quote.buy_rent_deposit_raw == Some(0)
                && quote.sell_rent_deposit_raw == Some(0)
        }
    }
}

pub fn pumpswap_round_trip_cost_fraction(
    quote: &PumpswapRoundTripQuote,
    notional_lamports: f64,
) -> Option<f64> {
    if !notional_lamports.is_finite() || notional_lamports <= 0.0
        || notional_lamports > quote.quote_input_raw as f64
        || quote.quote_input_raw == 0
        || quote.sell_quote_net_raw == 0
    {
        return None;
    }
    let execution_fees = [
        quote.buy_network_fee_raw, quote.sell_network_fee_raw,
        quote.buy_priority_fee_raw, quote.sell_priority_fee_raw,
        quote.buy_jito_tip_raw, quote.sell_jito_tip_raw,
    ];
    if !quote.costs_complete || execution_fees.iter().any(Option::is_none)
        || !pumpswap_cash_requirements_satisfied(quote) {
        return None;
    }
    let fee_lamports: u128 = execution_fees.iter()
        .map(|value| value.unwrap() as u128).sum();
    let fee_fraction = fee_lamports as f64 / notional_lamports;
    // Do not credit an instantaneous route gain. A real round trip is a cost.
    let route_loss_fraction =
        (1.0 - quote.sell_quote_net_raw as f64 / quote.quote_input_raw as f64).max(0.0);
    let slippage_fraction = (PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG as f64) * 2.0 / 10_000.0;
    let cost = route_loss_fraction + fee_fraction + slippage_fraction;
    if cost.is_finite() && cost >= 0.0 {
        Some(cost)
    } else {
        None
    }
}

/// Split a PumpSwap quote's measured round-trip cost into route/slippage
/// costs that scale with notional and fixed BUY+SELL network/priority/Jito
/// fees. Recoverable rent is intentionally excluded from realized cost.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PumpswapRoundTripCostComponents {
    pub variable_cost_fraction: f64,
    pub fixed_cost_sol: f64,
}

pub fn pumpswap_round_trip_cost_components(
    quote: &PumpswapRoundTripQuote,
    notional_lamports: f64,
) -> Option<PumpswapRoundTripCostComponents> {
    let all_in = pumpswap_round_trip_cost_fraction(quote, notional_lamports)?;
    let fees = [
        quote.buy_network_fee_raw?, quote.sell_network_fee_raw?,
        quote.buy_priority_fee_raw?, quote.sell_priority_fee_raw?,
        quote.buy_jito_tip_raw?, quote.sell_jito_tip_raw?,
    ];
    let fixed_lamports = fees.iter().try_fold(0u128, |sum, fee| {
        sum.checked_add(*fee as u128)
    })?;
    let fixed_cost_sol = fixed_lamports as f64 / 1_000_000_000.0;
    let fixed_fraction = fixed_lamports as f64 / notional_lamports;
    let variable_cost_fraction = all_in - fixed_fraction;
    if !fixed_cost_sol.is_finite() || !variable_cost_fraction.is_finite()
        || variable_cost_fraction < 0.0 {
        return None;
    }
    Some(PumpswapRoundTripCostComponents {
        variable_cost_fraction,
        fixed_cost_sol,
    })
}

/// Missing quote, stale quote, unreconciled collector arithmetic, unmeasured
/// cost, cost above the existing ceilings, or non-positive expected net edge
/// all return false.
pub fn pumpswap_round_trip_quote_model_eligible(
    quote: Option<&PumpswapRoundTripQuote>,
    modeled_notional_lamports: f64,
    expected_gross_edge_fraction: Option<f64>,
    minimum_net_edge_fraction: Option<f64>,
    calibration_mode_allowed: bool,
) -> bool {
    quote
        .and_then(|quote| {
            assess_pumpswap_round_trip_quote_model(
                quote,
                modeled_notional_lamports,
                expected_gross_edge_fraction,
                minimum_net_edge_fraction,
                calibration_mode_allowed,
            )
            .ok()
        })
        .is_some_and(|model| model.paper_model_eligible)
}

pub fn assess_pumpswap_round_trip_quote_model(
    quote: &PumpswapRoundTripQuote,
    modeled_notional_lamports: f64,
    expected_gross_edge_fraction: Option<f64>,
    minimum_net_edge_fraction: Option<f64>,
    calibration_mode_allowed: bool,
) -> Result<PumpswapPaperQuoteModelAssessment, String> {
    // Structural integrity: the collector's own arithmetic must reconcile,
    // otherwise the payload is malformed or tampered with and no entry may
    // be sized on it.
    let buy_fee_total: u128 = quote.buy_protocol_fee_raw as u128
        + quote.buy_lp_fee_raw as u128
        + quote.buy_creator_fee_raw as u128;
    let sell_fee_total: u128 = quote.sell_protocol_fee_raw as u128
        + quote.sell_lp_fee_raw as u128
        + quote.sell_creator_fee_raw as u128;
    if quote.quote_input_raw == 0
        || quote.buy_base_gross_raw == 0
        || quote.base_received_raw == 0
        || quote.base_received_raw > quote.buy_base_gross_raw
        || quote.buy_base_gross_raw - quote.base_received_raw != quote.buy_transfer_fee_raw
        || quote.base_delivered_to_pool_raw == 0
        || quote.base_delivered_to_pool_raw > quote.base_received_raw
        || quote.base_received_raw - quote.base_delivered_to_pool_raw
            != quote.sell_transfer_fee_raw
        || quote.sell_quote_gross_raw == 0
        || quote.sell_quote_net_raw == 0
        || quote.sell_quote_net_raw > quote.sell_quote_gross_raw
        || quote.sell_quote_gross_raw as u128 - quote.sell_quote_net_raw as u128
            != sell_fee_total
        || buy_fee_total >= quote.quote_input_raw as u128
        || quote.trading_net_pnl_raw
            != quote.sell_quote_net_raw as i64 - quote.quote_input_raw as i64
        || (quote.trading_net_return_bps
            - (quote.trading_net_pnl_raw * 10_000) / quote.quote_input_raw as i64)
            .abs()
            > 1
    {
        return Err("invalid_pumpswap_round_trip_quote".into());
    }
    let route_return_pct =
        (quote.sell_quote_net_raw as f64 / quote.quote_input_raw as f64 - 1.0) * 100.0;
    if !route_return_pct.is_finite() {
        return Err("invalid_pumpswap_round_trip_return".into());
    }
    let network_fees_complete =
        quote.buy_network_fee_raw.is_some() && quote.sell_network_fee_raw.is_some();
    let priority_fees_complete =
        quote.buy_priority_fee_raw.is_some() && quote.sell_priority_fee_raw.is_some();
    let jito_tips_complete =
        quote.buy_jito_tip_raw.is_some() && quote.sell_jito_tip_raw.is_some();
    let execution_costs_complete = quote.costs_complete
        && network_fees_complete && priority_fees_complete && jito_tips_complete;
    let mut reasons = Vec::new();
    if quote.quote_age_ms > MAX_PUMPSWAP_ROUTE_QUOTE_AGE_MS {
        reasons.push("quote_stale");
    }
    if !network_fees_complete {
        reasons.push("network_fees_incomplete");
    }
    if !priority_fees_complete {
        reasons.push("priority_fees_incomplete");
    }
    if !jito_tips_complete {
        reasons.push("jito_tips_incomplete");
    }
    if !execution_costs_complete {
        reasons.push("execution_costs_incomplete");
    }
    if !pumpswap_cash_requirements_satisfied(quote) {
        reasons.push("cash_requirements_incomplete");
    }
    // A fixed slippage reserve is an additional adverse-fill allowance,
    // never a replacement for missing priority or bundle-tip estimates.
    let stressed_net_return_pct = if execution_costs_complete {
        let fee_lamports: u128 = [
            quote.buy_network_fee_raw.unwrap(), quote.sell_network_fee_raw.unwrap(),
            quote.buy_priority_fee_raw.unwrap(), quote.sell_priority_fee_raw.unwrap(),
            quote.buy_jito_tip_raw.unwrap(), quote.sell_jito_tip_raw.unwrap(),
        ].iter().map(|value| *value as u128).sum();
        let fee_drag = fee_lamports as f64 / quote.quote_input_raw as f64 * 100.0;
        Some(route_return_pct - fee_drag - 1.0)
    } else {
        None
    };
    let round_trip_cost_fraction =
        pumpswap_round_trip_cost_fraction(quote, modeled_notional_lamports);
    match (
        round_trip_cost_fraction,
        expected_gross_edge_fraction,
        minimum_net_edge_fraction,
    ) {
        (Some(cost), _, _) if !paper_round_trip_cost_is_admissible(cost) => {
            reasons.push("round_trip_cost_exceeds_limit");
        }
        (None, _, _) => {
            reasons.push("round_trip_cost_unmeasured");
        }
        (Some(_), None, _) | (Some(_), _, None) => {
            // Calibration mode (D1): see the Jupiter assessment above —
            // only a missing expected edge is excused, never a missing
            // minimum-net-edge floor, and no reason is pushed for it.
            if !(calibration_mode_allowed && expected_gross_edge_fraction.is_none()) {
                reasons.push("expected_net_edge_missing");
            }
        }
        (Some(cost), Some(gross), Some(buffer)) => {
            if !crate::cost_model::net_edge_clears(gross, cost, buffer) {
                reasons.push("expected_net_edge_not_positive");
            }
        }
    }
    let paper_model_eligible = reasons.is_empty();
    if !paper_model_eligible {
        reasons.push("conservative_quote_paper_model_gate_closed");
    }
    Ok(PumpswapPaperQuoteModelAssessment {
        route_return_pct,
        round_trip_cost_fraction,
        stressed_net_return_pct,
        slippage_reserve_bps_per_leg: PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG,
        paper_model_eligible,
        reasons,
    })
}

/// Validate a quote-only exact-quantity sell for the conservative PAPER model.
/// This function is deliberately separate from the strict simulated-execution gate.
pub fn paper_exit_quote_model_eligible(
    quote: &JupiterPositionExitQuote,
    expected_mint: &str,
    expected_token_amount_raw: u128,
) -> bool {
    quote.mint == expected_mint
        && quote.token_amount_raw == expected_token_amount_raw
        && quote.token_decimals <= 18
        && quote.age_ms <= 3_000
        && quote.jito_tip_lamports.is_some()
        && quote.network_fees_complete
        && quote.transfer_fee_complete
        && quote.quote_only
        && !quote.transaction_built
        && !quote.simulated
        && !quote.execution_ready
        && quote.indicative_only
        && quote.price_impact_pct.is_finite()
        && quote.price_impact_pct.abs() <= 2.0
        && quote.out_amount_lamports > 0
}

#[derive(Clone, Debug)]
pub struct OhlcvHistory {
    pub pair_address: Option<String>,
    pub fresh: bool,
    pub reason: Option<String>,
    pub latest_age_seconds: Option<f64>,
    pub candles: Vec<(u64, Candle)>,
}

fn optional_string(map: &HashMap<String, Value>, key: &str) -> Result<Option<String>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        _ => Err(format!("invalid_ohlcv_string_type:{key}")),
    }
}

pub fn parse_ohlcv_history(input: &str) -> Result<OhlcvHistory, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "source")? != "collector_ohlcv_candles" {
        return Err("unexpected_ohlcv_source".into());
    }
    if number(root, "timeframe_seconds")? != 60.0 {
        return Err("unsupported_ohlcv_timeframe".into());
    }
    let provider_fresh = boolean(root, "fresh")?;
    let provider_consistent = boolean(root, "provider_consistent")?;
    let providers = array(field(root, "provider_ids")?)?;
    if providers.len() > 8 || providers.iter().any(|value| {
        !matches!(value, Value::String(name) if !name.trim().is_empty() && name.len() <= 128)
    }) {
        return Err("invalid_ohlcv_provider_ids".into());
    }
    let expected_provider = if providers.len() == 1 {
        match &providers[0] { Value::String(name) => Some(name.as_str()), _ => None }
    } else { None };
    let pair_address = optional_string(root, "pair_address")?;
    let reason = optional_string(root, "reason")?;
    let latest_age_seconds = optional_number(root, "latest_age_seconds")?;
    let mut candles = Vec::new();
    let mut prior_timestamp = None;
    let mut contiguous = true;
    for raw in array(field(root, "candles")?)? {
        let row = object(raw)?;
        let candle_provider = string(row, "provider")?;
        if candle_provider.trim().is_empty() || candle_provider.len() > 128 {
            return Err("invalid_ohlcv_candle_provider".into());
        }
        if expected_provider.map(|expected| expected != candle_provider).unwrap_or(true) {
            return Err("ohlcv_candle_provider_set_mismatch".into());
        }
        let timestamp = number(row, "opened_at_ms")?;
        if timestamp <= 0.0 || timestamp.fract() != 0.0 || timestamp > u64::MAX as f64 {
            return Err("invalid_ohlcv_timestamp".into());
        }
        let timestamp = timestamp as u64;
        if let Some(previous) = prior_timestamp {
            if timestamp <= previous {
                return Err("ohlcv_timestamps_not_strictly_increasing".into());
            }
            if timestamp - previous != 60_000 { contiguous = false; }
        }
        let candle = Candle {
            open: number(row, "open")?,
            high: number(row, "high")?,
            low: number(row, "low")?,
            close: number(row, "close")?,
            volume: number(row, "volume")?,
        };
        if !candle.is_valid() {
            return Err("invalid_ohlcv_candle_values".into());
        }
        candles.push((timestamp, candle));
        prior_timestamp = Some(timestamp);
        if candles.len() > 300 {
            return Err("ohlcv_history_exceeds_limit".into());
        }
    }
    let age_valid = latest_age_seconds
        .map(|age| age.is_finite() && (0.0..=120.0).contains(&age))
        .unwrap_or(false);
    let providers_match_rows = providers.len() == 1
        && candles.len() > 0;
    let fresh = provider_fresh && provider_consistent && providers_match_rows
        && candles.len() >= 35 && age_valid && contiguous;
    let reason = if fresh { None } else {
        reason.or_else(|| Some(if !provider_consistent || !providers_match_rows {
            "mixed_or_unverified_candle_providers".into()
        } else if candles.len() < 35 {
            "insufficient_closed_candles".into()
        } else if !contiguous {
            "candle_gap".into()
        } else {
            "stale_or_unverified_ohlcv".into()
        }))
    };
    Ok(OhlcvHistory { pair_address, fresh, reason, latest_age_seconds, candles })
}

fn optional_number(map: &HashMap<String, Value>, key: &str) -> Result<Option<f64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(raw)) | Some(Value::String(raw)) => {
            let value: f64 = raw.parse().map_err(|_| format!("invalid_market_context_number:{key}"))?;
            if !value.is_finite() { return Err(format!("non_finite_market_context_number:{key}")); }
            Ok(Some(value))
        }
        _ => Err(format!("invalid_market_context_number_type:{key}")),
    }
}

fn optional_boolean(map: &HashMap<String, Value>, key: &str) -> Result<Option<bool>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        _ => Err(format!("invalid_market_context_boolean_type:{key}")),
    }
}

fn required_u32(map: &HashMap<String, Value>, key: &str) -> Result<u32, String> {
    let value = number(map, key)?;
    if value < 0.0 || value.fract() != 0.0 || value > u32::MAX as f64 {
        return Err(format!("invalid_market_context_integer:{key}"));
    }
    Ok(value as u32)
}

fn optional_u64(map: &HashMap<String, Value>, key: &str) -> Result<Option<u64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) | Some(Value::Number(raw)) =>
            Ok(Some(raw.parse::<u64>().map_err(|_| format!("invalid_quote_integer:{key}"))?)),
        _ => Err(format!("invalid_quote_integer_type:{key}")),
    }
}

fn optional_u128(map: &HashMap<String, Value>, key: &str) -> Result<Option<u128>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) | Some(Value::Number(raw)) =>
            Ok(Some(raw.parse::<u128>().map_err(|_| format!("invalid_quote_integer:{key}"))?)),
        _ => Err(format!("invalid_quote_integer_type:{key}")),
    }
}

fn quote_leg<'a>(map: &'a HashMap<String, Value>, key: &str) -> Result<&'a HashMap<String, Value>, String> {
    object(field(map, key)?)
}

pub fn parse_jupiter_round_trip_quote(input: &str) -> Result<JupiterRoundTripQuote, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    let buy = quote_leg(root, "buy")?;
    let sell = quote_leg(root, "sell")?;
    let decimals = optional_u64(root, "token_decimals")?
        .map(|value| u8::try_from(value).map_err(|_| "invalid_token_decimals"))
        .transpose()?;
    let fees = |leg: &HashMap<String, Value>, key: &str| optional_u64(leg, key);
    Ok(JupiterRoundTripQuote {
        quote_id: number(root, "quote_id")? as u64,
        mint: string(root, "mint")?,
        age_ms: number(root, "age_ms")? as u64,
        quote_size_lamports: optional_u64(root, "quote_size_lamports")?.ok_or("quote_size_missing")?,
        buy_input_raw: optional_u64(buy, "in_amount")?.ok_or("buy_input_missing")?,
        buy_output_raw: optional_u128(buy, "out_amount")?.ok_or("buy_output_missing")?,
        sell_input_raw: optional_u128(sell, "in_amount")?.ok_or("sell_input_missing")?,
        sell_output_lamports: optional_u64(sell, "out_amount")?.ok_or("sell_output_missing")?,
        buy_router: string(buy, "router")?,
        sell_router: string(sell, "router")?,
        buy_price_impact_pct: number(buy, "price_impact_pct")?,
        sell_price_impact_pct: number(sell, "price_impact_pct")?,
        network_fees_complete: boolean(root, "network_fees_complete")?,
        transfer_fee_complete: boolean(root, "transfer_fee_complete")?,
        quote_only: boolean(root, "quote_only")?,
        transaction_built: boolean(root, "transaction_built")?,
        simulated: boolean(root, "simulated")?,
        execution_ready: boolean(root, "execution_ready")?,
        indicative_only: boolean(root, "indicative_only")?,
        token_decimals: decimals,
        token_decimals_verified: boolean(root, "token_decimals_verified")?,
        buy_signature_fee_lamports: fees(buy, "signature_fee_lamports")?,
        buy_priority_fee_lamports: fees(buy, "priority_fee_lamports")?,
        buy_rent_fee_lamports: fees(buy, "rent_fee_lamports")?,
        sell_signature_fee_lamports: fees(sell, "signature_fee_lamports")?,
        sell_priority_fee_lamports: fees(sell, "priority_fee_lamports")?,
        sell_rent_fee_lamports: fees(sell, "rent_fee_lamports")?,
        buy_jito_tip_lamports: fees(buy, "jito_tip_lamports")?,
        sell_jito_tip_lamports: fees(sell, "jito_tip_lamports")?,
    })
}

pub fn parse_curve_round_trip_quote(input: &str) -> Result<CurveRoundTripQuote, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    // Bonding curve pre-graduation, PumpSwap pool after graduation
    // (boost pools included): same freshness/fee/quote-only bar.
    let venue = string(root, "venue")?;
    if venue != "pump_bonding_curve" && venue != "pumpswap" {
        return Err("unexpected_curve_quote_venue".into());
    }
    let quote = CurveRoundTripQuote {
        quote_id: number(root, "quote_id")? as u64,
        mint: string(root, "mint")?,
        curve_address: string(root, "curve_address")?,
        slot: optional_u64(root, "slot")?.ok_or("curve_slot_missing")?,
        age_ms: number(root, "age_ms")? as u64,
        observed_at_ms: optional_u64(root, "observed_at_ms")?,
        quote_size_lamports: optional_u64(root, "quote_size_lamports")?
            .ok_or("curve_quote_size_missing")?,
        sell_output_lamports: optional_u64(root, "sell_output_lamports")?
            .ok_or("curve_sell_output_missing")?,
        sell_price_impact_pct: number(root, "sell_price_impact_pct")?,
        buy_price_impact_pct: optional_number(root, "buy_price_impact_pct")?,
        round_trip_cost_fraction: optional_number(
            root, "round_trip_cost_fraction")?,
        sell_depth_to_position_ratio: optional_number(
            root, "sell_depth_to_position_ratio")?,
        network_fees_complete: boolean(root, "network_fees_complete")?,
        transfer_fee_complete: boolean(root, "transfer_fee_complete")?,
        quote_only: boolean(root, "quote_only")?,
        transaction_built: boolean(root, "transaction_built")?,
        simulated: boolean(root, "simulated")?,
        execution_ready: boolean(root, "execution_ready")?,
        indicative_only: boolean(root, "indicative_only")?,
    };
    // Tuple values, when present, must be in their valid ranges;
    // an out-of-range tuple is invalid evidence, fail-closed.
    let tuple_valid = quote.buy_price_impact_pct
            .map(|v| v.is_finite() && (0.0..=100.0).contains(&v))
            .unwrap_or(true)
        && quote.round_trip_cost_fraction
            .map(|v| v.is_finite() && (0.0..=1.0).contains(&v))
            .unwrap_or(true)
        && quote.sell_depth_to_position_ratio
            .map(|v| v.is_finite() && v >= 0.0)
            .unwrap_or(true);
    if !tuple_valid {
        return Err("curve_quote_tuple_invalid".into());
    }
    // Same freshness/fee/quote-only bar as the Jupiter decision quote;
    // a curve quote that fails any of it must not refresh any gate.
    if quote.mint.len() < 32 || quote.mint.len() > 44
        || quote.curve_address.len() < 32 || quote.curve_address.len() > 44
        || quote.slot == 0 || quote.quote_size_lamports == 0
        || quote.sell_output_lamports == 0 || quote.age_ms > 3_000
        || !quote.sell_price_impact_pct.is_finite()
        || quote.sell_price_impact_pct < 0.0 || quote.sell_price_impact_pct > 100.0
        || !quote.network_fees_complete || !quote.transfer_fee_complete
        || !quote.quote_only || quote.transaction_built || quote.simulated
        || quote.execution_ready || !quote.indicative_only {
        return Err("curve_quote_not_eligible_for_paper_model".into());
    }
    Ok(quote)
}

pub fn parse_jupiter_position_exit_quote(input: &str) -> Result<JupiterPositionExitQuote, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    let sell = object(field(root, "sell")?)?;
    let token_amount_raw = string(root, "token_amount_raw")?
        .parse::<u128>().map_err(|_| "invalid_exit_token_amount")?;
    let sell_input = string(sell, "in_amount")?
        .parse::<u128>().map_err(|_| "invalid_exit_sell_input")?;
    if token_amount_raw == 0 || sell_input != token_amount_raw {
        return Err("exit_quote_quantity_mismatch".into());
    }
    let quote = JupiterPositionExitQuote {
        mint: string(root, "mint")?,
        token_amount_raw,
        token_decimals: u8::try_from(number(root, "token_decimals")? as u64)
            .map_err(|_| "invalid_exit_token_decimals")?,
        out_amount_lamports: string(sell, "out_amount")?.parse::<u64>()
            .map_err(|_| "invalid_exit_sell_output")?,
        age_ms: number(root, "age_ms")? as u64,
        price_impact_pct: number(sell, "price_impact_pct")?,
        signature_fee_lamports: optional_u64(sell, "signature_fee_lamports")?
            .ok_or("exit_signature_fee_missing")?,
        priority_fee_lamports: optional_u64(sell, "priority_fee_lamports")?
            .ok_or("exit_priority_fee_missing")?,
        rent_fee_lamports: optional_u64(sell, "rent_fee_lamports")?
            .ok_or("exit_rent_fee_missing")?,
        jito_tip_lamports: optional_u64(sell, "jito_tip_lamports")?,
        network_fees_complete: boolean(root, "network_fees_complete")?,
        transfer_fee_complete: boolean(root, "transfer_fee_complete")?,
        quote_only: boolean(root, "quote_only")?,
        transaction_built: boolean(root, "transaction_built")?,
        simulated: boolean(root, "simulated")?,
        execution_ready: boolean(root, "execution_ready")?,
        indicative_only: boolean(root, "indicative_only")?,
    };
    if quote.jito_tip_lamports.is_none() {
        return Err("exit_jito_tip_cost_unknown".into());
    }
    if quote.mint.len() < 32 || quote.mint.len() > 44
        || quote.out_amount_lamports == 0 || quote.age_ms > 3_000
        || !quote.price_impact_pct.is_finite()
        || quote.price_impact_pct < 0.0 || quote.price_impact_pct > 2.0
        || !quote.network_fees_complete || !quote.transfer_fee_complete
        || !quote.quote_only || quote.transaction_built || quote.simulated
        || quote.execution_ready || !quote.indicative_only
        || quote.token_decimals > 18 {
        return Err("position_exit_quote_not_eligible_for_paper_model".into());
    }
    Ok(quote)
}

/// Position-level terminal exit-intent outcomes grouped by the entry learner bucket.
/// These are PAPER-model outcomes, not landed-chain execution probabilities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExitReliabilityEvidence {
    pub regime: u8,
    pub setup: u16,
    pub successful_positions: u64,
    pub failed_positions: u64,
    pub censored_positions: u64,
    pub exit_intent_count: u64,
    pub latest_observed_at: Option<String>,
    pub latest_observed_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OosTradeEvidence {
    pub position_id: String,
    pub regime: u8,
    pub setup: u16,
    pub bucket: String,
    pub opened_at_ms: u64,
    pub closed_at: String,
    pub closed_at_ms: u64,
    pub net_return_fraction: f64,
    pub gross_return_fraction: Option<f64>,
    pub all_in_cost_fraction: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuantResearchEvidence {
    pub status: String,
    pub eligible_closed_trades: Option<u64>,
    pub oos_selected_closed_trades: Option<u64>,
    pub oos_start_at_ms: Option<u64>,
    /// Earliest OOS position open time; calibration must predate this instant.
    pub oos_calibration_before_ms: Option<u64>,
    pub graduation_passed: bool,
    pub graduation_failures: Vec<String>,
    pub selected_oos_series: Vec<OosTradeEvidence>,
}

fn optional_integer_field(
    map: &HashMap<String, Value>, key: &str,
) -> Result<Option<u64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => {
            let value = integer_field(map, key)?;
            if value < 0 { return Err(format!("quant_research_negative_integer:{key}")); }
            Ok(Some(value as u64))
        }
    }
}

fn optional_finite_number(
    map: &HashMap<String, Value>, key: &str,
) -> Result<Option<f64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => {
            let value = number(map, key)?;
            Ok(Some(value))
        }
    }
}

pub fn parse_quant_research_evidence(input: &str) -> Result<QuantResearchEvidence, String> {
    let root = Parser::new_large(input).finish()?;
    let root = object(&root)?;
    if string(root, "source")? != "postgresql_reconciled_paper_fill_ledger"
        || string(root, "method")? != "expanding_walk_forward_realized_closed_paper_ledger" {
        return Err("quant_research_source_or_method_invalid".into());
    }
    let status = string(root, "status")?;
    if !matches!(status.as_str(), "reported" | "failed" | "insufficient_data" | "row_cap_exceeded") {
        return Err("quant_research_status_invalid".into());
    }
    let eligible_closed_trades = optional_integer_field(root, "eligible_closed_trades")?;
    let oos_selected_closed_trades = optional_integer_field(root, "oos_selected_closed_trades")?;
    let oos_start_at_ms = optional_integer_field(root, "oos_start_at_ms")?;
    let oos_calibration_before_ms =
        optional_integer_field(root, "oos_calibration_before_ms")?;
    if oos_start_at_ms.map(|value| value > i64::MAX as u64).unwrap_or(false)
        || oos_calibration_before_ms.map(|value| value > i64::MAX as u64).unwrap_or(false) {
        return Err("quant_research_oos_start_timestamp_out_of_range".into());
    }
    let graduation_passed = boolean(root, "graduation_passed")?;
    let mut graduation_failures = Vec::new();
    for raw in array(field(root, "graduation_failures")?)? {
        match raw {
            Value::String(value) if !value.is_empty() && value.len() <= 128 =>
                graduation_failures.push(value.clone()),
            _ => return Err("quant_research_graduation_failure_invalid".into()),
        }
    }
    let mut selected_oos_series = Vec::new();
    let mut previous_closed_at: Option<String> = None;
    let mut previous_closed_at_ms: Option<u64> = None;
    for raw in array(field(root, "selected_oos_series")?)? {
        let row = object(raw)?;
        let position_id = string(row, "position_id")?;
        let regime = integer_field(row, "regime")?;
        let setup = integer_field(row, "setup")?;
        let bucket = string(row, "bucket")?;
        let opened_at_ms = integer_field(row, "opened_at_ms")?;
        let closed_at = string(row, "closed_at")?;
        let closed_at_ms = integer_field(row, "closed_at_ms")?;
        let net_return_fraction = number(row, "net_return_fraction")?;
        let gross_return_fraction = optional_finite_number(row, "gross_return_fraction")?;
        let all_in_cost_fraction = optional_finite_number(row, "all_in_cost_fraction")?;
        if position_id.is_empty() || position_id.len() > 128
            || !(0..=u8::MAX as i64).contains(&regime)
            || !(0..=u16::MAX as i64).contains(&setup)
            || bucket != format!("regime={}/setup={}", regime, setup)
            || opened_at_ms <= 0 || opened_at_ms >= closed_at_ms
            || closed_at.is_empty() || closed_at.len() > 64
            || closed_at_ms <= 0
            || net_return_fraction < -1.0 || net_return_fraction > 10.0
            || gross_return_fraction.map(|v| !(-1.0..=10.0).contains(&v)).unwrap_or(false)
            || all_in_cost_fraction.map(|v| !(0.0..=5.0).contains(&v)).unwrap_or(false) {
            return Err("quant_research_oos_trade_invalid".into());
        }
        if let (Some(gross), Some(cost)) = (gross_return_fraction, all_in_cost_fraction) {
            if (gross - cost - net_return_fraction).abs() > 1e-8 {
                return Err("quant_research_oos_trade_cost_reconciliation_failed".into());
            }
        }
        if previous_closed_at.as_ref().map(|previous| closed_at < *previous).unwrap_or(false)
            || previous_closed_at_ms.map(|previous| (closed_at_ms as u64) < previous).unwrap_or(false) {
            return Err("quant_research_oos_series_not_chronological".into());
        }
        previous_closed_at = Some(closed_at.clone());
        previous_closed_at_ms = Some(closed_at_ms as u64);
        selected_oos_series.push(OosTradeEvidence {
            position_id, regime: regime as u8, setup: setup as u16,
            bucket, opened_at_ms: opened_at_ms as u64,
            closed_at, closed_at_ms: closed_at_ms as u64, net_return_fraction,
            gross_return_fraction, all_in_cost_fraction,
        });
    }
    if status == "row_cap_exceeded" && !selected_oos_series.is_empty() {
        return Err("quant_research_truncated_series_forbidden".into());
    }
    if let Some(first) = selected_oos_series.first() {
        if oos_start_at_ms != Some(first.closed_at_ms) {
            return Err("quant_research_oos_start_timestamp_mismatch".into());
        }
        let earliest_open = selected_oos_series.iter()
            .map(|row| row.opened_at_ms).min();
        if oos_calibration_before_ms != earliest_open {
            return Err("quant_research_oos_calibration_cutoff_mismatch".into());
        }
    } else if oos_start_at_ms.is_some() || oos_calibration_before_ms.is_some() {
        return Err("quant_research_oos_start_without_series".into());
    }
    if graduation_passed && (
        status != "reported" || oos_start_at_ms.is_none()
        || oos_calibration_before_ms.is_none()
    ) {
        return Err("quant_research_graduation_status_incoherent".into());
    }
    Ok(QuantResearchEvidence {
        status, eligible_closed_trades, oos_selected_closed_trades, oos_start_at_ms,
        oos_calibration_before_ms, graduation_passed, graduation_failures, selected_oos_series,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExitReliabilitySnapshot {
    pub as_of_before_ms: Option<u64>,
    pub items: Vec<ExitReliabilityEvidence>,
}

pub fn parse_exit_reliability(input: &str) -> Result<ExitReliabilitySnapshot, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "source")? != "postgresql_paper_exit_intents"
        || string(root, "scope")? != "position_level_terminal_intent_outcomes"
        || string(root, "execution_semantics")? != "paper_model_intent_not_onchain_fill_probability" {
        return Err("exit_reliability_source_or_scope_invalid".into());
    }
    let as_of_before_ms = optional_integer_field(root, "as_of_before_ms")?;
    let mut out = Vec::new();
    for raw in array(field(root, "items")?)? {
        let row = object(raw)?;
        let regime = integer_field(row, "regime")?;
        let setup = integer_field(row, "setup")?;
        let successful_positions = integer_field(row, "successful_positions")?;
        let failed_positions = integer_field(row, "failed_positions")?;
        let censored_positions = integer_field(row, "censored_positions")?;
        let exit_intent_count = integer_field(row, "exit_intent_count")?;
        if !(0..=u8::MAX as i64).contains(&regime)
            || !(0..=u16::MAX as i64).contains(&setup)
            || successful_positions < 0 || failed_positions < 0
            || censored_positions < 0 || exit_intent_count < 0 {
            return Err("exit_reliability_numeric_range_invalid".into());
        }
        let latest_observed_at = match row.get("latest_observed_at") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
            _ => return Err("exit_reliability_timestamp_invalid".into()),
        };
        let latest_observed_at_ms =
            optional_integer_field(row, "latest_observed_at_ms")?;
        if latest_observed_at_ms.map(|value| value > i64::MAX as u64).unwrap_or(false) {
            return Err("exit_reliability_timestamp_out_of_range".into());
        }
        out.push(ExitReliabilityEvidence {
            regime: regime as u8,
            setup: setup as u16,
            successful_positions: successful_positions as u64,
            failed_positions: failed_positions as u64,
            censored_positions: censored_positions as u64,
            exit_intent_count: exit_intent_count as u64,
            latest_observed_at,
            latest_observed_at_ms,
        });
    }
    Ok(ExitReliabilitySnapshot { as_of_before_ms, items: out })
}

pub fn parse_market_context(input: &str) -> Result<MarketContextSnapshot, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "source")? != "dexscreener" { return Err("unexpected_market_context_source".into()); }
    let feed_healthy = boolean(root, "feed_healthy")?;
    let market_data_fresh = boolean(root, "market_data_fresh")?;
    let price_change_pct = optional_number(root, "price_change_pct")?;
    let liquidity_drop_pct = optional_number(root, "liquidity_drop_pct")?;
    let onchain_evidence_fresh = boolean(root, "onchain_evidence_fresh")?;
    let onchain_event_count_5m = required_u32(root, "onchain_event_count_5m")?;
    let onchain_unique_buyers_30s = required_u32(root, "onchain_unique_buyers_30s")?;
    let onchain_unique_sellers_30s = required_u32(root, "onchain_unique_sellers_30s")?;
    let onchain_buyer_change_pct = optional_number(root, "onchain_buyer_change_pct")?;
    if onchain_buyer_change_pct.map(|v| v < -100.0).unwrap_or(false) {
        return Err("market_context_buyer_change_out_of_range".into());
    }
    let onchain_creator_sold_60s = optional_boolean(root, "onchain_creator_sold_60s")?;
    let onchain_provider_agreement_coverage_pct =
        optional_number(root, "onchain_provider_agreement_coverage_pct")?;
    let onchain_net_flow_ratio_pct = optional_number(root, "onchain_net_flow_ratio_pct")?;
    let onchain_top_wallet_share_pct = optional_number(root, "onchain_top_wallet_share_pct")?;
    let empty_graph = HashMap::new();
    let graph = match root.get("onchain_graph") {
        Some(Value::Object(value)) => value,
        None | Some(Value::Null) => &empty_graph,
        _ => return Err("invalid_market_context_onchain_graph".into()),
    };
    let graph_u64 = |key: &str| -> Result<u64, String> {
        match graph.get(key) {
            None => Ok(0),
            Some(Value::Number(raw)) => raw.parse::<u64>().map_err(|_| format!("invalid_graph_{key}")),
            _ => Err(format!("invalid_graph_{key}")),
        }
    };
    let graph_edge_count = graph_u64("edge_count")?;
    let graph_connected_wallets = graph_u64("connected_wallets")?;
    let graph_event_count = graph_u64("event_count")?;
    let graph_evidence_count = graph_u64("evidence_count")?;
    let graph_provider_confirmed_evidence_count = graph_u64("provider_confirmed_evidence_count")?;
    let graph_provider_agreement_coverage_pct = match graph.get("provider_agreement_coverage_pct") {
        None | Some(Value::Null) => None,
        Some(Value::Number(raw)) => Some(raw.parse::<f64>()
            .map_err(|_| "invalid_graph_provider_coverage".to_string())?),
        _ => return Err("invalid_graph_provider_agreement_coverage_pct".into()),
    };
    if graph_provider_agreement_coverage_pct
        .map(|v| !v.is_finite() || !(0.0..=100.0).contains(&v)).unwrap_or(false) {
        return Err("graph_provider_coverage_out_of_range".into());
    }
    let graph_relation_types = graph_u64("relation_types")?;
    let graph_latest_event_age_ms = match graph.get("latest_event_age_ms") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(raw)) => raw.parse::<u64>()
            .map(Some).map_err(|_| "invalid_graph_age".to_string()),
        _ => Err("invalid_graph_latest_event_age_ms".into()),
    }?;

    if onchain_net_flow_ratio_pct.map(|v| !(-100.0..=100.0).contains(&v)).unwrap_or(false) {
        return Err("market_context_net_flow_ratio_out_of_range".into());
    }
    if onchain_top_wallet_share_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false) {
        return Err("market_context_top_wallet_share_out_of_range".into());
    }
    if liquidity_drop_pct.map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false) {
        return Err("market_context_liquidity_drop_out_of_range".into());
    }
    if onchain_provider_agreement_coverage_pct
        .map(|v| !(0.0..=100.0).contains(&v)).unwrap_or(false) {
        return Err("market_context_provider_coverage_out_of_range".into());
    }
    if onchain_evidence_fresh && onchain_provider_agreement_coverage_pct.is_none() {
        return Err("fresh_onchain_context_missing_provider_coverage".into());
    }
    if !market_data_fresh && (price_change_pct.is_some() || liquidity_drop_pct.is_some()) {
        return Err("stale_market_context_contains_actionable_metrics".into());
    }
    Ok(MarketContextSnapshot {
        feed_healthy, market_data_fresh, price_change_pct, liquidity_drop_pct,
        onchain_evidence_fresh, onchain_event_count_5m, onchain_unique_buyers_30s,
        onchain_unique_sellers_30s, onchain_buyer_change_pct, onchain_creator_sold_60s,
        onchain_provider_agreement_coverage_pct, onchain_net_flow_ratio_pct,
        onchain_top_wallet_share_pct, graph_edge_count, graph_connected_wallets,
        graph_event_count, graph_evidence_count, graph_provider_confirmed_evidence_count,
        graph_provider_agreement_coverage_pct, graph_relation_types, graph_latest_event_age_ms,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaperPositionControllerState {
    pub adverse_observations: u8,
    pub observed_at_ms: u64,
    pub restored: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PaperExitEngineState {
    pub opened_at_ms: u64,
    pub entry_price: f64,
    pub peak_price: f64,
    pub first_take_profit_taken: bool,
    pub observed_at_ms: u64,
    pub version: u64,
    pub restored: bool,
}

pub fn parse_exit_engine_state(input: &str) -> Result<PaperExitEngineState, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    let opened = number(root, "opened_at_ms")?;
    let entry = number(root, "entry_price")?;
    let peak = number(root, "peak_price")?;
    let observed = number(root, "observed_at_ms")?;
    let version = number(root, "version")?;
    let restored = boolean(root, "restored")?;
    let first_take_profit_taken = boolean(root, "first_take_profit_taken")?;
    if opened.fract() != 0.0 || opened <= 0.0 || opened > u64::MAX as f64
        || !entry.is_finite() || entry <= 0.0 || !peak.is_finite() || peak < entry
        || observed.fract() != 0.0 || observed < 0.0 || observed > u64::MAX as f64
        || version.fract() != 0.0 || version < 0.0 || version > u64::MAX as f64
        || (restored && version < 1.0) {
        return Err("invalid_persisted_exit_engine_state".into());
    }
    Ok(PaperExitEngineState {
        opened_at_ms: opened as u64,
        entry_price: entry,
        peak_price: peak,
        first_take_profit_taken,
        observed_at_ms: observed as u64,
        version: version as u64,
        restored,
    })
}

pub fn parse_position_controller_state(input: &str) -> Result<PaperPositionControllerState, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    let count = number(root, "adverse_observations")?;
    let observed = number(root, "observed_at_ms")?;
    if count.fract() != 0.0 || !(0.0..=255.0).contains(&count)
        || observed.fract() != 0.0 || !(0.0..=u64::MAX as f64).contains(&observed) {
        return Err("invalid_persisted_controller_state".into());
    }
    let restored = boolean(root, "restored")?;
    if restored && observed <= 0.0 { return Err("restored_controller_state_missing_timestamp".into()); }
    Ok(PaperPositionControllerState {
        adverse_observations: count as u8,
        observed_at_ms: observed as u64,
        restored,
    })
}

pub fn parse_edge_history_page(input: &str) -> Result<PaperEdgeHistoryPage, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "reconciliation")? != "passed"
        || string(root, "source")? != "postgresql_reconciled_paper_edge_outcomes" {
        return Err("paper_edge_history_not_reconciled".into());
    }
    let integer = |key: &str| -> Result<usize, String> {
        let v = number(root, key)?;
        if v < 0.0 || v.fract() != 0.0 || v > usize::MAX as f64 {
            return Err(format!("invalid_edge_history_{key}"));
        }
        Ok(v as usize)
    };
    let limit = integer("limit")?;
    if !(1..=1000).contains(&limit) {
        return Err("invalid_edge_history_limit".into());
    }
    let has_more = boolean(root, "has_more")?;
    let next_cursor = match root.get("next_cursor") {
        None | Some(Value::Null) => None,
        Some(Value::Number(_)) => {
            let v = number(root, "next_cursor")?;
            if v < 1.0 || v.fract() != 0.0 || v > u64::MAX as f64 {
                return Err("invalid_edge_history_next_cursor".into());
            }
            Some(v as u64)
        }
        Some(_) => return Err("invalid_edge_history_next_cursor".into()),
    };
    let mut outcomes = Vec::new();
    let mut indicator_samples = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut last_outcome_id: Option<u64> = None;
    for value in array(field(root, "outcomes")?)? {
        let row = object(value)?;
        let outcome_id = number(row, "outcome_id")?;
        if outcome_id < 1.0 || outcome_id.fract() != 0.0 || outcome_id > u64::MAX as f64 {
            return Err("invalid_edge_history_outcome_id".into());
        }
        let outcome_id = outcome_id as u64;
        if last_outcome_id.map(|last| outcome_id <= last).unwrap_or(false) {
            return Err("edge_history_outcome_ids_not_monotonic".into());
        }
        last_outcome_id = Some(outcome_id);
        let regime = number(row, "regime")?;
        let setup = number(row, "setup")?;
        let closed_at_ms = number(row, "closed_at_ms")?;
        if regime.fract() != 0.0 || !(0.0..=255.0).contains(&regime)
            || setup.fract() != 0.0 || !(0.0..=65535.0).contains(&setup)
            || closed_at_ms.fract() != 0.0 || closed_at_ms <= 0.0 {
            return Err("invalid_edge_history_key_or_timestamp".into());
        }
        // Learning gate: only sealed outcome v2 rows are consumed.
        if number(row, "outcome_version")? != 2.0 {
            return Err("unsealed_outcome_version".into());
        }
        let manifest_digest = string(row, "manifest_digest")?;
        if manifest_digest.len() != 64
            || !manifest_digest.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err("unsealed_outcome_manifest_missing".into());
        }
        let net_return_fraction = number(row, "net_return_fraction")?;
        if !(-1.0..=10.0).contains(&net_return_fraction) {
            return Err("invalid_edge_history_net_return".into());
        }
        if let Some(score) = optional_number(row, "profit_score")? {
            if score.fract() != 0.0 || !(0.0..=100.0).contains(&score) {
                return Err("invalid_persisted_profit_score".into());
            }
            let expected = crate::edge_optimizer::profit_score_from_net_return(net_return_fraction)
                .ok_or("invalid_edge_history_profit_score_input")?;
            if score as u8 != expected {
                return Err("persisted_profit_score_does_not_match_net_return".into());
            }
        }
        let position_id = string(row, "position_id")?;
        if position_id.is_empty() || position_id.len() > 128 || !seen.insert(position_id.clone()) {
            return Err("duplicate_or_invalid_edge_history_position".into());
        }
        let key = crate::edge_optimizer::SetupKey { regime: regime as u8, setup: setup as u16 };
        if let Some(features_value) = row.get("indicator_features") {
            match features_value {
                Value::Null => {}
                Value::Object(features) => {
                    if number(features, "version")? != 1.0 {
                        return Err("unsupported_indicator_feature_version".into());
                    }
                    let indicator_regime = number(features, "regime")?;
                    if indicator_regime.fract() != 0.0 || !(0.0..=3.0).contains(&indicator_regime) {
                        return Err("invalid_indicator_feature_regime".into());
                    }
                    let raw_values = array(field(features, "values")?)?;
                    if raw_values.len() != crate::indicator_intelligence::FEATURE_COUNT {
                        return Err("invalid_indicator_feature_count".into());
                    }
                    let mut values = [0.0; crate::indicator_intelligence::FEATURE_COUNT];
                    for (index, raw) in raw_values.iter().enumerate() {
                        let value = match raw {
                            Value::Number(v) | Value::String(v) => v.parse::<f64>()
                                .map_err(|_| "invalid_indicator_feature_number")?,
                            _ => return Err("invalid_indicator_feature_type".into()),
                        };
                        if !value.is_finite() || !(-1.0..=1.0).contains(&value) {
                            return Err("indicator_feature_out_of_range".into());
                        }
                        values[index] = value;
                    }
                    // Keep both the entry-pattern cohort and the pooled regime cohort.
                    // Entry gates query the exact pattern bucket, while open-position
                    // supervision deliberately queries setup=0 because positions do not
                    // persist a mutable/reclassified pattern label.
                    let indicator_regime = indicator_regime as u8;
                    let opened_at_ms = number(row, "opened_at_ms")?;
                    if opened_at_ms.fract() != 0.0 || opened_at_ms <= 0.0 || opened_at_ms > closed_at_ms {
                        return Err("invalid_indicator_feature_open_timestamp".into());
                    }
                    let sample = |setup: u16| crate::indicator_intelligence::IndicatorTrainingSample {
                        key: crate::edge_optimizer::SetupKey { regime: indicator_regime, setup },
                        position_id: position_id.clone(), values, net_return_fraction,
                        opened_at_ms: opened_at_ms as u64,
                        closed_at_ms: closed_at_ms as u64,
                    };
                    indicator_samples.push(sample(setup as u16));
                    if setup != 0.0 {
                        indicator_samples.push(sample(0));
                    }
                }
                _ => return Err("invalid_indicator_features_object".into()),
            }
        }
        outcomes.push(crate::edge_optimizer::ClosedTradeOutcome {
            key, position_id, net_return_fraction, closed_at_ms: closed_at_ms as u64,
            manifest_digest,
        });
    }
    if outcomes.len() > limit {
        return Err("edge_history_page_exceeds_limit".into());
    }
    // Keyset pagination: the cursor is the last outcome_id of the page,
    // so a close committed between pages is picked up by the next fetch
    // instead of aborting the refresh on a changed total. A page that
    // claims more rows must carry the cursor to fetch them, and a page
    // with no rows cannot claim more.
    if has_more && outcomes.is_empty() {
        return Err("inconsistent_edge_history_pagination".into());
    }
    if next_cursor != last_outcome_id {
        return Err("inconsistent_edge_history_pagination".into());
    }
    Ok(PaperEdgeHistoryPage { outcomes, indicator_samples, next_cursor, has_more })
}

pub fn parse_recovery_snapshot(input: &str) -> Result<PaperRecoverySnapshot, String> {
    let root = Parser::new(input).finish()?;
    let root = object(&root)?;
    if string(root, "reconciliation")? != "passed" || string(root, "source")? != "postgresql_fill_ledger" {
        return Err("paper_ledger_not_reconciled".into());
    }
    let account = object(field(root, "account")?)?;
    let account_mode = string(account, "account_mode")?;
    let paused = boolean(account, "paused")?;
    let entries_frozen = boolean(account, "entries_frozen")?;
    let entry_freeze_cause = match account.get("entry_freeze_cause") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(value)) => value.clone(),
        Some(_) => return Err("recovery_field_not_string:entry_freeze_cause".into()),
    };
    let mut positions = Vec::new();
    for value in array(field(root, "positions")?)? {
        let p = object(value)?;
        let position_mode = string(p, "position_mode")?;
        if position_mode != "research" && position_mode != "validated" {
            return Err("invalid_recovered_position_mode".into());
        }
        let status = string(p, "status")?;
        if status != "open" && status != "closed" { return Err("invalid_recovered_position_status".into()); }
        let reduction = number(p, "requested_reduction_bps")?;
        if reduction.fract() != 0.0 || !(0.0..=10_000.0).contains(&reduction) {
            return Err("invalid_recovered_reduction_bps".into());
        }
        let entry_regime: Option<u8> = optional_exact_unsigned(p, "entry_regime")?;
        let entry_setup: Option<u16> = optional_exact_unsigned(p, "entry_setup")?;
        if entry_regime.is_some() != entry_setup.is_some() {
            return Err("invalid_recovered_entry_bucket".into());
        }
        positions.push(RecoveredPaperPosition {
            position_id: string(p, "position_id")?,
            mint: string(p, "mint")?,
            remaining_token_quantity: number(p, "remaining_token_quantity")?,
            remaining_cost_basis_sol: number(p, "remaining_cost_basis_sol")?,
            realized_net_pnl_sol: number(p, "realized_net_pnl_sol")?,
            closed: status == "closed",
            research_mode: position_mode == "research",
            exit_review_required: boolean(p, "exit_review_required")?,
            requested_reduction_bps: reduction as u16,
            entry_regime,
            entry_setup,
        });
    }
    let mut seen_idempotency_keys = Vec::new();
    for value in array(field(root, "seen_idempotency_keys")?)? {
        if let Value::String(key) = value { seen_idempotency_keys.push(key.clone()); }
        else { return Err("invalid_recovered_idempotency_key".into()); }
    }
    Ok(PaperRecoverySnapshot {
        account_mode, paused, entries_frozen, entry_freeze_cause, positions, seen_idempotency_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const SNAPSHOT: &str = r#"{"account":{"account_mode":"validated","paused":false,"entries_frozen":true},"positions":[{"position_id":"p-1","mint":"mint-1","position_mode":"validated","status":"open","remaining_token_quantity":"1.25","remaining_cost_basis_sol":"0.2","realized_net_pnl_sol":"-0.01","requested_reduction_bps":2500,"exit_review_required":true,"entry_regime":1,"entry_setup":3}],"seen_idempotency_keys":["entry-1","exit-1"],"reconciliation":"passed","source":"postgresql_fill_ledger"}"#;
    #[test]
    fn quant_research_parser_validates_chronological_reconciled_oos_series() {
        let json = r#"{"source":"postgresql_reconciled_paper_fill_ledger","method":"expanding_walk_forward_realized_closed_paper_ledger","status":"reported","eligible_closed_trades":600,"oos_selected_closed_trades":300,"oos_start_at_ms":1767225600000,"oos_calibration_before_ms":1767225500000,"graduation_passed":true,"graduation_failures":[],"selected_oos_series":[{"position_id":"p-1","regime":1,"setup":7,"bucket":"regime=1/setup=7","opened_at_ms":1767225500000,"closed_at":"2026-01-01T00:00:00+00:00","closed_at_ms":1767225600000,"net_return_fraction":0.08,"gross_return_fraction":0.10,"all_in_cost_fraction":0.02}]}"#;
        let evidence = parse_quant_research_evidence(json).unwrap();
        assert_eq!(evidence.status, "reported");
        assert!(evidence.graduation_passed);
        assert_eq!(evidence.selected_oos_series.len(), 1);
        assert_eq!(evidence.selected_oos_series[0].gross_return_fraction, Some(0.10));
        assert_eq!(evidence.selected_oos_series[0].all_in_cost_fraction, Some(0.02));
    }

    #[test]
    fn quant_research_parser_rejects_calibration_cutoff_after_oos_entry() {
        let json = r#"{"source":"postgresql_reconciled_paper_fill_ledger","method":"expanding_walk_forward_realized_closed_paper_ledger","status":"reported","eligible_closed_trades":600,"oos_selected_closed_trades":300,"oos_start_at_ms":1767225600000,"oos_calibration_before_ms":1767225500001,"graduation_passed":true,"graduation_failures":[],"selected_oos_series":[{"position_id":"p-1","regime":1,"setup":7,"bucket":"regime=1/setup=7","opened_at_ms":1767225500000,"closed_at":"2026-01-01T00:00:00+00:00","closed_at_ms":1767225600000,"net_return_fraction":0.08,"gross_return_fraction":0.10,"all_in_cost_fraction":0.02}]}"#;
        assert!(parse_quant_research_evidence(json).is_err());
    }

    #[test]
    fn quant_research_parser_rejects_non_reconciled_or_truncated_series() {
        let bad_cost = r#"{"source":"postgresql_reconciled_paper_fill_ledger","method":"expanding_walk_forward_realized_closed_paper_ledger","status":"reported","eligible_closed_trades":600,"oos_selected_closed_trades":300,"oos_start_at_ms":1767225600000,"graduation_passed":true,"graduation_failures":[],"selected_oos_series":[{"position_id":"p-1","regime":1,"setup":7,"bucket":"regime=1/setup=7","closed_at":"2026-01-01T00:00:00+00:00","closed_at_ms":1767225600000,"net_return_fraction":0.08,"gross_return_fraction":0.11,"all_in_cost_fraction":0.02}]}"#;
        assert!(parse_quant_research_evidence(bad_cost).is_err());
        let truncated = r#"{"source":"postgresql_reconciled_paper_fill_ledger","method":"expanding_walk_forward_realized_closed_paper_ledger","status":"row_cap_exceeded","eligible_closed_trades":null,"oos_selected_closed_trades":null,"oos_start_at_ms":null,"oos_calibration_before_ms":null,"graduation_passed":false,"graduation_failures":["quant_research_row_cap_exceeded"],"selected_oos_series":[]}"#;
        let truncated = parse_quant_research_evidence(truncated).unwrap();
        assert_eq!(truncated.status, "row_cap_exceeded");
        assert!(truncated.selected_oos_series.is_empty());
    }

    #[test]
    fn exit_reliability_parser_requires_paper_terminal_source_and_preserves_censoring() {
        let json = r#"{"source":"postgresql_paper_exit_intents","scope":"position_level_terminal_intent_outcomes","execution_semantics":"paper_model_intent_not_onchain_fill_probability","as_of_before_ms":null,"items":[{"regime":2,"setup":17,"successful_positions":55,"failed_positions":5,"censored_positions":10,"exit_intent_count":74,"latest_observed_at":"2026-12-26T12:00:00+00:00","latest_observed_at_ms":1798372800000}]}"#;
        let snapshot = parse_exit_reliability(json).unwrap();
        assert_eq!(snapshot.as_of_before_ms, None);
        assert_eq!(snapshot.items.len(), 1);
        assert_eq!(snapshot.items[0].regime, 2);
        assert_eq!(snapshot.items[0].setup, 17);
        assert_eq!(snapshot.items[0].successful_positions, 55);
        assert_eq!(snapshot.items[0].failed_positions, 5);
        assert_eq!(snapshot.items[0].censored_positions, 10);
        assert_eq!(snapshot.items[0].exit_intent_count, 74);
        assert!(snapshot.items[0].latest_observed_at.is_some());
        assert_eq!(snapshot.items[0].latest_observed_at_ms, Some(1_798_372_800_000));
    }

    #[test]
    fn exit_reliability_parser_preserves_pre_oos_cutoff() {
        let json = r#"{"source":"postgresql_paper_exit_intents","scope":"position_level_terminal_intent_outcomes","execution_semantics":"paper_model_intent_not_onchain_fill_probability","as_of_before_ms":1767225600000,"items":[]}"#;
        let snapshot = parse_exit_reliability(json).unwrap();
        assert_eq!(snapshot.as_of_before_ms, Some(1_767_225_600_000));
        assert!(snapshot.items.is_empty());
    }

    #[test]
    fn exit_reliability_parser_rejects_wrong_semantics_and_negative_counts() {
        let wrong = r#"{"source":"postgresql_paper_exit_intents","scope":"position_level_terminal_intent_outcomes","execution_semantics":"onchain_fill_probability","as_of_before_ms":null,"items":[]}"#;
        assert!(parse_exit_reliability(wrong).is_err());
        let negative = r#"{"source":"postgresql_paper_exit_intents","scope":"position_level_terminal_intent_outcomes","execution_semantics":"paper_model_intent_not_onchain_fill_probability","as_of_before_ms":null,"items":[{"regime":2,"setup":17,"successful_positions":-1,"failed_positions":0,"censored_positions":0,"exit_intent_count":1,"latest_observed_at":null}]}"#;
        assert!(parse_exit_reliability(negative).is_err());
    }


    #[test]
    fn round_trip_quote_requires_fresh_complete_simulated_execution_for_paper() {
        let quote = JupiterRoundTripQuote {
            quote_id: 7,
            mint: "So11111111111111111111111111111111111111112".into(),
            age_ms: 500,
            quote_size_lamports: 100_000_000,
            buy_input_raw: 100_000_000,
            buy_output_raw: 1_000_000_000,
            sell_input_raw: 1_000_000_000,
            sell_output_lamports: 110_000_000,
            buy_router: "jupiter".into(),
            sell_router: "jupiter".into(),
            buy_price_impact_pct: 0.2,
            sell_price_impact_pct: 0.2,
            network_fees_complete: true,
            transfer_fee_complete: true,
            quote_only: false,
            transaction_built: true,
            simulated: true,
            execution_ready: true,
            indicative_only: false,
            token_decimals: Some(9),
            token_decimals_verified: true,
            buy_signature_fee_lamports: Some(5_000),
            buy_priority_fee_lamports: Some(1_000),
            buy_rent_fee_lamports: Some(0),
            sell_signature_fee_lamports: Some(5_000),
            sell_priority_fee_lamports: Some(1_000),
            sell_rent_fee_lamports: Some(0),
            buy_jito_tip_lamports: Some(0),
            sell_jito_tip_lamports: Some(0),
        };
        let assessment = assess_jupiter_round_trip_quote(&quote).unwrap();
        assert!(assessment.paper_simulation_eligible);
        assert!(!assessment.entry_eligible);

        let mut indicative = quote.clone();
        indicative.quote_only = true;
        indicative.indicative_only = true;
        let assessment = assess_jupiter_round_trip_quote(&indicative).unwrap();
        assert!(!assessment.paper_simulation_eligible);
        assert!(!assessment.entry_eligible);

        let mut missing_fees = quote.clone();
        missing_fees.sell_priority_fee_lamports = None;
        let assessment = assess_jupiter_round_trip_quote(&missing_fees).unwrap();
        assert!(!assessment.paper_simulation_eligible);

        let mut stale = quote;
        stale.age_ms = 3_001;
        let assessment = assess_jupiter_round_trip_quote(&stale).unwrap();
        assert!(!assessment.paper_simulation_eligible);
    }

    #[test]
    fn quote_only_exit_never_qualifies_as_a_paper_execution() {
        let body = r#"{"mint":"So11111111111111111111111111111111111111112",
            "token_amount_raw":"2000000000","token_decimals":9,
            "token_decimals_verified":true,"transfer_fee_complete":true,
            "age_ms":100,"network_fees_complete":true,"quote_only":true,
            "transaction_built":false,"simulated":false,"execution_ready":false,
            "indicative_only":true,
            "sell":{"in_amount":"2000000000","out_amount":"102000000",
                "router":"jupiter","price_impact_pct":0.2,
                "signature_fee_lamports":5000,"priority_fee_lamports":1000,
                "rent_fee_lamports":0,"jito_tip_lamports":0}}"#;
        let quote = parse_jupiter_position_exit_quote(body).unwrap();
        assert!(!paper_exit_quote_execution_ready(&quote));
    }

    #[test]
    fn parses_fresh_exact_quantity_paper_exit_quote_and_rejects_mismatch() {
        let body = r#"{"mint":"So11111111111111111111111111111111111111112",
            "token_amount_raw":"2000000000","token_decimals":9,
            "token_decimals_verified":true,"transfer_fee_complete":true,
            "age_ms":100,"network_fees_complete":true,"quote_only":true,
            "transaction_built":false,"simulated":false,"execution_ready":false,
            "indicative_only":true,
            "sell":{"in_amount":"2000000000","out_amount":"102000000",
                "router":"jupiter","price_impact_pct":0.2,
                "signature_fee_lamports":5000,"priority_fee_lamports":1000,
                "rent_fee_lamports":0,"jito_tip_lamports":0}}"#;
        let quote = parse_jupiter_position_exit_quote(body).unwrap();
        assert_eq!(quote.token_amount_raw, 2_000_000_000);
        assert_eq!(quote.out_amount_lamports, 102_000_000);
        assert!(quote.transfer_fee_complete);
        let mismatch = body.replace("\"in_amount\":\"2000000000\"", "\"in_amount\":\"1000000000\"");
        assert!(parse_jupiter_position_exit_quote(&mismatch).is_err());
        let incomplete_fees = body.replace("\"network_fees_complete\":true", "\"network_fees_complete\":false");
        assert!(parse_jupiter_position_exit_quote(&incomplete_fees).is_err());
        let missing_jito = body.replace("jito_tip_lamports", "missing_jito_tip_lamports");
        assert!(parse_jupiter_position_exit_quote(&missing_jito).is_err());
    }

    #[test]
    fn parses_fresh_curve_round_trip_quote_and_rejects_stale_or_wrong_venue() {
        let body = r#"{"venue":"pump_bonding_curve","quote_id":11,
            "mint":"So11111111111111111111111111111111111111112",
            "curve_address":"6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
            "slot":123456,"age_ms":250,"quote_size_lamports":30000000,
            "sell_output_lamports":29100000,"sell_price_impact_pct":"0.4",
            "network_fees_complete":true,"transfer_fee_complete":true,
            "quote_only":true,"transaction_built":false,"simulated":false,
            "execution_ready":false,"indicative_only":true}"#;
        let quote = parse_curve_round_trip_quote(body).unwrap();
        assert_eq!(quote.sell_output_lamports, 29_100_000);
        assert_eq!(quote.age_ms, 250);
        assert!(!quote.execution_ready);
        let stale = body.replace("\"age_ms\":250", "\"age_ms\":3001");
        assert!(parse_curve_round_trip_quote(&stale).is_err());
        let wrong_venue = body.replace("pump_bonding_curve", "jupiter");
        assert!(parse_curve_round_trip_quote(&wrong_venue).is_err());
        // Graduated boost pool: PumpSwap venue, pool address carried in
        // curve_address, same bar.
        let pumpswap = body.replace("pump_bonding_curve", "pumpswap");
        let quote = parse_curve_round_trip_quote(&pumpswap).unwrap();
        assert_eq!(quote.sell_output_lamports, 29_100_000);
        assert!(!quote.execution_ready);
        let incomplete = body.replace(
            "\"network_fees_complete\":true", "\"network_fees_complete\":false");
        assert!(parse_curve_round_trip_quote(&incomplete).is_err());
    }

    fn indicative_round_trip(sell_output_lamports: u64, age_ms: u64) -> JupiterRoundTripQuote {
        JupiterRoundTripQuote {
            quote_id: 7,
            mint: "So11111111111111111111111111111111111111112".into(),
            age_ms,
            quote_size_lamports: 100_000_000,
            buy_input_raw: 100_000_000,
            buy_output_raw: 1_000_000_000,
            sell_input_raw: 1_000_000_000,
            sell_output_lamports,
            buy_router: "jupiter".into(),
            sell_router: "jupiter".into(),
            buy_price_impact_pct: 0.2,
            sell_price_impact_pct: 0.2,
            network_fees_complete: true,
            transfer_fee_complete: true,
            quote_only: true,
            transaction_built: false,
            simulated: false,
            execution_ready: false,
            indicative_only: true,
            token_decimals: Some(9),
            token_decimals_verified: true,
            buy_signature_fee_lamports: Some(5_000),
            buy_priority_fee_lamports: Some(1_000),
            buy_rent_fee_lamports: Some(0),
            sell_signature_fee_lamports: Some(5_000),
            sell_priority_fee_lamports: Some(1_000),
            sell_rent_fee_lamports: Some(0),
            buy_jito_tip_lamports: Some(0),
            sell_jito_tip_lamports: Some(0),
        }
    }

    #[test]
    fn conservative_quote_model_measures_cost_and_stays_fail_closed() {
        // A synthetic +10% round trip is still only a fee-and-slippage cost.
        // It does not authorize a PAPER model without an expected edge that clears that cost.
        let mut quote = indicative_round_trip(110_000_000, 500);
        let unpriced = assess_jupiter_round_trip_quote_model(&quote, None, None, false).unwrap();
        assert!(!unpriced.paper_model_eligible);
        assert!(unpriced.reasons.contains(&"expected_net_edge_missing"));
        assert!(unpriced.round_trip_cost_fraction.unwrap() >= 0.01);
        assert_eq!(unpriced.slippage_reserve_bps_per_leg, 50);
        let covered = assess_jupiter_round_trip_quote_model(&quote, Some(0.08), Some(0.01), false).unwrap();
        assert!(covered.paper_model_eligible);
        // The same indicative quote remains ineligible for the strict transaction-simulation gate.
        assert!(!assess_jupiter_round_trip_quote(&quote).unwrap().paper_simulation_eligible);

        quote.age_ms = 3_001;
        let stale = assess_jupiter_round_trip_quote_model(&quote, Some(0.08), Some(0.01), false).unwrap();
        assert!(!stale.paper_model_eligible);
        assert!(stale.reasons.contains(&"quote_stale"));
        quote.age_ms = 500;
        quote.sell_priority_fee_lamports = None;
        let missing_fees = assess_jupiter_round_trip_quote_model(&quote, Some(0.08), Some(0.01), false).unwrap();
        assert!(!missing_fees.paper_model_eligible);
        assert!(missing_fees.reasons.contains(&"round_trip_cost_unmeasured"));
        quote.sell_priority_fee_lamports = Some(1_000);
        quote.transfer_fee_complete = false;
        assert!(!assess_jupiter_round_trip_quote_model(&quote, Some(0.08), Some(0.01), false).unwrap().paper_model_eligible);
        quote.transfer_fee_complete = true;
        quote.sell_output_lamports = 100_000_000;
        let flat = assess_jupiter_round_trip_quote_model(&quote, Some(0.005), Some(0.005), false).unwrap();
        assert!(!flat.paper_model_eligible);
        assert!(flat.reasons.contains(&"expected_net_edge_not_positive"));
    }

    #[test]
    fn realistic_negative_round_trip_opens_only_when_expected_net_edge_clears_cost() {
        // Sell returns 99% of the buy notional: an instant round trip is a loss, plus fees and 100 bps reserve.
        let quote = indicative_round_trip(99_000_000, 400);
        let model = assess_jupiter_round_trip_quote_model(&quote, Some(0.08), Some(0.01), false).unwrap();
        assert!(model.route_return_pct < 0.0);
        assert!(model.stressed_net_return_pct.unwrap() < 0.0);
        let cost = model.round_trip_cost_fraction.unwrap();
        assert!(cost > 0.02 && cost < 0.03, "measured cost {cost} should be the loss plus fees and reserve");
        assert!(model.paper_model_eligible, "positive expected edge must clear a realistic round-trip cost");
        assert!(model.reasons.is_empty());

        let thin = assess_jupiter_round_trip_quote_model(&quote, Some(0.02), Some(0.01), false).unwrap();
        assert!(!thin.paper_model_eligible);
        assert!(thin.reasons.contains(&"expected_net_edge_not_positive"));

        let missing_edge = assess_jupiter_round_trip_quote_model(&quote, None, Some(0.01), false).unwrap();
        assert!(!missing_edge.paper_model_eligible);
        assert!(missing_edge.reasons.contains(&"expected_net_edge_missing"));
        assert!(!jupiter_round_trip_quote_model_eligible(None, Some(0.08), Some(0.01), false));

        // PAPER calibration mode (D1): a missing edge is excused only when
        // the mode allows it, and only while the measured cost stays
        // admissible. A stale quote or an over-ceiling cost still fails.
        let calibrated = assess_jupiter_round_trip_quote_model(&quote, None, Some(0.01), true).unwrap();
        assert!(calibrated.paper_model_eligible);
        assert!(calibrated.reasons.is_empty());
        assert!(jupiter_round_trip_quote_model_eligible(Some(&quote), None, Some(0.01), true));
        assert!(!jupiter_round_trip_quote_model_eligible(Some(&quote), None, Some(0.01), false));
        let calibrated_no_buffer = assess_jupiter_round_trip_quote_model(&quote, None, None, true).unwrap();
        assert!(calibrated_no_buffer.paper_model_eligible);
        let calibrated_edge_set = assess_jupiter_round_trip_quote_model(&quote, Some(0.08), None, true).unwrap();
        assert!(!calibrated_edge_set.paper_model_eligible);
        assert!(calibrated_edge_set.reasons.contains(&"expected_net_edge_missing"));

        let mut stale = quote.clone();
        stale.age_ms = 3_001;
        let stale = assess_jupiter_round_trip_quote_model(&stale, Some(0.08), Some(0.01), false).unwrap();
        assert!(!stale.paper_model_eligible);
        assert!(stale.reasons.contains(&"quote_stale"));

        // 24% route loss plus the 1% reserve exceeds the 20% strategy cost ceiling
        // even when the expected gross edge is large, and also sits under the 40% allocator ceiling.
        let expensive = indicative_round_trip(76_000_000, 400);
        let expensive = assess_jupiter_round_trip_quote_model(&expensive, Some(0.90), Some(0.01), false).unwrap();
        assert!(expensive.round_trip_cost_fraction.unwrap() > 0.20);
        assert!(
            expensive.round_trip_cost_fraction.unwrap()
                < crate::portfolio_allocator::MAX_FEE_DRAG
        );
        assert!(!expensive.paper_model_eligible);
        assert!(expensive.reasons.contains(&"round_trip_cost_exceeds_limit"));
        // Calibration mode does not excuse an over-ceiling cost.
        let expensive_quote = indicative_round_trip(76_000_000, 400);
        let calibrated_expensive = assess_jupiter_round_trip_quote_model(&expensive_quote, Some(0.90), Some(0.01), true).unwrap();
        assert!(!calibrated_expensive.paper_model_eligible);
        assert!(calibrated_expensive.reasons.contains(&"round_trip_cost_exceeds_limit"));

        let beyond_allocator = indicative_round_trip(50_000_000, 400);
        let beyond_allocator = assess_jupiter_round_trip_quote_model(
            &beyond_allocator, Some(0.95), Some(0.01),
         false).unwrap();
        assert!(beyond_allocator.round_trip_cost_fraction.unwrap() > crate::portfolio_allocator::MAX_FEE_DRAG);
        assert!(!beyond_allocator.paper_model_eligible);
        assert!(beyond_allocator.reasons.contains(&"round_trip_cost_exceeds_limit"));
    }

    fn pumpswap_round_trip(age_ms: u64) -> PumpswapRoundTripQuote {
        // 0.1 SOL in, 99,470,150 lamports back after venue + transfer fees:
        // route loss 0.52985%, known network fees 10,000 lamports, 1% reserve.
        PumpswapRoundTripQuote {
            quote_input_raw: 100_000_000,
            buy_base_gross_raw: 1_000_000_000,
            buy_transfer_fee_raw: 0,
            base_received_raw: 1_000_000_000,
            sell_transfer_fee_raw: 0,
            base_delivered_to_pool_raw: 1_000_000_000,
            sell_quote_gross_raw: 99_500_000,
            buy_protocol_fee_raw: 20_000,
            buy_lp_fee_raw: 5_000,
            buy_creator_fee_raw: 5_000,
            sell_protocol_fee_raw: 19_900,
            sell_lp_fee_raw: 4_975,
            sell_creator_fee_raw: 4_975,
            sell_quote_net_raw: 99_470_150,
            trading_net_pnl_raw: -529_850,
            trading_net_return_bps: -53,
            buy_network_fee_raw: Some(5_000),
            sell_network_fee_raw: Some(5_000),
            buy_priority_fee_raw: Some(2_000),
            sell_priority_fee_raw: Some(2_000),
            buy_jito_tip_raw: Some(0),
            sell_jito_tip_raw: Some(0),
            buy_rent_deposit_raw: Some(0),
            sell_rent_deposit_raw: Some(0),
            cash_requirements_complete: Some(true),
            costs_complete: true,
            execution_ready: false,
            quote_age_ms: age_ms,
        }
    }

    #[test]
    fn pumpswap_cost_components_split_fixed_chain_fees_from_variable_route_cost() {
        let quote = pumpswap_round_trip(60_000);
        let full = pumpswap_round_trip_cost_components(&quote, 100_000_000.0).unwrap();
        assert!((full.fixed_cost_sol - 0.000014).abs() < 1e-15);
        assert!((full.variable_cost_fraction - 0.0152985).abs() < 1e-12);

        let half = pumpswap_round_trip_cost_components(&quote, 50_000_000.0).unwrap();
        assert!((half.variable_cost_fraction - full.variable_cost_fraction).abs() < 1e-12);
        assert!((half.fixed_cost_sol - full.fixed_cost_sol).abs() < 1e-15);
        let full_cost = pumpswap_round_trip_cost_fraction(&quote, 100_000_000.0).unwrap();
        let half_cost = pumpswap_round_trip_cost_fraction(&quote, 50_000_000.0).unwrap();
        assert!(half_cost > full_cost);
        assert!((half_cost - (half.variable_cost_fraction + half.fixed_cost_sol / 0.05)).abs() < 1e-12);
    }

    #[test]
    fn pumpswap_cost_components_fail_closed_when_fixed_fee_or_cash_evidence_missing() {
        let mut missing_tip = pumpswap_round_trip(60_000);
        missing_tip.sell_jito_tip_raw = None;
        assert!(pumpswap_round_trip_cost_components(&missing_tip, 100_000_000.0).is_none());

        let mut missing_rent_proof = pumpswap_round_trip(60_000);
        missing_rent_proof.cash_requirements_complete = Some(false);
        missing_rent_proof.buy_rent_deposit_raw = None;
        assert!(pumpswap_round_trip_cost_components(&missing_rent_proof, 100_000_000.0).is_none());
    }

    #[test]
    fn jupiter_declared_jito_tip_is_charged_and_asymmetry_fails_closed() {
        // Explicit zero tip (declared no-bundle policy) keeps the model
        // eligible; a real tip is charged to the round-trip cost.
        let mut quote = indicative_round_trip(99_500_000, 500);
        let zero_tip_cost = jupiter_round_trip_cost_fraction(&quote, 100_000_000.0).unwrap();
        quote.buy_jito_tip_lamports = Some(100_000);
        quote.sell_jito_tip_lamports = Some(100_000);
        let tipped_cost = jupiter_round_trip_cost_fraction(&quote, 100_000_000.0).unwrap();
        assert!((tipped_cost - zero_tip_cost - 0.002).abs() < 1e-12);
        // One leg declared, the other missing: incomplete evidence.
        quote.sell_jito_tip_lamports = None;
        assert!(jupiter_round_trip_cost_fraction(&quote, 100_000_000.0).is_none());
        let model = assess_jupiter_round_trip_quote_model(
            &quote, Some(0.08), Some(0.01), false,
        ).unwrap();
        assert!(!model.paper_model_eligible);
        assert!(model.reasons.contains(&"network_fees_incomplete"));
        // Legacy producer without the field on either leg: previous
        // behaviour, governed by network_fees_complete, no invented zero.
        quote.buy_jito_tip_lamports = None;
        assert_eq!(
            jupiter_round_trip_cost_fraction(&quote, 100_000_000.0).unwrap(),
            zero_tip_cost,
        );
    }

    #[test]
    fn exit_fee_fraction_includes_declared_jito_tip() {
        let body = r#"{"mint":"So11111111111111111111111111111111111111112",
            "token_amount_raw":"2000000000","token_decimals":9,
            "token_decimals_verified":true,"transfer_fee_complete":true,
            "age_ms":100,"network_fees_complete":true,"quote_only":true,
            "transaction_built":false,"simulated":false,"execution_ready":false,
            "indicative_only":true,
            "sell":{"in_amount":"2000000000","out_amount":"100000000",
                "router":"jupiter","price_impact_pct":0.2,
                "signature_fee_lamports":5000,"priority_fee_lamports":1000,
                "rent_fee_lamports":2000,"jito_tip_lamports":92000}}"#;
        let quote = parse_jupiter_position_exit_quote(body).unwrap();
        // (5_000 + 1_000 + 2_000 + 92_000) / (100_000_000 * 0.995)
        let expected = 100_000.0 / 99_500_000.0;
        assert!((paper_exit_quote_fee_fraction(&quote).unwrap() - expected).abs() < 1e-15);
        let mut undeclared = quote.clone();
        undeclared.jito_tip_lamports = None;
        assert!(paper_exit_quote_fee_fraction(&undeclared).is_none());
    }

    #[test]
    fn pumpswap_cash_requirements_gate_rent_evidence() {
        let notional = 100_000_000.0;
        // Producer-declared incomplete cash with unknown rent: ineligible,
        // cost unmeasured (the current collector producer emits exactly
        // this shape until it measures ATA rent).
        let mut unknown_rent = pumpswap_round_trip(60_000);
        unknown_rent.cash_requirements_complete = Some(false);
        unknown_rent.buy_rent_deposit_raw = None;
        unknown_rent.sell_rent_deposit_raw = None;
        let model = assess_pumpswap_round_trip_quote_model(
            &unknown_rent, notional, Some(0.08), Some(0.01), false,
        ).unwrap();
        assert!(!model.paper_model_eligible);
        assert!(model.reasons.contains(&"cash_requirements_incomplete"));
        assert!(model.round_trip_cost_fraction.is_none());
        // Non-zero rent without a complete-cash declaration also fails.
        let mut nonzero_rent = pumpswap_round_trip(60_000);
        nonzero_rent.cash_requirements_complete = Some(false);
        nonzero_rent.buy_rent_deposit_raw = Some(2_039_280);
        nonzero_rent.sell_rent_deposit_raw = Some(0);
        assert!(!assess_pumpswap_round_trip_quote_model(
            &nonzero_rent, notional, Some(0.08), Some(0.01), false,
        ).unwrap().paper_model_eligible);
        // Proven zero rent satisfies the gate even if the flag is false.
        let mut zero_rent = pumpswap_round_trip(60_000);
        zero_rent.cash_requirements_complete = Some(false);
        assert!(assess_pumpswap_round_trip_quote_model(
            &zero_rent, notional, Some(0.08), Some(0.01), false,
        ).unwrap().paper_model_eligible);
        // Legacy payload without the field keeps previous behaviour.
        let mut legacy = pumpswap_round_trip(60_000);
        legacy.cash_requirements_complete = None;
        legacy.buy_rent_deposit_raw = None;
        legacy.sell_rent_deposit_raw = None;
        assert!(assess_pumpswap_round_trip_quote_model(
            &legacy, notional, Some(0.08), Some(0.01), false,
        ).unwrap().paper_model_eligible);
    }

    #[test]
    fn pumpswap_quote_model_measures_cost_and_stays_fail_closed() {
        let quote = pumpswap_round_trip(60_000);
        let notional = quote.quote_input_raw as f64;
        let model = assess_pumpswap_round_trip_quote_model(
            &quote, notional, Some(0.08), Some(0.01),
         false)
        .unwrap();
        assert!(model.route_return_pct < 0.0);
        assert!(model.stressed_net_return_pct.unwrap() < 0.0);
        let cost = model.round_trip_cost_fraction.unwrap();
        assert!(
            cost > 0.015 && cost < 0.016,
            "measured cost {cost} should be the route loss plus fees and reserve"
        );
        assert!(
            model.paper_model_eligible,
            "positive expected edge must clear a realistic PumpSwap round-trip cost"
        );
        assert!(model.reasons.is_empty());
        assert_eq!(model.slippage_reserve_bps_per_leg, 50);
        assert!(pumpswap_round_trip_quote_model_eligible(
            Some(&quote),
            notional,
            Some(0.08),
            Some(0.01)
        , false));

        let unpriced =
            assess_pumpswap_round_trip_quote_model(&quote, notional, None, None, false).unwrap();
        assert!(!unpriced.paper_model_eligible);
        assert!(unpriced.reasons.contains(&"expected_net_edge_missing"));
        assert!(!pumpswap_round_trip_quote_model_eligible(None, notional, Some(0.08), Some(0.01), false));

        // PAPER calibration mode (D1): same exemption as Jupiter — a missing
        // edge is excused only when the mode allows it, never a missing
        // buffer, and never an over-ceiling or unmeasured cost.
        let calibrated =
            assess_pumpswap_round_trip_quote_model(&quote, notional, None, Some(0.01), true).unwrap();
        assert!(calibrated.paper_model_eligible);
        assert!(calibrated.reasons.is_empty());
        assert!(pumpswap_round_trip_quote_model_eligible(Some(&quote), notional, None, Some(0.01), true));
        assert!(!pumpswap_round_trip_quote_model_eligible(Some(&quote), notional, None, Some(0.01), false));
        let calibrated_edge_set =
            assess_pumpswap_round_trip_quote_model(&quote, notional, Some(0.08), None, true).unwrap();
        assert!(!calibrated_edge_set.paper_model_eligible);
        assert!(calibrated_edge_set.reasons.contains(&"expected_net_edge_missing"));

        let thin = assess_pumpswap_round_trip_quote_model(
            &quote, notional, Some(0.02), Some(0.01),
         false)
        .unwrap();
        assert!(!thin.paper_model_eligible);
        assert!(thin.reasons.contains(&"expected_net_edge_not_positive"));

        // A fill larger than the quoted input is unmeasured at that size:
        // the route loss at the smaller quote size is not a bound for it.
        let oversized = assess_pumpswap_round_trip_quote_model(
            &quote,
            notional * 2.0,
            Some(0.08),
            Some(0.01),
         false)
        .unwrap();
        assert!(!oversized.paper_model_eligible);
        assert!(oversized.reasons.contains(&"round_trip_cost_unmeasured"));
        assert!(oversized.round_trip_cost_fraction.is_none());

        // A smaller fill is a larger fee fraction, but still eligible here.
        let smaller = assess_pumpswap_round_trip_quote_model(
            &quote,
            notional / 2.0,
            Some(0.08),
            Some(0.01),
         false)
        .unwrap();
        assert!(smaller.paper_model_eligible);
        assert!(smaller.round_trip_cost_fraction.unwrap() > cost);

        let stale = pumpswap_round_trip(MAX_PUMPSWAP_ROUTE_QUOTE_AGE_MS + 1);
        let stale = assess_pumpswap_round_trip_quote_model(
            &stale, notional, Some(0.08), Some(0.01),
         false)
        .unwrap();
        assert!(!stale.paper_model_eligible);
        assert!(stale.reasons.contains(&"quote_stale"));

        let mut missing_fees = pumpswap_round_trip(60_000);
        missing_fees.sell_network_fee_raw = None;
        let missing_fees = assess_pumpswap_round_trip_quote_model(
            &missing_fees, notional, Some(0.08), Some(0.01),
         false)
        .unwrap();
        assert!(!missing_fees.paper_model_eligible);
        assert!(missing_fees.reasons.contains(&"network_fees_incomplete"));
        assert!(missing_fees.reasons.contains(&"execution_costs_incomplete"));
        assert!(missing_fees.reasons.contains(&"round_trip_cost_unmeasured"));

        let mut costs_flag_false = pumpswap_round_trip(60_000);
        costs_flag_false.costs_complete = false;
        let costs_flag_false = assess_pumpswap_round_trip_quote_model(
            &costs_flag_false, notional, Some(0.08), Some(0.01), false)
        .unwrap();
        assert!(!costs_flag_false.paper_model_eligible);
        assert!(costs_flag_false.reasons.contains(&"execution_costs_incomplete"));
        assert!(costs_flag_false.reasons.contains(&"round_trip_cost_unmeasured"));

        let mut missing_priority = pumpswap_round_trip(60_000);
        missing_priority.buy_priority_fee_raw = None;
        missing_priority.costs_complete = false;
        let missing_priority = assess_pumpswap_round_trip_quote_model(
            &missing_priority, notional, Some(0.08), Some(0.01), false)
        .unwrap();
        assert!(!missing_priority.paper_model_eligible);
        assert!(missing_priority.reasons.contains(&"priority_fees_incomplete"));
        assert!(missing_priority.reasons.contains(&"execution_costs_incomplete"));
        assert!(missing_priority.reasons.contains(&"round_trip_cost_unmeasured"));

        let mut missing_tip = pumpswap_round_trip(60_000);
        missing_tip.sell_jito_tip_raw = None;
        missing_tip.costs_complete = false;
        let missing_tip = assess_pumpswap_round_trip_quote_model(
            &missing_tip, notional, Some(0.08), Some(0.01), false)
        .unwrap();
        assert!(!missing_tip.paper_model_eligible);
        assert!(missing_tip.reasons.contains(&"jito_tips_incomplete"));
        assert!(missing_tip.reasons.contains(&"execution_costs_incomplete"));

        // 24% route loss plus the 1% reserve exceeds the 20% strategy cost ceiling.
        let mut expensive = pumpswap_round_trip(60_000);
        expensive.sell_quote_gross_raw = 76_000_000;
        expensive.sell_quote_net_raw = 76_000_000 - 29_850;
        expensive.trading_net_pnl_raw =
            expensive.sell_quote_net_raw as i64 - expensive.quote_input_raw as i64;
        expensive.trading_net_return_bps =
            (expensive.trading_net_pnl_raw * 10_000) / expensive.quote_input_raw as i64;
        let expensive = assess_pumpswap_round_trip_quote_model(
            &expensive, notional, Some(0.90), Some(0.01),
         false)
        .unwrap();
        assert!(expensive.round_trip_cost_fraction.unwrap() > 0.20);
        assert!(expensive.round_trip_cost_fraction.unwrap() < crate::portfolio_allocator::MAX_FEE_DRAG);
        assert!(!expensive.paper_model_eligible);
        assert!(expensive.reasons.contains(&"round_trip_cost_exceeds_limit"));
    }

    #[test]
    fn pumpswap_quote_model_rejects_unreconciled_collector_arithmetic() {
        let notional = 100_000_000.0;
        let mut tampered_pnl = pumpswap_round_trip(60_000);
        tampered_pnl.trading_net_pnl_raw += 1;
        assert_eq!(
            assess_pumpswap_round_trip_quote_model(&tampered_pnl, notional, Some(0.08), Some(0.01), false)
                .unwrap_err(),
            "invalid_pumpswap_round_trip_quote"
        );

        let mut net_above_gross = pumpswap_round_trip(60_000);
        net_above_gross.sell_quote_net_raw = net_above_gross.sell_quote_gross_raw + 1;
        assert!(assess_pumpswap_round_trip_quote_model(
            &net_above_gross, notional, Some(0.08), Some(0.01)
        , false)
        .is_err());

        let mut fee_mismatch = pumpswap_round_trip(60_000);
        fee_mismatch.sell_creator_fee_raw += 1;
        assert!(assess_pumpswap_round_trip_quote_model(
            &fee_mismatch, notional, Some(0.08), Some(0.01)
        , false)
        .is_err());

        let mut lost_base = pumpswap_round_trip(60_000);
        lost_base.base_received_raw -= 1;
        assert!(assess_pumpswap_round_trip_quote_model(
            &lost_base,
            notional,
            Some(0.08),
            Some(0.01)
        , false)
        .is_err());
    }

    #[test]
    fn quote_only_exit_model_requires_exact_mint_quantity_and_complete_costs() {
        let body = r#"{"mint":"So11111111111111111111111111111111111111112",
            "token_amount_raw":"2000000000","token_decimals":9,
            "token_decimals_verified":true,"transfer_fee_complete":true,
            "age_ms":100,"network_fees_complete":true,"quote_only":true,
            "transaction_built":false,"simulated":false,"execution_ready":false,
            "indicative_only":true,
            "sell":{"in_amount":"2000000000","out_amount":"102000000",
                "router":"jupiter","price_impact_pct":0.2,
                "signature_fee_lamports":5000,"priority_fee_lamports":1000,
                "rent_fee_lamports":0,"jito_tip_lamports":0}}"#;
        let quote = parse_jupiter_position_exit_quote(body).unwrap();
        assert!(paper_exit_quote_model_eligible(
            &quote, "So11111111111111111111111111111111111111112", 2_000_000_000,
        ));
        assert!(!paper_exit_quote_model_eligible(
            &quote, "11111111111111111111111111111111", 2_000_000_000,
        ));
        assert!(!paper_exit_quote_model_eligible(
            &quote, "So11111111111111111111111111111111111111112", 1_000_000_000,
        ));
    }

    #[test] fn parses_reconciled_snapshot_and_negative_pnl() {
        let s = parse_recovery_snapshot(SNAPSHOT).unwrap();
        assert_eq!(s.positions.len(), 1);
        assert_eq!(s.positions[0].realized_net_pnl_sol, -0.01);
        assert_eq!(s.positions[0].requested_reduction_bps, 2500);
        assert_eq!(s.positions[0].entry_regime, Some(1));
        assert_eq!(s.positions[0].entry_setup, Some(3));
        assert!(s.entries_frozen);
        assert_eq!(s.seen_idempotency_keys.len(), 2);
    }

    #[test] fn snapshot_position_without_entry_bucket_restores_pooled_fallback() {
        // Legacy positions (opened before the bucket was persisted) carry no
        // bucket fields at all; a half bucket is rejected fail-closed.
        let legacy = SNAPSHOT.replace(",\"entry_regime\":1,\"entry_setup\":3", "");
        let s = parse_recovery_snapshot(&legacy).unwrap();
        assert_eq!(s.positions[0].entry_regime, None);
        assert_eq!(s.positions[0].entry_setup, None);
        let half = SNAPSHOT.replace(",\"entry_setup\":3", "");
        assert!(parse_recovery_snapshot(&half).is_err());
        let out_of_range = SNAPSHOT.replace("\"entry_regime\":1", "\"entry_regime\":256");
        assert!(parse_recovery_snapshot(&out_of_range).is_err());
    }
    #[test] fn rejects_unreconciled_or_malformed_snapshot() {
        assert!(parse_recovery_snapshot(r#"{"reconciliation":"failed"}"#).is_err());
        assert!(parse_recovery_snapshot(r#"{"reconciliation":"passed","source":"postgresql_fill_ledger","account":{"account_mode":"validated","paused":false,"entries_frozen":false},"positions":[],"seen_idempotency_keys":[],"extra":NaN}"#).is_err());
        assert!(parse_recovery_snapshot(&SNAPSHOT.replace("\"1.25\"", "\"NaN\"")).is_err());
    }
    #[test] fn parses_learner_snapshot_envelope_and_rejects_mismatch() {
        let document = "{\"version\":1,\"last_edge_outcome_id\":null,\
            \"net_edge\":{\"version\":1,\"total_recorded\":0,\"last_closed_at_ms\":0,\
            \"seen_position_ids\":[],\"buckets\":[]},\
            \"indicator\":{\"version\":1,\"last_closed_at_ms\":0,\"buckets\":[]}}";
        let envelope = format!(
            "{{\"version\":1,\"snapshot_json\":\"{}\",\"last_edge_outcome_id\":null,\"recorded_count\":0}}",
            document.replace('\\', "\\\\").replace('"', "\\\""),
        );
        let snapshot = parse_learner_snapshot(&envelope).unwrap();
        assert_eq!(snapshot.snapshot_json, document);
        assert_eq!(snapshot.last_edge_outcome_id, None);
        assert_eq!(snapshot.recorded_count, 0);
        assert!(parse_learner_snapshot(
            &envelope.replacen("\"version\":1", "\"version\":2", 1)
        ).is_err());
        assert!(parse_learner_snapshot(
            &envelope.replacen("\"recorded_count\":0", "\"recorded_count\":-1", 1)
        ).is_err());
        assert!(parse_learner_snapshot(
            "{\"version\":1,\"snapshot_json\":\"not json\",\"last_edge_outcome_id\":null,\"recorded_count\":0}"
        ).is_err());
    }
    #[test] fn parses_paginated_reconciled_edge_history() {
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":2,"has_more":true,"next_cursor":2,
            "outcomes":[
              {"outcome_id":1,"position_id":"closed-1","regime":2,"setup":17,"net_return_fraction":"0.0125","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","opened_at_ms":900,"closed_at_ms":1000},
              {"outcome_id":2,"position_id":"closed-2","regime":2,"setup":17,"net_return_fraction":"-0.004","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":2000}
            ]}"#;
        let page = parse_edge_history_page(body).unwrap();
        assert_eq!(page.outcomes.len(), 2);
        assert_eq!(page.next_cursor, Some(2));
        assert!(page.has_more);
        assert_eq!(page.outcomes[0].key.regime, 2);
        assert_eq!(page.outcomes[1].net_return_fraction, -0.004);
    }

    #[test] fn restores_indicator_training_vectors_from_reconciled_history() {
        let values = (0..16).map(|_| "0.25").collect::<Vec<_>>().join(",");
        let body = format!(
            r#"{{"reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
                "limit":1,"has_more":false,"next_cursor":1,
                "outcomes":[{{"outcome_id":1,"position_id":"indicator-closed-1","regime":2,"setup":17,
                "net_return_fraction":"0.0125","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","opened_at_ms":900,"closed_at_ms":1000,
                "indicator_features":{{"version":1,"regime":2,"values":[{}]}}}}]}}"#,
            values
        );
        let page = parse_edge_history_page(&body).unwrap();
        assert_eq!(page.indicator_samples.len(), 2);
        assert_eq!(page.indicator_samples[0].key.regime, 2);
        assert_eq!(page.indicator_samples[0].key.setup, 17);
        assert_eq!(page.indicator_samples[1].key.regime, 2);
        assert_eq!(page.indicator_samples[1].key.setup, 0);
        assert_eq!(page.indicator_samples[0].values[0], 0.25);
        assert_eq!(page.indicator_samples[0].net_return_fraction, 0.0125);
    }

    #[test] fn rejects_malformed_persisted_indicator_training_vectors() {
        let body = r#"{"reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":1,"has_more":false,"next_cursor":1,
            "outcomes":[{"outcome_id":1,"position_id":"indicator-bad","regime":2,"setup":17,
            "net_return_fraction":"0.0125","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","opened_at_ms":900,"closed_at_ms":1000,
            "indicator_features":{"version":1,"regime":2,"values":[0.5]}}]}"#;
        assert!(parse_edge_history_page(body).is_err());
    }

    #[test] fn rejects_inconsistent_edge_history_pages() {
        // Cursor must be the last outcome_id of the page.
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":2,"has_more":true,"next_cursor":9,
            "outcomes":[{"outcome_id":1,"position_id":"x","regime":2,"setup":17,"net_return_fraction":"0.1","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":1}]}"#;
        assert!(parse_edge_history_page(body).is_err());
        // Outcome ids must be strictly increasing within a page.
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":2,"has_more":false,"next_cursor":1,
            "outcomes":[
              {"outcome_id":2,"position_id":"x","regime":2,"setup":17,"net_return_fraction":"0.1","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":1},
              {"outcome_id":1,"position_id":"y","regime":2,"setup":17,"net_return_fraction":"0.1","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":2}]}"#;
        assert!(parse_edge_history_page(body).is_err());
        // A page that claims more rows cannot be empty.
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":2,"has_more":true,"next_cursor":null,"outcomes":[]}"#;
        assert!(parse_edge_history_page(body).is_err());
        // A page cannot carry more rows than its limit.
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":1,"has_more":false,"next_cursor":2,
            "outcomes":[
              {"outcome_id":1,"position_id":"x","regime":2,"setup":17,"net_return_fraction":"0.1","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":1},
              {"outcome_id":2,"position_id":"y","regime":2,"setup":17,"net_return_fraction":"0.1","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","closed_at_ms":2}]}"#;
        assert!(parse_edge_history_page(body).is_err());
    }

    #[test] fn accepts_terminal_empty_edge_history_page() {
        // A walk that ends exactly on a page boundary fetches one empty
        // terminal page; it carries no cursor and claims no more rows.
        let body = r#"{ "reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":500,"has_more":false,"next_cursor":null,"outcomes":[]}"#;
        let page = parse_edge_history_page(body).unwrap();
        assert!(page.outcomes.is_empty());
        assert_eq!(page.next_cursor, None);
        assert!(!page.has_more);
    }

    #[test] fn parses_fresh_chronological_ohlcv_history() {
        let candles = (0..35).map(|i| format!(
            r#"{{"opened_at_ms":{},"open":"1.0","high":"1.2","low":"0.9","close":"1.1","volume":"100","provider":"geckoterminal"}}"#,
            1_700_000_000_000u64 + i * 60_000
        )).collect::<Vec<_>>().join(",");
        let body = format!(
            r#"{{"source":"collector_ohlcv_candles","provider_ids":["geckoterminal"],
                "provider_consistent":true,"timeframe_seconds":60,"pair_address":"pool-1",
                "fresh":true,"reason":null,"latest_age_seconds":30,"candles":[{}]}}"#,
            candles
        );
        let history = parse_ohlcv_history(&body).unwrap();
        assert!(history.fresh);
        assert_eq!(history.candles.len(), 35);
        assert_eq!(history.candles[0].1.close, 1.1);
    }

    #[test] fn rejects_ohlcv_gaps_even_if_provider_marks_fresh() {
        let candles = (0..35).map(|i| {
            let offset = if i >= 20 { 60_000 } else { 0 };
            format!(
                r#"{{"opened_at_ms":{},"open":1,"high":1.2,"low":0.9,"close":1.1,"volume":100,"provider":"geckoterminal"}}"#,
                1_700_000_000_000u64 + i * 60_000 + offset
            )
        }).collect::<Vec<_>>().join(",");
        let body = format!(
            r#"{{"source":"collector_ohlcv_candles","provider_ids":["geckoterminal"],
                "provider_consistent":true,"timeframe_seconds":60,"pair_address":"pool-1",
                "fresh":true,"reason":null,"latest_age_seconds":30,"candles":[{}]}}"#,
            candles
        );
        let history = parse_ohlcv_history(&body).unwrap();
        assert!(!history.fresh);
        assert_eq!(history.reason.as_deref(), Some("candle_gap"));
    }

    #[test] fn rejects_invalid_ohlcv_source_and_malformed_candles() {
        assert!(parse_ohlcv_history(r#"{"source":"other","timeframe_seconds":60,"fresh":false,"candles":[]}"#).is_err());
        let bad = r#"{"source":"collector_ohlcv_candles","provider_ids":["geckoterminal"],
            "provider_consistent":true,"timeframe_seconds":60,"fresh":true,
            "latest_age_seconds":10,"candles":[{"opened_at_ms":1700000000000,
            "open":1,"high":0.5,"low":0.9,"close":1.1,"volume":10,"provider":"geckoterminal"}]}"#;
        assert!(parse_ohlcv_history(bad).is_err());
    }

    #[test] fn rejects_duplicate_json_keys_and_trailing_data() {
        assert!(Parser::new(r#"{"a":1,"a":2}"#).finish().is_err());
        assert!(Parser::new(r#"{"a":1}garbage"#).finish().is_err());
    }
    #[test] fn parses_fresh_market_context_metrics() {
        let body = r#"{"source":"dexscreener","feed_healthy":true,"market_data_fresh":true,
            "price_change_pct":-18.5,"liquidity_drop_pct":42.0,"snapshot_age_ms":1200,
            "onchain_evidence_fresh":true,"onchain_event_count_5m":12,
            "onchain_unique_buyers_30s":8,"onchain_unique_sellers_30s":3,
            "onchain_buyer_change_pct":-60.0,"onchain_creator_sold_60s":false,"onchain_provider_agreement_coverage_pct":100.0,
            "onchain_graph":{"edge_count":3,"connected_wallets":2,"event_count":9,"evidence_count":9,
                "provider_confirmed_evidence_count":9,"provider_agreement_coverage_pct":100.0,
                "relation_types":2,"latest_event_age_ms":500}}"#;
        let x = parse_market_context(body).unwrap();
        assert!(x.feed_healthy && x.market_data_fresh);
        assert_eq!(x.price_change_pct, Some(-18.5));
        assert_eq!(x.liquidity_drop_pct, Some(42.0));
        assert_eq!(x.onchain_unique_buyers_30s, 8);
        assert_eq!(x.onchain_buyer_change_pct, Some(-60.0));
        assert_eq!(x.onchain_creator_sold_60s, Some(false));
        assert_eq!(x.onchain_provider_agreement_coverage_pct, Some(100.0));
        assert_eq!(x.graph_provider_confirmed_evidence_count, 9);
        assert_eq!(x.graph_provider_agreement_coverage_pct, Some(100.0));
    }

    #[test] fn rejects_invalid_graph_provider_agreement_coverage() {
        let body = r#"{"source":"dexscreener","feed_healthy":true,"market_data_fresh":true,
            "price_change_pct":null,"liquidity_drop_pct":null,"onchain_evidence_fresh":false,
            "onchain_event_count_5m":0,"onchain_unique_buyers_30s":0,"onchain_unique_sellers_30s":0,
            "onchain_buyer_change_pct":null,"onchain_creator_sold_60s":null,
            "onchain_provider_agreement_coverage_pct":null,
            "onchain_graph":{"edge_count":1,"connected_wallets":1,"event_count":1,"evidence_count":1,
                "provider_confirmed_evidence_count":1,"provider_agreement_coverage_pct":101.0,
                "relation_types":1,"latest_event_age_ms":10}}"#;
        assert!(parse_market_context(body).is_err());
    }

    #[test] fn rejects_stale_actionable_market_metrics_and_bad_liquidity() {
        let suffix = r#","onchain_evidence_fresh":false,"onchain_event_count_5m":0,
            "onchain_unique_buyers_30s":0,"onchain_unique_sellers_30s":0,
            "onchain_buyer_change_pct":null,"onchain_creator_sold_60s":null,"onchain_provider_agreement_coverage_pct":null"#;
        let stale = format!(r#"{{"source":"dexscreener","feed_healthy":true,"market_data_fresh":false,
            "price_change_pct":-2.0,"liquidity_drop_pct":null{suffix}}}"#);
        assert!(parse_market_context(&stale).is_err());
        let bad = format!(r#"{{"source":"dexscreener","feed_healthy":true,"market_data_fresh":true,
            "price_change_pct":null,"liquidity_drop_pct":101.0{suffix}}}"#);
        assert!(parse_market_context(&bad).is_err());
        let wrong_source = format!(r#"{{"source":"unknown","feed_healthy":true,"market_data_fresh":true,
            "price_change_pct":null,"liquidity_drop_pct":null{suffix}}}"#);
        assert!(parse_market_context(&wrong_source).is_err());
        let bad_coverage = r#"{"source":"dexscreener","feed_healthy":true,"market_data_fresh":true,
            "price_change_pct":null,"liquidity_drop_pct":null,"onchain_evidence_fresh":true,
            "onchain_event_count_5m":1,"onchain_unique_buyers_30s":0,"onchain_unique_sellers_30s":0,
            "onchain_creator_sold_60s":false,"onchain_provider_agreement_coverage_pct":120}"#;
        assert!(parse_market_context(bad_coverage).is_err());
    }

    #[test] fn validates_persisted_profit_score_against_net_return() {
        let valid = r#"{"reconciliation":"passed","source":"postgresql_reconciled_paper_edge_outcomes",
            "limit":500,"has_more":false,"next_cursor":1,"outcomes":[{
            "outcome_id":1,"position_id":"closed-1","regime":1,"setup":7,"net_return_fraction":"0.05","outcome_version":2,"manifest_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "profit_score":88,"closed_at_ms":1700000000000,"indicator_features":null}]}"#;
        assert!(parse_edge_history_page(valid).is_ok());
        let invalid = valid.replace("\"profit_score\":88", "\"profit_score\":87");
        assert!(parse_edge_history_page(&invalid).is_err());
    }


    #[test]
    fn parses_quote_only_round_trip_and_keeps_entry_gate_closed() {
        let body = r#"{"quote_id":7,"mint":"So11111111111111111111111111111111111111112",
            "age_ms":1000,"quote_size_lamports":"100000000",
            "buy":{"in_amount":"100000000","out_amount":"2000000000","router":"jupiter",
                "price_impact_pct":"0.2","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "sell":{"in_amount":"2000000000","out_amount":"102000000","router":"jupiter",
                "price_impact_pct":"0.3","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "quote_only":true,"transaction_built":false,"simulated":false,
            "network_fees_complete":true,"transfer_fee_complete":false,
            "execution_ready":false,"indicative_only":true,
            "token_decimals":9,"token_decimals_verified":true}"#;
        let quote = parse_jupiter_round_trip_quote(body).unwrap();
        assert_eq!(quote.buy_output_raw, 2_000_000_000);
        assert_eq!(quote.sell_input_raw, 2_000_000_000);
        let assessment = assess_jupiter_round_trip_quote(&quote).unwrap();
        assert!((assessment.route_return_pct - 2.0).abs() < 1e-9);
        assert!(assessment.stressed_net_return_pct.is_some_and(|value| value > 0.0));
        assert!(!assessment.entry_eligible);
        assert!(!assessment.paper_simulation_eligible);
        assert!(assessment.reasons.contains(&"quote_is_indicative_only"));
        assert!(assessment.reasons.contains(&"transfer_fee_incomplete"));
    }

    #[test]
    fn complete_quote_only_evidence_remains_observational_until_execution_model_exists() {
        let body = r#"{"quote_id":8,"mint":"So11111111111111111111111111111111111111112",
            "age_ms":1000,"quote_size_lamports":"100000000",
            "buy":{"in_amount":"100000000","out_amount":"2000000000","router":"jupiter",
                "price_impact_pct":"0.2","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "sell":{"in_amount":"2000000000","out_amount":"102000000","router":"jupiter",
                "price_impact_pct":"0.3","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "quote_only":true,"transaction_built":false,"simulated":false,
            "network_fees_complete":true,"transfer_fee_complete":true,
            "execution_ready":false,"indicative_only":true,
            "token_decimals":9,"token_decimals_verified":true}"#;
        let quote = parse_jupiter_round_trip_quote(body).unwrap();
        let assessment = assess_jupiter_round_trip_quote(&quote).unwrap();
        assert!(!assessment.paper_simulation_eligible);
        assert!(!assessment.entry_eligible);
        assert!(assessment.reasons.contains(&"validated_paper_execution_model_unavailable"));
    }

    #[test]
    fn parses_token_amounts_above_u64_without_truncation() {
        let body = r#"{"quote_id":9,"mint":"So11111111111111111111111111111111111111112",
            "age_ms":1000,"quote_size_lamports":"100000000",
            "buy":{"in_amount":"100000000","out_amount":"18446744073709551616","router":"jupiter",
                "price_impact_pct":"0.2","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "sell":{"in_amount":"18446744073709551616","out_amount":"102000000","router":"jupiter",
                "price_impact_pct":"0.3","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "quote_only":true,"transaction_built":false,"simulated":false,
            "network_fees_complete":true,"transfer_fee_complete":true,
            "execution_ready":false,"indicative_only":true,
            "token_decimals":9,"token_decimals_verified":true}"#;
        let quote = parse_jupiter_round_trip_quote(body).unwrap();
        assert_eq!(quote.buy_output_raw, 18_446_744_073_709_551_616u128);
        assert_eq!(quote.sell_input_raw, 18_446_744_073_709_551_616u128);
    }

    #[test]
    fn rejects_large_negative_price_impact_for_paper_simulation() {
        let body = r#"{"quote_id":8,"mint":"So11111111111111111111111111111111111111112",
            "age_ms":1000,"quote_size_lamports":"100000000",
            "buy":{"in_amount":"100000000","out_amount":"2000000000","router":"jupiter",
                "price_impact_pct":"-2.5","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "sell":{"in_amount":"2000000000","out_amount":"102000000","router":"jupiter",
                "price_impact_pct":"0.3","signature_fee_lamports":5000,
                "priority_fee_lamports":1000,"rent_fee_lamports":0},
            "quote_only":true,"transaction_built":false,"simulated":false,
            "network_fees_complete":true,"transfer_fee_complete":true,
            "execution_ready":false,"indicative_only":true,
            "token_decimals":9,"token_decimals_verified":true}"#;
        let quote = parse_jupiter_round_trip_quote(body).unwrap();
        let assessment = assess_jupiter_round_trip_quote(&quote).unwrap();
        assert!(!assessment.paper_simulation_eligible);
        assert!(assessment.stressed_net_return_pct.is_some_and(|value| value < 0.0));
        assert!(assessment.reasons.contains(&"route_impact_exceeds_limit"));
    }

    #[test]
    fn rejects_quote_round_trip_quantity_mismatch_and_unverified_decimals() {
        let body = r#"{"quote_id":7,"mint":"So11111111111111111111111111111111111111112",
            "age_ms":1000,"quote_size_lamports":"100000000",
            "buy":{"in_amount":"100000000","out_amount":"2000000000","router":"jupiter","price_impact_pct":"0.2"},
            "sell":{"in_amount":"1999999999","out_amount":"102000000","router":"jupiter","price_impact_pct":"0.3"},
            "quote_only":true,"transaction_built":false,"simulated":false,
            "network_fees_complete":false,"transfer_fee_complete":false,
            "execution_ready":false,"indicative_only":true,
            "token_decimals":null,"token_decimals_verified":false}"#;
        let quote = parse_jupiter_round_trip_quote(body).unwrap();
        assert!(assess_jupiter_round_trip_quote(&quote).is_err());
    }
    #[test]
    fn imports_only_paired_finalized_localnet_journal_evidence_with_bound_strategy_digest() {
        let mint = "Mint111111111111111111111111111111111111111";
        let quote = "So11111111111111111111111111111111111111112";
        let envelope = "{}";
        let digest = crate::paper_ledger_client::sha256_hex(envelope.as_bytes());
        let buy_sig = "1".repeat(64);
        let sell_sig = "2".repeat(64);
        let buy = format!(r#"{{
            "origin":"local_validator_confirmed_execution","cluster":"localnet",
            "mint":"{mint}","quote_mint":"{quote}","leg":"buy",
            "transaction_signature":"{buy_sig}","quote_decimals":9,
            "transaction_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "pre_state_digest":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "post_state_digest":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "slot":101,"simulation_slot":100,"blockhash_valid":true,"transaction_built":true,
            "simulation_succeeded":true,"exact_account_delta_verified":true,
            "input_amount_raw":"100000000","output_amount_raw":"5000000000",
            "token_decimals":9,"token_program_verified":true,"network_fee_lamports":5000,
            "priority_fees_lamports":0,"rent_lamports":2000000,"jito_tip_lamports":0,
            "protocol_fees_lamports":0,"creator_fees_lamports":0,"lp_fees_lamports":0,
            "block0_fees_lamports":0,"transfer_fee_raw":"0","quote_age_ms":100,"max_quote_age_ms":3000
        }}"#);
        let sell = format!(r#"{{
            "origin":"local_validator_confirmed_execution","cluster":"localnet",
            "mint":"{mint}","quote_mint":"{quote}","leg":"sell",
            "transaction_signature":"{sell_sig}","quote_decimals":9,
            "transaction_digest":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "pre_state_digest":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "post_state_digest":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "slot":102,"simulation_slot":101,"blockhash_valid":true,"transaction_built":true,
            "simulation_succeeded":true,"exact_account_delta_verified":true,
            "input_amount_raw":"5000000000","output_amount_raw":"110000000",
            "token_decimals":9,"token_program_verified":true,"network_fee_lamports":5000,
            "priority_fees_lamports":0,"rent_lamports":0,"jito_tip_lamports":0,
            "protocol_fees_lamports":0,"creator_fees_lamports":0,"lp_fees_lamports":0,
            "block0_fees_lamports":0,"transfer_fee_raw":"0","quote_age_ms":120,"max_quote_age_ms":3000
        }}"#);
        let body = format!(
            r#"{{"source":"postgresql_reconciled_localnet_execution_journal","cluster":"localnet","items":[
                {{"execution_id":"00000000-0000-0000-0000-000000000001","idempotency_key":"p0-roundtrip-123456:buy",
                  "mint":"{mint}","quote_mint":"{quote}","leg":"buy","status":"reconciled",
                  "signature":"{buy_sig}","decision_digest":"{digest}","strategy_input_envelope":"{envelope}",
                  "final_evidence":{buy}}},
                {{"execution_id":"00000000-0000-0000-0000-000000000002","idempotency_key":"p0-roundtrip-123456:sell",
                  "mint":"{mint}","quote_mint":"{quote}","leg":"sell","status":"reconciled",
                  "signature":"{sell_sig}","decision_digest":"{digest}","strategy_input_envelope":"{envelope}",
                  "final_evidence":{sell}}}
            ]}}"#
        );
        let parsed = parse_local_execution_evidence_page(&body).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].idempotency_key, "p0-roundtrip-123456");
        assert_eq!(parsed[0].buy_signature, buy_sig);
        assert_eq!(parsed[0].sell_signature, sell_sig);
        assert_eq!(parsed[0].decision_digest, digest);
        let amounts = parsed[0].round_trip.paper_amounts().unwrap();
        assert!((amounts.buy_fees_sol - 0.000005).abs() < 1e-12);
        assert!((amounts.buy_rent_locked_sol - 0.002).abs() < 1e-12);
        assert!((amounts.total_rent_locked_sol - 0.002).abs() < 1e-12);
        assert!((amounts.net_pnl_sol - 0.00999).abs() < 1e-12);
    }

    #[test]
    fn local_execution_parser_rejects_strategy_envelope_digest_mismatch() {
        let body = r#"{"source":"postgresql_reconciled_localnet_execution_journal","cluster":"localnet",
            "items":[{"idempotency_key":"p0-roundtrip-123456:buy","mint":"Mint111111111111111111111111111111111111111",
            "quote_mint":"So11111111111111111111111111111111111111112","leg":"buy","status":"reconciled",
            "signature":"1111111111111111111111111111111111111111111111111111111111111111",
            "decision_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "strategy_input_envelope":"{}","final_evidence":{}}]}"#;
        assert!(parse_local_execution_evidence_page(body).is_err());
    }

}
