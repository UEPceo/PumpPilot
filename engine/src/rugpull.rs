//! Rug-pull prevention and in-position monitoring.
//! Deterministic heuristics only: this module cannot prove a token is safe or guarantee an exit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RugpullFlag {
    MintAuthorityActive, FreezeAuthorityActive, PermanentDelegate,
    TransferHookPresent, DefaultFrozen, NonTransferable, ExcessiveTransferFee,
    MutableMetadata, CreatorFastSell, CreatorLargeSell, RelatedWalletDistribution,
    RelatedWalletSelling, HolderConcentration, ExtremeHolderConcentration,
    LiquidityDecline, SevereLiquidityRemoval, PriceCollapse, WashTradingSuspected,
    WeakOrganicDemand, SellRouteUnavailable, SellQuoteStale, ExcessiveExitImpact,
    InsufficientExitDepth, FeedGap, IncompleteCriticalData, InvalidMarketData,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RugpullSeverity { Clear, Elevated, High, Critical }

#[derive(Clone, Debug, Default)]
pub struct TokenControlRisk {
    pub mint_authority_active: Option<bool>,
    pub freeze_authority_active: Option<bool>,
    pub permanent_delegate: Option<bool>,
    pub transfer_hook_present: Option<bool>,
    pub default_frozen: Option<bool>,
    pub non_transferable: Option<bool>,
    pub transfer_fee_pct: Option<f64>,
    pub metadata_mutable: Option<bool>,
}

#[derive(Clone, Debug, Default)]
pub struct OwnershipRisk {
    pub creator_sold_supply_pct_60s: Option<f64>,
    pub creator_sold_supply_pct_5m: Option<f64>,
    pub related_wallet_supply_pct: Option<f64>,
    pub related_wallet_sold_supply_pct_5m: Option<f64>,
    pub top1_holder_pct: Option<f64>,
    pub top5_holder_pct: Option<f64>,
    pub top10_holder_pct: Option<f64>,
    pub creator_funding_cluster_detected: Option<bool>,
}

#[derive(Clone, Debug, Default)]
pub struct MarketExitRisk {
    /// Liquidity or bonding-curve reserve value measured in the same quote asset.
    pub liquidity_now_quote: Option<f64>,
    pub liquidity_60s_ago_quote: Option<f64>,
    pub price_drawdown_60s_pct: Option<f64>,
    pub organic_buyers_30s: Option<u32>,
    pub wash_trading_suspected: Option<bool>,
    /// A fresh, successful sell-side quote for this strategy's intended position.
    pub sell_quote_available: Option<bool>,
    pub sell_quote_age_ms: Option<u64>,
    pub sell_price_impact_pct: Option<f64>,
    /// Executable depth estimate divided by intended position size.
    pub sell_depth_to_position_ratio: Option<f64>,
    pub feed_gap_detected: bool,
}

#[derive(Clone, Debug, Default)]
pub struct RugpullSnapshot {
    pub observed_at_ms: u64,
    pub controls: TokenControlRisk,
    pub ownership: OwnershipRisk,
    pub market: MarketExitRisk,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RugpullAssessment {
    pub severity: RugpullSeverity,
    pub risk_index: u8,
    pub data_coverage_pct: u8,
    pub flags: Vec<RugpullFlag>,
    pub block_new_entries: bool,
    /// Means request an emergency-exit evaluation. It does not claim a sell will execute.
    pub emergency_exit_review: bool,
}

fn pct_ok(v: f64) -> bool { v.is_finite() && (0.0..=100.0).contains(&v) }
fn nonnegative(v: f64) -> bool { v.is_finite() && v >= 0.0 }

/// Fail-closed rug-pull screen. Missing critical data blocks new entries.
pub fn assess_rugpull(x: &RugpullSnapshot) -> RugpullAssessment {
    let present = [
        x.controls.mint_authority_active.is_some(),
        x.controls.freeze_authority_active.is_some(),
        x.controls.permanent_delegate.is_some(),
        x.controls.transfer_hook_present.is_some(),
        x.controls.default_frozen.is_some(),
        x.controls.non_transferable.is_some(),
        x.controls.transfer_fee_pct.is_some(),
        x.ownership.creator_sold_supply_pct_60s.is_some(),
        x.ownership.creator_sold_supply_pct_5m.is_some(),
        x.ownership.related_wallet_supply_pct.is_some(),
        x.ownership.related_wallet_sold_supply_pct_5m.is_some(),
        x.ownership.top1_holder_pct.is_some(),
        x.ownership.top5_holder_pct.is_some(),
        x.ownership.top10_holder_pct.is_some(),
        x.ownership.creator_funding_cluster_detected.is_some(),
        x.market.liquidity_now_quote.is_some(),
        x.market.liquidity_60s_ago_quote.is_some(),
        x.market.price_drawdown_60s_pct.is_some(),
        x.market.organic_buyers_30s.is_some(),
        x.market.wash_trading_suspected.is_some(),
        x.market.sell_quote_available.is_some(),
        x.market.sell_quote_age_ms.is_some(),
        x.market.sell_price_impact_pct.is_some(),
        x.market.sell_depth_to_position_ratio.is_some(),
    ];
    let count = present.iter().filter(|v| **v).count();
    let coverage = (count * 100 / present.len()) as u8;
    let mut flags = Vec::new();
    let mut risk: i32 = 0;
    let mut critical = false;
    let mut high = false;

    macro_rules! bool_control {
        ($field:expr, $flag:expr, $points:expr, $is_critical:expr) => {
            match $field {
                Some(true) => { flags.push($flag); risk += $points; if $is_critical { critical = true; } else { high = true; } },
                None => flags.push(RugpullFlag::IncompleteCriticalData),
                _ => {}
            }
        };
    }
    bool_control!(x.controls.mint_authority_active, RugpullFlag::MintAuthorityActive, 100, true);
    bool_control!(x.controls.freeze_authority_active, RugpullFlag::FreezeAuthorityActive, 100, true);
    bool_control!(x.controls.permanent_delegate, RugpullFlag::PermanentDelegate, 70, true);
    bool_control!(x.controls.transfer_hook_present, RugpullFlag::TransferHookPresent, 20, false);
    bool_control!(x.controls.default_frozen, RugpullFlag::DefaultFrozen, 100, true);
    bool_control!(x.controls.non_transferable, RugpullFlag::NonTransferable, 100, true);

    match x.controls.transfer_fee_pct {
        Some(v) if pct_ok(v) => if v >= 10.0 { flags.push(RugpullFlag::ExcessiveTransferFee); risk += 70; critical = true; } else if v > 2.0 { risk += 15; high = true; },
        Some(_) => { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; },
        None => flags.push(RugpullFlag::IncompleteCriticalData),
    }
    if x.controls.metadata_mutable == Some(true) { flags.push(RugpullFlag::MutableMetadata); risk += 8; }

    let creator60 = x.ownership.creator_sold_supply_pct_60s;
    let creator5m = x.ownership.creator_sold_supply_pct_5m;
    for v in [creator60, creator5m, x.ownership.related_wallet_supply_pct,
        x.ownership.related_wallet_sold_supply_pct_5m, x.ownership.top1_holder_pct,
        x.ownership.top5_holder_pct, x.ownership.top10_holder_pct] {
        if let Some(v) = v { if !pct_ok(v) { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; } }
        else { flags.push(RugpullFlag::IncompleteCriticalData); }
    }
    if let Some(v) = creator60 {
        if v >= 10.0 { flags.push(RugpullFlag::CreatorLargeSell); risk += 70; critical = true; }
        else if v >= 3.0 { flags.push(RugpullFlag::CreatorFastSell); risk += 35; high = true; }
    }
    if let Some(v) = creator5m {
        if v >= 20.0 { flags.push(RugpullFlag::CreatorLargeSell); risk += 70; critical = true; }
        else if v >= 8.0 { flags.push(RugpullFlag::CreatorFastSell); risk += 30; high = true; }
    }
    if let Some(v) = x.ownership.related_wallet_supply_pct {
        if v >= 25.0 { flags.push(RugpullFlag::RelatedWalletDistribution); risk += 35; high = true; }
    }
    if let Some(v) = x.ownership.related_wallet_sold_supply_pct_5m {
        if v >= 10.0 { flags.push(RugpullFlag::RelatedWalletSelling); risk += 60; critical = true; }
        else if v >= 4.0 { flags.push(RugpullFlag::RelatedWalletSelling); risk += 25; high = true; }
    }
    if let (Some(a), Some(b), Some(c)) = (x.ownership.top1_holder_pct, x.ownership.top5_holder_pct, x.ownership.top10_holder_pct) {
        if a >= 35.0 || b >= 60.0 || c >= 75.0 {
            flags.push(RugpullFlag::ExtremeHolderConcentration); risk += 70; critical = true;
        } else if a >= 20.0 || b >= 45.0 || c >= 60.0 {
            flags.push(RugpullFlag::HolderConcentration); risk += 30; high = true;
        }
    }
    if x.ownership.creator_funding_cluster_detected == Some(true) {
        flags.push(RugpullFlag::RelatedWalletDistribution); risk += 30; high = true;
    } else if x.ownership.creator_funding_cluster_detected.is_none() {
        flags.push(RugpullFlag::IncompleteCriticalData);
    }

    let mut liquidity_drop = None;
    match (x.market.liquidity_now_quote, x.market.liquidity_60s_ago_quote) {
        (Some(now), Some(old)) if nonnegative(now) && nonnegative(old) && old > 0.0 => {
            let drop = ((old - now) / old * 100.0).max(0.0);
            liquidity_drop = Some(drop);
            if drop >= 40.0 { flags.push(RugpullFlag::SevereLiquidityRemoval); risk += 100; critical = true; }
            else if drop >= 20.0 { flags.push(RugpullFlag::LiquidityDecline); risk += 45; high = true; }
        }
        (Some(now), Some(old)) if nonnegative(now) && nonnegative(old) && old == 0.0 => {
            flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true;
        }
        _ => { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; }
    }
    match x.market.price_drawdown_60s_pct {
        Some(v) if pct_ok(v) => {
            if v >= 40.0 { flags.push(RugpullFlag::PriceCollapse); risk += 80; critical = true; }
            else if v >= 25.0 { flags.push(RugpullFlag::PriceCollapse); risk += 35; high = true; }
        }
        Some(_) => { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; }
        None => { flags.push(RugpullFlag::IncompleteCriticalData); }
    }
    match x.market.organic_buyers_30s {
        Some(0..=2) => { flags.push(RugpullFlag::WeakOrganicDemand); risk += 20; high = true; }
        None => flags.push(RugpullFlag::IncompleteCriticalData),
        _ => {}
    }
    match x.market.wash_trading_suspected {
        Some(true) => { flags.push(RugpullFlag::WashTradingSuspected); risk += 45; high = true; }
        None => flags.push(RugpullFlag::IncompleteCriticalData),
        _ => {}
    }
    if x.market.feed_gap_detected { flags.push(RugpullFlag::FeedGap); risk += 100; critical = true; }

    match x.market.sell_quote_available {
        Some(false) => { flags.push(RugpullFlag::SellRouteUnavailable); risk += 100; critical = true; }
        None => flags.push(RugpullFlag::IncompleteCriticalData),
        _ => {}
    }
    match x.market.sell_quote_age_ms {
        Some(v) if v <= 1500 => {},
        Some(_) => { flags.push(RugpullFlag::SellQuoteStale); risk += 80; critical = true; },
        None => flags.push(RugpullFlag::IncompleteCriticalData),
    }
    match x.market.sell_price_impact_pct {
        Some(v) if pct_ok(v) => {
            if v >= 20.0 { flags.push(RugpullFlag::ExcessiveExitImpact); risk += 70; critical = true; }
            else if v >= 8.0 { flags.push(RugpullFlag::ExcessiveExitImpact); risk += 25; high = true; }
        }
        Some(_) => { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; }
        None => flags.push(RugpullFlag::IncompleteCriticalData),
    }
    match x.market.sell_depth_to_position_ratio {
        Some(v) if nonnegative(v) => {
            if v < 1.0 { flags.push(RugpullFlag::InsufficientExitDepth); risk += 70; critical = true; }
            else if v < 2.0 { flags.push(RugpullFlag::InsufficientExitDepth); risk += 25; high = true; }
        }
        Some(_) => { flags.push(RugpullFlag::InvalidMarketData); risk += 100; critical = true; }
        None => flags.push(RugpullFlag::IncompleteCriticalData),
    }

    let complete = count == present.len();
    let block = !complete || critical || high || x.market.feed_gap_detected;
    let emergency = critical || x.market.feed_gap_detected
        || liquidity_drop.map(|v| v >= 20.0).unwrap_or(false)
        || x.market.price_drawdown_60s_pct.map(|v| v >= 25.0).unwrap_or(false);
    let severity = if critical { RugpullSeverity::Critical }
        else if high { RugpullSeverity::High }
        else if !complete { RugpullSeverity::Elevated }
        else if risk >= 20 { RugpullSeverity::Elevated }
        else { RugpullSeverity::Clear };
    RugpullAssessment {
        severity, risk_index: risk.clamp(0, 100) as u8, data_coverage_pct: coverage,
        flags, block_new_entries: block, emergency_exit_review: emergency,
    }
}

/// Replace the market-exit sell-quote fields with the sell leg of a fresh,
/// decision-boundary round-trip quote, so the 1,500 ms freshness gate in
/// assess_rugpull() measures the quote that would actually exit the position
/// instead of the stored Jupiter poller quote (60 s poll, accepted up to
/// 120 s) carried by the strategy-input envelope.
///
/// Fail-closed: when the fresh quote has no sell output or its impact is not
/// a valid percentage, the snapshot is left untouched and the screen keeps
/// blocking on the stored evidence. The age itself is never validated here:
/// a fresh quote that is already older than 1,500 ms must still fail the
/// gate, honestly, through SellQuoteStale.
pub fn refresh_sell_quote_from_fresh_quote(
    snapshot: &mut RugpullSnapshot,
    sell_output_lamports: u64,
    age_ms: u64,
    sell_price_impact_pct: f64,
) -> bool {
    refresh_sell_quote_tuple(snapshot, sell_output_lamports, age_ms,
        sell_price_impact_pct, None)
}

/// Full-tuple refresh (2026-12-19): the decision quote now carries
/// sell depth measured from the same reserves, so the rugpull depth
/// field is re-measured instead of judged on the envelope's older
/// quote. An invalid depth leaves the snapshot untouched.
pub fn refresh_sell_quote_tuple(
    snapshot: &mut RugpullSnapshot,
    sell_output_lamports: u64,
    age_ms: u64,
    sell_price_impact_pct: f64,
    sell_depth_to_position_ratio: Option<f64>,
) -> bool {
    if sell_output_lamports == 0 || !pct_ok(sell_price_impact_pct) {
        return false;
    }
    if let Some(depth) = sell_depth_to_position_ratio {
        if !nonnegative(depth) {
            return false;
        }
    }
    snapshot.market.sell_quote_available = Some(true);
    snapshot.market.sell_quote_age_ms = Some(age_ms);
    snapshot.market.sell_price_impact_pct = Some(sell_price_impact_pct);
    if sell_depth_to_position_ratio.is_some() {
        snapshot.market.sell_depth_to_position_ratio =
            sell_depth_to_position_ratio;
    }
    true
}

/// Whether a fresh sell quote is the only thing standing between this
/// snapshot and a passing rugpull screen. Returns false when the screen
/// already passes (no fetch worth spending) and when any non-sell-quote
/// field blocks: every other field must already be present and non-blocking,
/// because the fresh quote is the authority only on the sell leg. A missing
/// impact is treated as suppliable by the fresh quote; an already excessive
/// stored impact is adverse evidence and is not re-quoted away.
pub fn fresh_sell_quote_could_unblock(snapshot: &RugpullSnapshot) -> bool {
    if !assess_rugpull(snapshot).block_new_entries {
        return false;
    }
    let mut probe = snapshot.clone();
    probe.market.sell_quote_available = Some(true);
    probe.market.sell_quote_age_ms = Some(0);
    if probe.market.sell_price_impact_pct.is_none() {
        probe.market.sell_price_impact_pct = Some(0.0);
    }
    // The fresh tuple re-measures sell depth from current reserves,
    // so a missing/insufficient stored depth is suppliable exactly
    // like a missing impact. The real depth still judges the gate.
    if probe.market.sell_depth_to_position_ratio
        .map(|depth| depth < 2.0).unwrap_or(true) {
        probe.market.sell_depth_to_position_ratio = Some(2.0);
    }
    !assess_rugpull(&probe).block_new_entries
}

/// A latched position guard. Once an emergency condition is observed it cannot silently clear.
#[derive(Clone, Debug, Default)]
pub struct PositionRugpullGuard { emergency_latched: bool }
impl PositionRugpullGuard {
    pub fn update(&mut self, assessment: &RugpullAssessment) -> bool {
        if assessment.emergency_exit_review { self.emergency_latched = true; }
        self.emergency_latched
    }
    pub fn emergency_latched(&self) -> bool { self.emergency_latched }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn safe() -> RugpullSnapshot {
        RugpullSnapshot {
            observed_at_ms: 10_000,
            controls: TokenControlRisk { mint_authority_active:Some(false), freeze_authority_active:Some(false),
                permanent_delegate:Some(false), transfer_hook_present:Some(false), default_frozen:Some(false),
                non_transferable:Some(false), transfer_fee_pct:Some(0.0), metadata_mutable:Some(false) },
            ownership: OwnershipRisk { creator_sold_supply_pct_60s:Some(0.0), creator_sold_supply_pct_5m:Some(0.0),
                related_wallet_supply_pct:Some(5.0), related_wallet_sold_supply_pct_5m:Some(0.0),
                top1_holder_pct:Some(5.0), top5_holder_pct:Some(20.0), top10_holder_pct:Some(35.0),
                creator_funding_cluster_detected:Some(false) },
            market: MarketExitRisk { liquidity_now_quote:Some(100.0), liquidity_60s_ago_quote:Some(100.0),
                price_drawdown_60s_pct:Some(2.0), organic_buyers_30s:Some(20), wash_trading_suspected:Some(false),
                sell_quote_available:Some(true), sell_quote_age_ms:Some(200), sell_price_impact_pct:Some(2.0),
                sell_depth_to_position_ratio:Some(5.0), feed_gap_detected:false }
        }
    }
    #[test] fn complete_low_risk_snapshot_passes_entry_screen() {
        let a=assess_rugpull(&safe()); assert!(!a.block_new_entries); assert_eq!(a.data_coverage_pct,100);
        assert_eq!(a.severity,RugpullSeverity::Clear);
    }
    #[test] fn missing_critical_data_fails_closed() {
        let mut x=safe(); x.ownership.top10_holder_pct=None;
        let a=assess_rugpull(&x); assert!(a.block_new_entries); assert_eq!(a.data_coverage_pct,95);
    }
    #[test] fn active_mint_or_freeze_authority_is_critical() {
        let mut x=safe(); x.controls.mint_authority_active=Some(true);
        assert_eq!(assess_rugpull(&x).severity,RugpullSeverity::Critical);
        let mut x=safe(); x.controls.freeze_authority_active=Some(true);
        assert!(assess_rugpull(&x).emergency_exit_review);
    }
    #[test] fn detects_liquidity_removal_and_requests_exit_review() {
        let mut x=safe(); x.market.liquidity_now_quote=Some(50.0);
        let a=assess_rugpull(&x); assert!(a.flags.contains(&RugpullFlag::SevereLiquidityRemoval));
        assert!(a.emergency_exit_review); assert!(a.block_new_entries);
    }
    #[test] fn detects_creator_and_related_wallet_dump() {
        let mut x=safe(); x.ownership.creator_sold_supply_pct_60s=Some(12.0);
        let a=assess_rugpull(&x); assert!(a.flags.contains(&RugpullFlag::CreatorLargeSell));
        assert!(a.emergency_exit_review);
        let mut x=safe(); x.ownership.related_wallet_sold_supply_pct_5m=Some(12.0);
        assert!(assess_rugpull(&x).emergency_exit_review);
    }
    #[test] fn rejects_unavailable_or_stale_sell_quote() {
        let mut x=safe(); x.market.sell_quote_available=Some(false);
        assert!(assess_rugpull(&x).block_new_entries);
        let mut x=safe(); x.market.sell_quote_age_ms=Some(3000);
        assert!(assess_rugpull(&x).emergency_exit_review);
    }
    #[test] fn detects_transfer_restrictions_and_extreme_concentration() {
        let mut x=safe(); x.controls.non_transferable=Some(true);
        assert!(assess_rugpull(&x).block_new_entries);
        let mut x=safe(); x.ownership.top1_holder_pct=Some(40.0);
        assert!(assess_rugpull(&x).flags.contains(&RugpullFlag::ExtremeHolderConcentration));
    }
    #[test] fn emergency_guard_is_latched() {
        let mut guard=PositionRugpullGuard::default();
        let mut x=safe(); x.market.feed_gap_detected=true;
        let alert=assess_rugpull(&x); assert!(guard.update(&alert));
        assert!(guard.update(&assess_rugpull(&safe())));
        assert!(guard.emergency_latched());
    }
    #[test] fn rejects_nan_and_out_of_range_features() {
        let mut x=safe(); x.market.sell_price_impact_pct=Some(f64::NAN);
        assert!(assess_rugpull(&x).block_new_entries);
    }
    #[test] fn fresh_quote_refresh_clears_stale_sell_quote_gate() {
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        let blocked=assess_rugpull(&x);
        assert!(blocked.block_new_entries);
        assert!(blocked.flags.contains(&RugpullFlag::SellQuoteStale));
        assert!(refresh_sell_quote_from_fresh_quote(&mut x, 1_000_000, 200, 2.0));
        let a=assess_rugpull(&x);
        assert!(!a.block_new_entries);
        assert_eq!(a.severity,RugpullSeverity::Clear);
        assert!(!a.flags.contains(&RugpullFlag::SellQuoteStale));
    }
    #[test] fn stale_fresh_quote_still_blocks_on_the_unchanged_gate() {
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        assert!(refresh_sell_quote_from_fresh_quote(&mut x, 1_000_000, 2_000, 2.0));
        let a=assess_rugpull(&x);
        assert!(a.block_new_entries);
        assert!(a.flags.contains(&RugpullFlag::SellQuoteStale));
    }
    #[test] fn invalid_fresh_quote_leaves_snapshot_untouched() {
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        assert!(!refresh_sell_quote_from_fresh_quote(&mut x, 0, 200, 2.0));
        assert_eq!(x.market.sell_quote_age_ms,Some(45_000));
        assert!(!refresh_sell_quote_from_fresh_quote(&mut x, 1_000_000, 200, f64::NAN));
        assert!(!refresh_sell_quote_from_fresh_quote(&mut x, 1_000_000, 200, -1.0));
        assert!(!refresh_sell_quote_from_fresh_quote(&mut x, 1_000_000, 200, 101.0));
        assert_eq!(x.market.sell_quote_age_ms,Some(45_000));
        assert!(assess_rugpull(&x).flags.contains(&RugpullFlag::SellQuoteStale));
    }
    #[test] fn fresh_sell_quote_could_unblock_probe() {
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        assert!(fresh_sell_quote_could_unblock(&x));
        assert!(!fresh_sell_quote_could_unblock(&safe()));
        let mut x=safe(); x.controls.mint_authority_active=Some(true);
        assert!(!fresh_sell_quote_could_unblock(&x));
        // Depth is re-measured by the fresh tuple, so a missing
        // stored depth no longer blocks the spend probe.
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        x.market.sell_depth_to_position_ratio=None;
        assert!(fresh_sell_quote_could_unblock(&x));
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        x.market.sell_depth_to_position_ratio=Some(0.5);
        assert!(fresh_sell_quote_could_unblock(&x));
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        x.market.sell_price_impact_pct=Some(25.0);
        assert!(!fresh_sell_quote_could_unblock(&x));
        let mut x=safe(); x.market.sell_quote_age_ms=Some(45_000);
        x.market.sell_price_impact_pct=None;
        assert!(fresh_sell_quote_could_unblock(&x));
    }
}
