//! Deterministic multi-venue quote selector.
//! Network fetching belongs to the collector/provider adapter. This module only
//! ranks independently fetched, size-matched quotes and never builds or sends txs.

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Venue {
    Jupiter,
    Raydium,
    Orca,
    Meteora,
    PumpSwap,
    PumpFun,
    Other(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Quote {
    pub venue: Venue,
    pub input_mint: String,
    pub output_mint: String,
    pub in_amount: u64,
    pub out_amount: u64,
    /// Percentage points, e.g. 1.25 means 1.25%.
    pub price_impact_pct: f64,
    pub fee_bps: u16,
    pub route_label: String,
    pub quote_age_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RouteDecision {
    pub selected_quote: Quote,
    pub alternatives: Vec<Quote>,
    pub reason: &'static str,
}

fn acceptable(q: &Quote, input: &str, output: &str, amount: u64,
              max_age_ms: u64, max_impact_pct: f64) -> bool {
    q.input_mint == input && q.output_mint == output
        && q.in_amount == amount && q.out_amount > 0
        && q.quote_age_ms <= max_age_ms
        && q.price_impact_pct.is_finite()
        && (0.0..=max_impact_pct).contains(&q.price_impact_pct)
        && q.fee_bps <= 10_000
        && !q.route_label.trim().is_empty()
}

pub fn select_best_route(
    quotes: &[Quote],
    input_mint: &str,
    output_mint: &str,
    amount: u64,
    max_quote_age_ms: u64,
    max_price_impact_pct: f64,
) -> Option<RouteDecision> {
    if input_mint.is_empty() || output_mint.is_empty() || amount == 0
        || !max_price_impact_pct.is_finite() || max_price_impact_pct < 0.0 {
        return None;
    }
    let mut valid: Vec<Quote> = quotes.iter()
        .filter(|q| acceptable(q, input_mint, output_mint, amount,
                               max_quote_age_ms, max_price_impact_pct))
        .cloned().collect();
    valid.sort_by(|a, b| {
        b.out_amount.cmp(&a.out_amount)
            .then_with(|| a.price_impact_pct.total_cmp(&b.price_impact_pct))
            .then_with(|| a.fee_bps.cmp(&b.fee_bps))
            .then_with(|| a.quote_age_ms.cmp(&b.quote_age_ms))
    });
    if valid.is_empty() { return None; }
    let selected_quote = valid.remove(0);
    Some(RouteDecision {
        selected_quote,
        alternatives: valid,
        reason: "highest_size_matched_output_after_freshness_impact_and_fee_filters",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quote(venue: Venue, out: u64, impact: f64, age: u64) -> Quote {
        Quote {
            venue, input_mint: "SOL".into(), output_mint: "TOKEN".into(),
            in_amount: 100, out_amount: out, price_impact_pct: impact,
            fee_bps: 30, route_label: "route".into(), quote_age_ms: age,
        }
    }

    #[test]
    fn selects_highest_output_from_valid_fresh_quotes() {
        let quotes = vec![
            quote(Venue::Jupiter, 900, 0.5, 200),
            quote(Venue::Raydium, 950, 0.7, 300),
            quote(Venue::Orca, 999, 0.4, 2_000),
        ];
        let result = select_best_route(&quotes, "SOL", "TOKEN", 100, 1_500, 3.0).unwrap();
        assert_eq!(result.selected_quote.venue, Venue::Raydium);
        assert_eq!(result.alternatives.len(), 1);
    }

    #[test]
    fn rejects_stale_mismatched_and_high_impact_quotes() {
        let mut wrong_mint = quote(Venue::Orca, 1_000, 0.2, 200);
        wrong_mint.output_mint = "OTHER".into();
        let quotes = vec![
            quote(Venue::Jupiter, 1_000, 0.2, 1_501),
            quote(Venue::Raydium, 1_000, 3.1, 200),
            wrong_mint,
        ];
        assert!(select_best_route(&quotes, "SOL", "TOKEN", 100, 1_500, 3.0).is_none());
    }

    #[test]
    fn empty_or_wrong_size_quote_set_fails_closed() {
        let quotes = vec![quote(Venue::Jupiter, 1_000, 0.2, 100)];
        assert!(select_best_route(&quotes, "SOL", "TOKEN", 101, 1_500, 3.0).is_none());
    }
}
