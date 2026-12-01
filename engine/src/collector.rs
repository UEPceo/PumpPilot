//! Feed-health gate for the persistent collector. Provider adapters and network clients
//! live outside this deterministic core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedHeartbeat {
    pub provider_id: String,
    pub received_at_ms: u64,
    pub latest_slot: u64,
    pub connected: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectorHealth {
    pub healthy: bool,
    pub healthy_feeds: usize,
    pub max_slot_skew: u64,
    pub stale_feeds: Vec<String>,
    pub disconnected_feeds: Vec<String>,
}
/// Require redundant live feeds and bounded slot skew before data can drive research signals.
pub fn evaluate_feed_health(
    now_ms: u64,
    feeds: &[FeedHeartbeat],
    min_healthy_feeds: usize,
    max_heartbeat_age_ms: u64,
    max_slot_skew: u64,
) -> CollectorHealth {
    let mut healthy = Vec::new();
    let mut stale = Vec::new();
    let mut disconnected = Vec::new();
    for f in feeds {
        if !f.connected {
            disconnected.push(f.provider_id.clone());
        } else if now_ms.saturating_sub(f.received_at_ms) > max_heartbeat_age_ms {
            stale.push(f.provider_id.clone());
        } else {
            healthy.push(f);
        }
    }
    let min_slot = healthy.iter().map(|f| f.latest_slot).min().unwrap_or(0);
    let max_slot = healthy.iter().map(|f| f.latest_slot).max().unwrap_or(0);
    let skew = if healthy.is_empty() { 0 } else { max_slot - min_slot };
    let enough = healthy.len() >= min_healthy_feeds;
    CollectorHealth {
        healthy: enough && skew <= max_slot_skew,
        healthy_feeds: healthy.len(),
        max_slot_skew: skew,
        stale_feeds: stale,
        disconnected_feeds: disconnected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn feed(id:&str, at:u64, slot:u64, connected:bool)->FeedHeartbeat {
        FeedHeartbeat { provider_id:id.into(), received_at_ms:at, latest_slot:slot, connected }
    }
    #[test] fn redundant_feeds_with_close_slots_are_healthy() {
        let h=evaluate_feed_health(10_000,&[feed("a",9_900,100,true),feed("b",9_850,101,true)],2,500,3);
        assert!(h.healthy); assert_eq!(h.healthy_feeds,2);
    }
    #[test] fn one_feed_is_not_enough_for_redundant_mode() {
        let h=evaluate_feed_health(10_000,&[feed("a",9_900,100,true),feed("b",9_900,101,false)],2,500,3);
        assert!(!h.healthy); assert_eq!(h.disconnected_feeds,vec!["b"]);
    }
    #[test] fn stale_feed_is_excluded() {
        let h=evaluate_feed_health(10_000,&[feed("a",9_000,100,true),feed("b",9_900,101,true)],2,500,3);
        assert!(!h.healthy); assert_eq!(h.stale_feeds,vec!["a"]);
    }
    #[test] fn slot_skew_trips_health_gate() {
        let h=evaluate_feed_health(10_000,&[feed("a",9_900,100,true),feed("b",9_900,110,true)],2,500,3);
        assert!(!h.healthy); assert_eq!(h.max_slot_skew,10);
    }
}
