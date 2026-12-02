//! Deterministic event replay and feed-integrity primitives inspired by the audited
//! Pump.fun collectors. This module does not connect to RPC/WebSocket providers.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventEnvelope {
    pub slot: u64,
    pub transaction_index: u32,
    pub event_index: u32,
    pub signature: String,
    pub provider_id: String,
    pub observed_at_ms: u64,
    pub received_at_ms: u64,
}

/// Collapse duplicate observations of the same transaction event across providers.
/// Keep the earliest received copy, then replay in canonical chain order.
pub fn canonicalize_events(events: Vec<EventEnvelope>) -> Vec<EventEnvelope> {
    let mut unique: BTreeMap<(String, u32), EventEnvelope> = BTreeMap::new();
    for event in events {
        if event.signature.is_empty() || event.provider_id.is_empty() {
            continue;
        }
        let key = (event.signature.clone(), event.event_index);
        match unique.get(&key) {
            Some(existing) if existing.received_at_ms <= event.received_at_ms => {}
            _ => { unique.insert(key, event); }
        }
    }
    let mut result: Vec<EventEnvelope> = unique.into_values().collect();
    result.sort_by(|a, b| {
        (a.slot, a.transaction_index, a.event_index, &a.signature)
            .cmp(&(b.slot, b.transaction_index, b.event_index, &b.signature))
    });
    result
}

/// Return missing slots in an inclusive interval. Refuse unbounded ranges.
pub fn missing_slots(start_slot: u64, end_slot: u64, observed: &[u64]) -> Option<Vec<u64>> {
    if end_slot < start_slot || end_slot - start_slot > 1_000_000 {
        return None;
    }
    let seen: BTreeSet<u64> = observed.iter().copied().collect();
    Some((start_slot..=end_slot).filter(|slot| !seen.contains(slot)).collect())
}

/// Absolute delay between a scheduled checkpoint and its actual capture time.
pub fn checkpoint_drift_ms(scheduled_at_ms: u64, captured_at_ms: u64) -> u64 {
    scheduled_at_ms.abs_diff(captured_at_ms)
}

pub fn checkpoint_is_fresh(scheduled_at_ms: u64, captured_at_ms: u64, max_drift_ms: u64) -> bool {
    checkpoint_drift_ms(scheduled_at_ms, captured_at_ms) <= max_drift_ms
}

/// Provider receipt latency. None signals an impossible/invalid clock ordering.
pub fn ingest_latency_ms(observed_at_ms: u64, received_at_ms: u64) -> Option<u64> {
    received_at_ms.checked_sub(observed_at_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(slot: u64, tx: u32, idx: u32, sig: &str, provider: &str, recv: u64) -> EventEnvelope {
        EventEnvelope { slot, transaction_index: tx, event_index: idx, signature: sig.into(),
            provider_id: provider.into(), observed_at_ms: 100, received_at_ms: recv }
    }

    #[test]
    fn replay_order_is_chain_order_not_receive_order() {
        let input = vec![
            event(11, 1, 0, "b", "feed-a", 120),
            event(10, 4, 0, "a", "feed-a", 110),
            event(10, 2, 0, "c", "feed-a", 130),
        ];
        let out = canonicalize_events(input);
        assert_eq!(out.iter().map(|e| e.signature.as_str()).collect::<Vec<_>>(), vec!["c", "a", "b"]);
    }

    #[test]
    fn deduplicates_same_event_across_feeds_and_keeps_earliest_receipt() {
        let out = canonicalize_events(vec![
            event(10, 1, 0, "sig", "slow-feed", 140),
            event(10, 1, 0, "sig", "fast-feed", 120),
        ]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].provider_id, "fast-feed");
    }

    #[test]
    fn different_events_in_same_transaction_are_not_collapsed() {
        let out = canonicalize_events(vec![
            event(10, 1, 0, "sig", "feed", 120),
            event(10, 1, 1, "sig", "feed", 121),
        ]);
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn detects_missing_slots() {
        assert_eq!(missing_slots(100, 104, &[100, 102, 104]), Some(vec![101, 103]));
    }

    #[test]
    fn rejects_invalid_or_unbounded_slot_ranges() {
        assert_eq!(missing_slots(5, 4, &[5]), None);
        assert_eq!(missing_slots(0, 1_000_001, &[]), None);
    }

    #[test]
    fn stale_backfill_checkpoint_is_not_fresh() {
        assert_eq!(checkpoint_drift_ms(1_000, 70_000), 69_000);
        assert!(!checkpoint_is_fresh(1_000, 70_000, 2_000));
        assert!(checkpoint_is_fresh(1_000, 2_000, 2_000));
    }

    #[test]
    fn rejects_impossible_ingest_clock() {
        assert_eq!(ingest_latency_ms(200, 100), None);
        assert_eq!(ingest_latency_ms(100, 150), Some(50));
    }

    #[test]
    fn drops_events_without_dedupe_identity_or_provider() {
        let mut bad = event(1, 0, 0, "", "feed", 100);
        let mut bad_provider = event(1, 0, 0, "sig", "", 100);
        bad_provider.signature = "sig2".into();
        assert!(canonicalize_events(vec![bad, bad_provider]).is_empty());
    }
}
