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


use crate::event_replay::{canonicalize_events, EventEnvelope};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CollectorConfig {
    pub min_healthy_feeds: usize,
    pub max_heartbeat_age_ms: u64,
    pub max_slot_skew: u64,
    pub max_pending_events: usize,
    pub max_dedupe_entries: usize,
    pub max_gap_width: u64,
}
impl Default for CollectorConfig {
    fn default() -> Self {
        Self { min_healthy_feeds: 2, max_heartbeat_age_ms: 2_000,
            max_slot_skew: 5, max_pending_events: 20_000,
            max_dedupe_entries: 100_000, max_gap_width: 1_000_000 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectorError {
    EmptyProviderId, EmptySignature, UnknownProvider, DisconnectedProvider,
    InvalidClock, Backpressure, InvalidGapRange, GapNotFound, ReconciliationNotVerified,
    InvalidConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestDisposition { Accepted, Duplicate, ReplacedWithEarlierObservation }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeHealth {
    pub feeds: CollectorHealth,
    pub slot_gaps: Vec<(u64, u64)>,
    pub provider_slot_regressions: Vec<String>,
    pub pending_events: usize,
    pub queue_saturated: bool,
    pub healthy: bool,
}

#[derive(Clone, Debug)]
pub struct CollectorCore {
    config: CollectorConfig,
    providers: BTreeMap<String, FeedHeartbeat>,
    pending: BTreeMap<(String, u32), EventEnvelope>,
    seen: BTreeSet<(String, u32)>,
    seen_order: VecDeque<(String, u32)>,
    slot_gaps: Vec<(u64, u64)>,
    provider_slot_regressions: BTreeSet<String>,
}

impl CollectorCore {
    pub fn new(config: CollectorConfig) -> Result<Self, CollectorError> {
        if config.min_healthy_feeds == 0 || config.max_pending_events == 0
            || config.max_dedupe_entries == 0 || config.max_gap_width == 0 {
            return Err(CollectorError::InvalidConfig);
        }
        Ok(Self {
            config, providers: BTreeMap::new(), pending: BTreeMap::new(),
            seen: BTreeSet::new(), seen_order: VecDeque::new(),
            slot_gaps: Vec::new(), provider_slot_regressions: BTreeSet::new(),
        })
    }

    /// Register/update a provider heartbeat. Slot regression is recorded as an integrity fault.
    pub fn update_provider(&mut self, heartbeat: FeedHeartbeat) -> Result<(), CollectorError> {
        if heartbeat.provider_id.trim().is_empty() { return Err(CollectorError::EmptyProviderId); }
        if let Some(previous) = self.providers.get(&heartbeat.provider_id) {
            if heartbeat.latest_slot < previous.latest_slot {
                self.provider_slot_regressions.insert(heartbeat.provider_id.clone());
            }
        }
        self.providers.insert(heartbeat.provider_id.clone(), heartbeat);
        Ok(())
    }

    /// Ingest only normalized events from a registered, currently connected provider.
    /// Durable uniqueness must also be enforced by PostgreSQL; this is a bounded hot-path cache.
    pub fn ingest(&mut self, event: EventEnvelope) -> Result<IngestDisposition, CollectorError> {
        if event.signature.trim().is_empty() { return Err(CollectorError::EmptySignature); }
        if event.provider_id.trim().is_empty() { return Err(CollectorError::EmptyProviderId); }
        if crate::event_replay::ingest_latency_ms(event.observed_at_ms, event.received_at_ms).is_none() {
            return Err(CollectorError::InvalidClock);
        }
        match self.providers.get(&event.provider_id) {
            None => return Err(CollectorError::UnknownProvider),
            Some(provider) if !provider.connected => return Err(CollectorError::DisconnectedProvider),
            _ => {}
        }
        let key = (event.signature.clone(), event.event_index);
        if self.seen.contains(&key) {
            if let Some(existing) = self.pending.get(&key) {
                if event.received_at_ms < existing.received_at_ms {
                    self.pending.insert(key, event);
                    return Ok(IngestDisposition::ReplacedWithEarlierObservation);
                }
            }
            return Ok(IngestDisposition::Duplicate);
        }
        if self.pending.len() >= self.config.max_pending_events {
            return Err(CollectorError::Backpressure);
        }
        self.seen.insert(key.clone());
        self.seen_order.push_back(key.clone());
        self.pending.insert(key, event);
        while self.seen_order.len() > self.config.max_dedupe_entries {
            if let Some(oldest) = self.seen_order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        Ok(IngestDisposition::Accepted)
    }

    /// Drain pending events in canonical chain order. Persistence must happen before
    /// downstream decoding/strategy use; this core itself does not write to a database.
    pub fn drain_events(&mut self, max_items: usize) -> Vec<EventEnvelope> {
        if max_items == 0 { return Vec::new(); }
        let events = std::mem::take(&mut self.pending);
        let mut ordered = canonicalize_events(events.into_values().collect());
        if ordered.len() > max_items {
            let remainder = ordered.split_off(max_items);
            for event in remainder {
                self.pending.insert((event.signature.clone(), event.event_index), event);
            }
        }
        ordered
    }

    /// Record a gap reported by a block/slot-aware provider adapter. Never infer gaps
    /// merely from absent trade events because Solana slots may legitimately be empty.
    pub fn mark_slot_gap(&mut self, start: u64, end: u64) -> Result<(), CollectorError> {
        if end < start || end - start > self.config.max_gap_width {
            return Err(CollectorError::InvalidGapRange);
        }
        if !self.slot_gaps.contains(&(start, end)) { self.slot_gaps.push((start, end)); }
        Ok(())
    }

    /// A gap can only be cleared after an adapter has independently backfilled and verified it.
    pub fn resolve_slot_gap(&mut self, start: u64, end: u64, source_verified: bool) -> Result<(), CollectorError> {
        if !source_verified { return Err(CollectorError::ReconciliationNotVerified); }
        let index = self.slot_gaps.iter().position(|g| *g == (start, end))
            .ok_or(CollectorError::GapNotFound)?;
        self.slot_gaps.remove(index);
        Ok(())
    }

    pub fn resolve_provider_slot_regression(&mut self, provider_id: &str, source_verified: bool)
        -> Result<(), CollectorError> {
        if !source_verified { return Err(CollectorError::ReconciliationNotVerified); }
        if !self.provider_slot_regressions.remove(provider_id) { return Err(CollectorError::UnknownProvider); }
        Ok(())
    }

    pub fn health(&self, now_ms: u64) -> RuntimeHealth {
        let feeds: Vec<_> = self.providers.values().cloned().collect();
        let mut feed_health = evaluate_feed_health(now_ms, &feeds, self.config.min_healthy_feeds,
            self.config.max_heartbeat_age_ms, self.config.max_slot_skew);
        let saturated = self.pending.len() >= self.config.max_pending_events;
        let healthy = feed_health.healthy && self.slot_gaps.is_empty()
            && self.provider_slot_regressions.is_empty() && !saturated;
        feed_health.healthy = healthy;
        RuntimeHealth {
            feeds: feed_health, slot_gaps: self.slot_gaps.clone(),
            provider_slot_regressions: self.provider_slot_regressions.iter().cloned().collect(),
            pending_events: self.pending.len(), queue_saturated: saturated, healthy,
        }
    }

    pub fn pending_len(&self) -> usize { self.pending.len() }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    fn heartbeat(id:&str, at:u64, slot:u64) -> FeedHeartbeat {
        FeedHeartbeat { provider_id:id.into(), received_at_ms:at, latest_slot:slot, connected:true }
    }
    fn event(sig:&str, provider:&str, slot:u64, received:u64) -> EventEnvelope {
        EventEnvelope { slot, transaction_index:0, event_index:0, signature:sig.into(),
            provider_id:provider.into(), observed_at_ms:received.saturating_sub(10), received_at_ms:received }
    }
    fn core() -> CollectorCore {
        let mut c=CollectorCore::new(CollectorConfig { max_pending_events:2, max_dedupe_entries:10, ..CollectorConfig::default() }).unwrap();
        c.update_provider(heartbeat("a",990,100)).unwrap();
        c.update_provider(heartbeat("b",990,101)).unwrap();
        c
    }

    #[test] fn ingests_and_drains_in_chain_order() {
        let mut c=core();
        c.ingest(event("later","a",102,995)).unwrap();
        c.ingest(event("earlier","b",101,996)).unwrap();
        let out=c.drain_events(10);
        assert_eq!(out.iter().map(|e|e.signature.as_str()).collect::<Vec<_>>(),vec!["earlier","later"]);
        assert_eq!(c.pending_len(),0);
    }
    #[test] fn deduplicates_same_signature_and_event_index_across_providers() {
        let mut c=core();
        assert_eq!(c.ingest(event("sig","a",100,995)),Ok(IngestDisposition::Accepted));
        assert_eq!(c.ingest(event("sig","b",100,994)),Ok(IngestDisposition::ReplacedWithEarlierObservation));
        let out=c.drain_events(10);
        assert_eq!(out.len(),1); assert_eq!(out[0].provider_id,"b");
    }
    #[test] fn applies_bounded_backpressure_without_dropping_existing_events() {
        let mut c=core();
        c.ingest(event("one","a",100,995)).unwrap();
        c.ingest(event("two","b",101,996)).unwrap();
        assert_eq!(c.ingest(event("three","a",102,997)),Err(CollectorError::Backpressure));
        assert_eq!(c.pending_len(),2);
    }
    #[test] fn rejects_unknown_disconnected_and_clock_invalid_sources() {
        let mut c=core();
        assert_eq!(c.ingest(event("x","unknown",100,995)),Err(CollectorError::UnknownProvider));
        let mut h=heartbeat("off",990,100); h.connected=false; c.update_provider(h).unwrap();
        assert_eq!(c.ingest(event("y","off",100,995)),Err(CollectorError::DisconnectedProvider));
        let mut bad=event("z","a",100,995); bad.observed_at_ms=1_000; bad.received_at_ms=999;
        assert_eq!(c.ingest(bad),Err(CollectorError::InvalidClock));
    }
    #[test] fn slot_gap_blocks_health_until_verified_reconciliation() {
        let mut c=core();
        assert!(c.health(1_000).healthy);
        c.mark_slot_gap(105,107).unwrap();
        assert!(!c.health(1_000).healthy);
        assert_eq!(c.resolve_slot_gap(105,107,false),Err(CollectorError::ReconciliationNotVerified));
        c.resolve_slot_gap(105,107,true).unwrap();
        assert!(c.health(1_000).healthy);
    }
    #[test] fn provider_slot_regression_blocks_health_until_verified() {
        let mut c=core();
        c.update_provider(heartbeat("a",995,90)).unwrap();
        assert!(!c.health(1_000).healthy);
        // A later independently verified checkpoint catches the regressed provider up.
        c.update_provider(heartbeat("a",998,100)).unwrap();
        c.resolve_provider_slot_regression("a",true).unwrap();
        assert!(c.health(1_000).healthy);
    }
    #[test] fn rejects_unbounded_slot_gap() {
        let mut c=core();
        assert_eq!(c.mark_slot_gap(0,1_000_001),Err(CollectorError::InvalidGapRange));
    }
}
