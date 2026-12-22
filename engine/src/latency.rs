//! Lock-free per-stage latency histograms (p50/p95/p99/max) for the hot path.
//!
//! Implements the measurement contract of `docs/PAPER_RUNTIME_LATENCY.md`:
//! monotonic clocks for durations, one histogram per pipeline stage, no
//! allocation and no lock on `record`. Buckets are log-linear (8 sub-buckets
//! per power of two, <= 12.5 % relative error), covering 1 ns .. ~584 years.
//! Wall-clock timestamps are only for cross-service correlation and are not
//! handled here.
//!
//! Observability only: recording a sample never authorizes an entry or an
//! exit, never changes a gate, and never substitutes for execution evidence.
//! The hot-path stages (decode..end-to-end) measure in-process work; the
//! daemon cycle stages (reconcile..cycle) mirror the supervisor timings the
//! PAPER daemon already logs per cycle (`reconcile_ms`, `cycle_ms`, ...).
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const SUB_BITS: u32 = 3;
const SUB: usize = 1 << SUB_BITS;
const BUCKETS: usize = 64 * SUB;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Stage {
    /// Provider frame received -> event decoded.
    Decode,
    /// Decoded event -> curve mirror updated.
    MirrorUpdate,
    /// PAPER daemon: confirmed trade-event page fetched from the internal API.
    MirrorFeedFetch,
    /// PAPER daemon: confirmed trade-event JSON decoded into typed CurveEvents.
    MirrorEventDecode,
    /// PAPER daemon: durable trade-event journal persistence request/commit response.
    MirrorJournalPersist,
    /// PAPER daemon: complete fetch/decode/apply/persist page duration.
    MirrorFeedPage,
    /// Mirror updated -> entry/exit decision produced.
    Decision,
    /// Decision -> size-specific quote produced.
    Quote,
    /// Quote -> unsigned transaction built (LIVE path, not implemented here).
    TxBuild,
    /// Provider frame received -> decision (end-to-end hot path).
    EndToEnd,
    /// PAPER daemon: persisted paper-book snapshot reconciliation.
    Reconcile,
    /// PAPER daemon: market-context fetch for open positions.
    MarketContextFetch,
    /// PAPER daemon: exit-quote fetch for open positions.
    ExitQuoteFetch,
    /// PAPER daemon: position processing and directive persistence.
    PositionProcessing,
    /// PAPER daemon: whole supervisor cycle.
    Cycle,
}

pub const STAGES: [Stage; 15] = [
    Stage::Decode,
    Stage::MirrorUpdate,
    Stage::MirrorFeedFetch,
    Stage::MirrorEventDecode,
    Stage::MirrorJournalPersist,
    Stage::MirrorFeedPage,
    Stage::Decision,
    Stage::Quote,
    Stage::TxBuild,
    Stage::EndToEnd,
    Stage::Reconcile,
    Stage::MarketContextFetch,
    Stage::ExitQuoteFetch,
    Stage::PositionProcessing,
    Stage::Cycle,
];

impl Stage {
    pub fn name(self) -> &'static str {
        match self {
            Stage::Decode => "decode",
            Stage::MirrorUpdate => "mirror_update",
            Stage::MirrorFeedFetch => "mirror_feed_fetch",
            Stage::MirrorEventDecode => "mirror_event_decode",
            Stage::MirrorJournalPersist => "mirror_journal_persist",
            Stage::MirrorFeedPage => "mirror_feed_page",
            Stage::Decision => "decision",
            Stage::Quote => "quote",
            Stage::TxBuild => "tx_build",
            Stage::EndToEnd => "end_to_end",
            Stage::Reconcile => "reconcile",
            Stage::MarketContextFetch => "market_context_fetch",
            Stage::ExitQuoteFetch => "exit_quote_fetch",
            Stage::PositionProcessing => "position_processing",
            Stage::Cycle => "cycle",
        }
    }
    fn index(self) -> usize {
        STAGES.iter().position(|s| *s == self).unwrap_or(0)
    }
}

pub struct Histogram {
    counts: Box<[AtomicU64]>,
    total: AtomicU64,
    max: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
fn bucket_of(ns: u64) -> usize {
    if ns < SUB as u64 {
        return ns as usize;
    }
    let msb = 63 - ns.leading_zeros();
    let shift = msb - SUB_BITS;
    let sub = ((ns >> shift) as usize) & (SUB - 1);
    ((msb - SUB_BITS + 1) as usize) * SUB + sub
}

#[inline]
fn bucket_upper(index: usize) -> u64 {
    if index < SUB {
        return index as u64;
    }
    let group = (index / SUB) as u32; // = msb - SUB_BITS + 1
    let sub = (index % SUB) as u64;
    let shift = group - 1;
    (((SUB as u64) | sub) << shift) + ((1u64 << shift) - 1)
}

impl Histogram {
    pub fn new() -> Self {
        let counts = (0..BUCKETS)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            counts,
            total: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn record_ns(&self, ns: u64) {
        self.counts[bucket_of(ns).min(BUCKETS - 1)].fetch_add(1, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed);
        self.max.fetch_max(ns, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
    pub fn max_ns(&self) -> u64 {
        self.max.load(Ordering::Relaxed)
    }

    /// Upper bound of the bucket containing quantile `q` (conservative).
    pub fn quantile_ns(&self, q: f64) -> Option<u64> {
        let n = self.count();
        if n == 0 || !q.is_finite() || !(0.0..=1.0).contains(&q) {
            return None;
        }
        let rank = ((q * n as f64).ceil() as u64).max(1);
        let mut seen = 0u64;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c.load(Ordering::Relaxed);
            if seen >= rank {
                return Some(bucket_upper(i).min(self.max_ns()));
            }
        }
        Some(self.max_ns())
    }

    pub fn reset(&self) {
        for c in self.counts.iter() {
            c.store(0, Ordering::Relaxed);
        }
        self.total.store(0, Ordering::Relaxed);
        self.max.store(0, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub struct PipelineLatency {
    stages: [Histogram; STAGES.len()],
}

impl PipelineLatency {
    pub fn new() -> Self {
        Self::default()
    }
    #[inline]
    pub fn record(&self, stage: Stage, ns: u64) {
        self.stages[stage.index()].record_ns(ns);
    }
    /// Record a duration already measured in whole milliseconds (the unit
    /// the PAPER daemon logs today), saturating instead of wrapping.
    #[inline]
    pub fn record_ms(&self, stage: Stage, ms: u128) {
        self.record(
            stage,
            ms.saturating_mul(1_000_000).min(u64::MAX as u128) as u64,
        );
    }
    #[inline]
    pub fn record_since(&self, stage: Stage, started: Instant) {
        self.record(
            stage,
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
    }
    pub fn histogram(&self, stage: Stage) -> &Histogram {
        &self.stages[stage.index()]
    }

    /// One JSON line per report; values in nanoseconds; null when empty.
    pub fn report_json(&self) -> String {
        let mut parts = Vec::new();
        for s in STAGES {
            let h = self.histogram(s);
            let q = |v: f64| {
                h.quantile_ns(v)
                    .map(|x| x.to_string())
                    .unwrap_or_else(|| "null".into())
            };
            parts.push(format!(
                "\"{}\":{{\"count\":{},\"p50_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"max_ns\":{}}}",
                s.name(),
                h.count(),
                q(0.50),
                q(0.95),
                q(0.99),
                h.max_ns()
            ));
        }
        format!("{{\"latency\":{{{}}}}}", parts.join(","))
    }
}

/// Monotonic marks for one event travelling through the hot path.
#[derive(Clone, Copy, Debug)]
pub struct EventClock {
    pub received: Instant,
    last: Instant,
}

impl EventClock {
    #[inline]
    pub fn start() -> Self {
        let now = Instant::now();
        Self {
            received: now,
            last: now,
        }
    }
    #[inline]
    pub fn from_received(received: Instant) -> Self {
        Self {
            received,
            last: received,
        }
    }
    /// Record the stage that just finished and advance the mark.
    #[inline]
    pub fn mark(&mut self, sink: &PipelineLatency, stage: Stage) {
        let now = Instant::now();
        sink.record(
            stage,
            now.duration_since(self.last)
                .as_nanos()
                .min(u64::MAX as u128) as u64,
        );
        self.last = now;
    }
    #[inline]
    pub fn finish(&self, sink: &PipelineLatency) {
        sink.record(
            Stage::EndToEnd,
            self.received.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_monotonic_and_bounded_error() {
        let mut last = 0usize;
        for ns in [
            0u64,
            1,
            7,
            8,
            9,
            15,
            16,
            100,
            1_000,
            123_456,
            10_000_000_000,
        ] {
            let b = bucket_of(ns);
            assert!(b >= last);
            last = b;
            let upper = bucket_upper(b);
            assert!(upper >= ns, "ns={ns} upper={upper}");
            if ns >= 8 {
                assert!(
                    (upper - ns) as f64 / ns as f64 <= 0.125 + 1e-9,
                    "ns={ns} upper={upper}"
                );
            }
        }
    }

    #[test]
    fn quantiles_track_distribution() {
        let h = Histogram::new();
        for v in 1..=1000u64 {
            h.record_ns(v * 1_000);
        }
        let p50 = h.quantile_ns(0.5).unwrap();
        let p99 = h.quantile_ns(0.99).unwrap();
        assert!((500_000..=570_000).contains(&p50), "p50={p50}");
        assert!((990_000..=1_000_000).contains(&p99), "p99={p99}");
        assert_eq!(h.max_ns(), 1_000_000);
        assert_eq!(h.quantile_ns(2.0), None);
    }

    #[test]
    fn empty_and_reset() {
        let h = Histogram::new();
        assert_eq!(h.quantile_ns(0.5), None);
        h.record_ns(5);
        h.reset();
        assert_eq!(h.count(), 0);
    }

    #[test]
    fn pipeline_report_contains_every_stage() {
        let p = PipelineLatency::new();
        let mut clock = EventClock::start();
        clock.mark(&p, Stage::Decode);
        clock.mark(&p, Stage::MirrorUpdate);
        clock.finish(&p);
        let json = p.report_json();
        for s in STAGES {
            assert!(json.contains(s.name()));
        }
        assert_eq!(p.histogram(Stage::Decode).count(), 1);
        assert_eq!(p.histogram(Stage::Quote).count(), 0);
    }

    #[test]
    fn concurrent_recording_is_lossless() {
        let h = std::sync::Arc::new(Histogram::new());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let h = h.clone();
                std::thread::spawn(move || {
                    for i in 0..10_000 {
                        h.record_ns(i);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(h.count(), 40_000);
    }

    #[test]
    fn daemon_cycle_stages_record_milliseconds() {
        let p = PipelineLatency::new();
        p.record_ms(Stage::Reconcile, 3);
        p.record_ms(Stage::MarketContextFetch, 40);
        p.record_ms(Stage::ExitQuoteFetch, 25);
        p.record_ms(Stage::PositionProcessing, 12);
        p.record_ms(Stage::Cycle, 90);
        assert_eq!(p.histogram(Stage::Reconcile).count(), 1);
        assert_eq!(p.histogram(Stage::Reconcile).max_ns(), 3_000_000);
        assert_eq!(p.histogram(Stage::Cycle).max_ns(), 90_000_000);
        // Hot-path stages stay empty: daemon timings are not hot-path samples.
        assert_eq!(p.histogram(Stage::Decode).count(), 0);
        assert_eq!(p.histogram(Stage::EndToEnd).count(), 0);
        let json = p.report_json();
        for name in [
            "reconcile",
            "market_context_fetch",
            "exit_quote_fetch",
            "position_processing",
            "cycle",
        ] {
            assert!(json.contains(name), "missing {name} in {json}");
        }
    }

    #[test]
    fn record_ms_saturates_instead_of_wrapping() {
        let p = PipelineLatency::new();
        p.record_ms(Stage::Cycle, u128::MAX);
        assert_eq!(p.histogram(Stage::Cycle).max_ns(), u64::MAX);
    }
}
