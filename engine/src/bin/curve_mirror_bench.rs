//! Reproducible CurveMirror scaling benchmark.
//!
//! Compares the previous clone-the-whole-mirror page transaction against the
//! bounded undo-log transaction now used by the PAPER daemon. Seed/setup is
//! excluded. Each sample applies one 50-event page to a mirror with 1k/10k/50k
//! live mints. This is in-process CPU/allocation instrumentation only; it says
//! nothing about RPC, Yellowstone, slot coverage, transaction landing, or PnL.
//!
//! Run: cargo run --release --locked --bin curve_mirror_bench
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use pumppilot_engine::curve_mirror::{CurveEvent, CurveMirror, MAX_CURVES};
use pumppilot_engine::pump_trade_event::PumpTradeEvent;

const PAGE: usize = 50;
const SAMPLES: usize = 40;

static TRACK: AtomicBool = AtomicBool::new(false);
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static REALLOCS: AtomicU64 = AtomicU64::new(0);
static DEALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static REQUESTED_BYTES: AtomicU64 = AtomicU64::new(0);

struct CountingAllocator;
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACK.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            REQUESTED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if TRACK.load(Ordering::Relaxed) {
            DEALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if TRACK.load(Ordering::Relaxed) {
            REALLOCS.fetch_add(1, Ordering::Relaxed);
            REQUESTED_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn event(mint_id: usize, slot: u64, tx: u64) -> CurveEvent {
    let mut mint = [0u8; 32];
    mint[..8].copy_from_slice(&((mint_id as u64) + 1).to_le_bytes());
    CurveEvent {
        signature: format!("curve-mirror-bench-{slot}-{tx}-{mint_id}"),
        slot,
        transaction_index: Some(tx),
        event_index: 0,
        provider_agreement_count: 2,
        confirmed: true,
        quote_mint: None,
        event: PumpTradeEvent {
            mint,
            sol_amount: 10_000_000,
            token_amount: 300_000_000,
            is_buy: true,
            user: [9; 32],
            timestamp: 1_765_000_000,
            virtual_sol_reserves: 30_000_000_000 + slot,
            virtual_token_reserves: 1_073_000_000_000_000,
            real_sol_reserves: 20_000_000_000,
            real_token_reserves: 900_000_000_000_000,
            fee_recipient: [3; 32],
            fee_basis_points: 95,
            fee: 95_000,
            creator: [4; 32],
            creator_fee_basis_points: 30,
            creator_fee: 30_000,
            opaque_tail: Vec::new(),
        },
    }
}

fn seed(mints: usize) -> CurveMirror {
    assert!(mints <= MAX_CURVES);
    let mut mirror = CurveMirror::new();
    for id in 0..mints {
        mirror.apply(event(id, 1, (id % 50) as u64)).expect("valid seed event");
    }
    mirror
}

fn page(mints: usize, sample: usize) -> Vec<CurveEvent> {
    (0..PAGE)
        .map(|offset| event(offset % mints, 2 + sample as u64, offset as u64))
        .collect()
}

fn percentile(sorted: &[u128], p: usize) -> u128 {
    let index = ((sorted.len() - 1) * p + 99) / 100;
    sorted[index.min(sorted.len() - 1)]
}

fn report(mints: usize) {
    let seed_mirror = seed(mints);
    let mut clone_mirror = seed_mirror.clone();
    let mut undo_mirror = seed_mirror;
    let mut clone_times = Vec::with_capacity(SAMPLES);
    let mut undo_times = Vec::with_capacity(SAMPLES);

    for sample in 0..SAMPLES {
        let events = page(mints, sample);

        let started = Instant::now();
        let mut staged = clone_mirror.clone();
        for event in &events {
            staged.apply(event.clone()).expect("clone baseline apply");
        }
        clone_mirror = staged;
        clone_times.push(started.elapsed().as_nanos());

        let started = Instant::now();
        let (_, undo) = undo_mirror
            .apply_batch_transactional(&events)
            .expect("undo-log batch apply");
        drop(undo); // durable commit succeeded in this in-memory benchmark
        undo_times.push(started.elapsed().as_nanos());
    }

    for id in 0..PAGE {
        let mut mint = [0u8; 32];
        mint[..8].copy_from_slice(&((id as u64) + 1).to_le_bytes());
        assert_eq!(clone_mirror.get(&mint), undo_mirror.get(&mint), "state parity mint {id}");
    }

    let clone_alloc = allocation_sample(&mut clone_mirror, mints, true);
    let undo_alloc = allocation_sample(&mut undo_mirror, mints, false);

    clone_times.sort_unstable();
    undo_times.sort_unstable();
    println!(
        "{{\"mints\":{},\"page_events\":{},\"samples\":{},\"clone_baseline_p50_us\":{:.3},\"clone_baseline_p95_us\":{:.3},\"undo_log_p50_us\":{:.3},\"undo_log_p95_us\":{:.3},\"p95_speedup\":{:.3},\"clone_allocs\":{},\"undo_allocs\":{},\"clone_requested_bytes\":{},\"undo_requested_bytes\":{},\"state_parity\":true,\"execution_ready\":false}}",
        mints, PAGE, SAMPLES,
        percentile(&clone_times, 50) as f64 / 1_000.0,
        percentile(&clone_times, 95) as f64 / 1_000.0,
        percentile(&undo_times, 50) as f64 / 1_000.0,
        percentile(&undo_times, 95) as f64 / 1_000.0,
        percentile(&clone_times, 95) as f64 / percentile(&undo_times, 95).max(1) as f64,
        clone_alloc.0, undo_alloc.0, clone_alloc.1, undo_alloc.1
    );
}

fn allocation_sample(mirror: &mut CurveMirror, mints: usize, clone_baseline: bool) -> (u64, u64) {
    let events = page(mints, SAMPLES + 10);
    ALLOCS.store(0, Ordering::Relaxed);
    REALLOCS.store(0, Ordering::Relaxed);
    REQUESTED_BYTES.store(0, Ordering::Relaxed);
    DEALLOC_BYTES.store(0, Ordering::Relaxed);
    TRACK.store(true, Ordering::SeqCst);
    if clone_baseline {
        let mut staged = mirror.clone();
        for event in &events {
            staged.apply(event.clone()).expect("allocation probe baseline apply");
        }
        *mirror = staged;
    } else {
        let (_, undo) = mirror.apply_batch_transactional(&events).expect("allocation probe undo-log");
        drop(undo);
    }
    TRACK.store(false, Ordering::SeqCst);
    (
        ALLOCS.load(Ordering::Relaxed) + REALLOCS.load(Ordering::Relaxed),
        REQUESTED_BYTES.load(Ordering::Relaxed),
    )
}

fn main() {
    for mints in [1_000usize, 10_000, 50_000] {
        report(mints);
    }
    println!("{{\"scope\":\"in_process_cpu_and_allocator_counts\",\"network_rpc_yellowstone_postgres_landing_measured\":false,\"allocations_are_instrumented_separately\":true,\"note\":\"40 samples; one 50-event page per sample; seed excluded; p95 is nearest-rank; no execution or profitability claim\"}}");
}
