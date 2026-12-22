# CurveMirror scaling benchmark

This benchmark isolates the in-process cost of applying one 50-event page to
CurveMirror instances containing 1,000, 10,000 and 50,000 live mints.

It compares two implementations against the same seeded state and ordered
events:

- **Clone baseline:** clone the entire mirror, apply each event to the staged
  clone, then replace the live mirror. This reproduces the previous daemon
  transaction pattern.
- **Undo-log batch:** call `apply_batch_transactional` on the live mirror and
  drop the undo token after the in-memory commit, matching the successful
  durable-write path.

Run from `engine/`:

```sh
cargo run --release --locked --bin curve_mirror_bench
```

Each size runs 40 timed samples. Seeding and event-page construction are
excluded from timing. The output reports p50/p95 microseconds, p95 speedup,
and separately instrumented allocation/reallocation counts and requested
bytes. Allocator instrumentation is deliberately outside the timed samples.
The benchmark also asserts state parity for the 50 touched mints.

## Interpretation limits

This is a deterministic synthetic microbenchmark, not a production workload
replay. It measures only local process CPU and allocator activity. It does not
measure Python collector delay, RPC/Yellowstone ingestion, finalized-slot
coverage, PostgreSQL persistence, end-to-end event age, transaction simulation,
signing, Jito submission, landing, confirmation, slippage, or realized PnL.
No execution authorization or strategy edge is implied; indicative CurveMirror
quotes remain `execution_ready=false`.

Record compiler version, CPU model, OS, commit SHA, and whether the machine was
otherwise idle when comparing runs. Use the same host and release profile for
before/after comparisons. Do not compare absolute timings from different
machines as if they were equivalent.
