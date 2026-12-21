## End-to-end latency and launch-slot aggregate contract (2026-12-21)

The pure `collector.latency_aggregation.aggregate_latency_traces` helper
produces schema version 1 from already-loaded decision trace objects. The
caller owns the database query and must bound its time window and row count;
the helper additionally caps input rows at 10,000 and samples per stage at
10,000. It does not perform I/O or feed strategy decisions.

Scalar stage fields are summarized independently. Percentiles use the
nearest-rank convention: sorted sample at index `ceil(p*n)-1`; there is no
interpolation. Empty populations return null p50/p95/p99/max. Invalid,
negative, boolean, non-finite, or missing values are excluded, not coerced
to zero.

Cross-process signature receive-to-decision samples are admitted only when
the persisted Rust trace marks `clock_alignment_status` as
`same_boot_and_time_namespace` and supplies a finite nonnegative
`receive_to_decision_us`. Boot mismatch, namespace mismatch, invalid
monotonic order, unavailable decision clock, and missing receive anchor
remain separate exclusion classes. UTC wall timestamps are never subtracted
from monotonic values by this module.

Launch-slot aggregation is limited to the existing offsets +0/+1/+2.
It reports complete/incomplete counts and coverage percentages separately
for mint and global rows; missing-row counts are kept separately because
they have no proven scope. This aggregate does not claim chain-wide slot
continuity. Per-launch mint-over-global precedence remains the responsibility
of `build_launch_slot_coverage` before aggregation.

This module is a pure aggregation primitive, not yet a database-backed API
or dashboard. No schema migration, collector query, runtime behavior,
candidate gate, PAPER authorization, or LIVE authorization is changed.
