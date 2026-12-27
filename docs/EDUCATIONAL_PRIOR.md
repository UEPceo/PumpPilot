# Educational prior for the NetEdgeLearner — shadow only (F1–F3)

Design: `diseno-prior-educativo-2026-12-27.md` (workspace hidden
files) + measurement `medicion-prior-educativo-2026-12-27.md`.
Issue #500. `execution_ready=false` throughout; nothing in this
feature can authorize, size, or gate anything.

## What it is

A prior is **knowledge, not evidence**: a small, discounted,
inseparably labelled belief about net edge, built offline from
counterfactual shadow price paths. It lets the system *estimate*
earlier (by at most κ real trades); it can never make it *authorize*
earlier. With the data that exists today, a faithful prior is a
**negative** prior (the shadow pool, net of the repo's own cost
haircut, centres near −3.0% per trade): what it mostly teaches,
earlier, is the bad news — and it eliminates the ~7% of lucky false
graduations the real-only learner produces on negative-truth
streams.

## Pieces

| Phase | Piece | Where |
|---|---|---|
| F1 | Offline artifact constructor | `collector/build_bucket_prior.py` |
| F1 | Combined estimator, Python mirror (validation) | `collector/shadow_walk_forward.py::assess_with_prior` |
| F2 | Artifact type, combined estimator, miscalibration detector | `engine/src/edge_prior.rs` |
| F2 | Shadow computation + persistence from the daemon | `paper_runtime_daemon.rs::update_edge_prior_shadow` |
| F2 | Ledger client + internal endpoints | `paper_ledger_client.rs`, `collector/api.py` |
| F3 | Read surface (`edge_prior` in the runtime calibration payload) | `collector/api.py::_edge_prior_status` |
| — | Persistence | migration `160_edge_prior_shadow.sql` |

## Hard bounds (validated, never clamped in silence)

- **κ ≤ 10** pseudo-values (default 5): at most `MIN_SAMPLES / 3`,
  so a prior alone (n_real = 0) can never reach the estimation
  minimum — arithmetic, not policy.
- Pseudo-values are the deterministic equispaced quantiles of the
  net shadow pool and carry its real dispersion; a constant prior
  makes the HAC estimate `None` by the statistics module's own
  anti-fabricated-certainty guard.
- Source window ≤ 14 days, horizon 900 s, winsorized to
  [−0.99, +2.0], netted with the flat 2.06% round-trip haircut plus
  a 0.5% exit-slippage allowance.
- Calendar decay: 30-day half-life on κ; below κ_eff < 1 the prior
  is `expired` and contributes zero.
- Miscalibration detector: with ≥10 real outcomes in a regime, a
  real-vs-prior distance beyond 2 pooled SE retires the prior; with
  ≥15, opposite signs across zero retire it on their own. The
  retirement latches the artifact to `miscalibrated` in the ledger
  and is durable until a human reviews and builds a new artifact.

## Invariants (pinned by tests)

- **I1** — Authorization is bit-identical with or without a prior:
  `assess` / `learner_edge_for` never read it (the prior lives
  outside `NetEdgeLearner`; the shadow computation takes `&learner`
  and copies series through read-only accessors).
- **I2** — A prior alone never estimates: combined mean stays
  `None` below the real sample floors.
- **I3** — Every combined estimate serializes with
  `source: "synthetic_prior"` and the triple
  `(n_real, kappa_eff, prior_mean)`. There is no other serialization.
- **I4** — No route to the ledger or the walk-forward: pseudo-values
  have no `position_id`, never pass `record_closed`, and are never
  written to `paper_edge_outcomes`; the graduation gate reads only
  that table.
- **I5** — Corrupt, expired or miscalibrated prior ⇒ κ_eff = 0 and
  the system is exactly the pre-prior one.

A combined positive signal (LCB > 0 with ≥20 real outcomes in scope)
is surfaced as `signal_review` — a human-review trigger, never an
authorization. The real-only floors are unchanged: authorization
still requires 30 real outcomes in the bucket with a positive
real-only HAC LCB, and bootstrap-lane graduation still requires
`has_validated_edge()` on real outcomes only.

## Operating it

Build (offline, review the printed artifact like a small PR):

```bash
DATABASE_URL=... python -m collector.build_bucket_prior --output prior.json
DATABASE_URL=... python -m collector.build_bucket_prior --insert
```

`--insert` supersedes the currently active artifact and assigns the
next version in one transaction. The daemon picks the artifact up
within ~5 minutes, computes combined estimates next to each learner
refresh, and persists them when they change (plus a 30-minute
repost). The Android/runtime calibration payload shows the result
under `edge_prior`.

**Rollback:** mark the artifact non-active
(`UPDATE paper_edge_prior_artifacts SET status='retired' WHERE status='active'`)
and the system is exactly the pre-prior one. Removing the code is
equally safe: the endpoints and tables are read by nothing else.

**F4 (any real influence of the combined estimate) is out of scope
and discouraged by the design.** It would need a separate proposal
with F2 shadow data in front of the operator.
