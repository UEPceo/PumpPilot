# PAPER cohort bootstrap (P1–P3)

The strict route can never produce its first validated cohort: the
NetEdgeLearner has no closed outcomes, so its edge is `None`, and an
uncalibrated edge is exactly what the calibration exemption records
on an otherwise-passing research decision. The cohort stays unproven
*by construction* (issue #500). The bootstrap lane makes that
situation explicit, bounded and measurable instead of implicit.

**Status: implemented behind a flag that ships OFF.** Activation is
phase P4 and requires a separate operator decision with the P2 shadow
data in front of them. Nothing in this document authorizes a trade;
`execution_ready=false` everywhere, as everywhere else in PAPER.
Implemented in PR #770 (migration 159, `engine/src/bootstrap.rs`,
`collector/tests/test_bootstrap_cohort_integration.py`).

## Eligibility (exact)

A deep evaluation is bootstrap-eligible when **every gate that judges
the token or the moment passed** and the only annotations on the
decision are the unproven-edge codes plus known non-gating
annotations. Formally, in `engine/src/bootstrap.rs`:

- `action == EnterPaperResearch`, `research_mode`, `calibration_mode`;
- the reasons contain `calibration_mode_edge_uncalibrated` (present
  exactly when stage 5 passed via the exemption with edge `None`);
- every reason belongs to the non-blocking annotation set (the two
  edge codes, historical-score annotations, indicator-learner
  research demotions, and the exit-reliability overlay annotations).

One more gating reason — any code outside that set, including codes
that do not exist yet — disqualifies. No threshold moves.

## P1 — labels and three-view accounting

Eligible entries under the open lane carry
`cohort_source="bootstrap"` and `edge_exception="bootstrap_no_cohort"`
from intent (`paper_localnet_candidate_intents`) through decision and
position to the sealed outcome v2 (`paper_edge_outcomes`). Schema
CHECKs (migration 159) make the pair inseparable and restrict it to
calibration research entries; the ledger re-validates the pairing in
`record_entry`. The learner counts bootstrap outcomes separately
(`NetEdgeLearner::bootstrap_recorded_count`) but assesses them
identically — the label never changes the authorization math.

The runtime calibration payload exposes
`calibration_mode.bootstrap.views` with three views — `bootstrap`,
`normal`, `combined` — over trades, gross notional, positions and
sealed outcomes. Bootstrap trades count against the shared
calibration budgets. The 1.0 SOL aggregate cap is read **gross**: the
notional counter accumulates at entry and closes never recycle it
(`notional_basis: "gross_no_recycling"`), the conservative reading.

## P2 — shadow eligibility registry

Independent of the flag, the daemon records every shadow-eligible
evaluation in `paper_bootstrap_shadow_observations` (decision + gate
diagnostics as evidence, idempotent per observation). This measures
the real rate of eligible candidates before any activation decision,
the same discipline as RELAXED-SHADOW: measurement only, it
authorizes nothing. Counters ride in the calibration payload
(`bootstrap.shadow.eligible_total`, `eligible_last_24h`,
`last_eligible_at_ms`).

## P3 — the lane (flag OFF)

State lives in the `paper_bootstrap_mode` singleton (migration 159),
seeded disabled with `disabled_reason='bootstrap_lane_not_activated'`.
The daemon's pre-check is `lane_open` from the calibration payload
(lane enabled AND calibration active AND no kill threshold reached);
the ledger re-checks everything transactionally at the entry
boundary. With the flag off, behaviour is identical to the pre-lane
code on every path (the lane application is a no-op and the intent
labels are the normal pair).

When open, the lane enforces:

- **Fixed size 0.25 SOL.** The engine fixes the decision size; the
  ledger rejects any bootstrap fill above the mode row's `size_sol`.
  On the localnet-intent route the executed size is the intent's
  route quote size (0.03 SOL in the current production
  configuration) — below the lane size, never above; the ledger cap
  is the hard bound.
- **Kill criteria.** Realized bootstrap loss ≥ 0.25 SOL or 5
  consecutive losing bootstrap closes latch the lane off inside the
  exit transaction (`bootstrap_kill:realized_loss_limit` /
  `bootstrap_kill:consecutive_losses`). Detective criteria — evidence
  integrity failure, a bootstrap trade found on review to have missed
  a gate, an anomalous eligible rate — latch it via
  `POST /internal/v1/paper/bootstrap-lane-event`, which can only ever
  switch the lane OFF.
- **Graduation.** The lane closes itself at the learner's first
  validated edge (`bootstrap_graduated:edge_available`, reported by
  the daemon after a learner refresh), when the calibration budgets
  are exhausted (the calibration gate disables the mode, which closes
  the lane), or at the end of the calibration window
  (2027-02-14; an inactive calibration mode closes the lane).

Re-enabling after any latch is a new operator decision (P4 rules),
never automatic.
