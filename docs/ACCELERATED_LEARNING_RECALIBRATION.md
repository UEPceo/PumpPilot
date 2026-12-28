# Accelerated learning: event-driven recalibration

Status: implemented 2026-12-28 (migration 163). PAPER only, like
everything it touches. `execution_ready=false` is unaffected.

## What "recalibration" meant before this change

Two different things were already fast, and one was not:

- **Learner history** — the runtime refreshes the NetEdgeLearner's
  sealed-outcome history on every healthy cycle
  (`refresh_learner_history`, keyset cursor over
  `paper_edge_outcomes`). New outcomes are in the learner within
  one cycle.
- **Assessments** — `assess` / `assess_regime` / `learner_edge_for`
  are computed live at decision time from the learner's current
  state. Sizing consumes the current estimate in the same decision
  (see "Sizing" below); there is no stale artifact and no manual
  step.
- **The full learning state as a record** — this was the slow part.
  The complete picture (every bucket's assessment, the pooled
  regime assessments, and the expanding walk-forward / OOS
  graduation report) was only ever produced lazily, inside a
  candidate evaluation that happened to reach the quant stage, and
  it left no durable record. If no candidate reached that stage,
  nothing recomputed or recorded the state — the system only
  "found out" about a graduation-relevant outcome when an unrelated
  entry attempt happened to look.

## The mechanism

Every `RECALIBRATION_OUTCOME_INTERVAL` (**5**) newly sealed real
outcomes, the runtime recomputes the full learning state and
records it in `paper_learning_recalibrations`:

- Trigger: `learning_recalibration::RecalibrationTracker` — due
  when `floor(current / 5) > floor(last_recorded / 5)`, with the
  last recorded count restored from the ledger on startup, so a
  restart neither re-fires a recorded interval nor skips one.
- Computation: `RecalibrationReport::build` — per-bucket
  assessments and `learner_edge_for` values, per-regime pooled
  assessments, and the walk-forward slice copied from the gate's
  own on-demand report (`quant_research_evidence`, the same call
  the allocator uses). The report carries the sha256 of the learner
  snapshot it was computed from (`inputs_digest`), so every record
  is reproducible from exactly its inputs.
- Persistence: `POST /internal/v1/paper/learning-recalibration`,
  idempotent per (account, outcome count); a duplicate with the
  same digest returns the existing row, a duplicate with a
  different digest is a 409 integrity conflict.
- Read surface: `learning_recalibration` in the runtime
  calibration payload, next to `edge_prior`; the daemon restores
  its trigger via
  `GET /internal/v1/paper/accounts/{id}/learning-recalibration`.

Why 5: it is small next to every graduation minimum in the system
(30 per bucket for the learner, 300 OOS trades for the
walk-forward gate), so any threshold crossing is on record within
at most four outcomes of happening; and it is large enough that
the walk-forward fetch does not rerun on every single close. Over
the whole 30-trade calibration window the mechanism fires at most
six times.

## Invariants

- **The record is never an input.** No authorization path reads
  `paper_learning_recalibrations`. `assess` / `learner_edge_for`
  keep reading the learner's live state exactly as before.
- **No criterion moved.** Cohort size, HAC LCB, per-bucket
  minimums (30), the consecutive-loss cooldown and the
  walk-forward graduation gate are byte-identical; the
  recalibration uses the same functions, so its per-bucket
  assessments equal the live ones by construction (pinned by
  `report_matches_live_assessments_exactly`).
- **Authorization invariance.** For the same sealed outcomes, the
  authorize / not-authorize result is identical with and without
  the mechanism; only *when* the full state is recomputed and
  recorded changes (pinned by
  `authorization_is_identical_with_and_without_recalibration`).
- **Best-effort.** A failed fetch or persist is a degraded log
  line; the step never fails a cycle, never freezes an account,
  and defers whole rather than recording a partial state.
- **No fabricated data.** The mechanism creates no outcomes and
  simulates none; with zero sealed outcomes the trigger never
  fires and the table stays empty.

## Sizing (verified, no wiring change needed)

Confidence/risk sizing already consumes the learner's *current*
estimate with no manual step: when a bucket validates,
`learner_edge_for` returns its capped HAC LCB;
`StrategyInputBuild::apply_learner_edge` converts it to the
gross-equivalent edge on the candidate's input in the same
decision, and the validated branch sizes with
`sizing_policy::size` under the existing account/quant caps (the
research branch separately scales by the batch-31 evidence
confidence multiplier in [0.25, 1.0]). No flag gates this path.
`strategy_input_builder` test
`sizing_consumes_current_learner_estimate_as_soon_as_bucket_validates`
pins the chain end to end: 29 sealed outcomes → no edge; the 40th
→ the same learner state produces the edge and the next build
carries it.

## Production verification (deploy day)

With the calibration at 0/30 and zero sealed outcomes, the armed
state is: migration 163 applied, `paper_learning_recalibrations`
empty, the calibration payload reporting
`learning_recalibration.status = "none"`, and no
`paper_runtime_learning_recalibration_recorded` log line — the
trigger correctly unfired. The first record is expected at the
5th sealed outcome.
