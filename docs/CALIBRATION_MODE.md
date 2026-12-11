# PAPER calibration mode (D1)

Implemented 2026-12-09 (PR: calibration-mode D1). PAPER research only.
**Implementing this mode is not activating it.** Activation is a separate
operator decision by the user, after the VPS sequence (deploy, provider
reconciliation, PAPER unpause) and only while the runtime learning
calibration is ready.

## The problem it solves

The strategy cannot open a PAPER position while `expected_gross_edge_fraction`
is `None`: three gates fail closed on the missing edge, and the edge can only
be calibrated from fully closed, net-of-cost PAPER trades — a circular block
with no honest exit. Calibration mode breaks the circle for a bounded,
labelled research cohort: entries pass stage 5 on a **measured, admissible
round-trip cost** instead of a positive net edge, and every closed trade
feeds the learner (`record_closed`) exactly like any other PAPER trade.

Nothing is invented: no edge, no fill, no outcome, no calibration value is
fabricated anywhere. When the cohort produces a calibrated edge, the mode is
no longer needed and entries return to the normal net-edge path.

## The three gates the mode excuses — and only those

| Gate | Location | Exemption |
|---|---|---|
| Stage 5 (exitability / net edge) | `engine/src/strategy.rs` `evaluate_entry` | Passes when the mode allows it, the edge is `None`, and the measured round-trip cost is admissible (0–20%). Records reason `calibration_mode_edge_uncalibrated`. Forces `EnterPaperResearch`; never `EnterPaper`. |
| Jupiter round-trip quote model | `engine/src/paper_snapshot.rs` `assess_jupiter_round_trip_quote_model` | Only the `expected_net_edge_missing` reason is skipped, and only when the mode allows it and the edge is `None`. A missing minimum-net-edge floor still fails closed; stale quotes, over-ceiling costs and unmeasured costs still fail closed. No reason is pushed for the excused case. |
| PumpSwap round-trip quote model | `engine/src/paper_snapshot.rs` `assess_pumpswap_round_trip_quote_model` | Same exemption as Jupiter. |

The research-only on-chain flow gate is unchanged and still applies.

## What the mode never touches

- **Learning-calibration readiness gate** (`evaluate_learning_calibration`,
  daemon). The mode does **not** bypass it — it measures feed/provider
  health, not edge. While `ready` is false, no entry is evaluated at all.
- **Freeze / pause checks** (`new_entries_frozen`, `strategy_paused`) in the
  daemon and in `paper_execution.rs` open paths.
- **LIVE gates and the kill switch** (migrations 064–066, PRs #384/#387/#388/
  #389/#390). The mode is PAPER research only; no LIVE surface is touched.
- **Account risk gates** (`strategy.rs`): `risk_fraction ≤ 0.01`,
  `daily_loss_fraction ∈ (0, 0.03)`; research mode caps effective risk at
  `min(risk_fraction, 0.001)` (0.1% of equity per trade). Unchanged.
- **The `live_execution_controls` CHECKs** from migration 065 (operator /
  reason / capital / cluster on armed rows). The mode does not relax them.

## Enforcement: two layers

1. **Daemon pre-check.** The daemon already polls
   `GET /internal/v1/runtime/calibration` every 60 s. The payload now
   carries a `calibration_mode` object (see below). The flag is threaded
   `evaluate_learning_calibration` → main loop →
   `process_candidate_preselection`, applied to the assembled build via
   `StrategyInputBuild::apply_calibration_mode` before strategy evaluation.
   On PR #418's proposed branch, candidate preselection no longer calls
   `open_candidate_paper_position`; calibration mode does not bypass the
   independent PumpSwap localnet-intent evidence gate.
   Mode transitions are logged (`paper_runtime_calibration_mode_transition`).
2. **Ledger boundary (authoritative).** `record_entry`
   (`collector/paper_ledger.py`) locks the singleton mode row and checks
   enablement, expiry and budgets **in the same transaction as the insert**.
   A race between the daemon's 60 s view and the ledger state fails closed
   here. Expiry is judged against server time, never the client-supplied
   `observed_at`: a backdated observation must not outlive the mode window.
   `record_exit` folds each exit fill's incremental realized loss
   into the loss budget (losses only; gains never extend it).

## Caps

Seeded by migration `068_paper_calibration_mode.sql`, disabled:

| Cap | Value |
|---|---|
| Window | 60 days from `enabled_at` (`expires_at`) |
| Max trades | 30 |
| Max aggregate entry notional | 1.0 SOL |
| Max realized loss | 0.5 SOL |
| Max open positions | 1 (existing `PortfolioRiskConfig`) |
| Per-trade risk | 0.1% of equity (existing research cap) |
| Daily loss | < 3% of equity (existing bound) |

The 1.0 SOL notional figure assumes the $50–100 frame at a plausible SOL
price. **The operator must re-derive the SOL figure from the live SOL price
at enablement and record it in `enable_reason`.** Caps are policy: changing
them is a PR, not a runtime knob.

Auto-disable triggers (any one): `trades_opened ≥ max_trades`,
`notional_opened_sol ≥ max_notional_sol`,
`realized_loss_sol ≥ max_loss_sol`, `now() ≥ expires_at`, operator disable,
or a `risk_limit` latch / freeze (honored upstream). On auto-disable the
ledger flips the row to disabled with `disabled_reason`
(`budget_exhausted:<bound>`) in the same transaction. Re-enabling after
expiry or exhaustion is a **new operator decision**, never an automatic
reset — counters are monotonic within one calibration window.

## Operator runbook

The mode row is the source of truth; there is no env var and no new HTTP
endpoint. All statements run against the collector PostgreSQL
(`DATABASE_URL` of the compose stack) as an operator.

**1. Inspect the current state:**

```sql
SELECT enabled, enabled_at, expires_at, enabled_by, enable_reason,
       max_trades, trades_opened,
       max_notional_sol, notional_opened_sol,
       max_loss_sol, realized_loss_sol,
       disabled_at, disabled_reason
FROM paper_calibration_mode WHERE id = 1;
```

**2. Enable (only after the user explicitly decides to activate):**

```sql
UPDATE paper_calibration_mode
SET enabled = TRUE,
    enabled_at = now(),
    enabled_by = '<operator>',
    enable_reason = '<why, with the SOL price used to derive the 1.0 SOL notional cap>',
    expires_at = now() + interval '60 days',
    max_trades = 30,
    max_notional_sol = 1.0,
    max_loss_sol = 0.5,
    trades_opened = 0,
    notional_opened_sol = 0,
    realized_loss_sol = 0,
    disabled_at = NULL,
    disabled_reason = NULL,
    updated_at = now()
WHERE id = 1;
```

The daemon picks the change up within 60 s (no restart). The account must
already be unpaused (audited `collector.paper_account_unpause`, approved
reason, after quorum reconciliation) and the runtime calibration `ready`;
otherwise entries stay deferred and the mode just sits enabled.

**3. Disable at any time:**

```sql
UPDATE paper_calibration_mode
SET enabled = FALSE, disabled_at = now(),
    disabled_reason = '<operator reason>', updated_at = now()
WHERE id = 1;
```

Disabling stops new calibration entries immediately (ledger rejects with
`calibration_mode_disabled`); open positions keep being managed and closed
normally, and their exits still fold into the (frozen) loss counter.

**4. Observe.** Watch the daemon log for
`paper_runtime_calibration_mode_transition` and for entries whose decision
carries `calibration_mode_edge_uncalibrated`, and watch the mode counters
(`trades_opened`, `notional_opened_sol`, `realized_loss_sol`) in the query
above. The mode disables itself at any cap; do not re-enable to "top it
up" — that is a new decision with a fresh review.

## Labelling and reading the cohort

- `paper_decisions.calibration_mode`, `paper_positions.calibration_mode`,
  `paper_strategy_observations.calibration_mode` are `BOOLEAN NOT NULL
  DEFAULT FALSE`, with CHECKs that calibration implies research mode
  (`action = 'EnterPaperResearch'`). The API observation handler accepts
  the optional `calibration_mode` boolean in the decision JSON and includes
  it in the idempotency comparison.
- The runtime calibration payload (`GET /internal/v1/runtime/calibration`)
  carries:
  `{"enabled","enabled_at","expires_at","enabled_by","enable_reason","max_trades","trades_opened","max_notional_sol","notional_opened_sol","max_loss_sol","realized_loss_sol","disabled_at","disabled_reason"}`.
  A missing table/row reports `enabled: false` (fail-closed).
- `collector/shadow_walk_forward.py` reads `o.calibration_mode` and reports
  `rows_by_calibration_mode` (`calibration_mode` vs `standard`) so the
  calibration cohort is measurable separately from any other research
  sample. It is still counterfactual shadow data: it never sets
  `expected_gross_edge_fraction` on its own.

## What is still missing before activation

- **User decision to activate** (this PR only implements the mode).
- **VPS sequence**: deploy current main, reconcile providers
  (`solana-public` with `--allow-blocked-peer`, then `publicnode`), verify
  quorum 2 and `integrity_blocked=false` on both.
- **PAPER research account unpause** with the approved reason, after the
  quorum reconciliation (the account is `paused=true, entries_frozen=true`
  since the 6 Dec integrity freeze).
- **Runtime calibration `ready`** (duration + decoded-event / graph / curve /
  snapshot counts + dual feeds healthy). The mode does not bypass it.
- **F1/F2** before any LIVE activation (separate workstream; unrelated to
  this PAPER-only mode).
- **Localnet acceptance** (`deployment/run_p0_localnet_acceptance.sh`) and
  the P0-2 localnet import edge exemption remain a separate follow-up.

## Tests

- Rust: `strategy.rs` (exemption, cost ceiling, never non-research,
  ignored with calibrated edge), `paper_snapshot.rs` (both quote models:
  exemption, missing buffer still fails, over-ceiling cost still fails),
  `strategy_input_builder.rs` (`apply_calibration_mode`),
  `paper_runtime_daemon.rs` (payload parsing, gate consequences).
- Python: `collector/tests/test_paper_ledger_integration.py` (ledger gate,
  budgets, latches, loss folding, observation labelling, payload object),
  `collector/tests/test_shadow_walk_forward.py` (cohort labelling).
