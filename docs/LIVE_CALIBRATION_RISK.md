# LIVE calibration risk limits

Approved by the user 2026-12-09: **two months of LIVE calibration, $50-$100
initial capital, moderate-aggressive risk appetite** — "No hace falta que
seamos muy conservadores. Prefiero arriesgar un poco y tener oportunidad de
conseguir beneficios."

This document is the policy record. The enforced implementation is:

- **Decision layer (Rust):** `engine/src/live_risk.rs` —
  `LiveCalibrationRiskPolicy`, `check_entry` / `apply_open` / `apply_close`,
  `rearm`, `status`. Unit-tested in-file.
- **Authoritative persisted layer (PostgreSQL):** migration
  `064_live_calibration_risk_limits.sql` plus `collector/live_risk.py` —
  `initialize_live_calibration_risk`, `check_live_entry`,
  `record_live_open`, `record_live_close`, `rearm_live_risk`, with a
  `status` / `initialize` / `check` / `open` / `close` / `rearm` operator
  CLI (`python -m collector.live_risk …`, `DATABASE_URL` required).
  Unit tests in `collector/tests/test_live_risk.py`, integration tests in
  `collector/tests/test_live_risk_integration.py`.

Both layers enforce the same numbers. Neither weakens any PAPER gate:
PAPER keeps its own SOL-denominated limits (`docs/PORTFOLIO_CAPITAL_RISK.md`,
`engine/src/paper_execution.rs`, migration 063).

## The numbers

All limits are fractions of **initial capital**; USD columns are at the
$100 design point, with the $50 values in parentheses.

| Limit | Fraction | $ at $100 ($ at $50) |
|---|---|---|
| Per-trade notional | 10% | $10.00 ($5.00) |
| Max open positions | 1 | 1 (1) |
| Max aggregate open exposure | 10% | $10.00 ($5.00) |
| Open exposure per bucket | 10% | $10.00 ($5.00) |
| Cumulative realized loss per bucket | 20% | $20.00 ($10.00) |
| Daily loss limit | 10% | $10.00 ($5.00) |
| Total loss limit — automatic halt | 50% | $50.00 ($25.00) |
| Calibration window | 60 days | 60 days |

Capital outside $50-$100 is rejected at policy construction, never
clamped. Widening the range is a deliberate policy change (a PR), not a
runtime knob.

## Why these numbers

- **Per-trade 10%.** Pump.fun trades carry fixed costs (priority fees,
  ~1% curve fee, slippage). A 2% trade would be eaten by costs and could
  never demonstrate an edge; 25%+ would let a single rug take a quarter
  of the stake. 10% keeps each trade meaningful while leaving ten
  full-size trades of runway.
- **Max 1 open position.** The same real maximum the PAPER loop already
  has (PR #373): without executable mark-to-market the account snapshot
  goes partial with any open position, so a second entry cannot be
  evaluated. For a $50-$100 account one position at a time also keeps
  risk legible: the per-trade cap *is* the max exposure.
- **Daily loss 10%.** One full loss of a $10 position (a rug to zero)
  stops trading for the rest of the UTC day. That blocks revenge trading
  after the worst single outcome, without halting on noise.
- **Total loss 50%.** Calibration is *supposed* to cost money — it buys
  the closed-trade cohort the learner needs — but losing more than half
  the stake means the approach or the regime is broken. The halt trips
  automatically, preserves at least the other half, and only an explicit
  operator re-arm (with a recorded reason) can resume. The daily limit
  binds first in a bleed (five max-loss days); the total limit is the
  backstop that cannot be dodged by spreading losses across days.
- **Per-bucket realized loss 20%.** A learner bucket (`regime=N/setup=M`)
  that has cost $20 in realized losses stops being funded, while other
  buckets keep trading. Only losses accumulate: later wins in the same
  bucket do not erase its loss history. The open-exposure-per-bucket cap
  is trivially the per-trade cap while max open positions is 1, and
  becomes binding if that cap is ever raised. (Buckets are the learner's
  `SetupKey { regime, setup }`; see `collector/shadow_walk_forward.py`
  `bucket_key` for the fallback form.)
- **60-day window.** The calibration the user approved is two months.
  Entries after the window are rejected; extending it is a deliberate
  policy decision, not something the runtime can do on its own.

There is intentionally **no cap on the number of trades**: the daily and
total loss limits already bound the capital at risk, and realized PnL is
always net of all measured costs (fees, slippage, rent), so churn that
loses money trips the daily limit. A trade-count cap can be added later
if the cohort needs bounding for a different reason.

## How enforcement works

1. **Initialize (operator, once per account).**
   `python -m collector.live_risk initialize --account-id … --operator … --reason … [--capital-usd 50..100]`
   creates the `live_calibration_risk_state` row and an `initialized`
   audit event. It does **not** arm LIVE: `live_execution_controls.mode`
   stays `disabled` until the separate arming decision. Without this row
   no LIVE entry is possible anywhere — the gate fails closed.
2. **Entry.** The future LIVE executor must call the Rust gate
   (`apply_open`, with `armed` read from `live_execution_controls.mode =
   'armed'`) before opening, and the PostgreSQL `record_live_open` when
   persisting the open. `record_live_open` re-validates every limit
   under the account-row lock and counts open exposure from persisted
   `live_calibration_positions` rows — it never trusts a caller-supplied
   exposure figure. A preflight `check_live_entry` that passes is not an
   authorization to open. Both layers refuse when: not armed, halted,
   window expired, notional invalid or above the per-trade cap, max open
   positions reached, aggregate or per-bucket exposure exceeded, the
   bucket's realized loss is at its cap, or the daily loss limit is
   already hit.
3. **Close.** `record_live_close` (or Rust `apply_close`) releases the
   open exposure, folds the net PnL — net of all measured costs — into
   the realized totals, and trips whatever limits the close breaches, in
   one transaction. Closes are idempotent by key: a retried close
   replays the stored outcome instead of double-counting PnL. A close is
   always allowed, even while halted: the halt blocks *entries*, never
   exits.
4. **Daily block.** Tripping the daily loss limit blocks new entries
   until the next UTC day, then clears on its own. It is a time-bounded
   block, not a latch.
5. **Bucket block.** A bucket at its realized-loss cap stops being
   funded until a re-arm. Other buckets are unaffected.
6. **Total-loss halt (latch).** Breaching the total loss limit sets
   `halted = TRUE, halt_reason = 'total_loss_limit'` in the same
   transaction as the close, plus a `total_loss_halt` audit event. The
   latch survives day rollovers. It does **not** rewrite
   `live_execution_controls.mode`: that row owns the arming audit
   (`armed_by_user` / `armed_at`), and clearing it would destroy the
   arming record. The entry gate requires `mode = 'armed'` **and**
   `halted = FALSE`, so a halted account cannot trade however its mode
   reads.
7. **Re-arm (operator only).**
   `python -m collector.live_risk rearm --account-id … --operator … --reason …`
   (reason 8-160 chars, no newlines). Only `rearm_live_risk` clears the
   latch, only while halted. Re-arming **re-baselines** every loss limit
   at the realized loss to date: the operator accepts the loss so far
   and risks at most one more total limit from the new baseline. It also
   resets the daily PnL and the per-bucket loss tallies. It never resets
   the cumulative realized PnL, which stays on the record. A re-armed
   account trades again only if its mode is still `armed`; re-arming
   does not re-arm the account.

## What this does not do

- It does not build a LIVE executor, sign, broadcast, or move funds.
  There is still no end-to-end LIVE transaction path; the executor that
  will call these gates does not exist yet, and activation (initialize +
  arming) is a separate explicit user decision.
- It does not set the kill switch (audit §6 F1) or the audited arming
  path (F2). The halt latch here is a risk-limit latch, not the global
  kill switch: it stops new entries for one calibration account when
  that account's loss budget is spent.
- It does not invent edge, fills, or outcomes. Realized PnL only moves
  when `record_live_close` is called with a reconciled close.
- It does not change PAPER: no PAPER limit, gate, or migration is
  touched by this change.

## Operator reference

```sh
# Status / remaining budgets (read-only)
python -m collector.live_risk status --account-id <uuid>

# Preflight for a $10 trade in one bucket (read-only)
python -m collector.live_risk check --account-id <uuid> \
  --notional-usd 10 --bucket regime=2/setup=5

# Initialize the $100 calibration policy (once; audited)
python -m collector.live_risk initialize --account-id <uuid> \
  --operator <name> --reason "<why this account is being calibrated>" \
  --capital-usd 100

# Re-arm after a total-loss halt (audited; re-baselines the limits)
python -m collector.live_risk rearm --account-id <uuid> \
  --operator <name> --reason "<what was reviewed and why it resumes>"
```

`DATABASE_URL` must be set. Every refusal exits non-zero with a
machine-readable code (`live_risk_total_loss_halted`,
`live_risk_daily_loss_limit`, `live_risk_bucket_realized_loss`,
`live_risk_not_armed`, `live_risk_calibration_window_expired`, …).
