# LIVE execution (Mainnet)

The Mainnet equivalent of the PAPER loop: construct, simulate, sign (Turnkey
Mainnet), broadcast, confirm, reconcile fills on-chain. It reuses the PAPER
machinery — route-binding, dual-RPC quorum, cost/edge evaluation, worker
enqueue/claim — and is wired behind the gates below. Nothing executes on
Mainnet without the audited arming path and the kill switch.

## Status

| Piece | State |
|---|---|
| Kill switch (audit F1) | Implemented in this PR: `live_kill_switch` table + `live_kill_switch_events` audit (migration 066), engaged by default; `collector/live_kill_switch.py` CLI |
| Audited arming path (audit F2) | Merged (PR #384): `collector/live_arm.py` CLI + `live_arming_events` audit (migration 065); cluster must be explicitly chosen, no silent mainnet-beta default |
| Calibration risk limits | Merged (PR #387) and wired into the executor (dry, not activated): USD limits + total-loss halt latch, `collector/live_risk.py` + `engine/src/live_risk.rs` (migration 064); arming requires the initialized USD policy and the approved fractions (1 position, trade/daily ≤10% of capital) |
| Gate evaluation | Implemented: `collector/live_gates.py` (Python) and `engine/src/live_execution.rs` (Rust contract) |
| Mainnet execution runner (build/sign/broadcast/confirm/reconcile) | Implemented: `collector/live_execution.py` + `collector/live_rpc.py` + `collector/live_execution_journal.py` (migration 067) |
| Turnkey Mainnet signing | Implemented: `collector/turnkey_signer.py` (`sign_mainnet_*`), requires `TURNKEY_MAINNET_ACCOUNT_ID` |
| Dynamic risk limits (open positions, daily realized loss, exact-quantity exits) | Implemented in the runner (`_enforce_dynamic_limits`), enforced from the live journal before signing |
| Daemon/worker wiring (live worker claiming decisions) | Not wired: the runner is callable in-process; no HTTP trigger, no daemon loop calls it |
| LIVE fills feeding the learner/outcomes | Not wired: reconciled fills live in the live journal only |

## Gates (fail-closed, evaluated in order)

`evaluate_live_gate` (`collector/live_gates.py`) denies on the first failure:

1. No `live_execution_controls` row for the account.
2. Mode is not `armed`.
3. Not armed by a user (`armed_by_user` / `armed_at` missing).
4. Cluster is not `mainnet-beta` (NULL — no cluster explicitly chosen — denies).
5. Any limit is zero (`max_trade_sol`, `max_daily_loss_sol`, `max_open_positions`).
6. Amount exceeds `max_trade_sol` (when an amount is supplied).
7. Kill switch engaged.
8. `PUMPPILOT_EXECUTION_CLUSTER` is not `mainnet-beta` (sign/broadcast steps).
9. `PUMPPILOT_LIVE_SIGNING_APPROVED` is not `true` (sign step).
10. `PUMPPILOT_LIVE_BROADCAST_APPROVED` is not `true` (broadcast step).
11. `TURNKEY_MAINNET_ACCOUNT_ID` unset (sign step).

The executor re-reads the gate immediately before signing **and** immediately
before broadcast, so a kill-switch engagement mid-flight aborts the run.
The Rust contract (`engine/src/live_execution.rs`) mirrors the same rules:
`MainnetSubmissionPermit` binds armed state, released kill switch, the
mainnet-beta genesis hash (`5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d`),
the per-trade cap and an expiry slot. `ExecutionIntent::validate` still
rejects Mainnet on its own; only `validate_live_intent` with a permit
accepts it.

## Arming (operator CLI)

The audited arming path is `collector/live_arm.py` (PR #384):

```bash
python -m collector.live_arm --account-id <uuid> --action armed \
  --operator <name> --reason "<why>" --cluster mainnet-beta \
  --capital-sol 100 --max-trade-sol 0.5 --max-daily-loss-sol 1 \
  --max-open-positions 1
python -m collector.live_arm --account-id <uuid> --action disabled \
  --operator <name> --reason "<why>"   # safety action, never blocked
```

Rules: arming refuses without an explicit cluster, without all calibration
limits, without an initialized USD calibration policy
(`python -m collector.live_risk initialize …`, $50-$100; the policy row is
re-validated against the approved fractions, so a hand-widened row refuses),
with more than one open position, with max trade or max daily loss above
10% of the deployed capital, while the paper account is paused/frozen, or
while the two-provider quorum is unhealthy. Re-arming with different parameters requires a disarm
first. Every state change writes an append-only row to `live_arming_events`
in the same transaction. Arming alone does not enable signing or broadcast —
the deploy-time env flags are checked by the gate at execution time, and
the kill switch must also be released.

The kill switch is operated separately (`collector/live_kill_switch.py`):

```bash
python -m collector.live_kill_switch status
python -m collector.live_kill_switch release --operator <name> --reason "<why>"
python -m collector.live_kill_switch engage --operator <name> --reason "<why>"  # full stop
```

`engage` engages the kill switch **and** disarms every armed account in the
same transaction (one `live_arming_events` row per account). `release` does
not re-arm anything. Every mutation writes an append-only row to
`live_kill_switch_events` in the same transaction.

Calibration risk state (`collector/live_risk.py`, PR #387) is initialized
separately by the operator and owns the total-loss halt latch; a halted
account cannot trade however its arming mode reads. The runner reserves
every BUY against that state before signing (below), so the latch, the
daily/bucket limits and the calibration window are all enforced at the
executor, not only in the CLI.

## Execution path

The runner (`collector/live_execution.py::execute_live_order`, Jupiter order
path and Pump/PumpSwap path) mirrors the Devnet runner and is built on top
of these gates:

```
BUY: bucket + fresh SOL/USD check -> reserve journal + USD risk position
  (same transaction) -> gate -> build/verify accounts on two RPCs
  -> gate -> Turnkey Mainnet sign -> verify signed pair
  -> dual-RPC simulation of the signed tx -> gate -> broadcast once
  (already-submitted check; ambiguous transport -> unknown, never retried)
  -> wait finalized on two RPCs -> fetch finalized pair
  -> dual reconcile of exact deltas -> journal reconciled
```

`collector/live_rpc.py` is the Mainnet RPC layer (genesis-checked, dual
provider). The Devnet primitives are untouched and separate. Recovery resumes
an interrupted run from the stored journal phase without rebroadcasting.
Each execution is reserved by `idempotency_key` before anything is signed, so
a retry replays the same execution instead of creating a second one.

USD calibration limits are enforced before signing: a BUY request must
carry `bucket`, `sol_usd_price`, `sol_usd_observed_at` (≤60s old) and
`sol_usd_source` in `request_evidence`; its USD notional (rounded up to
the cent) is reserved via `record_live_open_conn` in the same transaction
as the journal reservation, under a per-account advisory lock, so
concurrent BUYs cannot both take the single position and a refused BUY
leaves neither a journal row nor a signature. A BUY that definitively
never lands releases the reservation (PnL 0, or the measured cash cost
on an on-chain failure); an ambiguous outcome keeps it open. A reconciled
SELL records `record_live_close_conn` with the realized USD PnL (proceeds
− buy input − both legs' measured cash costs, converted at the SELL's
fresh price, rounded down); without a fresh price or complete costs the
close stays pending — the exit is never blocked, but the open risk
position blocks new BUYs until an operator records the close. Recovery
never auto-closes a SELL from a stored price whose freshness at signing
time cannot be re-proven.

Dynamic limits are also enforced before signing: a BUY is refused when open
positions already reach `max_open_positions` or the day's realized loss
reaches `max_daily_loss_sol`; a SELL is refused unless it closes one
reconciled BUY for its exact filled quantity, and that BUY must not already
be closed. Exits are never blocked by loss limits. Turnkey Mainnet signing
(`sign_mainnet_jupiter_transaction` / `sign_mainnet_pump_transaction`) requires
`PUMPPILOT_LIVE_SIGNING_APPROVED=true`, `PUMPPILOT_EXECUTION_CLUSTER=mainnet-beta`
and the `TURNKEY_MAINNET_ACCOUNT_ID` binding; the Pump structural guard is
shared with Devnet (program IDs and PDA derivations are identical on both
clusters) and its policy label is re-emitted as mainnet-beta, with cluster
binding enforced by the runner's genesis check and gates.

## What is still missing before LIVE can execute

1. **Turnkey Mainnet account binding** — the user must supply
   `TURNKEY_MAINNET_ACCOUNT_ID` (the Turnkey sub-organization account that
   owns the Mainnet signing key). The existing `TURNKEY_*` API credentials
   are already configured for Devnet; nothing in this repo invents or stores
   a Mainnet binding.
2. **Deploy-time env flags** — `PUMPPILOT_EXECUTION_CLUSTER=mainnet-beta`,
   `PUMPPILOT_LIVE_SIGNING_APPROVED=true`,
   `PUMPPILOT_LIVE_BROADCAST_APPROVED=true` must be set explicitly at deploy
   time. They default to `false`/`paper` in compose and `.env.example`.
3. **VPS deploy** — migrations 064 (calibration risk limits), 065 (arming
   audit), 066 (kill switch) and 067 (live journal) must be applied and the
   code deployed (`deployment/apply_vps_update.sh`); no deploy has been done
   from this work.
4. **Operator arming decision** — arm via `collector/live_arm.py` and
   release the kill switch via `collector/live_kill_switch.py`, with reasons.
   Activation is a separate explicit user decision.
5. **Live worker wiring** — a worker that claims verified Enter decisions and
   calls `execute_live_order` (same enqueue/claim pattern as
   `localnet_paper_worker.py`), supplying the learner bucket and a fresh
   SOL/USD price (with source) in each BUY/SELL request evidence; the
   executor enforces the calibration-risk halt latch, USD limits and
   dynamic journal limits itself. No price source is invented here: the
   worker must provide one.
6. **LIVE fills → learner** — reconciled fills are journaled and the USD
   realized PnL is recorded in the calibration risk state at the SELL's
   execution-time SOL/USD; feeding fills into outcomes/scores/learner is
   a separate integration.

## What this does not do

- No HTTP endpoint triggers execution; the runner is only callable in-process.
- No automatic arming, no auto-release of the kill switch, no retry after an
  ambiguous broadcast.
- Devnet signing/broadcast paths are unchanged; PAPER gates are unchanged.
- No edge, fill, or outcome is invented anywhere: every fill must come from
  finalized on-chain metadata agreed by two RPC providers.
