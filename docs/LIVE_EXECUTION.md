# LIVE execution (Mainnet)

The Mainnet equivalent of the PAPER loop: construct, simulate, sign (Turnkey
Mainnet), broadcast, confirm, reconcile fills on-chain. It reuses the PAPER
machinery — route-binding, dual-RPC quorum, cost/edge evaluation, worker
enqueue/claim — and is wired behind the gates below. Nothing executes on
Mainnet without the audited arming path and the kill switch.

## Status

| Piece | State |
|---|---|
| Kill switch (audit F1) | Implemented: `live_kill_switch` table, migration 064, engaged by default |
| Audited arming path (audit F2) | Implemented: `collector/live_arm.py` CLI + `live_execution_audit` trail |
| Gate evaluation | Implemented: `collector/live_gates.py` (Python) and `engine/src/live_execution.rs` (Rust contract) |
| Mainnet execution runner (build/sign/broadcast/confirm/reconcile) | Follow-up PR: `collector/live_execution.py` + `collector/live_rpc.py` + `collector/live_execution_journal.py` (migration 065) |
| Turnkey Mainnet signing | Follow-up PR: `collector/turnkey_signer.py` (`sign_mainnet_*`), requires `TURNKEY_MAINNET_ACCOUNT_ID` |
| Daemon/worker wiring (live worker claiming decisions) | Not wired: the runner is callable in-process; no HTTP trigger, no daemon loop calls it |
| LIVE fills feeding the learner/outcomes | Not wired: reconciled fills live in the live journal only |

## Gates (fail-closed, evaluated in order)

`evaluate_live_gate` (`collector/live_gates.py`) denies on the first failure:

1. No `live_execution_controls` row for the account.
2. Mode is not `armed`.
3. Not armed by a user (`armed_by_user` / `armed_at` missing).
4. Cluster is not `mainnet-beta`.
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
mainnet-beta genesis hash (`5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2`),
the per-trade cap and an expiry slot. `ExecutionIntent::validate` still
rejects Mainnet on its own; only `validate_live_intent` with a permit
accepts it.

## Arming (operator CLI)

```bash
python -m collector.live_arm set-limits --account-id <uuid> --operator <name> \
  --reason "<why>" --max-trade-sol 0.5 --max-daily-loss-sol 1 --max-open-positions 1
python -m collector.live_arm release-kill --operator <name> --reason "<why>"
python -m collector.live_arm arm --account-id <uuid> --operator <name> --reason "<why>"
python -m collector.live_arm status --account-id <uuid>
python -m collector.live_arm engage-kill --operator <name> --reason "<why>"  # full stop
python -m collector.live_arm disarm --account-id <uuid> --operator <name> --reason "<why>"
```

Rules: `arm` fails while the kill switch is engaged or limits are unset.
`engage-kill` engages the kill switch **and** disarms every armed account in
the same transaction. `release-kill` does not re-arm anything. Every mutation
writes an append-only row to `live_execution_audit` in the same transaction.
Arming alone does not enable signing or broadcast — the deploy-time env flags
above are checked by the gate at execution time.

## Execution path (follow-up PR)

The runner (`collector/live_execution.py::execute_live_order`, Jupiter order
path and Pump/PumpSwap path) mirrors the Devnet runner and is built on top
of these gates:

```
reserve (idempotency claim) -> gate -> build/verify accounts on two RPCs
  -> gate -> Turnkey Mainnet sign -> verify signed pair
  -> dual-RPC simulation of the signed tx -> gate -> broadcast once
  (already-submitted check; ambiguous transport -> unknown, never retried)
  -> wait finalized on two RPCs -> fetch finalized pair
  -> dual reconcile of exact deltas -> journal reconciled
```

`collector/live_rpc.py` will be the Mainnet RPC layer (genesis-checked, dual
provider). The Devnet primitives are untouched and separate. Recovery resumes
an interrupted run from the stored journal phase without rebroadcasting.
Each execution is reserved by `idempotency_key` before anything is signed, so
a retry replays the same execution instead of creating a second one.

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
3. **VPS deploy** — migration 064 must be applied and the code deployed
   (`deployment/apply_vps_update.sh`); no deploy has been done from this work.
   (Migration 065, the live journal, ships with the runner PR.)
4. **Operator arming decision** — limits + `release-kill` + `arm` via the CLI
   above, with a reason. Activation is a separate explicit user decision.
5. **Live worker wiring** — a worker that claims verified Enter decisions and
   calls `execute_live_order` (same enqueue/claim pattern as
   `localnet_paper_worker.py`), plus daily-loss / open-position enforcement
   against the live journal at the executor.
6. **LIVE fills → learner** — reconciled fills are journaled; feeding them
   into outcomes/scores/learner is a separate integration.

## What this does not do

- No HTTP endpoint triggers execution; the runner is only callable in-process.
- No automatic arming, no auto-release of the kill switch, no retry after an
  ambiguous broadcast.
- Devnet signing/broadcast paths are unchanged; PAPER gates are unchanged.
- No edge, fill, or outcome is invented anywhere: every fill must come from
  finalized on-chain metadata agreed by two RPC providers.
