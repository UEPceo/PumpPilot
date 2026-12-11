# Rust paper-book recovery bootstrap

## Scope

This change adds the Rust-side, fail-closed bootstrap primitive for a recovered paper account. The collector recovery query now includes every persisted order idempotency key alongside the account flags and positions, after the PostgreSQL fill history has reconciled.

The collector response maps to `PaperRecoverySnapshot`:
- `account_mode`, `paused`, and `entries_frozen` map directly from the account record.
- Each reconciled position maps to `RecoveredPaperPosition`; the caller must map `status == "closed"` to `closed`.
- `seen_idempotency_keys` maps from persisted `paper_order_requests`.

## Safety properties

- Invalid account mode, malformed/non-finite position values, inconsistent open/closed quantity, duplicate position IDs, and invalid/duplicate idempotency keys reject the entire bootstrap.
- A paused account restores with both new entries frozen and strategy paused. An entries-frozen account restores with new entries frozen.
- Existing idempotency keys are blocked inside the restored Rust book. They must be resolved by replaying the durable PostgreSQL ledger response; they must never be treated as fresh orders.
- Negative realized PnL is retained.
- No RPC, wallet, signer, transaction submission, or live execution is added.

## Startup and periodic reconciliation

The authenticated Rust ledger client now decodes the collector's reconciled JSON snapshot through a bounded strict parser. Startup uses `PaperBook::restore_persisted`; it returns no usable book if the API is unreachable, the source/reconciliation marker is wrong, a required field is absent, a number is non-finite, or the snapshot is malformed.

The periodic `PaperBook::reconcile_persisted` path fetches a fresh snapshot and compares every position, account pause/freeze state and idempotency key. Transport errors, invalid snapshots or any divergence freeze new entries and pause the strategy. It does not silently overwrite the local or durable state, and it does not fabricate exits.

The caller/supervisor must invoke startup restoration before starting its paper loop and schedule periodic reconciliation. A production Compose supervisor and a process-kill/restart test across the full Rust + collector + PostgreSQL runtime remain required. Until those are delivered and validated, do not claim continuous autonomous paper execution.


## Durable adaptive learner history

Adaptive entries now attach `adaptive_edge.regime` and `adaptive_edge.setup` to immutable decision evidence. When a position closes, the collector derives its net return from the reconciled realized PnL divided by the sum of buy fills plus entry fees, then inserts one row into `paper_edge_outcomes` (unique by position ID). The collector does not accept a client-supplied return label. The outcome is created in the same PostgreSQL transaction as the final sell fill.

The authenticated `GET /internal/v1/paper/accounts/{account_id}/edge-history?limit=500` endpoint returns bounded pages from the immutable outcomes table using keyset pagination on the monotonic `outcome_id` cursor (`after_outcome_id`); there is no `offset` and no `count(*)`/`total`, so a close committed between two pages is picked up by the next fetch instead of aborting the refresh. The Rust client validates source/reconciliation markers, pagination consistency (cursor equals the last outcome_id of the page, outcome ids strictly increasing, terminal empty page allowed), setup/regime ranges, finite net returns, timestamps and duplicate position IDs. Startup first performs full position/fill reconciliation, then rebuilds a replacement learner from every page before readiness. Subsequent cycles reconcile the complete position/fill snapshot and fetch only newly committed outcomes.

## Persistent supervisor

The production `deployment/docker-compose.yml` defines `paper-runtime` as a persistent service (not as a Compose profile). It requires:
- `PUMPPILOT_INTERNAL_PAPER_SECRET` (at least 32 bytes, private service network only)
- `PAPER_ACCOUNT_ID` (pre-provisioned PAPER account UUID)
- `PAPER_RECONCILE_INTERVAL_SECONDS` (5–300; default 15)

Validate and start the production stack with:
```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml config --quiet
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --build
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs --tail=150 paper-runtime
```

Startup restores positions and learner history before emitting ready. Every healthy cycle reconciles the in-memory book against PostgreSQL, refreshes newly committed closed outcomes, processes candidate observations, imports finalized local-validator round trips, reconciles again and refreshes the learner after reconciliation. Transport, reconciliation or history failures freeze new entries and persist an account pause/freeze plus an audit record. The latch survives process restart and requires a separate explicit operator recovery procedure.

**Current execution boundary (PAPER only; audited against `main` on 8 December 2026):** the candidate path now contains `open_candidate_paper_position()` and can call `PaperBook::open_adaptive_persisted()` after the final StrategyInput, adaptive, on-chain-flow, account-risk, quote-freshness and idempotency gates. This is a conservative **model-only PAPER fill** based on an indicative Jupiter quote, verified classic-SPL mint metadata, complete reported network fees and an explicit adverse-slippage reserve. It is not a built transaction, RPC simulation, confirmed chain fill or guaranteed execution. Never describe this path as transaction-simulated.

**Proposed change in PR #418 (not yet merged or deployed):** candidate preselection
stops calling the legacy `open_candidate_paper_position()` model-fill helper.
It persists the final strategy observation, then creates a separate PumpSwap
localnet intent only when the same-venue quote model and route-identity gates
pass. The worker claims that intent without consulting `paper_decisions`; the
runner revalidates the observation, StrategyInput digest, pool and raw amounts
before using only its loopback validator. The validated round-trip importer
remains the only path from this flow that creates PAPER fills. This is still
localnet evidence, not Mainnet `execution_ready`, and PR #418 has not been
merged, deployed or accepted against the VPS.

The position supervisor has two quote-backed PAPER exit paths: an adaptive partial reduction and an explicit full-close path for `ExitReview`. The full-close path requests a fresh sell quote for the exact remaining token quantity, checks mint decimals, transfer-fee evidence, network fees and quote freshness, then persists a model-only close with `close_fraction=1.0`. If the exact quote is unavailable or stale, the position remains open; persistence failure freezes the account. Neither path is a transaction simulation or confirmed chain fill, and neither has yet been proven by a VPS end-to-end acceptance run. The isolated local-validator path is separate: finalized BUY/SELL evidence is imported by `process_local_validator_roundtrips()` through `PaperBook::persist_validated_round_trip()`, then reconciled before its closed outcome is exposed to the learner. The optional `localnet-paper-worker` is disabled by default under the `localnet` Compose profile and must not be enabled as a substitute for validating the normal PAPER loop.

DEX Screener remains a market-context source, not a second RPC quorum or executable depth source. Missing/stale sell evidence leaves a position open; no synthetic exit is permitted. Code presence and passing unit/API tests do not prove the VPS deployment is current or that a real candidate has traversed the complete lifecycle. Do not claim a demonstrated autonomous PAPER lifecycle until staging/VPS evidence proves dual-provider provenance, modeled entry/exit accounting, localnet round-trip import, process-kill/restart recovery, and exactly-once learner refresh. Signing and broadcast remain disabled.


## Verified round-trip evidence — 4 December 2026

The current repository has several distinct proof layers; they must not be conflated:

- Rust CI validates the StrategyInput builder and collector adapter. Missing strategy-cohort evidence is preserved as `closed_trade_strategy_cohort` and forces `WATCH` with zero position size.
- PostgreSQL API integration tests cover authenticated PAPER entry, idempotent retry, snapshot reconciliation, exit, closure and trade scoring.
- Ledger integration tests cover partial exits, a fresh PostgreSQL pool after simulated collector restart, recovery of remaining quantities/cost basis/realized PnL and seen idempotency keys, subsequent closure, and fail-closed rejection of snapshot drift.
- Adaptive-ledger tests cover deriving closed-trade outcomes from reconciled fills and storing them once by position ID. A runtime round-trip regression additionally asserts that the authenticated edge-history endpoint returns the closed position's regime/setup and ledger-derived net return.

These tests prove collector/API/ledger behavior and individual Rust boundaries. They do **not** yet prove that a running Rust daemon was killed and restarted against the same staging PostgreSQL instance while a real candidate passed every data gate, nor that an exit was quote-backed and simulated by that daemon. No staging execution or real independent provider credentials are asserted by CI. The remaining proof is an opt-in staging run using two independently provisioned providers, recorded raw evidence, a bounded quote size, forced daemon termination/restart, and reconciliation of the same position and idempotency keys. Keep the PAPER account paused/frozen on any mismatch.
