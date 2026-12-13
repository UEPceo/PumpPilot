# LIVE execution readiness and safety gates

## Current verified boundary (2026-12-03)

The collector now shares one per-provider HTTP pacing and 429 cooldown across transaction hydration, Pump curve reads, mint-authority checks, holder samples, PumpSwap fee/account reads, historical backfill and LIVE preflight. This prevents independent subsystems from multiplying the configured request rate. It does not convert a disconnected provider into healthy evidence and does not relax the two-provider quorum.

The Android local runtime can ingest Pump/PumpSwap events from two independent Solana RPC providers and persist on-device observations. Its start/stop service is read-only. The collector-to-Rust `live_strategy_input_adapter` validates a signed evidence envelope and emits a strategy decision report, with `transaction_built=false`, `signature_created=false`, and `network_broadcast=false`.

`collector/live_order_preflight.py` requires explicit `PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS` (outer invoked programs) and `PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS` (program owners of Jupiter routePlan pool accounts). It rejects Jupiter transactions whose invoked program IDs are not allowlisted. Each routePlan `ammKey` must be a real pubkey, present in the unsigned transaction and referenced by an instruction; its dual-RPC pre/post snapshot must show a non-executable account whose owner remains stable and belongs to the explicit AMM-owner allowlist. Referenced address lookup tables are resolved from both RPC providers; account bytes must match, slots must agree within two, tables must be active and warmed, and every requested index must exist. Compiled signer/writable flags are retained per instruction. The pool-owner check also requires the account-snapshot package to declare provider state agreement, a valid SHA-256 state digest, valid pre/post slots and ≤2 slot spread between RPCs for each phase; duplicate/malformed account snapshots are rejected. The output reports those quorum slots explicitly. The pre-snapshot and simulated post-snapshot may still be from different banks (`exact_delta_ready=false`), so these checks do not prove exact same-bank deltas or stateful BUY→SELL. This remains a structural/partial identity gate, not full instruction-data validation or a signer/execution permit.

The manual `live-order-preflight.yml` workflow requires repository Actions secrets `PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS` and `PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS`; its first validation step rejects either missing/malformed list before any Jupiter or RPC request. It also binds the supplied taker public key to the configured `TURNKEY_SOLANA_PUBLIC_KEY` secret. Populate both lists only with IDs independently reviewed against the current transaction route and pool owners. A syntactically valid list is not proof that the programs are safe or that the Turnkey account ID is the dedicated LIVE account.

The current mainnet preflight simulates the unsigned BUY transaction on two RPC providers and obtains a SELL quote for the expected token amount. It deliberately does not simulate the SELL before the wallet owns the tokens, does not sign, and does not broadcast. The SELL must be re-quoted and simulated at exit after acquisition; the current result is not an execution permit.

`collector/live_runtime_adapter.py` is an observe-only bridge. `collector/turnkey_signer.py` performs Turnkey connectivity and key-match preflight. It now also contains an isolated Devnet-only `sign_devnet_transaction` primitive gated by `PUMPPILOT_DEVNET_SIGNING_APPROVED=true` and `PUMPPILOT_EXECUTION_CLUSTER=devnet`; it signs a supplied versioned transaction and returns it without broadcasting. The function is not yet wired to an execution endpoint or order lifecycle. There is still no implemented end-to-end LIVE transaction builder, execution submission, confirmation, or fill reconciliation path. The current Android app therefore must not present the observer toggle as real-money trading activation.

## Jupiter route-pool snapshot quorum (PR #438, 2026-12-11)

PR #438 is merged into main (merge commit `19a446de`; CI 7/7). The
Jupiter route-pool evidence validator now requires explicit dual-provider
state agreement, a recalculated SHA-256 digest over the ordered address/pre/post
snapshot arrays, valid pre/post slots with no more than two slots of spread
between providers, and rejects malformed or duplicate account snapshots.
The output retains the provider agreement and slot evidence.

This is still not semantic AMM instruction decoding, exact same-bank
pre/post delta evidence, or a stateful BUY→SELL round trip. In particular,
`exact_delta_ready` remains false unless the same-slot condition is actually
proven. No signing, broadcast, or LIVE authorization is added by this PR.

## Jupiter CPI and semantic AMM evidence (PR #440 and #441 merged)

PR #440 is merged into main (merge commit `bf017f51`, CI 7/7). Unsigned
Jupiter BUY simulation requests `innerInstructions` from both RPC providers,
resolves CPI program/account indexes against the complete transaction key
space including loaded ALT addresses, and requires identical normalized CPI
evidence. Every routePlan pool must be referenced by an observed CPI whose
invoked program matches the pool's stable allowlisted owner.

PR #441 is merged in main (merge commit `c3fd4197`; CI 7/7). Its pinned decoder covers only Pump
bonding-curve and PumpSwap IDLs from upstream commit
`e244b35ba70864c029411e81ed1bbd4dee4d2926`. It validates each Jupiter hop's
input/output mint pair, swap discriminator and Borsh arguments, exact account
layout, pool/bonding-curve role, taker, program/event-authority PDAs,
token-program and mint owners, token-account mint/authority, canonical ATAs,
and quote-side fee/creator ATAs. Unknown programs (including Raydium, Orca and
Meteora until separately pinned decoders are implemented), discriminators or
account layouts fail closed. PR #441 passed all seven CI jobs before merge.

Neither PR proves same-bank pre/post token deltas or a stateful SELL on the
post-BUY state. This is not a complete AMM registry and does not change
`execution_ready=false`. Complete fee evidence, stateful BUY→SELL, producer
integration and producer-to-validator tests remain mandatory. No signing,
broadcast or LIVE activation is enabled.

## Follow-up — PAPER localnet versus Mainnet execution readiness (2026-12-11)

PR #418 and PR #419 are merged into main. The localnet-intent path
creates a fresh per-intent validator ledger from public account clones,
executes BUY then exact raw-amount SELL only against loopback, and imports the
resulting PAPER fill only after finalized journal evidence is reconciled.
This is a localnet simulation result, not a Mainnet transaction simulation or
execution permit. VPS deployment and runtime acceptance remain separate.

PR #420 is merged into main as a standalone, venue-neutral execution-evidence
validator (`collector/execution_readiness.py`) with unit tests. It validates
evidence supplied by a producer; it does not build transactions, simulate
Mainnet, or create evidence itself. The old PR #414 daemon changes remain
unmerged and must not be treated as part of main. The validator is not yet
connected to the Pump curve, PumpSwap or Jupiter producer paths.

Keep these states distinct:
- `paper_simulation_ready`: a route-bound localnet BUY/SELL completed and was
  reconciled; usable only for PAPER accounting/learning.
- `execution_ready`: a fresh Mainnet transaction evidence package passed the
  strict route, fee, account, quorum, simulation and exact-delta validator.
  It cannot be inferred from localnet evidence or quote-only observations.

Current blockers for Mainnet execution readiness:
- Pump curve and PumpSwap quote pollers remain observational. They calculate
  fee-aware reserve estimates but do not produce transaction-hash-bound,
  account-delta simulation evidence.
- An unsigned Pump/PumpSwap instruction builder and Mainnet plan wrapper exist,
  but they are not yet connected to a producer that builds the exact BUY/SELL
  legs, simulates them, extracts exact pre/post account deltas and feeds the
  result into `assess_execution_readiness()`.
- Jupiter order preflight builds and dual-RPC simulates an unsigned BUY and
  obtains a size-matched SELL quote. It does not simulate the SELL against the
  post-BUY state or produce a continuous BUY→SELL account-state digest.
- Token-2022 transfer-fee evidence must be supported end-to-end for each
  venue; the localnet PumpSwap path currently blocks it.

Until those integrations and their producer-to-validator tests pass,
`fee_schedule_complete` and `execution_ready` must remain false whenever
any required evidence is absent. No signer, broadcast, LIVE activation or
strategy promotion follows from localnet success.

## Pump bonding-curve localnet extension (PR #425, 2026-12-11)

PR #425 is merged into main (`6b29c68`, CI 7/7). C13 extends the C9
localnet-intent pipeline to a separate `pump` route without reusing
PumpSwap pool identity:

- The API contract is discriminated by `route_venue`; Pump uses
  `bonding_curve_address` and `pump_curve_assessment`, PumpSwap uses
  `pool_address` and `pumpswap_assessment`.
- Rust candidate preselection can enqueue a Pump curve intent only when the
  strategy decision is an entry, the StrategyInput envelope is valid, the
  quote has provider quorum and complete fee schedule, and net BUY/SELL
  quantities reconcile with the persisted observation.
- The worker passes the typed route to a per-intent fresh validator ledger.
  The runner derives the Pump bonding-curve PDA and verifies the route
  fingerprint and exact gross/net amounts before BUY→SELL.
- Before cloning Pump curve accounts, the manifest requires two independent
  HTTPS RPC hosts and checks owner/data agreement plus aligned slots for the
  mint, bonding curve, WSOL, Pump global, Pump fee config, event authority,
  and bonding-curve token ATAs. Provider A is the clone source; optional
  bearer tokens are forwarded without being logged or placed in process
  arguments.
- This localnet Pump route is SPL-classic only. Token-2022 remains blocked.
  Network fees, ATA/rent and Jito costs remain incomplete in the quote model;
  localnet does not complete Mainnet transaction evidence.

The migration 073 is in the repository but has **not** been applied to VPS.
Migration 072 and the controlled localnet acceptance also remain pending
until the VPS cleanup/reconciliation phase is explicitly completed. The
worker remains disabled by default. Localnet success is
`paper_simulation_ready` only; it cannot set Mainnet `execution_ready`,
sign, broadcast, arm LIVE or move funds.

C12 progress is now in main:

- PR #427 (`a0b1e6f`, CI 7/7): unsigned exact-message simulation on both
  Mainnet RPCs before Turnkey signing; successful result and slot delta ≤2
  required; failure prevents the signing request.
- PR #429 (`af2323b`, CI 7/7): exact serialized unsigned transaction SHA-256
  emitted by Pump/PumpSwap/Jupiter plan builders, recalculated by validation
  and persisted with the pre-sign journal event.
- PR #430 (`503fb13`, CI 7/7): dual-RPC pre/post account snapshots and
  observed lamport/SPL token deltas for Pump/PumpSwap. If pre and simulated
  post slots differ, `exact_delta_ready=false`.
- PR #431 (`1badcc6`, CI 7/7): dual-RPC mint owner/decimals evidence and
  canonical taker WSOL/output ATAs for Jupiter, included in unsigned
  simulation account snapshots.

These are still per-leg preflight evidence, not a stateful round-trip proof.
C12 remains open for semantic route-account/instruction allowlisting,
Token-2022 transfer-fee config, complete network/priority/ATA/rent/Jito fees,
same-bank pre/post balances, SELL simulation on post-BUY state, cross-leg
state digest and finalized reconciliation. No producer calls
`assess_execution_readiness()` yet; no `execution_ready` is inferred and
LIVE remains blocked.

## Android master switch

The master switch in `LocalRuntimePanel` starts or stops the local read-only on-chain observer. It is labelled as observation and explicitly reports that LIVE execution remains blocked. It is a functional feed kill switch, not an execution arming control.

## Devnet signing boundary

The new signer primitive is intended only for controlled Devnet integration tests. It checks the configured public-key and research-account binding, forces a fresh Turnkey availability preflight, enforces a 10-second availability timeout and 20-second signing timeout, rejects incomplete signatures and never broadcasts. The explicit approval flag defaults off. Mainnet is rejected by this function.

## Required LIVE implementation sequence

1. **Wallet identity and custody**: bind the dedicated Turnkey Solana wallet to an immutable account ID and expected public key. Prove signer availability and key match with redacted evidence. Never import Phantom recovery phrases or export private keys to Android.
2. **Execution quote contract**: obtain fresh, exact-notional, mint-direction buy and sell routes. Require route provenance, mint decimals, quote age, slippage/impact, priority fee, ATA/rent, Token-2022 transfer fees and conservative all-in round-trip costs. Reject unknown fees and stale quotes.
3. **Strategy/risk gate**: re-evaluate the latest versioned StrategyInput immediately before execution. Require complete evidence, dual-provider quorum, launch/holder/authority checks, liquidity and sellability checks, calibration readiness, positive stressed net edge, portfolio exposure/reserve limits, per-token cap and global kill switch.
4. **Transaction construction**: construct only from the verified quote, validate all account/program IDs and instruction bounds, enforce spend/output limits, block unexpected instructions and enforce a short transaction lifetime.
5. **Simulation**: simulate the exact transaction against the target cluster immediately before signing; reject any simulation error, changed account state, unexpected compute/fees or slippage breach.
6. **Signing**: use Turnkey remote signing with explicit transaction digest and wallet binding. No seed phrase or raw private key in app, Neon, GitHub Actions, logs or repository.
7. **Broadcast and confirmation**: send through an independently configured RPC route, track signature status to finalized commitment, handle timeouts/duplicate sends idempotently and never infer success from an HTTP 200 alone.
8. **Reconciliation**: derive actual token/SOL deltas, fees, rent, partial fills and realized costs from finalized on-chain transactions; reconcile wallet balances and persist immutable execution provenance before updating the learner.
9. **Kill switch**: OFF must immediately prevent new signing/broadcast and cancel pending local work. For open positions it must invoke a separately tested risk policy; it must not silently abandon them. UI must show actual backend state and last confirmed transition, not just local Compose state.
10. **Operational controls**: staged rollout with devnet integration, mainnet read-only shadow, explicit user arming, small capped exposure, daily loss limit, drawdown stop, stale-feed stop, provider-disagreement stop, signer outage stop and audit trail.

## Acceptance criteria

- End-to-end Devnet transaction lifecycle tests with the dedicated disposable wallet, including failure injection, retries, duplicate requests, stale quotes, signer mismatch, RPC disagreement, simulation failure and restart recovery.
- Mainnet read-only shadow period with measurable source freshness, provider quorum and quote completeness.
- No transaction is signed unless all gates pass; no transaction is broadcast unless exact simulation and signer checks pass.
- Finalized transaction reconciliation is required before a fill is recorded or the learner is updated.
- UI ON/OFF state is backed by an authenticated runtime control endpoint and durable audit event; OFF is fail-closed on app restart, network loss and API failure.
- Independent security review and explicit user approval before any mainnet funds are exposed.

Until these conditions are met, LIVE stays disabled. PAPER and read-only observation remain separate modes.

## Calibration risk limits (2026-12-09)

The LIVE calibration risk limits are implemented in
`docs/LIVE_CALIBRATION_RISK.md`: $50-$100 capital, 60-day window,
per-trade notional 10% of capital, max 1 open position, daily loss
limit 10%, total loss limit 50% with an automatic halt latch that only
an explicit operator re-arm clears, and a 20% cumulative realized-loss
cap per learner bucket. Enforced twice — Rust gate
(`engine/src/live_risk.rs`) and PostgreSQL state (`collector/live_risk.py`,
migration 064). The halt latch is a risk-limit latch for one calibration
account, not the global kill switch in step 9, and it does not arm LIVE:
activation (initialize + arming) is a separate explicit user decision.

## Adaptive-learning boundary (verified 2026-12-03)

The persistent adaptive learner is connected to the PAPER supervisor only. It restores and refreshes from closed, reconciled PAPER outcomes. The typed candidate observer may persist a decision using the restored learner, but it does not create a paper order, fill, or position. No LIVE execution outcome currently feeds a learner. See `docs/LIVE_E2E_ADAPTIVE_LEARNING_AUDIT.md` for the verified stage matrix and remaining acceptance sequence.

## Stateful simulation lineage gate (C12 follow-up)

The readiness validator now rejects a pair of individually successful BUY and
SELL simulations unless both carry an explicit `stateful_fork` lineage
contract. The BUY must be sequence 1 rooted at the fork's dual-RPC source
snapshot; the SELL must be sequence 2 in the same fork session and base
snapshot, with its parent transaction hash bound to the exact BUY transaction.
Each leg's state commitment must equal its simulated post-state digest, and
the existing cross-leg check still requires BUY post-state to equal SELL
pre-state and the exact acquired token lot to be sold. BUY and SELL transaction
hashes must be distinct.

This closes a validator acceptance gap: two independent simulations can no
longer pass merely by presenting compatible-looking pre/post hashes and
increasing slots. The lineage fields are producer assertions, not a
cryptographic attestation of the simulator or a substitute for independent
reproduction. A future producer must create them only from a controlled
stateful fork cloned from the same dual-RPC Mainnet base snapshot, execute BUY
then SELL sequentially in that fork, and preserve the transaction/state
digests. No current Mainnet producer emits this contract; therefore this
change does not make any venue execution-ready and does not change the
fail-closed status. The producer integration, exact fee provenance, finalized
reconciliation and operational acceptance remain open.
