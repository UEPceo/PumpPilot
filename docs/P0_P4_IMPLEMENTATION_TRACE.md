# PumpPilot P0–P4 implementation trace

Date: 2026-12-04  
Base: `main` at `e8d9c42d77f50af4d2c00a3fbeaeec635265dcfa`  
Scope: read-only architectural trace. This document does not enable execution or change runtime behavior.

## Executive result

The ordinary market-candidate path remains observation-only by design. A separate localnet-only P0 path is now implemented end to end in code: Pump/PumpSwap instruction construction, loopback execution journal, finalized BUY/SELL evidence, Rust daemon import, transactional PAPER ledger writes, and a process-kill/restart acceptance script. P0 is not declared closed until that script has run against a fresh verified pool and the Neon rows have been inspected.

| Phase | Existing components | Actual boundary / missing link | Status |
|---|---|---|---|
| P0 — validated PAPER E2E | Pump V3/PumpSwap V2 builders; loopback validator; durable journal; sealed Rust importer; daemon handoff; restart acceptance script | Code and CI integrated. Runtime acceptance still needs a fresh collector feed, a verified pool manifest, and one successful VPS localnet run with exact Neon evidence. Token-2022 remains fail-closed. | CODE INTEGRATED / ACCEPTANCE PENDING |
| P1 — net quotes | dual-RPC Pump curve observer; Jupiter exact-notional unsigned preflight | Pump curve is gross-only; completed curves rejected; fee schedule/Token-2022/rent/priority/tip completeness missing. No PumpSwap observer/decoder found in production quote path. | BLOCKED |
| P2 — canonical StrategyInput | collector HMAC evidence envelope; Rust adapter; shared builder and freshness checks | Candidate observer evaluates/audits but does not pass to execution. Candidate queue deliberately reports readiness/authorization false. Need one canonical production assembly/evaluation result consumed by PAPER and later LIVE. | PARTIAL |
| P3 — execution backend | quote router; PAPER position book; separate Devnet Orca runner | No common `ExecutionBackend` trait. Quote routing is not transaction execution. Need separate typed backends and origin-bound evidence. | BLOCKED |
| P4 — Devnet lifecycle | Turnkey Devnet signer; Orca instruction guard; dual-RPC simulation, broadcast, finality and journal | This is Orca-only and separately gated. It is not Pump.fun/PumpSwap, is not wired to the PumpPilot strategy loop and does not establish LIVE readiness. | PARTIAL |

## Trace by phase

### P0 — PAPER execution, ledger and learning

**Observed path**
1. `collector/candidate_discovery.py` populates `paper_candidate_queue`. It explicitly writes `strategy_input_ready=FALSE` and `entry_authorized=FALSE`.
2. `collector/api.py::internal_candidate_queue` returns the informational queue; the API contract sets `entry_gate_supported=false`.
3. `engine/src/bin/paper_runtime_daemon.rs::process_candidate_preselection` fetches the candidate queue and HMAC StrategyInput envelope, calls `adapt_collector_strategy_input`, and persists observations/decisions. Its own comment states that candidate evaluation is observation-only and does not create an order.
4. The same daemon refuses to turn Jupiter route quotes into synthetic fills. Its exit loop leaves reductions pending when `paper_exit_quote_execution_ready` is false.
5. `engine/src/paper_execution.rs` has `PaperBook::open_persisted` / `close_persisted` and ledger client calls. These are position-book APIs, not evidence that the production candidate observer invokes them.
6. `collector/paper_ledger.py` provides transactional PostgreSQL `record_entry` / `record_exit`, fill insertion, close outcome and score persistence. These APIs require a trusted caller with fill details; they do not themselves prove a Solana transaction was built/simulated.
7. PR #160 adds `paper_local_harness.rs`: deterministic in-memory constant-product BUY/SELL intent and ledger fixture. The PR explicitly says it is not a Solana validator, not a Pump instruction builder, not RPC simulation, and not connected to production daemon/PostgreSQL.

**Required implementation seam**
- Introduce a production PAPER execution adapter that accepts only a validated, origin-tagged BUY/SELL evidence object.
- For chain-faithful tests, use `solana-test-validator` with deterministic fixtures/program deployment or a dedicated local-validator harness; construct real Solana messages/instructions and simulate them against validator state.
- BUY must create/verify the test ATA and exact token delta. SELL must spend exactly the owned raw token amount against the post-BUY state. Validate decimals, token program/extensions, fees and slot/state continuity.
- Only after validated evidence should one database transaction write fills, update position quantity/cost basis, idempotency key and close outcome. A restart test must restore identical balances, cost basis, PnL and idempotency state.
- Keep the in-memory local AMM harness as fast unit testing only. Label its origin distinctly; never treat it as validator or RPC evidence.

**P0 acceptance**
- End-to-end test: candidate/evidence → StrategyInput decision → real local-validator BUY simulation → PAPER fill in PostgreSQL → exact-quantity SELL simulation → closed position/outcome → learner history.
- Repeat the same request key: no duplicate fill or ledger movement.
- Kill/restart daemon between BUY and SELL: recovered state equals pre-restart state.
- Inject stale quote, blockhash expiry, provider disagreement, failed simulation, insufficient token balance, Token-2022 fee, partial SELL and DB retry. Each must fail closed or reconcile deterministically.
- No signer, broadcast, Mainnet RPC transaction submission or funded wallet in P0.

#### P0 update — localnet BUY/SELL, daemon import and restart recovery (PR #172 / #173)

- PR #172 supplies the stateful loopback executor and durable journal. It reserves idempotently, persists the signature/hash before simulation, records successful simulation before broadcast, records the broadcast attempt before RPC submission, and only emits reconciled evidence after finalized confirmation and exact account-delta reconciliation. Ambiguous broadcasts are recovery-only; retries do not rebroadcast.
- PR #173 adds the Pump V3 bonding-curve and PumpSwap V2 instruction builders, using their separate account layouts and guards. The local validator bootstrap clones the deployed program IDs and selected public pool/curve accounts into an isolated Agave validator. The ephemeral payer signs and submits only to loopback; Token-2022 is rejected until exact transfer-fee evidence is wired.
- The round-trip runner builds BUY, reconciles the actual received raw token amount, and builds SELL for that exact amount. It records both finalized legs, transaction hashes, pre/post account-state digests, fees, rent and the original StrategyInput envelope digest.
- The API exposes account-scoped paired journal evidence. The PAPER daemon polls it, verifies both signatures, mint/origin, state digests and StrategyInput digest, converts the reports into sealed Rust evidence, and calls `PaperBook::persist_validated_round_trip`. The importer recovers an already committed BUY without repeating the strategy entry gate, writes the exact SELL, and relies on the durable ledger plus `refresh_learner_history` to recover an ambiguous close response without double scoring.
- The acceptance script now injects a controlled failure immediately after the durable BUY commit, kills the one-off daemon, verifies one BUY fill and one open position with no SELL/outcome/score, restarts the normal daemon to complete the exact SELL, restarts it again, and verifies learner restoration plus exactly two fills, one closed outcome and one profit score.
- CI run `47331336158` passed all 7 jobs: Rust engine, PostgreSQL API integration, collector tests, Devnet guard tests, VPS Compose validation, Android APK and the 10k/50k/100k virtual lab.
- **Runtime acceptance is still pending.** A read-only Neon check on 2026-12-04 found 0 rows in `paper_local_executions`, `paper_local_execution_events`, `paper_order_requests`, `paper_fills`, `paper_edge_outcomes` and `paper_trade_scores`; 75 observations, 68 WATCH decisions and one 24-hour calibration session exist. The collector's latest market snapshot was `2026-12-04 10:52:07 UTC`, with 0 snapshots in the preceding 15 minutes; Helius/PublicNode heartbeats were around 10:50 UTC. The localnet acceptance run must wait until the collector is healthy and a fresh eligible pool is available.
- P0 remains **acceptance pending**, not LIVE-ready. No Mainnet signing/broadcast, real wallet or funded wallet is used by this localnet path. No VPS deployment or localnet round trip is claimed until the acceptance script has actually run and its Neon evidence is verified.

## P1 — executable net quotes: Pump.fun and PumpSwap

**Observed path**
- `collector/pumpfun_curve_quotes.py` derives the Pump bonding-curve PDA, validates owner/discriminator and reads confirmed state from two independent HTTPS RPC providers. It computes gross constant-product estimates.
- `quote_curve_round_trip` rejects `complete=true` with `pump_curve_graduated_to_pumpswap` and rejects unsupported non-SOL quote mints.
- The collector persists `fee_schedule_complete=false` and `execution_ready=false` in migration `030_pumpfun_curve_quotes.sql`.
- `collector/api.py` exposes these fields and their omissions; the Rust candidate daemon records them as evidence only.
- `collector/live_order_preflight.py` can assemble an unsigned Jupiter transaction and simulate it against two RPCs, but its output explicitly remains `execution_ready=false`, `signature_created=false`, `network_broadcast=false` when transfer-fee/account evidence is incomplete.

**Required implementation seam**
- Add versioned decoders with owner, discriminator, layout-length and PDA checks for Pump Global/fee configuration, fee recipients/tiers and PumpSwap pool state. Pin program IDs and layout versions; unknown layouts must fail closed.
- Detect mint program owner and parse Token-2022 extensions, especially TransferFeeConfig, including epoch-dependent fee calculation and maximum fee. Verify mint decimals and token program for each side.
- For ungraduated curves, calculate exact-input BUY/SELL with documented virtual/real reserve constraints and dynamic fees. For graduated tokens, derive the PumpSwap pool PDA, validate pool authority/vault mints/owners, read both vault balances and calculate exact-input swap output with protocol fee and rounding.
- Quote both directions at the intended notional. Keep AMM price impact/slippage as reserve math and enforce it via min-out/max-cost; do not model it as another fee. Add lamport costs separately: base/signature fee, priority fee, ATA rent only if account creation is required, optional Jito tip, and any recoverable rent as a separately tracked cash-flow item.
- Do not set `execution_ready=true` until the exact transaction has been built and simulated, all fee/extension fields are known, and both buy and exit legs have fresh, verified sellability evidence.

**P1 acceptance**
- Golden fixtures from verified on-chain accounts for curve, Global config, PumpSwap pool and Token-2022 mints.
- Differential quote tests against independently decoded RPC/official program behavior, including rounding boundaries and fee epochs.
- Graduated token tests continue to produce both BUY and SELL quotes; no graduation gap.
- Unknown account owner/layout, non-SOL quote asset without a supported route, missing fee tier, stale pool, low exit depth or provider quorum conflict => `execution_ready=false`.
- Net return reports show gross proceeds, each fee/cost in its native unit, conversion source/rate and net SOL PnL without double-counting.

### P2 — one canonical StrategyInput path

**Observed path**
- `collector/api.py::internal_strategy_input_evidence` produces a versioned HMAC-authenticated evidence envelope, with explicit component provenance/freshness and execution-readiness fields.
- `collector/live_runtime_adapter.py` fetches that envelope and pipes it to `engine/src/bin/live_strategy_input_adapter.rs`.
- `engine/src/collector_strategy_input.rs::adapt_collector_strategy_input` validates the envelope and builds an input; `engine/src/strategy_input_builder.rs::build_strategy_input` enforces required typed components and freshness.
- `engine/src/bin/paper_runtime_daemon.rs` calls the adapter and the restored adaptive runtime for candidate evaluation, then persists an observation/decision. It does not hand an authorized decision to an execution adapter.
- The candidate API/queue intentionally returns `entry_authorization_supported=false`, `strategy_input_ready=false`, and `entry_authorized=false`. Do not flip these booleans as a shortcut.

**Required implementation seam**
- Define one versioned canonical StrategyInput envelope and one typed build/evaluate result containing: mint/program identity; pool/curve state and slot; dual-provider quorum; OHLCV/candles; liquidity/depth; buy and exit quotes; holder/creator/authority evidence; Token-2022 extensions; complete cost model; calibration/strategy-health state; risk budget; source timestamps and missing-evidence list.
- Reuse the same Rust builder, strategy version and risk gates for virtual_lab, PAPER and future LIVE. Only the execution backend differs.
- Evaluate immediately before order construction, bind decision to envelope digest/version and short expiry, then re-check state/quote freshness immediately before simulation.
- Distinguish `observation`, `strategy_evaluated`, `paper_execution_validated`, `devnet_execution_validated` and `live_armed` states; never overload `strategy_input_ready` to mean execution authorization.

**P2 acceptance**
- Contract tests prove byte-identical input normalization and same decision for identical evidence across virtual_lab and daemon.
- Mutating any source slot/timestamp, mint, program owner, fee, route or evidence digest invalidates the decision binding.
- Missing/stale evidence persists WATCH with explicit reasons and zero notional.
- No candidate becomes entry-authorized merely because a quote or preselection score is present.

### P3 — execution backend abstraction

**Observed path**
- `engine/src/execution_router.rs` selects among quote venues; it is not a transaction execution backend.
- `engine/src/paper_execution.rs` owns the current deterministic PAPER position lifecycle.
- Devnet Orca signing/execution is implemented in separate Python modules and is not a common engine trait.
- `engine/src/paper_execution_evidence.rs` is an evidence validator, not a transaction builder or RPC simulator.

**Required implementation seam**
- Introduce a Rust `ExecutionBackend` interface with typed methods such as `build_buy`, `simulate_buy`, `build_sell`, `simulate_sell`, `submit` (Devnet only initially), and `reconcile`. Separate planning, simulation and submission capabilities so a PAPER backend cannot accidentally broadcast.
- Implement `SimulatedBackend` for deterministic virtual_lab/unit tests; `LocalValidatorBackend` for P0 chain-faithful PAPER tests; `DevnetBackend` for opt-in integration; reserve `SolanaLiveBackend` behind a compile/runtime feature and explicit approval after P0–P4 gates.
- Make execution evidence sealed/opaque outside trusted adapters and bind it to cluster, origin, program IDs, transaction message hash, pre/post state, slot, exact token/SOL deltas, fee breakdown and request idempotency key.
- Backend contract tests must be reused for all implementations. No quote provider should be able to fabricate a fill.

**P3 acceptance**
- All backends satisfy identical typed contract tests for amount bounds, min-out/max-cost, quote freshness, state drift, fee accounting, partial fills, retries and recovery.
- Simulated/local-validator evidence cannot be passed to Devnet reconciliation; Devnet evidence cannot be represented as Mainnet evidence.
- PAPER backend has no signer/broadcast dependency. Devnet backend cannot access Mainnet RPC. LIVE backend remains unavailable until separate explicit release.

### P4 — Devnet integration and readiness

**Observed path**
- `collector/turnkey_signer.py` has a Turnkey Devnet signing primitive and a guarded Orca-specific wrapper. Signing alone does not broadcast.
- `collector/devnet_orca_signer_guard.py` validates a constrained Orca SwapV2 transaction.
- `collector/devnet_orca_execution.py` provides dual-RPC simulation, idempotent broadcast, finality and transaction reconciliation helpers.
- `collector/devnet_orca_runner.py` orchestrates the Orca lifecycle and recovery using the append-only journal from migration `039_devnet_orca_execution_journal.sql`.
- These are Orca-specific, separately gated Devnet workflows. They are not Pump.fun/PumpSwap instructions and are not called by the production PAPER supervisor.
- `docs/LIVE_EXECUTION_READINESS.md` correctly states there is no end-to-end LIVE builder/submission/confirmation/reconciliation path for Pump.fun/PumpSwap.

**Required implementation seam**
- First adapt the proven Devnet lifecycle to a disposable Pump.fun/PumpSwap token/pool fixture and wallet; do not reuse Orca instruction validation for another program.
- Build exact Pump/PumpSwap instructions from pinned IDL/layouts, validate every account/program, ATA creation, compute budget, exact input and min output, and transaction lifetime.
- Turnkey signs only a fully inspected Devnet transaction digest with immutable wallet/account binding. Simulate the signed transaction on two independent Devnet RPCs; broadcast only after explicit Devnet approval. Track signature to finalized; reconcile actual transaction metadata and wallet token/SOL deltas into an append-only Devnet journal. Restart recovery must never rebroadcast an ambiguous submission.
- Keep Devnet ledger separate from PAPER and LIVE. Devnet success is an integration proof, not a profitability claim or permission to expose Mainnet funds.
- After Devnet passes, run 24h Mainnet read-only shadow with complete source freshness, both quote legs, fee schedule and simulated transaction feasibility; no signing or broadcast.

**P4 acceptance**
- Disposable Devnet wallet and known Pump/PumpSwap test pool complete BUY→SELL; finalized signature and exact account deltas match the journal.
- Failure injection: wrong cluster/genesis, signer mismatch, altered message, unknown instruction/program, simulation failure, RPC disagreement, expired blockhash, timeout after send, duplicate request and process restart.
- Ambiguous send result is recovered by signature status and is never blindly re-broadcast.
- Devnet/PAPER/Mainnet evidence origins and databases remain distinct.
- No Mainnet key, signer, transaction or broadcast is enabled by P4.

## Cross-phase safety invariants

1. Default mode is PAPER after every restart; no environment variable alone silently arms Mainnet signing.
2. `WATCH` remains the only outcome when any mandatory evidence is missing, stale or conflicting.
3. No quote-only or synthetic observation creates a fill.
4. A close is recorded only from a validated exact-quantity SELL simulation/execution; lack of exit liquidity freezes new entries and raises a position-risk alert.
5. Gross output, AMM fee, protocol/creator fee, Token-2022 transfer fee, base/signature fee, priority fee, rent and optional Jito tip remain separately auditable. Slippage is an execution bound, not an extra fee.
6. Learning consumes only matured, reconciled closed outcomes with immutable provenance. Bootstrap WATCH observations may inform conservative risk monitoring but are not trade outcomes and cannot train realized expectancy.
7. No LIVE activation until P0–P4 are complete, OOS evidence supports positive stressed net expectancy, operational kill-switches pass and the owner explicitly approves the separate Mainnet release.

## Immediate implementation sequence

1. Finish/review PR #160 as a fast unit-test harness only; do not describe it as local-validator proof.
2. Implement the LocalValidatorBackend and its real BUY/SELL instruction fixtures; connect its validated evidence to the PAPER daemon and PostgreSQL ledger (P0).
3. Add Pump Global/fee and PumpSwap state decoders plus net quotes and tests (P1).
4. Refactor the envelope/builder so PAPER and future Devnet consume the same canonical decision digest (P2).
5. Add the typed backend contract and conformance suite; keep Mainnet implementation unavailable (P3).
6. Add a Pump/PumpSwap-specific Devnet lifecycle using the existing Devnet journal/signer safeguards as patterns, not as reusable Orca instruction logic (P4).

## Verified repository references

- `engine/src/bin/paper_runtime_daemon.rs`
- `engine/src/paper_execution.rs`
- `engine/src/paper_execution_evidence.rs`
- `engine/src/paper_ledger_client.rs`
- `collector/paper_ledger.py`
- `collector/candidate_discovery.py`
- `collector/api.py`
- `collector/pumpfun_curve_quotes.py`
- `collector/live_order_preflight.py`
- `engine/src/collector_strategy_input.rs`
- `engine/src/strategy_input_builder.rs`
- `engine/src/execution_router.rs`
- `collector/turnkey_signer.py`
- `collector/devnet_orca_execution.py`
- `collector/devnet_orca_runner.py`
- `collector/migrations/039_devnet_orca_execution_journal.sql`
- `docs/LIVE_EXECUTION_READINESS.md`
- PR #160: https://github.com/UEPceo/PumpPilot/pull/160
