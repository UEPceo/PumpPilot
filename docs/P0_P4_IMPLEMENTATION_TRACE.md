# PumpPilot P0–P4 closure status

Date: 2026-12-05  
Scope: repository implementation and latest available Neon evidence. A merged PR or green CI proves code-level behavior, not a successful VPS runtime or profitable strategy.

## Executive status

| Phase | Code status | Runtime acceptance |
|---|---|---|
| P0 — validated PAPER loop | Local-validator Pump/PumpSwap BUY→exact-quantity SELL, durable journal, sealed Rust importer, transactional ledger and restart acceptance harness are integrated. | **Pending.** No verified localnet round trip or imported Neon fills/outcome/score has been observed. |
| P1 — Pump/PumpSwap net quotes | Dual-RPC account/fee decoding, fee-aware quotes, immutable evidence and durable per-mint retry scheduler are integrated. | **Pending.** Quotes remain non-executable. Current Neon snapshot still shows RPC throttling and no PumpSwap quote records; scheduler changes are not proven deployed. |
| P2 — canonical StrategyInput | Collector HMAC envelope, canonical digest/status manifest, Rust verification and fee-aware Pump venue evidence in the WATCH audit trail are integrated. | **Partial runtime evidence.** The Rust daemon has persisted candidate WATCH observations; complete persistence and realized-outcome learning remain pending. |
| P3 — typed execution contract | Rust execution backend, Devnet-only submission capability, exact transaction digest checks and validated submission receipts are integrated. | **Code-level receipt conformance is covered by runner tests and CI; actual Devnet execution/reconciliation remains pending.** No Mainnet backend exists. |
| P4 — Pump/PumpSwap Devnet | Dedicated Pump Devnet Turnkey account binding, pinned instruction guard, dual-RPC account verification/simulation/finality, append-only journal and recovery are integrated. | **Pending.** No actual Devnet transaction has been authorized or run. All Devnet flags default off. |

**No phase is a permission to activate Mainnet LIVE.** Code/CI completion is distinct from operational acceptance, strategy validation and a separate explicit Mainnet release.

## P0 — validated PAPER execution and learning

**Integrated code**
- PRs #169–#175 and the earlier local execution/importer work provide a loopback Agave validator path, Pump V3/PumpSwap V2 instruction builders, durable idempotent journal, exact BUY balance reconciliation, SELL of the exact net token amount received, finalized evidence, and Rust daemon import through PaperBook::persist_validated_round_trip.
- Importer evidence is bound to the StrategyInput digest, signatures, mint, origin and account-state digests. Restart recovery is designed not to duplicate fills or re-run a committed BUY.
- PR #175 corrected the PAPER decision constraint: Watch must persist with research_mode=false; only EnterPaperResearch may set it true.
- PR #228 adds explicit startup recovery/error reporting to the PAPER daemon. It preserves the failure stage and sanitized error in the durable heartbeat instead of allowing startup recovery failures to appear as a silent healthy process. This is code-level observability; the VPS must be updated and a fresh heartbeat inspected before runtime acceptance.
- PR #223 fixes a runtime persistence blocker: the full collector envelope contains `entry_authorization_supported=false`, which the recursive secret-field filter correctly rejects by key name. Rust now renames only that metadata key in the persisted audit copy; the original envelope remains unchanged for typed StrategyInput validation. The seven CI jobs for this correction passed.
- Token-2022 remains fail-closed in the localnet importer until exact transfer-fee evidence is bound to the local execution path.

**Acceptance still missing**
- A fresh eligible pool must be cloned into the isolated local validator and the acceptance script must complete its controlled BUY → process kill/restart → exact SELL → second restart sequence.
- A live-data precheck at 2026-12-05 02:48 UTC found 561 eligible PumpSwap/SOL market snapshots across 366 distinct mints in the preceding 30 minutes using the acceptance script's minimum liquidity filters. This is enough candidate discovery evidence to attempt manifest construction, but the script must still verify the pool/vault account owners on-chain before any localnet round trip.
- Neon must show exactly two localnet-origin fills, one closed outcome and one score, with no duplicates after replay. No such runtime evidence has been observed yet.
- Current Neon snapshot (2026-12-05 02:39 UTC) shows 1,642 strategy observations, 1,234 decisions and 1,240 matured shadow labels, but still zero `paper_fills`, zero `paper_edge_outcomes` and zero `paper_trade_scores`. This proves the counterfactual market labeler is active, not that the PAPER execution ledger or realized-profit learner is working.
- The heartbeat table is now present. Its latest instance is `degraded` with `candidate_decision_persist`, `restored_closed_outcomes=0`, `learner_samples=0` and `local_roundtrips_imported=0`. A healthy Compose process is not sufficient acceptance; the persisted heartbeat and ledger rows must agree.

P0 remains **code integrated / runtime acceptance pending**. No VPS deployment or localnet round trip is claimed.

## P1 — fee-aware Pump.fun and PumpSwap quotes

**Integrated code**
- PRs #176, #179, #185, #186, #189, #190 and #195 integrate independent RPC account evidence, strict Pump Global/FeeConfig and Token-2022 decoding, epoch-aware transfer fees, dynamic Pump fee tiers, PumpSwap pool/vault decoding and reserve math, net round-trip payloads and provenance.
- PR #190 corrected a valid Pump FeeConfig layout: reserved zero-filled account capacity is accepted; non-zero unparsed trailing bytes, truncation, invalid owners and discriminators remain rejected.
- PR #195 adds durable per-mint quote scheduling. It prevents the observer repeatedly selecting the newest launch batch, reduces the default batch to 8, increases the poll cadence to 15 seconds, refreshes successful quotes every 180 seconds and applies bounded exponential backoff to provider/epoch failures. It does not weaken dual-RPC quorum or invent missing fees.
- PR #225 adds an independent PumpSwap quote worker driven by fresh SOL-quoted PumpSwap market snapshots. It uses its own durable per-mint retry state and re-reads pool, vault, mint, fee config and epoch through two independent RPC providers. It does not rely on complete `token_launches` rows to discover graduated pools; priority fee, Jito tip and rent remain unknown, so all-in PnL stays unavailable.
- Quotes deliberately remain execution_ready=false. Missing wallet-specific rent, transaction priority/tip or exact transaction simulation is not silently treated as zero.

**Runtime evidence and remaining gates**
- Neon snapshot checked 2026-12-05 02:39 UTC: 16,653 Pump curve quote rows overall. In the preceding 24 hours, 6,156 quote rows had dual-provider quorum; 201 were fee-complete, and **zero were execution-ready**. Recent failure classes included 658 RPC HTTP 429s, 213 epoch HTTP errors, 34 fee-account slot gaps and 11 mint slot gaps. The latest Pump quote was fresh at 02:39:44 UTC.
- The same snapshot had **zero PumpSwap quote rows** despite the independent PumpSwap scheduler being present in `main`. The VPS was still running the older deployed commit at the time of the user's status output, so the new scheduler and dual-RPC improvements had not yet been verified in the live collector. A zero quote count is a real P1 runtime blocker, not evidence that no graduated pools exist.
- PR #225's independent scheduler must be deployed and rechecked for fresh PumpSwap quote rows, dual-provider account agreement and fee provenance. The scheduler does not assume missing priority fees, rent or tips are zero.
- Runtime acceptance requires fresh supported Pump curve and graduated PumpSwap samples, matching account digests/slots from both providers, correct fee epoch, and independent simulation comparisons. Unsupported pool modes, stale accounts, provider disagreement or incomplete cost evidence remain non-executable.

## P2 — canonical StrategyInput and adaptive evaluation

**Integrated code**
- PR #177 adds canonical evidence digest, component status map and missing-component list to the collector StrategyInput envelope.
- PR #181 makes Rust recompute and verify the digest and validate the component-status/missing-component manifest before typed evidence is accepted.
- PR #182 passes fee-aware Pump/PumpSwap quote evidence into the StrategyInput/WATCH audit trail. Missing evidence continues to force WATCH; the candidate queue does not authorize entries.
- The Rust daemon restores learner history from closed, reconciled PAPER outcomes and refreshes it during its healthy cycle. It also evaluates candidate preselection using the canonical StrategyInput and on-chain flow gates.
- PR #191 prioritizes mints with still-maturing 5m/15m/60m shadow horizons in the market observer and adds labeler coverage/rejection telemetry. It keeps the 3-sample minimum and 120-second maximum sample-gap requirement intact.
- PR #229 changes transaction hydration from websocket-dependent discovery to independent HTTP reads from both configured RPC providers for each discovered signature. Provider slot, execution status and canonical decoded instruction/account projections must agree before the observation is treated as dual-source; single-source and conflicting observations remain pending/fail-closed. The bounded retry path can backfill missing peer provenance.
- PR #230 adds the current Pump `create_v2` launch instruction to the pinned decoder, extracts the creator argument rather than substituting the fee payer, and versions the decoder so recent previously-unrecognized launch records can be reprocessed.
- PR #231 bounds pending/backfill retries to the active 24-hour evidence window and prioritizes unattempted/recent evidence while retaining the 20-attempt cap and 30-second per-row backoff. All seven CI jobs pass on the final PR #231 head, including Android unit tests/APK, collector, PostgreSQL, Rust, Devnet safety, Compose and headless virtual lab.
- PR #223 also fixes the candidate decision audit-persistence HTTP 400 described under P0. After deployment, a fresh healthy PAPER heartbeat and new decision observations are still required to prove the corrected path end to end.

**Learning loop and current truth**
1. Candidate and on-chain evidence → canonical StrategyInput envelope → Rust typed validation and WATCH evaluation.
2. Same-pair market snapshots → matured counterfactual shadow labels at 5m/15m/60m. These are observational labels, not fills and not realized PnL.
3. A validated localnet round trip imported into PAPER, or a separately validated PAPER lifecycle, produces fills and a closed outcome.
4. Closed outcomes → paper_trade_scores / edge history → refresh_learner_history → adaptive learner used by subsequent evaluations.
- Neon snapshot checked 2026-12-05 02:46 UTC: 1,642 strategy observations, 1,234 collector-bootstrap decisions and 1,240 matured shadow labels. A further 423 `paper_strategy_observations` are explicitly from Rust engine version `0.1.0` and `collector_autonomous_candidate_preselection`, all `Watch`; the latest such row was persisted at 02:44:43 UTC. This proves the Rust candidate observer is persisting some evaluations, although its heartbeat still reports a partial persistence failure. The labels comprise 555 at 5m, 474 at 15m and 211 at 60m; every row met the current sample gate (6/16/61 samples respectively) with a worst observed gap of 60 seconds. This confirms the counterfactual labeler is producing valid same-pair horizon observations.
- The newest Rust candidate envelopes (02:49 UTC) remain `Watch`, with `strategy_input_ready=false` and zero of seven stages passed. Repeated missing components are dual-provider reconciled flow, minimum unique buyers, complete launch metadata/risk checkpoint, executable size-specific sell quote and fresh on-chain wallet graph; one-minute candle history is also missing on some candidates. These are concrete P2 data gates, not a strategy-score threshold to bypass.
- The same snapshot still had **zero PAPER fills, zero closed outcomes and zero trade scores**. Shadow gross price-path returns were positive on average at 5m (+2.35%) and 15m (+1.71%), but negative at 60m (-9.11%); medians were +0.39%, +0.29% and -0.25%. These are uncosted counterfactual returns, not executable net PnL or evidence of a profitable strategy.
- The latest PAPER runtime heartbeat remained `degraded` with `candidate_decision_persist`, zero restored closed outcomes, zero learner samples and zero local round trips imported. The observation path is active, but the candidate-decision persistence and realized-outcome learning path are not yet accepted. PR #233 improves the safe heartbeat classification so the underlying client/HTTP failure can be identified after deployment.
- Calibration gate snapshot: session began 2026-12-04 09:09:59 UTC with a required 24-hour minimum. At the 2026-12-05 02:39 UTC check, evidence counts were 1,288/5,000 decoded events, 1,232/500 graph edges, 4,035/500 curve quotes and 14,764/100 market snapshots. The duration and decoded-event threshold were still unsatisfied, so the temporary learning lock correctly remained closed. Do not lower these thresholds to force readiness.
- Bootstrap WATCH observations are not realized trade outcomes and must not be used to claim positive expectancy or train realized-profit scoring.

P2 is **evidence contract integrated / runtime learning acceptance pending**.

## P3 — typed execution backend contract

**Integrated code**
- PRs #178, #184, #188 and #197 add the Rust ExecutionBackend contract, cluster-bound typed intent/build/simulation/reconciliation receipts, serialized transaction digest verification, explicit DevnetSubmissionPermit, and the separate DevnetExecutionSubmitBackend capability.
- PR #197 adds SubmissionReceipt::validate_for: the receipt must match the exact transaction digest and successful simulation, use an approved Devnet permit, report accepted submission and contain a valid Solana signature shape. It rejects premature finality; finality must be established through the separate reconciliation path.
- The deterministic fixture backend cannot submit or broadcast. Mainnet is rejected by the contract.

**Remaining acceptance**
- The concrete Python Pump runner now validates the Rust-compatible Devnet submission receipt against the exact message digest, signature, dual-RPC signature-verified simulation and explicit Devnet permit. Positive and negative conformance cases are present in `collector/tests/test_devnet_pump_runner.py` and pass CI.
- Runtime acceptance still requires an explicitly approved disposable Devnet test and finalized reconciliation. The Rust trait is the typed boundary; it is not a claim that the Rust daemon autonomously submits transactions.

P3 is **code-level conformance integrated / Devnet runtime acceptance pending**.

## P4 — isolated Pump/PumpSwap Devnet lifecycle

**Integrated code**
- PR #183 adds the Pump/PumpSwap-specific plan compiler, pinned instruction/account guards, dual-RPC account byte/owner verification, Turnkey signing wrapper, dual-RPC simulation, explicit confirmation and server-side approval gates, preflight-enabled single broadcast, finalized transaction reconciliation, append-only execution journal and read-only recovery.
- PR #196 fixed a blocking account-isolation mismatch: Pump Devnet signing now binds to TURNKEY_DEVNET_PUMP_ACCOUNT_ID, separate from TURNKEY_PAPER_ACCOUNT_ID. The binding selector is restricted and included in the preflight cache key.
- PR #196 also passes PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED, PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED and the dedicated account ID through Docker Compose. All flags default to false and the example environment documents the separate disposable account.
- Pump and PumpSwap Devnet execution remains WSOL-quoted and separate from PAPER, Orca and Mainnet. The runner does not create PAPER fills or train the learner. An ambiguous send is recovered by signature/finality checks and is never blindly rebroadcast.

**Remaining acceptance**
- Configure a disposable Devnet-only Turnkey account and two independent HTTPS Devnet RPC providers; verify the exact test pool/account manifest.
- Execute an explicitly approved Devnet test only after the owner authorizes that test. Confirm both RPCs agree on finalized transaction metadata and exact wallet token/SOL deltas, and that journal recovery after restart never rebroadcasts.
- A single Devnet swap is not a round trip. A reverse SELL must be separately planned from the exact finalized BUY token balance and separately confirmed.
- The Devnet runner is an integration harness, not a profitability test or permission to expose Mainnet funds.

P4 is **code integrated / Devnet runtime acceptance pending**. All Devnet gates remain disabled by default.

## Cross-phase safety invariants

1. Default operation remains PAPER/WATCH; a restart or environment variable must not silently arm Mainnet.
2. Missing, stale or conflicting evidence means WATCH or a rejected execution plan, never a guessed value.
3. Quote-only and shadow observations never create fills.
4. Shadow labels are counterfactual. Realized expectancy and adaptive profit scoring consume only validated, reconciled closed outcomes.
5. Every execution binds cluster, origin, program IDs, exact transaction bytes/digest, account evidence, state/slot, amount deltas, fees and idempotency key.
6. Network fee, priority fee, rent, Token-2022 transfer fee and optional Jito tip remain separately auditable. Slippage is an execution bound, not a second fee.
7. No Mainnet signing, submission or broadcast is implemented or enabled by P0–P4. A separate owner-approved release and independent profitability evidence would be required.

## Main implementation references

- engine/src/bin/paper_runtime_daemon.rs
- engine/src/paper_execution.rs
- engine/src/paper_execution_evidence.rs
- engine/src/paper_ledger_client.rs
- engine/src/collector_strategy_input.rs
- engine/src/strategy_input_builder.rs
- engine/src/execution_backend.rs
- collector/paper_ledger.py
- collector/candidate_discovery.py
- collector/market_observer.py
- collector/shadow_outcomes.py
- collector/pumpfun_curve_quotes.py
- collector/pumpswap_quotes.py
- collector/pump_fee_quote_integration.py
- collector/devnet_pump_runner.py
- collector/devnet_pump_journal.py
- collector/devnet_pump_signer_guard.py
- collector/turnkey_signer.py
- deployment/docker-compose.yml
