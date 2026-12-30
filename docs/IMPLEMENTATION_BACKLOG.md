# PumpPilot roadmap and implementation status

Updated: 2 December 2026. Research-first delivery; Android is the control surface, not the always-on runtime.

## Current branch delivery — autonomous lab and CI
- [x] Headless Rust virtual-lab suite, executable without Android, wallet, network or RPC.
- [x] 14 deterministic scenarios: healthy baseline plus creator dump, liquidity removal, coordinated selling, feed gap, unavailable exit, missing critical data, mint authority, non-transferable token, holder concentration, stale sell quote, excessive exit impact, insufficient exit depth and invalid numeric data.
- [x] Reusable suite report with pass/fail counts and a non-zero process exit code on failed expectations.
- [x] CLI supports repeated deterministic runs for regression/stability checks.
- [x] CI runs the lab three times in parallel with Rust and Android jobs and uploads the report as an artifact.\n- [x] Add an opt-in, unprivileged Docker lab supervisor that reruns deterministic rug-pull and adaptive suites every 60 seconds and emits one-line JSON health records; CI smoke-tests one cycle.\n- [ ] Feed timestamped real collector/market snapshots into the persistent lab replay loop; until that adapter exists, the daemon deliberately runs synthetic regression scenarios only.
- [x] CI cancels obsolete runs per PR/ref, sets job timeouts, and publishes the debug APK as an artifact.
- [x] Add persistent dual-provider Solana logsSubscribe worker (WSS + HTTPS getTransaction), strict provider separation and reconnect backoff.
- [x] Persist raw provider notifications before transaction fetch/decode; retain unknown/failed/unavailable payloads with explicit status.
- [x] Pin Pump/PumpSwap instruction/account registries from official IDL snapshots at pump-public-docs commit `e244b35ba70864c029411e81ed1bbd4dee4d2926`.
- [x] Decode only supported create/buy/sell instructions; map CPI order, use Pump create creator argument, reject failed tx and incomplete/unknown instructions.
- [x] Persist normalized events and provenance-backed wallet graph edges idempotently.
- [x] Add PostgreSQL bootstrap + ingestion migrations and migration runner.
- [x] Add container and compose deployment template; credentials remain environment-only.
- [x] Add Python collector/API security tests to CI.
- [x] Add PostgreSQL 16 integration CI for migrations, pairing, graph query/stream, lab WSS sequencing, refresh rotation and revocation.
- [x] Verify PR #10 CI across Rust, headless lab, Android, Python and PostgreSQL (all five jobs green on its current head).
- [x] Verify PR #11 CI after strict balance metadata validation and commit-ordered graph cursor changes (all five jobs green on head `1b449e0`).
- [x] Verify PR #12 lifecycle-hardening CI after guaranteed websocket cleanup in `finally` and client-disconnect coverage (all five jobs green on head `5810e2c`).
- [ ] Provision two real, independent provider accounts and apply database migrations in a dedicated staging environment.\n- [x] Add a fail-closed staging preflight for both HTTPS RPCs, WSS subscriptions, migration state and provider identity; execution against real credentials remains pending.

## Priority 0 — reliability foundations (block all meaningful paper trading)
1. **Collector and feed correctness**
   - Select and provision two independent Solana data sources; record provider terms, rate limits and data guarantees.
   - [x] Persistent dual-provider worker with WSS reconnect/backoff, confirmed transaction fetch, slot heartbeats and bounded retry for provider indexing lag.
   - [ ] Provision two independent provider accounts and verify their actual data coverage/terms in staging.
   - [x] Add bounded, resumable per-provider/program `getSignaturesForAddress` historical backfill using the pinned decoder and raw-first persistence; durable page cursors resume after interruption.\n   - [ ] Implement authoritative block coverage, prove provider retention bounds, and reconcile forks/rollbacks; bounded RPC history scans do not prove complete chain coverage.
   - [x] Persist raw notifications before transaction fetch and persist the full fetched transaction JSON before decoding; retain provider/slot/signature/program/received time, decoder version and decode status.
   - [x] Decode supported Pump/PumpSwap create/buy/sell instructions using pinned IDL discriminators and account order; preserve decoder version and account provenance.
   - [x] Add conservative owner-level token balance delta extraction from raw pre/post token amounts, plus wrapped-SOL/USDC net deltas and total transaction fee attribution.
   - [x] Persist delta status, decimals, owner, fee payer, provenance and ambiguity flags in a dedicated ledger.
   - [ ] Cross-check against independently decoded mainnet transactions; add priority-fee decomposition, token-2022 extension handling and additional quote assets only after validation.
   - [ ] Do not use transaction-level net deltas as instruction-level amounts or realized PnL.
   - [x] Pin Pump and PumpSwap program IDs, instruction discriminators, account layouts and create argument layout from official IDL snapshots. Unknown/unsupported events remain raw.
   - Add fixtures from real mainnet transactions, independently cross-check decoded values and track decode coverage.
2. **Wallet graph**
   - [x] Feed supported create/buy/sell instruction relations into PostgreSQL graph nodes, edges and provenance evidence, with idempotent signature/instruction keys.
   - [ ] Add SPL token transfer, funding-flow, migration and pool-state decoders.
   - [x] Persist graph nodes, edges and provenance in PostgreSQL with replay-safe migrations and idempotent evidence keys.
   - [ ] Define retention/compaction policy and archival.
   - [x] Add authenticated one-hop graph query API with evidence provenance and bounded result size.
   - [x] Add authenticated WSS graph event stream with cursor handoff and bounded concurrent clients.
   - [ ] Add historical neighborhood expansion, filters, wallet detail and multi-hop traversal.
   - Add conservative cluster inference from multiple independent signals and measure false positives. Candidate cluster is not proven ownership.
3. **Rug-pull and exitability**
   - Populate every production risk field from verified chain/account/market data; never use synthetic values in production decisions.
   - Reconstruct bonding-curve reserves and migrated pool liquidity; distinguish actual exit depth from displayed liquidity/market cap.
   - Integrate sell-side quote and transaction simulation for intended size; track freshness, impact, minimum output and route failures.
   - Keep fail-closed on missing controls, stale/disagreeing feeds, slot gaps, unknown token extensions and unavailable exits.
4. **Virtual lab shared runtime**
   - [x] Add server-side one-time device pairing, short-lived scoped HMAC access tokens, rotating refresh tokens, revocation and authenticated WSS relay.
   - [x] Add explicit server-side session consent, sequence acknowledgements, idempotent event storage and telemetry credential-field rejection.
   - [x] Wire Android one-time pairing UI, Keystore-backed refresh-token storage, graph snapshot query, authenticated WSS graph stream and explicit-consent lab telemetry.
   - Bind paper replay and feed observations to the same Rust engine; export reproducible fixtures and reports.
   - Never send private keys, seed phrases, signing payloads or provider credentials to lab telemetry.

## Adaptive closed-trade net-edge learner
- [x] Add bounded per-setup/per-regime learning from fully closed net-of-cost paper outcomes.
- [x] Apply learner decisions after the seven-stage entry evaluator: block negative edge, downgrade uncertain/unproven setups to research-only, and reduce their size.
- [x] Feed the selected setup's closed-trade expectancy into the adaptive position controller and apply risk instructions to the paper book.
- [x] Guard outcome ingestion with closed-position checks, realized-PnL sign agreement and stable position-ID deduplication.
- [ ] Add authenticated, paginated API access to reconciled historical closed fills and rebuild learner state before enabling the paper loop after restart.
- [ ] Persist model/segment metadata and audit every learning update; fail closed if history is incomplete or ledger reconciliation fails.
- [ ] Calibrate segment definitions and confidence thresholds on time-split historical replay; compare against no-trade and fixed-strategy baselines.
- [ ] Add end-to-end integration tests covering entry -> persisted paper close -> learner update -> restart/rebuild -> next entry gate.

## Adaptive regime control
- [x] Add deterministic Rust regime classifier for expansion, range, distribution, capitulation, high volatility and unknown conditions.
- [x] Add stateful hysteresis, fail-closed feed handling, strategy pause based only on closed-trade expectancy, and risk-reducing actions for open paper positions.
- [x] Add tests for persistence, critical deterioration, broken feeds, stale exit quotes, malformed data and sample-size safeguards.
- [x] Extend the headless virtual lab with nine adaptive position-management sequences and deterministic report output.\n- [x] Extend the headless virtual lab with nine adaptive position-management sequences and deterministic report output.
- [x] Connect timestamped DEX market context (price/liquidity/rolling volume/transaction counters) plus dual-RPC feed health to a per-position adaptive controller; persist freeze/reduction/exit-review directives before local state mutation.\n- [ ] Connect validated on-chain pool reserves and fresh size-specific sell quotes; DEX Screener context alone must never authorize entries or exits.
- [ ] Integrate controller output with paper-position lifecycle, partial fills, stop updates, and idempotent simulated exit execution.
- [ ] Calibrate thresholds using walk-forward replay and report false exits, missed deteriorations and net results after costs.

## Priority 1 — research and strategy validation
- Backfill time-diverse launches including failed/dead tokens, decoder misses and censored outcomes.
- Deterministic replay with duplicate, reordered, missing-slot and rollback events.
- Closed-wallet PnL accounting including fees, priority fees, slippage, failed transactions and estimated MEV costs (balance-delta ledger is evidence only; lot accounting remains pending).
- Outcome labels at 30s, 1m, 5m, 15m, 1h, 24h and after graduation.
- Walk-forward calibration of rugpull thresholds; report precision, recall and false-negative cost.
- Backtest against no-trade/simple baselines with realistic latency, fill probability, costs and failed exits.
- Paper execution with partial fills, route outage, stale quotes, fee spikes, stop and kill-switch tests.
- Require positive out-of-sample net expectancy, confidence intervals, controlled drawdown and regime stability before even considering tiny live tests.

## Priority 2 — operational hardening and Android UX
- Property/fuzz, integration, load, soak and chaos tests; malformed payloads, unknown discriminators, slot rollback and reconnect storms.
- p50/p95/p99 for provider lag, decode, graph update, risk decision, quote and end-to-end notification; queue depth and memory.
- Operator controls: global kill switch, no-new-entry, pause by provider/token, immutable audit log and alerting.
- Backend auth, least privilege, secret rotation, SBOM/dependency scan, backup/restore and retention.
- Android: graph filters, time window, wallet drill-down, risk evidence, data coverage/freshness, collector health, replay controls and notification preferences.

## Release gates
1. No live trading while provider data, decoder correctness, sell route, persistent storage or security are unverified.
2. Unknown critical data, stale feed, provider disagreement, slot gap or unknown token controls block new entries.
3. Exit review is not an order; an order is not a fill. Only confirmed chain execution and reconciled balance changes count as fills.
4. No profitability claim without locked out-of-sample tests and paper results net of all costs.
5. The mobile app is not required for CI, deterministic lab, replay or backtesting.

- [x] Add an authenticated `market:read` endpoint exposing recent decoded buy/sell flow and feed health without inventing price, liquidity, executable sell quotes, PnL, or provider quorum.
- [ ] Add independent per-provider event evidence and transaction-level reconciliation before claiming provider consensus.
- [x] Add timestamped DEX Screener pair price/liquidity/rolling-volume snapshots for tokens discovered by the Solana collector, plus a bounded authenticated context endpoint.\n   - [ ] Add on-chain token price reconstruction and pool reserve/liquidity snapshots, then fresh size-specific sell quotes; validate against independent sources before using these fields for execution.

- [x] Preserve each provider's decoded observation independently of canonical event deduplication; expose matching and mismatched source counts for token flow.
- [ ] Add slot/fork reconciliation and provider gap backfill before using source agreement as a hard market-data confidence gate.


## Research-driven paper execution

- [x] Add an auditable seven-stage decision pipeline: data integrity/provider agreement, token and launch behaviour, organic buyer quality, OHLCV structure/volume, size-specific exitability/costs, account sizing, and closed-trade strategy cohort.
- [x] Wire creator fast-sell/bundle concentration, prior creator launches, external first-block buyers, sniper concentration, organic buyer counts, unique buyers, holder concentration and wash-trade flags into the entry gate through the existing launch-behaviour assessment.
- [x] Require two matching independent provider observations, no provider mismatch or slot gap, fresh sell quote, depth >=2x intended size, bounded estimated impact and known round-trip costs before a paper entry.
- [x] Require confirmed bullish price structure with volume, organic buyer breadth, and a strategy cohort supported by fully closed net-of-cost trades. Unproven strategy remains watch-only; losing strategy is rejected.
- [x] Enforce <=1% risk budget per paper entry and position/exposure caps. The engine returns an auditable paper-entry decision and estimated size; it does not submit a live transaction.
- [x] Add 12 deterministic research-strategy lab scenarios and include them in the headless virtual lab and persistent lab daemon.
- [x] Connect open-position regime monitoring to fresh timestamped market context; missing/stale context freezes new entries and is never filled with synthetic values.\n   - [ ] Connect the seven-stage entry evaluator to fully reconstructed real OHLCV, creator/holder/organic-demand evidence and quote/depth fields with field-level provenance.
- [ ] Add historical replay dataset and wallet-cohort features with explicit sample size, realized net PnL, fees, priority fees and survivorship-bias controls.
- [ ] Implement paper position lifecycle (partial fills, quote refresh, stop/exit simulation, idempotency, realized lot PnL) and feed adaptive controller decisions into it.
- [ ] Calibrate the heuristic thresholds by time-based walk-forward testing and report net expectancy, profit factor, drawdown, confidence intervals, false positives and no-trade baseline.

- [x] Add an in-memory deterministic paper position book with partial entry fills, partial exits, fee/slippage accounting, realized net PnL and idempotent entry/exit requests.
- [x] Apply adaptive freeze/pause/reduction/exit-review directives to open paper positions; requested reductions execute only against a fresh quote, while ExitReview is not an automatic sell.
- [x] Add paper open/close smoke scenario to both headless virtual lab and persistent lab daemon.
- [ ] Persist paper orders, fills, positions, idempotency keys and realized lot accounting in PostgreSQL before connecting to collector runtime.
- [ ] Add crash/restart recovery, concurrent request serialization and replay reconciliation for the persistent paper book.

- [x] Quantify the percentage of decoded balance events matched by both independent providers; strategy entry requires 100% observed-event agreement and zero mismatches.

- [x] Feed the full rug-pull screen into entry decisions: token-2022 controls, creator/related-wallet selling, holder concentration, liquidity withdrawal, drawdown, wash-trade and size-specific exit flags.

- [x] Separate validated paper entries from exploratory research samples: unproven strategies may generate clearly labeled paper-only samples at <=0.1% risk, while losing cohorts are rejected; validated entries retain the <=1% cap.

- [x] Define PostgreSQL schema for paper accounts, immutable decision evidence, positions, idempotent order requests and fills; schema is not yet wired to runtime transactions.


## Scaled traceable paper soak (10k / 50k / 100k)

- [x] Add a deterministic Rust soak runner for 10,000 synthetic paper round trips using the same in-memory PaperBook entry/exit lifecycle.
- [x] Emit two JSONL audit events per round trip (entry fill and exit fill), with stable trade/event/idempotency IDs, quote/fill measurements, fees, slippage, realized net PnL and explicit synthetic-data labeling.
- [x] Chain each trace record with a previous-hash reference and FNV-1a integrity checksum; publish the final chain head in the summary.
- [x] Retry every entry and exit idempotently and assert retries return the original fill; assert every position closes with zero residual quantity and finite realized PnL.
- [x] Add the 10,000-operation soak to CI and publish the JSONL trace and summary as a 30-day artifact.
- [x] Verify CI artifact for all three tiers: exact event counts, contiguous sequence numbers, unique event IDs, FNV-1a hash-chain continuity and final chain-head match.
- [x] Reconcile the sum of exit-fill net PnL against each summary within floating-point accumulation tolerance; all positions closed and idempotent retries completed.
- [x] Record elapsed times from CI summaries: 10k 56 ms, 50k 286 ms, 100k 584 ms. Peak memory/RSS was not emitted, so resource profiling remains open.
- [x] Record synthetic fixture outcomes: 10k -0.556165115260 SOL; 50k -2.920475959766 SOL; 100k -5.886174965091 SOL. These are deterministic generated fixtures, not market results or strategy-performance evidence.
- [ ] This is a deterministic lifecycle/ledger stress test, not a market replay, profitability test, persistent PostgreSQL test or mainnet validation. It does not create actual Solana transactions.


## PostgreSQL paper-ledger persistence — adapter foundation

- [x] Add an internal asyncpg persistence adapter for paper accounts, immutable strategy decisions/evidence, positions, idempotent order requests and fills using migration 010.
- [x] Persist entry decision + position + buy request + fill atomically in one transaction.
- [x] Persist partial/full exit position snapshots + sell request + fill atomically, with row locking and version increments.
- [x] Serialize same-key requests with PostgreSQL transaction advisory locks; exact retries replay existing fills, conflicting payloads fail closed.
- [x] Refuse entry when the account is paused/frozen or research/validated mode does not match the strategy decision.
- [x] Add PostgreSQL integration tests for concurrent duplicate entry, conflicting idempotency reuse, duplicate exit and frozen-account rejection.
- [x] Verify PostgreSQL integration tests and pool-restart recovery against persisted positions.
- [ ] Add process-kill/restart chaos tests against a running collector process.
- [x] Wire trusted Rust paper-engine decisions/fills into this adapter through an authenticated internal runtime boundary; do not accept client-authored fills or decisions.
- [x] Add periodic reconciliation between in-memory Rust state and PostgreSQL; integrity failures durably pause/freeze the account and append an audit event.


## Paper-ledger recovery and reconciliation

- Recovery reads account, position snapshots and fill history in one PostgreSQL repeatable-read, read-only transaction.
- Position state is independently reconstructed in fill order: buys add filled SOL plus fees to cost basis; sells remove proportional average cost basis; realized net PnL is accumulated from sell fills.
- Any mismatch in remaining token quantity, cost basis, realized net PnL or closed/open state raises PaperLedgerCorruption; recovery does not silently repair or overwrite the database.
- The current restart integration test closes and recreates the asyncpg pool to model a new collector process reading committed state. A real subprocess kill/restart and concurrent crash-injection test remains pending.
- The recovery adapter is not yet called by the running collector or Rust engine. Do not enable continuous paper execution until the authenticated runtime boundary, startup recovery gate and periodic reconciliation are wired and tested.


## Rust paper runtime client boundary

- [x] Add Rust HMAC-SHA256 request signing that matches the Python API verifier's canonical method/path/timestamp/nonce/body-digest format.
- [x] Add a bounded private-network HTTP client for authenticated entry, exit and account snapshot routes; no mobile token or wallet credential path.
- [x] Add copy-on-write PaperBook open_persisted/close_persisted methods: in-memory state changes only after the PostgreSQL API acknowledges persistence.
- [x] Add a bounded strict Rust JSON decoder for authenticated recovery snapshots; reject malformed, unreconciled, missing, duplicate-key and non-finite data.
- [x] Add mandatory-callable `PaperBook::restore_persisted` bootstrap from the authenticated ledger API, restoring positions, adaptive directives, pause/freeze flags and idempotency keys.
- [x] Add periodic snapshot comparison for positions, account controls and idempotency keys; any transport error or divergence freezes entries and pauses the strategy.
- [x] Wire a supervised Rust paper-runtime process into Compose with internal secret injection and restart policy; service performs mandatory restore and periodic reconciliation.\n- [x] Persist closed-trade net-edge outcomes from reconciled PostgreSQL fills, expose authenticated paginated history and rebuild the learner before the runtime reports ready.
- [x] Persist each open position's adaptive hysteresis counter in PostgreSQL; restore before readiness and write the updated counter before applying derived directives.
- [x] Reject stale counter writes, accept exact retries, and freeze the paper account if controller-state recovery or persistence fails.
- [x] Persist account-level pause/freeze latch and audit reason through the authenticated boundary.\n- [ ] Persist every adaptive position directive and its quote/fill execution lifecycle.
- [ ] Extend the API recovery tests into a real subprocess kill/restart plus lost-response/concurrent-supervisor chaos test; validate DB migration and full runtime bootstrap in CI.
- [ ] Keep all execution paper-only; DEX Screener snapshots are context only. The collector still lacks validated on-chain reserve reconstruction, historical OHLCV and fresh size-specific sell quotes. The supervisor can persist review/reduction directives but intentionally never executes sells or creates positions.


## Adaptive learner comparative simulation

- [x] Add prequential synthetic comparison at 10k/50k/100k opportunities; first 30 closed outcomes per setup are calibration-only and all comparison metrics are measured out-of-sample after both segments have reached the minimum sample.
- [x] Compare fixed baseline with adaptive filter using identical deterministic synthetic returns and explicit entry/exit fee + slippage assumptions.
- [x] Report PnL, expectancy, win rate, profit factor, drawdown, return on notional, candidate blocks, reduced-risk samples and validated samples.
- [ ] Run the new CI tier and inspect published summaries before claiming measured improvement.
- [ ] Repeat on timestamped mainnet replay with dead launches, provider gaps, realistic quote depth and size-dependent fees/slippage before drawing any profitability conclusion.

## Mainnet observation integration (code complete; staging credentials required)
- [x] Add bounded resumable dual-provider historical signature backfill with durable per-program cursors and raw-first transaction persistence.
- [x] Add live DEX Screener snapshot observer for tokens discovered by the Solana collector, with batch polling, source payload retention and explicit source attribution.
- [x] Add HMAC-authenticated Rust-to-collector market-context route; expose pair identity, snapshot freshness, price change, liquidity decline and independent RPC feed health.
- [x] Connect per-position adaptive controllers to live market context; persist freeze, tighten-risk, reduce-exposure and exit-review directives idempotently before local state changes.
- [ ] Provision two independent provider accounts, apply migrations in staging, run preflight and confirm actual RPC coverage/rate limits.
- [ ] Collect timestamped on-chain pool reserves and historical OHLCV; validate against independent sources.
- [ ] Implement fresh size-specific sell quotes and paper fill replay; do not infer executable depth from DEX Screener displayed liquidity.


## Exit intent and loss attribution provenance (2026-12-03)
- [x] Add nullable per-sell-fill exit reason and bounded structured context; preserve NULL for historical/unknown reasons.
- [x] Validate exit reasons against a closed taxonomy and reject invalid context before ledger mutation.
- [x] Include exit provenance in idempotent fill replay and read-only attribution export.
- [x] Report losses by recorded exit intent without presenting intent as causal root cause.
- [ ] Thread the actual controller/decision reason through Rust `PaperCloseRequest` and authenticated exit persistence; never default missing reason to a guessed category.
- [ ] Add causal loss attribution only after independently validated market/execution evidence can distinguish selection, timing, exit-policy and liquidity failures.


## Estado verificado en main — auditoría 4 diciembre 2026

Esta sección prevalece sobre las notas históricas contradictorias anteriores. Se inspeccionaron la rama `main`, el workflow CI, el backlog, la arquitectura, el contrato de recuperación y los PR abiertos. No se cargaron firmantes ni se ejecutaron operaciones de red con efectos de trading.

### Evidencia actual
- [x] CI completo de main: ejecución 47113982856 (run 1023), seis jobs correctos: Compose, Rust, virtual lab + paper soak 10k/50k/100k, Android tests/APK, collector unit/security e integración PostgreSQL/API/graph stream.
- [x] CI completo del head del PR #76: ejecución 47115158394 (run 1045), los mismos seis jobs correctos.
- [x] El adaptador Rust de recuperación PAPER, restauración del learner y reconciliación periódica están presentes en main. El contrato rechaza snapshots inválidos/divergentes y congela entradas ante error; véase `PAPER_RECOVERY_BOOTSTRAP.md`.
- [x] El collector conserva evidencia raw-first, fuentes por proveedor, eventos normalizados, grafo y stream autenticado con límites.
- [x] El builder de evidencia expone componentes con estado/procedencia y valores ausentes explícitos. Hay señales de mercado/flujo y evaluaciones de launch/riesgo, pero no equivale a disponer de todas las fuentes críticas ni a autorizar entradas.
- [x] Las cotizaciones Jupiter añadidas en el PR #76 son `quote_only`: sin transacción construida, simulación ni garantía de fill; la propia implementación marca `execution_ready=false`. No deben considerarse cotización ejecutable.
- [x] La soak 10k/50k/100k es sintética y determinista. Sus resultados negativos documentados son fixtures, no evidencia de mercado ni de edge.

### Bloqueos de aceptación PAPER end-to-end
- [ ] Provisionar y verificar en staging dos proveedores realmente independientes, con cobertura, retención, rate limits y lag medidos. Un endpoint público compartido es solo diagnóstico.
- [ ] Completar cobertura de slots/forks/reorgs y reconciliación de gaps; quorum por coincidencia de eventos observados no demuestra cobertura completa.
- [ ] Adquirir OHLCV histórico y reciente con continuidad, timestamps y procedencia por vela; excluir huecos, mezclas de proveedor y datos retrospectivos no disponibles al tiempo de decisión.
- [ ] Completar snapshot/market context on-chain: reserves/pool state verificados y migración Pump.fun → PumpSwap/Raydium; la liquidez mostrada por agregadores no es profundidad ejecutable.
- [ ] Completar comportamiento de lanzamiento/creador, holders, autoridades y controles Token-2022 desde muestras completas y fuentes verificables. Mantener cada subcampo ausente si no existe evidencia suficiente.
- [ ] Sustituir las indicaciones de ruta por quotes netas específicas del tamaño, buy + sell, con fees DEX/creator, transfer fees, ATA/rent, signature/priority fees, tips si aplican, impacto, simulación y caducidad. Si falta un coste, no autorizar entrada.
- [ ] Terminar el puente automático candidate queue → StrategyInput tipado → evaluador Rust → decisión PAPER. El preselector no es autorización y ningún componente parcial puede convertirse en cero/default.
- [ ] Ejecutar un test de proceso real: matar y reiniciar supervisor/collector durante entrada, salida y respuesta perdida; comprobar replay idempotente, ledger y fills sin duplicados.
- [ ] Validar lifecycle persistente de posiciones: partial fills/exits, lot accounting, refresh de quote, stops y salida simulada. Una directiva ExitReview no es una venta.
- [ ] Ejecutar pruebas de pérdida diaria/semanal, drawdown, exposición, kill switch persistente, reinicio con latch y recuperación solo por acción auditada.
- [ ] Medir estabilidad del stream bajo desconexión, 429, backpressure, colas llenas, reordenamiento, duplicados y divergencia de proveedores.
- [ ] Walk-forward OOS con datos reales y sesgo de supervivencia controlado. Las simulaciones sintéticas no cumplen este gate.

### PR abiertos revisados
- #76: 18 commits, 15 archivos; CI observado verde en head, pero GitHub reporta `mergeable=false`. Incluye quotes Jupiter que siguen siendo parciales/no ejecutables. No fusionar hasta resolver conflictos y repetir CI sobre el resultado actualizado.
- #92: 25 commits, 9 archivos; `mergeable=false`. Funcionalidad wallet/Neon declarada read-only; faltan evidencia de CI verde en el head y validación de staging. No fusionar por tamaño/descripción solamente.
- #89: `mergeable=true`, probe de RPC público provisional. No lo eleva a proveedor productivo ni demuestra redundancia independiente. Requiere CI del head y revisión final antes de merge.

### Próximas prioridades
1. P0 — automatizar StrategyInput con un inventario por campo: estado, fuente, proveedor, observed_at, freshness, ventana, integridad, quorum y motivo de ausencia. Añadir prueba de contrato que rechace cada campo crítico ausente/stale/mismatch.
2. P0 — cerrar el loop PAPER real con datos reales, quote completa de ida/vuelta y lifecycle persistente; prueba de reinicio/crash con PostgreSQL.
3. P0 — validar independencia/cobertura del stream y controles de pérdida/kill switch bajo fallos.
4. P1 — construir dataset temporal completo y walk-forward OOS; publicar métricas netas e intervalos de confianza por cohorte.
5. P2 — Android control plane y operación VPS tras completar autenticación, alertas, observabilidad y runbooks.

**Gate vigente:** PAPER solo para investigación y pruebas fail-closed. No declarar PAPER autónomo end-to-end ni LIVE operativo. No firmar, financiar, construir ni difundir transacciones mainnet.


## End-to-end proof status — 4 December 2026

### Proven in CI
- [x] StrategyInput builder and collector adapter fail closed when the closed-trade strategy cohort is absent; the regression asserts WATCH and zero position size.
- [x] Authenticated collector PAPER API entry, same-key idempotent retry, reconciled snapshot, exit, closed-position scoring and final snapshot.
- [x] PostgreSQL ledger recovery after a fresh connection pool: partial fill/exit quantities, cost basis, realized PnL and idempotency keys survive; subsequent exit closes the recovered position.
- [x] Recovery rejects a position snapshot that diverges from immutable fill history.
- [x] Closed-trade net outcome is derived from reconciled ledger fills, deduplicated by position ID, and exposed through authenticated adaptive edge history.
- [x] Runtime integration regression checks the entry -> idempotent retry -> exit -> closed trade score -> adaptive edge-history round trip.

### Still required before claiming a demonstrated daemon-level PAPER loop
- [ ] Run the Rust paper_runtime_daemon against a dedicated staging collector/PostgreSQL stack with two separately provisioned independent Solana providers.
- [ ] Capture one candidate's complete field-level provenance from raw provider notifications through StrategyInput; assert the same mint, provider identities, slots, quote IDs and timestamps at each boundary.
- [ ] Implement a separately validated PAPER fill model based on built and simulated transactions, with exact size, token extensions, fees, priority fees, transfer fees, minimum output, route validity and failure semantics. The current Jupiter route quote is indicative only and is deliberately blocked from creating positions.
- [ ] Prove the daemon itself evaluates typed StrategyInput, on-chain quorum and learner against live independently sourced candidate data, then persists a simulated fill only through the validated fill model. The API tests above do not prove this worker path with live provider data.
- [ ] Terminate the Rust daemon with an open/partially exited PAPER position, restart it, and verify exact position/fill/idempotency/learner restoration against PostgreSQL.
- [ ] Implement and test simulated PAPER entry and exit fills from validated transaction simulations; current adaptive position management persists directives but does not execute simulated exits in the daemon.
- [ ] Inject provider 429/disconnect, slot gap, stale or conflicting evidence, quote expiry, API timeout, duplicate candidate, process crash and database restart. Every fault must freeze entries and preserve ledger invariants.
- [ ] Export a reproducible staging trace and reconcile candidate -> decision -> quote -> simulated order/fill -> ledger -> closed outcome -> learner update -> next decision.

**Safety boundary:** PAPER only. The Jupiter round-trip is quote evidence for a simulated fill, not a transaction execution guarantee. No signer, funded wallet, transaction submission or mainnet broadcast is permitted. No LIVE readiness claim until separately authorized, independently verified end-to-end testing exists.

- [x] Fail closed on Jupiter quote-only/indicative routes: a route quote with complete fee metadata is not a fill model and cannot open a PAPER position; record `validated_paper_execution_model_unavailable` until a validated build/simulation adapter exists.


## Virtual-lab profitability interpretation — 4 December 2026

The latest CI run (head `73ad43d`, run `47286645290`) completed the synthetic 10k/50k/100k PAPER soak with execution-integrity checks passing, but the PAPER profitability gate failed at every scale:
- 10k: net PnL `-0.5562 SOL`, profit factor `0.6831`, win rate `45.49%`.
- 50k: net PnL `-2.9205 SOL`, profit factor `0.6712`, win rate `45.06%`.
- 100k: net PnL `-5.8862 SOL`, profit factor `0.6695`, win rate `45.00%`.

The separate adaptive soak reports positive OOS results, but its own mode is `synthetic_delayed_regime_signal_not_market_data`; the regime signal is deliberately correlated with a synthetic latent winner/loser switch. Those results validate only that the filter reacts to this constructed scenario. They are **not** evidence of a tradable edge, real-market OOS performance, or expected LIVE profitability. Do not use the adaptive synthetic win rate or profit factor to authorize capital. A real historical replay with point-in-time market/on-chain data, realistic fees/priority fees/transfer fees/slippage and leakage-safe chronological splits remains mandatory.



## Priority update — all-in costs and manipulation resistance (12 December 2026)

### P0 — All-in attempt-cost ledger
- [x] Add strict attempt-cost accounting primitive: landed success, landed failure, confirmed-not-landed and unknown outcomes are distinct; unknown is never zero-cost.
- [x] Count Solana `meta.fee` exactly once; separately attribute priority fee without double counting; count Jito tips only from observed transfers; track ATA/rent deposits and actual refunds.
- [ ] Connect finalized signature reconciliation to the attempt-cost ledger for every BUY/SELL attempt, including failed, expired, retried and partial transactions.
- [x] Derive landed-attempt priority fee from the finalized Compute Budget instructions and requested CU limit; validate it does not exceed `meta.fee`. Keep account-scoped dual-RPC percentile samples as forecasts only.
- [ ] Replace fixed/unrouted Jito assumptions with a measured tip distribution by route, slot congestion and landing target; never mark an estimated tip as observed.
- [ ] Track every newly created token/WSOL ATA and other rent-exempt account, rent balance locked, closure and actual refund. Distinguish cash requirement from economic loss.
- [ ] Rebuild historical PAPER/replay trade outcomes and strategy metrics from the full attempt ledger. Include failed attempts and cost attribution; reject records with ambiguous signature status.
- [ ] Keep `fee_schedule_complete=false` and `execution_ready=false` until the producer supplies transaction-bound, fresh, dual-RPC evidence for every required cost and exact BUY→SELL state.

### P0 — Anti-rug / anti-manipulation gate
- [ ] Turn creator history, mint controls, top-holder concentration, creator/related-wallet dumps, funding clusters, first-block bundles/snipers, organic unique buyers and wash suspicion into a single typed entry gate with provenance and coverage.
- [ ] Extend direct funding graph evidence to bounded multi-hop shared-funder clusters with slot/time windows, wallet age and creator launch history. A graph edge is not proof of common beneficial ownership; confidence and source coverage must be retained.
- [ ] Replace single-wallet buy+sell as a sufficient wash-trade verdict with high-precision coordinated-cycle evidence: linked wallets, opposing flow, repeated amounts/timing, low net inventory change and provider-reconciled events.
- [ ] Add dev/creator wallet and related-cluster sell-pressure vetoes; require fresh post-launch windows and fail closed on truncated event history.
- [ ] Measure precision, recall, false-negative cost and coverage on a chronologically split labelled cohort. Do not tune against survivorship-only winners.
- [ ] Missing critical ownership/funding/flow evidence means WATCH/REJECT, never an inferred safe/false value.

### P1 — Execution, exits and portfolio
- [ ] Record end-to-end event-to-decision-to-land latency p50/p95/p99 per provider and slot; benchmark only after data integrity and cost accounting are complete.
- [ ] Add idempotent partial-fill/retry accounting and reconcile every landed signature before retrying or updating remaining position size.
- [ ] Exit using fresh size-specific executable sell depth, price impact, net proceeds, buyer/volume decay, creator/cluster selling and tracked-wallet exits. Mark-to-market liquidity is not executable depth.
- [ ] Add adaptive trailing/MAE/MFE features only when computed from point-in-time event data; persist the feature path and exit reason.
- [ ] Connect the net-edge learner to actual OOS cost-adjusted outcomes before sizing. Use capped fractional Kelly only after a stable positive lower confidence bound; otherwise size zero/research-only.
- [ ] Enforce hard concurrent-position, daily loss, drawdown, creator/cluster exposure and cross-token correlation limits.

### P1 — Validation and operations
- [ ] Walk-forward OOS includes failed launches, rugs, dead tokens, decoder misses, censored tokens and all no-trade opportunities; preserve point-in-time coverage and avoid survivorship bias.
- [ ] Publish per-strategy net expectancy, PF, Sharpe/Sortino, max DD, win rate, MAE/MFE, attempt/failure rate and fee breakdown, with confidence intervals and sample counts.
- [ ] Compare against no-trade and conservative PAPER baselines on identical candidate cohorts and execution assumptions.
- [ ] Run prolonged shadow observation with zero signing/broadcast; require stable data coverage, cost reconciliation and OOS gates before a separately approved LIVE audit.
- [ ] Complete runtime migrations, on-chain reconciliation, cost-failure monitoring, security review, backup/restore and restart/chaos tests before any LIVE consideration.

**Safety invariant:** no model score, latency gain, Jito route or portfolio optimizer can override unknown critical evidence, incomplete all-in costs, stale exit depth, provider disagreement, or a negative/uncalibrated OOS edge.

### P0 — Finalized attempt reconciliation follow-up
- [x] Reconcile landed failed transactions from two independent finalized RPCs and retain exact `meta.fee` without creating a fill.
- [x] Include failed landed attempts in daily attempt cash-cost accounting; unresolved signatures block new BUY entries.
- [x] Fail closed when any landed attempt lacks explicit fee/tip/rent completeness; preserve SELL exit availability.
- [ ] Derive exact priority fee from compute-budget instructions and `computeUnitsConsumed`.
- [ ] Derive Jito tip only from validated on-chain transfer instructions to a maintained, audited tip-account set.
- [ ] Track ATA/WSOL account creation, per-account rent-exempt balances, closure and actual refund.
- [ ] Feed normalized dual-RPC attempt records into the shared attempt ledger and rebuild historical realized/OOS metrics.


- [x] Finalized Jito tip transfer evidence: dual-RPC finalized messages, top-level + inner SystemProgram transfers, Jito tip-account allowlist, loaded-address resolution, and fail-closed missing/ambiguous evidence. Overall all-in remains blocked on ATA/WSOL rent.

- [x] Finalized ATA/token-account rent cashflow evidence: wallet-funded SPL Token/Token-2022 CreateAccount deposits, ATA create binding, observed CloseAccount refunds, WSOL principal exclusion, and unknown on missing/unsupported evidence. Historical metrics rebuild remains outstanding.


### P1 — Meta glasses voice operations and monitor alerts
- [ ] Complete Meta glasses B/C/D acceptance. Feature branch feat/meta-glasses-voice-ops-alerts now contains: typed Spanish read-only voice parser/controller; Meta DAT Speech 1.2.0 adapter; user-started connected-device foreground service owning DAT + authenticated WSS across Activity disposal/task swipe; Android TTS transient may-duck focus and notification fallback; migration 174 durable outbox with commit-order cursor; HMAC-signed monitor ingestion with nonce replay protection; scoped HTTP/WSS replay, per-session ACK, retention and expired-cursor recovery; host supervisor timer extended into a canonical transition producer (disk projection, stale A/B feeds, zero raw funnel, Dead containers, monitor exceptions), persistent atomic state/pending queue and recovery correlation; Python validation, unit and PostgreSQL integration tests. Remaining: set independent PUMPPILOT_MONITOR_EVENT_SECRET in VPS deployment/.env and deploy; notification permission UX, quiet-hours and user priority controls; process-death/force-stop recovery (explicit user restart only), physical Wayfarer Gen 3 validation, final CI/security review. DAT Speech is experimental and not for public production channels. PAPER pause/resume voice commands remain excluded. Contract: docs/META_GLASSES_VOICE_OPERATIONS.md. No LIVE/order/sign/broadcast path is exposed.
