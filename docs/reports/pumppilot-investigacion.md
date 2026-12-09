> **Nota de archivo:** informe de trabajo / instantánea de auditoría con fecha indicada
> en el título o en el encabezado original. No es un runbook ni documentación
> operativa. El estado en vivo (VPS, base de datos, salud de proveedores,
> PRs y HEAD de `main`) ha avanzado desde esa fecha: verifica el estado real
> antes de actuar sobre lo que aquí se afirma.

# PumpPilot — Investigación completa
Fecha: 8 diciembre 2026
Repo: UEPceo/PumpPilot — público
Cuenta GitHub verificada: UEPceo, lectura verificada vía conector.
HEAD en GitHub al investigar: 768ddc86535888e77eae54d1943f441435eae636, 8 dic 2026 19:07 UTC, Merge PR #344 "Add the paper VPS recovery runbook".
Copia local en ~/workspace/PumpPilot estaba en e326f0c (8 dic 13:28 UTC), unas 6 h por detrás. No se ejecutó cargo test/run, build ni scripts del repo.

## 1. Qué es y objetivo
- Arquitectura VPS-first: motor y runtime continuo en Rust en Linux; Android solo consola de control, configuración, alertas y supervisión.
- Meta final: beneficios netos verificables. Primer hito: cerrar la primera operación LIVE con beneficio neto realizado y reconciliado en cadena, tras descontar comisiones DEX/protocolo, priority fees, propinas, slippage y cualquier otro coste. No cuentan subida de precio, posición abierta, PnL no realizado, resultados sintéticos ni paper trading.
- LIVE bloqueado y pendiente: hasta demostrar edge neto out-of-sample y en paper con datos reales, validar ejecución y ventas, reconciliar balances/fills, superar auditoría de seguridad y requerir activación manual explícita. Si no hay evidencia suficiente, no se opera.
- Flujo objetivo: Pump.fun / PumpSwap + Solana RPC (lectura) → VPS Rust ingest gateway → normalización + deduplicación + quorum + event log → snapshots/features → strategy tiers + risk supervisor → replay / walk-forward / paper execution + ledger → métricas, alertas y API autenticada → Android. LIVE (bloqueado): execution adapter → quote verificable → wallet signer/policy → RPC/Jito → confirmación → reconciliación on-chain → PnL neto.

## 2. Estructura
- engine/: core Rust compartido. Cargo.toml pumppilot-engine 0.1.0. src/: lib.rs, strategy.rs, strategy_input_builder.rs, strategy_runtime.rs, paper_execution.rs, paper_ledger_client.rs, paper_runtime_daemon.rs (bin/), virtual_lab.rs, adaptive.rs, rugpull.rs, launch_features.rs, market.rs, cost_model.rs, edge_optimizer.rs, event_replay.rs, execution_backend.rs, execution_router.rs, portfolio_allocator.rs, statistics.rs, wallet_graph.rs.
- collector/: ingestión Python de solo lectura + API/ledger. ~70 ficheros. Clave: worker.py, api.py, auth.py, decoder.py, pump_account_decoders.py, pumpfun_curve_quotes.py, pumpfun_net_quote.py, pumpswap_quotes.py, pump_fee_evidence.py, paper_ledger.py, paper_quote_contract.py, candidate_discovery.py, market_observer.py, strategy_research.py, ohlcv_walk_forward.py, turnkey_signer.py, live_order_preflight.py, live_runtime_adapter.py, devnet_* runners, provider_pair.py, backfill.py, migrate.py, schema.sql, migrations/, idl/, tests/ (70 ficheros).
- android/: panel Kotlin/Compose. compileSdk 35, minSdk 26, Java 17, NDK 27.2.12479018 en CI. MainActivity.kt, LocalRuntimePanel.kt, LocalRuntimeService.kt, NativeEngine.kt, PumpTransactionDecoder.kt, SolanaReadOnlyFeed.kt, ProviderEventQuorum.kt, SecureTokenStore.kt, etc.
- deployment/: docker-compose.yml, VPS_DEPLOYMENT.md, TURNKEY_SUBORGANIZATION.md, apply_vps_update.sh, run_p0_localnet_acceptance.sh, devnet-orca/, devnet-pump/, turnkey/policies/, .env.example en HEAD.
- docs/: 40+ documentos. Clave: ARCHITECTURE.md, VPS_RUNTIME_MIGRATION.md, IMPLEMENTATION_BACKLOG.md, ROADMAP_2026-12-03.md, P0_P4_IMPLEMENTATION_TRACE.md, LIVE_EXECUTION_READINESS.md, SECURITY.md, STRATEGY_DECISION_PIPELINE.md, COLLECTOR_RUNTIME.md, PAPER_RUNTIME_OBSERVATION.md, STRATEGY_EDGE_RESEARCH_PLAN.md, WALK_FORWARD_STRATEGY_RESEARCH.md.
- runtime/: no existe en el repo pese a mencionarse como "en migración". Trabajo planificado.
- .github/workflows/: ci.yml, devnet-orca-operation-battery.yml, devnet-turnkey-smoke.yml, devnet-wallet-cycle.yml, historical-walk-forward.yml, live-order-preflight.yml, paper-runtime-observation.yml, real-data-dual-rpc-observation.yml.

## 3. Actividad reciente (8 dic 2026)
Últimos commits en main, autores UEPceo y Cursor Agent:
- 768ddc8 Merge PR #344 — Add the paper VPS recovery runbook.
- 40f92c8 Merge PR #343 — Release a stale-input entry freeze only after inputs recover.
- b78b04a Merge PR #342 — Fail closed when the calibration count cannot be read.
- 4225e5b Merge PR #341 — Clear an integrity latch only after confirmed slot continuity.
- bb7a300 Merge PR #340 — Apply schema migrations before API and collector start.
- a20ec6c Emit live collector fields the Rust strategy gates require (#339) — holder concentration, Token-2022, launch-window, creator history, funding-cluster, sell depth Jupiter 1x/2x/3x/5x.
- c876d3f Treat Jupiter round trips as a measured cost and propagate provider quorum (#338).
Patrón: trabajo muy activo el 8 dic, centrado en robustez fail-closed del paper runtime VPS, no en nuevas estrategias ni en LIVE.

## 4. Issues abiertas — 17
336 Add third Solana RPC provider and failover-safe 2-of-3 event quorum (8 dic)
334 Release blocker: make Android control app connect to a deployed PumpPilot VPS end-to-end (8 dic)
258 Close PAPER runtime end-to-end lifecycle and remaining integration gates (6 dic)
249 P0: recover dual-RPC intake backlog and restore authoritative slot heartbeats (6 dic)
236 LIVE release gate: implement and independently validate isolated Mainnet execution path (5 dic)
235 P0: connect PAPER lifecycle to a real transaction-build and simulation adapter (5 dic)
168 P0–P4 closure tracker: connect Pump quotes, StrategyInput and execution lifecycle (4 dic)
155 Implement validated transaction-built and RPC-simulated PAPER fills (4 dic)
149 Implement real Devnet swap lifecycle through Orca Whirlpools and Turnkey (3 dic)
145 Android control plane: bind app status and stop control to authenticated VPS runtime (3 dic)
144 VPS deployment: connect PumpPilot runtime safely to existing Neon project (3 dic)
143 Research: build auditable out-of-sample evidence from reconciled PAPER outcomes (3 dic)
107 Phone-only Android runtime for safe PAPER and LIVE execution (3 dic)
95 LIVE execution: complete guarded Turnkey transaction lifecycle and remote kill switch (3 dic)
87 PAPER runtime: connect evidence-gated candidate decisions to quote-backed paper fills and exits (3 dic)
84 PumpPilot Devnet wallet-cycle live funding address (3 dic)
43 Define versioned, reconciled Pump swap events before short-interval OHLCV (2 dic)

## 5. PRs abiertos — 4
- #337 (draft) feat(collector): add three-provider Solana 2-of-3 quorum — Alchemy como proveedor C, preservando A=Chainstack y B=Solana Public. Rama feat/solana-three-provider-quorum-2026-12-08. Cierra #336 tras CI verde y revisión final. No LIVE, no firma, no broadcast, no PAPER unfreeze.
- #335 (draft) feat(android): configure VPS API endpoint from the app — setting HTTPS, health check, validación de origen, storage de refresh token namespaced por endpoint. Rama feat/android-runtime-api-endpoint-2026-12-08. Cierra #334.
- #308 Add scheduled evidence-preserving launch checkpoints.
- #76 feat(live): port disarmed runtime and wire route quote evidence — modo PAPER por defecto, --arm rechazado, quotes Jupiter como evidencia parcial no ejecutable.

## 6. Estado por módulo
### Engine Rust
Funciona en CI: core determinista, evaluador de entrada en 7 etapas, PaperBook in-memory con fills parciales, idempotencia, PnL neto, adaptive learner (solo trades cerrados netos, 30 cierres de calibración), portfolio allocator (10 SOL ficticios, máx 5 posiciones, ≤10% por posición), cost model con gate de edge neto, virtual lab, soak sintético.
Límites: soak sintético con PnL negativo documentado (10k: -0,5562 SOL, PF 0,6831, win 45,49%) — es test de ledger, no evidencia de edge.
Daemon paper_runtime_daemon.rs existe, pero no es aún autónomo ni ingiere el feed Pump.fun completo; usa contexto DexScreener sin quote ejecutable. Migración VPS V0–V6 debe desacoplarlo de la API interna y conectar el event pipeline real.

### Collector Python
Funciona: worker dual-RPC persistente (WSS logsSubscribe + slotSubscribe, HTTPS getTransaction a confirmed), raw-first, decoder con IDL pineado, backfill resumable, grafo de wallets en PostgreSQL, market observer DexScreener + Gecko, candidate discovery, shadow outcomes, paper ledger PostgreSQL, API autenticada (JWT 15 min, refresh rotativo 30 días, HMAC interno), preflight fail-closed, rate limiting.
Quotes: Pump bonding-curve brutas size-specific, fee_schedule_complete=false, execution_ready=false. Snapshot Neon 5 dic: 16.653 filas de curve quotes, 6.156 con quorum dual en 24h, 201 fee-complete, 0 execution-ready. PumpSwap: 0 filas de quotes en ese snapshot. Jupiter: quotes de ruta sin taker, informativas, execution_ready=false.
Falta: cobertura autoritativa de bloques / reconciliación de forks, OHLCV validado 5s/15s deshabilitado hasta #43, censo de holders, quote neta size-specific buy+sell con todos los costes.

### StrategyInput y pipeline
Contrato tipado, nada se completa por inferencia. Si un gate crítico falta, está stale o en desacuerdo, la entrada queda bloqueada (WATCH, tamaño cero). En snapshot Neon 5 dic, envelopes Rust más nuevos seguían en Watch, strategy_input_ready=false, 0 de 7 etapas pasadas. El loop candidate queue → StrategyInput → evaluador Rust → decisión PAPER no está cerrado como ciclo automático con datos reales.

### Paper end-to-end — lo que falta (#258, #168, #87, #155)
- No hay PAPER fill model validado basado en transacciones construidas y simuladas.
- No hay exits simulados ejecutados por el daemon.
- No hay evidencia runtime de round trip localnet importado: Neon 5 dic tenía 1.642 observaciones, 1.234 decisiones y 1.240 shadow labels, pero 0 paper_fills, 0 paper_edge_outcomes, 0 paper_trade_scores.
- Pendiente: test real de proceso (matar/reiniciar supervisor/collector), lifecycle persistente de posiciones, pruebas de pérdida diaria/semanal, drawdown, kill switch persistente, medición de estabilidad del stream.
- Walk-forward OOS con datos reales pendiente.

### Android
Funciona: feed Solana solo lectura dual-RPC, decoder, quorum/backfill, memoria cifrada, puente JNI, pairing, Keystore.
Bloqueador (#334, PR #335 draft): APK de CI se compila con https://api-not-configured.invalid porque build.gradle.kts usa ese placeholder y CI no pasa endpoint real. API de Compose en loopback 127.0.0.1:8080 y no hay TLS reverse-proxy en despliegue.

### Despliegue VPS
Stack deployment/docker-compose.yml: postgres:16, migrate (advisory lock, antes de API/collector), api (Python, 127.0.0.1:8080 solo loopback, JWT + HMAC), collector (worker dual-RPC, confirmed), paper-runtime (Rust, reconcilia cada 15s).
Runbook VPS_DEPLOYMENT.md: clonar en /opt/PumpPilot, deployment/.env con permisos 0600, secretos con openssl rand -hex 32, PAPER_ACCOUNT_ID existente, proveedores A=Chainstack / B=solana-public. Actualización con apply_vps_update.sh (main limpio, backup PostgreSQL verificado, verifica migraciones 052–056, LIVE disabled).
Divergencia: base de investigación Neon es una base separada, no replicada al VPS. No mezclar datasets.
Falta: reverse proxy TLS con autenticación/rate limiting, Rust ingest gateway autónomo (V1), soak en staging.

### LIVE, Turnkey y Devnet
No existe path end-to-end LIVE de construcción, firma, broadcast, confirmación ni reconciliación en Mainnet. NETWORK_BROADCAST_IMPLEMENTED y CHAIN_SIGNATURE_IMPLEMENTED siguen en false; router Jupiter Rust es dry-run only.
Turnkey: solo preflight de conectividad y key-match, sin firma en Mainnet. Primitivo aislado Devnet-only sign_devnet_transaction, gated, sin broadcast. Ninguna transacción Devnet ha sido autorizada ni ejecutada.

### Seguridad
Fail-closed en todo. Sin seed phrases, claves privadas ni API keys en APK, repo o logs. Secretos solo en secret manager del VPS / variables protegidas. HMAC interno, JWT móvil separado, pairing con código de un solo uso. LIVE apagado por defecto, sin activación automática tras reinicio.

## 7. Próximos pasos sugeridos, en orden
1. P0 — Cerrar el loop PAPER real (#258, #168, #87, #155, #235): contrato de execution adapter PAPER-only + simulación aislada; SELL de cantidad exacta; cablear BUY → PaperBook → SELL/partial → ledger durable → closed outcome → learner, con kill/restart probado.
2. P0 — StrategyInput completo por campo (#168): inventario por campo y test de contrato que rechace cada campo crítico ausente/stale/mismatch.
3. P0 — Proveedores y cobertura (#336/#337, #249): fusionar PR #337 solo tras CI verde y revisión final, desplegar y verificar quorum real.
4. P0 — PumpSwap quotes y fee-tier (#225): desplegar scheduler independiente y re-comprobar filas frescas de PumpSwap.
5. P1 — Walk-forward OOS real (#143, #258): dataset temporal, splits sin leakage, costes completos, baseline conservador.
6. P1 — Android end-to-end (#334/#335, #145): fusionar PR #335 tras CI, añadir TLS reverse proxy + WSS, probar APK contra VPS real.
7. P2 — Devnet lifecycle (#149, #95, #236): solo tras P0–P1, test Devnet explícitamente aprobado con wallet desechable.
8. P2 — LIVE: solo tras todo lo anterior + auditoría de seguridad independiente + aprobación manual explícita.

## 8. Mapa de accesos para trabajar directamente
Basado solo en lo leído en el repo. No se piden ni se guardan secretos, claves ni tokens. Ningún valor real aparece aquí.

- GitHub lectura: ya verificado como UEPceo + GitHub App instalada.
- GitHub escritura / PRs: permiso de escritura en el repo para la App de Muse y/o UEPceo como owner. El conector expone create_branch, create_or_update_file, push_files, create_pull_request, merge_pull_request, pero cada escritura pide aprobación nueva. No está verificado qué permisos exactos tiene la App ni si hay branch protection en main. Verificar en GitHub → Settings → Applications → Muse GitHub App → permisos (contents:write, pull_requests:write) y repos seleccionados; y Settings → Branches → protección de main. Muse no debe fusionar sin aprobación explícita por PR.
- Git local / clon: copia en ~/workspace/PumpPilot (desactualizada). Para push por git haría falta credencial SSH/HTTPS del owner. Preferir flujo MCP / PR con aprobación.
- VPS host y SSH: host/IP, usuario SSH (no root para operación diaria), acceso a /opt/PumpPilot, Docker Engine + Compose v2, backups en /var/backups/pumppilot/. El repo no contiene host, IP, usuario ni claves. El owner crea un usuario SSH dedicado por su canal seguro habitual, con clave pública, sin contraseña en chat.
- VPS Docker / Compose: pertenencia al grupo docker o sudo acotado, lectura de deployment/.env (0600).
- PostgreSQL VPS local: base local pumppilot del Compose (usuario pumppilot, sin puerto publicado). Acceso vía DATABASE_URL del VPS o psql vía docker compose exec desde el VPS.
- PostgreSQL Neon (investigación): cadena PUMPPILOT_RESEARCH_DATABASE_URL como GitHub Actions secret, y/o acceso de lectura al proyecto Neon. Base separada de la del VPS, no replicada.
- Proveedores Solana RPC A y B: A=Chainstack, B=Solana Public / PublicNode. Endpoints HTTPS + WSS, IDs estables chainstack / solana-public. El owner crea las cuentas y los pone en deployment/.env y en GitHub Secrets.
- Proveedor C Alchemy: solo tras merge de #337.
- Proveedores Devnet: dos endpoints HTTPS Devnet independientes, nunca RPC Mainnet ni wallet con fondos reales.
- Turnkey Devnet: sub-organización PumpPilot-Devnet-Execution, wallet Solana dedicada, usuario de servicio non-root API-only, API key pair, políticas deny_all_signing.json y deny_all_exports.json. El owner lo crea en el dashboard de Turnkey e inyecta valores por secret manager del VPS y GitHub Secrets. Nunca importar frases de recuperación ni exportar claves.
- Turnkey Mainnet / LIVE: no existe path Mainnet. No conceder nada hasta completar P0–P1, auditoría y aprobación manual explícita.
- Jupiter / Pump.fun / Gecko / Tatum (solo lectura): API keys de solo lectura, sin firma ni taker en Jupiter.
- Secretos VPS: deployment/.env (copia de deployment/.env.example): POSTGRES_PASSWORD, PUMPPILOT_JWT_SECRET, PUMPPILOT_INTERNAL_PAPER_SECRET (cada uno openssl rand -hex 32, independientes), PAPER_ACCOUNT_ID, SOLANA_PROVIDER_*, etc. Secret manager del VPS, fichero 0600, nunca commitear el .env poblado.
- Secretos collector local: .env desde .env.collector.example: DATABASE_URL, proveedores A/B, JWT, INTERNAL_PAPER_SECRET, PUMPFUN_API_KEY, JUPITER_API_KEY, Turnkey Devnet, etc.
- GitHub Actions secrets: PUMPPILOT_RESEARCH_DATABASE_URL, SOLANA_PROVIDER_A/B_HTTP/WS/BEARER_TOKEN, TURNKEY_*, JUPITER_API_KEY, TATUM_API_KEY, PUMPPILOT_LIVE_ALLOWED_PROGRAM_IDS, DEVNET_RPC_URL.
- Android / Play: Android SDK 35, NDK 27.2.12479018, Java 17, Gradle 8.9, Rust targets Android (CI ya lo hace). Para release: keystore y acceso a Google Play Console — nada de esto está en el repo. Endpoint real PUMPPILOT_API_URL / PUMPPILOT_WS_URL (hoy placeholder .invalid en main; PR #335 lo hace configurable).
- Acceso que NO hace falta / no conceder: claves privadas de Turnkey, seed phrases, claves de la wallet personal, contraseña de GitHub, tokens personales en chat, acceso root del VPS, ni acceso a la cuenta bancaria / fondos Mainnet.

Resumen accesos: GitHub lectura verificada; escritura/PRs pendiente de verificar permisos de la App y branch protection de main. VPS, PostgreSQL, RPC, Turnkey, Play y todos los secretos: no están en el repo y no los tengo; el owner debe concederlos por los canales seguros indicados, nunca pegando valores en chat.
