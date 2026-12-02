# PumpPilot — Android nativo

PumpPilot se desarrolla como aplicación **Android nativa (Kotlin + Jetpack Compose)** con un motor de análisis independiente en Rust. No es una PWA ni requiere una web.

## Arquitectura
- `android/`: panel y control nativo; no mantiene el feed permanente.
- `engine/`: filtros de riesgo, wallet graph, replay y motor de laboratorio.
- `collector/`: contratos y esquemas de persistencia del futuro worker persistente.
- El colector deberá ejecutarse en cómputo persistente dedicado, no dentro de Android ni en funciones serverless efímeras.
- Proveedores y RPC redundantes; secretos exclusivamente en servidor.
- Paper trading exclusivamente. No hay firma de transacciones ni custodia de claves.

## Laboratorio sin móvil
Ejecuta el laboratorio virtual desde cualquier entorno con Rust:
```bash
cd engine
cargo test --locked
cargo run --locked --bin virtual_lab -- --repeat 3
```
El runner ejecuta 14 escenarios sintéticos contra el mismo evaluador rugpull del motor. No requiere móvil, wallet, fondos, RPC ni conexión de mercado. Un resultado satisfactorio valida las reglas para esos escenarios, no el comportamiento de feeds reales ni la rentabilidad.

## CI
GitHub Actions ejecuta en paralelo pruebas Rust, laboratorio headless y pruebas/compilación Android. Los informes del laboratorio y APK debug se publican como artefactos de CI. Los runs obsoletos de un mismo PR/ref se cancelan para evitar colas innecesarias.

## Requisitos
JDK 17, Android SDK 35, Gradle 8.9 compatible con AGP 8.7.3 y Rust stable.
```bash
cd android && gradle --no-daemon testDebugUnitTest assembleDebug
```
El endpoint se configura con `PUMPPILOT_WS_URL`; el valor predeterminado apunta a un dominio reservado inválido y no conecta.

## Seguridad y gates
Fail-closed ante datos críticos desconocidos, feeds obsoletos, autoridades activas, salida no verificable o límites excedidos. Nunca introducir seed phrases ni claves privadas. No usar con fondos reales. Consultar `docs/SECURITY.md`, `docs/ARCHITECTURE.md`, `docs/TRADING_PLAYBOOK.md`, `docs/TEST_PLAN.md` y `docs/IMPLEMENTATION_BACKLOG.md`.

Una decisión local rápida no equivale a ejecución end-to-end en microsegundos. Ningún score garantiza rentabilidad ni capacidad de venta.


## Persistent Solana collector (staging/research only)
The separate Python worker in `collector/` subscribes to Pump and PumpSwap logs from two independent Solana RPC providers, persists raw notifications before decoding, fetches confirmed transactions, and resolves supported instructions against pinned official IDL snapshots. It writes decoded wallet/token relationships and evidence to PostgreSQL. It does not sign transactions or submit trades.

Setup:
```bash
cp .env.collector.example .env
# Configure PostgreSQL and two independent WSS/HTTPS provider pairs.
docker compose -f docker-compose.collector.yml up --build -d
```
Migrations run at container startup. Never commit `.env` or provider credentials. This observer is not yet a production-ready trading feed: fork reconciliation, authoritative slot coverage, balance deltas, sell quotes and paper execution remain separate release gates.


## Authenticated graph API and lab relay
The optional API process is bound to localhost port 8080 by Compose and should sit behind a TLS reverse proxy. It provides scoped device pairing, read-only one-hop graph queries with evidence, and a consented WSS lab event relay. Generate a server-only `PUMPPILOT_JWT_SECRET` (at least 32 random bytes); never place it in the Android app.

Issue a one-time pairing code:
```bash
docker compose -f docker-compose.collector.yml run --rm collector \
  python -m collector.pairing_admin issue --scopes graph:read,lab:read,lab:write --ttl-minutes 10
```
The pairing code is single-use. Access tokens expire after 15 minutes; refresh tokens rotate and have a 30-day absolute expiry. The Android pairing/token/graph/WSS client integration is still pending. ChatGPT cannot autonomously attach to the app's websocket.


Android pairing, Keystore token storage, graph query/stream and explicit-consent lab relay setup: see [`docs/ANDROID_CLIENT.md`](docs/ANDROID_CLIENT.md).


Balance delta ledger semantics and limitations: see [`docs/BALANCE_ACCOUNTING.md`](docs/BALANCE_ACCOUNTING.md).


## Continuous strategy supervision and candidate preselection

Collector now starts a 30-second strategy-quality monitor and a 10-second autonomous candidate discovery loop. The monitor writes reports from reconciled closed paper trades, keeps shadow price-path warnings separate, reduces new paper entry size when degraded, and freezes new entries when critical. Candidate discovery persists a ranked, evidence-aware queue; it cannot authorize entries while the complete Rust StrategyInput adapter is unavailable.

Apply migrations in order through `029`. Android hides the synthetic lab from normal navigation and includes an expandable brain telemetry/chat panel. Configure the optional server-side OpenAI-compatible assistant endpoint with `PUMPPILOT_ASSISTANT_API_URL`, `PUMPPILOT_ASSISTANT_API_KEY` and `PUMPPILOT_ASSISTANT_MODEL`. Pair devices with `assistant:chat` and `strategy:read` scopes to use these features.


## Official pump.fun read-only integration

Collector can poll the official pump.fun Developer API portfolio summary for verified mainnet wallet links. Configure PUMPFUN_API_KEY server-side and PUMPFUN_READ_POLL_SECONDS (default 60). The key is never included in Android builds. This is supplementary portfolio/social context only; live market data continues to come from dual-provider Solana RPC and reconciled chain observations. See docs/WALLET_INTEGRATION_PLAN.md.


## Turnkey bot wallet preparation

PumpPilot has a separate Turnkey signer connectivity preflight for a dedicated bot wallet. Configure the `TURNKEY_*` secrets only in the collector API server environment. The personal wallet remains separate. Current integration checks provider connectivity and public-key/resource matching only; it does not sign or broadcast transactions. Live execution remains disabled. See `docs/WALLET_INTEGRATION_PLAN.md` for account setup and release gates.
