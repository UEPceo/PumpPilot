# PumpPilot — Rust VPS runtime + Android control app

PumpPilot evoluciona hacia una arquitectura **VPS-first**: el motor y el runtime continuo se ejecutan como proceso Rust en Linux; Android queda como consola de control, configuración, alertas y supervisión. El mismo core Rust puede compilarse como biblioteca JNI para análisis local, pero el teléfono no es el host competitivo de trading.

## Objetivo principal: generar beneficios netos

La meta final es generar beneficios netos verificables. **El primer hito de producto es cerrar la primera operación LIVE con beneficio neto realizado y reconciliado en cadena**, después de descontar comisiones DEX/protocolo, priority fees, propinas, slippage y cualquier otro coste. No cuenta una subida de precio, una posición abierta, PnL no realizado, resultados sintéticos ni paper trading.

Este hito sigue pendiente: no es una promesa de rentabilidad. LIVE permanecerá bloqueado hasta demostrar edge neto out-of-sample y en paper con datos reales, validar ejecución y ventas, reconciliar balances/fills, superar auditoría de seguridad y requerir activación manual explícita. Si no hay evidencia suficiente, no se opera.

## Arquitectura

- `engine/`: core Rust compartido, estrategias, replay, riesgo, paper ledger y binarios Linux/Android.
- `runtime/` (en migración): supervisor VPS, ingestión de datos, persistencia, health checks, métricas y API autenticada para la app.
- `android/`: panel de control; no debe ser necesario mantener la app abierta para que el runtime VPS procese el mercado.
- `collector/`: ingestión read-only Python existente (dual Solana RPC) y API/ledger de investigación; se mantendrá hasta portar y validar equivalencia de capacidades en Rust.
- Datos externos: Pump.fun/PumpSwap y Solana RPC en lectura. Cualquier firma y broadcast pertenecerán a un módulo de ejecución separado y explícitamente autorizado.
- Despliegue inicial: Docker Compose en Linux, PostgreSQL persistente, servicios sin privilegios y API publicada solo en loopback.

El primer stack VPS está en [deployment/docker-compose.yml](deployment/docker-compose.yml) y el [runbook](deployment/VPS_DEPLOYMENT.md). El daemon Rust paper actual todavía consume ledger y contexto de mercado a través de la API interna; no ingiere directamente el stream Pump.fun ni ejecuta swaps. El despliegue no debe confundirse con un bot autónomo terminado.

## Estado actual y límites

La rama de trabajo añade feed Solana Android de solo lectura, decoder Pump/PumpSwap, quorum/backfill, memoria portátil cifrada y un puente JNI inicial. La infraestructura VPS ahora incluye compose para Postgres, migraciones, API, collector dual-RPC y paper supervisor. Faltan conectar eventos normalizados del collector con decisiones/entradas paper end-to-end, desacoplar el ledger del backend interno, validar walk-forward con dataset real y añadir API segura de control para Android. Turnkey signing, quote ejecutable y broadcast siguen bloqueados para LIVE.

## Validación de edge

Publicar por estrategia y tier: número de operaciones, expectancy neta, profit factor, Sharpe/Sortino, max drawdown, win rate, duración, MAE/MFE, comisiones, priority fees, tip Jito, slippage y rechazos/fills parciales. Separar train/validation/test temporal, evitar leakage y survivorship bias, incluir launches fallidos y tokens no vendibles. Comparar baseline conservador con tier temprano de tamaño reducido. Ningún tier se habilita por un score sintético.

## Seguridad

Feed Pump.fun y RPC de mercado son solo lectura. El ejecutor de wallet es un límite de confianza separado. No guardar seed phrases, claves privadas ni API keys privadas en APK, repositorio o logs. Secrets solo mediante gestor del VPS/variables protegidas. Live apagado por defecto, sin activación automática tras reinicio, con límites diarios, kill switch y reconciliación on-chain. No confundir disponibilidad del VPS con garantía de rentabilidad.

## Laboratorio

```bash
cd engine
cargo test --locked
cargo run --locked --bin virtual_lab -- --repeat 3
```

El laboratorio sintético valida reglas deterministas, no demuestra edge. Ver [VPS_RUNTIME_MIGRATION.md](docs/VPS_RUNTIME_MIGRATION.md) y [ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Pump.fun live curve observations

The collector reads Pump bonding-curve account state directly from two independent Solana HTTPS RPC providers at `confirmed` commitment, derives the documented `bonding-curve` PDA, checks provider agreement, and stores size-specific **gross** buy/sell curve estimates. The internal market-context and candidate-queue APIs pass this evidence to the Rust paper supervisor, which stores it with its WATCH observations.

This is not a call to an undocumented Pump.fun website endpoint. Pump.fun's official developer API is a read API for profiles, graph, content, leaderboards and public wallet positions; it does not document a market-quote route. The quote observer therefore uses Pump's published on-chain account layout and Solana RPC. It currently supports SOL-quoted, non-graduated bonding curves only. Graduated PumpSwap pools and non-SOL quote mints remain unavailable.

**Important:** these are gross constant-product estimates, not executable quotes. Protocol/creator dynamic fees, Token-2022 transfer fees, ATA/rent, priority fees, tips and actual transaction simulation are not included. The records explicitly set `fee_schedule_complete=false` and `execution_ready=false`. The paper supervisor stores them as evidence but cannot turn them into entries or fills. Full fee-tier decoding, PumpSwap pool quote support, exact size-specific net quotes, StrategyInput construction and the complete paper entry/exit loop remain mandatory before the executor can open paper positions.
