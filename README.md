# PumpPilot — Rust VPS runtime + Android control app

PumpPilot evoluciona hacia una arquitectura **VPS-first**: el motor y el runtime continuo se ejecutan como proceso Rust en Linux; Android queda como consola de control, configuración, alertas y supervisión. El mismo core Rust puede compilarse como biblioteca JNI para análisis local, pero el teléfono no es el host competitivo de trading.

## Objetivo principal: generar beneficios netos

La meta final es generar beneficios netos verificables. **El primer hito de producto es cerrar la primera operación LIVE con beneficio neto realizado y reconciliado en cadena**, después de descontar comisiones DEX/protocolo, priority fees, propinas, slippage y cualquier otro coste. No cuenta una subida de precio, una posición abierta, PnL no realizado, resultados sintéticos ni paper trading.

Este hito sigue pendiente: no es una promesa de rentabilidad. LIVE permanecerá bloqueado hasta demostrar edge neto out-of-sample y en paper con datos reales, validar ejecución y ventas, reconciliar balances/fills, superar auditoría de seguridad y requerir activación manual explícita. Si no hay evidencia suficiente, no se opera.

## Arquitectura

- `engine/`: core Rust compartido, estrategias, replay, riesgo, paper ledger y binarios Linux/Android.
- `runtime/` (en migración): supervisor VPS, ingestión de datos, persistencia, health checks, métricas y API autenticada para la app.
- `android/`: panel de control; no debe ser necesario mantener la app abierta para que el runtime VPS procese el mercado.
- `collector/`: herramientas Python de investigación/ingestión que se irán sustituyendo o aislando tras validar equivalencia con Rust.
- Datos externos: Pump.fun/PumpSwap y Solana RPC en lectura. Cualquier firma y broadcast pertenecerán a un módulo de ejecución separado y explícitamente autorizado.
- Despliegue: Linux x86_64/arm64, systemd o contenedor, usuario sin privilegios, secretos inyectados en runtime y almacenamiento persistente.

El repositorio ya contiene un daemon paper Linux y un Dockerfile de referencia. El daemon actual **no es aún un runtime autónomo de mercado**: requiere `PUMPPILOT_INTERNAL_API_URL` y un secreto interno, reconcilia el ledger mediante esa API y consulta contexto de mercado sin cotización ejecutable. La migración debe eliminar esa dependencia como requisito del motor, no ocultarla tras otro servicio.

## Estado actual y límites

La rama de trabajo añade feed Solana Android de solo lectura, decoder Pump/PumpSwap, quorum/backfill, memoria portátil cifrada y un puente JNI inicial. Esas piezas no equivalen a un pipeline de trading completo. Faltan integración del feed con snapshots normalizados, ingestión/almacenamiento VPS autónomos, backtest walk-forward sobre datos reales, paper end-to-end con fills/costes realistas, API segura de control y pruebas de despliegue. Turnkey Android/VPS y firma siguen fuera del alcance LIVE.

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
