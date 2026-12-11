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

La infraestructura del repo incluye collector dual-RPC, observaciones estratégicas y una cola de intenciones localnet separada de fills. C9 (#418/#419) desacopla intención de simulación y ledger por intención; C13 (#425) añade Pump bonding-curve como venue tipado en API/Rust/worker/runner, con verificación dual-RPC de curva, global, fee config y vault ATAs. La migración 073 y la aceptación controlada siguen pendientes en VPS; el worker localnet continúa desactivado por defecto. Siguen pendientes los productores de evidencia transaccional Mainnet de C12, el walk-forward OOS con datos reales y la validación del ciclo operativo completo. Turnkey signing, broadcast y LIVE siguen bloqueados.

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

## Pump.fun curve quotes y PAPER localnet

El collector obtiene estado de bonding curve desde dos RPC Solana independientes, deriva la PDA y calcula cotizaciones netas de tamaño específico cuando la evidencia de fees está completa. El modelo incluye fees dinámicas de protocolo/creator y transfer fees Token-2022 cuando están disponibles. Los costes de cadena que aún no se observan —network fee de la transacción, ATA/rent y Jito tip— permanecen explícitamente incompletos; por tanto, el PnL all-in no se inventa y `execution_ready=false`.

La cola de intenciones localnet ahora admite PumpSwap y Pump curve como venues distintos. Para Pump curve, el manifiesto comprueba en dos RPC la identidad/estado de mint, bonding curve, WSOL, global, fee config, event authority y vault ATAs; exige SPL clásico y slots alineados. El worker usa un ledger nuevo por intención y ejecuta BUY→SELL solo contra validator loopback. La evidencia localnet solo puede alimentar PAPER después de reconciliar el journal; nunca equivale a ejecución Mainnet.

PR #425 está fusionada en main (merge `6b29c68`, CI 7/7). La migración 073, junto con la 072 de C9, y la aceptación controlada en VPS siguen pendientes. El worker continúa desactivado por defecto y no se ha desplegado esta ruta.

