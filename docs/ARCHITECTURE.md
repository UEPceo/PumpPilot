# Arquitectura objetivo — VPS-first con Android como consola

## Decisión aprobada

El runtime principal de PumpPilot se ejecutará en un VPS Linux persistente. Android será el cliente de control y monitorización, no el scheduler ni el motor que deba reaccionar a cada evento. El core de estrategia y riesgo seguirá en Rust y podrá compilarse también para Android/JNI para diagnóstico y paridad.

```
Pump.fun / PumpSwap + Solana RPC (lectura)
       -> VPS Rust ingest gateway
       -> normalización + deduplicación + quorum + event log
       -> snapshots de mercado / features temporales
       -> Rust strategy tiers + risk supervisor
       -> replay / walk-forward / paper execution + ledger
       -> métricas, alertas y API autenticada
       -> Android control app

LIVE (bloqueado):
Rust execution adapter -> quote verificable -> wallet signer/policy -> RPC/Jito
                       -> confirmación -> reconciliación on-chain -> PnL neto
```

## Componentes y responsabilidades

- **VPS runtime:** proceso Rust 24/7, ingestión concurrente, backpressure, reloj monotónico, health checks, persistencia y recuperación.
- **Core Rust:** features, estrategias, evaluación, sizing, exits, risk limits y replay. Sin secretos de wallet ni lógica de UI.
- **Data plane:** RPC/WebSocket independientes, Pump.fun/PumpSwap, transacciones confirmadas, swaps/quotes y OHLCV con timestamp/provenance. Cada fuente tiene límites, lag y health explícitos.
- **Storage:** event log append-only, snapshots, ticks/trades, decisiones, órdenes paper, fills, posiciones y resultados. Retención y backup definidos. Nunca usar datos incompletos como evidencia positiva.
- **Paper execution:** simular latencia, profundidad, impacto, slippage, fees, priority fees, tips, fallos, fills parciales y transacciones no vendibles. Marcar estimaciones frente a costes observados.
- **Android:** estado del daemon, métricas, configuración validada, alertas, pausa global y kill switch autenticados. Si se pierde conexión, el VPS conserva políticas fail-safe; no se presupone que el móvil esté online.
- **Execution boundary:** módulo separado del feed de solo lectura. La wallet operativa, policies, firma, broadcast y reconciliación requieren revisión independiente y autorización explícita.

## Estado real del repositorio

Hay un `paper_runtime_daemon` y `Dockerfile.paper-runtime` en la base. El daemon restaura/reconcilia un PaperBook mediante la API interna, consulta contexto y OHLCV, y mantiene el ciclo PAPER. La ingestión y la decisión todavía dependen de varios adaptadores Python/API; no debe describirse como un motor autónomo de ejecución.

La ruta de quotes Pump/PumpSwap/Jupiter sigue separada de la autorización de entradas. `collector/execution_readiness.py` valida evidencia neta completa, pero no la produce. El gate requiere ambos legs simulados, fee schedule y Token-2022 verificables, ATA canónica, blockhash fresco, dual-RPC, fees reconciliadas y continuidad exacta del lote BUY→SELL. El fixture local Pump/PumpSwap ejecuta transacciones solo en un validador loopback con una wallet efímera; falta demostrar aceptación operativa en el VPS. Jupiter tiene preflight de orden unsigned y verificación dual-RPC de ALTs, pero aún no tiene clonación genérica de todos los programas/cuentas de ruta ni un BUY→SELL secuencial sobre el mismo estado local.

Por tanto, el PAPER supervisor no debe recibir `execution_ready=true` a partir de quotes indicativas, simulación solo de BUY o resultados de un venue distinto. La conexión del contrato neto al StrategyInput y al supervisor PAPER permanece bloqueada hasta que existan productores por venue y pruebas de aceptación. LIVE signing/broadcast permanece deshabilitado.

La rama Android M2c aporta quorum/backfill y JNI inicial, pero el feed Android no se convierte automáticamente en ingestión VPS. Se debe extraer el decoder y los contratos de eventos a Rust/shared fixtures, y verificar paridad.

## Modos de estrategia

1. **Conservador:** baseline actual, sin relajar gates silenciosamente.
2. **Temprano selectivo:** investigación/paper separado, umbrales calibrables y tamaño virtual reducido; límites de exposición, pérdida y duración más estrictos. No puede abrir LIVE.
3. **Graduación/migración:** observar Pump.fun → PumpSwap/Raydium como régimen separado; no asumir que la liquidez o los costes son equivalentes.

Cada decisión registra versión de estrategia, parámetros, datos de entrada, timestamps, razones de aceptación/rechazo y costes esperados/realizados. Los resultados se evalúan fuera de muestra; nada de optimización sobre el test final.

## Fases de aceptación

- V0: empaquetado Linux, systemd/container, health endpoint, logs estructurados, shutdown/restart y persistencia.
- V1: ingestión real Pump.fun/PumpSwap + RPC quorum + event log duradero; medir lag y pérdida.
- V2: normalización de holders, flujos, creator/dev, bundles, liquidez ejecutable y wallet graph con procedencia y ventanas temporales.
- V3: replay walk-forward sobre dataset real sin leakage, con métricas y costes.
- V4: paper live end-to-end con órdenes/fills simulados, exits y reconciliación.
- V5: Android control plane autenticado, alertas, pausa y kill switch.
- V6: revisión de seguridad y ejecución LIVE limitada; requiere autorización explícita y pruebas de compra/venta con importes mínimos.

## Reglas operativas

- Live desarmado por defecto; reinicio del VPS no reactiva órdenes.
- Kill switch global y límites diarios/semanales persistidos.
- Si feed, quorum, reloj, storage, quote o reconciliación se degradan: congelar entradas y aplicar política de salida segura definida; no improvisar ventas sin quote.
- Medir latencia p50/p95/p99 desde evento de origen hasta decisión, quote, envío y confirmación.
- No afirmar rentabilidad, baja latencia ni cobertura de datos sin mediciones.
- Secretos solo en secret manager/entorno protegido del VPS; nunca en Git, APK o logs.


## Auditoría de estado — 4 diciembre 2026

El workflow CI de main (run 1023, commit base de los PR recientes) y el head del PR #76 (run 1045) terminaron con los seis jobs verdes. Esto acredita compilación y suites automatizadas, no ejecución de mercado end-to-end.

El collector dispone de ingestión dual-RPC, persistencia raw-first, decodificación conservadora Pump/PumpSwap, procedencia por proveedor, grafo y stream autenticado. La cobertura completa de cadena, fork/reorg reconciliation y la independencia/garantías operativas de dos proveedores siguen pendientes de staging. El contexto DEX y el flujo observado no sustituyen reservas on-chain ni profundidad de salida.

El contrato StrategyInput debe tratar cada componente como evidencia tipada con `status`, `source`, `observed_at`, datos y motivo de ausencia. Snapshot, grafo/quorum, launch/creator, holders/autoridades/rugpull, OHLCV, quote/costes, riesgo de cuenta y cohorte no se pueden completar por inferencia ni defaults. Si cualquier gate crítico está ausente, stale, mezclado o en desacuerdo, la entrada queda bloqueada.

La integración Jupiter del PR #76 produce actualmente quotes de ruta sin taker. Son cotizaciones informativas, no transacciones construidas, simuladas ni fills. Fees de red, transfer fees, rent/ATA y landing pueden seguir incompletos; `execution_ready=false` debe permanecer así. La quote de bonding curve es también estimación bruta, no profundidad ejecutable.

PAPER recovery/reconciliation tiene primitives y pruebas de API/DB: restauración estricta, reconstrucción contra fills, idempotency keys, learner history y freeze ante divergencia. CI no demuestra todavía crash/restart del proceso completo bajo concurrencia y pérdida de respuesta. El daemon VPS aún depende de API interna para contexto/ledger y no es una ingestión Rust autónoma del stream. La ejecución de exits/partial fills y la reconciliación de posiciones deben validarse como ciclo persistente real.

Los soak 10k/50k/100k y el virtual lab son sintéticos. Miden determinismo y lifecycle in-memory, no edge ni rendimiento de mercado. La promoción requiere replay histórico temporal, costes completos, tokens fallidos/no vendibles y métricas netas fuera de muestra.

**Modo permitido:** PAPER/dry-run. No firmantes, fondos, transacciones ni broadcast mainnet. LIVE permanece bloqueado hasta prueba independiente de compra/venta, simulación, confirmación, reconciliación on-chain, auditoría de seguridad y autorización manual explícita.
