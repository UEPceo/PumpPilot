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

Hay un `paper_runtime_daemon` y `Dockerfile.paper-runtime` en la base. El daemon actual restaura/reconcilia un PaperBook mediante `PUMPPILOT_INTERNAL_API_URL` + `PUMPPILOT_INTERNAL_PAPER_SECRET`, consulta contexto y OHLCV de mercado a través de ese backend, y persiste directivas allí. No es aún autónomo ni ingiere el feed Pump.fun completo; usa contexto DexScreener sin quote ejecutable. Se conserva como implementación de referencia, pero la migración VPS debe desacoplar el motor de esa API y conectar el event pipeline real.

La rama Android M2c aporta quorum/backfill y JNI inicial, pero el feed Android no se convierte automáticamente en ingestión VPS. Se debe extraer el decoder y los contratos de eventos a Rust/shared fixtures, y verificar paridad.

## PAPER localnet: intención separada y rutas tipadas

C9 (#418/#419) implementa la cola `paper_localnet_candidate_intents`: una observación de estrategia puede crear una intención de simulación sin crear antes una fila `paper_decisions`, un fill o una posición. El worker opt-in reclama la intención con `SKIP LOCKED`, crea un ledger exclusivo por UUID con `--fresh`, y el importer Rust solo registra fills/outcome tras journal BUY→SELL finalizado y reconciliado.

C13 (#425, merge `6b29c68`) amplía el contrato a `route_venue=pump` además de `pumpswap`. La dirección es tipada: Pump usa `bonding_curve_address` y PumpSwap usa `pool_address`; el fingerprint incluye venue, dirección, slot, notional y cantidades. El daemon Rust construye el assessment Pump solo con decisión de entrada, quorum y fee schedule completos, y conserva `execution_ready=false` y `chain_costs.complete=false`.

Antes de clonar Pump curve, el manifiesto compara en dos RPC HTTPS independientes el owner y estado de mint, bonding curve, WSOL, global, fee config, event authority y vault ATAs, además de slots alineados. La primera versión de esta ruta localnet admite solo SPL clásico; Token-2022 sigue bloqueado. Las transacciones se envían únicamente a validator loopback.

La migración 073 y la aceptación localnet en VPS siguen pendientes. El worker permanece desactivado por defecto. El éxito localnet solo puede producir `paper_simulation_ready` después de reconciliar el journal; nunca crea Mainnet `execution_ready`, no firma ni emite transacciones Mainnet y no habilita LIVE.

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

El runtime Mainnet incluye el gate C12.0 de PR #427 (`a0b1e6f`):
antes de solicitar Turnkey, simula el mensaje unsigned exacto en ambos RPC,
valida genesis Mainnet y slot delta ≤2, y registra hash/slots/compute units.
PR #429 (`af2323b`) liga el preflight al SHA-256 de los bytes serializados.
PR #430 (`503fb13`) captura snapshots/deltas observados de cuentas Pump y
PumpSwap; PR #431 (`1badcc6`) añade mint/decimals/ATA y snapshots de cuentas
Jupiter. Si el pre-snapshot y el simulated-post no comparten slot,
`exact_delta_ready=false`. La simulación del mensaje firmado se conserva
antes del gate de broadcast.

Estos artefactos son evidencia por leg, no round-trip stateful ni prueba de
fees completas. Falta la allowlist semántica de cuentas/instrucciones,
Token-2022 transfer fees, ATA/rent/network/Jito exactos, SELL sobre estado
post-BUY, digest continuo y reconciliación final. Ningún productor llama aún
a `assess_execution_readiness()`; no se marca `execution_ready`.

**Modo permitido:** PAPER/dry-run. No firmantes, fondos, transacciones ni broadcast mainnet. LIVE permanece bloqueado hasta prueba independiente de compra/venta, simulación, confirmación, reconciliación on-chain, auditoría de seguridad y autorización manual explícita.
