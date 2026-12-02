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
