# P0 — Mainnet Shadow y ruta de ingestión de baja latencia

Estado: prioridad de ingeniería aprobada; implementación por etapas. Este documento no habilita firmas, broadcast ni cambios de cuentas en VPS.

## Decisión de prioridad

Congelar nuevas funcionalidades de Android/Kotlin/JNI y nuevas funcionalidades Localnet. Mantener el código y los artefactos existentes, pero no invertir ciclos en ampliarlos hasta disponer de telemetría y evidencia Shadow Mainnet. Este freeze de desarrollo no implica apagar servicios ya desplegados ni alterar cuentas: cualquier cambio operativo requiere una orden de despliegue separada.

Orden de trabajo:

1. Medir el camino actual Yellowstone → raw durable → decode/quorum → evidencia → Rust.
2. Construir un fast lane Rust Yellowstone de solo lectura, con señales provisionales no autorizantes.
3. Mantener una vía independiente de corroboración dual-provider y quotes frescos; sólo la evidencia completa puede pasar a evaluación PAPER/Shadow.
4. Implementar Shadow Mainnet: transacción exacta no firmada/no emitida, simulación RPC en contexto observado, registro de resultado y costes observables; sin crear fills como si fueran landed.
5. Conectar costes all-in y reconciliación de intentos; sólo después evaluar promoción a ejecución real.

## Auditoría del camino actual

- PublicNode Yellowstone ya existe, pero el consumidor está en `collector/publicnode_yellowstone.py` / `collector/worker.py`, implementado en Python.
- La suscripción usa commitment `confirmed`, filtra por programas y persiste primero en `collector_raw_notifications`.
- El worker hidrata/corroborar la firma con transacciones RPC de ambos proveedores, decodifica y persiste eventos antes de que estén disponibles para la API.
- Rust construye StrategyInput desde el envelope HMAC de la API. El cliente de ledger es síncrono y la supervisión usa `PAPER_RECONCILE_INTERVAL_SECONDS` (default 15 s, rango actual 5–300 s).
- Por tanto, el supuesto cuello de botella no es sólo “400–800 ms de API”: el ciclo de consulta de Rust puede añadir segundos. No se debe cambiar a ciegas el intervalo global de reconciliación, porque también ejecuta recuperación, snapshot y actualización del learner.
- El Yellowstone stream actual es una sola fuente (PublicNode); no puede sustituir la corroboración independiente A/B ni autorizar por sí solo una entrada.

## Fase 0 — Baseline de latencia

El collector añade muestras acotadas (máximo 2.048 por ventana) de:
- Yellowstone receive → raw persist + enqueue.
- Duración acumulada de persistencia raw.
- Despacho a la cola de decode.
- Espera dentro de la cola antes de que un decode worker recoja el evento.
- Hydration/corroboración RPC A/B.
- Duración total de decode + persistencia de eventos.

Se publican p50/p95/max por ventana, junto con profundidad/capacidad de cola. No se conservan firmas ni payloads en las métricas. El siguiente incremento debe instrumentar:
- commit de evento → API evidence envelope;
- Rust candidate fetch → inicio/fin de evaluación y decisión;
- antigüedad del slot, edad del quote y slots de diferencia.

Todos los tiempos deben usar reloj monotónico para duraciones y UTC/slot para correlación; no restar relojes de hosts distintos sin medir skew. El criterio inicial es tener p50/p95/p99 por etapa y por proveedor durante una muestra sostenida de 24 h.

## Fase 1 — Fast lane Yellowstone en Rust

- Crear un proceso Rust independiente con Tokio/Tonic y protobuf Yellowstone fijado a una versión/hash de upstream. No introducir ShredStream en paralelo en el primer incremento.
- Suscribirse a transacciones Pump.fun y PumpSwap relevantes; incluir ALT-loaded account keys al verificar identidad de programa y conservar bytes/hash originales.
- Registrar `received_at_monotonic`, slot, signature, provider, commitment, protobuf bytes, decode duration y reconnect/lag counters.
- La primera señal es provisional y read-only. Puede iniciar prefetch y cálculo preliminar, pero no crea intents ejecutables, fills ni firmas.
- La autoridad de entrada continúa exigiendo corroboración independiente, integridad de slots, evidencia fresca, route binding y coste completo.
- No degradar de confirmed a processed para ejecución. Si se explora `processed`, hacerlo sólo como trigger provisional con medición de fork/drop/replay y nunca como prueba final.
- Añadir backpressure bounded, deduplicación por signature+slot, reconnect con jitter, detección de slot gaps y replay/resync. Si el stream se queda atrás, descartar su autoridad y volver a la vía segura.

Criterio: comparar el mismo conjunto de firmas en Python Yellowstone y Rust Yellowstone, midiendo receive-to-decision p50/p95/p99, slot lag, drops, reconnects y carga CPU/RAM. No prometer <50 ms antes de medirlo en VPS con proveedor real.

## Fase 2 — Costes y supervivencia de ejecución

El modelo de cada intento debe separar:
- principal económico y fees de swap (protocol/creator/LP/Token-2022);
- network fee y priority fee observada;
- Jito tip efectivamente pagado;
- rent ATA bloqueado, recuperado o perdido según lifecycle probado;
- slippage y price impact por tamaño;
- resultado landed success / landed failure / not landed / unknown;
- coste de oportunidad y probabilidad de inclusión calibrada por route, urgencia y régimen.

El endpoint Jito tip-floor es una distribución histórica/reciente de tips landed (p25/p50/p75/p95/p99), no una probabilidad de inclusión ni una cotización por slot garantizada. No conectar un tip dinámico a ejecución hasta tener muestras route-specific de P(land | tip) y P(land | no tip), edad del snapshot, límites económicos y evidencia de resultados landed.

La regla fija “EV > 2,5 × coste fijo” no se acepta como gate universal. El gate debe usar EV neto después de todos los costes, incertidumbre/LCB, distribución de slippage, tasa de no-land y pérdida condicionada a fallo. Los costes fijos deben evaluarse para el tamaño concreto del ticket.

### ATA y closeAccount

- Rent-exempt de una ATA es capital bloqueado, no pérdida económica mientras sea recuperable; sí afecta al cash requirement y al capital inmovilizado.
- El importe depende de tamaño/owner/Token-2022 extensions y de la rent exemption vigente; no hardcodear 0,00204 SOL.
- Sólo cerrar después de confirmar saldo cero, autoridad válida y requisitos de extensiones. Un SELL puede dejar dust; en ese caso el close debe fallar de forma explícita o esperar sweep, nunca asumirse.
- Si SELL + close se construyen en una transacción atómica, validar la secuencia exacta y simular el mensaje completo. Reconciliar rent deposit/refund por dirección y firma finalized; no descontar rent recuperado como coste neto.

## Fase 3 — Mainnet Shadow

Shadow no firma ni emite transacciones y no registra fills landed ficticios.

Por cada señal elegible guardar:
- trigger stream y proveedor, signature/slot/commitment y tiempos de cada etapa;
- estado de bonding curve/pool y route identity a la misma altura observada;
- quote BUY/SELL vinculado a tamaño, edad, slippage y fees completas;
- transacción exacta unsigned/message bytes/hash, cuentas y ALT;
- simulateTransaction response, CU consumed, logs/error, RPC context slot y blockhash age;
- tip-floor snapshot y escenario de tip separado de tip pagado;
- resultado contrafactual: simulación aceptada/revertida, quote stale, no sellable, no-land modelled, rug/dump o evidencia incompleta.

No llamar “fill” a una simulación RPC. No sumar un tip simulado como coste realizado; mostrar forecast y escenarios por separado. Un intento no observado permanece unknown, no success ni zero-cost.

## Gates para promoción

- Baseline de latencia 24 h con distribución p50/p95/p99 y sin huecos de proveedor ocultos.
- Shadow con 500 señales cerradas temporalmente, incluyendo no vendibles, rugs, expiraciones, fallos de simulación y señales sin landing; 500 es un mínimo operativo, no una prueba estadística suficiente por sí sola.
- Walk-forward temporal y OOS separado, sin leakage ni survivorship bias.
- Expectancy neta positiva con límite inferior de confianza > 0 después de stress de costes/slippage; drawdown y tail loss dentro de límites predefinidos.
- Reconciliación completa de todos los intentos observados y cobertura de costes por venue.
- LIVE sigue bloqueado hasta revisión explícita y prueba de wallet executor separada.

## Fuera de alcance de esta fase

- Nuevas features Android/Kotlin/JNI.
- Nuevas mejoras del worker Localnet o expansión de fixtures.
- Habilitar firmas/broadcast Mainnet, modificar LIVE gates, descongelar cuentas de producción o alterar servicios VPS.
