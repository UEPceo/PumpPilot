# Diagnóstico de latencia y progresión de slots de Yellowstone

## Alcance

Esta instrumentación es observacional. No cambia filtros, commitment, quorum dual-provider,
backpressure, reintentos, política de quotes, decisiones PAPER ni autorización LIVE.

Las muestras de duración usan `time.monotonic()` dentro del proceso Collector. No se restan
timestamps monotónicos de procesos u hosts distintos. Los campos UTC persistidos sirven para
correlación histórica, pero no sustituyen a una traza monotónica distribuida.

## Log de capacidad

El Collector emite `yellowstone_stream_capacity` con una ventana acotada de muestras. El
snapshot se comprueba tanto al recibir slot updates como al persistir transacciones, de modo
que el diagnóstico sigue avanzando durante periodos con pocos trades.

Campos de latencia:

- `receive_to_queue_latency`: recepción Yellowstone hasta completar persistencia y despacho
  a la cola de decode. No es latencia de red pura.
- `raw_persist_latency`: duración de la escritura raw. En la ruta batch representa la
  duración de la operación batch y se asocia a cada evento del batch; no es una medición
  independiente por fila.
- `queue_dispatch_latency`: tiempo local de insertar la notificación en la cola.
- `queue_wait_latency`: desde el instante real de enqueue hasta que un decode worker retira
  el elemento Yellowstone. No incluye persistencia raw ni mezcla muestras de WSS.
- `decode_semaphore_wait_latency`: espera adicional desde el dequeue hasta obtener el
  permiso de concurrencia del worker; permite separar saturación de cola de saturación
  del límite de workers activos.
- `hydration_latency`: tiempo empleado en obtener/corroborar las vistas de transacción de
  los proveedores.
- `decode_persist_latency`: duración del trabajo de decode y persistencia de eventos.
- `advisory_lock_wait_latency`: espera por el lock transaccional de persistencia ordenada.
- `processed_to_confirmed_lead_latency`: adelanto observado entre la señal advisory processed
  y su transacción confirmed correlacionada por signature, slot e índice.

Cada resumen contiene p50/p95/p99 y máximo. `latency_sample_counts` informa cuántas muestras
reales respaldan cada distribución: un contador cero con cero muestras significa UNKNOWN,
no latencia cero. Las muestras se limitan en memoria; no se guardan firmas ni payloads en
las métricas. Las ventanas se reinician tras publicar el snapshot.

## Progresión de slots

El snapshot incluye:

- `slot_updates` y `slot_status_counts`: updates recibidos por estado protobuf.
- `slot_update_range`: mínimo y máximo slot observados en la ventana.
- `slot_gap_events` y `slot_skipped_slots`: saltos entre slot updates consecutivos dentro
  de una misma conexión.
- `slot_duplicate_updates` y `slot_regressions`: updates repetidos con el mismo estado
  o fuera de orden. Cambios de estado del mismo slot (por ejemplo confirmed → finalized)
  no se cuentan como duplicados. El detector conserva el high-water slot para que un update
  atrasado no genere un falso gap posterior.
- `reconnects` y `reconnect_downtime_latency`: reconexiones y duración observada de la
  interrupción entre el último disconnect y el siguiente primer update.
- `reconnect_slot_jumps` y `reconnect_skipped_slots`: salto de slot entre épocas de stream,
  separado de la progresión observada dentro de una conexión.
- `slot_update_age_ms`: edad local del último slot update al publicar la ventana.
- `slot_update_interarrival_latency`: distribución del tiempo entre slot updates
  consecutivos dentro de la misma conexión; los intervalos que atraviesan reconexiones
  se excluyen y se informan en `reconnect_downtime_latency`.
- `slot_offset`: diferencia entre el último slot update observado en la conexión actual y
  el slot de la transacción al entrar en persistencia. Es un indicador de desfase del stream,
  no una estimación de slots perdidos ni de latencia global de red.

**Interpretación obligatoria:** un salto de slot no prueba que falten transacciones. Solana
puede tener slots sin bloque producido, y Yellowstone no promete que cada slot contenga una
transacción relevante. Estos contadores describen la progresión del stream de slot updates;
no certifican completitud de transacciones ni sustituyen el quorum independiente.

El salto a través de una reconexión se contabiliza aparte porque el intervalo estuvo sin
observación. No se mezcla con gaps intra-conexión ni se atribuye automáticamente a pérdida.

## Diagnóstico end-to-end: límites actuales

La telemetría Collector mide ahora desde la recepción del update hasta la persistencia raw,
la cola, hydration y decode/persist. La API ya expone `audit_observability.stage_latency`
para los tramos persistidos event → decoded → evidence → decision → quote. Ese informe se
agrega por mint a partir de timestamps UTC mínimos; es útil como señal de etapa, pero no es
una traza exacta por signature/slot y no debe presentarse como una latencia end-to-end
individual ni como una medición monotónica distribuida.

El siguiente incremento debe propagar una clave de correlación estable
(signature + slot + transaction_index cuando exista) desde el raw notification hasta la
evidencia y la observación Rust, conservando timestamps de cada proceso por separado y
midiendo skew antes de calcular diferencias cross-host. No se debe fabricar una duración
cuando falte un extremo o no se pueda validar el reloj.

## Límites operativos

- No se habilita replay histórico: el endpoint Yellowstone usado no acredita una ventana
  `from_slot` ni una garantía de replay.
- No se convierte un gap en una señal de entrada ni se reduce el commitment confirmed.
- No se infiere que un feed esté completo por tener heartbeat o slots crecientes.
- La validación CI con mocks comprueba semántica y regresiones; sólo una observación sostenida
  en VPS con los proveedores reales permite establecer p50/p95/p99 de producción.


## Traza correlacionada por firma hasta la decisión Rust

El envelope interno de StrategyInput añade un `trace_id` de petición, duración total
monotónica del proceso API, tiempos de sus secciones y un `event_trace` acotado a las
12 transacciones dual-provider más recientes del mint dentro de cinco minutos. Cada
elemento conserva signature, slot, event index, timestamps de observación/recepción y
observaciones independientes de ambos proveedores. El conjunto lleva su propio
`event_trace_digest`; no altera el digest de los componentes tipados ni ningún gate.

La migración 138 añade spans por raw notification:
- `yellowstone_raw_persist_batch_us` y `yellowstone_raw_persist_batch_size`: duración
  del INSERT compartido y número total de filas incluidas. Es una medida de lote, no un coste
  exclusivo de una firma.
- `yellowstone_slot_offset`: diferencia entre el último slot update local y el slot de la
  notificación al persistirse; contexto por firma, no evidencia de pérdida de transacciones.
- `yellowstone_queue_dispatch_us`, `yellowstone_queue_wait_us` y
  `yellowstone_decode_semaphore_wait_us`: spans locales por raw row.
- `yellowstone_pre_hydration_setup_us`: claim del intento y lookup de payloads/
  transaction index antes de iniciar la hidratación RPC.
- `yellowstone_hydration_us` y `yellowstone_decode_persist_us`: hydration RPC y
  decode más persistencia de eventos del último intento, medidos con reloj monotónico del
  Collector. La duración excluye la actualización final del estado raw.
- `yellowstone_decode_started_at` conserva el inicio del primer intento Yellowstone y
  `yellowstone_decode_completed_at` se actualiza al terminar el último retry. Ambos son
  timestamps UTC del reloj PostgreSQL; `decode_attempt_db_elapsed_ms_max` informa la
  duración total entre esos límites en ese mismo reloj y `decode_attempts_max` cuenta
  los intentos. No se restan de relojes monotónicos.

El runtime Rust conserva el mismo `trace_id` y persiste en la observación los tiempos
individuales de fetch, decode, adaptación inicial, quote de decisión, evaluación,
market-context, round-trip quote y risk budget. La persistencia final se mide y emite
como span correlacionado en el log del runtime.

**Modelo de reloj:** todos los intervalos `*_us` se calculan dentro del proceso que los
produce. El envelope declara el dominio de cada timestamp: Collector host UTC, PostgreSQL
UTC o tiempo de bloque observado on-chain. Los timestamps UTC de hosts distintos nunca se
restan. Para el único cálculo cross-process se usa CLOCK_MONOTONIC, y solo tras verificar
boot ID y time namespace idénticos. El `trace_id` une la petición API con la observación
Rust; las signatures unen el envelope con los eventos on-chain.
Si falta una muestra o una fuente, el campo queda null/UNKNOWN, nunca cero inventado.


### Reloj monotónico común Collector→Rust

El Collector guarda, por raw notification, el valor absoluto de CLOCK_MONOTONIC en
nanosegundos al recibir el update, junto con Linux boot ID y el identificador de
`/proc/self/ns/time`. El API publica la misma identidad y el instante monotónico de
recepción de la petición. Rust lee CLOCK_MONOTONIC y sus propias identidades al finalizar
la decisión.

Rust calcula `receive_to_decision_us` por firma/proveedor **solo** cuando coinciden tanto
boot ID como time namespace y el orden monotónico es válido. En cualquier otro caso deja
la duración en null e indica `boot_id_mismatch`, `time_namespace_mismatch`,
`receive_anchor_missing` o `decision_clock_unavailable`. Así se obtiene latencia real
entre procesos cuando comparten el mismo reloj Linux, sin asumirlo por el mero hecho de
estar en el mismo VPS o Docker host.

El instante final de decisión se captura después de los gates y del risk-budget stage,
antes de construir y persistir la observación. La persistencia posterior tiene su propio
span correlacionado. Las duraciones por firma incluyen desde la recepción Yellowstone
hasta la decisión; no deben sumarse de nuevo a los spans parciales, que son su desglose.


## Integridad temporal y replay acotado (batch 26, 25 dic 2026)

- `COLLECTOR_COMMITMENT` se valida fail-closed: solo `confirmed`.
- Las métricas de slot registran `parent`/`dead_error`, high-water
  por estado (finalized atrasado no es regresión), hueco de
  reconexión con `recovery_status` y conflictos de firma confirmada
  (misma firma, otro slot/índice: duplicado conflictivo descartado
  y contado, en vez de tragado por el dedupe durable).
- Replay `from_slot` acotado duro: solo tras desconexión ≤30 s, un
  intento por slot de reanudación, desde el último slot observado
  (duplicados absorbidos por dedupe), y si el proveedor responde
  INVALID_ARGUMENT/UNIMPLEMENTED se abandona el replay y se
  reintenta en vivo sin backoff máximo. Es
  `recovery_attempted_not_proven`: la completitud sigue viniendo de
  slot coverage y quorum dual, nunca del replay.
