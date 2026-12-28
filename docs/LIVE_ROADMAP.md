# PumpPilot — Ruta hacia LIVE funcional y óptimo

> Documento de trabajo para que otro agente pueda seguir la tarea paso a paso.
> Fecha de redacción: 10 dic 2026; última actualización: 25 dic 2026
> (batch 26). HEAD de `main` antes de batch 26: `c6ab7ec` (PR #728,
> fase 25), desplegado y verificado en la VPS con `ready=True`,
> calibración PAPER 0/30, sin posiciones ni intents, LIVE desactivado
> ×4 y kill switch engaged. El historial anterior se conserva abajo;
> esta cabecera y el addendum siguiente mandan sobre el estado.
> Actualizar este documento en cada cambio de fase: cambiar el Estado, la fecha
> y el commit de `main`, nunca borrar el historial de lo ya hecho.

## Addendum 25 dic 2026 — estado real y bloqueantes

- Fases de excelencia 1–25 (#704–#728) fusionadas solo con merge
  commit y desplegadas; guía vigente en `docs/GUIA_HASTA_LIVE.md`
  (fases A–F) y estándar en `docs/LIVE_EXCELLENCE_STANDARD.md`.
- **Bloqueante inmediato (fase A/B):** coincidencia simultánea
  organic ≥8/30 s + unique ≥20/5 min + componentes frescos + quote
  válida en el mismo mint y momento. Calibración PAPER 0/30: aún no
  hay primera operativa PAPER cerrada ni cohorte; el edge sigue en
  `None` (issue #500) y el aprendizaje solo entrena por replay.
- **Batch 26** cierra en un solo PR las deficiencias ciertas de la
  auditoría externa del 25 dic que son seguras y comprobables:
  contrato económico quote-vs-observado con reserva de rent
  Token-2022 etiquetada (no exacta), prueba sell post-buy con
  continuidad de estado, productor de evidencia stateful en seco
  (nunca autoriza; falta productor autenticado real), integridad
  temporal (commitment confirmed fail-closed, parent/dead de slot,
  conflicto de firma confirmada, replay Yellowstone acotado),
  registro de latencia T0–T10 con completitud, y métricas sombra
  de CurveMirror contra la quote dual-RPC.
- **Fuera de batch 26, decisión/validación separada:** rent dinámico
  dual-RPC exacto (draft #690), ejecutor y muestra pareada Jito
  (draft #698), productor stateful autenticado Mainnet (#490/#414),
  bootstrap de época #688 (issue #696), cohorte y walk-forward.
  PRs protegidas sin tocar: #698/#690/#501/#499/#496/#490/#414.
- LIVE sigue sin activar: armar, firmar o mover fondos exige el sí
  explícito del usuario tras evidencia PAPER.

## 0. Meta y criterio de éxito

**Meta:** un bot que genera beneficio neto verificable en LIVE (Solana / Pump.fun).

**Primer hito (no negociable):** cerrar la primera operación LIVE con beneficio
neto realizado y reconciliado en cadena tras todos los costes. No cuentan la
subida de precio, una posición abierta, el PnL no realizado, los resultados
sintéticos ni el paper trading.

**Regla de oro del aprendizaje adaptativo:** el edge no se inventa. Mientras no
haya cohorte cerrada, `expected_gross_edge_fraction` sigue en `None`,
fail-closed. Si el edge no aparece en los datos, se alarga la calibración; no
se fabrica un número para abrir la puerta.

## 1. Estado actual verificado (14 dic 2026, `main @ ca972224`)

El baseline LIVE y C13 (#425) siguen integrados. Las PR #449, #452, #453 y
#454 están fusionadas en `main`; #454 añade el gate de wash coordinado de alta
precisión. La PR #448 (métricas Yellowstone) está integrada; #450 sigue abierta en draft. La PR
#450 (hydration `getBlock` de proveedor B) sigue abierta en draft con el job
Collector relanzado tras cancelación. La PR #455 (reconciliación de intentos finalizados y costes diarios) está
integrada; los intentos fallidos no atribuyen tips/rent revertidos y el ledger
bloquea nuevas entradas ante costes incompletos o intentos unresolved. Los merges no implican despliegue ni
activación en VPS. No se ha autorizado ni realizado activación LIVE, signing
o broadcast.

### 1.1 Los 6 frentes LIVE — HECHO

| Frente | PR | Merge | Qué queda en el repo |
|---|---|---|---|
| Arming auditado | #384 | `b0a3614f` | `collector/live_arm.py` (CLI `arm`/`observe_only`/`disarm`); migración 065 `live_arming_audit` (tabla append-only `live_arming_events`). LIVE desactivado por defecto sin cluster; armar exige `--cluster` explícito, límites, cuenta no pausada/congelada y quorum sano. Armar no habilita ejecución por sí solo. |
| Gestión de riesgo 50–100 $ | #387 | `25ae1513` | Gate Rust `engine/src/live_risk.rs` + capa PostgreSQL `collector/live_risk.py`; migración 064; CLI `python -m collector.live_risk status\|initialize\|check\|open\|close\|rearm`. Números en `docs/LIVE_CALIBRATION_RISK.md` (ver §6). |
| Seguridad §6 | #386 | `3c133225` | Un secreto HMAC por superficie (PAPER/Devnet/LIVE separados; la API no arranca si dos coinciden o tienen < 32 bytes); smoke Devnet exige `PUMPPILOT_DEVNET_SMOKE_BROADCAST_APPROVED=true`; quotes Jupiter PAPER con `PUMPPILOT_PAPER_TAKER_PUBKEY` dedicada; guarda de `DATABASE_URL` remota; API por defecto en `127.0.0.1`. |
| Kill switch global + gates Mainnet | #388 / #389 | `6bd36a0b` / `b2e7617c` | Kill switch global LIVE (migración 066, engaged por defecto), arming auditado y contrato de gates Mainnet en Rust. |
| Rutas HTTP del kill switch | #390 | `1b49a195` | `POST /internal/v1/live/kill-switch/engage`, `POST …/release`, `GET …/status`; `live_kill_switch_missing` → 503. |
| Runner Mainnet | #391 | `f024b718d0` | Runner con `_gate_or_deny`; migración 067 `live_execution_journal`; replay idempotente en `reserve_execution`; el runner ya comprueba el latch de pérdida total antes de firmar. |

### 1.2 Modo calibración PAPER (D1) — HECHO, DESACTIVADO

- **PR #392** (merge `9441c561`): migración 068 (`paper_calibration_mode`,
  sembrada desactivada), doble enforcement (pre-check del daemon + check
  atómico en `record_entry`), exención de edge solo en los 3 gates exactos,
  etiquetado `calibration_mode` en decisiones/posiciones/observaciones y
  walk-forward. `expected_gross_edge_fraction` sigue en `None`. Runbook en
  `docs/CALIBRATION_MODE.md`. Caps en §5.
- Implementar no es activar: el modo queda desactivado hasta decisión
  explícita aparte del usuario (ver §5).

### 1.3 Cerebro del bot — HECHO (tandas 1 y 2 completas)

- **Tanda 1** (todas CI 14/14): #393 resiliencia del refresh del daemon
  (merge `686b0f0a`), #394 quorum mint/holder fuera del decode (merge
  `75d7e297`), #395 walk-forward alineado con el learner (merge `4a3b4da6`),
  #396 keyset en edge-history con fix del bug `has_more` (merge `705d17aa`).
- **Tanda 2** (todas CI 14/14): #397 persistir `regime`+`setup` en la
  posición, D7 (merge `2b4edf76`, migración 070 tras la renumeración),
  #398 resto del suministro (merge `13197100`), #399 snapshot durable del
  learner, D6 (merge `ef1ff36e`, migración 069), **#402 productor de edge
  desde `NetEdgeLearner`** (merge `81d391e9`).
- **Con la #402 el bucle de aprendizaje queda cerrado en código:** el LCB del
  learner alimenta `expected_gross_edge_fraction` solo con cohorte validada;
  sin cohorte sigue en `None`, fail-closed. Informes de la investigación en
  `workspace/pumppilot-brain-*-2026-12-10.md` (fuera del repo).
- **#400 aislamiento de proveedores en cotizaciones** (merge `b56e5670`):
  la ruta de entrada filtra metadatos de mint por proveedor configurado,
  como ya hacía la de salida; observaciones de un proveedor retirado ya no
  suman al quorum.
- **#403 renumeración 069 → 070** (merge `60b15e8c`): la migración de
  posiciones pasó de `069_paper_position_entry_bucket.sql` a
  `070_paper_position_entry_bucket.sql`, contenido byte-idéntico. Migraciones
  en `main`: 064 riesgo, 065 arming, 066 kill switch/gates, 067 journal de
  ejecución, 068 modo calibración, 069 snapshot del learner, 070 bucket de
  posición, 071 consumo de CU del tiebreaker (PR #412). **La siguiente
  migración debe ser la 072.**

### 1.4 Alchemy como proveedor C — HECHO (las 4 PRs en `main`)

- Decisión del usuario (10 dic 17:07 CET): Alchemy es desempate/reserva, no
  un tercer espejo completo del tráfico. Sin websocket, sin cambiar el quorum
  2-de-2. Presupuesto diseñado ~1M CU/mes frente a los 30M del plan gratis,
  con tope duro de 5M. Regla permanente: no gastar los recursos gratuitos de
  ninguna plataforma (Alchemy se añadió porque ya se agotaron los de Helius).
- **PR #404** (merge `0c4b777d`): configuración y registro del proveedor C,
  sin tráfico a Alchemy todavía. Clave verificada funcionando (getHealth ok,
  getSlot finalized 479914222 el 10 dic 20:17 CET). Diseño completo en
  `workspace/pumppilot-alchemy-integration-design-2026-12-10.md` (fuera del
  repo).
- **PR #405** (merge `9ff71878`): desempate en decode — una sola
  `getTransaction` a Alchemy cuando A y B discrepan, topes 20/min y
  presupuesto mensual.
- **PR #407** (merge `ea009f82`): testigo en reconciliación
  (`--witness-provider alchemy` en `collector/reconcile_provider_quorum.py`,
  `getSlot` cada 30 s, gap 32, fail-closed).
- **PR #412** (merge `0de94b41`): medición persistente de CU por método y
  día (migración 071 `tiebreaker_cu_usage`, hidratación tras reinicio,
  aviso al 50 % del presupuesto), `docs/ALCHEMY_TIEBREAKER.md`,
  actualización de `deployment/VPS_DEPLOYMENT.md` y del diagnóstico.
- Las 4 PRs con CI 14/14 en verde. El panel de Alchemy sigue siendo el
  medidor autoritativo del consumo.

### 1.5 Secretos y flags en la VPS — HECHO (solo configuración)

- Los 3 secretos HMAC están en `deployment/.env` (verificado: conteo 3),
  `PUMPPILOT_PAPER_TAKER_PUBKEY` añadida y `TURNKEY_MAINNET_ACCOUNT_ID`
  añadida. Los flags de ejecución/broadcast LIVE
  (`PUMPPILOT_EXECUTION_CLUSTER`, `PUMPPILOT_LIVE_SIGNING_APPROVED`,
  `PUMPPILOT_LIVE_BROADCAST_APPROVED`) quedan en sus valores seguros por
  defecto (false/`paper`) hasta que el usuario decida activar.
- **Ningún secreto va nunca al repo, a este documento, a los logs ni al
  chat.** Si una credencial se expone alguna vez, se rota en su panel y se
  vuelve a guardar por el flujo seguro.

### 1.6 Estado de la VPS — borrado completado; VACUUM ejecutado; despliegue pendiente

Esta sección distingue las salidas confirmadas por el usuario de las
comprobaciones que todavía faltan. El estado de GitHub no prueba el estado
del host.

- **Borrado de expiradas (A2): completado.** El usuario confirmó
  `DONE delete`, con `DELETE 26098` en el último lote y después
  `DELETE 0`. Esto confirma que no quedaban más filas elegibles para ese
  proceso de borrado.
- **VACUUM (A3): ejecutado, compactación aún sin verificar.** El usuario
  confirmó haber ejecutado
  `VACUUM (FULL, ANALYZE, VERBOSE) collector_raw_notifications` con el
  collector detenido. Falta comparar `pg_database_size` y el tamaño de la
  relación antes/después; no atribuir todavía una cifra de espacio liberado.
- **Expiración A1:** no hay una salida final inequívoca de `DONE expire`
  junto con el recuento de pending >48 h. Mantener A1 sin cerrar hasta
  verificar ambos.
- **Checkout VPS:** último HEAD comunicado el 12 dic:
  `bf017f514becd47a98aad429f0e1e2137a023132`. El `main` actual es
  `1d25f5799993a00db36336a0ec6e5caa9398c1f0`; la VPS no está acreditada
  como actualizada a ese commit.
- **Despliegue:** pendiente. No se ha confirmado pull, aplicación de
  `deployment/apply_vps_update.sh`, migraciones 072/073 ni verificación
  posterior de servicios.
- **Quorum:** último diagnóstico comunicado el 11 dic ~20:56 CET mostraba
  `publicnode` y `solana-public` conectados, heartbeat reciente,
  `integrity_blocked=false` y `provider_integrity_alerts=[]`. Es una
  fotografía anterior al último parte; repetir comprobación tras desplegar.
- **Cuenta PAPER research:** último estado registrado
  `paused=true`, `entries_frozen=true`; no consta un unpause posterior.
  No descongelar ni reanudar automáticamente.
- El comando Compose en `/opt/PumpPilot` requiere
  `--env-file deployment/.env -f deployment/docker-compose.yml`.


### 1.7 Actualización de costes y gates (13 dic 2026)

- **PR #471 integrada:** planificador de Jito tip floor con límites económicos y evidencia de probabilidad de inclusión. No está conectado al quote path; no se deben inferir tips cero ni probabilidades sin muestra empírica.
- **PR #472 integrada:** el ledger/evidence Rust separa rent-exempt refundable como capital bloqueado y no como pérdida realizada.
- **PR #473 integrada:** provenance de costes por intento ligada a transacciones observadas; separa cash requirement, coste realizado y rent bloqueado. Los intentos fallidos solo contabilizan cargos realmente materializados.
- **PR #475 integrada en `main` (`9993c512`):** las cotizaciones Pump separan PnL económico de cash requirement, reportan rent bloqueado por BUY/SELL y rechazan valores implícitos de cero para priority fee, rent y Jito tip.
- Los siete jobs requeridos del CI de #475 finalizaron correctamente antes del merge. Esto valida el cambio en CI, no el despliegue ni la ejecución en VPS.
- **PR #455 integrada** (`20a421422a7fe6ea3e871fb9839c3606680373ba`): los intentos finalizados fallidos se reconcilian sin atribuir tips/rent revertidos; el ledger bloquea nuevas entradas si hay costes incompletos o intentos unresolved. La reconciliación de tips inspecciona instrucciones top-level e inner y exige cuentas Jito validadas; evidencia ausente sigue siendo desconocida.
- **PR #448 integrada** (`b76ee080c45561123cc3eb84bbe00f05983338f3`): métricas de capacidad Yellowstone acotadas; falta medición operativa sostenida en VPS.
- **PR #478 integrada** (`1d25f5799993a00db36336a0ec6e5caa9398c1f0`): continuidad de ATA secuencial; BUY puede crearla y pagar rent, pero SELL debe observarla existente.
- **C12 sigue abierto:** no hay productor Mainnet completo por venue conectado a `assess_execution_readiness()`. El builder Pump/PumpSwap actual es unsigned y de una instrucción; preflight BUY dual-RPC no demuestra SELL sobre estado posterior a BUY ni deltas same-bank. Costes sin provenance transaction-bound siguen incompletos.
- **Estado de activación:** PAPER no se declara operativo E2E; LIVE signing/broadcast permanece bloqueado y no se ha ejecutado ninguna operación real.


## 2. Fase A — Secuencia VPS (bloqueante para todo lo demás)

**Estado: PENDIENTE.** Esperar a que el usuario avise de que salió
`DONE expire`. Después, guiado como root por consola, con bloques completos
copiables, un paso cada vez. Nada de esto se hace sin el sí explícito del
usuario en el chat para cada paso de la secuencia. Todos los comandos se
ejecutan como root en `/opt/PumpPilot`; `docker compose` solo funciona con
`--env-file deployment/.env -f deployment/docker-compose.yml`.

### Disparador

- El usuario avisa de que salió `DONE expire` en la sesión tmux `expire`.
- Comando para ver el progreso (el usuario lo ejecuta y pega la salida):
  ```
  tmux ls && tmux capture-pane -t expire -p | tail -5
  ```

### Paso A1 — Confirmar que no quedan pending > 48 h

- **Criterio de terminado:** aparece `DONE expire` y el conteo de pending
  > 48 h es 0 (filas de `collector_raw_notifications` con
  `decode_status = 'pending'` e ingestadas hace más de 48 h). El bucle de
  caducidad es el que vacía la cola; el `DONE expire` es la señal de que ya
  no queda ninguna fila pending que cumpla 48 h. El diagnóstico
  (`scripts/paper-runtime-vps-diagnostic.sh`) también reporta el estado de
  la tabla para confirmar.

### Paso A2 — Borrar expiradas por lotes hasta `DONE delete`

- Borrar las filas en estado `expired` por lotes, en tmux, con el mismo
  patrón por lotes que el bucle de caducidad (el bucle se para solo al
  vaciarse). No borrar de una sola vez: la tabla es de decenas de GB y un
  borrado único bloquearía la base de datos.
- **Estado al 11 dic:** completado según confirmación del usuario: `DONE delete`,
  último lote `DELETE 26098` y comprobación final `DELETE 0`.

### Paso A3 — `VACUUM FULL collector_raw_notifications` con el collector parado

- Con el collector parado (ya lo está desde el 10 dic), ejecutar la
  sentencia `VACUUM FULL collector_raw_notifications;` con el acceso a
  Postgres que ya se usó para aplicar la migración 062 a mano. Solo el
  `VACUUM FULL` encoge `pg_database_size`; un `VACUUM` normal no libera
  nada medible.
- **Criterio de terminado:** el tamaño de la base de datos baja de forma
  medible (la PR #356 estimó ~8 GB liberados; es una estimación, no una
  promesa).

### Paso A4 — Desplegar el `main` vigente

- Como root en `/opt/PumpPilot`:
  ```
  cd /opt/PumpPilot && git pull
  bash deployment/apply_vps_update.sh
  ```
  El HEAD de repo verificado al actualizar este documento es `1d25f579`. La VPS
sigue en `bf017f5` según el último parte; no asumir que ya se ha hecho pull.
  Desplegar solo después de completar A1–A3 y verificar otra vez el HEAD.
- Verificar: servicios en marcha, migraciones 064–073 aplicadas, LIVE
  disabled, flags Devnet signing/broadcast en false.
- **Criterio de terminado:**
  `docker compose --env-file deployment/.env -f deployment/docker-compose.yml ps`
  con api healthy, collector y paper-runtime en marcha, y migraciones
  064–073 registradas.

### Paso A5 — Reconciliar proveedores

- Pre-checks antes de reconciliar: alertas sin resolver de ambos
  proveedores solo `provider_slot_regression`, ningún
  `manual_integrity_hold`; feeds enabled+connected; heartbeats frescos;
  gap confirmado en vivo ≤ 32.
- Primero `solana-public` con `--allow-blocked-peer` (~5 min), como root:
  ```
  cd /opt/PumpPilot && docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector python -m collector.reconcile_provider_quorum --provider-id solana-public --observation-minutes 5 --allow-blocked-peer
  ```
  Esperado: `status: provider_integrity_reconciled`.
- Luego `publicnode` sin el flag:
  ```
  cd /opt/PumpPilot && docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector python -m collector.reconcile_provider_quorum --provider-id publicnode --observation-minutes 5
  ```
- Verificar `integrity_blocked=false` en ambos,
  `quorum_pair_fresh = 2`, `last_reconciled_slot` fijado en ambos.
- Desde la PR #407, el reconcile admite además `--witness-provider
  alchemy` (testigo opcional que muestrea `getSlot` de Alchemy cada 30 s
  durante la ventana; nunca sustituye al peer). Es opcional, no un paso
  obligatorio de esta secuencia.
- **No subir `--max-slot-gap` por encima de 32 sin decisión explícita.**
  No usar el atajo antiguo `reconcile_provider.py`. No limpiar latches con
  `UPDATE` manual: la ruta auditada es `collector.paper_account_unpause`
  con motivo aprobado, solo después de reconciliar el quorum. Plan
  detallado en
  `workspace/your_files/pumppilot-quorum-unblock-plan.md` (fuera del repo).
- **Criterio de terminado:** ambos proveedores con
  `integrity_blocked=false`, quorum 2, y un envelope
  `internal_strategy_input_evidence` con ambos proveedores sanos mostrando
  `2/2/0/100.0`, `slot_gap_detected: false` y un
  `round_trip_cost_fraction` finito.

### Paso A6 — Unpause de la cuenta PAPER research (solo después de A5)

- Solo con motivo aprobado por el usuario. Motivo propuesto (147
  caracteres, dentro del límite 8–160, sin saltos de línea):
  > Quorum restored after dual slot-regression latches cleared with confirmed-slot continuity; resume PAPER research entries under operator supervision
- Comando (como root):
  ```
  cd /opt/PumpPilot && docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps collector python -m collector.paper_account_unpause --account-id <PAPER_ACCOUNT_ID> --reason "<motivo aprobado>"
  ```
- Esperado: `"status": "unpause"`, `signing_enabled: false`. Después
  recrear paper-runtime:
  ```
  cd /opt/PumpPilot && docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --force-recreate --no-deps paper-runtime
  ```
  y verificar `paused=false`, `entries_frozen=false`,
  `entry_freeze_cause=NULL` y que el evento más reciente sea
  `operator_unpause`. Observar ~1 h.
- Si reaparece un `supervisor_freeze` con el mismo motivo, NO repetir el
  unpause en bucle: investigar la causa raíz del snapshot-transport.
- **Criterio de terminado:** cuenta despausada, sin freeze, y 1 h de
  observación sin fallos de calibración.

## 3. Fase B — Walk-forward con datos reales y aceptación localnet

**Estado: PENDIENTE / BLOQUEADA POR FASE A.** La ejecución con datos frescos
de VPS y la aceptación localnet en el entorno objetivo siguen bloqueadas hasta
completar A. El
trabajo de código y pruebas puede avanzar en paralelo sin tocar la VPS. C9
(#418/#419) y C13 (#425) están fusionados en repo; faltan aplicar las
migraciones 072 y 073 y ejecutar la aceptación controlada después de la
limpieza/reconciliación.

### Paso B1 — Walk-forward sobre shadow rows frescos

- Exportar shadow rows frescos desde la VPS tras la secuencia y correr la
  herramienta de walk-forward (alineada con el learner desde la #395:
  buckets `(horizon_seconds, bucket)`, selección por media neta > 0 y
  `lcb95_hac_net > 0`, secciones `learner_buckets_by_horizon` y
  `learner_coverage`).
- Sus resultados informan qué buckets calibrar primero en LIVE.
- **Criterio de terminado:** informe de walk-forward sobre datos frescos,
  con `calibration_status` explícito. Si el informe dice
  `uncalibrated_no_closed_cohort`, es un resultado válido: no inventar edge.

### Paso B2 — Aceptación localnet (aún sin correr)

- C9 está fusionado: PR #418 (merge `92738102`) añade migración 072, API
  HMAC, productor Rust de intenciones, claim `SKIP LOCKED` y runner ligado a
  observación/StrategyInput/ruta/notional. PR #419 (merge `6f746c48`) añade
  ledger nuevo por intención con `--fresh` y volumen persistente.
- C13 está fusionado: PR #425 (merge `6b29c68`, CI 7/7) añade migración 073,
  contrato venue-typed Pump/PumpSwap, productor Rust Pump, worker/runner
  tipados y manifiesto Pump con verificación dual-RPC de mint, curve, WSOL,
  global, fee config, event authority y vault ATAs. SPL clásico únicamente.
- Falta aplicar migraciones 072/073 en VPS y ejecutar la aceptación controlada;
  no iniciarla durante limpieza o reconciliación. El worker sigue desactivado.
- `deployment/run_p0_localnet_acceptance.sh`: 2 fills, 1 posición cerrada,
  1 outcome, 1 score. No correrla contra la VPS mientras sigue la
  caducidad.
- **Criterio de terminado:** aceptación en verde en localnet.

## 4. Fase C — Follow-ups de código antes de LIVE

**Estado: C1–C11 y C13 HECHOS EN REPO; C12 ABIERTO. Infraestructura del collector: #447 fusionada, #448 CI verde en draft, #449 fusionada, #450 CI en curso.** C9 está fusionado
(#418 y #419), con CI de #419 7/7 verde. La aceptación localnet en VPS sigue
pendiente. #420 añade el validador de evidencia estricto y tests; #421 corrige
este roadmap/status documental; #422 elimina supuestos de comisión de red en
Pump curve/PumpSwap y pasó CI 7/7 antes de fusionarse. Estos merges no prueban
que haya despliegue. Todo el trabajo actual sigue siendo de repo: sin tocar
VPS, activar worker, armar LIVE, firmar ni mover fondos. Las PR nuevas deben
pasar todos los jobs requeridos antes de fusionar.

| # | Trabajo | Criterio de terminado |
|---|---|---|
| C1 | Alchemy PR 2: desempate en decode (`collector/alchemy_tiebreak.py`, una sola `getTransaction` cuando A y B discrepan, topes 20/min y presupuesto mensual) | HECHA — PR #405 fusionada (merge `9ff71878`), CI 14/14 |
| C2 | Alchemy PR 3: testigo en reconciliación (`--witness-provider alchemy` en `collector/reconcile_provider_quorum.py`) | HECHA — PR #407 fusionada (merge `ea009f82`), CI 14/14 |
| C3 | Alchemy PR 4: medición, docs y runbook (`docs/ALCHEMY_TIEBREAKER.md`, contador de CU por método y día, aviso al 50 % del presupuesto) | HECHA — PR #412 fusionada (merge `0de94b41`), CI 14/14 |
| C4 | Cableado del worker LIVE: claim de decisiones Enter verificadas → `execute_live_order` | PR fusionada, CI 14/14 |
| C5 | Integración fills LIVE → learner/outcomes con conversión USD de PnL realizado | PR fusionada, CI 14/14 |
| C6 | Superficie Android del kill switch | PR fusionada, CI 14/14 |
| C7 | Exención de edge en el import localnet (P0-2) | PR fusionada, CI 14/14 |
| C8 | Higiene Turnkey pendiente: la clave API debe seguir siendo un usuario de servicio no-root en la sub-org dedicada, solo firma en la key Devnet; rotar de inmediato si se expone | Verificado y documentado en `docs/SECURITY.md` |
| C9 | Desacoplar intención localnet de fill/decisión PAPER | HECHO EN REPO — #418 merge `92738102`; #419 merge `6f746c48`; migración 072 y ledger `--fresh` por intención; CI #419 7/7 verde. Pendiente aplicar migración y aceptación localnet en VPS tras Fase A; worker desactivado por defecto; Token-2022 bloqueado. |
| C10 | Validador venue-neutral de evidencia ejecutable (`collector/execution_readiness.py`) | HECHO EN REPO — #420 merge `a142a42f`; unit tests. Valida evidencia aportada, no construye ni simula transacciones; todavía no está conectado a productores. |
| C11 | Eliminar costes de red inventados en Pump curve/PumpSwap | HECHO EN REPO — #422 merge `b4f09450`, CI 7/7 verde. Comisión base de red queda desconocida hasta evidencia de transacción; PnL all-in se retiene si faltan costes. No acredita ejecución. |
| C12 | Conectar productores Pump curve, PumpSwap y Jupiter al validador | EN PROGRESO — Jupiter: #440 captura CPI dual-RPC y #441 añade decodificación semántica estricta solo para Pump/PumpSwap. El validador ahora exige provenance explícita de una sesión stateful BUY→SELL compartida; todavía no existe productor Mainnet que la genere ni una simulación Mainnet-fork verificable. Faltan otros IDL AMM, same-bank deltas y fees completas. Pump/PumpSwap directos siguen sin producer Mainnet completo. |
| C13 | Extender aceptación localnet PAPER a Pump bonding curve | HECHO EN REPO — PR #425 merge `6b29c68`, CI 7/7. Migración 073, contrato API Pump/PumpSwap discriminado, productor Rust, worker/runner tipados y manifiesto dual-RPC para PDA/owners/slots y cuentas global/fee/vault. SPL clásico únicamente. Pendiente aplicar 072/073 y aceptación localnet en VPS tras Fase A; worker desactivado por defecto. Localnet no es Mainnet readiness. |
| C14 | Medir capacidad de Yellowstone/provider A | PR #447 fusionada: stream Yellowstone opcional para A, manteniendo B independiente por WSS/HTTP y quorum 2-de-2. PR #448 añade contadores acotados de tx/min, bytes protobuf, payloads completos/incompletos, persistencia/prefiltro/cola y proyección GiB/día. CI del último run observado `48929703919` en verde; PR #448 sigue abierta en draft. Falta decidir merge y medir en VPS; proyección no equivale a consumo facturado. |
| C15 | Evaluar hidratación por bloques en proveedor B | PR #449 fusionada en `main @ 0e763502`: probe read-only. Muestra: 3/3 bloques, 3/3 firmas candidatas y metadatos completos; respuesta media ~1.64 MB y latencia ~110 ms. SQL de 15 min: 986 slots, 33,733 firmas candidatas, media 34.21 firmas/slot (mediana 31, p90 52, máximo 143). Potencial de reducir llamadas, no ahorro medido. PR #450 implementa opt-in `getBlock` con caché acotada, single-flight, validación estricta y fallback a `getTransaction`; sigue draft, flag false por defecto, CI pendiente. |
| C16 | Medir presión RPC/cola antes de habilitar block hydration | Pendiente de CI #450 y prueba controlada. Medir bytes por bloque, slots/min, concurrencia, 429, response cap, fallbacks, metadatos completos, latencia, memoria y evolución del backlog. No subir pacing ni habilitar el flag por la estimación teórica de ahorro. |

### C12 — Plan técnico inmediato para cerrar evidencia de ejecución

**Progreso C12.0 — PR #427 fusionada en main (`a0b1e6f`, CI 7/7).** El
runtime Mainnet simula ahora el mensaje unsigned exacto en ambos RPC antes de
solicitar una firma Turnkey: valida genesis Mainnet, `sigVerify=false`,
blockhash sin reemplazo, resultado exitoso y diferencia de slots ≤2. Registra
message SHA-256, slots y unidades consumidas. Si falla la simulación no se
invoca Turnkey. Después se mantiene la simulación dual del mensaje firmado
antes del gate de broadcast.

Este control es una preflight de una sola transacción/leg. No demuestra
balances pre/post exactos, fee schedule completo ni continuidad BUY→SELL
post-BUY; no llama a `assess_execution_readiness()`, no cambia
`execution_ready` y no habilita LIVE.

**Progreso C12.1 — PR #429 fusionada (`af2323b`, CI 7/7).** Los builders
Pump/PumpSwap/Jupiter emiten `transaction_sha256` sobre los bytes serializados
exactos; el runtime recalcula el digest y el journal registra tanto
`message_sha256` como `transaction_sha256`.

**Progreso C12.2 — PR #430 fusionada (`503fb13`, CI 7/7).** Para Pump y
PumpSwap, el preflight captura wallet, mint, quote mint, ruta, vaults y
cuentas de usuario en ambos RPC; compara owner/lamports/data antes y después
de simular y calcula deltas observados y state digest. Si los slots pre/post
no son iguales, `exact_delta_ready=false`: no se etiqueta como delta exacto.

**Progreso C12.3 — PR #431 fusionada (`1badcc6`, CI 7/7).** Jupiter valida
owner/decimals/estado de mint y WSOL en dos RPC, deriva las ATAs canónicas del
taker para WSOL y el mint destino, y solicita snapshots de wallet/ATAs/mints
durante la simulación unsigned. Token-2022 conserva el gate de transfer fee.

**Progreso C12.4 — PR #433 fusionada (`923edb0`, CI 7/7).** El guard Jupiter
expone las claves estáticas y resueltas de Address Lookup Tables y las cuentas
por instrucción, genera `account_identity_sha256` y el preflight incluye todas
las cuentas del mensaje en los snapshots dual-RPC. Se enlaza la identidad de
cuentas con el digest del estado observado. Esto prueba qué cuentas referencia
el mensaje, no que cada pool/vault sea semánticamente correcto.

**Progreso C12.5 — PR #437 fusionada (CI 7/7).** Jupiter valida cada
`routePlan.ammKey` contra la transacción unsigned, exige que el pool aparezca
en una cuenta de instrucción y comprueba mediante snapshots dual-RPC que es
una cuenta no ejecutable cuyo owner estable pertenece a la allowlist explícita
`PUMPPILOT_LIVE_ALLOWED_AMM_PROGRAM_IDS`. Esta lista se separa de la allowlist
de programas exteriores invocados, porque los AMM pueden ejecutarse vía CPI.
Es una comprobación parcial de identidad, no una validación semántica completa
de instrucciones/cuentas.

**Progreso C12.6 — PR #438 fusionada (`19a446de`, CI 7/7).** El preflight Jupiter exige que las
snapshots pre y post declaren acuerdo de estado entre proveedores, digest
SHA-256 válido recalculado sobre las direcciones y estados pre/post exactos,
slots válidos y separación ≤2 entre los dos RPC en cada fase. Rechaza
snapshots duplicadas o mal formadas y expone el quorum/slots en la evidencia.
Esto no convierte `exact_delta_ready` en verdadero: el snapshot pre-observado
y el estado post-simulado siguen sin probar que ambos pertenecen al mismo
bank. El gate same-bank/deltas exactos permanece cerrado.

**Progreso C12.7 — PR de captura CPI en preparación.** El preflight solicita
`innerInstructions` al simular la transacción BUY unsigned en ambos RPC.
Decodifica los índices de programa/cuentas de cada CPI contra el espacio de
claves completo de la transacción (incluidas las ALT resueltas), exige que
ambos proveedores devuelvan evidencia idéntica y enlaza cada `routePlan.ammKey`
con una CPI cuyo programa invocado coincide con el owner observado de esa pool
y cuyas cuentas incluyen la propia pool. Si falta la evidencia o no coincide,
el preflight falla cerrado. Esto demuestra el vínculo pool→programa ejecutado
en CPI, pero aún no decodifica el discriminador/datos de swap ni valida roles
de vaults/tokens/authority; no es una allowlist semántica completa y no cambia
`execution_ready=false`.


**Progreso C12.8 — PR #441 fusionada en `main` (CI 7/7; incluida en el historial previo).** Se añade
un decoder semántico fail-closed con IDL oficial de Pump y PumpSwap fijado al
commit `e244b35ba70864c029411e81ed1bbd4dee4d2926`. Cada hop Jupiter exige
identidad `ammKey`, input/output mints, discriminator de swap reconocido,
longitud y orden de cuentas exactos del IDL, user igual al taker, pool/bonding
curve en el rol correcto, programa invocado y event-authority PDA correctos,
token programs SPL/Token-2022, mint owners y token-account identities para
vaults y cuentas de usuario. También deriva y valida las ATAs canónicas donde
el IDL las define. El decoder vincula cada CPI a su hop y rechaza mints,
vaults, owners, autoridad o layouts inconsistentes.

La cobertura semántica actual es deliberadamente limitada a Pump bonding curve
y PumpSwap. Raydium, Orca, Meteora y cualquier otro AMM sin IDL y decoder
versionados se rechazan; no se infieren layouts a partir del label de Jupiter.
No se convierte en `execution_ready`: quedan same-bank pre/post deltas, SELL
simulado sobre el estado post-BUY, fees completas, Token-2022 epoch/config,
y conexión de productores a `assess_execution_readiness()`.

**C12 sigue abierto.** Faltan decodificadores versionados para los AMM restantes,
fees completos (network/priority/ATA/rent/Jito), una implementación de simulación
stateful Mainnet-fork verificable, reconciliación final y conexión de productores
a `assess_execution_readiness()`. Los snapshots de `simulateTransaction`
independientes no prueban un round-trip stateful.

**C12.9 — contrato de provenance (PR #487 integrada, CI head 7/7).** El
validador Mainnet exige una sesión stateful compartida, contexto y digest de
traza comunes, modo `sequential_fork`, BUY=0/SELL=1 y dos transiciones. Es
metadata necesaria, no prueba por sí sola ni conecta un productor Mainnet.

**C12.10 — traza stateful localnet (PR #488 abierta; CI en curso).** El backend localnet
captura el mismo conjunto de cuentas de usuario/payer/ruta en BUY y SELL,
incluidos pool/curve/vaults; calcula pre/post digests sobre el conjunto
completo, exige continuidad BUY post-state = SELL pre-state, genesis/payer/
account-set idénticos y persiste una traza ordenada e idempotente en el journal mediante la nueva
migración 075 (incluida en repo, pendiente de VPS). Esto fortalece la evidencia `paper_simulation_ready` y la auditoría de la
transición local. Sigue siendo `cluster=localnet`, con payer efímero, SPL
clásico y costes priority/Jito no representativos; no satisface C12 Mainnet ni
puede marcar `execution_ready`.

C12 sigue bloqueante: falta un productor stateful Mainnet-fork verificable,
conexión por venue, same-bank deltas, fees completas y reconciliación final.



1. Construir un contrato común de productor: identidad de mint/owner, ruta
   y fingerprint, transacción unsigned/hash, schedule de fees completo,
   contexto dual-RPC alineado, simulación y balances pre/post.
2. Pump curve: construir BUY y SELL exactos sobre estado coherente; incluir
   ATA/rent y fees reales de mensaje. Si no se puede clonar el estado de la
   curva de forma reproducible, mantenerlo como `research_only`.
3. PumpSwap: construir las instrucciones ligadas a la pool/vault exactas;
   simular BUY y luego SELL contra estado post-BUY, no contra snapshots
   independientes.
4. Jupiter: extender preflight con ruta SELL construida para la cantidad raw
   recibida y simulación sobre estado post-BUY; si el route clone no conserva
   el estado, no promoverlo a `execution_ready`.
5. Añadir tests de integración productor→validador por venue, negativos para
   fees incompletas, slots divergentes, mint/owner incorrectos, deltas no
   exactos, Token-2022 sin epoch/config y rent/ATA no observados.
6. Solo entonces conectar el resultado al gate PAPER. `execution_ready=true`
   no se deriva de quotes indicativas, simulación BUY aislada ni localnet.

### C13 — Ampliar el circuito localnet a Pump curve

**HECHO EN REPO — PR #425 (merge `6b29c68`, CI 7/7).** La intención C9 ya
transporta `route_venue` y dirección tipada: `pool_address` para PumpSwap,
`bonding_curve_address` para Pump. El productor Rust puede crear intención
Pump con StrategyInput y net quote coherentes; API valida la evidencia
observada, frescura, quorum, fee schedule, cantidades brutas/netas e
idempotencia. Worker y runner transportan/validan la misma ruta y fingerprint.

El manifiesto Pump verifica en dos RPC HTTPS independientes los owners y
datos de mint, bonding curve, WSOL, global, fee config, event authority y
vault ATAs; exige slots alineados y curva no graduada. La simulación se hace
en ledger exclusivo por intención, BUY→SELL, loopback únicamente. SPL clásico
es el único token program admitido; Token-2022 continúa bloqueado. La evidencia
de cadena deja `chain_costs.complete=false` y `execution_ready=false`.

**Pendiente operativo:** migraciones 072/073 y aceptación controlada en VPS,
tras completar Fase A y con autorización explícita. El worker sigue
desactivado por defecto. La aceptación localnet no acredita Mainnet
execution readiness ni autoriza signing/broadcast.

## 5. Fase D — Modo calibración PAPER y cohorte

**Estado: PENDIENTE.** La activación del modo calibración es una decisión
explícita aparte del usuario, tras despliegue (Fase A), reconciliación y
unpause. Implementar no es activar.

### Paso D1 — Activar el modo calibración

- Solo por SQL de operador con motivo. Caps (migración 068, `docs/CALIBRATION_MODE.md`):
  60 días · máx. 30 trades · máx. 1,0 SOL notional agregado · máx. 0,5 SOL
  pérdida realizada · 1 posición abierta · 0,1 % riesgo por trade · < 3 %
  pérdida diaria. Solo cuentas research, solo `EnterPaperResearch`, nunca
  `EnterPaper` ni LIVE.
- **Criterio de terminado:** modo activado por el operador con motivo
  registrado, y las primeras decisiones llevan la etiqueta
  `calibration_mode`.

### Paso D2 — Acumular la cohorte PAPER

- El learner exige ≥ 30 cierres por bucket y ≥ 2 periodos de 30 días para
  declarar una cohorte `consistently_profitable` / `losing`; con 0 cierres
  la cohorte es `unproven` y las entradas van a modo investigación con
  tamaño capado.
- El productor de edge (#402) ya alimenta `expected_gross_edge_fraction`
  solo con cohorte validada; sin cohorte sigue en `None`, fail-closed.
- **Criterio de terminado:** al menos un bucket con n ≥ 30 cierres, media
  neta > 0 y LCB HAC 95 % neto > 0 (mismo criterio que el walk-forward
  #395). Si ningún bucket lo cumple, se alarga la calibración; no se baja
  el listón.

## 6. Fase E — Activación LIVE (calibración de 2 meses)

**Estado: PENDIENTE.** Decisión explícita aparte del usuario. Decisión
vigente (9 dic 23:05–23:09 CET): **dos meses de calibración en LIVE, capital
inicial de 50–100 $, gestión de riesgo a criterio de Muse, apetito
moderado-agresivo** (prefiere arriesgar un poco para tener oportunidad de
beneficios). La implementación autorizada no es activación.

### Números de riesgo (de `docs/LIVE_CALIBRATION_RISK.md`, PR #387)

Fracciones del capital inicial; USD al punto de diseño de 100 $:

- Notional por trade: 10 % (10 $ a 100 $, 5 $ a 50 $).
- Posiciones abiertas máx.: 1. Exposición abierta agregada máx.: 10 %.
  Exposición por bucket: 10 %. Pérdida realizada acumulada por bucket: 20 %.
- Límite de pérdida diaria: 10 %.
- **Límite de pérdida total con halt automático: 50 %** (50 $ a 100 $, 25 $
  a 50 $). El halt total es un latch que sobrevive a los cambios de día y
  solo se limpia con `rearm` de operador con motivo (8–160 caracteres).
- Ventana de calibración: 60 días. Capital fuera de 50–100 $ se rechaza,
  nunca se recorta.

### Paso E1 — Activar LIVE

- Orden: `initialize` de riesgo + armado auditado + release del kill
  switch, cada uno con su motivo. Armar no habilita ejecución por sí solo;
  el release del kill switch es el último paso.
- **Criterio de terminado:** riesgo inicializado, LIVE armado con cluster
  explícito, kill switch liberado con motivo, y el primer trade solo entra
  por la puerta calibrada (edge validado o modo calibración, nunca por
  exención improvisada).

### Paso E2 — Operar los 2 meses y medir

- **Qué medir cada día:** fills, cierres, PnL realizado por bucket, edge
  neto observado vs. esperado, consumo de CU de Alchemy frente al
  presupuesto, salud del quorum (2/2), fallos de calibración.
- **Qué medir cada semana:** walk-forward actualizado con los cierres
  nuevos; buckets que ganan/pierden; si el edge neto out-of-sample se
  mantiene positivo por bucket.
- **Cuándo escalar:** solo con cohorte validada y edge neto positivo
  out-of-sample; subir el notional por trade dentro de los límites de
  riesgo, nunca por encima del 10 % sin decisión explícita.
- **Cuándo parar:** al tocar el halt total del 50 % (parada automática,
  latch); si el edge neto por bucket se vuelve negativo de forma
  consistente, volver a PAPER y re-calibrar; si reaparece un freeze de
  integridad, investigar antes de reanudar.
- **Si el edge no aparece:** alargar la calibración; no inventar edge, no
  bajar el listón de n ≥ 30 ni del LCB HAC 95 % > 0.

### C14–C16 — Estado de validación del collector (13 dic 2026)

- **PR #447:** integrada; habilita Yellowstone gRPC opcional para el proveedor
  A. El proveedor B conserva su camino independiente.
- **PR #448:** integrada en `main` (`b76ee080c45561123cc3eb84bbe00f05983338f3`, head `722dd5e44c177deee90c76950ab313e4a4747fa2`). Añade métricas de capacidad acotadas; falta validación operativa sostenida en VPS.
- **PR #449:** integrada en `main @ 1d25f579`. El probe read-only encontró
  3/3 bloques, 3/3 firmas y metadatos completos. Media de respuesta ~1.64 MB,
  latencia ~110 ms. En 15 minutos: 986 slots y 33,733 firmas candidatas
  (media 34.21/slot, mediana 31, p90 52, máximo 143). La reducción teórica
  de llamadas no es un resultado medido ni prueba que todas requieran hydrate.
- **PR #450:** `feat/provider-b-getblock-hydration`, abierta en draft, head
  `064db0252b18400596b4679d90291317f855bb95` (mergeable según último fetch).
  La función está
  desactivada por defecto (`COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED=false`),
  limita caché/respuesta/memoria, exige metadatos completos y cae a
  `getTransaction` ante fallos. No fusionar hasta CI completo en verde y
  revisión del diff; no desplegar ni habilitar sin medición controlada.

## 7. Puertas de decisión (el usuario decide; el agente no avanza solo)

| Puerta | Quién decide | Cuándo |
|---|---|---|
| Secuencia VPS (A1–A6) | Usuario, sí explícito en el chat por paso | Cuando avise `DONE expire` |
| Activación del modo calibración (D1) | Usuario, decisión explícita aparte | Tras Fase A |
| Activación LIVE (E1) | Usuario, decisión explícita aparte | Tras cohorte o decisión de calibrar en LIVE |
| Subir `--max-slot-gap` por encima de 32 | Usuario, decisión explícita aparte | Solo si el gap confirmado se mantiene > 32 |
| Escalar notional por encima del 10 % | Usuario, decisión explícita aparte | Solo con cohorte validada |
| Fusión de PRs con CI en verde | Permiso amplio de repo (9 dic 09:18 CET) | Siempre que la PR esté limpia y la CI en verde |
| Habilitar `COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED` | Usuario, decisión explícita aparte | Solo tras CI verde, despliegue aprobado y medición controlada |
| Ajustar pacing/capacidad RPC | Usuario, decisión explícita aparte | Solo con métricas de bytes, latencia, 429 y backlog |

## 8. Límites que no se cruzan

- Sin desplegar en la VPS, sin reiniciar servicios, sin escribir en la BD,
  sin despausar la cuenta y sin limpiar latches sin el sí explícito del
  usuario en el chat. El permiso amplio de repo no se extiende a la VPS.
- Sin armar LIVE, sin firmar, sin emitir ni mover fondos reales sin
  decisión explícita aparte del usuario.
- Sin secretos en el repo, en este documento, en los logs ni en el chat.
- Sin inventar fills, outcomes ni edge. Sin bajar el listón de la cohorte.
- Mantener el historial de merges existente. En PR nuevas, usar merge commit
  y exigir todos los jobs requeridos en verde; no asumir que un squash previo
  conserva el historial individual.
- No gastar los recursos gratuitos de ninguna plataforma: Alchemy como
  desempate/reserva con consumo medido, nunca como espejo completo del
  tráfico.

## 9. Referencias

- Runbooks y diseño: `docs/LOCALNET_PAPER_INTENT_DESIGN.md`,
  `docs/CALIBRATION_MODE.md`,
  `docs/LIVE_CALIBRATION_RISK.md`, `docs/SECURITY.md`,
  `docs/LEARNER_SNAPSHOT.md`, `docs/ALCHEMY_TIEBREAKER.md`,
  `deployment/VPS_DEPLOYMENT.md`, `deployment/TAILSCALE.md`.
- Diseño de Alchemy: `workspace/pumppilot-alchemy-integration-design-2026-12-10.md`
  (fuera del repo).
- Plan de desbloqueo de quorum: `workspace/your_files/pumppilot-quorum-unblock-plan.md`
  (fuera del repo).
- Informes del cerebro: `workspace/pumppilot-brain-*-2026-12-10.md` (fuera
  del repo).
- Revisión diaria PumpPilot: cada día a las 06:00, revisa `main`, PRs
  abiertas, CI por job y bloqueos; trabaja en lo que bloquee o se pueda
  mejorar; sin LIVE, fondos, firmas ni broadcast; sin cambios en la VPS sin
  sí explícito del usuario.


## 10. Seguimiento de trabajo — 12 dic 2026, actualización verificada

Estado de GitHub, no de VPS:

- **PR #452 y #453:** integradas previamente. #452 incorpora el modelo de coste por intento con estados landed success/failure/not-landed/unknown; meta.fee se cuenta una sola vez, los tips solo cuando se observan y rent deposit/refund se separan. El helper no autentica por sí mismo la identidad de proveedores: el caller debe aportar reconciliación dual real y conservar provenance.
- **PR #454:** integrada en main, merge commit b4921d97e684db0f5becb422a354b55bb2b4de9a; CI 7/7 verde. La señal de wash requiere ≥3 wallets round-trip, ≥80 % sell-through, sincronía temporal y ancestro común de funding SOL/WSOL confirmado por dos proveedores. Un patrón aislado de compra/venta no se etiqueta como wash. Los enlaces de funding no prueban titularidad común.
- **PR #455:** integrada en `main` (`20a421422a7fe6ea3e871fb9839c3606680373ba`). Reconcilia intentos fallidos finalizados, atribuye priority fee, incluye costes landed en el día correcto y bloquea BUY ante costes incompletos o intentos unresolved.
- **PR #450:** abierta en draft, head `064db0252b18400596b4679d90291317f855bb95`; flag `COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED=false`. No habilitar sin CI verde, revisión y prueba de carga controlada.
- **Costes all-in aún incompletos:** #455 añade evidencia transaction-bound para Jito tip y flujos de rent soportados (System CreateAccount/ATA y Token Close), dual-RPC y provenance. CreateAccountWithSeed y flujos no reconocidos siguen unknown. Priority fee depende de decodificación completa de Compute Budget; Token-2022 requiere evidencia de epoch/config. El quote path Mainnet aún no produce el contrato completo BUY→SELL; `execution_ready=false` permanece obligatorio.
- **Siguiente secuencia de código:** (1) cerrar C12 con productores venue-specific: transacción exacta, simulación BUY→SELL stateful, deltas same-bank, fees completas y conexión al validador; (2) completar flujos de rent no soportados y reconciliar rent bloqueado/refundido a través de varios intentos; (3) reconstruir métricas históricas netas desde journals reconciliados; (4) completar validación OOS con rugs, launches fallidos y tokens no vendibles. Mantener LIVE bloqueado.
- **Operaciones:** no se han realizado cambios en VPS, servicios, base de datos, PAPER pause/freeze, signing, broadcast ni activación LIVE. El HEAD de VPS sigue siendo el último comunicado, no una verificación actual.

La secuencia y las puertas de decisión de las secciones anteriores siguen vigentes; esta actualización no autoriza despliegue ni activación.


## 11. Seguimiento de trabajo — 13 dic 2026, PR #485 integrada

Estado verificado en GitHub; no acredita despliegue en VPS:

- **PR #482** integrada: reconciliación de historial de rent por dirección pública de cuenta, con cobertura completa explícita, secuencia depósito→refund y rechazos fail-closed ante historial incompleto o ambiguo. La salida del helper no se considera prueba de historial completo por sí sola.
- **PR #483** integrada: el validador de execution readiness exige contexto Mainnet y el mismo par de proveedores dual-RPC en blockhash, fee y simulación. Sigue siendo un validador; no hay productor Mainnet completo conectado.
- **PR #484** integrada: aclara que un manifiesto de rent no acredita cobertura criptográfica/completa del historial; `rent_history_complete=false` permanece hasta evidencia verificable.
- **PR #485** integrada en `main`, merge commit `84220b6f135f724c2cd25749e3f2c9baa2a4df97`. El P0 acceptance runner consume `paper_localnet_candidate_intents` y la observación de estrategia vigente, ejecuta un único intent con `PAPER_LOCALNET_WORKER_ONCE=true`, y usa una cuenta research única, separada de la cuenta PAPER de producción. El worker persistente sigue desactivado por defecto. El script valida BUY durable, recuperación, SELL, restauración del outcome e idempotencia; la ejecución real de esta aceptación en VPS sigue pendiente.
- CI del head de #485: run `49102184924`, 7/7 jobs correctos. El workflow push del merge commit (`49104317471`) terminó `cancelled`: 3 jobs correctos y 4 cancelados. Por tanto, el PR pasó 7/7 antes del merge, pero el workflow del merge SHA no acredita 7/7; no presentarlo como CI-green. La batería Devnet run `49104317431` terminó correctamente, pero su job de operación real quedó `skipped` tras el preflight read-only; no hubo swap Devnet.
- **C12 sigue abierto y bloqueante:** no existe todavía un productor Mainnet end-to-end conectado a `assess_execution_readiness()` que pruebe BUY→SELL stateful, deltas same-bank y schedule completo de costes por venue. Esta rama añade el contrato de provenance de sesión stateful compartida (BUY=0, SELL=1, contexto y digest de traza inmutables); no lo presenta como prueba por sí solo ni conecta un productor. Las PR #483/#484 endurecen evidencia y contabilidad, pero no habilitan `execution_ready` cuando falta cualquiera de esos datos.
- Auditoría de código tras #485: `collector/pump_instruction_builder.py::build_unsigned_swap_transaction()` compila una única instrucción de swap en una transacción legacy; `collector/live_order_preflight.py::simulate_dual_rpc()` simula cada transacción de forma independiente y no persiste el estado simulado. Por ello, dos llamadas BUY/SELL no prueban continuidad post-BUY. No fabricar `pre_state_sha256`/`post_state_sha256` ni adaptar snapshots independientes como si fueran una simulación secuencial.
- Diseño técnico pendiente para C12: productor por venue que obtenga un snapshot completo y coherente de cuentas desde el mismo contexto de slot, cree un entorno de simulación stateful reproducible, ejecute BUY y luego SELL sobre el estado mutado, extraiga balances y fees por transacción, y ate cada resultado a bytes/hash, ruta, slot, genesis y par RPC. Si la infraestructura no puede demostrar la continuidad del estado y la cobertura de costes, el venue seguirá bloqueado.
- **Siguiente secuencia de ingeniería:** (1) auditar el contrato y los productores actuales de quotes Pump curve/PumpSwap/Jupiter frente al esquema de `assess_execution_readiness()`; (2) implementar un productor venue-specific solo cuando pueda obtener transacción exacta y simulación stateful BUY→SELL, dual-RPC same-bank y fees completas; (3) añadir tests de integración productor→validador y casos negativos; (4) conectar PAPER solo después de pasar esos tests. Si un venue no permite reproducir el estado post-BUY, dejarlo `research_only` y no promoverlo a `execution_ready`.
- **Operaciones:** no se han aplicado migraciones 072/073, no se ha ejecutado el acceptance script en VPS, no se ha desplegado ni activado el worker, no se ha descongelado PAPER y no se ha armado LIVE. La VPS no está verificada en el merge commit.


## 12. Seguimiento de trabajo — 13 dic 2026, PR #488 y auditoría C12

**Estado verificado en GitHub:**
- PR #488 quedó integrada mediante el merge commit `e1e99fb472934bb1778d753fb921558f3bdbaf84`; la actualización de este seguimiento quedó en `main` mediante el commit docs `1e9459f80e22ca7dcbf52f164610a0fc7cd016ca`.
- CI del merge SHA: run `49108641942`, **7/7 jobs success**. La batería Devnet asociada terminó success como preflight; no se ejecutó un swap real.
- PR #488 integra la traza stateful localnet descrita en C12.10. La migración 075 está en el repositorio, pero no se ha aplicado en VPS.
- Esta verificación no acredita checkout/despliegue VPS ni aceptación operativa localnet.

**Auditoría del productor frente a `assess_execution_readiness()`:**
1. `collector/pumpfun_curve_quotes.py`: el productor persiste explícitamente `execution_ready=false`. El cálculo de round-trip es una cotización de reservas; la persistencia invoca la obtención de fee schedule, pero pasa network fees desconocidas (`None`) y no genera transacciones BUY/SELL firmadas/simuladas con deltas observados. No satisface el contrato del validador.
2. `collector/pumpswap_quotes.py`: rechaza pools especiales/boost no soportados y su quote path conserva network fees desconocidas en el flujo observado. El quote model no produce la pareja de transacciones ni la traza stateful exigida. No satisface el contrato.
3. `collector/live_order_preflight.py`: construye y simula la orden BUY en dos RPC, obtiene una cotización SELL indicativa separada y enumera como ausentes los deltas same-bank, la traza BUY→SELL stateful, el modelo stressed de costes completo y la simulación SELL fresca en el momento de salida. Devuelve `execution_ready=false`.
4. `collector/live_rpc.py::simulate_unsigned_on_two_rpcs()`: dos simulaciones independientes de `simulateTransaction` son stateless y el propio docstring declara que no prueban BUY→SELL stateful ni `execution_ready`.
5. `collector/execution_readiness.py`: exige en cada leg fees completas, blockhash dual-RPC, ATA/rent verificados, exact deltas, policy Jito explícita, y provenance `sequential_fork`; exige continuidad BUY post-state = SELL pre-state y misma sesión/contexto/traza. El validador solo valida el contrato, no produce ni autentica por sí mismo el contenido del fork.

**Bloqueo arquitectónico identificado (no parchear con metadata):**
- El validador exige `simulation.provider_count=2`, `provider_agreement=true` y dos `provider_ids` dentro de cada simulación stateful. Un fork secuencial reproducible es normalmente un único estado de ejecución local; los dos RPC Mainnet pueden atestiguar el snapshot fuente y sus slots, pero no convierten dos simulaciones stateless independientes en una misma ejecución secuencial. El contrato debe separar claramente (a) simulador stateful único y su traza reproducible, de (b) atestaciones dual-RPC del snapshot/identidad/slot/fee accounts. No etiquetar el fork local como Mainnet ni duplicar artificialmente el simulador para satisfacer el quorum.
- Los hashes de sesión/contexto/traza son referencias de provenance, no una prueba autónoma. El productor debe sellar un manifiesto canónico que permita recomputar hashes, enlazar bytes exactos de las transacciones, cuentas de ruta, snapshot inicial, mutaciones BUY→SELL y deltas/costes por transición.
- Un fork basado en `solana-test-validator --clone` puede servir como simulación de investigación/PAPER con genesis local y estado clonado limitado; por sí solo no es una simulación Mainnet dual-RPC ni demuestra integridad/cobertura completa de todas las cuentas y programas dinámicos. No debe promoverse a `execution_ready`.

**Siguiente trabajo C12, orden obligatorio:**
1. Definir y testear un contrato separado para `stateful_simulator_attestation` y `source_state_dual_rpc_attestation`; mantener genesis/cluster de cada ámbito explícitos y no intercambiables.
2. Definir el manifiesto canónico de fork y su verificación: snapshot inicial completo de cuentas de mensaje/ruta y fee config, hashes de transacciones unsigned exactas, orden de transiciones, pre/post account digests, balances raw y costes por leg; recomputación local de cada digest. Falta de cobertura → fail-closed.
3. Implementar primero el productor Pump bonding curve como `research_only`/PAPER fork, con BUY y SELL secuenciales sobre el mismo estado mutado. La salida debe declarar el alcance real de cuentas/programas clonados, rent/ATA y costes que no puedan modelarse.
4. Mantener el puente a `assess_execution_readiness()` desconectado hasta que el contrato diferencie simulación stateful y quorum de observación y hasta que el productor complete todos los costes exigidos. PumpSwap/Jupiter permanecen bloqueados hasta su propio productor.
5. Tests negativos: cuentas de ruta ausentes, digest/manifiesto alterado, transacción distinta del hash, transición fuera de orden, discontinuidad BUY→SELL, slots/fuentes dual-RPC divergentes, fee schedule stale/incompleto, rent/priority/Jito desconocidos y Token-2022 sin epoch/config.

**Operaciones:** sin despliegue VPS, sin aplicar migración 075, sin iniciar worker persistente, sin modificar pause/freeze, sin activar PAPER ni LIVE. `execution_ready=false` se mantiene para todos los productores actuales.


## 13. Repriorización P0 — baja latencia y Mainnet Shadow (14 dic 2026)

Se congela el desarrollo de nuevas funcionalidades Android/Kotlin/JNI y nuevas features Localnet. El foco pasa a instrumentar el camino Yellowstone→Rust, construir una ruta Rust gRPC de solo lectura y preparar Shadow Mainnet sin firma ni broadcast. La congelación es de desarrollo; no implica apagar servicios o cambiar cuentas del VPS.

- Auditoría: Yellowstone PublicNode ya existe, pero el consumidor está en Python, usa commitment confirmed, persiste en PostgreSQL, requiere hydration/corroboración RPC A/B y decodificación antes de alimentar la API. Rust construye StrategyInput desde el envelope interno autenticado.
- Cuello de botella adicional: el runtime Rust usa cliente HTTP síncrono y ciclo `PAPER_RECONCILE_INTERVAL_SECONDS` (default 15 s, rango 5–300 s). Ese ciclo también reconcilia ledger y learner; no reducirlo globalmente sin separar primero el event loop de candidatos.
- PR en preparación: baseline de latencia Yellowstone receive→persist→queue→queue wait→hydration A/B→decode/persist con p50/p95/max acotados, sin payloads ni firmas en métricas. Queda pendiente commit→API evidence→Rust candidate fetch/evaluation para cerrar el presupuesto end-to-end.
- Fast lane Rust será provisional y read-only: no sustituye quorum dual-provider, quote freshness, route identity ni costes completos. Commitment processed, si se prueba, sólo podrá anticipar prefetch; nunca autorizar ejecución.
- C12 sigue bloqueante: Jito tip-floor es una distribución de tips landed, no una probabilidad de inclusión; rent ATA es capital bloqueado hasta que se reconcilie su devolución; closeAccount requiere saldo cero y autoridad/extensiones válidas.
- Shadow Mainnet no crea fills ni firma/broadcast. Guardará mensaje unsigned/hash, simulación RPC, CU/logs/context slot, quotes por tamaño, escenarios de tip y resultados contrafactuales.
- 500 señales es un mínimo de muestra operativa, no prueba suficiente de rentabilidad: exigir walk-forward/OOS, LCB de expectancy neta positiva y reconciliación de intentos.
- LIVE permanece bloqueado. No se aplican migraciones ni se reinician servicios VPS en esta fase.


## 14. Actualización estratégica — 14 dic 2026: latencia, landed execution y Mainnet Shadow

### 14.1 Decisión de producto y criterio económico

La prioridad de PumpPilot deja de ser perfeccionar Localnet como proxy de Mainnet. El objetivo inmediato es medir y reducir el tiempo desde el evento real de Pump.fun hasta una decisión Rust, y demostrar la supervivencia de la ejecución: inclusión/landed, costes efectivos, slippage y salida vendible. La velocidad no es alpha si la transacción no aterriza o el round-trip neto es negativo.

La ruta de valor se mide como:
`slot/evento → recepción Yellowstone → identificación/decodificación → evidencia y quote → decisión Rust → construcción/simulación → envío (solo en fase autorizada) → landed/reconciliación`.
Cada tramo debe tener timestamps monotónicos y, cuando proceda, slot/contexto de proveedor. Separar latencia de proveedor, recepción local, cola, hydration, decode, API, fetch/evaluación Rust y latencia de ejecución. No convertir métricas parciales en una afirmación de latencia end-to-end.

El primer hito económico sigue siendo una operación LIVE BUY→SELL con beneficio neto realizado, después de todos los costes y reconciliada en cadena. Antes de eso, Mainnet Shadow debe producir evidencia contrafactual trazable; no es LIVE ni un fill contable real.

### 14.2 Prioridades y estado por bloque

| Prioridad | Bloque | Estado verificado | Objetivo / criterio de salida |
|---|---|---|---|
| P0 crítica | Ingestión Yellowstone directa Rust | PR #498 integrada en main: baseline Python instrumentado. PR #499: observador Rust gRPC separado, solo lectura, draft abierto; CI run `49188352639` completado en verde según comprobación de jobs. No está fusionado ni desplegado. | Comparación Python/Rust con cobertura del mismo flujo; medir p50/p95/p99 y pérdidas/reconexiones desde receive hasta decisión Rust. Después, fast lane Rust incremental; no retirar Python dual-RPC hasta demostrar paridad, integridad y recuperación. |
| P0 crítica | Costes all-in y supervivencia de ejecución | Parcial en repo; C12 bloqueante. Hay ledger/provenance de fees y rent en varios flujos, pero no existe productor Mainnet completo por venue que satisfaga `execution_ready`. Jito planner no está conectado al quote path. | Quote exacto BUY/SELL por tamaño y venue, prioridad dinámica, tip Jito, ATA/rent, Token-2022, CU, slippage, landed/failure y reconciliación; expected net value y break-even conservadores. |
| P1 alta (antes P2) | Mainnet Shadow con trazas reales | Diseño y observador aislado en progreso; pipeline operativo 24/7 no verificado. | Señales reales, mensajes unsigned/hash, quote y estado/slot, simulación etiquetada, CU/logs, tip scenarios y resultados contrafactuales; incluir launches fallidos, rugs y no vendibles. |
| P2 media | Localnet / C9-C13 | Harness y aceptación secuencial implementados en repo (#485/#488); aceptación VPS y migración 075 no verificadas. Worker de research opt-in y no debe confundirse con Shadow Mainnet. | Mantener solo regresión determinista, reproducción y pruebas de contratos. No invertir en nuevas features de Localnet salvo que desbloqueen una prueba concreta de seguridad o reproducibilidad. |
| P3 baja | Android / Kotlin / JNI | App/control y JNI existentes; no son el cuello de botella de rentabilidad actual. | Congelación de nuevas features y optimizaciones no críticas hasta completar el umbral Shadow/OOS indicado en §14.6. Mantener solo correcciones de seguridad/estabilidad necesarias. |

### 14.3 P0-A — Fast lane de ingestión Rust Yellowstone

- Programa objetivo Pump.fun: `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`. La identidad debe validarse contra instrucciones reales, incluidas las address lookup tables; no basta con que el programa aparezca en cualquier account key.
- PR #498, merge `ca9722247566ed982f5309bddc3ac1706e3733d5`: instrumenta el baseline del collector Python. Sirve para localizar costes por tramo, no demuestra aún latencia total ni mejora de rentabilidad.
- PR #499, rama `feat/rust-yellowstone-shadow-observer`, head `21e21cb535c5cdb22efd792990cce210ff99fcd1`: crate Rust/Tokio/Tonic aislado, filtro Pump.fun, commitment confirmed, verificación de identidad estática + ALT, muestras acotadas y métricas de latencia local post-recepción. No hidrata un segundo RPC, no decodifica semántica Pump/PumpSwap, no escribe DB, no genera intents/fills, no simula, no firma ni transmite. Sigue en draft y no se ha desplegado.
- No afirmar objetivo <50 ms ni prometer pasar de 400–800 ms a <50 ms sin medición. La primera métrica del observer solo cubre recepción→validación local, no red del proveedor ni decisión end-to-end.
- Validación A/B obligatoria: comparar eventos equivalentes con identificador efímero/hash protegido o método de correlación verificable, medir cobertura, duplicados, drops, reconnects, staleness y percentiles por tramo. No loggear firmas, payloads, cuentas ni tokens. Confirmar antes la cuota de streams simultáneos de PublicNode; no abrir una segunda conexión a ciegas.
- La ruta Rust inicial es shadow/read-only. Mantener Python dual-RPC como fuente de quorum e integridad hasta demostrar equivalencia; Yellowstone Rust de un solo proveedor no es segundo voto ni reemplazo del quorum.
- Salida de P0-A: baseline reproducible, comparación con mismo flujo, pérdida/cobertura aceptable, reconexión/staleness probados y decisión documentada sobre fast lane. Solo entonces diseñar el adapter de eventos hacia el runtime; no mezclar ingestión rápida con autorización de ejecución.

### 14.4 P0-B — Costes netos, break-even y landed execution

El cálculo por orden debe distinguir:
1. Coste económico realizado: protocol/creator/LP fees, priority fee realmente cargada, Jito tip realmente transferido, Token-2022 transfer fees, slippage/price impact y costes de fallos que efectivamente aterrizaron.
2. Capital temporalmente inmovilizado: rent-exempt de ATA/cuentas. No es pérdida ni coste económico si se recupera, pero sí cash requirement y coste de oportunidad. Registrar depósito, estado de cuenta, cierre y refund real por separado.
3. Coste desconocido: nunca sustituir por cero. Si falta fee schedule, prioridad, tip, rent history, extensión Token-2022, simulación o provenance, `execution_ready=false`.

Break-even:
`required_net_move = all_in_round_trip_cost / position_notional`.
Para un ticket de 0.1 SOL y coste económico ida/vuelta de 0.006 SOL, el break-even de costes es 6% antes de margen de seguridad y riesgo de ejecución. Es un ejemplo aritmético, no una tarifa universal de Pump.fun. Las tasas deben proceder de la configuración/estado real de cada venue y transacción.

La regla propuesta de EV ≥ 2.5× coste fijo se conserva como hipótesis de política para backtest y sensibilidad, no como constante validada ni garantía de rentabilidad. Debe compararse OOS con multiplicadores alternativos, distribución de pérdidas, incertidumbre del quote y probabilidad de no-landed/failed. El gate final usará EV neto conservador/LCB y límites de riesgo, no un múltiplo bruto aislado.

Jito:
- Medir distribución de tips de bundles/transacciones landed por slot/leader/condición, al menos p50/p75 y percentiles de cola; separar tip ofertado, tip incluido y transferencia observada.
- El tip planner existente no equivale a probabilidad de inclusión y no está conectado al quote path. No asignar tip=0 ni asumir que bundle evita todo coste de transacción fallida.
- Reconciliar cada intento por firma/landed status y metadata. Contar meta.fee y tip solo cuando realmente se materialicen; unknown bloquea nuevas entradas según los gates.

Priority fee y simulación:
- Obtener Compute Budget/CU price dinámico con fuente y frescura explícitas; registrar CU limit, CU consumidas, fee estimada y fee realmente cargada.
- `simulateTransaction` es evidencia contrafactual de esa simulación y estado/slot, no prueba de inclusión, ejecución real ni estado futuro. Guardar contexto, logs, unidades de cómputo y resultado; no convertir una simulación BUY y otra SELL independientes en una traza BUY→SELL stateful.

ATA / closeAccount:
- Obtener rent-exempt exacto según tamaño/extensiones/cuenta y estado del RPC; no hardcodear 0.00204 SOL como coste o reembolso universal.
- `closeAccount` solo cuando el saldo token sea cero y autoridad, estado y extensiones Token-2022 permitan el cierre. Acreditar refund únicamente tras observar y reconciliar la transacción landed y el delta lamport real.
- La devolución de rent recupera capital bloqueado; no debe inflar PnL ni expectancy. Registrar también los casos en que no se puede cerrar o el refund no se observa.

Salida de P0-B: productores específicos Pump bonding curve, PumpSwap y Jupiter cuando estén soportados; transacciones exactas; snapshot fuente atestiguado por dual-RPC; simulador stateful y traza BUY→SELL separados conceptualmente del quorum de origen; deltas raw por cuenta; fee schedule completo y fresco; fallos/landed y ledger reconciliado. Mantener C12 abierto hasta cubrir todos los campos del contrato y tests negativos.

### 14.5 P1 — Mainnet Shadow, no Localnet como sustituto

- Capturar señales de Mainnet 24/7 sin firma ni broadcast. Cada observación conserva timestamp, slot/contexto, fuente, identidad del programa/venue, datos de curva/pool, holders/riesgo, quote por tamaño, freshness, CU/logs de simulación, escenarios de prioridad/tip y resultado contrafactual.
- Etiquetar claramente `shadow_observation`, `simulated_execution` y `paper_fill`: no son equivalentes. No insertar fills/outcomes en ledger de PAPER como si hubieran sido ejecutados cuando solo se simuló.
- Simular con estado reciente y contexto verificable. Una simulación no demuestra landed ni elimina frontrunning/MEV. Registrar el error de predicción comparando después con el estado/mercado observado y, cuando existan, intentos landed reales autorizados.
- Incluir sesgo de selección: tokens que no se venden, rugpulls, launches fallidos, curvas agotadas, pools no soportados, quote stale, simulación revertida y oportunidades perdidas por latencia. No filtrar retrospectivamente casos adversos.
- Mantener dual-RPC quorum para integridad de estado/slots. Un observador Yellowstone PublicNode aislado no satisface el quorum.
- No desplegar migraciones 072/073 por número o antigüedad sin inspeccionar el manifiesto de migraciones, dependencias, estado de schema y backup. La migración 075 existe en repo según el último registro, pero no está acreditada en VPS. Ejecutar solo tras backup, preflight y autorización operativa expresa.
- Criterio de salida: pipeline sostenido, freshness y cobertura medidas, cero promoción de evidencia incompleta, trazas reproducibles, labels de resultado completos y dataset temporal OOS versionado.

### 14.6 Umbral de evidencia antes de reabrir Android/Localnet y LIVE

- Congelar nuevas features Android/Kotlin/JNI y expansión Localnet. Se permiten únicamente correcciones que afecten seguridad, integridad de datos, observabilidad crítica o bloqueos directos del objetivo.
- Reunir al menos 500 trades/observaciones de ejecución simulada en Mainnet Shadow, con entradas y salidas contrafactuales trazables. El número 500 es umbral mínimo de cobertura, no demostración estadística suficiente por sí solo.
- Exigir walk-forward temporal y OOS no contaminado, cohortes por venue/tamaño/régimen, inclusión de launches fallidos y no vendibles, expectancy neta positiva después de costes all-in, LCB 95% neto > 0 y estabilidad fuera de muestra. Mantener controles de leakage, survivorship bias y selección por latencia.
- La cifra de 500 no sustituye el tamaño muestral requerido por potencia/varianza ni la validación por subgrupos. Si el LCB no es positivo o hay cobertura insuficiente, ampliar la muestra y mantener congelación.
- Solo tras cumplir los gates se reevalúa la prioridad de Android/Localnet. Esto no activa LIVE.
- LIVE requiere una decisión manual posterior y separada del usuario, gates auditados, cuenta/cluster/riesgo validados y plan de parada. El rango 0.02–0.05 SOL por trade es una propuesta de micro-capital para una fase futura, no autorización ni tamaño aprobado. No firmar ni emitir hasta consentimiento explícito en ese momento.

### 14.7 Plan operativo de 14 días (ventana de trabajo, no promesa)

1. Días 1–2: cerrar PR #499 con Cargo.lock versionado, CI completo, revisión de diff y actualización de rama base; mantener draft hasta reproducibilidad. Verificar límites de streams PublicNode antes de cualquier arranque.
2. Días 2–4: desplegar solo observer read-only tras aprobación operativa, medir baseline Rust/Python y correlación de eventos; no activar fast lane de ejecución.
3. Días 3–7: cerrar el diseño de telemetría Shadow y auditoría C12; desglosar quote/costes por venue y completar los productores posibles sin rebajar gates.
4. Días 5–10: implementar el pipeline Mainnet Shadow, persistencia de trazas y etiquetado de outcomes adversos; validar límites de carga, retención y freshness.
5. Días 8–14: comenzar cohorte Shadow, walk-forward/OOS y análisis de EV neto por tamaño/venue; informar cobertura real. No declarar rentabilidad hasta superar los criterios estadísticos.
6. LIVE no forma parte de una fecha automática del plan; solo se considera después de superar todas las puertas y recibir autorización manual explícita.

### 14.8 Estado de partida y actualización continua

Estado a 14 dic 2026, solo evidencia de GitHub/documentación:
- **P0 ingestión:** baseline Python (#498) fusionado. Observer Rust (#499) implementado y CI verificado en verde (run `49188352639`), pero sigue abierto/draft; Cargo.lock generado como artefacto CI y aún no versionado. No desplegado, sin stream Rust en VPS y sin comparación A/B operativa.
- **P0 costes/ejecución:** parcialmente implementado en librerías/ledger, pero C12 no cerrado; no hay productor Mainnet BUY→SELL completo ni quote path con Jito/priority/rent/Token-2022 todo reconciliado. `execution_ready=false`.
- **P1 Shadow:** no acreditado activo 24/7 en VPS; el observer no es todavía pipeline Shadow ni genera fills.
- **P2 Localnet:** aceptación #485/#488 disponible en repo; ejecución VPS y migración 075 sin confirmar. No expandir features.
- **P3 Android:** congelación de nuevas features activa por decisión de prioridad.
- **VPS:** no se ha verificado checkout/despliegue de estos commits; estado de servicios, migraciones y PAPER pause/freeze debe comprobarse en host. No inferir que CI/merge actualiza la VPS.
- **LIVE:** signing/broadcast y movimiento de fondos siguen deshabilitados; no hay autorización para activar.

Actualizar esta sección al alcanzar cada criterio de salida: fecha, commit/PR, CI por job, evidencia operacional, métricas p50/p95/p99/cobertura, migraciones realmente aplicadas y resultados OOS. Marcar un hito como completado solo con evidencia reproducible; separar siempre estado de repo, CI y VPS. No borrar el historial ni cambiar `execution_ready=false` por conveniencia.


## 14 dic 2026 — Ultra Fast: estado de implementación

- PR #517 fusionada: monitor Jito regional de solo lectura (getTipAccounts), opt-in y desactivado por defecto. CI completo verde tras reintentar el job Android que recibió HTTP 429 de Maven Central.
- El sondeo regional mide RTT; no selecciona ni envía bundles. La política Jito #471 continúa siendo planning-only y no se transforma en un sender.
- Las métricas #502/#503/#504/#506/#507/#508/#511/#513 están integradas. La caché PDA solo cachea derivaciones deterministas.
- Pendiente del paquete Ultra Fast: señal processed de prefetch separada de evidencia confirmed, canal de wakeup collector→Rust con PostgreSQL durable y polling de respaldo, límites de carga y benchmark end-to-end p50/p95/p99. No afirmar objetivo 100–150 ms ni slot_offset ≤1 sin medición.
- No se aplica globalmente el intervalo RPC de 50 ms ni concurrencia 12 propuestos en el documento: pueden agravar 429, WAL y colas. La configuración de producción no se altera automáticamente.
- LIVE, firma y broadcast siguen bloqueados. Ningún wakeup puede crear un intent autorizado, fill ni execution_ready.

## 14 dic 2026 — Auditoría e integración por fases de ULL + Adaptive Profit Pack

### Aceptado como dirección técnica
- Persistir TradeEvent de Pump.fun desde la misma transacción ya hidratada por el worker: importes, reservas post-trade y fees por observación/proveedor, sin RPC adicional.
- Mantener la evidencia por proveedor y la idempotencia (signature, event_index, provider_id). El estudio solo podrá consumir eventos cuya evidencia crítica esté corroborada.
- Añadir un estudio de edge separado de PAPER/LIVE: simulación con delay de slots, split cronológico por mint, selección de wallets exclusivamente en train, control aleatorio y LCB HAC unilateral.
- Incorporar primitivas Rust puras de hot path (decoder, mirror, histogramas) y métricas de embudo. No conectarlas a autorización hasta validar paridad y reconciliación.

### Correcciones obligatorias antes de aceptar el código del paquete
1. edge_event_study.py usa DISTINCT ON(signature,event_index) ordenado por received_at, pero no exige igualdad entre proveedores ni detecta conflictos; puede elegir arbitrariamente una observación divergente.
2. El estudio ignora fee_basis_points, creator_fee_basis_points, fee, creator_fee y block0_fee almacenados en TradeEvent; aplica un CostModel fijo. Por tanto, su etiqueta cost-exact no está demostrada y no puede emitir paper_candidate utilizable hasta incorporar schedule/fees observados y costes de ejecución completos.
3. La fuente del estudio solo contiene mints con TradeEvent; no representa por sí sola launches sin trades, transacciones fallidas ni tokens no vendibles. Debe cruzarse con first-seen/launch checkpoints y resultados de ejecución para evitar survivorship bias.
4. La migración 076 todavía no persiste transaction_index; por tanto, eventos de distintas transacciones del mismo slot no se pueden ordenar de forma determinista. CurveMirror necesita incorporar ese dato desde Yellowstone/raw notification, además de política de gap/resync verificable y freshness basada en slot/heartbeat antes de servir cotizaciones.
5. ExitEngine::on_observation marca el TP como completado y puede marcar el motor cerrado antes de que el caller confirme el fill. Hay que convertirlo en directiva pendiente y confirmar el avance solo tras fill PAPER persistido/reconciliado.
6. SizingPolicy no debe sustituir la política de riesgo actual: con el multiplicador/riesgo research vigente rechaza tamaños por debajo del mínimo de costes. Solo se conectará cuando las entradas usen costes all-in observados y exista una política explícita para tamaño mínimo y exposición.
7. DiscountedThompson, FTRL y Page-Hinkley no se conectan aún: falta snapshot/restore durable y la garantía de que reciben exclusivamente ClosedTradeOutcome conciliados. NetEdgeLearner sigue siendo el gate de permiso; los nuevos learners nunca pueden abrirlo.
8. El benchmark del paquete es sintético y mide CPU local; no demuestra latencia Yellowstone→PAPER ni objetivo 100–150 ms.

### Secuencia de integración segura
- Fase A (PR #519, parcial): migración 076, decoder Python de inner TradeEvent y persistencia opt-in desde transacciones ya hidratadas; queda el decoder Rust y la paridad cruzada. CI debe quedar verde antes de merge.
- Fase B: estudio de edge con consenso multi-provider, fees observados y costes completos; mantener insufficient_evidence como resultado por defecto.
- Fase C: mirror/latency/decision funnel con pruebas de gap, resync, orden, parity y benchmark; sin autorización directa.
- Fase D: conectar salidas y sizing a cotizaciones netas frescas y fills PAPER confirmados.
- Fase E: learners adaptativos solo después de persistencia y restauración probadas de outcomes cerrados/reconciliados.

PAPER y LIVE no se habilitan por esta auditoría. execution_ready no cambia. Ninguna configuración de VPS se altera automáticamente.

## 14 dic 2026 — ULL Fase A: orden determinista de transacciones

- **PR #520 fusionada** en `main`: `5afff9a013f696d2c3acf4b1f8b037071fceea8a`. CI `PumpPilot CI` run `49281072004` completado en verde en los jobs Rust, Collector, PostgreSQL, Compose, Virtual Lab, Devnet y Android.
- Verificado en el proto local `collector/yellowstone_proto/geyser.proto`: `SubscribeUpdateTransactionInfo.index` es el índice de transacción dentro del bloque (uint64). No se infiere desde timestamps, firmas ni orden de recepción.
- Migración 077 añade `transaction_index` nullable a `collector_raw_notifications` y `collector_pump_trade_events`, más índice de replay por `(mint, slot, transaction_index, event_index)`.
- El collector persiste el índice de Yellowstone PublicNode y lo propaga a TradeEvent solo cuando `COLLECTOR_PERSIST_TRADE_EVENTS=true`. Observaciones RPC sin posición verificable conservan `NULL`. Se valida el rango compatible con PostgreSQL BIGINT.
- **Alcance:** evidencia y ordenación únicamente. No crea quorum, quotes, fills ni autorización. La migración 077 no se ha aplicado en VPS; el cambio no está desplegado. `execution_ready=false` permanece sin cambios.
- **Siguiente:** cerrar el estudio de edge con consenso multi-provider, fees observados y control explícito de sesgo de supervivencia; después corregir y probar CurveMirror/ExitEngine antes de conectar cualquier hot path. Learners nuevos y sizing siguen desconectados de autorización.


## 15. P0 urgente — bloqueo de entrada, replay y sizing (14 dic 2026)

Issue de seguimiento: [#500](https://github.com/UEPceo/PumpPilot/issues/500).

### Diagnóstico confirmado
- `engine/src/strategy.rs::evaluate_entry` encadena siete etapas estrictas; cobertura dual-provider y grafo requieren 100%, la demanda requiere umbrales de compradores y señales first-block/wash/sniper conocidas, y la ejecución requiere quote de salida fresca, profundidad, impacto, costes y edge.
- `engine/src/strategy_input_builder.rs` fuerza WATCH si falta cualquier componente/evidencia crítica. Es correcto mantener ese comportamiento; el fallo operativo está en que los productores no completan el contrato.
- `collector/market_replay.py` es un replay indicativo de snapshots DEX Screener. Su simulación de comisiones/slippage no equivale a quote de ejecución ni a fill on-chain. Los campos ausentes no deben convertirse en false/0.
- `engine/src/market.rs::position_size_with_costs` calcula tamaño por pérdida al stop más coste proporcional. El límite research del 0.1% reduce el presupuesto de pérdida, no es un límite de notional. La política LIVE de 10% se refiere a notional máximo y permanece separada.

### Cambio inicial implementado en la rama `fix/p0-entry-replay-sizing-diagnostics`
- `collector/replay_features.py` ahora expone `rust_gate_status` con estados PASS/FAIL/UNKNOWN para señales históricas disponibles y campos que no pueden derivarse del event stream.
- First-block external buyers, snipers, wash detection, holder distribution, size-specific sell quote, pool depth, all-in cost y net edge se conservan explícitamente como UNKNOWN.
- `rust_entry_eligible` permanece siempre false para este tipo de replay snapshot/evento; no se autoriza convertirlo en una entrada Rust.
- Tests añadidos para demostrar que aun con quorum y compradores suficientes, la ausencia de first-block/wash/quote/cost/edge sigue bloqueando elegibilidad.

### Pendiente antes de considerar P0 resuelto
1. Instrumentación PASS/FAIL/UNKNOWN dentro de la decisión Rust y sus superficies de observabilidad, con fuente/edad/slot por gate.
2. Productores reales para first-block (slot + transaction index), wash/sniper (metodología versionada), holders y quote size-specific; sin inferencia positiva por ausencia.
3. Separar el resultado indicativo del snapshot replay del gate de rentabilidad ejecutable y añadir exclusiones/razones de cobertura.
4. Dimensionamiento PAPER research que exponga riesgo al stop, coste fijo/variable, break-even y SKIP por ticket económicamente inviable; no elevar riesgo para forzar entradas.
5. Tests completos Rust/Python, walk-forward OOS y CI verde.

Estado: diagnóstico y primera protección de evidencia histórica portados a `fix/p0-entry-replay-sizing-diagnostics-v2`; pendiente CI de la portación. No fusionado ni desplegado. PAPER no se ha reanudado y LIVE sigue desarmado.

### 15.1 Avance de implementación (14 dic 2026, continuación)
- PR #501 incorpora `diagnose_entry_gates()` en Rust con estados tipados PASS/FAIL/UNKNOWN para integridad de proveedores, grafo, riesgo de token/launch, demanda orgánica, estructura de precio, salida/costes, edge y riesgo de cuenta. UNKNOWN no modifica ni autoriza la decisión; el evaluador original sigue fail-closed.
- Tests Rust añadidos: wash desconocido se clasifica UNKNOWN; wash observado positivo se clasifica FAIL; quote ausente se clasifica UNKNOWN y la decisión permanece WATCH.
- El replay de snapshots se marca en su informe como contrafactual no ejecutable y no autorizado para Rust. Tests verifican que esa etiqueta no se pierda.
- `collector/strategy_evidence.py` ya contiene cálculo estricto de holder concentration, first-block y primeros tres slots, funding clusters y wash round-trips. El bloqueo restante está en la cobertura/completitud del input y su productor persistente (launch checkpoints / event hydration), no en inventar heurísticas nuevas. No se debe cambiar UNKNOWN a false.
- CI del branch original completado en verde (run 49193627773), pero quedó desfasado respecto a `main`; la portación a la rama v2 requiere un CI nuevo antes de merge.

### 15.3 Hallazgo adicional de integridad de slots
- La lectura de `collector_slot_coverage` existe en `collector/strategy_evidence.py`, pero la auditoría del repositorio no ha encontrado ningún productor que inserte/actualice esa tabla. El esquema por sí solo no genera cobertura.
- Por tanto, `_slot_covered()` no puede obtener cobertura real desde la ruta normal; first-block/sniper/wash/creator-rug permanecen UNKNOWN cuando dependen de esa cobertura. No se debe fabricar `complete=true` a partir de heartbeats ni de ver una firma en un único proveedor.
- Para cerrar esta dependencia hace falta un productor dual-RPC que compare el bloque confirmado por slot (hash y conjunto completo de firmas), coteje las transacciones Pump/PumpSwap observadas por ambos proveedores con las notificaciones crudas y compruebe que el estado de decodificación de todas las notificaciones de interés es terminal. Si falta cualquier comprobación, persiste `complete=false` con causa de gap.
- La auditoría CI del run 49193019638 detectó una regresión de compatibilidad en el informe replay (`execution_quote` omitido). Se restauró explícitamente como `false`; también se corrigió el test async para que unittest lo ejecute realmente.
- El diagnóstico Rust se afinó: un mercado/launch incompleto ahora se clasifica UNKNOWN, mientras que un creator fast-sell observado se clasifica FAIL. Se añadieron tests para ambos casos.

### 15.2 Trabajo aún abierto
1. Conectar los diagnósticos Rust a la observabilidad del daemon/API para cada candidato, incluyendo fuente y edad de los componentes. La función diagnóstica no constituye todavía un dashboard ni persistencia.
2. Inspeccionar y corregir el productor de `launch_checkpoints` y la hidratación de eventos para aportar cobertura slot-index exacta a `first_block_events`; verificar que el conjunto está completo y dual-provider antes de producir conteos.
3. Auditar el productor de holder samples y route quotes: confirmar supply/owners, timestamp, slot, mint/program, tamaño exacto y ruta de salida. Sin cobertura completa, seguir UNKNOWN.
4. Implementar wash detection solo cuando el historial de swaps/round-trips y los funding links cubran la ventana completa; versionar el detector y conservar evidencia usada.
5. Sizing: no hay actualmente un campo de coste fijo absoluto ni de mínimo ticket en `AccountRisk`. No se introducirá un umbral arbitrario. Primero propagar el coste fijo observado (network/priority/Jito/rent no recuperable/fees) por tamaño y calcular el mínimo notional que cubra costes + margen; si excede el presupuesto de riesgo/exposición, SKIP. El límite 0.1% research sigue siendo pérdida máxima presupuestada, no notional.
6. Ejecutar pruebas de Rust/Python y CI completo; luego evaluar con datos reales. No merge ni deploy hasta que todo esté verde y revisado.

No se rebajaron los umbrales de entrada, no se cambió la política LIVE y no se habilitó ejecución.

### 15.4 Cierre de la recuperación de la PR #501 (28 dic 2026)
- Auditoría de recuperación: el contenido sustantivo de la rama `fix/p0-entry-replay-sizing-diagnostics` ya estaba en main desde el commit directo `fdbd23e4` (14 dic 2026): `collector/replay_features.py`, `collector/market_replay.py` y sus dos ficheros de tests son byte-idénticos a la cabeza de la PR, y `diagnose_entry_gates` vive en `engine/src/strategy.rs` en una versión posterior más afinada (desacuerdo observado = FAIL aunque falte el segundo proveedor; grafo sin filas = UNKNOWN). La PR #501 se cierra como superseded, sin fusionar su rama.
- Lo que faltaba y se integra con la PR de recuperación (enlazada en el expediente de integridad): motivos explícitos por gate en el diagnóstico Python (`rust_gate_diagnostics` junto al mapa `rust_gate_status`) y el fin del último veredicto binario de replay: el `profitability_gate` de `collector/market_replay.py` y de `collector/strategy_research.py` pasa a PASS/FAIL/UNKNOWN con `profitability_gate_reason`, vía el módulo canónico `collector/tristate_verdict.py`. Muestra incompleta, datos de salida no resolubles o estadística indefinida = UNKNOWN con la pieza ausente nombrada, nunca «fail».
- Invariante intacto: todo vive en diagnóstico/investigación. Ninguna vía de autorización nueva, `assess_candidate` y la ruta PAPER sin cambios, y `rust_entry_eligible` sigue siempre false para el replay de snapshots.



## 14 dic 2026 — P0 diagnóstico de gates y replay histórico

- **PR #522 fusionada** en `main`: `fdbd23e4b86d0e041aa1e9c4df85c4aa0b46ed21`. CI completo en verde (Rust, Compose, Virtual Lab, Devnet, Android, Collector y PostgreSQL).
- La evaluación Rust expone estados de evidencia PASS / FAIL / UNKNOWN para diagnosticar gates; los datos históricos de snapshots se etiquetan como contrafactuales no ejecutables y no autorizados por Rust.
- Evidencia ausente (first-block, sniper/wash, holders, cotización por tamaño, profundidad, costes all-in y net edge) permanece UNKNOWN. No se han reducido umbrales, no se ha creado un productor de evidencia y no se autoriza ninguna entrada por este cambio.
- PAPER permanece fail-closed; LIVE desarmado. Sin despliegue VPS.
- **PR #521 fusionada** en `main`: `8e6e3589f13686ac4b15580f851eaf0aebfb28df`. CI run `49282358738` completado en verde, incluido Android. El backfill idempotente rellena `transaction_index` solo cuando el valor previo es NULL y llega un índice Yellowstone válido; nunca sobrescribe una posición existente.


## 14 dic 2026 — P0 productor de cobertura dual-RPC de slots

- **PR #523 fusionada** en `main`: `67e99d5844fc91b0a0f761b120acf90d7abfdc2e` (squash). CI run `49287071335` completado en verde: Rust, Collector, PostgreSQL, Compose, Virtual Lab, Devnet y Android.
- Añade un worker acotado que consulta bloques confirmed de ambos proveedores para slots de lanzamiento y los dos slots siguientes.
- La cobertura solo puede ser completa si coinciden blockhash, parentSlot y el conjunto íntegro de firmas; además, cada par firma/programa observado debe tener notificación raw terminal de ambos proveedores.
- Errores de transporte no borran evidencia previamente verificada. Discrepancias, metadata incompleta o lookups versionados sin loadedAddresses mantienen cobertura incompleta.
- El worker no crea fills ni quotes y no modifica gates, permisos PAPER ni LIVE. **Fusionado en el repositorio, aún no desplegado ni verificado en VPS.**
- La cobertura completa habilita únicamente el cálculo de evidencia first-block/wash que ya consume `strategy_evidence`; no convierte UNKNOWN en PASS cuando faltan eventos, feeds o metadatos.
- Siguiente: desplegar solo tras completar la secuencia de mantenimiento VPS; medir slots completos/incompletos, latencia, consumo RPC y cobertura real antes de considerar cualquier cambio de gates.


## 14 dic 2026 — Retención de raw notifications: timeout operativo

- El intento manual `python -m collector.raw_retention` desde el contenedor `collector` terminó con `asyncpg.TimeoutError` en `expire_stale_pending_notifications`, durante el `UPDATE ... RETURNING` de la primera fase. No se confirmó expiración ni borrado; tratar el resultado como **sin cambios confirmados**.
- La tabla sigue dominando el uso de disco. El último inventario aportado muestra 7.421.139 `failed_transaction` (~7.046 MB), 6.268.952 `pending` (~10.029 MB) y 5.386.095 `no_matching_instruction` (~3.855 MB). El índice parcial de pending existe; el índice de retry fairness tiene solo 8 scans, pero no se elimina ningún índice basándose solo en `idx_scan`.
- La CLI one-shot usa `command_timeout=20s` y el lote de expiración predeterminado es 5.000. El timeout puede deberse al plan/volumen/contención; falta medir `EXPLAIN` y locks antes de cambiar índices o lanzar otra escritura.
- Próximo paso: inspección de plan sin ejecutar escrituras, actividad/locks y conteo de pending antiguos; después ajustar el trabajo a lotes pequeños, `SKIP LOCKED`/índice de orden temporal si el plan lo justifica. No ejecutar `VACUUM FULL`, no borrar índices y no podar volúmenes Docker mientras no haya espacio temporal y ventana de mantenimiento verificados.
- Los cambios de retención no deben tocar eventos TradeEvent, quotes, ledger PAPER ni outcomes reconciliados. Mantener el collector en funcionamiento salvo ventana de mantenimiento explícitamente coordinada.
## 14 dic 2026 — FTRL y flujo durable de TradeEvent

- **PR #534 fusionada** en main: 1d74f349fba14122036c1c58fd124a6888449b22. Añade FTRL-Proximal prequential para probabilidad de victoria, con predict-before-update, features timestamped no posteriores a la entrada, deduplicación, límites y snapshot/restore versionado. Es una señal auxiliar, no expected net edge; no modifica gates ni está conectada al daemon. Solo admite outcomes cerrados/reconciliados.
- **PR #532 cerrada sin merge** por rama documental desfasada. Su actualización fue sustituida por #536.
- **PR #535 fusionada** en main: 2f0331e504f0a20e4b2999c68ecae8f43931c004. Persiste fee_recipient y expone GET /internal/v1/runtime/trade-events autenticado por HMAC, con quorum exacto de dos proveedores, heartbeats frescos, transaction_index Yellowstone y paginación keyset.
- **PR #537 fusionada** en main: da0db7d9c7784c3b2932b033baee6bb36355b8bb. Conecta el feed con el daemon Rust mediante journal PostgreSQL append-only, cursor transaccional, replay inicial y CurveMirror. Añade detección de discrepancias entre proveedores y slots con cobertura explícitamente incompleta; los eventos sin transaction_index bloquean el avance hasta hidratación. El mirror está limitado a 50.000 mints mediante índice de eviction O(log N).
- **PR #538 fusionada** en main: 7164d4946a17b8a825efdf135d2187654f4842c3. CI run 49348912622 completado con los 7 jobs en verde: Rust, PostgreSQL/API, Collector, Android/APK, Compose, Devnet y Virtual Lab. Añade snapshot durable latest-per-mint, contador transaccional y lectura keyset HMAC autenticada; el daemon restaura el mirror desde ese snapshot en lugar de reproducir el journal histórico completo.
- **Estado de integración:** Collector → feed dual-provider → journal durable → snapshot por mint → CurveMirror está implementado en main. El flag PAPER_TRADE_EVENT_FEED_ENABLED permanece false por defecto y no se ha desplegado en VPS. El mirror aún no alimenta StrategyInput ni decisiones de entrada/salida; no crea PAPER fills ni autoriza ejecución. La cobertura de slot ausente sigue siendo UNKNOWN; rollback de forks y backfill histórico completo no se consideran resueltos.
- El journal append-only conserva todo el historial para auditoría; el snapshot de recuperación está acotado a las últimas 50.000 mints. La invalidación de snapshots ante rollback/revisión de cobertura debe completarse antes de activar sostenidamente el feed.
- **No se ha desplegado en VPS**, no hay PAPER E2E aceptado, no se han demostrado fills con coste completo ni edge neto OOS. execution_ready=false se mantiene hasta completar costes, simulación y validación exacta de deltas. LIVE signing/broadcast permanece deshabilitado.

### Próximos pasos técnicos inmediatos

1. Integrar CurveMirror en StrategyInput como evidencia observacional con provenance, slot/frescura y reglas explícitas de UNKNOWN; nunca convertirlo directamente en quote ejecutable ni autorización de entrada.
2. Implementar invalidación/reconstrucción de snapshots ante fork rollback, discrepancias tardías y backfill de slots.
3. Probar staging con dos proveedores independientes, reinicios, páginas concurrentes, safe-prefix, gaps y restauración snapshot/journal.
4. Conectar FTRL únicamente tras persistir features en el instante de entrada y outcomes reconciliados; comparar prequential contra baseline sin leakage.
5. Completar PAPER E2E con quotes/costes completos y ledger reconciliado; exigir cohorte ≥300 trades cerrados y edge neto OOS antes de reconsiderar LIVE.

**Estado:** #534, #535, #537 y #538 fusionadas. El primer tramo durable Collector→Rust→CurveMirror está en main, optimizado para reinicios y opt-in. Sin despliegue VPS; PAPER fail-closed y LIVE desarmado.


## 20 dic 2026 — P0 diagnóstico de gates y sizing PAPER con costes fijos

- Se mantiene la clasificación por gate PASS/FAIL/UNKNOWN; el daemon ahora adjunta también el resumen por candidato (pass, fail, unknown, total) junto al detalle de razones. UNKNOWN sigue siendo WATCH y no se transforma en rechazo positivo ni autorización.
- Se corrige el sizing económico: hasta ahora SizingInput tenía fixed_round_trip_cost_sol, pero el caller lo fijaba a 0.0. El modelo de sizing separa ahora la pérdida variable de ruta/venue/slippage de los costes fijos BUY+SELL (network, priority y Jito) medidos en el quote PumpSwap dual-RPC.
- El límite de pérdida incluye stop + coste variable + coste fijo. El notional mínimo factible es el máximo entre el mínimo del quote y el tamaño que cubre los costes fijos con el edge bruto menos costes variables y buffer. Si el intervalo entre mínimo viable y cap de riesgo/exposición está vacío, el resultado es SKIP/REJECT; no se aumenta el presupuesto.
- En research PAPER, sin edge validado, no se declara rentabilidad ni se crea un umbral de edge ficticio; los costes variables y fijos observados sí consumen el mismo presupuesto de riesgo de 0,1%.
- Rent ATA recuperable sigue siendo requisito de cash completeness y no se cuenta como pérdida económica. La ruta Jupiter fallback conserva su fracción all-in existente cuando no hay desglose fijo/variable verificable; no se inventa una descomposición.
- Añadidas pruebas para descomposición de costes PumpSwap, sensibilidad del fijo al reducir notional, límite de riesgo incluyendo fees, coste fijo que agota presupuesto y mínimo viable superior al cap.
- Este cambio es exclusivamente de lógica PAPER y observabilidad: no modifica los gates de entrada, límites de riesgo, política LIVE, firma, broadcast, ni migraciones. Pendiente CI completa antes de merge.

- Ajuste adicional de semántica diagnóstica: el rug-pull screen bloquea tanto por riesgo observado como por evidencia incompleta. El resumen ahora clasifica High/Critical observado como FAIL y cobertura incompleta como UNKNOWN, sin alterar el bloqueo efectivo del evaluador. Tests separan creator sell crítico de holders desconocidos.

- Contrato exacto de tamaño PAPER: la evaluación PumpSwap (impacto de ruta, reserva de slippage y desglose de fees fijos) usa el input exacto `PAPER_QUOTE_SIZE_LAMPORTS`. El sizing limita tanto `max_position` como `minimum_notional` a ese mismo importe, por lo que solo acepta exactamente el notional cotizado; si el límite de estrategia/riesgo/exposición queda por debajo, rechaza. Se añaden pruebas deterministas de invariantes de riesgo en una rejilla de parámetros y de rechazo cuando el cap no alcanza el tamaño cotizado.


## Candidate diagnostics: decision vs intent lifecycle (2026-12-21)

- The decision funnel now reports `localnet_intent_queued` instead of `entry_authorized`. A queued localnet simulation intent is not a PAPER fill, not a landed transaction, and never authorizes Mainnet/LIVE execution.
- The immutable `paper_strategy_observations.evidence` row remains persisted before intent creation. The new `paper_candidate_diagnostic_lifecycle` view joins that write-once observation to the later `paper_localnet_candidate_intents` state, so diagnostics show `not_queued`, `queued`, `claimed`, `completed`, `failed`, or `expired` without rewriting historical decision evidence.
- Internal read endpoint: `GET /internal/v1/paper/candidate-diagnostics?account_id=...&limit=...` (optional `mint=`). It exposes the original funnel plus the joined intent lifecycle; `localnet_intent.is_fill=false` and `live_execution_authorized=false` are explicit.
- Cycle telemetry now reports `localnet_intents_queued` and a literal `live_execution_authorized=false`; it no longer derives authorization from intent count.
- Migration `137_candidate_diagnostic_lifecycle_view.sql` is required by the VPS deployment preflight. It has not been applied to any VPS in this change.
- This is observability/read-model work only: no strategy gate, sizing, PAPER fill, worker opt-in, signing, broadcast, or LIVE authorization behavior changes.



## 21 dic 2026 — Auditoría de completitud del diagnóstico por candidato

Auditoría sobre `main` en `459f5f6e3587e97f739d366b27fe831ab49727e0` después de #661.

### Estado corregido de los bloques ya existentes

- La instrumentación PASS/FAIL/UNKNOWN de StrategyInput ya está conectada en `engine/src/bin/paper_runtime_daemon.rs`: se persisten `strategy_input_gate_diagnostics` y los contadores pass/fail/unknown/total dentro de `strategy_input_adapter`.
- El gate de flujo on-chain dispone de diagnóstico independiente (`onchain_flow_gate_diagnostics`) generado a partir del mismo objeto `OnchainFlowEvidence` que consume `apply_onchain_flow_gate`.
- La procedencia de componentes existe en `EvidenceProvenance` (source, observed_at_ms, field_path) y el sobre original se conserva en la observación inmutable. La antigüedad de cada componente se valida durante la adaptación.
- El productor dual-RPC de cobertura de slots sí existe desde #523: `collector/slot_coverage.py`, ejecutado por `collector/worker.py`. Persiste `collector_mint_slot_coverage` y pares exactos por mint/slot; first-block/wash siguen UNKNOWN si la cobertura o el decode terminal dual no se demuestran. La afirmación histórica de 15.3 de que no existía productor quedó supersedida por #523.
- El sizing PAPER con costes fijos y variables está en el código actual. El mínimo viable no puede superar el cap de riesgo/exposición; si lo supera, se bloquea. No se modifica la política LIVE.

### Debilidad residual confirmada — issue #662

La observabilidad aún no es completa a nivel de cada gate:

1. Cada elemento de `strategy_input_gate_diagnostics` contiene gate/state/reason, pero no enlaza directamente source, observed_at_ms, age_ms, field_path y slot. La procedencia completa existe en el sobre, pero el consumidor debe correlacionarla por separado.
2. NetEdgeLearner y AdaptiveIndicatorLearner intervienen después de la evaluación base. Sus resultados se reflejan principalmente en la decisión y sus reason codes, no en un contrato diagnóstico tipado unificado.
3. Los diagnósticos actuales no distinguen de forma uniforme NOT_EVALUATED de UNKNOWN cuando un gate posterior no se ejecuta por bloqueo upstream.
4. El flujo on-chain está separado correctamente, pero debe agregarse al mismo resumen sin volver a consultar ni alterar la decisión.
5. Strategy-health solo debe mostrarse como gate si el estado exacto utilizado por el camino de candidato está disponible; no se debe inferir PASS.

### Siguiente implementación

Issue [#662](https://github.com/UEPceo/PumpPilot/issues/662).

- Contrato estable PASS / FAIL / UNKNOWN / NOT_EVALUATED.
- Atribución por gate a la procedencia real del componente, con edad calculada y slot únicamente cuando esté disponible.
- Diagnósticos tipados para NetEdgeLearner e IndicatorLearner usando los mismos objetos de evaluación consumidos por el runtime.
- Resumen con conteos coherentes y NOT_EVALUATED separado de UNKNOWN.
- Persistencia compacta en la observación inmutable, respetando los límites de payload.
- Tests que prueben que la instrumentación no cambia StrategyDecision, sizing, quote gates, creación de intents ni autorización LIVE.

### Validación del estado base

- Commit auditado: `459f5f6e3587e97f739d366b27fe831ab49727e0`.
- PumpPilot CI run `50769990565`: 7/7 jobs completados correctamente (Compose, Android, Rust, Virtual Lab, Devnet, PostgreSQL/API y Collector).
- Esta auditoría no ejecutó despliegue ni migraciones en VPS. No acredita métricas de producción.
- PAPER continúa fail-closed; LIVE signing/broadcast sigue deshabilitado. Ninguna evidencia de replay o intención localnet se considera fill real.
