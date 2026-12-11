# PumpPilot — Ruta hacia LIVE funcional y óptimo

> Documento de trabajo para que otro agente pueda seguir la tarea paso a paso.
> Fecha de redacción: 10 dic 2026; última actualización: 11 dic 2026. Estado
> verificado contra `main @ 67e7717b` (merge de la PR #416, 11 dic 2026
> 09:10 CET).
> Actualizar este documento en cada cambio de fase: cambiar el Estado, la fecha
> y el commit de `main`, nunca borrar el historial de lo ya hecho.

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

## 1. Estado actual verificado (11 dic 2026, `main @ 67e7717b`)

Todo lo de esta sección está fusionado en `main` con CI 14/14 en verde, salvo
que se indique lo contrario. La implementación está completa en el repo; nada
de esto está desplegado en la VPS ni activado.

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

### 1.6 Estado de la VPS — EN CURSO (Fase A: A1 hecho, A2 en curso)

- Último parte verificado por el usuario el 10 dic 09:09–09:40 CET:
  `pumppilot-api-1` Up 32 h (healthy), `pumppilot-collector-1` Exited (137)
  hace 23 h, `pumppilot-migrate-1` Exited (0), `pumppilot-paper-runtime-1`
  Up 32 h, `pumppilot-postgres-1` Up 6 días (healthy). **Collector parado,
  sin ingesta nueva.**
- **A1 HECHO el 11 dic 09:18 CET:** el usuario avisó de que salió
  `DONE expire` (tmux `expire` mostró `expired batch: UPDATE 0` y
  `DONE expire`). Ya no queda ningún pending de más de 48 h.
- **A2 EN CURSO desde el 11 dic 09:35 CET:** bucle de borrado en tmux
  (sesión `delete`) con la herramienta sancionada del repo
  `python -m collector.raw_retention` (un ciclo acotado expire+delete con
  los mismos ajustes validados del loop, imprime
  `{"expired": N, "deleted": M}`), lotes de 5.000
  (`COLLECTOR_RAW_RETENTION_BATCH=5000`), hasta `DONE delete`. Borra filas
  terminales (decoded, `no_matching_instruction`, `failed_transaction`,
  `expired`) con más de 48 h, que es la retención diseñada. Comando exacto
  en el paso A2.
- Cuenta PAPER `research`: `paused=true`, `entries_frozen=true` (freeze de
  integridad del 6 dic por `paper_runtime_reconciliation_failed` y
  `snapshot_transport_or_validation_failure`; el script no la descongela).
- La VPS va muy por detrás de `main`: checkout en `c9e011f` (PR #356);
  necesitará pull al `main` vigente (`67e7717b` al redactar esta
  actualización; si hay merges posteriores, usar el HEAD vigente) antes de
  desplegar.
- En `/opt/PumpPilot`, `docker compose` solo funciona con
  `--env-file deployment/.env -f deployment/docker-compose.yml`.

### 1.7 Apagado graceful del collector — HECHO (PR #416)

- **PR #416** (merge `67e7717b`, CI 14/14): apagado graceful del collector
  con SIGTERM (docker stop drena la cola de decode en vez de matar a mitad
  de ingesta), `stop_grace_period` 200 s en ambos compose; cierra el hueco
  P2-10 de la auditoría del 9 dic. Solo aplica en el próximo despliegue,
  sin cambio en la VPS.

## 2. Fase A — Secuencia VPS (bloqueante para todo lo demás)

**Estado: EN CURSO.** El `DONE expire` ya salió (11 dic 09:18 CET) y el
paso A1 está hecho; el paso A2 (borrado) está corriendo. Después, guiado
como root por consola, con bloques completos copiables, un paso cada vez.
Nada de esto se hace sin el sí explícito del usuario en el chat para cada
paso de la secuencia. Todos los comandos se ejecutan como root en
`/opt/PumpPilot`; `docker compose` solo funciona con
`--env-file deployment/.env -f deployment/docker-compose.yml`.

### Disparador

- El usuario avisa de que salió `DONE expire` en la sesión tmux `expire`.
- Comando para ver el progreso (el usuario lo ejecuta y pega la salida):
  ```
  tmux ls && tmux capture-pane -t expire -p | tail -5
  ```

### Paso A1 — Confirmar que no quedan pending > 48 h

**Estado: HECHO el 11 dic 09:18 CET** (tmux `expire`: `expired batch:
UPDATE 0` y `DONE expire`).

- **Criterio de terminado:** aparece `DONE expire` y el conteo de pending
  > 48 h es 0 (filas de `collector_raw_notifications` con
  `decode_status = 'pending'` e ingestadas hace más de 48 h). El bucle de
  caducidad es el que vacía la cola; el `DONE expire` es la señal de que ya
  no queda ninguna fila pending que cumpla 48 h. El diagnóstico
  (`scripts/paper-runtime-vps-diagnostic.sh`) también reporta el estado de
  la tabla para confirmar.

### Paso A2 — Borrar expiradas por lotes hasta `DONE delete`

**Estado: EN CURSO desde el 11 dic 09:35 CET** (sesión tmux `delete`,
comando de abajo ejecutado).

- Borrar las filas terminales con más de 48 h con la herramienta sancionada
  del repo, `python -m collector.raw_retention`: un ciclo acotado
  expire+delete con los mismos ajustes validados del loop, que imprime
  `{"expired": N, "deleted": M}`. Borra filas terminales (decoded,
  `no_matching_instruction`, `failed_transaction`, `expired`) con más de
  48 h, que es la retención diseñada, no solo las `expired`. No borrar de
  una sola vez: la tabla es de decenas de GB y un borrado único bloquearía
  la base de datos. El bucle se para solo al vaciarse.
- Como root en `/opt/PumpPilot`, en una sesión tmux nueva:
  ```
  tmux new -s delete
  cd /opt/PumpPilot
  while true; do out=$(docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --rm --no-deps -e COLLECTOR_RAW_RETENTION_BATCH=5000 collector python -m collector.raw_retention) || { echo "ERROR: $out"; break; }; echo "$out"; echo "$out" | grep -q '"deleted": 0' && echo "DONE delete" && break; sleep 2; done
  ```
  Para ver el progreso: `tmux capture-pane -t delete -p | tail -5`.
- **Criterio de terminado:** aparece `DONE delete`.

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
  El `main` vigente al redactar esta actualización es `67e7717b` (merge de
  la PR #416); si hay merges posteriores, desplegar el HEAD vigente.
- Verificar: servicios en marcha, migraciones 064–071 aplicadas, LIVE
  disabled, flags Devnet signing/broadcast en false.
- **Criterio de terminado:**
  `docker compose --env-file deployment/.env -f deployment/docker-compose.yml ps`
  con api healthy, collector y paper-runtime en marcha, y migraciones
  064–071 registradas.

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

**Estado: PENDIENTE** (no se puede hacer hasta completar la Fase A).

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

- `deployment/run_p0_localnet_acceptance.sh`: 2 fills, 1 posición cerrada,
  1 outcome, 1 score. No correrla contra la VPS mientras sigue la
  caducidad.
- **Criterio de terminado:** aceptación en verde en localnet.

## 4. Fase C — Follow-ups de código antes de LIVE

**Estado: PENDIENTE** (Alchemy completo; quedan C4–C8). Todo en repo,
solo implementación: sin desplegar en la VPS, sin armar LIVE, sin firmar ni
mover fondos. Cada PR con CI 14/14 en verde y merge commit, nunca squash ni
rebase-merge.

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

**PR #414 — EN BORRADOR, fusión en pausa.** Gate estricto de evidencia de
ejecución simulada (`collector/execution_readiness.py`), fail-closed:
valida evidencia (fees, simulación, hash de tx, acuerdo dual-RPC, deltas,
ATA/rent, Jito) sin simular, firmar ni emitir, sin tocar promoción ni
entradas PAPER. Head actual `27364c86` (49 commits, +983/−62, 15 ficheros;
CI 14/14 en verde en ese head). ChatGPT sigue trabajando en ella y amplía
el alcance: va a cerrar la conexión real entre la evidencia de ejecución y
el circuito PAPER (que `execution_ready` solo pueda activarse a partir de
esa evidencia), no solo validaciones aisladas. Eso ya no es el gate
solo-validación, así que cuando aterrice habrá que **re-revisar el diff
entero antes de fusionar**. No fusionar hasta que el usuario diga.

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

## 7. Puertas de decisión (el usuario decide; el agente no avanza solo)

| Puerta | Quién decide | Cuándo |
|---|---|---|
| Secuencia VPS (A1–A6) | Usuario, sí explícito en el chat por paso | Cuando avise `DONE expire` |
| Activación del modo calibración (D1) | Usuario, decisión explícita aparte | Tras Fase A |
| Activación LIVE (E1) | Usuario, decisión explícita aparte | Tras cohorte o decisión de calibrar en LIVE |
| Subir `--max-slot-gap` por encima de 32 | Usuario, decisión explícita aparte | Solo si el gap confirmado se mantiene > 32 |
| Escalar notional por encima del 10 % | Usuario, decisión explícita aparte | Solo con cohorte validada |
| Fusión de PRs con CI en verde | Permiso amplio de repo (9 dic 09:18 CET) | Siempre que la PR esté limpia y la CI en verde |

## 8. Límites que no se cruzan

- Sin desplegar en la VPS, sin reiniciar servicios, sin escribir en la BD,
  sin despausar la cuenta y sin limpiar latches sin el sí explícito del
  usuario en el chat. El permiso amplio de repo no se extiende a la VPS.
- Sin armar LIVE, sin firmar, sin emitir ni mover fondos reales sin
  decisión explícita aparte del usuario.
- Sin secretos en el repo, en este documento, en los logs ni en el chat.
- Sin inventar fills, outcomes ni edge. Sin bajar el listón de la cohorte.
- Merge commit siempre; nunca squash ni rebase-merge. Fusionar solo con CI
  14/14 en verde y PR limpia.
- No gastar los recursos gratuitos de ninguna plataforma: Alchemy como
  desempate/reserva con consumo medido, nunca como espejo completo del
  tráfico.

## 9. Referencias

- Runbooks y diseño: `docs/CALIBRATION_MODE.md`,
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
