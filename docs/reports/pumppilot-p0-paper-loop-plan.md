> **Nota de archivo:** informe de trabajo / instantánea de auditoría con fecha indicada
> en el título o en el encabezado original. No es un runbook ni documentación
> operativa. El estado en vivo (VPS, base de datos, salud de proveedores,
> PRs y HEAD de `main`) ha avanzado desde esa fecha: verifica el estado real
> antes de actuar sobre lo que aquí se afirma.

# PumpPilot — Plan de ejecución P0: cerrar el loop PAPER real end-to-end

- **Fecha del plan:** 8 diciembre 2026
- **Repo:** `UEPceo/PumpPilot` (público)
- **Base del plan:** clon local en `~/workspace/PumpPilot`, commit `e326f0c` (8 dic 2026 13:28 UTC). HEAD en GitHub al redactar: `768ddc8` (8 dic 19:07 UTC, merge PR #344). El clon local va ~6 h por detrás y `git pull` falló por red en esta sesión, así que **todo lo afirmado sobre el código está verificado contra `e326f0c` y puede haber cambiado en `768ddc8`** — el paso 0 es reconciliar esa diferencia antes de escribir código.
- **Estado de las issues:** verificado el 8 dic 2026 19:29–19:31 UTC contra la API pública de GitHub (el CLI `gh` no estaba autenticado en esta sesión; no se usó para escribir nada).
- **Naturaleza de este documento:** preparación. No se ha compilado, ejecutado ni modificado nada; no se han abierto PRs.

## 0. Resumen en una página

El loop PAPER no está cerrado porque **ninguna de las tres piezas que ya existen llega a encontrarse con las otras dos**:

1. El daemon Rust ya sabe importar round trips validados (`process_local_validator_roundtrips` → `PaperBook::persist_validated_round_trip` → ledger → learner). Existe y se ejecuta cada ciclo sano.
2. El runner localnet ya sabe construir, simular y ejecutar BUY+SELL exactos en un `solana-test-validator` aislado y dejar evidencia sellada (`collector/local_p0_roundtrip.py` + `collector/local_execution_journal.py` + API `/internal/v1/paper/local-executions/reconciled`).
3. El worker opt-in que los conecta (`collector/localnet_paper_worker.py`, servicio Compose con perfil `localnet`, desactivado por defecto) ya existe.

Lo que falta es **orquestación y evidencia de entrada**: el worker solo encola decisiones `EnterPaper`/`EnterPaperResearch` frescas (≤120 s) cuyo `evidence` incluya `execution_route` y `strategy_route` con `{venue: "pumpswap", verified: "true"}` — y hoy nada produce una decisión así, porque `StrategyInput` nunca llega completo en producción (0/7 etapas en el snapshot Neon del 5 dic; `execution_readiness` y `token_control_and_ownership_risk` ausentes). Sin decisión no hay job; sin job no hay ejecución; sin ejecución no hay import; sin import no hay learner. Ese es el P0, en ese orden.

El plan no consiste en reescribir el motor: consiste en (a) medir qué campo de `StrategyInput` falla y arreglarlo, (b) producir la primera decisión con route-binding PumpSwap verificado, (c) hacer correr el worker contra el VPS y demostrar **un** round trip validado en Neon, (d) probar kill/restart, (e) repetir hasta el umbral de calibración.

## 1. Objetivo y definición de done (observable y verificable)

### Objetivo

Demostrar, con datos reales y sin fondos reales, el ciclo completo:

```
candidato real → StrategyInput completo → decisión EnterPaper/EnterPaperResearch
→ worker localnet → BUY construido+simulado (local validator, loopback)
→ SELL exacto de la cantidad recibida → journal durable → importación por el daemon
→ 2 fills + closed outcome + trade score en PostgreSQL → learner actualizado
→ supervivencia a kill/restart sin duplicados
```

### Definición de done mínima (cierre del P0)

Medida en la base PostgreSQL del VPS (o Neon, según donde corra la aceptación — ver §5), con queries SQL, no con CI:

| # | Criterio | Cómo se verifica |
|---|----------|------------------|
| D1 | ≥1 round trip validado completo | `paper_fills` = 2 (BUY+SELL), mismo `position_id`, `paper_edge_outcomes` = 1, `paper_trade_scores` = 1 |
| D2 | Origen de evidencia correcto | Ambos fills con origen `LocalValidatorConfirmedExecution` (no quote-model, no shadow) |
| D3 | Learner alimentado | Heartbeat del daemon: `local_roundtrips_imported ≥ 1`, `learner_samples ≥ 1`, `new_closed_outcomes ≥ 1` |
| D4 | Idempotencia | Re-ejecutar el importador / reintentar el job no crea fills duplicados (mismas `idempotency_key:buy` / `:sell`) |
| D5 | Kill/restart | Matar el daemon tras el BUY comprometido y reiniciarlo 2 veces: mismas posiciones, cantidades, cost basis y PnL; 0 fills duplicados; el SELL de recuperación se ejecuta |
| D6 | Sin atajos | 0 fills con `source = conservative_jupiter_quote_paper_model` contados como validados; 0 shadow labels en el learner realizado |
| D7 | Freshness de entrada | Al menos 1 decisión `EnterPaper`/`EnterPaperResearch` real con los 8 componentes de `StrategyInput` completos y frescos (ver §3 paso 2) |

### Definición de done completa (loop en continuo, antes de hablar de P1)

- **20 closed outcomes** reconciliados: es el umbral por defecto de `AdaptiveNetEdgeRuntime` (`minimum_closed_trades: 20` en `engine/src/adaptive.rs:88`). Por debajo de eso el learner adaptativo no tiene muestra mínima.
- **30 closed trades** para que la cohorte de estrategia pueda salir de `unproven`: `_derive_paper_strategy_cohort` en `collector/api.py` exige `len(trades) >= 30` y `>= 2` periodos de 30 días para clasificar `consistently_profitable` / `losing`. (Este es el origen del "30 cierres" citado en la investigación previa.)
- **50 closed trades** para la asignación a nivel de wallet: `WALLET_MIN_CLOSED_TRADES = 50` en `engine/src/portfolio_allocator.rs:55` (`minimum_50_closed_trades_required`).
- 0 duplicados, 0 fills huérfanos (BUY sin SELL salvo tras kill, recuperado después), 0 regresiones de quorum/frescura durante la serie.

Estos números son umbrales del propio código, no estimaciones. No se promete edge positivo: el P0 demuestra el *mecanismo*, no rentabilidad.

## 2. Estado verificado: qué existe y qué falta

Verificado por lectura directa del clon `e326f0c`. Todo lo no verificado va marcado **por verificar**.

### 2.1 Lo que ya existe (no duplicar)

| Pieza | Archivo(s) | Estado verificado |
|---|---|---|
| Contrato de backend de ejecución (`build` / `simulate` / `reconcile`) | `engine/src/execution_backend.rs` | Trait `ExecutionBackend` existe. **Única implementación: `DeterministicFixtureBackend`** (fixture determinista, rechaza LocalValidator/Devnet/Mainnet). No hay implementación Rust de local validator. |
| Backend real de local validator (Python) | `collector/local_validator_paper.py` | `LocalValidatorSimulationBackend` (RPC `simulateTransaction` + validación de deltas de token/lamports) y `LocalValidatorExecutionBackend` (construye, simula, envía **solo a loopback**, confirma y reconcilia deltas). Es el backend real; vive en Python, no en Rust. |
| Contrato de evidencia validada | `engine/src/paper_execution_evidence.rs` | `ValidatedRoundTrip`, `SimulationOrigin::LocalValidatorConfirmedExecution`. Rechaza quote-only, simulación fallida, blockhash expirado, deltas sin verificar, slot stale, etc. SELL exacto: exige `sell_input == buy_output` en raw. |
| Importación en el daemon | `engine/src/bin/paper_runtime_daemon.rs:345` (`process_local_validator_roundtrips`) y `:1517` (llamada cada ciclo sano) | Lee `/internal/v1/paper/local-executions/reconciled`, decodifica el envelope `StrategyInput` original, exige `missing_evidence` vacío y re-verifica el gate adaptativo, importa solo vía `persist_validated_round_trip`. **No duplicar este importador** (la issue #258 lo dice explícitamente). |
| Persistencia del round trip | `engine/src/paper_execution.rs:314` (`persist_validated_round_trip`) | Exige origen `LocalValidatorConfirmedExecution` en **ambos** legs; reconcilia primero el snapshot remoto (distingue reintento de BUY duplicado); claves de idempotencia `{key}:buy` / `{key}:sell`. |
| Runner localnet | `collector/local_p0_roundtrip.py`, `collector/local_execution_journal.py` | `--auto-manifest` selecciona un pool PumpSwap SOL fresco por liquidez y verifica owners; bootstrap de validador Agave loopback; BUY+SELL secuenciales; journal durable en `paper_local_executions`; handoff por API con cuenta. |
| Worker opt-in | `collector/localnet_paper_worker.py` | Encola solo decisiones `EnterPaper`/`EnterPaperResearch` ≤120 s con `execution_route` y `strategy_route` `{venue: pumpswap, verified: true}`; ejecuta el runner como subproceso; tabla `paper_localnet_worker_jobs`. |
| Servicio Compose del worker | `deployment/docker-compose.yml:140` (`localnet-paper-worker`) | Perfil `localnet`, `PAPER_LOCALNET_WORKER_ENABLED=false` por defecto, `restart: on-failure:3`, volumen `pumppilot-localnet`. El runner one-shot (`localnet-runner`) tiene `restart: "no"`. El `paper-runtime` tiene `restart: unless-stopped`. |
| Ledger durable | `collector/paper_ledger.py` (`record_entry`, `record_exit`), `collector/api.py` | Tablas `paper_fills`, `paper_edge_outcomes`, `paper_trade_scores`, `paper_local_executions`; endpoints internos de evidencia, scores y edge history. |
| Entrada por quote-model (¡ojo!) | `engine/src/bin/paper_runtime_daemon.rs:400` (`open_candidate_paper_position`, llamado en `:823`) + `engine/src/paper_snapshot.rs:522` (`assess_jupiter_round_trip_quote_model`) | El daemon **sí** invoca `open_adaptive_persisted` detrás de un gate conservador de quote Jupiter. La evidencia que persiste dice explícitamente `quote_only: true, indicative_only: true, transaction_built: false, simulated: false, execution_ready: false, model_only: true`. Esto contradice la auditoría del 4 dic citada en #87 ("el daemon no invoca `open_adaptive_persisted`") — **por verificar contra HEAD 768ddc8** si este camino sigue ahí o cambió con los PR #340–#344. En cualquier caso, **estos fills de modelo no cuentan como fills validados** para el DoD (§1): el criterio D2 exige origen `LocalValidatorConfirmedExecution`. |
| Salida exacta (full exit) | `engine/src/bin/paper_runtime_daemon.rs:940` (`execute_review_exit_if_ready`), `:25` (`exact_token_amount_raw`) | Convierte `remaining_token_quantity` (f64) a raw exacto solo si es representable; pide el exit quote para esa cantidad exacta; `close_fraction: 1.0`. Solo se usa para salidas por revisión. Hay test de conversión exacta (`position_token_amount_conversion_requires_exact_representable_raw_quantity`). |
| Salidas parciales | `engine/src/paper_execution.rs:986` (`execute_requested_reduction`), `:1013` (`execute_requested_reduction_persisted`) | Existen; según #87 el supervisor ya maneja directivas adaptativas `ReduceExposure` pidiendo la cantidad restante exacta. **Por verificar** en el clon que el daemon las invoca (no se leyó ese camino en esta sesión). |
| Contrato de quote (fail-closed) | `collector/paper_quote_contract.py` | `assess_round_trip` exige `quote_only=true`, `transaction_built=false`, `simulated=false`; `entry_eligible` nunca es true sin `execution_ready=true`, que nada pone a true. Las quotes Jupiter/Pump siguen siendo `execution_ready=false` (snapshot 5 dic: 16.653 curve quotes, 201 fee-complete, 0 execution-ready; PumpSwap 0 filas). |
| Recuperación ante crash | `collector/paper_recovery.py` (`recover_account_snapshot`), `deployment/run_p0_localnet_acceptance.sh` | Existe lógica de reconciliación de posiciones/fills y un script de aceptación agrupado que incluye inyección de fallo tras BUY durable, verificación del estado BUY-only, restart del daemon, SELL de recuperación, segundo restart y restauración del learner. **Por verificar:** el contenido completo del script y si alguna vez se ejecutó con éxito contra el VPS (la issue #168 dice que no). |
| Builder de StrategyInput (7 etapas) | `engine/src/strategy_input_builder.rs`, `engine/src/strategy.rs` | 8 componentes; gates estrictos (ver §3 paso 2). `evaluate_entry` con cohorte `None`/`Unproven` → `research_mode=true` (muestra de investigación, 10% tamaño), no bloqueo duro. |

### 2.2 Lo que falta (el gap P0, en orden causal)

1. **Ninguna decisión con route-binding PumpSwap verificado.** El worker exige `evidence.execution_route.venue == "pumpswap"` y `verified == "true"` (y lo mismo en `strategy_route`). Nada en el código leído produce ese campo. Sin decisión, el worker encola 0 jobs. Este es el primer bloqueo real, antes que cualquier ejecución.
2. **Ningún `StrategyInput` completo en producción.** Auditorías del 5 dic (issue #235): último envelope en `Watch`, score 0, `token_snapshot` stale (~294 s de lag), `ohlcv_history` parcial con 0 velas, `launch_behaviour` parcial, `execution_readiness` ausente, `token_control_and_ownership_risk` ausente, `account_risk_snapshot` parcial. Con `missing_evidence` no vacío, tanto `open_candidate_paper_position` como `process_local_validator_roundtrips` devuelven sin hacer nada.
3. **Sin implementación Rust del backend de local validator.** El trait existe, el fixture existe, el backend real es Python. El diseño actual (Python ejecuta → journal → API → daemon importa) funciona sin backend Rust, pero hay que decidirlo explícitamente: o se mantiene el puente Python (recomendado: menos código nuevo, ya cableado) o se implementa el trait en Rust (trabajo P3 de #168, no necesario para el P0).
4. **Cero evidencia runtime.** Snapshot Neon 5 dic: 0 `paper_fills`, 0 `paper_edge_outcomes`, 0 `paper_trade_scores`, `local_roundtrips_imported=0`, `learner_samples=0`. **Por verificar:** conteos actuales (el snapshot tiene 3 días; el VPS puede haber avanzado con los PR #340–#344).
5. **Kill/restart no probado contra el VPS/Neon.** Existe en script de aceptación local; la issue #168 (actualización 4 dic) dice explícitamente que el código no se ha corrido contra el validador local del VPS ni el ledger Neon: 0 filas de journal, 0 ejecuciones locales, 0 fills.
6. **Política de full-exit fuera de revisión, por definir.** La salida exacta existe para `execute_review_exit_if_ready`; **por verificar** si hay una política de salida total por señal/tiempo/stop distinta de la revisión, y quién la dispara.

## 3. Pasos secuenciados

Cada paso indica archivos, cambio concreto y verificación. Tamaño relativo: S (≤1 fichero, testable en una sesión), M (varios ficheros o una integración), L (serie de ejecuciones en VPS). Sin estimaciones de horas.

### Paso 0 — Reconciliar el plan con HEAD (S, sin VPS, sin RPC)

**Qué:** `git pull` en `~/workspace/PumpPilot` hasta `768ddc8` (o posterior) y difuminar `e326f0c..HEAD` sobre los archivos del §2.1. Verificar en particular: (a) si `open_candidate_paper_position` / el camino quote-model sigue existiendo y si algún PR #340–#344 lo tocó; (b) estado de merge de los PR #147 (quote wiring), #157 (contrato de evidencia) y #160 (harness determinista); (c) conteos actuales en Neon/VPS si hay acceso de lectura.

**Verificación:** nota de diff de una página + lista de qué afirmaciones de este plan quedan invalidadas. Si el camino quote-model desapareció en HEAD, el §2.1 se corrige y el paso 1 no tiene que decidir sobre él.

**Bloqueo:** ninguno (solo red GitHub; si `git pull` sigue fallando, usar la API web pública como se hizo para las issues).

### Paso 1 — Inventario de StrategyInput por campo + test de contrato (M, sin VPS)

**Qué:** por cada uno de los 8 componentes (`token_snapshot`, `onchain_graph`, `launch_behaviour`, `token_control_and_ownership_risk`, `ohlcv_history`, `execution_readiness`, `account_risk_snapshot`, `strategy_cohort`) y cada gate del builder, determinar con datos reales qué falla y con qué frecuencia.

- Archivos: `collector/api.py` (ensamblaje del envelope `strategy-input-evidence`, ~línea 3289 para `strategy_cohort`), `engine/src/collector_strategy_input.rs` (decodificación y `adapt_collector_strategy_input`), `engine/src/strategy_input_builder.rs` (gates), `engine/src/strategy.rs` (7 etapas).
- Añadir un test de contrato que, dado un envelope, rechace **cada** campo crítico ausente / stale / en desacuerdo por separado (no un solo test "todo o nada"): snapshot con lag >75 s; grafo con acuerdo <100% o evento >120 s; <35 velas válidas; execution con <2 proveedores, slot gap, `sell_quote_fresh=false`, sell age >3 s, depth ratio <2.0, edge neto ≤0; risk_fraction >0.01; daily loss ≥0.03; rugpull stale >120 s.
- Añadir un endpoint o query de diagnóstico (solo lectura) que, para los últimos N mints, liste qué componente falló y cuántas veces — sin exponer secretos. Esto es lo que convierte "0/7 etapas" en una lista de trabajo priorizada.

**Verificación:** `cargo test` (builder + adapter) y `pytest collector/tests` en CI verde; el diagnóstico muestra, para al menos 20 candidatos recientes, el componente que bloquea a cada uno. No se necesita VPS ni RPC para el test; el diagnóstico sí necesita lectura de la base del VPS/Neon.

**Criterio de salida:** lista priorizada y cerrada de qué arreglar en el paso 2 (p. ej. "execution_readiness ausente en el 100% de los envelopes; token_control ausente en el 80%").

### Paso 2 — Restaurar frescura de la evidencia de entrada (M, requiere VPS; depende de #249)

**Qué:** el builder exige snapshot con lag ≤75 s, eventos de grafo ≤120 s, sell quote ≤3 s. Las auditorías del 5–6 dic muestran el intake dual-RPC saturado (>14.000 notificaciones pendientes, heartbeats de slot de 33 min, identidades de proveedor en desacuerdo `solana-public` vs `publicnode`). Sin esto, el paso 1 no tiene nada que medir y el paso 3 no tiene decisiones frescas.

- Archivos: `collector/worker.py`, `collector/provider_pair.py`, `collector/market_observer.py`, `collector/candidate_discovery.py` (según el diagnóstico del paso 1); issue #249 para el trabajo concreto (trazar IDs de proveedor, deduplicar hidratación por (firma, program_id), re-diseñar reintentos con backoff, priorizar observaciones recientes).
- No debilitar ningún gate (quorum 2-de-2, frescura, quote-only) para forzar entradas. Si la evidencia no llega, el sistema queda en WATCH: eso es correcto.

**Verificación:** en Neon/VPS, `collector_feeds.last_heartbeat_at` y slots de ambos proveedores avanzando de forma continua tras reconectar; backlog de notificaciones pendientes no creciente bajo carga; al menos 1 snapshot de mercado fresco (<75 s) por mint candidato; envelopes con `token_snapshot` y `ohlcv_history` no stale.

**Dependencia real:** #249 está **abierta** (verificada 8 dic 19:31 UTC). Es el único bloqueo externo duro del P0. El resto del plan (pasos 1, 3, 6, 7) puede avanzar en paralelo sin ella, pero el paso 4 no puede demostrar nada sin evidencia fresca.

### Paso 3 — Producir la primera decisión con route-binding PumpSwap verificado (M, sin VPS para el código; con VPS para demostrarlo)

**Qué:** cerrar el hueco entre "decisión" y "worker". Hoy el worker exige un contrato que nadie emite. Hay que decidir y documentar **quién** verifica la ruta y **cómo**:

- Opción A (recomendada, menor superficie): el daemon, al evaluar un candidato cuya `execution_readiness` ya incluye ruta PumpSwap verificada, persiste en `evidence` de la decisión `execution_route: {venue: "pumpswap", verified: "true", pool, program_ids, slot}` y `strategy_route` igual, solo si la verificación se hizo contra cuentas frescas de ambos proveedores. Archivos: `engine/src/bin/paper_runtime_daemon.rs` (`process_candidate_preselection` / `open_candidate_paper_position`), `collector/paper_ledger.py` (`record_candidate_strategy_decision`), `engine/src/paper_ledger_client.rs` (`record_candidate_strategy_decision`).
- Opción B: el collector marca la ruta en la cola de candidatos. Requiere que el collector conozca la ruta de ejecución, que hoy no conoce (sus quotes son Jupiter/bonding-curve).
- En cualquier caso: la verificación debe ser re-hecha por el worker/runner antes de gastar cómputo clonando el pool (la issue #258 lo exige: "strategy-authorized candidate selection/preflight before it spends compute cloning"), y el import final debe re-verificar el gate adaptativo (ya lo hace `process_local_validator_roundtrips`).

**Verificación:** test de integración (Rust + PostgreSQL en CI): una decisión con route-binding válido es encolada por `_enqueue_latest_authorized`; una decisión Jupiter, una stale (>120 s), una sin `verified`, y una con `entries_frozen=true` no son encoladas. En VPS: al menos 1 fila en `paper_localnet_worker_jobs` con `round_trip_id` `p0-<decision_id>`.

**Criterio de salida:** el worker encola su primer job real. Sin este paso, los pasos 4–6 no existen.

### Paso 4 — Primer round trip validado en el VPS (M, requiere VPS + RPC A/B + Agave)

**Qué:** ejecutar el camino completo una vez, de forma controlada y opt-in:

1. Habilitar el worker solo para la aceptación: `docker compose --profile localnet up localnet-paper-worker` con `PAPER_LOCALNET_WORKER_ENABLED=true` (nunca como servicio por defecto en producción normal; la issue #258 lo prohíbe explícitamente).
2. El worker toma el job del paso 3, invoca `collector/local_p0_roundtrip.py --auto-manifest --mint <mint>`, que clona cuentas públicas desde el RPC fuente (solo lectura), levanta el validador loopback, ejecuta BUY, luego SELL con la cantidad raw exacta recibida, y escribe el journal.
3. El daemon importa el round trip en su siguiente ciclo sano y persiste fills + outcome + score.
4. Ejecutar `deployment/run_p0_localnet_acceptance.sh` contra ese entorno (incluye su inyección de fallo y restarts — ver paso 5).

**Verificación (criterios D1–D3, D6):** queries SQL en la base del VPS: `paper_fills` = 2, `paper_edge_outcomes` = 1, `paper_trade_scores` = 1, `paper_local_executions` con ambos legs `status` finalizado y firmas loopback; heartbeat con `local_roundtrips_imported=1`, `learner_samples=1`; 0 fills con `source` quote-model contados como validados.

**Acceso necesario:** SSH al VPS, Docker + Compose, Agave `v4.4.2` (pin del Compose), RPC A/B en `deployment/.env`, `PAPER_ACCOUNT_ID` existente. Sin este acceso el paso no se puede demostrar; el código y los tests de los pasos 1, 3, 6 y 7 sí se pueden dejar listos.

### Paso 5 — Kill/restart probado contra el mismo estado (M, requiere VPS + PostgreSQL)

**Qué:** probar lo que la issue #155 exige como aceptación y la #168 describe en su script:

1. Matar `paper-runtime` (`docker kill` / SIGTERM) inmediatamente después de un BUY durable y antes del SELL; reiniciar; verificar que el daemon restaura la posición abierta (cantidad, cost basis) desde `recovery_snapshot` y que el SELL de recuperación se ejecuta sin duplicar el BUY.
2. Matar el worker a mitad de un job; verificar que el reintento no duplica el journal (`paper_local_executions` idempotente por `idempotency_key`) ni los fills.
3. Matar el collector; verificar que el daemon degrada a heartbeat `degraded` sin fabricar cierres y que las entradas se congelan (fail-closed), no que se inventa un cierre.
4. Segundo restart del daemon; verificar que el learner se reconstruye idéntico desde los outcomes reconciliados (`restore_learner_history`).

**Verificación (criterios D4–D5):** después de cada kill, misma `position_id` con misma cantidad y PnL; conteo de fills sin cambios salvo el SELL esperado; `learner.recorded_count()` idéntico antes y después del restart. Añadir estos casos como tests de integración PostgreSQL en CI donde sea posible (el repo ya tiene jobs de PostgreSQL en CI) y dejar la prueba destructiva real solo para el VPS.

**Archivos:** `deployment/docker-compose.yml` (políticas `restart` ya correctas: `unless-stopped` / `on-failure:3` / `no`), `collector/paper_recovery.py`, `engine/src/paper_execution.rs` (`restore_persisted`, `reconcile_persisted`, `from_recovery`), `deployment/run_p0_localnet_acceptance.sh`.

### Paso 6 — Salidas exactas y parciales: cerrar el capítulo (S, sin VPS para tests)

**Qué:**

- Verificar con tests que `execute_review_exit_if_ready` rechaza cantidades no representables exactamente en f64 (ya hay un test; añadir casos borde: 6 y 9 decimales, cantidades con resto, `remaining_token_quantity` tras un partial previo).
- Verificar que el SELL del runner usa exactamente el `buy_output_raw` como `sell_input_raw` (el contrato de evidencia ya lo exige; añadir aserción explícita en el test del runner y en `validate_simulated_token_deltas`).
- **Por verificar:** si existe una política de full-exit por señal/tiempo/stop fuera de las salidas por revisión, y si `execute_requested_reduction_persisted` es invocada por el daemon ante directivas `ReduceExposure`. Si no existe, documentarlo como hueco explícito y decidir si entra en el P0 (recomendación: no — el P0 se cierra con review-exit + SELL del round trip; la política de salida por señal es P1, ligada a #143).

**Verificación:** `cargo test` + tests del collector; un round trip con partial exit en el harness determinista (el PR #160 ya cubre partial exits en fixture — **por verificar** si está merged en HEAD).

### Paso 7 — Serie de aceptación y cierre de issues (L, requiere VPS)

**Qué:** con el worker habilitado de forma supervisada, acumular round trips hasta los umbrales del §1 (20 → 30 → 50), midiendo en cada lote: duplicados (0), fills huérfanos (0), tiempo medio decisión→cierre, tasa de jobs rechazados por stale, y salud de los heartbeats. No optimizar estrategia en esta fase: el objetivo es el mecanismo y la muestra.

- Actualizar `docs/P0_P4_IMPLEMENTATION_TRACE.md` y `docs/IMPLEMENTATION_BACKLOG.md` **solo después** de la evidencia (la issue #258 lo exige).
- Cerrar #258 y #235 cuando se cumplan D1–D7; dejar #155 abierta hasta la serie de 20 (su aceptación exige "deterministic local buy+sell tests" + kill/restart, que es el paso 5+7); dejar #87 y #168 abiertas como trackers (cubren P1–P4 además del P0).

**Verificación:** reporte de aceptación de una página con las queries SQL y sus resultados, más los conteos de heartbeat. CI verde no basta (la issue #235 lo dice explícitamente: "Report actual Neon row deltas and heartbeat evidence; CI alone is insufficient").

## 4. Dependencias y bloqueos

| Dependencia | Estado verificado 8 dic 2026 | ¿Bloquea el P0? |
|---|---|---|
| #249 — recuperar backlog dual-RPC y heartbeats de slot | **Abierta** (API pública, 19:31 UTC) | **Sí, parcialmente.** Bloquea la frescura de `StrategyInput` (paso 2) y por tanto cualquier decisión real. No bloquea los pasos 1, 3, 6 ni los tests. |
| #336 / PR #337 — tercer proveedor RPC y quorum 2-de-3 | #337 draft según investigación 8 dic; **por verificar** estado actual | **No.** El loop localnet usa los proveedores A/B existentes. Mejora robustez; no es prerrequisito. No esperar a su merge. |
| #147 — quote wiring Jupiter (draft) | Draft según #87 (4 dic); **por verificar** si se fusionó en HEAD | **No directamente.** El exit quote exacto ya está cableado en el daemon (`paper_position_exit_quote`). Si #147 no está merged, verificar qué parte de su trabajo falta para el gate de decimales/fees. |
| #225 — PumpSwap quotes y fee-tier | Citada en la investigación; **por verificar** estado y contenido | **No para el loop localnet** (el runner clona el pool y calcula deltas reales). Sí para P1 (quotes ejecutables de PumpSwap en producción). |
| #155 / #235 / #87 / #168 | **Todas abiertas** (API pública, 19:29–19:31 UTC) | Son el propio P0, no dependencias externas. Sus criterios de aceptación están incorporados en §1 y §3. |
| Acceso VPS + SSH + Docker | No disponible en esta sesión; no está en el repo | **Sí, para los pasos 4, 5 y 7.** Ver §5. |
| PostgreSQL del VPS / Neon (lectura) | No disponible en esta sesión | **Sí, para verificar D1–D7.** Sin lectura no se puede afirmar ningún conteo. |
| RPC A/B (Chainstack / Solana Public) | Endpoints en `deployment/.env` del VPS; no disponibles aquí | **Sí, para el paso 4** (clonar cuentas públicas del pool). Solo lectura. |
| Agave `solana-test-validator` en el VPS | Pin `v4.4.2` en el Compose; imagen `pumppilot-localnet-runner` | **Sí, para el paso 4.** Es loopback; no toca Mainnet. |

### Qué se puede hacer SIN acceso al VPS / Postgres / RPC

- Paso 0 (reconciliación con HEAD), paso 1 (test de contrato + diagnóstico como código), paso 3 (route-binding + tests de integración con PostgreSQL en CI), paso 6 (tests de salida exacta), y la redacción de los criterios de aceptación y queries de verificación.
- Todo lo que requiere demostrar un fill real, un heartbeat o un restart (pasos 4, 5, 7) necesita VPS + base de datos + RPC. No se puede "simular" esa demostración en local y darla por hecha: el DoD exige filas reales.

## 5. Fuera de alcance (explícito)

- **LIVE / Mainnet:** sin firma, sin broadcast, sin wallet fundada, sin Turnkey Mainnet. `ExecutionCluster::MainnetBeta` sigue rechazado por `ExecutionIntent::validate` y no hay ningún camino de envío fuera de Devnet/localnet. No se toca.
- **Turnkey Mainnet y Devnet Orca (#149, #95, #236):** P2, después del P0. La evidencia Devnet nunca entra en el learner PAPER.
- **Android (#334/#335, #145):** fuera del P0. La app es consola de control; el loop se cierra sin ella.
- **Walk-forward out-of-sample (#143) y muestra de 300 trades:** P1. El P0 produce la *materia prima* (outcomes reconciliados); el OOS viene después.
- **Quotes ejecutables de PumpSwap en producción (#225) y OHLCV 5s/15s (#43):** P1, salvo que el diagnóstico del paso 1 demuestre que son el campo que bloquea `StrategyInput`.
- **Cambiar la semántica quote-only:** las tablas `collector_jupiter_route_quotes` exigen `quote_only=true, transaction_built=false, simulated=false, execution_ready=false`. No se tocan. El adapter nuevo es una vía separada con su propio origen de evidencia.
- **Optimizar la estrategia o prometer rentabilidad:** el P0 no evalúa edge; solo demuestra que el mecanismo produce outcomes reales y reconciliados.

## 6. Riesgos y guardas fail-closed

| Riesgo | Guarda (ya existe o a añadir) |
|---|---|
| Contar fills de quote-model como validados | `persist_validated_round_trip` exige origen `LocalValidatorConfirmedExecution` en ambos legs; el DoD D2 lo verifica por SQL. La evidencia del quote-model lleva `model_only: true` y nunca pasa por ese importador. |
| Cantidades de token redondeadas en f64 | `exact_token_amount_raw` rechaza lo no representable; el contrato de evidencia exige `sell_input == buy_output` en raw. Añadir el test del paso 6. |
| Decisión stale ejecutada por el worker | Ventana de 120 s en `_enqueue_latest_authorized` + re-verificación de `StrategyInput` y gate adaptativo en el importador. El runner debe re-validar el manifest (`--check-only`) antes de ejecutar. |
| Pool auto-seleccionado sin liquidez o con owner distinto | `--auto-manifest` verifica owners y liquidez; el runner falla cerrado si el manifest no pasa `--check-only` (verificado en `run_p0_localnet_acceptance.sh`). |
| Job duplicado tras crash del worker | `ON CONFLICT DO NOTHING` en `paper_localnet_worker_jobs`; idempotencia `{key}:buy`/`:sell` en el ledger; reconciliación contra snapshot remoto antes de importar. |
| Daemon caído a mitad de ciclo | `restart: unless-stopped`; `recovery_snapshot` + `from_recovery` al arrancar; heartbeat `degraded` en vez de cierre fabricado. |
| Proveedores en desacuerdo o slot gap | Gates de quorum 2/2 y 100% de acuerdo en el builder; `slot_gap_detected` bloquea. No se relajan para forzar entradas. |
| Token-2022 / extensiones desconocidas | Fail-closed en el contrato de quote y en el builder de evidencia; solo SPL clásico con acuerdo dual está admitido. |
| Local validator con consumo alto en el VPS | Servicio con perfil `localnet`, desactivado por defecto, volumen dedicado; ejecutar solo durante la aceptación supervisada. |
| Confundir Neon (investigación) con la base del VPS | Son bases separadas, no replicadas. El DoD se mide en la base donde corre la aceptación; indicarlo en el reporte. |

## 7. Orden de ejecución recomendado

```
0. Reconciliar HEAD (S) ──────────────┐
1. Inventario StrategyInput (M) ──────┤ sin VPS
3. Route-binding (M) ─────────────────┤
6. Salidas exactas / tests (S) ───────┘
2. Frescura dual-RPC / #249 (M) ──────┐
4. Primer round trip VPS (M) ─────────┤ con VPS
5. Kill/restart (M) ──────────────────┤
7. Serie 20 → 30 → 50 (L) ────────────┘
```

El orden importa: el paso 3 sin el paso 1 es adivinar qué campo falta; el paso 4 sin el paso 2 es ejecutar con evidencia stale y fracasar en el gate; el paso 7 sin el paso 5 es acumular trades sobre un mecanismo de recuperación no probado.

## 8. Estado de las issues (verificado 8 dic 2026, API pública de GitHub)

| Issue | Estado | Criterio de aceptación ya escrito (resumen) |
|---|---|---|
| #258 — Cerrar el lifecycle PAPER y gates restantes | **Abierta** (creada 6 dic) | Staging run con 2 RPC independientes: ≥1 candidato con provenance completa, round trip simulado validado, supervivencia a kill/restart sin fills duplicados, mismo learner reconstruido. Incluye el "next implementation slice": worker localnet opt-in que consuma solo IDs de candidato frescos y corroborados, con preflight antes de clonar, evidencia sellada, e import por el daemon existente. No ser servicio Compose por defecto ni auto-ejecutarse en producción. |
| #155 — Fills PAPER validados, construidos y simulados por RPC | **Abierta** (4 dic) | Sin fills desde quote-only; tests locales deterministas buy+sell prueban build → simulación → fill → ledger → outcome cerrado → learner; daemon matado/reiniciado restaura posiciones, cost basis, PnL e idempotencia; sin signer, wallet fundada, envío ni Mainnet. PR #157 (contrato de evidencia) fusionado; PR #160 (harness AMM determinista, no validador) pendiente de verificar en HEAD. |
| #235 — Conectar el lifecycle PAPER a un adapter real de build+simulación | **Abierta** (5 dic) | Candidato → StrategyInput → gates → BUY simulado → posición persistida → SELL exacto → cierre reconciliado → score/outcome → learner → restart restore. Quote-only nunca crea fills. Exige deltas de filas Neon y heartbeat, no solo CI. |
| #87 — Conectar decisiones con fills y salidas basadas en quotes | **Abierta** (3 dic) | Solo evidencia real; entradas/salidas con quotes size-specific y costes estresados; restart restaura sin doble conteo; tests PostgreSQL + Rust; LIVE desactivado. Su auditoría del 4 dic (daemon no invoca `open_adaptive_persisted`) **ya no coincide con el clon `e326f0c`** — ver §2.1. |
| #168 — Tracker P0–P4 | **Abierta** (4 dic) | P0: build BUY exacto, SELL desde la cantidad raw recibida, journal durable, importación solo con evidencia `local_validator_confirmed_execution`, gate de origen local-test, kill/restart con PostgreSQL. Estado declarado: **P0 BLOCKED; P1 BLOCKED; P2 PARTIAL; P3 BLOCKED; P4 PARTIAL**. Su actualización del 4 dic confirma que el camino localnet está cableado en código y que el script de aceptación verifica exactamente 2 fills, 1 closed outcome y 1 profit score — pero no se ha ejecutado contra VPS/Neon. |
| #249 — Recuperar backlog dual-RPC (dependencia) | **Abierta** (6 dic) | Heartbeats de ambos proveedores avanzando tras reconectar; backlog no creciente; sin regresión de quorum; notificaciones diferidas recuperables. |

## 9. Por verificar (honesto: no afirmado en este plan)

1. **Diff `e326f0c → 768ddc8`**: qué cambiaron los PR #340–#344 (migraciones, freeze por stale-input, latch de integridad, runbook de recuperación) en los archivos citados. El plan entero depende de que el §2.1 siga siendo cierto en HEAD.
2. **Estado de merge de #147, #157, #160** en HEAD (esta sesión solo verificó que #157 está fusionado según el texto de #155 del 4 dic).
3. **Estado de #337 (quorum 2-de-3)** y de #336: no se consultaron en esta sesión.
4. **Conteos actuales en Neon/VPS**: el último snapshot citado es del 5 dic (0 fills/outcomes/scores). Tres días de PRs después, los conteos pueden haber cambiado; sin acceso de lectura no se afirma nada posterior.
5. **Si el camino quote-model (`open_candidate_paper_position`) ha creado algún fill en producción**: en el clon existe y es invocable; Neon 5 dic dice 0 fills, lo que sugiere que el gate nunca se abre (decimales sin verificar / transfer-fee incompleta / StrategyInput incompleto), pero no está demostrado cuál de los gates lo bloquea. El diagnóstico del paso 1 debe responderlo.
6. **Contenido completo de `deployment/run_p0_localnet_acceptance.sh`** y si `collector/paper_recovery.py` se invoca en el arranque del daemon o solo desde el collector (esta sesión solo leyó greps, no el flujo completo).
7. **Si `execute_requested_reduction_persisted` es invocada por el daemon** ante directivas `ReduceExposure` (afirmado en #87, no re-verificado en el clon).
8. **Si existe una política de full-exit por señal/tiempo/stop** distinta de la salida por revisión (paso 6).
9. **Umbral operativo real de calibración**: el código muestra tres umbrales distintos y reales — 20 (`adaptive.rs`), 30 + 2 periodos (`api.py::_derive_paper_strategy_cohort`), 50 (`portfolio_allocator.rs`). Este plan los adopta como DoD escalonado; **por verificar** cuál de ellos usa el runtime de calibración (`runtime_learning_calibration`) como criterio de `ready=true`.

## 10. Fuentes

- Investigación previa: `~/workspace/your_files/pumppilot-investigacion.md` (8 dic 2026).
- Código leído en el clon local `e326f0c`: `engine/src/execution_backend.rs`, `engine/src/paper_execution.rs`, `engine/src/paper_execution_evidence.rs`, `engine/src/paper_ledger_client.rs`, `engine/src/strategy_runtime.rs`, `engine/src/strategy.rs`, `engine/src/strategy_input_builder.rs`, `engine/src/collector_strategy_input.rs`, `engine/src/paper_snapshot.rs`, `engine/src/adaptive.rs`, `engine/src/portfolio_allocator.rs`, `engine/src/bin/paper_runtime_daemon.rs`, `collector/paper_quote_contract.py`, `collector/paper_ledger.py`, `collector/local_validator_paper.py`, `collector/local_p0_roundtrip.py`, `collector/localnet_paper_worker.py`, `collector/live_runtime_adapter.py`, `collector/local_execution_journal.py`, `collector/paper_recovery.py`, `collector/api.py` (fragmentos), `deployment/docker-compose.yml`, `deployment/run_p0_localnet_acceptance.sh` (fragmentos).
- Issues #258, #155, #235, #87, #168, #249: texto y estado leídos de la API pública de GitHub el 8 dic 2026 19:29–19:31 UTC.
- No se ejecutó `cargo test`, `pytest`, ningún script del repo ni `git pull` (red no disponible / fuera del alcance de preparación). `gh` no autenticado en esta sesión.
