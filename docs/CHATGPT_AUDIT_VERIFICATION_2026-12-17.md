# ChatGPT audit verification — 2026-12-17

Operator supplied an external audit (weaknesses 2.1–2.8, target layers
1–10) and ordered: verify what is true and fix all detected weaknesses
together. Verified against `main` `714209ee` by code reading, after the
PAPER E2E audit chain #573–#586 (`docs/PAPER_E2E_AUDIT_2026-12-17.md`).
Production at verification time: `ready=true`,
`awaiting_engine_input=17`, `evidence_validated=0`, blockers fluctuating
4–19/20 by cycle, `trades_opened=0`.

## Verdicts

| Point | Verdict | Evidence summary |
|---|---|---|
| 2.1 Execution readiness | **True in the validator, partial in production** | `collector/execution_readiness.py` validated digests by regex and cross-field equality only; a coherent synthetic fixture reached `execution_ready=True`. No production caller invokes it and every producer hardcodes `execution_ready=false`, so it was latent, not exploitable. Fixed in this change: digests are reconstructed from a verifiable manifest; synthetic evidence without a manifest is rejected. Producer authenticity (HMAC/typed object) remains required before connecting any producer. PR #414 stays paused and untouched. |
| 2.2 ExitEngine persistent | **Partial** | TP/SL complete only after a persisted fill and the TP1 flag is derived from fills (correct). But there is no OBSERVED→EXIT_PENDING→SUBMITTED→FILLED→RECONCILED state machine, no durable exit intent, and idempotency keys carried a timestamp, defeating ledger replay (a lost response froze the account instead of replaying). Deterministic keys fixed in this change; the durable intent table is the remaining design step, required before LIVE. Liquidity-floor exit never fires (liquidity always `None` in the adapter); no graduation exit. |
| 2.3 Complete costs | **Partial** | Pump curve/PumpSwap fees are dynamic and dual-RPC observed (protocol/creator/LP tiers, Block0, Token-2022 transfer fee). Gaps: ATA rent outside PumpSwap eligibility (`costs_complete` overstated, ~6.8% of a 0.03 SOL quote if the ATA must be created), Jito absent (silent zero) in Jupiter entry and exit tip never produced so exit `network_fees_complete` was always false, failed-transaction cost model exists ex-post with no production caller and a silent-zero default, no ex-ante failure-cost component. Jito policy and rent eligibility addressed in this change; failure-cost wiring remains. |
| 2.4 PAPER E2E | **Partial / not demonstrated** | The circuit exists in code end to end, but with the effective hot set (17 awaiting, batch 20) simultaneous freshness of all 7 components was mathematically impossible for more than ~4 mints (authority batch 2/min vs 120 s freshness), score-ordered producers starved the rest permanently, and an import ordering bug made `trades_opened>0` unreachable even if an intent executed (fresh boundary quote not persisted; `missing_evidence` checked before calibration/learner exemptions). Hot-set cap with lease, oldest-due-first producers and OHLCV provenance coherence fixed in this change. The localnet round trip is BUY→SELL immediate: outcome is round-trip cost, not holding alpha. |
| 2.5 Collector / quote gateway | **True for Jupiter, partial elsewhere** | Jupiter pacing is per-process: api and collector each pace keyless at 2.1 s, doubling the aggregate rate; no priority between exit quotes, fresh entry quotes, sell-depth ladders and background polling; 429 has no shared cooldown. RPC does have a decode/background scheduler with backpressure and 429 cooldown. A shared Jupiter gateway (single process or Postgres turn reservation) is the structural fix and remains open. |
| 2.6 Fast lane | **Partial** | Yellowstone exists but is off by default, in Python, advisory; Rust is not in the ingestion critical path; p50/p95/p99 histograms exist but no 100–150 ms end-to-end latency is demonstrated or claimed. |
| 2.7 Events / CurveMirror | **Partial** | Dual-provider quorum, slot/tx/event ordering and UNKNOWN-as-`None` exist. CurveMirror is replay/research, in memory, without verifiable snapshots, restore or fork rollback of its own. |
| 2.8 On-chain risk filters | **Partial, advanced** | Bundle/sniper/related-wallet/wash/authority/sell-depth evidence with conservative completeness bounds; confirmed/probable/unknown separation is implicit (`None` vs value), not a type; thresholds are not regime-sensitive. |
| Layer 1 Market Data | Partial | See 2.6/2.7; background RPC budget saturated by producers. |
| Layer 2 Market Intelligence | Partial | Real flow/buyer/graph/candle features; no regime/lifecycle in the decision beyond learner buckets; discovery score does not predict demand gates. |
| Layer 3 Risk Intelligence | Partial | See 2.8. |
| Layer 4 Strategy | Partial | One 7-stage `evaluate_entry`; no four independent strategies with own OOS metrics. |
| Layer 5 Execution/Cost | Partial | Pieces exist, no unified Cost Engine or Observed/PartiallyVerified/Executable/Rejected/InsufficientEvidence state; "complete" semantics differ per venue. |
| Layer 6 Risk/Allocator | **Resolved in code** | Sizing, correlation adjustment, 15% drawdown, daily-loss freeze, circuit breaker, audited global LIVE kill switch. |
| Layer 7 Exit Engine | Partial | See 2.2. |
| Layer 8 PAPER Ledger | Partial | Idempotent ledger, calibration caps and fill reconciliation are solid; no open-position→exit→close cycle in the outcome-producing route, import blocked (see 2.4). |
| Layer 9 Adaptive Learning | **Resolved in design, no data** | NetEdgeLearner/FTRL/Thompson/drift, only reconciled `ClosedTradeOutcome`, auxiliaries never open gates, versioned snapshots. Still no cohort validating edge. |
| Layer 10 Research | Partial | Walk-forward over reconciled closes, ≥300 OOS, expanding chronological folds; no purged splits/embargo or survivorship handling, acceptance criteria (PF ≥1.35, DD ≤15%, fee drag ≤40%, ≥2 regimes) not a single verifiable gate. |

## Fixed in this change

- Hot set `awaiting_engine_input` capped at 4 with a 5-minute lease
  (authority capacity 2/min × 120 s freshness), demoting the excess;
  producers ordered oldest-due-first instead of score-only, ending
  permanent starvation.
- OHLCV provenance coherence: newest fetch verifies the window
  (closed candles are immutable; decoder still requires fetch ≤900 s
  and newest opened ≤240 s).
- Execution readiness reconstructs digests from a verifiable manifest;
  coherent synthetic evidence without one is rejected.
- Deterministic exit idempotency keys; explicit Jupiter Jito policy;
  rent/cash completeness in eligibility.

## Remaining, prioritised with dependencies

1. **Shared Jupiter gateway** (2.5): single pacing owner or Postgres
   turn reservation, priority exit > fresh-entry > ladder > background,
   shared 429 cooldown. Depends on: nothing; do before raising hot set.
2. **Durable exit intents** (2.2): `paper_exit_intents` state machine,
   resume-or-fail on restart. Required before LIVE; PAPER risk is
   already bounded by ledger reconciliation.
3. **Failure-cost wiring** (2.3): connect the all-in attempt-cost model
   to `ClosedTradeOutcome` reconciliation with a complete attempt
   manifest (no silent zero); ex-ante failure-cost component in entry
   cost. Before outcomes feed learning at scale.
4. **Unified execution assessment** (layer 5): one state enum and
   per-component origin (observed/estimated/policy-zero/unknown);
   unknown mandatory component ⇒ InsufficientEvidence, no entry.
5. **Import attestation** (2.4): persist the fresh boundary-quote
   evidence in the intent and replay it at import; apply
   calibration/learner exemptions before the missing-evidence check.
6. **Fast lane** (2.6): Yellowstone confirmed as primary transport,
   Rust critical path, measured p50/p95/p99 end to end. Research
   target 100–150 ms only when network conditions allow; never claim
   it from CPU benchmarks. Depends on a Yellowstone token/endpoint
   decision by the operator; free-tier limits apply.
7. **Independent strategies** (layer 4) and **research hardening**
   (layer 10): four strategies with own OOS metrics; purged splits,
   survivorship/look-ahead controls, single acceptance gate
   (≥300 reconciled closes, PF ≥1.35, DD ≤15%, fee drag ≤40%,
   HAC LCB95 > 0, positive in ≥2 regimes). Depends on a closed cohort
   existing at all — which depends on 2.4 producing entries.
8. **Holding positions via ExitEngine** instead of instant localnet
   round trip: design decision for the operator, changes what the
   learner outcome measures.

## Verification expected on the VPS after deploy

- `awaiting_engine_input` sustained at ≤4, stable across cycles.
- `candidate_funnel`: `evidence_validated>0`, `strategy_evaluated>0`;
  blockers become strategy/evidence-field gates, not freshness churn.
- When a candidate passes: intent queued → claimed → journaled →
  imported, `trades_opened>0`, calibration counters move once.

CI retrigger: PostgreSQL integration failed once without annotations; verifying whether it reproduces.

## Weakness program continuation (post-#587)

Part 1 (#588, merge `07c5c794`): hot-set evidence cadence — slot
coverage hot-first with batch 4 (12 hot slots in 3 min inside the
5 min lease; the old 2/min needed 6 min and hot ordering was
discarded by re-sorting), route-quote batch 10→6 so background turns
stop starving hot refresh, daemon funnel split into `hot_funnel`
vs all candidates — and the shared Jupiter gateway (migration 102):
Postgres turn reservation across api/collector, priority
exit > entry > ladder > background with aging, shared 429 cooldown
honouring Retry-After, batch/ladder abort on 429, Jupiter env plumbed
to api and collector.

Part 2: durable exit intents (migration 103, state machine
observed→exit_pending→submitted→filled_partial/filled→reconciled,
idempotent create/advance, open-intent resume endpoint), attempt-cost
manifest table, failure cost with no silent zero (closed trade
without manifest is rejected), ex-ante failure-cost component, and
the unified execution assessment enum with per-component origin
(unknown mandatory ⇒ insufficient_evidence, no entry).

Still plan, not implemented: Yellowstone fast lane (operator token
decision), independent strategies and research hardening (need a
closed cohort), holding via ExitEngine instead of instant localnet
round trip (operator design decision).

## Continuación parte 3 (tras #588/#589, producción 17 dic ~13:15 CET)

Producción con hot=4: `evidence_validated=0` sostenido, blockers
`execution_readiness`/`incomplete_launch_behaviour_fields` 3-4/4. Causas
trazadas y corregidas juntas:

1. **Evidencia hot**: el hot set estaba en el límite matemático exacto
   (token-risk 2/min × autoridad ≤120 s = 4 mints, cero holgura) y dos
   presupuestos compartidos se asignaban al revés de la prioridad hot:
   las ladders de sell-depth de los 20 candidatos (5 turnos Jupiter
   cada una) superaban en prioridad a las route quotes hot, y la
   route-quote re-observaba quorum de autoridad duplicando el RPC
   background (~8 grants/min/proveedor: token-risk 4 + slot-coverage 4
   ya lo saturan). Correcciones: hot=2 (holder samples: ciclo token-risk ~100 s;
   solo 2 mints sostienen autoridad+holders frescos a la vez), lease 5→8 min, prioridad gateway route > ladder,
   sell-depth solo para hot, batch route-quote 6→4, backoff de fallo
   300→60 s, reutilización de autoridad fresca de token-risk, y
   slot-coverage no re-chequea slots incompletos vistos hace <120 s.
2. **Exit intents cableados**: intent creado tras recommend del
   ExitEngine y en review/reduce; directiva review/reduce crea el
   intent atómicamente en su transacción; `record_exit` avanza el
   intent en su transacción; clave reduce normalizada con generación
   (cantidad restante, replay-aware); recuperación al arrancar
   (filled→reconciled, pending resume por su camino); fallos
   transitorios de quote (Jito desconocido, fees>proceeds, parcial)
   esperan sin congelar la cuenta.
3. **Assessment unificado consumido en Rust**: productor en el
   envelope con origen por componente (policy-zero solo allowlist
   con policy_id, p. ej. Jito `not_routed_in_paper` ≠ desconocido);
   el decoder Rust recomputa el estado desde orígenes (ausente o
   malformado = InsufficientEvidence; mismatch ausente ya no es 0);
   `evaluate_entry` y el builder bloquean con
   `insufficient_execution_evidence`, que calibración y learner no
   pueden limpiar.
4. **Costes**: adaptador `attempt_cost_from_reconcile` desde
   `reconcile_dual_finalized_attempts` persistido en ambos caminos de
   `live_execution` (`all_in_cost_complete` real); manifiesto sellado
   por trade (migración 104, inmutable) con outcome v2
   `net = gross − success_cost − failed_cost − rent_loss`, sello solo
   con set de intentos completo y rent resuelto; aprendizaje solo con
   outcome v2 sellado (cierre PAPER sella desde fills, filtros en
   edge-history/cohorte/quality/walk-forward, parser Rust exige
   versión+digest, snapshot learner v2 invalida v1, sin registro
   directo sin sello); ex-ante geométrico `q/(1−q)·(signature+priority)`
   por pata con prior declarado `declared_failure_prior_v1` (q=0,10,
   identidad en el envelope), tip excluido por rollback atómico.

Verificación esperada tras desplegar: hot `evidence_validated>0` y
`strategy_evaluated>0` sostenidos, blockers pasando a gates de
estrategia/demanda, intents creados/avanzados/reanudados sin freeze
por quote transitoria, y `trades_opened>0` cuando un candidato pase.

## Continuación parte 4 (tras #590, producción 17 dic ~14:15 CET)

Producción con hot=2: `evidence_validated=0`, blockers
`execution_readiness`/`incomplete_launch_behaviour_fields`/
`incomplete_token_control_ownership_or_exit_risk_fields` 2/2,
`ohlcv_history` 1/2. Causas trazadas campo a campo:

1. **Bug CHECK gateway**: las clases de prioridad crecieron a cinco
   (exit/entry/route/ladder/background = 0..4) pero la migración 102
   dejó `CHECK (priority BETWEEN 0 AND 3)`: todo ticket background
   reventaba con CheckViolation, fallaba el ciclo route-quote entero
   y el poll pasaba siempre de 15 s a 60 s, dejando la quote hot sin
   holgura contra su bound de 120 s. Contadores de grants además
   desplazados una clase. Migración 105 + contadores corregidos.
2. **Presupuesto Jupiter keyless** (28,6 turnos/min): route hot
   4/min + ladder 1/min/mint 10/min + reserva entry cabe; el régimen
   anterior (ladder re-disparada por cache ~30/min + background
   route 5-10/min) ofrecía 41-45/min y las ladders concurrentes se
   abortaban entre sí tras quemar turnos. Correcciones: máx. 1
   ladder en sistema, throttle de re-disparo 45 s/mint, máx. 1 mint
   background por ciclo route, autoridad background solo desde store
   fresco, fallo background no retrasa el refresco hot, error de
   gateway sin backoff por mint.
3. **Slot coverage permanente**: `complete` exige fila raw terminal
   de cada par watched en ambos proveedores, pero nadie creaba la
   fila que un websocket perdió, y `pending` fuera de la ventana
   retry de 900 s / `expired` / `decode_error` condenaban el slot.
   Backfill de filas faltantes desde el getBlock dual ya verificado
   (misma evidencia exigida: deben decodificar con quorum dual).
4. **Hot imposible por score**: el router promovía mints con launch
   `partial` (creator/created_slot/created_at NULL) cuyos campos de
   behaviour exigen launch `complete` + slots cubiertos. Elegibilidad
   hot ahora exige launch completo con slot y fecha.
5. **Observabilidad**: log `hot_evidence_gaps` por mint hot con
   componentes faltantes, campos tipados faltantes, edad de cada
   componente y `missing_reason`, para nombrar el campo sin queries.

Verificación esperada tras desplegar: `next_poll_seconds=15` en
ciclos route con hot sano, gaps de quote hot <120 s sostenidos,
`hot_evidence_gaps` nombrando el campo restante si lo hay, y hot
`evidence_validated>0` sostenido cuando un mint completo reúna
frescura simultánea. Palanca mínima si el grifo gratuito no basta:
clave API gratuita de Jupiter (intervalo 1,1 s duplica turnos) —
decisión del operador, no necesaria según el presupuesto anterior.

## Parte 5 — completeness nunca complete, hot vacío (2026-12-17 tarde)

Producción tras #591: `hot_funnel received=0` sostenido; 64
candidatos `awaiting_evidence`, 7 con ≥35 velas, los 64 con
`token_launches.completeness='partial'`, ninguno `complete`.

Causa raíz: `complete` solo puede nacer decodificando la
transacción `create` con blockTime (`persist_token_launch_record`),
esa firma compite sin prioridad contra ~25× más intake del que el
techo dual gratuito decodifica (~32-40 firmas/min), la ventana de
retry muere a los 15 min y ningún productor posterior podía
promover un `partial` (slot coverage exige `created_at`, circular;
la vista Yellowstone nunca trae blockTime). Los candidatos se
seleccionan a ≥35 min de edad: la ventana del create cerró hace
≥20 min. Probabilidad de complete por mint ~3 %: una lotería, no
un estado alcanzable. Exigirlo en la elegibilidad hot (#591) dejó
el set vacío por construcción.

Decisión de semántica: no se acepta `partial` en elegibilidad ni
en gates. Los campos que faltan con partial (creator-sold, wash,
prior launches, rug rate, related-sold) son pruebas negativas
ancladas a creator/created_at; sin launch probado no hay ancla y
ninguna cota conservadora las sustituye sin inventar evidencia.
En su lugar se repara la fila a `complete` con la misma barra de
evidencia que el decode en vivo: nuevo loop `launch-repair-loop`
que, para los mejores candidatos awaiting con launch partial o
ausente (máx. 2/min, cooldown 10 min/mint), resuelve la firma más
antigua del mint vía `getSignaturesForAddress` en provider B
(clase background, paginación acotada a 5×1000, fail-closed si no
se alcanza el origen) y decodifica esa única transacción por el
camino dual existente. Si la firma más antigua no es un create
Pump, el launch queda partial y el mint sigue fuera del hot.

Observabilidad: el router loguea siempre `hot_eligibility` con el
embudo por condición (awaiting, eligible_complete, partial y su
composición, candles≥35, hot_after), también con elegibles=0.

Verificación esperada: `launch_repair_attempt ...
completeness_after=complete` en los primeros ciclos,
`hot_eligibility eligible_complete>0`, `awaiting_engine_input>0`
sostenido y hot `evidence_validated>0` cuando el set reúna
frescura simultánea.

### Parte 6 — launch repair: ciclos en TimeoutError (#594)

Producción tras #593 (main `b3849e27`, migración 106): solo 3 filas
en `launch_repair_progress`, una `paging` parada en 2 páginas/2.000
firmas, una `origin_reached` sin `completeness_after=complete`, y
`launch_repair_cycle_failed error_type=TimeoutError` cada ~70 s
(poll 60 s + ~10 s de trabajo), con 1 grant/min de
`launch_repair_signatures` y `eligible_complete=0` sostenido.

Causa raíz: la espera del scheduler RPC no tiene timeout, así que el
`TimeoutError` venía del timeout HTTP total compartido de 8 s
(`COLLECTOR_HTTP_TIMEOUT_SECONDS`, dimensionado para
`getTransaction`): una página `getSignaturesForAddress` de 1.000
firmas en el proveedor B gratuito lo supera de forma rutinaria. El
progreso solo se persistía cuando el intento completo retornaba, de
modo que la primera página completada se perdía, el cursor nunca
avanzaba y cada ciclo repetía la misma página. Además, una excepción
en un mint mataba el ciclo entero y dejaba al resto del batch sin
intento, y un decode de origen transitorio (`pending` /
`transaction_unavailable`) se marcaba `exhausted` igual que un
origen terminal sin create.

Arreglo: presupuesto HTTP propio para la página de firmas (30 s por
defecto; el pacing es por grants, así que no sube la tasa contra el
proveedor), presupuesto explícito de espera de slot background
(45 s, difiere al siguiente poll), fallos de transporte devueltos
como `unresolved` con motivo concreto (`http_timeout`,
`slot_wait_timeout`, `http_<status>`, `rate_limited`) conservando
las páginas completadas, persistencia del progreso por página en
cuanto completa, aislamiento por mint (`launch_repair_mint_failed`
+ cooldown corto, el batch sigue), y resultado del decode de origen
nombrado con `decode_status`: transitorio reintenta tras cooldown
corto, solo el terminal sin launch completo marca `exhausted`
(`origin_<decode_status>_not_complete_launch`), y un decode que
lanza se registra como `origin_decode_failed_<tipo>`. Migración 107
añade índice concurrente `(mint, slot, event_index)` para la sonda
de ancla, que antes escaneaba y ordenaba todos los eventos del mint
bajo el `command_timeout` de 10 s del pool.

Presupuesto con números: el share background es ~8 grants/min por
proveedor (40 slots/min, ratio decode:background 4:1); repair usa
como máximo 2 mints × 2 páginas = 4 grants/min, la mitad. Una
historia de 20.000 firmas sin ancla son 20 páginas = 10 polls
(~10 min) por mint en paralelo; con ancla temprana, normalmente un
poll. El timeout HTTP de 30 s no consume grants extra: solo deja
terminar el slot ya concedido.

Verificación esperada tras desplegar: `launch_repair_progress`
avanzando páginas cada poll sin `launch_repair_cycle_failed`,
`launch_repair_attempt ... completeness_after=complete
decode_status=decoded`, `hot_eligibility eligible_complete>0` y
`hot_after>0`.

## Parte 6: campos hot tras launch complete (2026-12-17 tarde)

Con el set hot poblado (`eligible_complete=5`, `hot_after=2`), los
campos faltantes tenían cuatro causas distintas, ninguna un gate de
estrategia:

1. **Token-2022 `unparsed` siempre**: el parser de extensiones leía el
   account-type en el byte 82, pero Token-2022 rellena hasta 165 y el
   TLV empieza en 166. Todo mint Pump real (400+ bytes) quedaba
   `unparsed` y `permanent_delegate`/`transfer_hook_present`/
   `default_frozen`/`non_transferable`/`transfer_fee_pct` eran
   desconocidos para siempre. Corregido el offset con verificación de
   padding a cero; los tests codificaban el layout erróneo.
2. **Slot coverage global inalcanzable**: exigía terminal dual de
   *todas* las transacciones vigiladas del bloque (cientos de trades
   ajenos contra un techo decode de ~32-40/min): 291/291
   `watched_notifications_not_terminal`, cero completas. Además el
   backfill chocaba con `AmbiguousParameterError` (parámetro sin cast)
   y el lookback de 240 min excluía mints hot antiguos. Nueva
   cobertura **mint-scoped** (migración 108): acuerdo dual de
   `getBlock` más terminal dual de solo las transacciones vigiladas
   cuyas claves tocan el mint, enumerables desde el bloque
   dual-verificado, así que ninguna transacción del mint puede
   esconderse y la prueba negativa (creator no vendió, sin snipers,
   sin wash) no se debilita. La cola decode prioriza esos pares.
3. **Holders en cooldown largo**: un 403/429 de
   `getTokenLargestAccounts` cegaba la evidencia 15-60 min contra una
   frescura de 120 s. Cooldown 120-600 s y solo para ese método.
4. **Route quotes invisibles**: ninguna quote persistida desde el
   9 dic y los fallos eran `LOG.debug`. Ahora warning con motivo.

Decisión de semántica: no se emiten cotas inventadas para estos
campos; cada uno tiene productor real una vez corregidos offset,
alcance y cooldown. La concentración de holders sigue incluyendo la
vault de la curva (decisión del operador pendiente, sin tocar
umbrales).

## Parte 7 — semántica de execution readiness por venue (2026-12-17 tarde)

Producción: hot=2, blockers `execution_readiness` 2/2, con
`jupiter_route_quote_unavailable reason=jupiter_no_route_or_quote_error`
en ambos mints hot. Los candidatos son mints en bonding curve de
Pump.fun, donde Jupiter no cotiza hasta graduar.

Causa raíz: el componente `execution_readiness` del envelope tenía un
único productor, la route quote de Jupiter (`collector_jupiter_route_quotes`),
así que para el venue exacto que selecciona la cola de candidatos el
componente era `missing` por construcción. El productor interno de
curva ya existía y persistía quotes netas dual-RPC
(`pumpfun_curve_quotes.net_quote_payload`: reservas quorum byte-idénticas
de ambos proveedores, fee schedule dual-RPC con transfer fees
Token-2022, priority fee dual-RPC, Jito policy-zero explícito), pero
nada lo cableaba al envelope; solo se usaba tras una decisión Enter
para el intent localnet, inalcanzable sin componente. Lo mismo
aplicaba a los campos derivados: sell-depth era solo ladder Jupiter
(5 turnos quemados en mints sin ruta), el sell quote del checkpoint
era solo Jupiter, y el refresh de frescura ≤3 s en el boundary de
decisión era solo Jupiter. Además el loop de quotes de curva
seleccionaba por intento más antiguo entre todos los launches con
refresh de 180 s, contra un bound de edad de componente de 120 s.

Decisión de semántica (mismos umbrales en todos los venues; cambia el
productor, no la barra):

- **Jupiter** (graduados / ruteados a PumpSwap): sin cambios. Route
  quote fresca ≤120 s, ladder 1x/2x/3x/5x, fees completas, refresh
  ≤3 s en el boundary.
- **Pump bonding curve**: prueba ejecutabilidad el estado de curva
  quorum dual-RPC no graduado y quote SOL, con net round trip de
  tamaño exacto y fee schedule completo (protocol/creator/lp/block0 +
  transfer fees), costes de cadena completos (signature + priority
  dual-RPC + Jito `not_routed_in_paper`, rent ATA conocido como
  requisito de caja recuperable, no como coste, igual que PumpSwap),
  sell-depth recomputada determinísticamente desde las mismas
  reservas quorum a 1x/2x/3x/5x con el mismo cap de impacto de 2 pp
  que la ladder, coste round-trip con la misma fórmula que Jupiter
  (route loss neta + cadena + expectativa de fallo ex-ante + reserva
  2×50 bps) y refresh ≤3 s desde el mismo productor dual-RPC en el
  boundary (`paper-curve-round-trip-quote`, throttle 90 s/mint para
  no quemar el share background: ~4 grants/proveedor por fetch).
  `execution_ready` sigue `false` y el componente `partial`: no se
  construye ni simula transacción, igual que con Jupiter quote-only.
  Fila stale (>120 s), graduada, no-SOL, sin quorum, con fees
  incompletas o aritmética inconsistente ⇒ componente `missing`.
- **PumpSwap interno**: no es productor del envelope. Su payload
  persistido no lleva impactos ni reservas, así que impacto
  entrada/salida y sell-depth no se pueden probar desde él sin
  inventar números. Sigue siendo el gate independiente de
  economía/identidad de ruta para el intent localnet; el componente
  tipado de un mint graduado viene de Jupiter ruteando a ese pool, y
  si Jupiter no puede rutearlo el componente queda `missing`
  (fail-closed), nunca sintetizado desde la quote PumpSwap.

Cableado: nuevo `collector/execution_venue.py` (validación fail-closed
de la fila, coste, depth desde reservas); `api.py` lee la última quote
de curva como sección del envelope, selecciona venue
Jupiter-fresco → curva, no gasta ladder Jupiter en mints de curva y
alimenta checkpoint sell-quote/depth desde la curva cuando Jupiter no
prueba; el loop de curva prioriza mints hot con refresh de 90 s y el
observe se extrae a `observe_curve_mint` compartido con el endpoint
de boundary; el daemon cae al quote de curva cuando el de Jupiter
falla, con la misma attestation para replay en import localnet. El
validador con manifiesto `collector/execution_readiness.py` sigue sin
productor en producción y no se confunde con este componente: nadie
marca `execution_ready`.

Verificación esperada tras desplegar: en mints hot en curva,
`hot_evidence_gaps` deja de nombrar `execution_readiness` como
componente faltante (pasa a `partial` con `venue=pump_bonding_curve`),
desaparecen los `jupiter_no_route_or_quote_error` como causa de
blocker hot y las ladders Jupiter para esos mints, y los blockers
restantes pasan a ser gates reales (frescura ≤3 s en el boundary,
depth ≥2, coste, edge sin calibrar/calibración, resto de evidencia).
Sin LIVE, sin flags rápidos, sin bajar umbrales.

## Parte 8 — Slot coverage nunca ejecutó; holders sin método en el par gratuito

Producción tras #595: `slot_coverage_cycle_failed
error_type=PostgresSyntaxError` en 7/7 ciclos y
`collector_mint_slot_coverage` con 0 filas. La SQL de selección usaba
`AS o(offset)` y OFFSET es palabra reservada en PostgreSQL. Corregido
el alias a `slot_offset`, con trampas secundarias cerradas: pending
obsoletos fuera de la ventana de retry (900 s) nunca terminales con
backfill `DO NOTHING` (ahora revival acotado de `received_at`), recheck
que quemaba dual getBlock por ciclo (ahora recheck DB-only con pares
dual-verificados en memoria; la completitud sigue exigiendo terminal
dual de todos los pares) y `block_unavailable` silencioso que consumía
el batch (ahora persistido con log, sin degradar filas completas).
Mismo presupuesto ≤4 getBlock/proveedor/min.

Holders: `getTokenLargestAccounts` no está disponible en el par
gratuito actual — publicnode responde 403 siempre y solana-public 429
ya a ~1 probe/120 s; cero filas holder frescas, la más nueva legacy de
hace ~11,5 días. Ninguna cadencia crea frescura ≤120 s sin método.
Arreglo fail-closed: separar 403/-32601 (probe 900–3.600 s) de 429
(backoff del método sin cooldown global del proveedor, que envenenaba
decode), SQL de candidatos con MIN de frescura y filtro al par
configurado, periodo token-risk ≤90 s hot-first y vía deferred sin
gastar presupuesto holder. Derivar top10 de eventos decodificados no
es válido (transferencias SPL fuera de pump no se decodifican).
Decisión del operador pendiente: proveedor con el método habilitado
(Alchemy C: ~2,3 M CU/mes para 2 hot/90 s, dentro del tope duro 5 M,
pero exige segundo proveedor que acuerde) y semántica de acuerdo
entre proveedores. Concentración incluyendo vault y umbrales intactos.

## Parte 9 — Token-delta vs quote-delta, curva tapada y Helius 429

Producción 17 dic ~20:45 CET (main `8ef8f80c`): hot=2,
`evidence_validated=0`, gaps en bundle/wash/related/funding-cluster,
checkpoint holders/sell_depth y execution_readiness con
`missing_reasons=no_fresh_size_specific_buy_sell_quote_any_venue`
(missing real, no solo la etiqueta partial).

Causa transversal: en bonding curve el quote es SOL nativo, que nunca
se etiqueta como quote token; todo buy/sell pre-graduación quedaba
`quote_delta_missing` y `_delta_row` descartaba el delta de token
exacto. Separada la completitud de token de la de quote: creator_sold,
bundle, related_sold y wash (ahora medido en unidades de token, ventana
5m cerrada) usan token-deltas exactos; la semántica de quote/PnL no
cambia. Cotas conservadoras tipo #586: pct de ventas/bundle capado a
100 ante churn, bundle con funding desconocido acotado por todas las
compras del slot creado, concentración con <20 cuentas acotada por el
residual completo, y veneno `provider_count` acotado a eventos bought.

Execution readiness: la fila curva más reciente podía ser degradada
(fee/priority fallido) y tapar una válida <120 s; ahora se selecciona
la última fila válida (quorum+fees+no graduada+net payload) y
`curve_execution_data` revalida todo. Poll del loop 20→5 s (solo DB),
semáforo 2 para los hot y backoff de fallo hot capado a 60 s.
`hot_evidence_gaps` loguea `component_statuses` para distinguir
partial presente de missing real.

Helius 429: el ritmo (2 largest+2 multiple por ciclo, pico 0,67/s,
~115k créditos/mes) está muy por debajo del free documentado
(10 req/s, método 1 crédito); tras 240 s de silencio el primer largest
seguía 429 desde la VPS mientras la misma clave responde desde Muse,
lo que apunta a límite por IP/edge o concurrencia de scans. Arreglo:
pacing D a 5 s inyectado en compose (antes la env `_D` no llegaba),
re-chequeo de cooldown tras la espera de pacing (el segundo mint ya no
doble-incrementa el cooldown) y log del cuerpo 429 saneado con
Retry-After. Si el 429 persiste es IP/edge: D puede pasar a Ankr
gratis (500 créditos/llamada, 200M/mes) solo con env
(`SOLANA_PROVIDER_D_ID=ankr`, `SOLANA_PROVIDER_D_KIND=ankr`,
`SOLANA_PROVIDER_D_HTTP=https://rpc.ankr.com/solana/<clave>`), con
costes/cap propios (100M créditos/mes). Sin bajar umbrales, sin LIVE.
