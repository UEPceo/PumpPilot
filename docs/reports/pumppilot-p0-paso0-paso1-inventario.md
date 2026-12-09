> **Nota de archivo:** informe de trabajo / instantánea de auditoría con fecha indicada
> en el título o en el encabezado original. No es un runbook ni documentación
> operativa. El estado en vivo (VPS, base de datos, salud de proveedores,
> PRs y HEAD de `main`) ha avanzado desde esa fecha: verifica el estado real
> antes de actuar sobre lo que aquí se afirma.

# PumpPilot — Paso 0 + Paso 1: reconciliación con HEAD e inventario de StrategyInput

- **Fecha:** 9 dic 2026. **Clon local:** `e326f0c` (8 dic 13:28 UTC). **HEAD verificado:** `a4a695b` (merge PR #348, 8 dic 2026 22:52 UTC, API pública GitHub).
- **`git fetch` / `git pull` FALLARON** por red (`RPC failed; curl 56`). La reconciliación se hizo con la API pública de GitHub + archivos raw de `main` descargados a `/tmp/p0head` (sin modificar el repo). 44 commits por delante de `e326f0c`, 58 ficheros cambiados.
- **Conteos Neon/VPS del 5 dic (0 fills/outcomes/scores) NO re-verificados:** sin acceso a BD en esta sesión; siguen siendo el último snapshot conocido.

## Paso 0 — Diff `e326f0c..a4a695b` vs §2.1 del plan

### Confirmado en HEAD (mismas piezas, nuevas líneas)

| Afirmación del plan (§2.1) | Estado en HEAD |
|---|---|
| `open_candidate_paper_position` daemon:400, llamado :823; camino quote-model existe | **Confirmado.** daemon:418, llamado :871 (`/tmp/p0head/engine/src/bin/paper_runtime_daemon.rs:418,871`) |
| `process_local_validator_roundtrips` daemon:345, llamado :1517 | **Confirmado.** daemon:363, llamado :1607 |
| `persist_validated_round_trip` paper_execution.rs:314, exige origen LocalValidator en ambos legs | **Confirmado.** paper_execution.rs:369; check en :409-410 |
| `assess_jupiter_round_trip_quote_model` paper_snapshot.rs:522 | **Confirmado.** paper_snapshot.rs:600 |
| `execute_review_exit_if_ready` daemon:940; `exact_token_amount_raw` :25 | **Confirmado.** daemon:988 y :28 |
| `execute_requested_reduction(_persisted)` paper_execution.rs:986/:1013 | **Confirmado.** paper_execution.rs:1085/:1112 |
| Única implementación de `ExecutionBackend`: `DeterministicFixtureBackend` | **Confirmado.** `engine/src/execution_backend.rs:202-223` sin cambios (no está en el diff) |
| `strategy_input_builder.rs`, `strategy.rs`, `localnet_paper_worker.py` | **Sin cambios** (no están entre los 58 ficheros del diff) |
| PR #147 quote wiring, #157 contrato de evidencia | **Fusionados** 4 dic 2026 (merge `25b65b2` y `92062d1`, API GitHub) |
| PR #160 harness determinista | **Cerrado SIN fusionar** (API: `state: closed, merged: false`) — resuelve el "por verificar" del plan: **no está en HEAD** |
| PR #337 quorum 2-de-3 | **Sigue abierto, draft** (API GitHub, 9 dic) |

### Invalidado o cambiado materialmente en HEAD

1. **Elegibilidad quote-model ya no exige retorno estresado > 0** (PR #338, commit `c876d3f`, fusionado 8 dic 18:22 UTC). Ahora es coste medido: `round_trip_cost_fraction` admisible (0–`MAX_FEE_DRAG` y ≤ 0.20) y edge bruto esperado > coste + buffer (`paper_snapshot.rs:538-599,655-672`; daemon:434-551). Nuevo gate duro: `quote.age_ms > 3_000` → `None` (daemon:434). La evidencia persistida añade `round_trip_cost_fraction` (daemon:567).
2. **Nuevo: entry-freeze** (PR #343, `f2b5644`). `collector/entry_freeze.py`, `collector/runtime_entry.py`, `adaptive_entry_freeze_command` + consts `ENTRY_FREEZE_*` en `paper_execution.rs`; el daemon persiste el freeze por ciclo (daemon:1068-1070,1138-1140,1286). El freeze por stale-input es liberable; `risk_limit`/`integrity` no. **Interacción con el worker:** el worker exige `entries_frozen=FALSE` (ver contrato abajo).
3. **Nuevo: ensamblaje de evidencia en vivo** (PR #339, `a20ec6c`, 8 dic 18:40 UTC). `collector/strategy_evidence.py` (1.149 líneas, nuevo), `collector/sell_depth.py` (229 líneas, nuevo), `collector/launch_checkpoints.py`, `collector/token2022_extensions.py`, `collector/calibration_status.py`, `collector/paper_account_unpause.py`, migraciones 057–061. La API ahora calcula campos reales y una escalera de sell-depth (ver Paso 1).
4. **El decoder Rust ya propaga quorum real** (`collector_strategy_input.rs:520-546`, +122/-10): lee `provider_count`, `matching/mismatched_provider_count`, `provider_agreement_coverage_pct`, `slot_gap_detected` del payload cuando existen (antes hardcodeados 0/`None`/`true`). **Pero `api.py` nunca emite esos campos en `execution_data`** (ver hallazgo estructural en Paso 1), así que el fallback sigue mandando.
5. **Calibración fail-closed** (PR #342, `5926277`): conteos con límite + timeout 3 s. PR #340 migraciones en arranque, #341 latch por continuidad de slot, #344 runbook de recuperación, #345 RPC por defecto (PublicNode + Solana Foundation), #346 unpause auditado, #347 Tailscale, #348 nombre del endpoint en logs. Ninguno toca el loop de decisión salvo #338/#339/#343.

## Paso 1 — Inventario de StrategyInput por campo (HEAD)

Gates Rust en `engine/src/strategy_input_builder.rs` (sin cambios) y `engine/src/strategy.rs:103-290` (7 etapas; cohorte `None`/`Unproven` → `research_mode`, tamaño capado a `risk_fraction ≤ 0.001`, `strategy.rs:222-279`). Adaptador: envelope ≤ 10 s (`collector_strategy_input.rs:11,654`), componente ≤ 120 s (`:12,677`).

| # | Componente | Gate (falla → WATCH) | Quién lo produce (HEAD) | Sabido ausente/stale (snapshot 5 dic, sin re-verificar) |
|---|---|---|---|---|
| 1 | `token_snapshot` | `source_lag_ms ≤ 75_000`; liquidez y market-cap finitos > 0; mint/freeze authority, `top10_holder_pct`, `creator_rug_rate` presentes (`strategy_input_builder.rs:111-119`) | `collector/api.py:3075-3107` (snapshot de mercado + quorum de autoridades) + `strategy_evidence.py:689-695` (`apply_strategy_evidence` rellena `top10_holder_pct`/`creator_rug_rate` desde `holder_concentration`) | Stale ~294 s de lag. **Nuevo en HEAD:** los dos campos antes `None` en `api.py` ahora se calculan cuando hay datos de holders |
| 2 | `onchain_graph` | `edge_count, connected_wallets, event_count, evidence_count, provider_confirmed_evidence_count > 0`; cobertura `== Some(100.0)`; `latest_event_age_ms ≤ 120_000` (`strategy_input_builder.rs:120-126`) | `collector/api.py:3117-3136` desde `wallet_graph_evidence` (conteos confirmados por proveedor + cobertura). Estado siempre `"partial"` | Parcial (sin detalle en el snapshot) |
| 3 | `launch_behaviour` | `assess_launch_behaviour().eligible_for_paper_review` (`strategy_input_builder.rs:127-129`) | `collector/api.py:3145-3172` (feeds + flujo dual-provider + `token_launches` + `launch_checkpoints`) + overlay de `strategy_evidence.py:696-711` (creator vendido, bundle, snipers, compradores externos, wash, lanzamientos previos) | Parcial |
| 4 | `token_control_and_ownership_risk` | `assess_rugpull().block_new_entries == false` y `observed_at_ms` fresco ≤ 120 s, no cero ni futuro (`strategy_input_builder.rs:130-132,158-161`) | `collector/api.py:3242-3251` (observaciones de autoridad de mint, estado `"partial"`) + `strategy_evidence.py:712-727` (permanent delegate, transfer hook, default frozen, non-transferable, transfer fee, % vendido creator/relacionados, funding cluster, liquidez hace 60 s, drawdown). Campos Token-2022 nuevos en `api.py:2852-2854` | **Ausente** el 5 dic. Ahora se emite como parcial + campos calculados si hay quorum de autoridades y holders |
| 5 | `ohlcv_history` | `≥ 35` velas válidas (`strategy_input_builder.rs:133-135`); el decoder rechaza cualquier vela inválida (`collector_strategy_input.rs:242-248`) | `collector/api.py:3178-3224` desde `collector_ohlcv_candles`: 60 s, máx. 300, un solo proveedor, huecos contiguos de 60 s, cada vela con `fetched_at ≤ 120 s`. `"available"` solo si completa, si no `"partial"` | **0 velas** |
| 6 | `execution_readiness` | Quorum: `provider_count ≥ 2`, `matching ≥ 2`, `mismatched == 0`, cobertura `== Some(100.0)`, `slot_gap_detected == false` (`strategy_input_builder.rs:136-140`); sell quote fresca, `sell_quote_age_ms ≤ 3_000`, `sell_depth_to_position_ratio ≥ 2.0`, coste 0–0.20, gross 0–1.0, buffer 0–0.10, impactos entrada ≤ 3.0 / salida ≤ 5.0, edge neto > 0 (`:141-145,60-79`) | `collector/api.py:3262-3310` (quote Jupiter `/order`, fresca ≤ 120 s; estado `"partial"` o `"missing"`) + `strategy_evidence.py:728-730` (`sell_depth_to_position_ratio` desde la escalera 1x/2x/3x/5x de `sell_depth.py:108`) + derivaciones del decoder (`collector_strategy_input.rs:530-554`: `sell_quote_fresh` desde `quote_age_ms ≤ 3000`; impactos desde `buy/sell_price_impact_pct`) | **Ausente** el 5 dic. **Hallazgo estructural nuevo (ver abajo)** |
| 7 | `account_risk_snapshot` | 7 valores finitos; `equity > 0`; `0 < risk_fraction ≤ 0.01`; `0 < stop < 0.50`; `max_position > 0`; `current_exposure ≥ 0`; `max_exposure > 0`; `0 ≤ daily_loss < 0.03` (`strategy_input_builder.rs:146-157`); el decoder exige los 7 campos completos (`collector_strategy_input.rs:124-144`) | `collector/api.py:3031-3047` y `:3313-3335` (ledger PAPER reconciliado + política de riesgo; estado `available`/`partial`/`missing`) | Parcial |
| 8 | `strategy_cohort` | Ausencia → `missing_evidence: closed_trade_strategy_cohort` → WATCH (`strategy_input_builder.rs:106-109`); `Losing` → Reject; `Unproven`/`None` → `EnterPaperResearch` con tamaño capado (`strategy.rs:222-279`) | `collector/api.py:3354-3362` + `_derive_paper_strategy_cohort` (`api.py:82-130`): `consistently_profitable`/`losing` exigen `≥ 30` cierres y `≥ 2` periodos de 30 días; si no, `unproven`. Estado siempre `"available"` | 0 cierres → `unproven`. **No bloquea la entrada** (solo la pasa a modo investigación) |

### Hallazgo estructural de Paso 1 (el bloqueo nº 1 del P0)

`collector/api.py` **nunca emite** en `execution_data`: `provider_count`, `matching_provider_count`, `mismatched_provider_count`, `provider_agreement_coverage_pct`, `slot_gap_detected`, `round_trip_cost_fraction`, `expected_gross_edge_fraction`, `minimum_net_edge_fraction` (grep: 0 ocurrencias en todo `api.py`). El decoder aplica fallbacks fail-closed (`collector_strategy_input.rs:320-326,530-546`): `provider_count = 1` si hay `quote_provider` (si no, 0); `mismatched` inválido → `u8::MAX`; cobertura `None`; `slot_gap_detected = true` si falta; coste/edge/buffer `None`. Resultado: `adapt_collector_strategy_input` devuelve siempre `MissingComponents` con `incomplete_execution_provider_quorum_and_slot_continuity` **y** `incomplete_execution_exit_depth_and_all_in_costs` (`collector_strategy_input.rs:694-711`), y `open_candidate_paper_position` aborta antes de evaluar el quote-model (daemon:448-456). **El camino quote-model existe pero hoy no puede abrir ninguna posición por esta vía, igual que el camino localnet.**

Nota: los estados `"partial"` fijos de `api.py` (`token_snapshot`, `onchain_graph`, `launch_behaviour`, `token_control`, `execution_readiness`) hacen que `missing_components` del envelope nunca esté vacío, pero el decoder Rust ignora el estado salvo `"missing"` (`collector_strategy_input.rs:327-354`), así que es cosmético, no bloqueante.

## Contrato de encolado del worker (sin cambios en HEAD)

`collector/localnet_paper_worker.py:25-80` (`_enqueue_latest_authorized`) y `:82-131` (`_claim_one`, re-verifica todo al reclamar):

- Última observación por mint; join con `paper_decisions` por `account_id + mint + evidence.candidate_observation_id = observation_id + action`; cuenta con `paused=FALSE AND entries_frozen=FALSE`; `action IN ('EnterPaper','EnterPaperResearch')`.
- `evidence` JSON con `execution_route.venue='pumpswap' AND verified='true'` **y** `strategy_route.venue='pumpswap' AND verified='true'`.
- `created_at` y `observed_at_ms` dentro de los últimos **120 s** y no futuros; `ORDER BY created_at ASC LIMIT 5`; `round_trip_id = 'p0-' + decision_id` sin guiones; `ON CONFLICT DO NOTHING`.
- `_run_job` (`:149+`): subproceso `python -m collector.local_p0_roundtrip --round-trip-id …`; intento fallido o ambiguo es terminal, nunca se re-emite. `main` (`:215+`): exige `PAPER_LOCALNET_WORKER_ENABLED=true` (defecto `false`); poll 5–120 s.
- **Nadie emite el route-binding:** grep de `execution_route`/`strategy_route` en daemon, `paper_ledger_client.rs` y `paper_ledger.py` (HEAD): **0 ocurrencias**. El worker sigue encolando 0 por diseño fail-closed.

## Lista priorizada de fixes para Paso 2/3

1. **Emitir quorum + coste/edge en `execution_data`** (bloqueo nº 1): `provider_count`/`matching`/`mismatched`/`coverage`/`slot_gap_detected` desde el quorum dual-provider (`collector/reconcile_provider_quorum.py`); `round_trip_cost_fraction` con la lógica de coste medido ya existente en Rust (`paper_snapshot.rs:565-599`); `expected_gross_edge_fraction` / `minimum_net_edge_fraction` — hoy no tienen productor en ningún sitio: decidir quién los fija (política de estrategia). Archivos: `collector/api.py:3262-3310`, `collector/strategy_evidence.py`.
2. **Route-binding PumpSwap** (bloqueo nº 2): implementar la opción A del plan — el daemon persiste `execution_route`/`strategy_route` `{venue: pumpswap, verified: true, …}` en el `evidence` de la decisión — o documentar otra vía. Archivos: daemon (`process_candidate_preselection` / `open_candidate_paper_position`), `paper_ledger_client.rs`, `collector/paper_ledger.py`.
3. **Frescura de entrada** (depende de #249, abierta): snapshot ≤ 75 s, envelope ≤ 10 s al decodificar, sell quote ≤ 3 s. Verificar heartbeats/slots tras el despliegue de `a4a695b` en la VPS (en curso la noche del 8–9 dic según memoria).
4. **OHLCV**: verificar 35 velas contiguas 60 s, un proveedor, `fetched_at ≤ 120 s` en VPS/Neon; es un gate independiente del resto.
5. **Medir `token_control` con el diagnóstico del Paso 1** (test de contrato por campo + query/endpoint de qué componente bloquea por mint): el código nuevo (`strategy_evidence.py`, `token2022_extensions.py`) puede haberlo cerrado, pero no hay evidencia runtime.
6. **Vigilar el entry-freeze (#343):** un freeze stale latcheado bloquea el worker (`entries_frozen=FALSE`); verificar que se libera al recuperar frescura y que `risk`/`integrity` no quedan latcheados por error.
7. **Re-verificar conteos** en Neon/VPS (fills/outcomes/scores/heartbeats) en cuanto haya acceso de lectura; el snapshot del 5 dic ya no es evidencia actual.

## Fuentes

- API pública GitHub: HEAD `a4a695b`, compare `e326f0c...a4a695b` (44 commits, 58 ficheros), PRs #147/#157/#160/#337/#338/#339 (estados y merges citados arriba).
- Archivos raw de `main` en `/tmp/p0head` (efímeros; el clon local sigue en `e326f0c`): daemon, `paper_snapshot.rs`, `paper_execution.rs`, `collector_strategy_input.rs`, `strategy_input_builder.rs`, `strategy.rs`, `collector/api.py`, `collector/strategy_evidence.py`, `collector/sell_depth.py`, `collector/localnet_paper_worker.py`.
- Plan P0: `~/workspace/your_files/pumppilot-p0-paper-loop-plan.md` (§2.1, §2.2, §3 pasos 0–1).
