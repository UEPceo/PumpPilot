> **Nota de archivo:** informe de trabajo / instantánea de auditoría con fecha indicada
> en el título o en el encabezado original. No es un runbook ni documentación
> operativa. El estado en vivo (VPS, base de datos, salud de proveedores,
> PRs y HEAD de `main`) ha avanzado desde esa fecha: verifica el estado real
> antes de actuar sobre lo que aquí se afirma.

# PumpPilot P0 — Diagnóstico fixes #3 (frescura), #4 (OHLCV), #5 (token_control)

- Fecha: 9 dic 2026. HEAD verificado: `a4a695b` (main). Repo: UEPceo/PumpPilot.
- Alcance: solo lectura. Sin cambios en thresholds, gates ni flags LIVE/Devnet. Sin merge.
- PR abierto: **#351** — diagnóstico #5 (ver abajo). Nada para #3/#4 sin datos runtime.

## Veredicto por fix

| Fix | Veredicto | Resumen |
|---|---|---|
| #3 Frescura entrada | **Satisfacible en diseño; necesita datos runtime** | Productores con cadencia nominal suficiente (30 s mercado, 10 s envelope); el riesgo es cola/carga, no el código. |
| #4 OHLCV | **Bloqueado probablemente por throughput; necesita datos runtime** | El poller GeckoTerminal (1 par / 10 s global) no puede refrescar `fetched_at ≤ 120 s` si la cola supera ~12 pares. |
| #5 token_control | **Bloqueado probablemente por diseño; diagnóstico añadido (PR #351)** | Los 24 campos de `assess_rugpull` tienen productor, pero la edad de la sell quote (≤ 1.500 ms) se alimenta de un quote almacenado que se refresca cada 30–60 s. |

## #3 Frescura — diagnóstico de código

Gates (Rust): `token_snapshot.source_lag_ms ≤ 75_000` (`strategy_input_builder.rs:111`); envelope `≤ 10 s` al decodificar (`collector_strategy_input.rs:11,654`); componente `≤ 120 s` (`:12,677`); sell quote `≤ 3.000 ms` (daemon `:434,442`).

- **Snapshot**: `collector/market_observer.py` — DexScreener, lotes de 30 mints, `TOKEN_REFRESH_SECONDS` 30 s por defecto, loop 2 s. `collector/api.py:2761` prefiere fila WSOL con `observed_at ≥ now()-75 s`; si no hay, cae a la última fila (stale) y `source_lag_ms = now - observed_at` supera el gate. Satisfacible si la cola de mints candidatos es pequeña; throughput máx. ~15 mints/s. Cola: `paper_candidate_queue` + observaciones shadow (ventana 62 min, prioridad 0).
- **`market_cap_sol` depende de la autoridad**: `_sol_market_metrics` (`api.py:127`) solo calcula `market_cap_sol` si `authority_data` existe (quorum dual-provider fresco ≤ 120 s). Si la autoridad está stale, el snapshot también falla por `complete_token_snapshot_controls_and_market`.
- **Envelope 10 s**: `generated_at_ms` se fija tras todas las queries del handler (`api.py:2967` y ss.), incluido `fetch_strategy_evidence_rows` + escalera de sell-depth (hasta 4 quotes Jupiter). Si el handler tarda > 10 s, el daemon rechaza con `StaleEnvelope`.
- **Sell quote 3 s**: la usa el daemon con su propio quote fresco (`paper_round_trip_quote`, `max_age_seconds=3`), no el quote almacenado. En principio satisfacible.

Punto de fallo más probable: **cola de mints del market observer** (lag > 75 s) o **latencia del handler de strategy-input** (> 10 s).

## #4 OHLCV — diagnóstico de código

Gate: `≥ 35` velas válidas, contiguas 60 s, un solo proveedor, `fetched_at ≤ 120 s` por vela (`api.py:3178-3224`; decoder `collector_strategy_input.rs:242-248,561-610`). Estado `"available"` solo si completa; si no, el decoder descarta las velas (`component_status != "available"` → `None`).

- **Productor**: `collector/gecko_ohlcv.py` — `start_ohlcv_task` arranca en `market_observer.run_with_pool` (servicio `collector.market_observer` en `docker-compose.collector.yml:158`). Un par por iteración, `POLL_INTERVAL_SECONDS` 60 s por par, límite global GeckoTerminal 1 req / 10 s (`reserve_global_request_slot`). Cada poll refresca `fetched_at` de todas las velas del par (`persist_ohlcv`, upsert).
- **Punto de fallo más probable — throughput**: con el límite global de 10 s, el máximo es 6 pares/min. Con N pares en cola, el refresco por par es ~N×10 s. **Con más de ~12 pares, el intervalo supera los 120 s** y todas las velas quedan `stale_candle_provider_provenance` → componente `"partial"` → decoder sin velas → `MissingComponents(ohlcv_history)`. La cola incluye posiciones abiertas, decisiones 24 h, candidatos 2 h y eventos decodificados 15 min.
- **Segundo modo de fallo — huecos**: GeckoTerminal omite minutos sin trades; un hueco ≠ 60 s invalida todo el componente (`insufficient_or_gapped_closed_candles`). Relevante en tokens de baja liquidez.
- Sin bug de código identificado: es una restricción de diseño (rate limit vs ventana 120 s), no un fix especulativo.

## #5 token_control — diagnóstico de código

Gate: `assess_rugpull().block_new_entries == false` y `observed_at_ms` fresco ≤ 120 s, no cero ni futuro (`strategy_input_builder.rs:130-132,158-161`).

`assess_rugpull` (`engine/src/rugpull.rs:115-129`) exige **los 24 campos presentes** (`count == present.len()`); cualquier `None` → `IncompleteCriticalData` → bloqueo. Además cualquier flag crítica/alta bloquea.

Mapa campo → productor (todo existe en main):

| Campos | Productor | Estado |
|---|---|---|
| `mint_authority_active`, `freeze_authority_active`, `feed_gap_detected` | `authority_data` (`api.py:2979-3003`), quorum 2 proveedores, slot spread ≤ 32, fresco ≤ 120 s | OK si hay quorum fresco |
| `permanent_delegate`, `transfer_hook_present`, `default_frozen`, `non_transferable`, `transfer_fee_pct` | Overlay `apply_strategy_evidence` (`strategy_evidence.py:712-727`) ← `mint_controls_from_authority_rows` (`:171-236`); legacy SPL (sin extensiones, len 82) devuelve todo `False`; Token-2022 parseado vía `token2022_extensions.py` | OK si `extensions_parse_status` coincide en ambos proveedores y no es `unparsed` |
| `creator_sold_supply_pct_60s/5m`, `related_wallet_supply_pct/sold_5m`, `creator_funding_cluster_detected` | Overlay desde deltas de capital reconciliados y funding links | Depende de flujo dual-provider |
| `top1/5/10_holder_pct` | Overlay checkpoint ← `holder_concentration` (top-20 cuentas, supply coincidente) | Depende de holder samples quorum |
| `liquidity_now_quote` | Checkpoint overlay ← snapshot de mercado fresco | OK si mercado fresco |
| `liquidity_60s_ago_quote`, `price_drawdown_60s_pct` | Overlay ← snapshot 45–90 s atrás, mismo par (`strategy_evidence.py:566-592,1001-1013`) | OK si hay historia de snapshots |
| `organic_buyers_30s`, `wash_trade_suspected` | Overlay ← flujo reconciliado | Depende de feed sano |
| `sell_quote_available`, `sell_quote_age_ms`, `sell_price_impact_pct`, `sell_depth_to_position_ratio` | Checkpoint overlay ← route quote Jupiter almacenado (`_sell_quote`, `QUOTE_FRESH_MS` 120 s) | **Ver punto crítico** |

**Punto crítico — `sell_quote_age_ms ≤ 1.500 ms`**: `rugpull.rs` exige edad ≤ 1.500 ms para no marcar `SellQuoteStale` (crítico). Pero la edad que lee el decoder es la del **último quote Jupiter almacenado** (`collector_jupiter_route_quotes`), que el loop de quotes (`jupiter_route_quotes.py:32,340-378`, `POLL_SECONDS` 60 s, solo mints sin quote en los últimos 30 s, lotes limitados) refresca como mucho cada 30–60 s por mint — y más si la cola de launches es larga. **Un quote almacenado casi nunca tiene < 1,5 s en el momento de construir el envelope.** El daemon sí tiene un quote fresco propio (≤ 3 s, `daemon:434`), pero ese quote nunca alimenta `assess_rugpull`: el builder solo usa el snapshot del envelope.

Consecuencia: aunque los 23 campos restantes estén completos, `token_control` probablemente siga bloqueado por `SellQuoteStale`. No se cambia el umbral (prohibido por el encargo) ni se inventa un atajo: hace falta dato runtime + decisión de diseño (p. ej., que el daemon re-evalúe rugpull con su quote fresco, o que el envelope pida un quote bajo demanda). Eso queda fuera de este PR.

**Autoridad fresca**: `observe_mint_with_quorum` se ejecuta en el loop de quotes Jupiter (`worker.py:1380` + `jupiter_route_quotes.py:365`) y en `worker.py:859,1254`. Si un mint no entra en el lote de quotes, su autoridad envejece > 120 s → `token_control` pasa a `"missing"` (`two_provider_fresh_mint_authority_quorum_unavailable`) y `market_cap_sol` pasa a `None`. #3 y #5 comparten esta dependencia.

**PR #351** (único PR de este trabajo): expone `missing_rust_completeness_fields` en la respuesta de strategy-input-evidence (ver sección PR).

## PR #351 — `feat/strategy-input-rust-completeness-diagnostic-2026-12-09`

- URL: https://github.com/UEPceo/PumpPilot/pull/351
- Rama: `feat/strategy-input-rust-completeness-diagnostic-2026-12-09` (base `main` @ `a4a695b`).
- Commit remoto: `a5d8511a712aaf683bc1aa849580df2643fdbf44` (SHA de blob `collector/api.py` verificado: `260f4ca5…`).
- Cambios (2 ficheros, +12/−1):
  - `collector/api.py`: importa `missing_rust_completeness_fields`, lo calcula sobre `canonical_components` (el payload exacto que recibe el decoder Rust) tras `apply_strategy_evidence`, y lo expone como clave top-level `missing_rust_completeness_fields` en la respuesta. Diagnóstico puro: no toca envelope, `evidence_digest`, gates ni thresholds.
  - `collector/tests/test_api_integration.py`: el test de strategy-input existente ahora assertiona que la clave existe, es lista, y contiene `token_control.permanent_delegate` para un mint sin quorum de autoridad.
- Por qué este PR y no otro: `missing_rust_completeness_fields` (`strategy_evidence.py:738-797`) existía y ya tenía 28 tests pytest (`test_strategy_evidence_fields.py`), pero **nadie lo llamaba** (grep: 0 usos). Era el hueco exacto que el inventario pedía ("test de contrato por campo + qué componente bloquea por mint"). No se tocó `api.py` execution_data (fix #1, agente paralelo) ni route-binding (fix #2).
- Tests locales (venv, requirements + pytest 8.3.4): `pytest collector/tests/test_strategy_evidence_fields.py -q` → **28 passed**; `compileall` OK; suite unitaria completa (sin integración): **594 tests, 0 failures** (1 error de carga preexistente por falta de `pytest` en el venv, resuelto instalándolo; CI lo instala antes de `discover`).
- CI: run 48256407889, **14/14 checks en verde** (verificado 9 dic ~09:01 CET): Collector decoder and worker tests, PostgreSQL API and relay integration (incluye la nueva assertion), Rust engine tests, Android unit tests and APK, Headless virtual lab, Devnet Orca planner safety tests, Validate VPS Compose. No fusionar sin revisión; este agente no fusiona nada.

## Checks read-only en la VPS (usuario/consola, sin escrituras)

Sustituir `<MINT>` por un mint candidato real y `<ACCOUNT_ID>` por el id de la cuenta PAPER research. Nada de esto descongela, limpia latches ni escribe.

### Comunes (endpoint, tras desplegar #351)

```bash
# Envelope actual con el diagnóstico por campo (requiere auth interna HMAC del collector)
curl -s "http://<api>/internal/v1/market/<MINT>/strategy-input-evidence?account_id=<ACCOUNT_ID>" -H "X-PumpPilot-Timestamp: ..." -H "X-PumpPilot-Nonce: ..." -H "X-PumpPilot-Signature: ..." \
  | python3 -c "import json,sys; p=json.load(sys.stdin); print(p['component_statuses']); print(p['missing_components']); print(p['missing_rust_completeness_fields']); print('snapshot_lag_ms=', p['components']['token_snapshot']['data'].get('source_lag_ms')); print('ohlcv_reason=', p['components']['ohlcv_history'].get('missing_reason')); print('token_control_reason=', p['components']['token_control_and_ownership_risk'].get('missing_reason'))"
# En logs del paper-runtime: rechazos con el motivo exacto
docker logs paper-runtime --since 30m 2>&1 | grep -i "strategy_input_rejected" | tail -5
```

### #3 Frescura (Postgres, solo lectura)

```sql
-- Lag del snapshot por mint candidato (gate <= 75 s)
SELECT token_mint, max(observed_at) AS latest, now() - max(observed_at) AS lag
FROM collector_market_snapshots
WHERE target_is_base AND quote_token_address='So11111111111111111111111111111111111111112'
GROUP BY token_mint ORDER BY lag DESC LIMIT 10;
-- Salud del poller de mercado y tamaño de la cola que lo alimenta
SELECT last_status, count(*), max(last_polled_at) FROM collector_market_poll_state GROUP BY 1;
SELECT count(*) FROM paper_candidate_queue WHERE candidate_state IN ('awaiting_evidence','awaiting_engine_input','blocked');
SELECT token_mint, last_status, last_error, last_polled_at FROM collector_market_poll_state ORDER BY last_polled_at ASC LIMIT 10;
```

### #4 OHLCV (Postgres, solo lectura)

```sql
-- Frescura de fetched_at por par (gate: todas las velas <= 120 s)
SELECT pair_address, count(*) FILTER (WHERE fetched_at >= now()-interval '120 seconds') AS fresh_120s,
       count(*) AS total_2h, max(fetched_at) AS latest_fetch
FROM collector_ohlcv_candles WHERE candle_opened_at >= now()-interval '2 hours'
GROUP BY pair_address ORDER BY latest_fetch DESC LIMIT 15;
-- Cola del poller OHLCV: pares sin refresco en > 120 s
SELECT count(*) AS pairs_stale_120s FROM collector_ohlcv_poll_state WHERE last_polled_at < now()-interval '120 seconds';
SELECT pair_address, last_polled_at, last_status, last_error, candle_count FROM collector_ohlcv_poll_state ORDER BY last_polled_at ASC LIMIT 15;
-- Huecos de 60 s en un par concreto (sustituir <PAIR>)
SELECT candle_opened_at, lead(candle_opened_at) OVER (ORDER BY candle_opened_at) - candle_opened_at AS gap
FROM collector_ohlcv_candles WHERE pair_address='<PAIR>' AND candle_opened_at >= now()-interval '2 hours'
ORDER BY candle_opened_at DESC LIMIT 5;
```

Endpoint: `GET /internal/v1/market/<MINT>/ohlcv` (contar velas / huecos) y el `missing_reason` del envelope (`stale_candle_provider_provenance` vs `insufficient_or_gapped_closed_candles` vs `mixed_or_missing_candle_provider_provenance`).

### #5 token_control (Postgres, solo lectura)

```sql
-- Frescura y parseo de extensiones por mint (gate: 2 proveedores, <= 120 s, status coincidente y != 'unparsed')
SELECT mint, provider_id, max(observed_at) AS latest, extensions_parse_status,
       permanent_delegate, transfer_hook_present, default_frozen, non_transferable, transfer_fee_bps
FROM collector_mint_authority_observations GROUP BY mint, provider_id, extensions_parse_status,
       permanent_delegate, transfer_hook_present, default_frozen, non_transferable, transfer_fee_bps
ORDER BY latest DESC LIMIT 10;
-- Edad del último quote Jupiter por mint (compárese con el gate rugpull de 1.500 ms)
SELECT mint, max(observed_at) AS latest_quote, now()-max(observed_at) AS quote_age
FROM collector_jupiter_route_quotes GROUP BY mint ORDER BY latest_quote DESC LIMIT 10;
```

Tras desplegar #351, el campo `missing_rust_completeness_fields` del envelope dice exactamente qué campo bloquea por mint, sin necesidad de adivinar.

## Archivos de trabajo

- Worktree: `~/workspace/PumpPilot-fix5` (rama `feat/strategy-input-rust-completeness-diagnostic-2026-12-09`, commit local `05d7909`; remoto `a5d8511`). No tocar el clon `~/workspace/PumpPilot` (sigue en `e326f0c`).
- Este informe: `~/workspace/your_files/pumppilot-p0-fix345-diagnostico.md` (ruta de workspace: `your_files/pumppilot-p0-fix345-diagnostico.md`).
