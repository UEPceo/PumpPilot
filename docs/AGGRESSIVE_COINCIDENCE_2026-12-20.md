# Estrategia algo más agresiva sin rebajar seguridad (2026-12-20)

Orden del operador (20 dic 2026 11:29 CET): «Haz una implementación
para que el bot tenga una estrategia algo mas agresiva para ver si
conseguimos que entre en operaciones sin rebajar filtros de
seguridad».

## Diagnóstico

Calibración PAPER 0/30. La puerta que no coincide no es un umbral
concreto: es la coincidencia temporal en un mint hot de launch
completo + token control fresco + exit quote fresca (1,5 s) +
quorum dual + demanda orgánica real (organic ≥8/30 s y
unique_buyers_5m ≥20). El hot set son 2 mints con lease de 8 min
(tamaño derivado de los presupuestos gratuitos: evidencia de
autoridad/holders fresca ≤120 s no da para más), el decode hot
rotaba el foco a ciegas cada ciclo de 15 s —un near-miss con
organic 6–7 perdía el presupuesto y su ventana de 30 s decaía— y
un mint proven-dead con actividad conocida baja ocupaba el slot
2 min antes de rotar.

## Qué cambia (coincidencia y cobertura, no umbrales)

1. **Foco sticky en near-miss** (`collector/worker.py`): el mint
   más cercano a la puerta de demanda (proximidad ≥0,625 de los
   umbrales intactos, sin haberla alcanzado) conserva todo el
   presupuesto de decode hot entre ciclos hasta alcanzarla o
   decaer. Empate o ambos lejos: rotación como antes. Un mint que
   ya cumple la puerta no retiene el foco.
2. **Más decode hot dentro del mismo techo gratuito**
   (`collector/rpc_rate_limit.py`, `collector/worker.py`): cap
   rolling 24 → 30/min/proveedor, oferta 7 firmas/15 s, dentro
   del techo inalterado de 40/min/proveedor (1,5 s). Evidencia y
   background conservan ≥10 grants/min bajo contención; la
   evidencia envejecida sigue saltando primero; el suelo 6:1 se
   mantiene. Alchemy/OrbitFlare no se tocan (gate 1 req/5 s y
   tope 400 k/mes intactos).
3. **Salto near-miss en el router hot**
   (`collector/candidate_discovery.py`): demanda probada cercana
   a las barras de entrada (organic ≥5/30 s y unique_buyers_5m
   ≥14) entra en el hot set por delante de la stickiness del
   lease. Tier 4 (known-nonquotable/irrecoverable) nunca salta.
   Solo ranking.
4. **Rotación proven-dead más rápida con actividad conocida
   baja**: organic ≤2 tras 90 s (antes 2 min) solo si el snapshot
   prueba buys_m5 <120; actividad desconocida o alta conserva los
   2 min de gracia. Re-entrada automática con organic ≥3, como
   antes. Solo rotación.

## Qué NO cambia

- Umbrales de entrada: organic ≥8/30 s, unique_buyers_5m ≥20,
  rugpull/concentración, token control, quorum dual A/B,
  frescura de quote (1,5 s), profundidad de salida, costes.
- Fail-closed en todo: valores desconocidos cuentan como cero
  probado, nunca como demanda.
- Edge sigue `None` sin cohorte validada (#500); no se fabrica
  edge ni outcomes. La exención de calibración no se amplía.
- Topes de calibración PAPER intactos: 30 trades, 1,0 SOL
  agregado, 0,5 SOL pérdida máxima, 1 posición, solo research.
- LIVE sigue desactivado; nada de firmar ni mover fondos.
- Presupuestos gratuitos: techo 40/min/proveedor, pacing Alchemy
  1 req/5 s, tope OrbitFlare 400 k unidades/mes, cero ráfagas.

Descartado a propósito: pre-gastar decision-quote en near-miss.
La quote debe tener ≤1,5 s al decidir y un gasto usable arma un
throttle de 90 s; pre-gastar quemaría la ventana del ciclo
coherente (lección del 19 dic). La agresividad está en llegar al
ciclo coherente con la demanda probada, no en gastar antes.

CI note: Android job flaked on first run (no Android changes); re-triggered.
