# RELAXED-SHADOW: replay de relajación condicionada (2026-12-26)

Regla del operador: frescura, graph parcial y single-provider solo
podrán relajarse cuando no supongan un retroceso del bot — entrar en
más operaciones **sin sacrificar resultados positivos**. Sin cohorte
estricta positiva no hay nada que promover: este carril mide, nunca
autoriza.

## Qué es

`collector/relaxed_shadow_replay.py` es una herramienta **offline y
de solo lectura** que reevalúa, sobre las observaciones persistidas
que ya juzgó la ruta estricta (`paper_strategy_observations`), una
única variante relajada del gate de grafo por pasada:

| Variante | Parámetro relajado | Se mantiene estricto |
|----------|--------------------|----------------------|
| V1 | coverage de acuerdo dual del grafo ≥ 95 % (en vez de = 100 %) | edad de evento ≤ 120 s, conteos > 0, todo lo demás |
| V2 | edad del último evento del grafo ≤ 300 s (en vez de ≤ 120 s) | coverage = 100 %, conteos > 0, todo lo demás |

Las variantes **nunca se combinan**: sin atribución por variante no
hay experimento válido. Demanda (organic ≥ 8, unique ≥ 20),
token-control, rugpull, profundidad de salida, frescura de quote y
techos free quedan fuera del experimento en todas las variantes.

## Cómo clasifica (comparación emparejada)

Un candidato solo cuenta como «aceptado por la variante» cuando:

1. La ruta estricta lo bloqueó y el motivo de grafo
   (`onchain_wallet_graph_missing_or_stale`) es su **único** motivo
   bloqueante (las notas de modo research no cuentan como bloqueo).
2. Los sub-campos del grafo persistidos en la evidencia permiten
   atribuir el bloqueo exactamente al parámetro relajado (p. ej.
   coverage 96 % con el resto estricto en verde para V1). Si los
   sub-campos no se persistieron, el registro se cuenta como
   `insufficient_graph_fields`: no se adivina.

La salida se simula con `shadow_outcomes.build_shadow_label`
(precio de entrada = primer snapshot del mismo par tras la
decisión; salida = primer snapshot tras el horizonte; sin
look-ahead) y los costes salen de la valoración de quote persistida
en el instante de decisión cuando existe. Todo PnL de este carril
es **simulado y estimado**: un camino de precios DEX no es una
quote ejecutable, y así se etiqueta en cada registro.

El carril relajado **nunca** crea intents, nunca toca la cuenta
PAPER y nunca gasta una decision-quote real adicional.

## Gates de promoción (inalcanzables hoy)

La salida del replay siempre marca
`promotion_gate_status = not_promotable_no_positive_strict_baseline`
mientras la calibración PAPER siga 0/30 con edge `None`. Incluso
con baseline, la promoción exigiría (diseño 2026-12-26 +
endurecimiento propuesto por ChatGPT, a contrastar): baseline
estricto positivo y reconciliado, ≥100 cierres solo-relajados por
variante (mínimo operativo propuesto; el diseño original pedía
≥30), PnL neto incremental positivo con LCB 95 % > 0, PF no
inferior al baseline, drawdown sin deterioro material, calidad de
salida y protecciones sin degradación, y PR de promoción separado
y reversible por variante.

## Uso

```bash
DATABASE_URL=... python -m collector.relaxed_shadow_replay \
  --variant V1 --window-hours 72 --horizon-seconds 900 \
  --out relaxed-shadow-v1.json
```

Sin `--out` imprime el JSON por stdout. La ventana máxima es 30
días y la lectura es de solo lectura (SELECT).

## Rollback

No hay nada que revertir en producción: la herramienta no se
despliega en el runtime ni cambia la ruta que autoriza. Detener el
experimento = dejar de ejecutar el replay.
