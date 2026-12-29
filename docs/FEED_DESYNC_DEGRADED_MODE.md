# Feed desync: instrumentación de episodios y diseño del modo degradado

Estado: **instrumentación desplegada; el modo degradado es solo un
diseño en sombra, sin ningún cambio de comportamiento.** El quorum
2-de-2, la cota de dispersión de 32 slots y todos los umbrales quedan
exactamente como estaban. Nada de este documento autoriza nada.

## El incidente que lo motiva (2026-12-28)

El servicio de suscripciones de solana-public
(`wss://api.mainnet-beta.solana.com`) entregó slots ~8.500 por detrás
de su propio head HTTP durante horas, mientras publicnode se mantuvo
en el head exacto y el `getSlot` HTTP de ambos proveedores iba al
día. El gate de pareja (`collector/provider_pair.py`: ambos feeds
sanos Y dispersión ≤ 32) sostuvo `ready=false` por
`dual_feeds_healthy` — el bot se cerró, que es lo correcto ante datos
no sincronizados — pero no quedó registro durable del episodio: ni
su duración, ni su causa, ni qué proveedor rezagaba, ni cuánto
tiempo habría estado listo un hipotético modo de un solo feed.

Sin ese registro, cualquier decisión sobre operación degradada sería
una impresión. Este trabajo crea el registro primero.

## Instrumentación (desplegada, migración 170)

`collector/feed_desync.py`, bucle `feed-desync-loop` tras
`COLLECTOR_FEED_DESYNC_ENABLED` (default `false`; ciclo 60 s):

- Lee las dos filas A/B de `collector_feeds` (tabla de dos filas) y
  las clasifica con las reglas canónicas de `provider_pair` — la
  regla de salud por fila se importa, no se reimplementa, para que
  la sombra nunca derive de la regla que sombrea.
- Mantiene `provider_desync_episodes`: un episodio se abre cuando la
  pareja deja de estar sana, se actualiza en sitio mientras dura y
  se cierra al recuperarse. Campos: causa
  (`slot_dispersion` / `feed_unhealthy` / `pair_unprovable`),
  proveedor rezagado, dispersión máxima y última, slots por
  proveedor, y los contadores de sombra.
- Coste: un SELECT por ciclo sobre una tabla de dos filas; cero
  escrituras en régimen sano; un UPDATE por ciclo solo mientras hay
  episodio abierto. Ninguna llamada RPC.
- Retención: 720 h fijadas en código (techo del framework de
  retención derivada); solo envejecen episodios cerrados.

Consultas de régimen que esto habilita: episodios por semana y por
causa, duración mediana/p90 por proveedor rezagado, y fracción de
tiempo de sombra lista (`shadow_ready_samples × ciclo`) frente a
tiempo total de episodio.

## La sombra: qué se habría visto con un solo feed

Mientras la pareja falla, cada ciclo en el que un feed
individualmente sano (conectado, sin bloqueo de integridad,
heartbeat fresco) sostiene el slot válido estrictamente más alto
suma un tick a `shadow_ready_samples` y lo nombra en
`shadow_provider_id`. Ese feed es el que un modo degradado habría
usado: en el fallo del 28 dic ambos heartbeats estaban frescos y
solo el líder era un feed único sensato; un empate o la ausencia de
slot válido no producen contrafactual.

`shadow_authorizes` está fijado a FALSE por CHECK en la tabla,
ningún código lee estas tablas para decidir, y la sombra no evalúa
candidatos: mide disponibilidad del feed, no operaciones. La capa de
evaluación tiene su propio experimento (RELAXED_SHADOW); son capas
distintas y ninguna promueve a la otra.

## Diseño del modo degradado (propuesta, NO activada)

Si algún día se decide activarlo, el diseño a juzgar con los datos
de episodios delante es este:

- **Entrada**: la pareja falla Y existe un único feed sombra según
  la regla anterior, sostenido durante ≥ 5 ciclos consecutivos
  (≥ 5 min al ciclo por defecto), sin bloqueo de integridad en
  ninguno de los dos feeds en todo el episodio.
- **Alcance si se activara**: solo la *preparación de observación*
  (readiness de ingesta/evaluación PAPER). Nunca autorizaría por sí
  solo evidencia de ejecución, ni tocaría el quorum donde dos
  lecturas independientes son el propio control (confirmaciones,
  evidencia de ejecución mainnet, quorum de holders).
- **Salida**: inmediata al recuperarse la pareja (vuelta al modo
  normal sin histéresis), y salida permanente del episodio si el
  feed sombra pierde su heartbeat, sufre un bloqueo de integridad o
  su slot se congela (sin avance durante ≥ 3 ciclos).
- **Reconciliación posterior**: al cerrarse cada episodio vivido en
  degradado, las observaciones tomadas del feed único se contrastan
  contra el estado que la pareja recuperada confirma; cualquier
  divergencia material invalida el episodio a efectos de promoción
  futura y se registra.

## Puertas de promoción (inalcanzables hoy)

Siguiendo la disciplina de RELAXED_SHADOW — medir nunca autoriza —
la activación exigiría, como mínimo y con los datos delante:

1. ≥ 10 episodios cerrados y ≥ 24 h acumuladas de sombra lista,
   con desglose por proveedor y causa.
2. Evidencia de que el feed sombra no divergió del estado confirmado
   tras la recuperación en esos episodios (reconciliación diseñada
   arriba, ejecutada en sombra sobre los episodios registrados).
3. Baseline estricto positivo con el que comparar (mientras la
   calibración PAPER siga sin cierres, no hay nada que proteger ni
   que ganar: el coste de estar cerrado es cero operaciones, y el
   beneficio del degradado sería observar antes, no operar más).
4. Sí explícito del operador, nombrando este diseño.

Hasta entonces, el sistema sigue cerrándose ante datos no
sincronizados, y los episodios se acumulan como evidencia.

## Régimen medido (2026-12-29, bloque de latencia, objetivo 5)

Primeras horas de la instrumentación (activada el 2026-12-29
~08:26 UTC) más el episodio que la motivó dejan **dos regímenes
distintos**, y conviene no mezclarlos al juzgar el diseño:

| Régimen | Magnitud | Duración | Frecuencia observada |
|---|---|---|---|
| Micro-dispersión | 34–49 slots (umbral 32) | 5–180 s por episodio | 10 episodios / 13,1 min acumulados en las primeras ~2,5 h |
| Colapso de suscripción | ~7.100–8.500 slots | ~5,5 h (2026-12-28→29) | 1 episodio (anterior a la instrumentación) |

Datos del régimen micro: causa `slot_dispersion` de solana-public en
los 10 episodios; `shadow_ready_samples` 11/14 (79 %): en la mayoría
de los ciclos del episodio un único feed estaba individualmente sano
y por delante. El coste del régimen micro no es la seguridad — el
gate hace lo correcto — sino **oportunidades perdidas en ráfagas
cortas**: cada episodio cierra la evaluación durante minutos con un
feed sano disponible.

El régimen de colapso es otra cosa: miles de slots durante horas no
son una fuente "lenta", son una fuente rota; ahí el cierre total es
el comportamiento deseado y ningún modo degradado debería entrar.

### Propuesta acotada para el régimen micro (NO activada)

Si los datos siguen acumulándose en esta forma, la variante a juzgar
— solo con el sí del operador, y solo tras cumplir las puertas de
promoción de arriba — es estrechar la entrada del diseño a este
régimen:

- **Entrada**: episodio de causa `slot_dispersion` con dispersión
  máxima ≤ 64 slots (2× la cota) sostenida, feed sombra único según
  la regla existente durante ≥ 5 ciclos consecutivos, y duración
  total del episodio ≤ 10 min; si el episodio supera cualquiera de
  esos límites, se reclasifica como colapso y el degradado no entra
  (o sale de inmediato si ya hubiera entrado).
- **Alcance**: idéntico al diseño — solo preparación de observación
  PAPER; el quorum 2-de-2 donde dos lecturas son el control queda
  intacto, y ninguna evidencia tomada en degradado alimenta una
  autorización.
- **Salida**: además de las salidas del diseño, salida inmediata si
  la dispersión supera 64 slots en cualquier ciclo.

Esto no cambia el comportamiento hoy: es la propuesta que los
próximos episodios deben confirmar o refutar con datos. La
revisión queda asignada al trabajo diario: episodios por régimen,
duración acumulada por régimen y fracción de sombra lista, hasta
que las puertas de promoción sean alcanzables o la propuesta se
descarte.
