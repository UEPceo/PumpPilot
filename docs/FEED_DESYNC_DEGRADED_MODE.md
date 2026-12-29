# Feed desync: instrumentación de episodios y diseño del modo degradado

Estado: **instrumentación desplegada; la variante acotada del
régimen micro está ACTIVADA desde el 2026-12-29 por decisión
expresa del operador** («Activa el modo degradado micro con las
puertas del documento», chat principal, 2026-12-29 13:51 CET),
implementada tal como la define la propuesta acotada de este
documento (migración 173, `COLLECTOR_FEED_DEGRADED_MICRO_ENABLED`).
El modo degradado general (otros regímenes y causas) sigue siendo
solo un diseño, sin activar. El quorum 2-de-2, la cota de
dispersión de 32 slots y todos los umbrales quedan exactamente
como estaban: lo único que el modo degrada es la *preparación de
la readiness de observación PAPER*, y ninguna evidencia tomada en
degradado alimenta una autorización.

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

## Diseño del modo degradado (propuesta general; activada solo la variante micro)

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

## Puertas de promoción (del diseño general)

Nota 2026-12-29: la puerta 4 (sí explícito del operador) se dio
ese día para la variante acotada del régimen micro, que se activó
con las puertas de entrada/salida de su propuesta. Las puertas de
esta sección siguen gobernando cualquier extensión del degradado
más allá de la envolvente micro.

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

### Propuesta acotada para el régimen micro (ACTIVADA el 2026-12-29)

La variante que el operador activó expresamente el 2026-12-29 es
estrechar la entrada del diseño a este régimen:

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

La revisión sigue asignada al trabajo diario: episodios por
régimen, duración acumulada por régimen y fracción de sombra
lista, y ahora además entradas/salidas del modo y veredictos de
reconciliación de los episodios vividos en degradado.

## Activación del régimen micro (2026-12-29, migración 173)

Decisión del operador (chat principal, 2026-12-29 13:51 CET):
«Activa el modo degradado micro con las puertas del documento».
En el momento de la activación la instrumentación acumulaba 39
episodios (29 de causa `slot_dispersion`, todos en la envolvente
micro medida: dispersión máxima 33–49, duraciones de 60–120 s).

Implementación, exactamente la envolvente de la propuesta:

- **Interruptor**: `COLLECTOR_FEED_DEGRADED_MICRO_ENABLED`
  (default `false`), leído por el worker; exige
  `COLLECTOR_FEED_DESYNC_ENABLED=true` (sin el bucle de episodios
  el interruptor es un error de arranque, no un no-op silencioso)
  y la migración 173 aplicada.
- **Estado en el episodio** (`provider_desync_episodes`, columnas
  `degraded_*`): la máquina vive en el mismo bucle de 60 s y
  persiste cada ciclo junto al episodio. Entrada como máximo una
  vez por episodio; toda salida es permanente para ese episodio
  (`degraded_barred` con su motivo: el primero registrado manda).
- **Entrada**: causa `slot_dispersion`, dispersión máxima del
  episodio ≤ 64 sostenida, feed sombra único durante ≥ 5 ciclos
  consecutivos, edad del episodio ≤ 10 min y ningún bloqueo de
  integridad en ninguno de los dos feeds en todo el episodio.
- **Salida inmediata**: recuperación de la pareja
  (`pair_recovered`, cierra el episodio), dispersión > 64 en
  cualquier ciclo, edad > 10 min, bloqueo de integridad del feed
  sombra o de cualquiera de los dos feeds, pérdida o cambio del
  feed sombra, slot del feed sombra sin avance durante ≥ 3
  ciclos, o apagado del interruptor (`mode_disabled`).
- **Efecto único**: con un episodio abierto en `degraded_active`
  y su fila fresca (≤ 150 s), el estado de calibración de la API
  satisface el componente de feeds de la readiness de observación
  con ese feed. El payload expone el veredicto estricto sin tocar
  (`checks.dual_feeds_healthy` sigue siendo el de la pareja) y un
  bloque `degraded_micro` con el feed y el episodio activos;
  `healthy_solana_providers` sigue contando la pareja estricta.
  El quorum de evidencia (candidatos, confirmaciones, evidencia
  de ejecución, holders) no lee este estado en ningún camino.
- **Reconciliación**: al cerrarse un episodio vivido en degradado,
  `degraded_reconciliation` contrasta el último slot del feed
  sombra dentro del episodio con los slots de la pareja
  recuperada: `confirmed` si el otro proveedor confirma esa
  posición dentro de la cota de la pareja (32 slots) y el slot
  del feed sombra no regresó materialmente; `diverged` en caso
  contrario (invalida el episodio a efectos de promoción futura);
  `unprovable` si falta algún slot.
- **Observabilidad**: líneas `feed_degraded_micro_entered` /
  `feed_degraded_micro_exited` (con motivo) en el log del
  collector y el bloque `degraded_micro` en el estado de
  calibración; `shadow_authorizes` sigue fijado a FALSE por CHECK
  — la tabla no autoriza evidencia, solo registra el estado.

El régimen de colapso queda fuera, como estaba diseñado: un
episodio que sale de la envolvente micro se reclasifica
(`degraded_barred`) y el degradado no entra ni reentra en él.
