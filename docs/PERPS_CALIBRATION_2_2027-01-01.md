# Perps — segunda calibración: pre-registro (2027-01-01)

Orden del operador (2027-01-01 18:21 CET): «Lanza la segunda
calibración de perps con la estrategia adaptada». Este documento
se escribe ANTES de reactivar ninguna entrada. La estrategia que
corre es la adaptada a la primera calibración
(`docs/PERPS_STRATEGY_ADAPTATION_2027-01-01.md`, PR #826,
migración 174); la sombra quedó detenida de forma durable el
2027-01-01 (`entries_enabled=false`) con la primera calibración
completa: 102 outcomes sellados (−114,02 $) y, tras la parada,
tres sellados más de las posiciones que quedaban abiertas
(+0,21, +11,03 y +22,06 $), para un total del dominio de 105
outcomes y −80,72 $ netos, con 0 liquidaciones y ningún bucket
promovido.

## Definición de la cohorte 2

- **T0** es el instante del UPDATE atómico de reactivación que
  fija `cohort_started_at` y `entries_enabled=true` en la misma
  sentencia (migración 175). Ninguna entrada puede existir entre
  el despliegue y T0 porque `entries_enabled` sigue en FALSE
  hasta ese UPDATE.
- **Operación de la cohorte 2**: posición de la sombra con
  `position_id >= 107` (la frontera exacta fijada en el UPDATE
  de reactivación; ver la fe de erratas de abajo). El contador
  de la cohorte es: outcomes sellados con `position_id >= 107`
  + posiciones abiertas con `position_id >= 107` (una operación
  cuenta cuando se abre, no cuando sella — la misma regla con
  la que se contó la primera calibración).

> **Fe de erratas (mismo día, tras la verificación del
> lanzamiento).** La primera versión de este pre-registro definía
> la membresía por `entry_time >= T0`. Es incorrecta para este
> runtime: el `entry_time` de una posición en sombra es el
> `observed_at` del último snapshot colectado contra el que se
> simula el fill, no el instante de la decisión, y va hasta una
> cadencia de colecta (120 s) por detrás. Las tres primeras
> entradas de la cohorte (posiciones 107–109, decididas en el
> ciclo de las 17:57:20 UTC, tras la activación de las
> 17:56:26 UTC) llevan `entry_time` 17:55:19 UTC, anterior a T0:
> con la regla por tiempo habrían contado como cohorte 1. La
> migración 176 añade `cohort_first_position_id` y la membresía
> pasa a ser por id de posición (monótono, y presente también en
> los outcomes), que es exacta. `cohort_started_at` queda como
> el instante de activación registrado. Las entradas se
> pausaron (`entries_enabled=false`) entre la detección y el
> despliegue de la corrección; las posiciones 107–109 siguieron
> cargándose por sus reglas y cuentan como cohorte 2 por su id.
- **Tope: 100 operaciones.** Al alcanzarse, la puerta de
  entradas se cierra sola en el ciclo (sin tocar `enabled` ni
  `entries_enabled`); las abiertas siguen cargándose y sellando
  por sus reglas.
- **Posición heredada**: la posición abierta al lanzar
  (momentum_control strict, BTC long, entrada 2026-12-31
  21:27 UTC, hold máximo 2027-01-01 21:27 UTC) pertenece a la
  cohorte 1 aunque selle después de T0. Ocupa 1 de los 4 slots —
  y el único slot del control — hasta sellar por sus reglas; no
  se cierra a mano y su outcome nunca cuenta para la cohorte 2.

## Topes y puertas (idénticos a la cohorte 1)

- Kill switch: **250 $ de pérdida realizada de la cohorte 2**
  (suma de `net_pnl_usd` de outcomes con `position_id >= 107`).
  Cambio mecánico que lo hace posible: hasta la migración 175 el
  runtime sumaba el realizado de todo el dominio, y con el
  dominio en −80,72 $ la cohorte 2 habría nacido con solo
  169,28 $ de margen. Con cohorte activa el interruptor lee la
  suma de la cohorte; sin cohorte, el comportamiento es el
  histórico. Al dispararse, el loop deshabilita la fila como en
  la cohorte 1.
- Máx. 4 posiciones abiertas, nocional agregado ≤ 3.000 $,
  margen 250 $/posición, 1x (2x solo en el brazo aggressive de
  F3, como fija la spec adaptada).
- Configuración adaptada, sin cambios: F1 cuantizada al día UTC
  con tope de 1 slot; F5 solo brazo `confirmed` en
  ONDO/NEAR/PUMP/HYPE/ZEC con |z| ≥ 2 sostenido 3 prints y
  |premium| ≥ 12 bps y hold mínimo de 30 min antes de salir por
  normalización; F3 brazos strict / aggressive / `guarded`
  (invalidación adversa al 1,5 %); learner con bandas 1,5/3,5 %
  y shrinkage solo en informe.
- **Puertas de promoción intactas**: por bucket, n≥30 en ≥2
  ventanas de 30 días, LCB95 Newey-West del R neto > 0,
  PF ≥ 1,35, DD máx ≤ 15R, veto absoluto con cualquier
  liquidación. La evaluación de la configuración adaptada usa
  SOLO outcomes de la cohorte 2: la cohorte 1 ya juzgó la
  configuración retirada, y mezclarlas acreditaría a la
  estrategia nueva resultados de la vieja. El informe de cohorte
  (`collector/perps_cohort_report.py`) se acota a la cohorte
  activa y muestra su contador X/100.
- Solo sombra: `shadow_authorizes=false`, sin LIVE, sin firmas,
  sin fondos ni depósitos. La colecta no se toca.

## Cierre

La cohorte termina con la primera de: (a) 100 operaciones
abiertas; (b) kill switch de la cohorte; (c) decisión expresa
del operador. Al cierre se repite la descomposición completa
por familia/brazo/activo/causa de salida, como con la cohorte 1.
