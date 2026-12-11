# Alchemy como proveedor C (testigo / desempate)

Fecha: 10 dic 2026. Estado: las 4 PRs del diseño están en `main`
(#404 configuración y registro, #405 desempate en decode, #407 testigo
en reconciliación, PR 4 medición, docs y runbook).

## Rol: testigo y desempate, nunca espejo ni quorum

Alchemy es el proveedor C, opcional. El quorum de producción sigue
siendo el par exacto A/B (`publicnode` + `solana-public`):
`configured_provider_ids()` y `provider_pair_healthy()` en
`collector/provider_pair.py` exigen exactamente dos proveedores sanos y
no se tocan. Alchemy entra solo en dos situaciones, ambas acotadas:

1. **Desempate en decode** (`collector/alchemy_tiebreak.py`): cuando A y
   B discrepan sobre una firma, una sola `getTransaction` con
   `commitment: confirmed` decide qué vista A/B es la correcta. Sin
   respuesta, con slot distinto o sin coincidencia con ningún lado, la
   firma queda como estaba (fail-closed).
2. **Testigo en reconciliación**
   (`collector/reconcile_provider_quorum.py --witness-provider alchemy`):
   la ventana de continuidad muestrea además `getSlot` confirmed de
   Alchemy cada 30 s y exige que avance monótonamente y quede dentro del
   gap de 32 slots. El testigo nunca sustituye al peer.

Sin suscripción websocket: C es solo HTTPS bajo demanda. Sin failover
automático: si un proveedor A/B cae, nadie promueve a C solo. Sin C
configurado, todo el código nuevo es inerte y el par A/B funciona
exactamente igual que hoy.

## Presupuesto y topes

Plan gratis de Alchemy: 30 M CU/mes, 300 CU/s. Costes:
`getTransaction` 40 CU, `getSlot` 20 CU.

| Uso | Consumo mensual estimado |
| --- | --- |
| Desempate `getTransaction`, 100 disputas/día | ~0,12 M CU/mes |
| Testigo `getSlot` cada 30 s durante reconciliaciones | ~0,02 M CU por reconcile de 5 min |
| **Total diseñado** | **~1 M CU/mes, ~3 % del cupo** |

Tope duro en código: `SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET`
(defecto 5.000.000 CU/mes, ~17 % del cupo). El cargo se hace antes de
la llamada, así que el presupuesto capa los intentos, no solo los
éxitos. Además, como máximo 20 desempates por minuto. Al llegar al
tope, Alchemy deja de llamarse y el sistema vuelve al comportamiento
A/B, con un evento en el log.

## Cómo leer el consumo

### Consulta simple (mes en curso, por día y método)

```sql
SELECT usage_day, method, cu_spent, call_count
  FROM collector_tiebreaker_cu_usage
 WHERE usage_day >= date_trunc('month', now())::date
 ORDER BY usage_day, method;
```

Y el total del mes:

```sql
SELECT COALESCE(SUM(cu_spent), 0) AS monthly_cu
  FROM collector_tiebreaker_cu_usage
 WHERE to_char(usage_day, 'YYYY-MM') = to_char(now(), 'YYYY-MM');
```

La tabla se alimenta desde `collector/tiebreaker_cu_usage.py`
(`record_cu`, `monthly_total`, `daily_breakdown`); la migración es la
071. El contador en memoria del gate (`cumulative_monthly_cu()`) se
re-hidrata desde esta tabla al primer registro de cada mes, así que un
reinicio del collector no olvida el consumo anterior. El registro es
best-effort: si falla, el flujo de decode/testigo sigue y solo queda
`alchemy_tiebreak_cu_record_failed` en el log.

### Líneas de log (logger `pumppilot.collector`)

- `alchemy_tiebreak_resolved` / `alchemy_tiebreak_skipped` /
  `alchemy_tiebreak_unresolved`: cada desempate, con `cumulative_cu`.
- `alchemy_tiebreak_budget_warning cumulative_cu=... budget=... percent=...`:
  aviso al cruzar el 50 % del presupuesto mensual, una sola vez por mes.
- `alchemy_tiebreak_budget_exhausted cumulative_cu=... budget=...`: el
  tope mensual se alcanzó y Alchemy deja de llamarse, una sola vez por
  mes. Los `*_skipped reason=monthly_budget` siguen apareciendo por
  llamada.
- `alchemy_tiebreak_cu_record_failed method=...`: un registro
  persistente falló; el flujo no se rompió.

### Panel de Alchemy

El panel de Alchemy (uso de la app PumpPilot) sigue siendo el medidor
autoritativo: la tabla y el contador cuentan los intentos cargados al
presupuesto, no el consumo real facturado por Alchemy. Antes de subir
cualquier volumen, comprobar el consumo real en el panel frente al
~1 M CU/mes estimado. Solo entonces valorar subir el uso, y nunca sin
avisar del consumo antes.

## Reserva manual: qué hay y qué no hay

Hoy la reserva es solo el uso como testigo/desempate descrito arriba.
**Promover C a miembro del par A/B no está soportado**:
`deployment/apply_vps_update.sh` acepta solo `publicnode` +
`solana-public`, y `load_providers()` exige exactamente dos
proveedores. Sustituir un proveedor caído por Alchemy como miembro del
par necesita un seguimiento aparte (cambiar el par configurado, el
quorum y sus tests); no existe un procedimiento de sustitución
documentado porque no existe en código. No inventar uno en caliente:
si un proveedor A/B cae, el camino es el runbook de reconciliación
existente y, si hace falta, decidir el cambio de par con una PR.

## Configuración

Variables opcionales (sin `:?`, el arranque no exige C):

```
SOLANA_PROVIDER_C_ID=alchemy
SOLANA_PROVIDER_C_HTTP=https://solana-mainnet.g.alchemy.com/v2/<clave>
SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET=5000000
```

La clave solo vive en `deployment/.env` de la VPS, nunca en el repo,
en los logs ni en el chat. Si alguna vez se pega por error, se rota en
el panel de Alchemy y se vuelve a guardar por el flujo seguro. Sin
`SOLANA_PROVIDER_C_*`, la VPS se despliega exactamente igual (ver
`deployment/VPS_DEPLOYMENT.md`).
