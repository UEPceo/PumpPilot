# Holders duales Alchemy + proveedor D (set hot)

Decisión del operador, 17 dic 2026: la muestra de holders
(`getTokenLargestAccounts`, top-20 cuentas) se produce con dos
proveedores gratuitos externos, porque el par A/B gratuito no ofrece
el método (publicnode 403, solana-public 429 a ~1 probe/120 s).

## Proveedores

- **Alchemy (proveedor C)**, ya configurado como desempate/testigo:
  `SOLANA_PROVIDER_C_ID=alchemy`,
  `SOLANA_PROVIDER_C_HTTP=https://solana-mainnet.g.alchemy.com/v2/<clave>`.
- **Helius (proveedor D)**, plan gratuito (1M créditos/mes, 10 req/s):
  `SOLANA_PROVIDER_D_ID=helius`,
  `SOLANA_PROVIDER_D_HTTP=https://mainnet.helius-rpc.com/?api-key=<clave>`.

Las claves viven solo en `deployment/.env` de la VPS, nunca en el repo
ni en el chat. La API recibe solo los IDs C/D; las URL quedan en el
collector. Ninguno de los dos entra en el quorum A/B ni tiene websocket.

## Alcance y cadencia

Solo mints del set hot (`awaiting_engine_input`, máximo 2), refrescados
por el loop token-risk existente (periodo ≤90 s, frescura exigida
≤120 s). Un mint no-hot devuelve `reserved_for_hot_set` y no gasta
cuota. Sin los dos proveedores configurados el resultado es un gap
nombrado (`holder_provider_not_configured:<kind>`), nunca una muestra
de un solo proveedor.

## Acuerdo dual

Las dos muestras se persisten con su procedencia aunque discrepen. Hay
acuerdo si: mismo programa propietario y mismo supply, diferencia de
slot ≤32, `top10` dentro de 0,50 puntos porcentuales y al menos 18 de
las 20 cuentas muestreadas en común. La tolerancia existe porque la
vault de la bonding curve (normalmente la cuenta mayor) cambia de
saldo en cada trade y las muestras se toman con segundos de diferencia;
la igualdad exacta rechazaría muestras honestas. El `top10` reportado
es el mayor de los dos (conservador). Desacuerdo =
`holders_dual_disagreement:<motivos>`, fail-closed.

La concentración sigue incluyendo la vault de la curva y los umbrales
no se tocan; excluirla con identidad probada es decisión aparte del
operador.

## Presupuestos (no quemar cuotas gratuitas)

Por muestra: Alchemy 40 CU (`getTokenLargestAccounts` 20 +
`getMultipleAccounts` 20), Helius 2 créditos (1 + 1). A cadencia plena
(2 mints/90 s): ~2,30M CU/mes y ~115k créditos/mes.

- `HOLDERS_ALCHEMY_MONTHLY_CU_CAP` (defecto 3.000.000): sub-tope de
  holders dentro del presupuesto compartido C
  (`SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET`, defecto 5.000.000), que
  también se carga y se registra en `collector_tiebreaker_cu_usage`.
- `HOLDERS_HELIUS_MONTHLY_CREDIT_CAP` (defecto 200.000).
- Contador persistente por día/proveedor/método en
  `collector_holder_provider_usage` (migración 109); el cargo se
  registra antes de llamar, así que el tope limita el uso intentado y
  sobrevive a reinicios. Aviso al 50 % (`holders_budget_warning`),
  agotado = `holders_budget_exhausted` y gap nombrado.
- Backoff existente por proveedor: 429 = 120–600 s solo para el método,
  403/-32601 (método no ofrecido) = 900–3.600 s. El motivo concreto
  viaja en el error (`holder_provider_method_cooldown:http_429`) y en
  `holders_provider_cooldown`; con un proveedor en cooldown no se
  carga presupuesto a ninguno. Una muestra fallida entra en backoff
  por mint (60/120/240 s, tope 300 s, `holders_sample_backoff`) para
  no quemar cuota en bucle sin progreso.
- La foto de `getTokenLargestAccounts` (un solo slot) es autoritativa
  para los importes top10; `getMultipleAccounts` llega unos slots
  después y la vault de la curva cambia en cada trade, así que exigir
  igualdad exacta de balances rechazaba muestras honestas
  (`largest_account_balance_mismatch`, producción 17 dic). El mapeo
  solo prueba owner/mint/programa; la deriva se registra
  (`balance_drift_accounts`, `mapped_amount_raw`).

## Observabilidad

`holders_dual_agreement`, `holders_dual_disagreement`,
`holders_dual_unavailable`, `holders_usage` (consumo por proveedor),
`holders_budget_warning`, `holders_budget_exhausted`. La evidencia
expone `holder_gap_reason` cuando la muestra no está disponible.

## Verificación tras desplegar

1. `holders_usage` por mint hot con `month_used` creciente y bajo tope.
2. `holders_dual_agreement` y `hot_evidence_gaps` sin
   `token_snapshot.top10_holder_pct`.
3. Sin clave Helius instalada: `holders_dual_unavailable` con
   `holder_provider_not_configured:helius` y ningún gasto Alchemy.

## Rotación y 429 (17 dic, noche)

Producción: `holders_dual_agreement=0` en 30 min. Alchemy no dio 429
(`rate_limit_429_events=0`); el 429 es de Helius desde la IP de la VPS
(la misma clave responde desde fuera) y el backoff por mint se atribuía
mal a Alchemy en el log. El ritmo agregado no explica el 429; lo que sí
hacía el código era lanzar los 2 mints hot en ráfaga y escalar cooldowns
sin decaimiento, dejando muy pocos intentos conjuntos.

- Token-risk rota **1 mint por ciclo de 40 s** (batch 1, periodo 40 s):
  cada hot se refresca cada ~80 s, dentro de la frescura de 120 s, y
  los largest por proveedor se escalonan en vez de salir en ráfaga.
- Gate de scan por proveedor: un solo scan en vuelo y ≥20 s entre
  largest del mismo proveedor (`HOLDERS_LARGEST_MIN_INTERVAL_SECONDS`).
- Cooldown 429: 120/240 s con decaimiento del contador tras 30 min sin
  fallos; backoff por mint con tope 120 s y atribución al proveedor real.
- Ankr como proveedor D: registro de feed genérico `{kind}-holders` y
  cap en compose; cambiar D a Ankr es solo env
  (`SOLANA_PROVIDER_D_KIND=ankr` + URL con clave del operador). No es
  imprescindible arquitectónicamente; sí operativamente si Helius sigue
  429 desde la VPS tras la rotación, porque sin un D funcional no hay
  acuerdo dual sin bajar el fail-closed.

<!-- ci retrigger: android flaky, no android changes -->

## SolanaTracker como proveedor D (17 dic, noche)

Ankr quedó descartado: Solana Mainnet es Premium en su panel y el
endpoint responde 403 («API key is not allowed to access blockchain»,
verificado en la VPS). Helius sigue 429 desde la IP de la VPS.

SolanaTracker Free: 500.000 créditos/mes, 5 req/s, llamadas estándar
1 crédito y `getTokenLargestAccounts` en un bucket de método de 1/s
compartido. Coste por muestra: 2 créditos (largest + multipleAccounts);
a cadencia plena ~115k créditos/mes. Cap prudente por defecto:
`HOLDERS_SOLANATRACKER_MONTHLY_CREDIT_CAP=400000` (bajo los 500k
gratuitos). El pacing D existente (intervalo mínimo 5 s) y el gate de
scan (≥20 s entre largest del mismo proveedor, 1 en vuelo) respetan
5 req/s y el bucket largest de 1/s con holgura.

Env exactos en `deployment/.env` de la VPS (clave solo ahí, nunca en
repo ni chat):

```
SOLANA_PROVIDER_D_ID=solanatracker
SOLANA_PROVIDER_D_KIND=solanatracker
SOLANA_PROVIDER_D_HTTP=<endpoint del dashboard SolanaTracker>
```

Verificación: `holders_usage provider=solanatracker kind=solanatracker
sample_cost=2 ... cap=400000`, `holders_dual_agreement` y
`hot_evidence_gaps` sin `token_snapshot.top10_holder_pct`.

## OrbitFlare como proveedor D (elección del operador)

El operador no quiere verificar cuenta en SolanaTracker. Alternativa
elegida: **OrbitFlare Free**, mainnet 10 RPS sin tarjeta ni límite
mensual, `getTokenLargestAccounts` documentado. Coste interno por
muestra: 2 unidades (largest + multipleAccounts, 1 por llamada);
a cadencia plena ~130k unidades/mes. Cap prudente autoimpuesto:
`HOLDERS_ORBITFLARE_MONTHLY_UNIT_CAP=400000`. El pacing D existente
(intervalo mínimo 5 s) y el gate de scan (≥20 s entre largest, 1 en
vuelo) quedan muy por debajo de 10 RPS.

Env exactos en `deployment/.env` de la VPS (license key solo ahí):

```
SOLANA_PROVIDER_D_ID=orbitflare
SOLANA_PROVIDER_D_KIND=orbitflare
SOLANA_PROVIDER_D_HTTP=<endpoint dashboard con license key>
```

Verificación: `holders_usage provider=orbitflare kind=orbitflare
sample_cost=2 ... cap=400000`, `holders_dual_agreement` y
`hot_evidence_gaps` sin `token_snapshot.top10_holder_pct`.

## Censo dual solo-hot (decisión del operador 2026-12-18)

Si la muestra top-20 contabiliza ≤75 % del supply, el bound related
bloquea por aritmética aunque lo observado sea 0 %. Solo para el set
hot (≤2 mints) y solo en ese caso, ambos proveedores enumeran las
cuentas del mint (`getProgramAccounts`, memcmp en mint, dataSlice
72 B) y el supply contabilizado se registra por proveedor
(migración 112). Acuerdo dual: mismo supply, spread ≤32 slots,
accounted dentro de 0,50 pp, frescura ≤120 s; se reporta el menor.
Sin acuerdo o sin cuota, bound top-20 intacto, fail-closed.

Coste por censo: Alchemy 20 CU, OrbitFlare 1 unidad, cargado antes
de llamar contra los caps existentes. Peor caso cadencia plena
~65k censos/mes/proveedor: Alchemy +1,3M CU (cap holders 3M, dentro
del compartido 5M), OrbitFlare +65k (cap 400k). Verificación:
`holders_census mint=... status=available accounted_pct=...` y
`hot_evidence_gaps` con `related_bound_pct` ya no ~98 % en dispersos.
