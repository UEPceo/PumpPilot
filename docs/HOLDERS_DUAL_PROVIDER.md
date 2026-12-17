# Holders duales Alchemy + Helius (set hot)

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
