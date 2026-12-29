# MainnetExecutionEvidence: el contrato único de evidencia de ejecución

Estado: **contrato y validadores consolidados en main; sin productor
conectado.** Ningún llamante de producción invoca este contrato y
`mainnet_execution_ready` es `false` para toda entrada real. Este
documento es la especificación del contrato; la implementación vive
en `collector/mainnet_execution_evidence.py` sobre el validador base
`collector/execution_readiness.py`.

## Procedencia (consolidación de las drafts #414 y #490)

- **#414** («strict simulated execution evidence gate») aportó la
  generación del validador venue-neutral: fee schedules frescos con
  digest de cuenta, binding exacto transacción/ruta, acuerdo dual de
  proveedores, slots alineados, estado canónico de ATA, política de
  tip de Jito explícita, simulación exitosa y continuidad exacta de
  balances BUY→SELL. Ese validador ya vive en main (vía #420 y su
  endurecimiento posterior, manifiesto verificable v1) y **no se
  duplica**: la consolidación lo compone, no lo reescribe. La parte
  de la #414 atada a la ruta legacy muerta (`paper_fill_evidence_ready`)
  queda descartada con ella, como su propio cuerpo pedía.
- **#490** («recomputable stateful execution evidence», contrato
  C12) aportó la capa de confianza que faltaba: la evidencia debe ser
  *recomputable* y *atribuida*, nunca afirmada por el llamante. Esa
  capa es lo que este contrato añade sobre el validador base.
- Las PR originales quedan cerradas como *superseded* por esta
  consolidación; su contenido no se fusionó tal cual en ningún caso.

## Los dos dominios, estrictamente separados

`MainnetExecutionEvidence` lleva dos veredictos independientes para
que un informe pueda mostrar ambos, pero ningún asesor puede poner
el flag del otro dominio:

| Veredicto | Quién lo emite | Qué significa | Qué NO significa |
|---|---|---|---|
| `localnet_paper_validated` | `localnet_paper_evidence()` — solo desde el importador localnet reconciliado (`local_pump_roundtrip` / `local_validator_paper`) | Un BUY→SELL localnet finalizado y reconciliado contra el journal; apto solo para contabilidad/aprendizaje PAPER | Nada sobre Mainnet: su `mainnet_execution_ready` es estructuralmente `False` |
| `mainnet_execution_ready` | `assess_mainnet_execution_evidence()` | El paquete de evidencia Mainnet superó el validador base Y la capa de confianza | Nada sobre localnet: su `localnet_paper_validated` es estructuralmente `False` |

No existe API de mezcla: quien necesite ambos veredictos sostiene
dos valores, uno por dominio, y la procedencia nunca se difumina.
Evidencia localnet presentada al asesor mainnet muere en la
identidad de cluster/genesis del validador base.

## La capa de confianza (sobre el manifiesto v1 del validador base)

El validador base prueba consistencia interna: cada digest declarado
se reconstruye desde el manifiesto verificable. No prueba que el
manifiesto venga de un productor genuino, y nunca parsea las
transacciones serializadas. `mainnet_execution_ready` exige además,
todo fail-closed:

1. **Reconstrucción de cuentas de la transacción.** Los bytes de
   cada pata (`manifest.legs[d].transaction_bytes_base64`, ya
   ligados por digest en el validador base) se parsean con solders.
   Las claves de cuenta del mensaje se reconstruyen en orden —
   estáticas más las cargadas por Address Lookup Tables (escribibles
   primero, luego solo-lectura) — desde el material declarado en
   `manifest.legs[d].resolved_lookup_tables`, validado índice a
   índice. La reconstrucción debe igualar
   `manifest.legs[d].transaction_account_keys`, el pagador (primera
   clave) debe ser el owner de la evidencia, sin duplicados, y **toda
   clave debe existir en el snapshot de cuentas de esa pata**
   (pre ∪ post): una transacción que toca una cuenta que el snapshot
   de origen no contiene no es evidencia sobre ese snapshot. La
   resolución combinada de lookup tables se liga por digest con el
   dominio `stateful_lookup_tables`.
2. **Atestaciones duales del snapshot de origen**
   (`stateful_source_attestations`): exactamente dos, del mismo par
   de proveedores del contexto, cada una ligando el digest del
   conjunto de cuentas de origen (dominio `stateful_account_set`
   sobre las direcciones pre-BUY: el snapshot del que parte el fork)
   y el digest de lookup tables, con slots a ≤ 2 entre sí y del slot
   de simulación BUY, y observación fresca. Atestan el *snapshot de
   origen*, distinto del simulador stateful secuencial único que
   ejecutó sobre él.
3. **Atestación Ed25519 del simulador**
   (`stateful_simulator_attestation`): firma desligada cuyo firmante
   debe ser exactamente el ancla de confianza configurada por el
   operador en `PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY`. Sin
   ancla — o con ancla malformada — todo falla cerrado
   (`stateful_simulator_trust_anchor_missing` / `_invalid`): ninguna
   clave embebida o suministrada por el llamante puede establecer su
   propia confianza. El payload firmado (JSON canónico de la
   atestación sin `signature_base58`) liga identidad y build del
   simulador, sesión, digests de contexto y traza stateful, el
   snapshot del fork (= digest del conjunto de cuentas de origen),
   el digest de lookup tables, el genesis de Mainnet y un tiempo de
   observación fresco. La firma prueba procedencia desde el firmante
   configurado, no corrección del simulador.

Esquema de digests: el mismo de `execution_readiness` v1 — SHA-256
sobre `pumppilot.execution_readiness.v1:<dominio>\n` + JSON canónico
(claves ordenadas, separadores `,`/`:`), con dominios nuevos
`stateful_account_set` y `stateful_lookup_tables`.

## Lo que sigue faltando (el hueco es el productor)

El contrato está completo; lo que no existe es un productor capaz de
satisfacerlo: un constructor/simulador autenticado que construya las
patas exactas BUY/SELL, las simule en un fork stateful desde un
snapshot atestado por dos RPC, resuelva las lookup tables, y firme
la atestación con una clave cuyo público el operador haya
configurado como ancla. Construirlo y conectarlo es un paso revisado
aparte (la checklist vive en
`collector/stateful_evidence_dry.py::REQUIRED_PRODUCER_INPUTS`); el
shell dry sigue informando el hueco y nunca autoriza. Hasta
entonces: costes reales = estimaciones, `execution_ready=false`, y
ninguna vía de este contrato toca PAPER, LIVE, firmas ni broadcast.
