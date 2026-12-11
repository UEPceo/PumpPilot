# PumpPilot — Separación de intención de simulación localnet y fill PAPER

Estado: C9 (#418/#419) y C13 (#425) fusionados en main. PR #425 merge `6b29c68`, CI 7/7. Las migraciones 072/073 y la aceptación VPS controlada siguen pendientes; el worker permanece desactivado por defecto. Pump curve y PumpSwap usan contrato venue-typed y ledger exclusivo por intención con `--fresh`.

## 1. Problema verificado

El circuito actual acopla la autorización de una simulación localnet a la existencia de un fill/decisión PAPER ya persistido:

1. `engine/src/bin/paper_runtime_daemon.rs::process_candidate_preselection` persiste una observación `Watch` pendiente antes de intentar abrir una posición. Solo después de que `open_candidate_paper_position` devuelve una posición, registra la observación final `EnterPaper`/`EnterPaperResearch`.
2. `collector/localnet_paper_worker.py::_enqueue_latest_authorized` une `paper_strategy_observations` con `paper_decisions`. Por tanto, necesita una decisión de entrada ya persistida en el ledger.
3. `collector/local_p0_roundtrip.py::_require_recent_paper_entry` vuelve a exigir que la última fila de `paper_decisions` sea una entrada fresca.
4. La PR #414 añade un gate de evidencia de round-trip simulado antes de crear fills PAPER. Si falta evidencia, no se crea la posición/decisión que el worker necesita para producir esa misma evidencia.

Esto crea una dependencia circular: la simulación localnet necesita un fill/decisión anterior, mientras que el fill validado requiere que la simulación localnet haya terminado.

Hay además una separación de venue que debe conservarse. El fill PAPER de modelo actual toma precio, cantidad y proceeds de Jupiter; PumpSwap es una comprobación económica independiente. `PUMPSWAP_ROUTE_FILL_BINDING_ENABLED=false` evita atribuir falsamente ese fill a PumpSwap. No se debe cambiar esa constante ni etiquetar un fill Jupiter como PumpSwap para desbloquear el worker.

## 2. Solución propuesta

Introducir una cola explícita de intenciones de simulación localnet, independiente de `paper_decisions`, `paper_positions` y `paper_fills`.

La intención representa: «la estrategia ha aprobado evaluar este candidato y existe una ruta Pump/PumpSwap identificada y fresca para intentar una simulación aislada». No representa una orden, un fill, una posición abierta ni autorización Mainnet.

### 2.1 Persistencia

Usar la migración `collector/migrations/072_paper_localnet_candidate_intents.sql`. La primera versión solo admite PumpSwap con mint SPL clásico; Token-2022 permanece bloqueado hasta cablear el manejo exacto de transfer fees en el runner.

Tabla propuesta: `paper_localnet_candidate_intents`.

Campos mínimos:
- `intent_id` UUID primary key.
- `account_id`, `mint`, `observation_id` y `idempotency_key` únicos por observación/candidato.
- `strategy_action` restringida a `EnterPaper` o `EnterPaperResearch`; nunca `Watch` o `Reject`.
- `strategy_input_digest` SHA-256 del envelope exacto que se usó para la evaluación.
- `route_venue` restringida a `pumpswap` en esta primera implementación; `pool_address`, `route_slot`, `route_observed_at_ms`, `quote_input_raw`, `buy_token_amount_raw`, mínimos BUY/SELL y digest de identidad de ruta.
- `status`: `queued`, `claimed`, `completed`, `failed` o `expired`.
- timestamps de creación, claim y finalización; contador de intentos limitado a uno; resultado y clase de error saneada.

La tabla debe tener claves únicas e índices parciales para evitar dos intenciones activas de la misma cuenta/mint. No debe tener FK obligatoria a `paper_decisions`: precisamente debe poder existir antes del fill. Sí debe referenciar la cuenta PAPER y la observación de estrategia.

### 2.2 Productor Rust

En `process_candidate_preselection`, después de:
- construir y validar los ocho componentes de `StrategyInput`;
- pasar el gate de quorum/frescura y el gate de flujo on-chain;
- obtener una decisión `EnterPaper` o `EnterPaperResearch`;
- comprobar una cotización Pump/PumpSwap fresca, de tamaño exacto y con identidad de pool/curve verificada;
- aprobar la evaluación económica del mismo venue que ejecutará el runner;

persistir la observación de estrategia y crear la intención localnet mediante un endpoint interno autenticado.

La intención debe contener el digest del envelope evaluado y la identidad de ruta. No se crea `paper_decisions`, fill ni posición en este paso. Un candidato Jupiter-only no genera una intención Pump/PumpSwap. Una observación posterior `Watch`/`Reject`, un freeze de cuenta o una ruta stale revocan la elegibilidad.

La evaluación económica Pump/PumpSwap debe estar ligada al mismo notional que el runner ejecutará. No reutilizar una evaluación Jupiter como autorización de ruta PumpSwap.

### 2.3 Worker y runner

El worker debe reclamar intenciones, no decisiones/fills:
- Claim transaccional con `FOR UPDATE SKIP LOCKED`.
- Revalidar cuenta activa, antigüedad ≤120 s, que la observación siga siendo la última para el mint, acción permitida, digest y ruta idénticos.
- Pasar `intent_id`, `observation_id`, venue y pool/curve esperado al runner.
- El runner vuelve a comprobar la intención y el estado on-chain del pool/curve antes de clonar cuentas o consumir cómputo.
- El runner debe rechazar cualquier pool distinto al ligado en la intención y usar el mismo `quote_input_raw`, `buy_base_gross_raw`, `base_received_raw` y `sell_quote_net_raw` de la quote evaluada. La API y el runner exigen quorum de slots dual-RPC y mint SPL clásico. No basta con seleccionar «el pool más líquido» si no coincide con la ruta evaluada.
- Toda firma y broadcast del runner permanecen confinados al `solana-test-validator` de loopback.

Los fallos ambiguos después de un posible broadcast localnet son terminales y requieren reconciliación del journal; nunca se reintenta automáticamente una operación potencialmente enviada.

### 2.4 Importación y fill

No crear fills en el worker ni en el runner. Mantener el importador existente:
`process_local_validator_roundtrips` → `PaperBook::persist_validated_round_trip`.

El runner adjunta el envelope original y su digest a ambos legs. El importador vuelve a validar:
- firma/estado final y origen `LocalValidatorConfirmedExecution` en ambos legs;
- misma mint, cuenta y ruta;
- BUY→SELL continuo y SELL de la cantidad raw exacta recibida;
- fees, rent, transfer fees y deltas;
- envelope/digest y gate adaptativo vigente;
- idempotencia y reconciliación del ledger.

Solo después de esa validación se persisten los fills PAPER, posición cerrada, outcome y score. El importador existente no se duplica. Para esta ruta localnet se permite que el envelope inmutable tenga hasta 120 s al importarse (el fetch para decisión sigue limitado a 10 s); cada componente conserva su propia validación de frescura ≤120 s.

## 3. Semántica de rutas y seguridad

- La nueva autorización se denomina **intención de simulación localnet**, no `execution_ready` Mainnet.
- Mantener `PUMPSWAP_ROUTE_FILL_BINDING_ENABLED=false` mientras el fill de modelo siga procediendo de Jupiter.
- No escribir `verified=true` en los campos antiguos `execution_route`/`strategy_route` para disfrazar la diferencia entre venue del fill y venue de la simulación. Usar campos propios de intención, con venue, pool, slot y digest.
- `execution_ready` de Mainnet no se deriva de una simulación localnet.
- No Turnkey, no firma Mainnet, no broadcast Mainnet, no LIVE arming, no fondos reales.
- Worker y servicio Compose continúan desactivados por defecto. La activación opt-in localnet solo se hará tras completar Fase A y con autorización explícita para la prueba.

## 4. Pruebas obligatorias

### Migración/API
- Rechazar acción no permitida, digest inválido, mint/venue/pool inválidos, slot o timestamp futuro, quote stale, notional cero y evidencia demasiado grande.
- Idempotencia exacta: replay idéntico devuelve el mismo intent; mismo idempotency key con payload distinto da conflicto.
- Cuenta pausada/congelada no puede crear ni reclamar intenciones.
- Ningún endpoint crea filas en `paper_decisions`, `paper_positions` o `paper_fills`.

### Worker/runner
- Intención válida y fresca se encola/reclama sin fila en `paper_decisions`.
- Jupiter-only, Watch/Reject, observación supersedida, stale/future, digest distinto, pool distinto y cuenta congelada no se ejecutan.
- Dos workers concurrentes no reclaman el mismo intent.
- Timeout/fallo ambiguo terminal; no hay re-broadcast automático.
- El runner confirma que el destino de broadcast es loopback y que la ruta tipada (pool PumpSwap o bonding curve Pump) es exactamente la ligada a la intención.
- Pump curve: PDA exacta, owner/layout no graduado, SPL clásico, estado de mint/curve/WSOL/global/fee config/event authority/vault ATAs igual entre dos RPC independientes y slots con skew máximo 2.
- Pump curve negativo: RPC A/B en desacuerdo, host duplicado, cuenta/owner incorrecto, curva graduada, mint Token-2022, curva PDA sustituida y BUY bruto distinto del row de intención.

### End-to-end localnet
- Antes de importar: cero fills/posiciones/outcomes.
- Tras BUY+SELL reconciliados e importación: exactamente dos fills, una posición cerrada, un outcome y un score.
- SELL raw input = BUY raw output.
- Repetir importación y reiniciar worker/daemon no duplica fills ni outcomes.
- Un caso negativo por cada gate anterior y un caso de interrupción después del BUY deben pasar.

## 5. Criterio de aceptación

La tarea queda cerrada cuando:
1. Una observación estratégica válida produce una intención localnet sin crear un fill.
2. El worker reclama esa intención y el runner simula BUY→SELL en la misma ruta tipada (pool PumpSwap o bonding curve Pump) y estado localnet.
3. El importador existente persiste una sola vez los dos fills y el outcome tras reconciliar toda la evidencia.
4. La suite Python, Rust y PostgreSQL de integración está verde.
5. Se demuestra que Jupiter-only no se ejecuta en PumpSwap, que ningún fill se adelanta a la simulación y que ninguna ruta localnet habilita Mainnet.

Este documento especifica trabajo de código y pruebas. No autoriza despliegue, cambios de base de datos en VPS ni activación de worker.


## 8. Follow-up de frescura del snapshot localnet (11 dic 2026)

La primera versión del worker invocaba el runner con su ledger persistente por defecto
(`/data/localnet`) y sin `--fresh`. Eso podía reutilizar el estado de pool clonado
por una intención anterior, aunque la nueva intención tuviera una cotización dual-RPC
más reciente. La rama de seguimiento corrige el aislamiento: usa
`PAPER_LOCALNET_LEDGER_ROOT` (por defecto `/data/localnet/intents`), crea un
subdirectorio derivado del UUID de cada intención y lanza el runner con `--fresh`.
No se comparte estado de pool entre intenciones. El directorio se conserva para
auditoría/reconciliación; requiere política de retención antes de uso sostenido.
La corrección está fusionada en main mediante PR #419 (CI 7/7); no está desplegada en VPS.

La clonación del fixture sigue siendo localnet: el RPC remoto solo aporta cuentas
públicas al inicializar el ledger. Las transacciones se envían únicamente a
`127.0.0.1`. Este mecanismo no produce Mainnet `execution_ready`.


## 9. Extensión Pump bonding-curve (PR #425, 11 dic 2026)

C13 queda implementado en repo mediante PR #425 (merge `6b29c68`, CI 7/7):

- Migración 073 separa `pool_address` y `bonding_curve_address`; no existe dirección de ruta ambigua.
- API acepta dos payloads exactos: PumpSwap (`pumpswap_assessment`) y Pump (`pump_curve_assessment`). Comprueba que assessment, route slot, observed timestamp, quote input y cantidades netas coinciden con la evidencia de la observación. Mantiene idempotencia por intención.
- El cliente Rust serializa ambos esquemas. El daemon encola Pump curve solo con decisión de entrada, StrategyInput válido, quorum y fee schedule completos; costes de cadena incompletos permanecen explícitos.
- Worker y runner pasan `--venue pump` + `--expected-curve`; el runner deriva y comprueba la bonding-curve PDA y el fingerprint tipado.
- Manifiesto Pump requiere dos endpoints HTTPS independientes (A/B), bearer opcional por proveedor, acuerdo de owner/data y slots alineados para mint, curve, WSOL, global, fee config, event authority y vault ATAs. Provider A es el origen de clone; sus credenciales se reenvían al proxy sin aparecer en argumentos/logs.
- Solo SPL clásico. Token-2022 no está habilitado para la aceptación Pump localnet.
- El BUY bruto y neto, el raw token input de SELL y el sell quote neto se vuelven a comparar contra la intención y la observación antes de simular/importar.

La prueba localnet continúa limitada a loopback. `paper_simulation_ready` nunca implica Mainnet `execution_ready`. Las migraciones 072/073 no están aplicadas en VPS, el worker está desactivado y la aceptación controlada sigue pendiente tras Fase A. No habilita firma, broadcast, LIVE ni fondos.
