# Modo LIVE: infraestructura lista y entregada desarmada

El proceso de trading en vivo vive en el binario de servidor `live_runtime_daemon`. La app Android no firma, no construye transacciones y no puede armar LIVE. Como mucho puede mostrar el JSON de estado y pedir un desarme.

Hoy no hay ninguna estrategia con evidencia out-of-sample que haya pasado las compuertas. `repository_has_passing_oos_strategy()` es `false`. Este cambio no fabrica un backtest ni un resultado de mercado. LIVE no se puede armar en el binario que se entrega.

## Qué ya existía

- Ejecución y ledger de paper, con idempotencia y límites de cartera.
- `statistics::mean_hac_lower_bound_95` (Newey-West/HAC, Student-t).
- `edge_optimizer`: solo cierres, LCB, bloqueo a 5 pérdidas consecutivas, `AllowValidated` / `ReduceResearchOnly` / `Block`.
- `AdaptiveController`: congelar entradas o pausar estrategia. No envía órdenes.
- `evaluate_feed_health`: mínimo 2 feeds, edad de heartbeat y skew de slot.
- `evaluate_entry`: acuerdo de proveedores al 100%, riesgo por operación ≤ 1%, lag de feed > 2000 ms rechazado. El tamaño de paper bloquea la pérdida diaria al 3%.
- `collector/strategy_research.py`: walk-forward de investigación (PF ≥ 1.2, DD de entrenamiento ≤ 10%). Ese umbral de 1.2 es más laxo y no autoriza LIVE.
- `collector/turnkey_signer.py`: preflight de solo lectura. `signing_enabled` y `live_execution_enabled` quedan en falso.
- Migración `027`: `live_execution_controls.mode` nace en `disabled`.
- Documentación previa: LIVE bloqueado. No había máquina de armado, kill switch, interfaz de venue ni ruta de orden en vivo.

## Qué añade este cambio

- `engine/src/live_runtime.rs`: compuertas, kill switch, firmante abstracto, preflight, idempotencia, reconciliación, auditoría y router Jupiter en seco.
- `engine/src/bin/live_runtime_daemon.rs`: entra en paper. `--arm` rechaza. `--disarm` engancha el kill switch. No lee el fichero del secreto ni un archivo de evidencia.
- `deployment/live-runtime.paper.env`: ambos interruptores en `paper`.
- Una línea en `engine/src/lib.rs`: `pub mod live_runtime`.

No hay cliente HTTP, transacción de Solana ni broadcast a mainnet. `NETWORK_BROADCAST_IMPLEMENTED` es `false`. Un recibo en seco lleva `network_sent: false` y `transaction_built: false`.

## Compuertas de armado

Hace falta todo a la vez. Si falta un dato, la respuesta es no.

1. `PUMPPILOT_CONFIG_TRADING_MODE=live` y `PUMPPILOT_TRADING_MODE=live`, exactamente. Cualquier otro valor, vacío o ausente, es paper.
2. Token de confirmación de al menos 16 bytes en `PUMPPILOT_LIVE_ARM_TOKEN`, repetido en el paso de armado (`PUMPPILOT_LIVE_ARM_CONFIRMATION` en el daemon). No va en argv.
3. Evidencia OOS persistida, no escrita a mano:
   - ≥ 300 cierres.
   - LCB 95% HAC > 0 sobre retornos ya netos, con coste estresado a ≥ 1.5× (`stressed = neto - coste * (multiplicador - 1)`), calculado con `mean_hac_lower_bound_95`.
   - Profit factor ≥ 1.35. Si la evidencia trae un suelo más alto, se usa ese. Si el id coincide con una familia de `strategy_policy`, el suelo es el máximo entre 1.35, el declarado y el de la familia (1.40 en launch y wallet alpha). Un suelo por debajo de 1.35 se rechaza. El 1.2 del walk-forward de investigación no se consulta.
   - Drawdown máximo ≤ 15% de la equity.
   - Arrastre de fees ≤ 40% del PnL bruto positivo.
   - LCB > 0 en al menos 2 regímenes. `Unknown` invalida la serie.
   - Menos de 5 pérdidas consecutivas al final de la serie estresada.
   - `NetEdgeLearner::assess` devuelve `AllowValidated`. El learner solo conserva 200 cierres, así que no sustituye la serie de 300.
4. Feeds sanos vía `evaluate_feed_health` con `CollectorConfig::default()` (≥ 2 feeds, edad ≤ 2000 ms, skew ≤ 5). Acuerdo de proveedores exactamente 100%, dos fuentes coincidentes, cero desacuerdos. Hueco de slots o lag > 2000 ms es hueco de datos.
5. Pérdida diaria < 2% (más estricto que el 3% del sizing de paper). Riesgo por operación en (0, 1%]. Health score de 70 a 100 y estado `healthy`.
6. `AdaptiveController` no pide `FreezeNewEntries` ni `PauseStrategy`, y el régimen no es `Unknown`.
7. Firmante disponible: externo (`backend` + clave pública) o fichero fuera del repositorio. No hay clave por defecto. El binario entregado no lee el fichero.

La orden, además, usa `position_size_with_costs` y el peso de `paper_allocation_fraction` tras `allocate_portfolio`. Si el libro está congelado o el peso es 0, no hay tamaño. El edge que ve el asignador es el `assess` del learner con el que se armó el proceso, no un valor declarado en la orden. El tope de slippage es 300 bps (el tope de impacto de entrada) y hay una simulación en seco antes del router. El id de cliente es idempotente. Un fill que no cuadra engancha el kill switch.

## Ventana inicial de aprendizaje LIVE

Cuando una llamada futura y válida a `try_arm` active LIVE, se inicia automáticamente una ventana de aprendizaje de 30 minutos (`LIVE_LEARNING_PERIOD_MS`). Durante ese intervalo `submit_order` rechaza nuevas entradas con `learning_period_active`. La ventana vence al alcanzar la marca temporal del snapshot (`now_ms`) más 30 minutos; al alcanzarla, las entradas dejan de estar bloqueadas automáticamente dentro de esa instancia. Este estado todavía es de memoria: antes de habilitar un daemon LIVE persistente habrá que guardar el inicio y vencimiento en el ledger y reconciliarlos al reiniciar, con reloj validado, para que un reinicio no reinicie ni eluda la ventana.

La observación de mercado y las actualizaciones del learner no se bloquean durante esa ventana: `observe` sigue validando feeds, régimen, salud y evidencia. Si alguna compuerta crítica falla, se aplica el desarme normal. La ventana no sustituye los gates OOS ni los límites de riesgo. El daemon distribuido sigue arrancando en PAPER y `--arm` sigue rechazando porque no carga evidencia ni secretos; esta funcionalidad queda cubierta en el runtime para una futura ruta de armado validada.

## Kill switch y desarme

- `--disarm` o `trip_kill_switch` paran órdenes nuevas, marcan las órdenes en seco como canceladas y enganchan el corte hasta reiniciar el proceso. El reinicio vuelve a paper y no rearma.
- Una brecha de compuerta o un hueco de datos desarma y cancela órdenes en seco, sin enganchar el corte.
- Un desajuste de reconciliación desarma y engancha el corte.

El daemon no consulta RPC. `observe_chain_fill` es el comparador que usaría un observador futuro.

## Pasos de un operador en el futuro

No ejecutarlos ahora. No existe evidencia OOS real que los justifique.

1. Correr el protocolo de investigación sobre historia real y persistir la serie de cierres, costes y regímenes. No redactar una serie a mano para forzar el armado.
2. Confirmar que esa serie pasa todas las compuertas de arriba, incluido `AllowValidated` del learner de producción.
3. Poner `PUMPPILOT_CONFIG_TRADING_MODE=live` en la configuración del proceso, fuera de git.
4. Poner `PUMPPILOT_TRADING_MODE=live` en el entorno del proceso.
5. Generar un token de al menos 16 bytes en un gestor de secretos. Ponerlo en `PUMPPILOT_LIVE_ARM_TOKEN` y repetirlo en `PUMPPILOT_LIVE_ARM_CONFIRMATION` solo en el paso de armado. No ponerlo en argv, logs, ni en el repositorio.
6. Elegir un firmante externo, o un fichero de secreto fuera del repositorio (`load_signer_secret`). La clave pública no puede ser el secreto. El daemon actual no carga ese fichero: un cargador revisado tendría que llamar a `try_arm` con el firmante ya cargado y la evidencia real.
7. Comprobar feeds, acuerdo al 100%, health score ≥ 70, pérdida diaria < 2% y riesgo por operación ≤ 1% en el momento del armado.
8. Llamar al paso de armado. `--arm` en el binario entregado sigue rechazando, porque no recibe evidencia ni lee secretos.
9. Para parar: `live_runtime_daemon --disarm`. Reiniciar no rearma.
10. Aunque un proceso futuro pasara `try_arm`, este build no envía nada a Jupiter ni a mainnet.

Android solo puede mostrar `trading_mode`, `live_armed`, `kill_switch` y `network_broadcast_reachable`, y pedir desarme. No tiene ruta de armado ni de firma.
