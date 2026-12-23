# Estándar de excelencia LIVE — PumpPilot

Objetivo del operador (22 dic 2026): en fase LIVE el bot debe rozar la
excelencia y ser competitivo en Solana, uno de los mercados más
competitivos. Este documento fija el estándar medible; no activa LIVE,
no baja umbrales y no autoriza fondos, firmas ni broadcast.

## Principios no negociables

- Seguridad antes que velocidad: fail-closed, quorum dual, token
  control, salida probada y kill switch siempre por encima de entrar.
- Eficacia dentro de planes gratuitos hasta beneficios que reinvertir:
  pacing por proveedor, caps duros, cero ráfagas, backoff ante 429.
  Ningún proceso puede duplicar el techo de otro: el presupuesto RPC
  es global por proveedor, no por proceso.
- Ninguna métrica se da por buena sin verificar su efecto en
  producción. «Implementado» no es «actuando».
- El aprendizaje solo consume outcomes sellados y reconciliados;
  sin cohorte validada el edge es `None`.

## Estándar por frente (criterio de salida medible)

### Velocidad y competitividad
- Latencia feed→decisión→intent medida por percentiles (p50/p95) en
  cada ciclo; wakeup llega al runtime que gasta decision-quote y
  crea intents, no a otro. El tramo decisión→intent se mide por
  intent (`stage=decision_to_intent` en trace, conteo/máx en el log
  de intake del ciclo), el snapshot de cuenta se lee como máximo
  una vez por ciclo (perezoso, compartido, fallo cacheado
  fail-closed) y el persist/intent de un hot no bloquea la
  evaluación del siguiente hot: corre en hilo y se une al cierre
  del ciclo con la misma contabilidad de funnel/errores.
- Presupuesto RPC global ≤40 slots/min/proveedor sumando procesos;
  grants/min por proveedor y `deadline_expired` por caller visibles.
- Quote de salida fresca (≤1,5 s rugpull / ≤3 s strategy) coincidiendo
  con la ventana orgánica de 30 s, no bloqueada por gates de edad
  redundantes con el claim atómico.

### MEV, slippage y fees
- Coste all-in sellado por trade: fees de red, priority, tip Jito si
  aplica, ATA rent, impacto y failed attempts, exactamente una vez.
- Slippage acotado por quote exacta de tamaño; impacto fuera de
  banda invalida, nunca se promedia.
- Ruta Jito vs directa solo con calibración pareada temporalmente
  íntegra (#698) y executor revisado; sin eso, no se afirma ventaja.

### Salida
- Exit depth/impact/coste frescos en hot antes de entrar; ladder
  precalentada al promover, no al pedir el envelope.
- Exit intents durables con máquina de estados; una posición sin
  salida probada es incidente, no estado normal.

### Riesgo LIVE (en seco hasta activación explícita)
- Kill switch: release solo con secreto LIVE dedicado; engage
  siempre desarma, también cuentas armadas después del primer engage.
- Límites 50–100 $ cableados al ejecutor (notional USD, bucket,
  halt 50 %, ventana de calibración), no solo en tests/CLI.
- Journal append-only idempotente, reconciliación dual-RPC,
  recovery sin rebroadcast sin prueba de expiración.

### Aprendizaje
- Outcome v2 verificado contra su manifiesto en lectura (digest,
  net/gross, net_return coherente); excluidos contados y visibles,
  nunca silenciosos.
- Cohorte ≥30 cierres/bucket, walk-forward OOS PF ≥1,35, LCB95 HAC
  positivo, DD ≤15 %, fee drag ≤40 %, ≥2 regímenes antes de LIVE.

### Observabilidad y fiabilidad
- Despliegue no se declara bueno sin recepción raw de ambos
  proveedores tras recrear; poda de caché de build automática tras
  verificación; migraciones con lock_timeout y reintento ante
  deadlock frente a escritores vivos.
- Despliegue build-once: cada tag compartido se construye una sola
  vez (un servicio representante) antes de recrear nada, los IDs
  resultantes se capturan y toda recreación es `--no-build`; la
  verificación exige contenedores = ID capturado y tags sin mover
  (el rebuild de research tras recrear collector partió
  api/collector en el despliegue #706). Sin `pull_policy=build` en
  migrate. Healthchecks por heartbeat: collector por frescura de
  heartbeat de ambos proveedores en `collector_feeds` (≤90 s) y
  runtimes por mtime del fichero heartbeat que toca el daemon
  (≤300 s); el despliegue no pasa sin healthy, no solo running.
- Despliegue single-flight (`flock`, el segundo run falla rápido),
  contenedores Dead limpiados en toda salida —también en fallo, con
  el error reportado, nunca tragado— y verificación de pacing
  (paridad api/collector, suelo D/OrbitFlare ≥5 s en código y en
  config resuelta, tabla `rpc_provider_pacing` presente) y del par
  research (spender y worker corriendo esta imagen). El wakeup se
  reporta, no se activa: sigue `false` por defecto y habilitarlo es
  etapa explícita del operador.
- Todo cargo al presupuesto compartido Alchemy es registrable en el
  meter persistente (incluidos census `getProgramAccounts` y
  fallback `getBlock`); un cargo en memoria que no se puede persistir
  es un defecto, no un warning. Identidad de proveedor normalizada
  sin slash final: una grafía distinta nunca duplica un presupuesto.
  DexScreener con backoff exponencial ante 429 y envs Gecko/OHLCV
  plumbadas con defaults idénticos al código.
- Monitor por excepción: disco con proyección, feeds stale,
  funnel recibido=0 sostenido y contenedores Dead alertan.
- Hot set nunca vacío habiendo elegibles promovibles; demanda
  orgánica excluye creator/related y wash de ventana actual.

## Orden de cierre

1. Coincidencia hot + salida fresca (primera operativa PAPER).
2. Presupuesto RPC global y wakeup al spender.
3. Sello de aprendizaje verificado y visible.
4. Riesgo LIVE cableado en seco.
5. Calibración MEV/Jito pareada cuando haya outcomes reales.
