# PumpPilot — Guía para seguir trabajando hasta activar LIVE

> Documento operativo para cualquier agente u operador que retome el proyecto.
> Fecha: 19 dic 2026. Estado de referencia verificado ese día: `main`
> `d31221a` (merge #643) desplegado en la VPS; PR #644 en curso en ese
> momento. Antes de actuar, verificar siempre el HEAD vigente de `main`, las
> PR abiertas y el estado en la VPS: este documento no sustituye esa
> auditoría. Complementa a `docs/LIVE_ROADMAP.md` (historial y detalle de los
> frentes ya construidos), `docs/CALIBRATION_MODE.md`,
> `docs/LIVE_CALIBRATION_RISK.md` y `docs/PAPER_E2E_AUDIT_2026-12-17.md`.

## 0. Meta y reglas no negociables

**Meta:** beneficio neto verificable en LIVE (Solana / Pump.fun). Primer hito:
cerrar la primera operación LIVE con beneficio neto realizado y reconciliado
en cadena tras todos los costes. No cuentan subidas de precio, posiciones
abiertas, PnL no realizado, resultados sintéticos ni paper trading.

Reglas permanentes:

1. **LIVE solo con el sí explícito del operador** en chat, tras evidencia
   PAPER. Implementar capacidad LIVE no autoriza armarla, firmar ni mover
   fondos. Lo mismo para cada etapa de activación de lo rápido (flags de
   latencia/sender) y para clones/worktrees nuevos del repo.
2. **No inventar** fills, outcomes, PnL ni edge. Sin cohorte cerrada,
   `expected_gross_edge_fraction` sigue en `None`, fail-closed (issue #500).
3. **No bajar umbrales** ni debilitar fail-closed para forzar entradas. Si
   ningún token pasa los filtros, lo correcto es no operar. Los filtros se
   ajustan después, con outcomes reales.
4. **Eficacia dentro de los planes gratuitos** hasta que haya beneficios que
   reinvertir: pacing global por proveedor muy por debajo del límite free,
   caps duros, cero ráfagas simultáneas, backoff ante 429 y cada llamada
   justificada por evidencia, no polling ciego. Nada de upgrade de pago como
   atajo ni cuentas que exijan verificación/cargo si hay alternativa.
   Referencias vigentes: Alchemy gate global 1 petición/5 s (tope holders
   3M CU/mes dentro del compartido de 5M), OrbitFlare Free con cap interno
   400k unidades/mes, GeckoTerminal ~5 req/min reales desde la VPS,
   techo RPC del par principal ~40 slots/min/proveedor.
5. **Auditar antes de trabajar:** el operador trabaja en paralelo desde
   ChatGPT y `main` avanza en horas. Antes de cada tarea, revisar commits
   recientes y PR abiertas, basar el trabajo en el HEAD vigente y no
   duplicar ni tocar PR en las que el otro frente siga trabajando (en la
   fecha de esta guía: borradores #499/#501/#490/#414 y #496 sin tocar
   salvo orden expresa).
6. **Fusión solo con merge commit**, nunca squash ni rebase-merge, y solo
   con CI 7/7 job a job. Si una tarjeta de aprobación de GitHub caduca o
   es denegada, parar esa acción y no reintentar sin que el operador lo
   pida de nuevo.
7. **Auditoría completa ante bloqueos con capas:** revisar el embudo entero
   extremo a extremo y resolver la clase completa de incoherencias en
   bloque, no arreglos individuales capa a capa. Separar lo que es
   incoherencia de lo que es límite real del grifo gratuito.
8. **Paralelismo:** recorridos de datos y procesos independientes en
   paralelo/simultáneos para no perder tiempo en recorrido lineal, siempre
   respetando techos gratuitos, pacing por proveedor, quorum dual, orden e
   idempotencia.
9. **Resiliencia:** aprender de cada caída de bloque e implementar medidas
   que la palíen o la eviten (límites de memoria, migrador único, backoff,
   degradación elegante, healthchecks), no solo reiniciar.
10. **Secretos nunca en chat ni en repo:** credenciales por Secure Vault o
    consola VPS con entrada oculta; verificar solo longitudes, nunca
    valores.

## 1. Estado verificado al escribir esta guía (19 dic 2026)

- **Repo/VPS:** `main` `d31221a` (#643) desplegado en la VPS
  (`/opt/PumpPilot`, compose siempre con
  `--env-file deployment/.env -f deployment/docker-compose.yml`, verificar
  `docker ps -a` tras cada despliegue por el contenedor huérfano conocido).
  Migraciones hasta la 123. LIVE desactivado en las 4 cuentas, kill switch
  engaged por defecto.
- **PAPER:** cuenta research despausada (`paused=false`,
  `entries_frozen=false`), calibración PAPER activa desde el 16 dic por 60
  días hasta el 14 feb 2027 (topes: 30 trades, 1,0 SOL notional agregado,
  0,5 SOL pérdida realizada máxima, 1 posición abierta, solo research,
  nunca LIVE). La calibración PAPER es rampa de evidencia y **no** es
  impedimento para habilitar LIVE cuando toque.
- **Evidencia:** primera evidencia válida conseguida el 18 dic
  (`evidence_validated=2`, `strategy_evaluated=2`); desde entonces se ha
  visto `evidence_validated=2` sostenido y `quote_validated=2` con edad de
  quote ≤500 ms (#640/#642). Holders duales Alchemy+OrbitFlare produciendo,
  vault probada dual-RPC excluida de concentración, censo dual solo-hot con
  accounted 100 %, actividad hot enfocada (unique_buyers 21–22 tras corregir
  la instrucción PumpSwap `buy_exact_quote_in` en el IDL, #626/#627).
- **Calibración 0/30, sin primera entrada PAPER.** No es un fallo de la
  calibración: falta que un mint hot pase a la vez, en el mismo ciclo,
  launch behaviour completo + token control completo + exit quote/depth/
  costes frescos + quorum/slot continuity. Bloqueos típicos por valor:
  demanda orgánica débil (`WeakOrganicDemand`), `SellQuoteStale`,
  concentración/bundle del creador. Eso son los filtros haciendo su trabajo.
- **Aprendizaje:** aún no aprende de operaciones reales. Sin entradas ni
  cierres PAPER no hay outcomes reales, solo replay; `NetEdgeLearner` sigue
  en `None` sin cohorte (issue #500 abierta, P0).
- **Infraestructura LIVE en código:** 6 frentes completos desde el 10 dic
  (arming auditado #384, riesgo 50–100 $ #387, seguridad §6 #386, kill
  switch global + gates Mainnet #388/#389, rutas HTTP kill switch #390,
  runner Mainnet #391). Secretos HMAC y pubkey PAPER instalados en la VPS;
  flags de ejecución/broadcast LIVE en valores seguros por defecto.
- **Supervisión:** monitor solo-lectura con alertas por excepción cada
  15 min que además diagnostica y resuelve errores dentro del permiso
  vigente; revisión diaria 06:00; trabajo diario 07:00 que retoma el
  último bloque, resuelve problemas y, si no hay gate que avanzar, mejora
  módulos. Todo ello también cuando el bot esté en LIVE, sin tocar fondos
  ni posiciones sin sí explícito.

## 2. Fases hasta LIVE, en orden, con criterio de salida

No saltar fases. Cada fase se cierra con evidencia en producción, no con
código fusionado sin desplegar ni con resultados sintéticos.

### Fase A — Coincidencia del gate en un hot sano (en curso)

Objetivo: que un mint hot maduro y cotizable complete simultáneamente
launch + token control + exit quote/depth/costes frescos + quorum, sin
bajar umbrales.

- Seguir la auditoría completa del embudo: cada capa que se arregla revela
  la siguiente; resolver la clase entera en bloque y verificar funnel
  antes/después en la VPS.
- Palancas conocidas: productor de actividad orgánica dentro del techo RPC
  gratuito, quote de decisión gastada solo en ciclos que pueden coincidir,
  router que no queme el lease hot con mints proven-dead/irrecoverables,
  carga de BD (shadow/preselección/retención) sin saturar Postgres,
  admisión raw acorde a la capacidad real de decode.
- **Criterio de salida:** ciclos repetidos con `evidence_validated≥1` y
  `quote_validated≥1` en el mismo mint hot y blockers solo por valor
  genuino, no por incoherencia de productores. Si el bloqueo restante es
  solo valor (orgánico/concentración), la fase está cerrada y se espera al
  mercado, no se fuerzan umbrales.

### Fase B — Primeras operaciones PAPER abiertas y cerradas

Objetivo: el siguiente hito acordado con el operador.

- Primera entrada PAPER en calibración (`trades_opened≥1`) con evidencia
  completa de entrada: quote, depth, costes ex-ante, manifiesto.
- Primer cierre con outcome v2 sellado
  (`net = gross − success_cost − failed_cost − rent_loss`), exit intent
  reconciliado y costes de intentos fallidos contabilizados sin cero
  silencioso. Si falta el productor `confirmed_not_landed`, implementarlo:
  el sello lo exige, fail-closed.
- **Criterio de salida:** una o varias operaciones PAPER cerradas que
  produzcan evidencia completa y verificable de entrada, salida y costes.
  Ahí empieza el aprendizaje real; avisar al operador como hito.

### Fase C — Cohorte cerrada y aprendizaje con outcomes reales

- Acumular cierres PAPER etiquetados `calibration_mode` hasta cohorte
  suficiente por bucket (referencia del diseño: ≥30 cierres por bucket en
  2×30 días; research duro apunta a ≥300 cerradas). No declarar edge con
  menos.
- Verificar que cada cierre alimenta al learner (`record_closed`), que el
  snapshot durable del learner persiste y que los buckets régimen/setup se
  registran en la posición.
- Ajustar filtros solo con estos datos: qué umbrales predicen beneficio
  neto tras costes y cuáles no aportan. Cambios de umbral = PR con
  justificación en datos, nunca para «desbloquear» entradas.
- **Criterio de salida:** cohorte cerrada exportable y reproducible, con
  costes completos por operación.

### Fase D — Walk-forward / validación out-of-sample

- Exportar filas shadow frescas y correr walk-forward por bucket
  (ventana expansiva, n≥30, coste y estrés 1,5×).
- **Criterio de salida (gate de promoción):** profit factor ≥1,35, LCB95
  HAC del edge neto positivo, drawdown ≤15 %, fee drag ≤40 % y al menos
  2 regímenes. Solo entonces `NetEdgeLearner` puede producir un
  `expected_gross_edge_fraction` distinto de `None`. Si no se alcanza,
  alargar calibración/mejorar estrategia; no fabricar edge ni pasar a LIVE
  por calendario.

### Fase E — Preparación LIVE (sin activar)

Checklist antes de pedir la decisión al operador:

- [ ] Cableado worker LIVE completo y probado en localnet/Devnet según
      runbooks; aceptación E2E localnet corrida y registrada.
- [ ] Fills LIVE → learner con conversión USD verificada.
- [ ] Kill switch probado de extremo a extremo (engage/release/status) y
      superficie de control (Android/consola) operativa.
- [ ] Arming auditado listo: cluster explícito, límites, cuenta no
      pausada/congelada, quorum sano. Armar no habilita ejecución por sí
      solo; son pasos separados y auditados.
- [ ] Límites de riesgo calibración LIVE cargados según
      `docs/LIVE_CALIBRATION_RISK.md`: capital 50–100 $, notional/trade
      10 %, máx. 1 posición, exposición 10 %, pérdida por bucket 20 %,
      pérdida diaria 10 %, halt total 50 % con latch y `rearm` con motivo,
      ventana 60 días.
- [ ] Monitor y alertas por excepción verificados en modo LIVE (posición
      sin salida, LIVE inesperado, servicio caído = alerta crítica).
- [ ] Secretos y flags revisados sin exponer valores; Turnkey/Mainnet solo
      por los canales seguros ya establecidos.
- [ ] Informe al operador con evidencia PAPER, walk-forward y riesgos.
      **La activación es su decisión explícita aparte.**

### Fase F — Activación LIVE y calibración LIVE de 2 meses

Solo tras el sí explícito del operador y el depósito de capital
(50–100 $; la meta no es depositar, es depositar con edge demostrado).

- Activar por etapas documentadas, una a una, con verificación tras cada
  paso y rollback conocido (apagar el último flag / engage kill switch).
- Calibración LIVE de 2 meses con la gestión de riesgo de la Fase E, sin
  ser excesivamente conservadores: se prefiere arriesgar un poco para tener
  oportunidad de beneficio, dentro de los límites duros.
- Supervisión diaria (06:00 revisión, 07:00 trabajo, monitor 15 min):
  observar, diagnosticar y mejorar módulos además del aprendizaje
  adaptativo; comunicar hitos importantes. Sin tocar fondos ni posiciones
  en LIVE sin sí explícito.
- **Criterio de éxito:** primera operación LIVE cerrada con beneficio neto
  realizado y reconciliado en cadena tras todos los costes. Después,
  evaluar la cohorte LIVE completa contra los mismos criterios de la
  Fase D antes de escalar capital.

## 3. Cómo trabajar cada día hasta llegar

1. Auditar `main` y PR abiertas; partir del HEAD vigente.
2. Revisar estado en VPS (servicios, `ready`, funnel, calibración,
   posiciones, cuotas de proveedores gratuitos, disco) antes de dar nada
   por hecho; un listado puede mostrar estado viejo de Docker.
3. Resolver bloqueos con auditoría completa y arreglos en bloque;
   paralelizar datos y procesos independientes dentro de los techos
   gratuitos.
4. PR con tests, CI 7/7 job a job, fusión solo con merge commit, despliegue
   VPS con verificación `docker ps -a` y funnel antes/después.
5. Si no hay gate que avanzar, mejorar módulos que den ventaja: velocidad
   de entrada/salida, aprendizaje adaptativo, costes, salida (ExitEngine),
   riesgo tipado, observabilidad con histogramas p50/p95/p99.
6. Comunicar avances durante trabajos largos y los hitos importantes; no
   trabajar en silencio hasta terminar.
7. Actualizar esta guía y `docs/LIVE_ROADMAP.md` en cada cambio de fase:
   fecha, commit de `main` y estado verificado, sin borrar el historial.

## 4. Qué no hacer

- No activar LIVE, firmar, broadcast ni mover fondos sin sí explícito,
  aunque la implementación esté completa y la calibración PAPER activa.
- No bajar umbrales, aceptar evidencia parcial como completa ni contar
  testigos no independientes para «pasar» un gate.
- No quemar cuotas gratuitas ni proponer RPC/VPS premium como atajo;
  agotar primero lo gratuito con pacing y caps.
- No tocar borradores/PR del otro frente ni reintentar acciones cuya
  tarjeta caducó o fue denegada sin que el operador lo pida.
- No desplegar a ciegas: cada despliegue se verifica en producción y las
  caídas se convierten en medidas de resiliencia, no solo en reinicios.
