# Migración PumpPilot a ejecución 100% Android

Estado: decisión de arquitectura aprobada; migración por fases. No se ha habilitado firma ni trading real.

## Decisión vinculante

PumpPilot no utilizará un servidor propio, VPS, Railway, Oracle, Render ni backend remoto obligatorio. El teléfono Android será el único host de la lógica de ejecución, almacenamiento y supervisión. Solana, pump.fun y Turnkey seguirán siendo servicios externos de red; eso no equivale a alojar un backend propio.

La app debe seguir mostrando claramente que la conectividad a Internet y los proveedores RPC son necesarios para recibir datos actuales. Sin conexión, el motor se pausa y conserva datos locales; nunca simula datos frescos.

## Hallazgos del repositorio actual

La arquitectura existente no se puede activar localmente con un cambio de URL:
- Android es principalmente un panel Compose que espera una API HTTPS/WSS externa.
- `DeviceSessionManager`, `FeedRepository` y `AssistantChatClient` dependen de endpoints remotos, pairing JWT y WebSocket.
- `collector/` es Python con aiohttp, asyncpg, websockets y PostgreSQL. `collector/api.py` requiere `DATABASE_URL`; el worker consume dos RPC HTTP/WSS y persiste mediante asyncpg.
- `docker-compose.collector.yml` separa collector, API, market observer, backfill, lab y paper-runtime.
- `engine/` es una biblioteca Rust independiente; aún no está enlazada a Android mediante JNI/UniFFI.
- `docs/ARCHITECTURE.md` y el README decían expresamente que el colector no se ejecutaría en el móvil.
- La integración Turnkey actual vive en el servidor Python y hace solo preflight; no es una integración Android.

Por tanto, el backend remoto actual no se considera compatible con el nuevo modo local.

## Arquitectura Android objetivo

```
Android app (Compose)
  ├─ LocalRuntimeService (sesión visible y controlada por el usuario)
  ├─ RuntimeCoordinator (estado, watchdog, pausa segura)
  ├─ SolanaFeed (RPC HTTP + WebSocket, proveedores configurables)
  ├─ PumpfunReadOnlyClient (datos oficiales permitidos, si se configura API key)
  ├─ MarketContext (snapshots, OHLCV, límites de petición)
  ├─ Room / SQLite (eventos, snapshots, paper ledger, decisiones)
  ├─ Rust engine vía JNI (gates, scoring, riesgo, replay)
  ├─ PaperExecution (fills simulados, fees/slippage, recuperación)
  └─ Turnkey Kotlin SDK (autenticación de usuario, wallet y políticas)
           ↕ Internet: Solana RPC / pump.fun / Turnkey
```

No se incorporará PostgreSQL dentro de la APK. Room/SQLite será el almacenamiento local transaccional. Los procesos de investigación/backfill masivo se dejarán como herramientas de desarrollo, no como tareas permanentes del teléfono.

## Restricciones Android reales

- Una app Android no puede prometer ejecución ininterrumpida 24/7: Doze, ahorro de batería, límites de servicios en primer plano, cierres del proceso, reinicios y restricciones del fabricante pueden interrumpirla.
- El runtime debe ser un foreground service con notificación persistente y acción visible de detener/pausar; iniciar solo con consentimiento explícito.
- Respetar los tipos y límites de foreground service de la versión Android objetivo. No solicitar exención de optimización de batería de forma engañosa.
- En reinicio del dispositivo no reanudar trading automáticamente. Recuperar estado local, validar feeds/saldos y exigir reanudación explícita.
- Aplicar colas acotadas, backpressure, límites térmicos, memoria y batería; reducir polling si el dispositivo está caliente o con batería baja.
- El sistema operativo puede suspender conectividad en segundo plano. La app debe detectar huecos de slots y volver a sincronizar antes de procesar decisiones.

## Seguridad de Turnkey sin servidor propio

La integración actual `collector/turnkey_signer.py` usa credenciales de API pensadas para servidor. No se copiará el JSON de esa API key a la APK ni a recursos Android.

Investigar e integrar el SDK oficial Kotlin de Turnkey con autenticación de usuario/passkey y sesión de dispositivo. Confirmar versiones, API de wallet Solana ED25519, persistencia segura, política de firma y compatibilidad real antes de añadir dependencias. El SDK Kotlin oficial existe; su uso no convierte la clave privada de API de servidor en una credencial cliente.

La wallet personal y la wallet operativa deben seguir separadas. La wallet operativa se vinculará explícitamente a PumpPilot. Las políticas Turnkey serán deny-by-default y restringirán programas/instrucciones, mint/quote assets, cantidades, fees y gasto acumulado. La app no podrá elevar sus propias políticas.

Primera integración: autenticación, lectura de wallet/dirección y consulta de estado. Después, solo firma de mensajes o transacciones de prueba en devnet/testnet si se aprueba una fase independiente. Mainnet signing, broadcast y live trading permanecen deshabilitados.

No pedir ni guardar la frase semilla ni private key exportada. El JSON API-key descargado anteriormente no es un archivo de configuración para Android; mantenerlo fuera de la app y revocar esa API key si finalmente no se usa.

## Plan de migración por fases

### M0 — Congelar y delimitar
- Mantener la rama de trabajo y conservar la implementación Python como referencia funcional.
- No borrar collector, migraciones ni engine research.
- Marcar explícitamente los componentes remotos como legado/servidor-only.
- Añadir esta arquitectura como fuente de verdad.

### M1 — Runtime Android y almacenamiento
- [x] Añadido SQLite local mínimo para persistir estado del runtime (STOPPED/ACTIVE/PAUSED).
- [x] Añadido foreground service iniciado explícitamente por el usuario, con notificación y acciones Pausar/Detener.
- [x] La app convierte un estado ACTIVE heredado de un proceso anterior en PAUSED; no hay reanudación automática.
- [x] Esquema SQLite versionado con eventos observados, snapshots de mercado, paper accounts, posiciones, fills y decisiones.
- [x] Operaciones locales básicas de escritura/lectura; deduplicación por proveedor/firma/índice, snapshot por proveedor/token/slot y fill por ID.
- [x] Retención acotada para eventos, snapshots y decisiones; claves foráneas habilitadas.
- [x] `LocalRuntimeRepository` expone Flows de estado, eventos, snapshots, cuentas y posiciones; el panel Compose consume el estado local sin leer SQLite desde el hilo UI.
- [x] Transacción SQLite atómica para balance, posición y fill; BUY/SELL con validación de saldo/cantidad, comisiones, precio medio ponderado e idempotencia por fill ID.
- [ ] Watchdog, recuperación tras reinicio y migraciones de esquema probadas.
- [ ] Pruebas automatizadas de proceso, reinicio, límites y persistencia.

Nota: el servicio usa el tipo Android specialUse porque el runtime local continuo no encaja en dataSync, mediaPlayback ni otros tipos estándar. La justificación está declarada en el manifiesto; su distribución por Google Play puede requerir revisión y aprobación del caso de uso. El servicio M1 es solo un contenedor visible: todavía no consume RPC ni ejecuta el motor.

### M2 — Feed Solana local
- [x] Cliente JSON-RPC HTTPS y suscripciones WebSocket en Kotlin para Pump.fun y PumpSwap.
- [x] Dos proveedores independientes, backoff de reconexión, heartbeat por getSlot y persistencia de observaciones.
- [x] Deduplicación, slots, quorum persistente por firma y recuperación paginada acotada con cursor durable.
- No incrustar API keys de proveedores en el APK. El usuario las introduce en la app y se guardan cifradas con Android Keystore.
- [x] Parser/decoder conservador de instrucciones Pump/PumpSwap con IDL versionados.
- [ ] Fail closed integrado en el evaluador cuando no haya quorum o falte evidencia crítica; la telemetría de quorum aún no alimenta decisiones.

### M3 — Motor Rust en Android
- [x] Primer puente JNI versionado para el evaluador base y empaquetado CI previsto para arm64-v8a/armeabi-v7a.
- [ ] Completar contratos StrategyInput/StrategyOutput y conectar el engine al flujo local.
- Portar solo los módulos necesarios al camino crítico; no cargar binarios Linux de los Dockerfiles.
- [ ] Compartir fixtures entre tests Rust headless y Android.
- Verificar compatibilidad ARM64 del teléfono y medir CPU, memoria, temperatura y latencia.
- No afirmar que todo el motor está integrado hasta cubrir los contratos de entrada/salida de StrategyInput.

### M4 — Paper trading local
- Adaptar paper ledger, account risk, recovery, fees, slippage y strategy quality a SQLite o lógica Kotlin/Rust local.
- Transacciones ACID e idempotencia; recuperación después de force-stop, crash y pérdida de red.
- Replay realista solo con datos observados y timestamps de origen; marcar claramente datos insuficientes.
- Ninguna orden real ni transacción firmada.

### M5 — Turnkey Android
- Integrar SDK Kotlin oficial, revisar autenticación/passkey y guardar sesión con almacenamiento seguro.
- Verificar organización, suborganización, wallet ID, dirección Solana y cuenta PumpPilot.
- Mostrar wallet personal y operativa por separado.
- Aplicar policies deny-by-default desde consola Turnkey.
- Primera entrega solo lectura/preflight. Firma y broadcast siguen bloqueados.

### M6 — Integración UI y pruebas en el dispositivo
- Reemplazar telemetría remota por LocalRuntimeRepository/Flow.
- Rehacer Radar, Cerebro, feed, cartera y estado Turnkey sobre datos locales.
- Añadir panel de salud: proveedor, slot, lag, quorum, DB, motor, batería, temperatura y estado de pausa.
- Pruebas en el móvil real: offline, reconexión, pantalla apagada, batería baja, memoria, cierre forzado y reinicio.

## Criterios de aceptación antes de considerar funcional

1. App inicia y muestra modo LOCAL sin intentar contactar una API propia.
2. La sesión de runtime es visible, controlable y se pausa de forma segura.
3. Dos fuentes RPC aportan evidencia independiente y el sistema detecta huecos/desacuerdo.
4. El decoder usa IDL versionados y nunca inventa campos desconocidos.
5. Motor Rust Android y headless producen los mismos resultados para fixtures idénticos.
6. Paper ledger sobrevive a reinicios y mantiene idempotencia.
7. Turnkey muestra la wallet correcta sin exponer claves privadas.
8. No existe ruta de live signing/broadcast habilitada.
9. El comportamiento ante Doze, pérdida de red, force-stop y reinicio está medido en el teléfono del usuario.

## Estado real

M1 ya incluye SQLite versionado con tablas locales para eventos, snapshots, cuentas y posiciones de paper trading, fills idempotentes y decisiones; también ofrece operaciones básicas de lectura/escritura y límites de retención. `applyPaperFill` aplica BUY/SELL, actualiza balance, posición y fill dentro de una única transacción; rechaza saldo insuficiente, ventas superiores a la posición, fees inválidas y posiciones incompatibles. Los IDs de fill duplicados no vuelven a afectar el ledger. El alta de cuenta no reemplaza destructivamente una cuenta existente. El foreground service mantiene controles visibles y la recuperación conservadora a PAUSED. Aún faltan watchdog, pruebas de migración y pruebas de integración del ledger/repositorio. El servicio local ya consume dos RPC independientes, suscribe logs Pump/PumpSwap, recupera firmas confirmadas y decodifica de forma conservadora; estos cambios están pendientes de CI. La pantalla local expone runtime, configuración de proveedores, estado inicial del JNI y copia portátil de memoria. Sin embargo, el quorum aún no gobierna decisiones y el feed no proporciona todos los datos críticos del evaluador. La interfaz heredada de Radar/Cerebro/On-chain conserva dependencias del backend remoto; por tanto, la app todavía no funciona íntegramente en modo local.

El repositorio no incluye Gradle Wrapper; CI instala Gradle 8.9 y ahora también NDK/cargo-ndk para compilar el puente JNI. Para esta rama todavía no se ha obtenido un run de GitHub Actions, por lo que la compilación y los tests Android siguen sin verificar. No hay firma, broadcast ni trading real habilitados. El ledger paper tiene operaciones SQLite atómicas, pero aún no está conectado al evaluador y al flujo de mercado local.


## Memoria de aprendizaje y reinstalación

La base local incorpora una tabla `learning_memory` para perfiles, patrones y resultados estructurados que se conecten al aprendizaje adaptativo. La exportación portátil incluye además decisiones, evidencias, eventos, snapshots, quorum de proveedores y el ledger paper. La copia se cifra con una contraseña elegida por el usuario (PBKDF2-HMAC-SHA256 + AES-256-GCM), se guarda mediante el selector de archivos de Android y puede importarse después de reinstalar. La importación fusiona registros nuevos sin sobrescribir los que ya existan. No incluye credenciales RPC ni secretos de wallet, y nunca restaura una sesión activa.

La copia debe exportarse antes de desinstalar y almacenarse fuera del teléfono. Tras reinstalar, se vuelven a introducir los dos endpoints RPC y se restaura el archivo `.ppmem`. El usuario debe conservar la contraseña; no existe recuperación de la copia sin ella. La prueba física de ciclo exportar/desinstalar/reinstalar/importar queda como gate obligatorio de laboratorio.


## JNI Android: primer enlace M3

Se ha añadido un puente JNI estrecho y versionado entre Kotlin y el evaluador Rust existente. La CI compila `libpumppilot_engine.so` para `arm64-v8a` y `armeabi-v7a` con NDK/cargo-ndk y lo empaqueta en la APK. Kotlin consulta la versión ABI y dispone de una fachada tipada para enviar un `NativeTokenSnapshot`; los campos desconocidos se representan como NaN/-1 y el motor los trata como datos ausentes, nunca como ceros o falsos inventados.

Este es un enlace inicial del evaluador base, no el pipeline completo. El feed Android actual todavía no aporta autoridades, distribución de holders, liquidez ejecutable, identidad/risco del creador ni una cotización de salida verificable. Por ello, no se invoca el evaluador automáticamente ni se generan candidatos de entrada. Antes de conectarlo al runtime hacen falta fixtures de paridad Kotlin/Rust, trazabilidad de cada campo hasta su fuente, y gates fail-closed para lag, quorum y datos ausentes.


## Local repository boundary and memory observability

The Compose runtime panel now displays live counts for structured learning records, strategy decisions, observed chain events, paper fills and open paper positions. `LocalRuntimeRepository` exposes suspend operations for initializing the paper account, applying atomic paper fills, recording strategy decisions and persisting structured learning-memory records, alongside reactive local event/state/summary flows. These are local persistence interfaces; the signal evaluator is not yet allowed to create paper fills until complete market evidence and risk gates are connected.
