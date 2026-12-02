# Arquitectura objetivo — ejecución local Android

PumpPilot no utilizará un servidor propio ni un backend remoto obligatorio. El dispositivo Android será el host de runtime, motor, persistencia y paper trading. La conectividad a Internet se usa únicamente para servicios externos (Solana RPC, pump.fun y Turnkey).

```
Android / Jetpack Compose
  -> LocalRuntimeService (foreground, visible, usuario controla)
  -> SolanaFeed (dos RPC independientes, HTTPS + WebSocket)
  -> decoder Pump/PumpSwap (IDL versionados)
  -> Room / SQLite local
  -> motor Rust compilado para Android vía JNI/NDK
  -> paper ledger + recuperación + supervisión de estrategia
  -> UI local / telemetría en Flow
  -> Turnkey Kotlin SDK (auth/passkey, wallet operativa)
```

## Estado del repositorio

Esta es la arquitectura aprobada, no una descripción de lo que ya está terminado. La app Android actual sigue dependiendo de endpoints HTTPS/WSS externos para pairing, feed, telemetría y chat. El colector Python usa asyncpg/PostgreSQL y Docker Compose; no se puede ejecutar directamente dentro de Android. Se ha añadido un puente JNI inicial para el evaluador base y la CI prepara bibliotecas Android arm64-v8a/armeabi-v7a; todavía no está conectado al flujo de eventos ni a un evaluador end-to-end. Ver [ANDROID_LOCAL_RUNTIME_MIGRATION.md](ANDROID_LOCAL_RUNTIME_MIGRATION.md).

## Reglas del runtime local

- Room/SQLite sustituye PostgreSQL dentro del teléfono.
- Runtime persistente visible mediante foreground service; Start/Pause/Stop explícitos.
- Android puede limitar o terminar procesos en segundo plano. No prometer disponibilidad 24/7 ni reanudar trading automáticamente tras reinicio.
- Detectar pérdida de conexión, gaps de slots, quorum insuficiente, lag, presión de memoria, batería y temperatura; pausar ante estado no fiable.
- Dos proveedores independientes para eventos críticos; deduplicación, backpressure, replay y circuit breaker.
- Secretos de proveedores introducidos por el usuario y cifrados con Android Keystore; nunca incrustados en APK.
- Rust se integra mediante NDK/JNI con contratos compartidos y pruebas de paridad.
- Python collector y PostgreSQL se conservan como referencia/herramientas de investigación durante la migración; no son dependencias de ejecución de la APK.

## Turnkey

La integración Python actual es server-side y solo hace preflight. Para no usar servidor propio se debe sustituir por el SDK Kotlin oficial de Turnkey, con autenticación de usuario/passkey y sesión de dispositivo. No se debe trasladar el JSON/API private key del servidor a Android. La wallet personal y la wallet operativa seguirán separadas; policies deny-by-default. Lectura/preflight primero. Firma, broadcast y live trading permanecen deshabilitados hasta una auditoría independiente.

## Fases

M0 decisión y límites; M1 runtime Android + Room; M2 feed Solana local; M3 Rust JNI/NDK; M4 paper trading local; M5 Turnkey Kotlin; M6 UI y pruebas en el dispositivo. Los criterios de aceptación y riesgos se detallan en [ANDROID_LOCAL_RUNTIME_MIGRATION.md](ANDROID_LOCAL_RUNTIME_MIGRATION.md).

## Métricas

Medir p50/p95/p99, pérdida/duplicación/reordenación, reconexión, lag, huecos de slots, CPU, memoria, temperatura y consumo de batería. No confundir rendimiento del motor aislado con ejecución completa. No afirmar microsegundos end-to-end.


La base Android v4 añade memoria de aprendizaje estructurada y exportación/importación cifrada para reinstalación. La copia incluye decisiones, evidencias, eventos, snapshots, quorum, progreso de backfill y ledger paper; no contiene credenciales ligadas al dispositivo ni reactiva sesiones. Ver `BUILD_AND_DEVICE_HANDOFF.md`.
