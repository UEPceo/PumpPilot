# PumpPilot — Android nativo

PumpPilot se desarrolla como aplicación **Android nativa (Kotlin + Jetpack Compose)** con motor de análisis Rust. La arquitectura aprobada es **local-first y sin servidor propio**: el teléfono ejecuta runtime, persistencia y simulación. Internet sigue siendo necesario para Solana RPC, pump.fun y Turnkey.

## Arquitectura actual y objetivo

- `android/`: interfaz y cliente móvil. Actualmente conserva componentes heredados que dependen de API HTTPS/WSS externa; la migración a runtime local está pendiente.
- `engine/`: biblioteca Rust de análisis, replay y riesgo. Aún requiere integración Android mediante JNI/NDK.
- `collector/`: implementación Python de referencia para ingestión, decodificación, API y persistencia PostgreSQL. No se ejecuta dentro de la APK y debe portarse por etapas a Kotlin/Room.
- Persistencia objetivo: Room/SQLite local, no PostgreSQL dentro del teléfono.
- Runtime objetivo: foreground service visible, con Start/Pause/Stop, recuperación segura y límites de batería/temperatura.
- Turnkey objetivo: SDK Kotlin oficial, autenticación de usuario/passkey y wallet operativa separada. No incluir credenciales API privadas de servidor ni JSON de API key en la APK.

La migración y sus restricciones están documentadas en [ANDROID_LOCAL_RUNTIME_MIGRATION.md](docs/ANDROID_LOCAL_RUNTIME_MIGRATION.md). La arquitectura local aprobada sustituye la antigua idea de un colector remoto obligatorio.

## Estado funcional

El repositorio contiene motor Rust y módulos Python de investigación/ingestión, pero la aplicación Android todavía no ejecuta el pipeline completo localmente. La UI actual depende de endpoints remotos para pairing, feed, telemetría y chat. No afirmar que el bot local está operativo hasta completar M1–M6 y probarlo en el dispositivo.

Paper/research únicamente. No hay autorización para live trading, firma ni broadcast. La integración Turnkey Python existente es un preflight server-side y no es válida como integración Android.

## Laboratorio sin móvil

Ejecuta el laboratorio virtual desde un entorno de desarrollo con Rust:
```bash
cd engine
cargo test --locked
cargo run --locked --bin virtual_lab -- --repeat 3
```
El laboratorio sintético valida reglas deterministas, no datos reales ni rentabilidad.

## Seguridad

Fail-closed ante datos críticos desconocidos, feeds obsoletos, desacuerdo de proveedores, autoridades activas, salida no verificable o límites excedidos. Nunca incorporar seed phrases ni claves privadas a código, recursos o logs. La app debe pausar al detectar huecos de datos, pérdida de quorum, errores de persistencia o presión térmica/memoria.

Una decisión local rápida no equivale a ejecución end-to-end en microsegundos. Ningún score garantiza rentabilidad ni capacidad de venta.
