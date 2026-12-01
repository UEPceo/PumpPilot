# PumpPilot — Android nativo

PumpPilot se desarrolla como aplicación **Android nativa (Kotlin + Jetpack Compose)** con un motor de análisis independiente en Rust. No es una PWA ni requiere una web.

## Arquitectura
- `android/`: panel y control nativo; no mantiene el feed permanente.
- `engine/`: filtros de riesgo, wallet graph, replay y motor de laboratorio.
- `collector/`: contratos y esquemas de persistencia del futuro worker persistente.
- El colector deberá ejecutarse en cómputo persistente dedicado, no dentro de Android ni en funciones serverless efímeras.
- Proveedores y RPC redundantes; secretos exclusivamente en servidor.
- Paper trading exclusivamente. No hay firma de transacciones ni custodia de claves.

## Laboratorio sin móvil
Ejecuta el laboratorio virtual desde cualquier entorno con Rust:
```bash
cd engine
cargo test --locked
cargo run --locked --bin virtual_lab -- --repeat 3
```
El runner ejecuta 14 escenarios sintéticos contra el mismo evaluador rugpull del motor. No requiere móvil, wallet, fondos, RPC ni conexión de mercado. Un resultado satisfactorio valida las reglas para esos escenarios, no el comportamiento de feeds reales ni la rentabilidad.

## CI
GitHub Actions ejecuta en paralelo pruebas Rust, laboratorio headless y pruebas/compilación Android. Los informes del laboratorio y APK debug se publican como artefactos de CI. Los runs obsoletos de un mismo PR/ref se cancelan para evitar colas innecesarias.

## Requisitos
JDK 17, Android SDK 35, Gradle 8.9 compatible con AGP 8.7.3 y Rust stable.
```bash
cd android && gradle --no-daemon testDebugUnitTest assembleDebug
```
El endpoint se configura con `PUMPPILOT_WS_URL`; el valor predeterminado apunta a un dominio reservado inválido y no conecta.

## Seguridad y gates
Fail-closed ante datos críticos desconocidos, feeds obsoletos, autoridades activas, salida no verificable o límites excedidos. Nunca introducir seed phrases ni claves privadas. No usar con fondos reales. Consultar `docs/SECURITY.md`, `docs/ARCHITECTURE.md`, `docs/TRADING_PLAYBOOK.md`, `docs/TEST_PLAN.md` y `docs/IMPLEMENTATION_BACKLOG.md`.

Una decisión local rápida no equivale a ejecución end-to-end en microsegundos. Ningún score garantiza rentabilidad ni capacidad de venta.
