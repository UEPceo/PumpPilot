# PumpPilot — Android nativo

PumpPilot se desarrolla como aplicación **Android nativa (Kotlin + Jetpack Compose)** y motor de análisis independiente. No es una PWA ni requiere una web.

## Esta entrega
Base Android, núcleo Rust determinista, pruebas unitarias, documentación de arquitectura, seguridad y metodología de trading. El colector persistente de Solana, el proveedor real, la persistencia, las notificaciones push y el despliegue redundante aún no están implementados. No se simula que estén conectados.

## Arquitectura
- `android/`: aplicación nativa y cliente WSS.
- `engine/`: filtros de riesgo, sizing, indicadores y estructura de mercado.
- Siguiente: colector persistente separado del móvil, adaptadores de feed, enriquecimiento on-chain, paper trading, telemetría y alertas push.
- PumpPortal puede ser un adaptador tercero inicial; no es una API oficial de Pump.fun. Las credenciales deben permanecer en el servidor.
- Paper trading exclusivamente. No hay firma de transacciones ni custodia de claves.

## Requisitos y pruebas
Android Studio, JDK 17, Android SDK 35 y Gradle compatible con AGP 8.7.3.
```bash
cd engine && cargo test
cd ../android && gradle testDebugUnitTest assembleDebug
```
El endpoint Android se configura con `PUMPPILOT_WS_URL` en `android/gradle.properties`; por defecto apunta a un dominio reservado inválido y no conectará.

## Seguridad
Fail-closed ante datos críticos desconocidos, feed obsoleto, autoridades activas, liquidez insuficiente o límites excedidos. Nunca introducir seed phrases o claves privadas. No usar con fondos reales. Consultar `docs/SECURITY.md`, `docs/ARCHITECTURE.md`, `docs/TRADING_PLAYBOOK.md` y `docs/TEST_PLAN.md`.

Una decisión local rápida no equivale a ejecución end-to-end en microsegundos. Se medirán p50/p95/p99 por etapa. Ningún score garantiza rentabilidad ni capacidad de venta.
