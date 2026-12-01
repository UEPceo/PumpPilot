# Arquitectura objetivo

```
Solana / proveedores de eventos
   -> colector persistente (no móvil ni serverless)
   -> timestamp, heartbeat, dedupe, detección de huecos de slot
   -> normalización + enriquecimiento on-chain
   -> motor Rust: hard gates, análisis explicable, riesgo de cartera
   -> simulador paper + journal de decisiones
   -> WSS autenticado / push
   -> app Android nativa
```

Android es panel/control; no mantiene el feed permanente. Credenciales solo en servidor. Cada evento registra fuente, slot/firma, timestamp de origen/recepción y salud. Deduplicación idempotente, colas acotadas, backpressure, reconexión con jitter, detección de gaps, replay y circuit breaker ante datos obsoletos. El camino crítico usa memoria; persistencia y telemetría no lo bloquean. Usar proveedores y RPC redundantes antes de producción.

Medir p50/p95/p99, pérdida/duplicación/reordenación, reconexión, lag y tiempos de decisión/envío/confirmación. Microsegundos solo como objetivo potencial de cálculo local, nunca promesa de ejecución completa.

Fases: A base Android + motor probado; B colector real y contratos; C enriquecimiento, paper portfolio y push; D resiliencia, carga, caos y latencia; E ejecución solo tras auditoría separada, simulación y firma externa.
