# Plan de pruebas

## Pruebas incluidas
Rust unit tests para feed obsoleto, datos críticos ausentes, autoridades activas, baja liquidez, concentración, riesgo del creador, fixture válida, sizing, límite diario, riesgo excesivo, EMA, RSI y estructura. Android unit tests para rechazo de ws:// y endpoint reservado no configurado.

## Próximas suites obligatorias
1. Contratos con fixtures reales anonimizadas y cambios de esquema.
2. Replay determinista: duplicados, orden alterado, gaps de slot y reconexión.
3. Property/fuzz: parser, NaN/Inf, negativos y tamaños extremos.
4. Integración devnet/testnet y simulación; nunca fondos reales.
5. Paper walk-forward con costes, slippage, latencia y salidas fallidas.
6. Carga: throughput, ráfagas, memoria, cola y degradación.
7. Chaos: caída feed/RPC, DNS, reloj desincronizado, reinicio y pérdida móvil.
8. Seguridad: secretos en APK/logs, TLS, auth, replay, rate limits, payload y SSRF.
9. Android: rotación, proceso destruido, red intermitente, batería y push.
10. Benchmark p50/p95/p99 por etapa.

Criterio: un fallo crítico no se degrada a warning silencioso. Dato crítico desconocido, feed stale, presupuesto agotado o servicio desconocido bloquean nuevas entradas.
