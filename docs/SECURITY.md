# Modelo de seguridad y gates

## Implementado en esta base
- Android solicita INTERNET; cleartext desactivado.
- Cliente rechaza ws:// y endpoint reservado no configurado.
- Sin SDK de wallet, firma ni claves privadas.
- Motor bloquea feed >2s, campos críticos ausentes, autoridades mint/freeze activas, liquidez <10 SOL, top-10 >45%, creator risk >25% y datos numéricos inválidos.
- Sizing devuelve cero ante inputs inválidos, riesgo >2% por operación o pérdida diaria >=3%.
- Ejecución real no implementada.

## Armado LIVE auditado (F2)
- La única vía de armado es la CLI `python -m collector.live_arm` (migración 065). No hay endpoint HTTP de armado y el SQL manual queda sustituido por esta vía.
- LIVE está deshabilitado por defecto: cada cuenta nueva recibe `mode='disabled'` sin cluster elegido (`cluster` NULL). Armar exige `--cluster` explícito (`mainnet-beta` o `devnet`); no hay default silencioso.
- Armar exige límites de calibración explícitos: `--capital-sol`, `--max-trade-sol`, `--max-daily-loss-sol` y `--max-open-positions` (máx. 5, el techo PAPER). Ningún límite individual puede superar el capital desplegado.
- Armar se niega si la cuenta PAPER está pausada/congelada o si el quorum de dos proveedores no está sano. Desarmar es una acción de seguridad y nunca se bloquea por salud de proveedores ni por pausa.
- Cada cambio de estado queda en `live_arming_events` (append-only: UPDATE/DELETE rechazados por trigger) con operador, motivo, marca temporal, cluster, capital y límites; la fila de control refleja además quién armó, por qué y con cuánto capital. Re-armar con parámetros distintos exige desarmar primero.
- Armar la fila de control no habilita ninguna ejecución por sí solo: ningún executor lee hoy `mode='armed'`, y la activación es una decisión explícita posterior del operador. El kill switch global (F1) es trabajo paralelo pendiente; nada debe activarse solo por esta vía de armado hasta que exista.
- Los gates PAPER no se debilitan: el unpause de operador y la revisión de riesgo siguen rechazando cualquier cuenta cuyo modo live no sea `disabled`.

## Antes de conectar feeds
Secret manager, rotación y mínimo privilegio; WSS autenticado con tokens cortos, rate limits y replay protection; límites de payload, validación de esquema, logs redactados, escaneo de dependencias/SBOM, TLS estricto, colas acotadas, parser fuzzing, circuit breaker y alertas de salud. No incluir claves API en APK, BuildConfig, recursos ni logs.

## Gates de trading
Fail-closed si faltan liquidez, holders, autoridades o estado de venta. Actividad compradora no demuestra que se pueda vender. Límites server-side por operación, exposición, pérdida diaria, slippage, fees, concurrencia, cooldown y concentración por creador. Idempotencia, kill switch global y pausa por cuenta. Simular fills parciales, retrasos, transacciones fallidas y salidas imposibles. Live no se activa con un toggle; requiere release auditada y firma explícita por wallet externa.

Amenazas: proveedor comprometido, metadata maliciosa, rotación de wallets, cambios de autoridad, holders relacionados, wash trading, MEV/sandwich, RPC lento, gaps, duplicados, reloj desviado, fuga de credenciales, replay y pérdida de red móvil.


## Internal paper runtime authentication
- Paper entry/exit/snapshot endpoints use a dedicated HMAC-SHA256 secret, separate from mobile JWT credentials.
- Signatures bind method, path, timestamp, one-time nonce and SHA-256 body digest; timestamp skew is limited to 30 seconds and nonce reuse is rejected in PostgreSQL.
- Internal routes are disabled when PUMPPILOT_INTERNAL_PAPER_SECRET is unset or shorter than 32 bytes.
- Keep /internal routes inaccessible through public reverse proxies. Do not expose the HMAC secret to Android, browser clients, telemetry or logs.
- The API boundary does not by itself mean Rust runtime orchestration is deployed; live market data, signer, wallet access and real transactions remain out of scope.
