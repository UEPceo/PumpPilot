# Modelo de seguridad y gates

## Implementado en esta base
- Android solicita INTERNET; cleartext desactivado.
- Cliente rechaza ws:// y endpoint reservado no configurado.
- Sin SDK de wallet, firma ni claves privadas.
- Motor bloquea feed >2s, campos críticos ausentes, autoridades mint/freeze activas, liquidez <10 SOL, top-10 >45%, creator risk >25% y datos numéricos inválidos.
- Sizing devuelve cero ante inputs inválidos, riesgo >2% por operación o pérdida diaria >=3%.
- Ejecución real no implementada.

## Antes de conectar feeds
Secret manager, rotación y mínimo privilegio; WSS autenticado con tokens cortos, rate limits y replay protection; límites de payload, validación de esquema, logs redactados, escaneo de dependencias/SBOM, TLS estricto, colas acotadas, parser fuzzing, circuit breaker y alertas de salud. No incluir claves API en APK, BuildConfig, recursos ni logs.

## Gates de trading
Fail-closed si faltan liquidez, holders, autoridades o estado de venta. Actividad compradora no demuestra que se pueda vender. Límites server-side por operación, exposición, pérdida diaria, slippage, fees, concurrencia, cooldown y concentración por creador. Idempotencia, kill switch global y pausa por cuenta. Simular fills parciales, retrasos, transacciones fallidas y salidas imposibles. Live no se activa con un toggle; requiere release auditada y firma explícita por wallet externa.

## Kill switch global (LIVE) — implementado, auditoría §6 F1
Migración `064_live_kill_switch.sql`: latch durable de una sola fila en `live_kill_switch` + tabla append-only `live_kill_switch_events`. Engancharlo (`collector/live_kill_switch.py`, `collector/live_kill_switch_cli.py engage`, `POST /internal/v1/live/kill-switch/engage`, HMAC interno) desarma todos los `live_execution_controls` y congela todas las cuentas PAPER con la maquinaria existente (`freeze_paper_account`, causa `integrity`, `risk_limit` preservado), en una sola transacción; el daemon PAPER re-lee el freeze cada ciclo, así que las entradas se paran incluso a mitad de ciclo. Soltarlo exige operador + motivo + `confirm: true` (`POST /internal/v1/live/kill-switch/release`) y **no reanuda nada por sí solo**: las cuentas PAPER siguen congeladas (unpause / risk review auditados por cuenta) y los controles LIVE siguen `disabled` (armado auditado aparte, aún no implementado). `GET /internal/v1/live/kill-switch/status` informa del estado. Todo cambio se registra a nivel CRITICAL en el log del servidor. El kill switch no cierra posiciones abiertas ni vende: no existe ejecutor LIVE todavía, y la política de salida para posiciones abiertas sigue pendiente de implementación y pruebas. La app Android aún no expone el kill switch; pendiente superficie de cliente.

Amenazas: proveedor comprometido, metadata maliciosa, rotación de wallets, cambios de autoridad, holders relacionados, wash trading, MEV/sandwich, RPC lento, gaps, duplicados, reloj desviado, fuga de credenciales, replay y pérdida de red móvil.


## Internal paper runtime authentication
- Paper entry/exit/snapshot endpoints use a dedicated HMAC-SHA256 secret, separate from mobile JWT credentials.
- Signatures bind method, path, timestamp, one-time nonce and SHA-256 body digest; timestamp skew is limited to 30 seconds and nonce reuse is rejected in PostgreSQL.
- Internal routes are disabled when PUMPPILOT_INTERNAL_PAPER_SECRET is unset or shorter than 32 bytes.
- Keep /internal routes inaccessible through public reverse proxies. Do not expose the HMAC secret to Android, browser clients, telemetry or logs.
- The API boundary does not by itself mean Rust runtime orchestration is deployed; live market data, signer, wallet access and real transactions remain out of scope.
