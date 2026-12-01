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

Amenazas: proveedor comprometido, metadata maliciosa, rotación de wallets, cambios de autoridad, holders relacionados, wash trading, MEV/sandwich, RPC lento, gaps, duplicados, reloj desviado, fuga de credenciales, replay y pérdida de red móvil.
