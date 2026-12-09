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


## Internal runtime authentication
- PAPER, Devnet and LIVE each have their own HMAC-SHA256 secret
  (`PUMPPILOT_INTERNAL_PAPER_SECRET`, `PUMPPILOT_INTERNAL_DEVNET_SECRET`,
  `PUMPPILOT_INTERNAL_LIVE_SECRET`). The API refuses to start when any two
  configured secrets are equal, and a route authenticated with one secret
  cannot be called with another. Generate each independently
  (`openssl rand -hex 32`); rotate one without touching the others.
- Paper entry/exit/snapshot endpoints use the PAPER secret; the Devnet
  plan/swap/recover endpoints use the Devnet secret and answer 503 until it
  is configured. The LIVE secret authenticates nothing yet: no LIVE endpoint
  exists, and the arming path (audit §6 F2) owns its introduction.
- Signatures bind method, path, timestamp, one-time nonce and SHA-256 body digest; timestamp skew is limited to 30 seconds and nonce reuse is rejected in PostgreSQL. The nonce store is shared across internal scopes, so a nonce spent on one surface cannot be replayed on another.
- Internal routes are disabled when their secret is unset or shorter than 32 bytes.
- Keep /internal routes inaccessible through public reverse proxies. Do not expose any HMAC secret to Android, browser clients, telemetry or logs.
- The API boundary does not by itself mean Rust runtime orchestration is deployed; live market data, signer, wallet access and real transactions remain out of scope.

## Turnkey signing credentials (audit §6 F5)
- The Turnkey API private key lives in the API container because the Devnet
  runners sign through it. That exposure is only justified while a Devnet
  signing path is enabled; the API logs a warning at startup when the
  private key is configured but no Devnet runner can sign with it. Remove
  `TURNKEY_API_PRIVATE_KEY` from the container when Devnet signing is not
  in use.
- Runtime API credentials must belong to a non-root service user in the
  dedicated Turnkey sub-organization, with sign-only permission on the
  Devnet key. Never put parent-organization or key-export credentials in
  the container; the signer refuses to run when the parent and sub
  organization IDs are equal.
- The PAPER account and the Devnet account are separate Turnkey accounts;
  never reuse one for the other. PAPER quotes use a dedicated PAPER-only
  taker pubkey (`PUMPPILOT_PAPER_TAKER_PUBKEY`), never the Turnkey wallet
  pubkey; quote requests fail closed when the two are equal.
- Rotate the Turnkey API key immediately if it is ever pasted into chat, a
  log, or the repository. Rotation is a credential replacement in the VPS
  secret manager / process environment, never a code change.

## Database URL (audit §6 F7)
- Services use the Compose PostgreSQL service by default. The runtime
  rejects a `DATABASE_URL` that points at any other host unless
  `PUMPPILOT_ALLOW_REMOTE_DATABASE=true` is set explicitly (research only).
  The deploy script additionally requires the URL to target the Compose
  Postgres service at port 5432. Never point production at an external
  database.

## API bind address (audit §6 F8)
- A bare `python -m collector.api` run binds `127.0.0.1` by default. Inside
  Docker Compose the API binds `0.0.0.0` so the paper-runtime and localnet
  containers can reach it over the Docker network; host exposure stays
  loopback-only through the `127.0.0.1` port mapping. The API logs a warning
  whenever it binds all interfaces.
