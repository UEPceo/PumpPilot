# VPS Runtime Migration — plan ejecutable

## Objetivo

Trasladar la responsabilidad de runtime continuo desde Android/backend heredado a un daemon Rust autónomo en Linux. Android pasa a ser cliente de control. Mantener el core Rust compartido y evitar duplicar lógica de estrategia.

## Inventario verificado

- `engine/src/bin/paper_runtime_daemon.rs` ya existe.
- `engine/Dockerfile.paper-runtime` ya compila `paper_runtime_daemon`.
- El daemon actual es paper-only, restaura PaperBook y learner history desde una API interna y solicita market context/OHLCV a esa API. No recibe aún el stream Pump.fun/PumpSwap completo y no ejecuta quotes ni órdenes.
- El runtime Android M2c incluye feed de solo lectura, decoder Pump/PumpSwap, quorum y backfill acotado, pero no es un daemon Linux ni alimenta aún el core de estrategia end-to-end.
- Por tanto, no se debe declarar terminada la migración solo porque exista un Dockerfile o binario.

## Secuencia de implementación

### V0 — empaquetado y operación VPS
- Crear configuración tipada con validación estricta; no imprimir secretos.
- Añadir health/readiness diferenciados, métricas estructuradas y shutdown limpio.
- Ejecutar con usuario no privilegiado, systemd o Docker, restart policy y volúmenes persistentes.
- Health/readiness solo verde tras recuperar storage y estado de riesgo.
- Pruebas de restart, pérdida de red, reloj incorrecto, disco lleno y storage corrupto.

### V1 — ingestión real
- Extraer decoder y fixtures compartidos de Kotlin/Rust.
- Conectar WebSocket logs y HTTP getTransaction de dos RPC independientes.
- Backfill paginado y durable con cursor monotónico, deduplicación por signature y quorum.
- Persistir evento crudo y evento normalizado; nunca fabricar eventos de websocket a partir de backfill.
- Medir event-to-ingest lag, gaps, reorgs, provider disagreement y cobertura.

### V2 — features tempranas
- Calcular velocidad de holders, compradores/vendedores únicos, flujo neto, concentración, creator/dev sells, bundle/sniper clusters, migración de liquidez y salud de pools.
- Cada feature tendrá definición, ventana, freshness, source provenance y confidence.
- Separar detección temprana de autorización para operar. Datos ausentes no se sustituyen por cero.

### V3 — validación estadística
- Construir dataset histórico de launches incluyendo tokens fallidos, no graduados, rug pulls y mercados no vendibles.
- Walk-forward temporal con ventanas train/validation/test estrictas y embargo donde corresponda.
- Registrar costes por escenario: DEX/protocol, priority fee, Jito tip, slippage, impacto, fallos y fills parciales.
- Publicar expectancy neta, PF, Sharpe/Sortino, max DD, win rate, n trades, MAE/MFE y breakdown por edad/estrategia/régimen.
- Mantener un baseline simple y comparar el tier temprano. No seleccionar parámetros por el test final.

### V4 — paper live
- Simular orden desde el timestamp de decisión, no desde el precio posterior.
- Incorporar latencia real medida, profundidad, quote freshness, impacto y probabilidad de fill.
- Implementar partial exits, trailing por volatilidad/volumen, time exits y circuit breakers.
- Reconciliar cada posición y cada fill con ledger durable y soportar reinicio sin duplicar operaciones.

### V5 — Android control plane
- API autenticada y con autorización por dispositivo/usuario.
- Estado, métricas, alertas, pause/resume paper, config versionada y kill switch.
- El móvil no envía claves de RPC privadas ni firma transacciones de mercado.
- Acciones críticas auditadas, protegidas contra replay y confirmadas en UI.

### V6 — LIVE (bloqueado)
- Quote ejecutable verificada, wallet signer/policy separado, simulación de transacción, límites de gasto, priority fees dinámicos y Jito solo si el beneficio medido supera coste/riesgo.
- Compra, venta, confirmación y reconciliación on-chain probadas.
- Capital mínimo, límites diarios, kill switch y activación manual por sesión.
- Sin evidencia neta robusta: permanecer paper.

## Criterios de salida de validación

No basta un número mínimo de trades aislado. Requerir estabilidad por ventanas temporales, regímenes y cohorts, intervalo de confianza de expectancy neta, drawdown dentro del límite predefinido, ausencia de dependencia de pocas wallets/outliers y costes realistas. Congelar dataset de test antes de ajustar estrategia.

## Seguridad y operación

- Ninguna seed phrase, private key o Turnkey API key privada en repo, APK, logs o variables de build.
- Secret manager del VPS; rotación y mínimo privilegio.
- Separar RPC read-only de wallet execution.
- Fail closed ante feed stale, quorum perdido, datos críticos desconocidos, storage inconsistente, clock drift o reconciliación fallida.
- El proceso de despliegue no habilita LIVE.
