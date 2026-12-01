# Auditoría externa e integración selectiva (2026-12-01)

## Decisión ejecutiva

No se ha encontrado evidencia independiente y reproducible de rentabilidad sostenida en ninguno de los tres proyectos. No importar estrategias ni habilitar trading real. Se incorporan patrones de medición, calidad de datos y causalidad; Chainstack se usa como referencia de diseño, no como dependencia.

## 1. windowopner/pumpfun-trial-1

Repositorio: https://github.com/windowopner/pumpfun-trial-1 (MIT).

Aprovechar: collector Pump con IDL oficial; registro de rangos de slots cubiertos; filtrado de firmas fantasma; heartbeat y reconexión por silencio; reconstrucción del orden intr-slot mediante reservas pre/post; aritmética entera en lamports/unidades base; fixtures reales; replay causal con latencia, landing slot, slippage, fees, rent y fallos de fill; baseline aleatoria y separación temporal tune/test.

No copiar como verdad: el modelo debe contrastarse con el programa e IDL actuales. El propio repo reconoce limitaciones al modelar salida tras graduación. Su estrategia launch_sniper pierde 97,31 SOL en la muestra publicada, con profit factor 0,30 y win rate 4,1%. Son unas 22 horas de datos, no evidencia de rentabilidad futura.

Aplicación: prioridad máxima a contrato de eventos con slot/firma/índice, cobertura por slot, dedupe, replay determinista y simulación realista. No integrar Python ni Streamlit.

## 2. Chrisymcsoup/solana-launch-study

Repositorio: https://github.com/Chrisymcsoup/solana-launch-study (MIT).

Aprovechar: historial de lanzamientos por creador calculado estrictamente con información anterior al lanzamiento; hostname de metadata como variable categórica no confiable; resultados a horizontes definidos; medición del drift real de checkpoints. Separar predicción de graduación de rentabilidad neta.

Riesgos documentados por el autor: decodificar Anchor sin validar discriminator puede falsear el tipo de evento; descartar reservas virtuales cero puede excluir migraciones; contar lanzamientos futuros introduce look-ahead bias; backfills pueden etiquetar lecturas tardías como puntuales; el simulador de dos snapshots declara un bug conocido en FINDINGS.md. No reutilizar ese simulador.

Aplicación: se añade launch_features.rs con contador causal de lanzamientos previos, deduplicado por firma y excluyendo eventos simultáneos/futuros, más normalización del host. Son atributos descriptivos, no señales de compra. El propio FINDINGS.md informa una tasa de decodificación de solo 61–66%, con sospecha de CreateV2 no resuelto; por tanto la muestra puede no representar todo el mercado. También señala que el efecto depende de la sesión horaria, hay sesgo de supervivencia y el host de metadata es una señal adversarial fácil de cambiar. Las métricas publicadas (8.587 launches, 90,2% dead-on-arrival, 3,8% migrados; 48 combinaciones de salida negativas) proceden de una muestra observacional y potencialmente sesgada.

## 3. chainstacklabs/pumpfun-bonkfun-bot

Repositorio: https://github.com/chainstacklabs/pumpfun-bonkfun-bot (Apache-2.0 según metadatos GitHub consultados).

Aprovechar como referencia: abstracción de listeners Geyser/logs/blocks/shreds; comparar feeds en paralelo; separar detección pre-ejecución de confirmación on-chain; validar combinaciones plataforma/listener al arrancar; timeouts y reintentos acotados; cancelación ordenada; recuperación de posiciones tras reinicio; run-lock e idempotencia; PnL derivado de transacciones confirmadas; regresiones para layouts, PDAs, firmas, estados de transacción y salidas.

No importar: es Python y contiene ruta de firma con clave privada; no encaja con motor Rust + Android ni custodia cero. El README advierte que no es producción. Shreds puede omitir lanzamientos enrutados. No adoptar extreme_fast_mode: comprar sin precio/estado de curva contradice los gates de riesgo. TP/SL no garantizan salida si no hay liquidez o la transacción falla. Verificar contrato, límites, disponibilidad y coste de cualquier proveedor.

## Diseño objetivo derivado

1. Feed layer: adaptadores Geyser/logs/blocks, al menos dos fuentes independientes, timestamps origen/recepción, slot, firma, índice, heartbeat, dedupe y detector de gaps. Evento obsoleto o gap no resuelto => NO_TRADE.
2. Decoder: IDL versionada, discriminator obligatorio, validación de tamaños/cuentas/program IDs; evento desconocido a cuarentena; fixtures por versión y fuzz tests.
3. Market state: reservas enteras en unidades nativas; no floats en cotización. Reordenar por evidencia de estado/reservas; si el encadenamiento es ambiguo, no simular ni operar.
4. Research/replay: sin look-ahead; separar observación y aterrizaje; fills parciales/fallidos, slippage, prioridad, fees, rent, MEV y salida post-migración. Datos incompletos => muestra censurada.
5. Features: historial causal del creador, host de metadata, compradores únicos, concentración de holders relacionados, compras del creador, profundidad de venta y aceleración de volumen. Cada feature con observed_at, fuente y missingness.
6. Evaluación: baseline aleatoria, walk-forward temporal, out-of-sample bloqueado, sensibilidad a costes/latencia/tamaño, profit factor, expectancy, max drawdown, tail loss y porcentaje de fills simulables. No optimizar solo win rate.
7. Ejecución: deshabilitada. Más adelante, proceso servidor persistente, transacciones idempotentes, wallet externa con firma aislada, límites server-side, circuit breaker y kill switch. Nunca clave privada dentro del APK.

## Criterios para futura prueba live

Muestra y periodo definidos antes del test; expectativa neta positiva out-of-sample después de todos los costes con intervalos de confianza; estabilidad en regímenes, tamaños y proveedores; fill model validado con transacciones reales; auditoría de seguridad independiente, límites server-side, kill switch probado y aprobación explícita. Hasta entonces, paper trading.

## Fuentes y límites

Se inspeccionaron README, documentación de diseño/protocolo y código principal disponible. No se ejecutaron localmente todas las suites ni se verificaron los resultados en cadena. Las métricas se atribuyen a los autores.

- https://github.com/windowopner/pumpfun-trial-1
- https://github.com/Chrisymcsoup/solana-launch-study
- https://github.com/chainstacklabs/pumpfun-bonkfun-bot


## CI corrections (1 Dec 2026)
- Corrected the Rust module declarations that previously contained literal escape characters.
- Android WebSocket test fixtures now use an anonymous concrete subclass of `WebSocketListener`.
- The branch inherits the pinned Android SDK package setup from the foundation PR.

- The research branch was reconciled with the updated Android foundation branch before this validation run.
