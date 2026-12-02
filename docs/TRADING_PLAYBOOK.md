# Playbook de análisis

Criterios técnicos para validar, no señales infalibles. Tokens nuevos tienen datos incompletos y manipulables.

## Due diligence Solana / Pump.fun
Validar mint, firma/slot, programa/curva y metadatos contra fuentes independientes. Comprobar mint/freeze authority on-chain y slot de lectura. Medir reservas y profundidad ejecutable, no solo market cap ni SOL virtual de bonding curve. Analizar top holders, wallets relacionadas, bundling y concentración cuando la atribución sea fiable. Estudiar historial del creador sin etiquetar como rug sin evidencia. Verificar ruta de venta, simulación, impacto, fees y posibilidad de salida; compras no prueban sellability. Tratar URI externa como no confiable: límites de tamaño/tiempo, sin ejecutar contenido ni permitir SSRF.

## Patrones e indicadores
Tendencia: máximos/mínimos crecientes o decrecientes. Rango: falta de ruptura confirmada. Ruptura: exigir cierre, volumen y liquidez; no perseguir una mecha. Pullback: retesteo, estructura, volumen decreciente e invalidación explícita. EMA aporta contexto; RSI puede permanecer extremo en tendencia y no opera aislado. Comparar volumen en ventanas equivalentes y detectar concentración anómala. En microcaps los indicadores son ruidosos y manipulables.

## Riesgo
Dimensionar por pérdida potencial hasta stop, incluyendo slippage, fees, priority fees y riesgo de no ejecución. Límites independientes: operación, exposición, concentración por creador, pérdida diaria, drawdown, posiciones simultáneas y pérdidas consecutivas. No promediar a la baja ni ampliar stops. Al alcanzar límite diario, bloquear entradas y permitir gestión/salida.

## Validación
Backtest point-in-time sin look-ahead; splits cronológicos y walk-forward; incluir tokens muertos para evitar survivorship bias. Modelar fees, slippage, latencia, MEV y fills fallidos. Reportar expectancy, profit factor, drawdown, tasa de ruina, win/loss, MAE/MFE y resultados por régimen. Comparar con baseline y paper prospectivo; no optimizar solo win rate.
