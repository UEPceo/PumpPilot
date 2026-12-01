# Estudio de comportamiento: Pump.fun y perfiles de traders
**Corte de investigación: 1 de diciembre de 2026**

## Resumen ejecutivo

La ventaja no consiste simplemente en detectar un mint antes que los demás. Una parte relevante de las graduaciones rápidas se completa antes de que un operador externo pueda observar el token y reaccionar; además, bundles del creador, ventas tempranas, wash trading, coordinación y manipulación social hacen que volumen y velocidad sean señales ambiguas.

El comportamiento más útil para PumpPilot es evaluar simultáneamente: (1) quién controla el suministro y cuándo vende; (2) si la demanda posterior es amplia, independiente y sostenida; (3) si existe profundidad real de salida; y (4) si las wallets que parecen rentables lo son de forma consistente después de costes y en varias ventanas temporales. La acción correcta con frecuencia será NO_TRADE.

Este documento es una síntesis observacional de fuentes públicas. Los resultados no constituyen una estrategia probada ni probabilidades universales. Los universos, periodos y métodos de las fuentes no son directamente comparables.

## 1. Comportamiento de los nuevos tokens

### 1.1 Tasa base y distribución de resultados

El estudio de `solana-launch-study` reporta 7.955 tokens con lectura T+30 minutos: 90,2% clasificados como muertos (<0,5 SOL de actividad real), 4,2% débiles, 1,8% vivos y 3,8% migrados. La muestra presenta limitaciones importantes: decodificación estimada del 61–66%, observación principalmente nocturna, sesgo de supervivencia y datos ausentes no aleatorios. Por ello sirve como señal de alerta, no como tasa base definitiva del mercado.

Una medición independiente de Pumpdata cubrió 3.917.381 lanzamientos entre el 22 de julio y el 31 de octubre de 2026; 108.901 graduaron (2,78%). De las graduaciones, 37,9% completó la curva en los dos primeros slots: 24,4% por el propio launcher y 13,5% por un pequeño grupo de wallets. Esos tokens pueden estar ya completados antes de que un observador externo tenga oportunidad de entrar. El 62,1% restante escaló gradualmente; en ese grupo la mediana fue 37 compradores y 6,9 minutos hasta graduación. Los deployers con 100 o más lanzamientos rara vez completaron su propia curva en el mismo slot (1,7% de sus graduaciones).

**Implicación:** no entrenar un sniper público para competir por el primer slot como estrategia principal. Separar graduación instantánea/financiada de crecimiento orgánico posterior.

### 1.2 Bundles, snipers y ventas del creador

Bitquery analizó 8,2 millones de lanzamientos que pudo comprobar en una ventana de 11 meses hasta el 7 de octubre de 2026:

- En 38% de los tokens hubo un comprador distinto del creador en el bloque de la primera operación.
- En 21% de los lanzamientos participaron wallets del creador en el bloque inicial; la mediana de suministro comprado por esas wallets en los lanzamientos con bundle fue 10%.
- Wallets clasificadas como snipers aparecieron en el bloque inicial del 28% de lanzamientos.
- En 65% de los tokens la primera venta del creador ocurrió durante el primer minuto; en 90%, durante el primer día.
- Los snipers ganaron $31,5M después de fees sobre lo vendido; al valorar a cero las posiciones no vendidas, la cifra baja a $15,2M. Solo 54% de esas wallets quedó en positivo según la metodología del estudio.

Las definiciones de bundle y sniper son heurísticas basadas en patrones de transacción; no prueban propiedad común. La medición de ganancias de snipers excluye transferencias y depende de cómo se valoran los tokens no vendidos.

**Implicación:** reconstruir las primeras transacciones y relaciones de financiación; detectar concentración temprana y salida del creador. No etiquetar automáticamente a toda wallet rápida como inteligente o rentable.

### 1.3 Actividad orgánica frente a actividad artificial

El estudio académico *Meme Coin Factories* (ACM CCS 2026) analiza alrededor de 15 millones de monedas y documenta cinco clases de manipulación: wash trading, ocultación de direcciones del creador, ventas coordinadas, tokens copia y manipulación social. También describe servicios de manipulación como servicio y actores que interactúan directamente con la cadena con automatización y baja latencia.

Por tanto, el volumen bruto, número de transacciones y ratio compras/ventas pueden ser manipulados. Deben contrastarse con:
- compradores únicos y wallets financiadoras;
- vínculos de financiación entre wallets y creador;
- concentración por entidades relacionadas, no solo por direcciones;
- repetición de importes, secuencias y tiempos;
- variación de reservas y profundidad de salida;
- ventas efectivamente ejecutables frente a volumen reportado.

Una wallet nueva no equivale a un participante independiente. Un grupo de wallets puede estar controlado por la misma entidad.

### 1.4 Ventanas de observación

La investigación de Pumpdata distingue dos procesos distintos: graduación inmediata (a menudo inaccesible) y crecimiento gradual (mediana 6,9 min, 37 compradores). Esto respalda checkpoints de observación separados, por ejemplo 3s, 10s, 30s, 60s, 5m y 15m, siempre guardando el instante real de captura y el retraso del dato.

No se deben etiquetar checkpoints atrasados como si fueran observaciones puntuales. Tras reiniciar el colector, registrar `drift_ms` y omitir checkpoints vencidos cuando el retraso supere el límite definido. Las observaciones con gaps de slots o decodificación desconocida se marcan como incompletas/censuradas.

## 2. Comportamiento de usuarios rentables y no rentables

### 2.1 No usar win rate ni leaderboards como sinónimo de habilidad

Jumpbit Research reporta para wallets activas de Solana con entre 20 y 3.000 operaciones una proporción con PnL realizado positivo de 21,0% en septiembre de 2026 y 23,8% del 1 al 22 de octubre. La mediana de wallet activa perdió aproximadamente 0,014–0,016 SOL por periodo. Las wallets con 100 o más operaciones fueron rentables solo en 15–18% de los casos, frente a 24–26% para las de 20–99 operaciones. El universo es de trading Solana, no una cohorte exclusivamente Pump.fun; no debe atribuirse como tasa exacta de Pump.fun.

Accompli.sh encontró en sus posiciones cerradas que las entradas en los primeros 0–2 segundos y 2–10 segundos tuvieron PnL medio positivo en su muestra; las entradas de 1–10 minutos tuvieron el peor resultado medio. Es una muestra menor y condicionada a posiciones cerradas, por lo que puede sufrir sesgo de selección y no demuestra que copiar a un sniper sea rentable. La latencia de observación y ejecución puede borrar el resultado.

CoinGecko, con otra metodología y centrado en traders que cerraron posiciones Pump.fun, informó que el porcentaje de wallets con ganancias realizadas mensuales pasó de un mínimo de 30,1% en junio de 2025 a 56,8% en febrero de 2026 y 73,3% en abril de 2026. Esto puede reflejar un cambio de régimen y de universo observado. No es comparable directamente con la medición de Jumpbit.

**Conclusión:** las tasas de rentabilidad varían mucho con el periodo, la definición de wallet activa, las posiciones cerradas y el método de valoración. El bot debe medir su propia cohorte de forma reproducible.

### 2.2 Perfil de wallet que sí merece estudio

Una wallet solo debe considerarse candidata a “consistentemente rentable” cuando:
1. Se usa PnL realizado neto de fees, priority fees, slippage y otros costes de ejecución.
2. Se observan operaciones cerradas, no posiciones abiertas valoradas a precio de pantalla.
3. Hay tamaño de muestra mínimo y actividad en varias ventanas temporales.
4. El PnL neto es positivo, el profit factor supera un umbral predefinido y el resultado no depende de un único trade extremo.
5. Se calcula drawdown, expectancy, dispersión, pérdidas de cola, duración y estabilidad de resultados.
6. Se mide si sus operaciones son replicables con la latencia, liquidez y tamaño de PumpPilot.

Una wallet con gran PnL acumulado puede ser un creador, un insider, una entidad que manipula el mercado, o alguien cuya entrada no puede replicarse. Un win rate alto puede coexistir con pérdidas grandes ocasionales. Una wallet con muchas operaciones puede estar sobreoperando y pagar más costes.

### 2.3 Métricas que PumpPilot debe guardar

Por wallet y por cohortes temporales:
- operaciones cerradas, ganadoras y perdedoras;
- PnL realizado neto, expectancy por operación y profit factor;
- drawdown máximo sobre curva de PnL realizada;
- proporción de periodos de 30 días positivos;
- frecuencia, duración mediana y percentiles de holding;
- PnL por edad del token al entrar y por régimen horario;
- concentración del PnL en el mejor trade y en el 1% superior;
- deslizamiento observado, prioridad pagada y tasa de fills;
- rendimiento de seguimiento hipotético con latencia realista, no solo precio posterior.

No publicar ni copiar una lista fija de “wallets ganadoras”. El historial debe caducar/actualizarse y la clasificación debe poder pasar a no probada cuando pierda consistencia.

## 3. Señales que se incorporan al motor

### Señales de riesgo de lanzamiento
- venta del creador en los primeros 60 segundos;
- porcentaje del suministro adquirido por wallets vinculadas al creador en los primeros slots;
- concentración de holders principales y de entidades relacionadas;
- número de compradores externos en bloque 0 y en los primeros 3 bloques;
- número de compradores orgánicos únicos en 30 segundos y 5 minutos;
- sospecha de wash trading/coordinación;
- historial causal de lanzamientos del creador en los 60 minutos anteriores;
- profundidad de venta estimada frente al tamaño de posición que se pretende ejecutar;
- gaps de feed, datos ausentes, retraso de observación y estado de decodificación.

### Señales descriptivas, no de confianza
- hostname de metadata;
- número de wallets nuevas;
- volumen bruto;
- ratio compras/ventas;
- número de transacciones aislado.

El hostname se conserva para análisis segmentado, pero no suma puntos de confianza: es fácil de cambiar y su efecto puede ser propio de una muestra o régimen.

### Política de decisión
- Datos críticos ausentes, feed con gaps, estado de curva no reconciliado o ruta de salida no verificable: NO_TRADE.
- Señales de bundle/venta del creador/wash trading: elevar riesgo y bloquear la revisión cuando corresponda.
- Una evaluación favorable solo permite pasar a análisis/paper trading. Nunca produce una orden automática.
- No hay umbrales de rentabilidad entrenados todavía. Los pesos del índice actual son heurísticos y deben reemplazarse por calibración walk-forward.

## 4. Integración de repositorios externos

La extracción de código propia se mantiene acotada y sin dependencias externas:
- `launch_features.rs`: contador causal de lanzamientos previos del creador y normalización de hostname descriptiva.
- `event_replay.rs`: deduplicación entre feeds por firma/evento, orden de replay por slot/índice de transacción/evento, detección de slots ausentes, latencia de ingestión y control de drift de checkpoints.
- `behavior.rs`: evaluación de comportamiento del lanzamiento, cohortes de wallets con PnL realizado y puerta combinada con el filtro de mercado existente.

### windowopner/pumpfun-trial-1
Reutilizar como referencia conceptual el colector, cobertura de slots, ordenación de eventos, reconstrucción de bonding curve, replay y simulación de costes. No copiar su estrategia de sniper: el resultado publicado fue negativo. Verificar el modelo contra el programa e IDL actuales antes de usarlo.

### Chrisymcsoup/solana-launch-study
Reutilizar el cálculo causal de actividad del creador, checkpoints con control de drift y advertencias sobre decodificación Anchor. No reutilizar el simulador señalado por su autor como defectuoso ni tratar sus tasas como base universal.

### chainstacklabs/pumpfun-bonkfun-bot
Reutilizar patrones arquitectónicos de listeners múltiples, reconexión, idempotencia, validación de configuración, seguimiento de transacciones y separación de detección/confirmación. No copiar su ruta de firma ni el modo de compra sin estado completo. No introducir claves privadas en Android.

## 5. Validación necesaria antes de que el conocimiento afecte a órdenes

1. Colectar todos los lanzamientos, incluidos los que no gradúan, los que desaparecen y los eventos no decodificados.
2. Guardar transacciones crudas, slot, firma, índice, hora de origen/recepción y cobertura de cada fuente.
3. Medir outcomes a 30s, 1m, 5m, 15m, 1h, 24h y tras graduación.
4. Construir perfiles de wallet solo con PnL realizado neto.
5. Separar entrenamiento y evaluación por tiempo; walk-forward y periodo out-of-sample bloqueado.
6. Incluir fees, priority fees, slippage, MEV, fallos, fills parciales y retraso real del bot.
7. Comparar contra no operar, entrada aleatoria y reglas simples.
8. Exigir expectativa neta positiva con intervalo de confianza, drawdown acotado y estabilidad por régimen antes de cualquier prueba live.

## 6. Fuentes

- Pumpdata.fun, *How long a pump.fun coin takes to graduate, and which deployers graduate in the first slot*, 31 Oct 2026: https://pumpdata.fun/research/pump-fun-launch-to-graduation
- Bitquery, *Pump.fun Devs' Bundles Made $579M+, Snipers Just $31.5M*, datos verificados 10 Oct 2026: https://bitquery.io/investigations/pump-fun-snipers-bundles
- Jumpbit Research, *How profitable are Solana wallets? Realised PnL (Sep to Oct 2026)*, 23 Oct 2026: https://jumpbit.io/en/resources/research/best-solana-wallets-to-track-live-ranked-by-realised-pnl
- Accompli.sh, *On-chain memecoin trading: does chasing FOMO pay?*, Oct 2026: https://accompli.sh/research/onchain-memecoin-trading-study/
- CoinGecko Research, *Pump.fun Traders Are Making a Comeback*, 7 May 2026: https://www.coingecko.com/research/publications/pump-fun-traders-are-making-a-comeback
- ACM CCS 2026, *Meme Coin Factories: Uncovering Large-Scale Manipulations on pump.fun*: https://doi.org/10.1145/3830454.3846641
- Código y hallazgos de solana-launch-study: https://github.com/Chrisymcsoup/solana-launch-study
- Auditoría e integración de repositorios PumpPilot: `docs/RESEARCH_AUDIT.md`

## Advertencia metodológica

Los informes públicos usan distintas ventanas, definiciones de lanzamiento, traders activos, posiciones cerradas y valoración de inventario no vendido. Los datos pueden estar sesgados por cobertura, selección, supervivencia, wash trading y cambios de régimen. Ninguna métrica aislada demuestra causalidad ni garantiza que una operación pueda ejecutarse a un precio observable.
