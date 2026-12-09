# Informes de trabajo — PumpPilot

Informes y auditorías de trabajo elaborados durante el desarrollo de PumpPilot
(diciembre de 2026). Se guardan aquí como constancia, no como documentación
operativa: **no son runbooks**. El estado en vivo (VPS, base de datos, salud de
proveedores, PRs y HEAD de `main`) ha avanzado desde la fecha de cada informe;
verifica el estado real antes de actuar sobre lo que en ellos se afirma.

No contienen secretos, claves, tokens ni URLs con credenciales. Las menciones
a proveedores (p. ej. Chainstack) son solo nombres de proveedor; ninguna URL
con credencial aparece en estos ficheros.

## Índice

| Informe | Fecha | Qué cubre | Estado |
|---|---|---|---|
| [pumppilot-investigacion.md](pumppilot-investigacion.md) | 8 dic 2026 | Investigación inicial completa del repo (HEAD `768ddc8`): arquitectura, estado por módulo, issues/PRs abiertos, accesos necesarios. | Parcialmente superado: los PR #308 y #335 se fusionaron el 8 dic, el #350 (fix nº 1) el 9 dic; el #337 sigue abierto en borrador. |
| [pumppilot-collector-audit-2026-12-08.md](pumppilot-collector-audit-2026-12-08.md) | 8 dic 2026 | Auditoría (solo lectura) de la cadena de aprendizaje adaptativo del lado del collector (HEAD `2c2ef34`): por qué `paper_fills` / `paper_edge_outcomes` / `paper_trade_scores` estaban a 0. | Válido como auditoría de código a ese HEAD. Su atribución del fallo de refresh al learner quedó corregida después: el refresh del learner nunca falló; lo que fallaba era la lectura de calibración runtime (ver fix en el PR #348). |
| [pumppilot-adaptive-audit-2026-12-08.md](pumppilot-adaptive-audit-2026-12-08.md) | 8 dic 2026 | Auditoría (solo lectura) de la cadena de aprendizaje adaptativo del lado Rust (HEAD `2c2ef34`): gates, cold-start, código muerto, calibración. | Válido como auditoría de código a ese HEAD. |
| [pumppilot-p0-paper-loop-plan.md](pumppilot-p0-paper-loop-plan.md) | 8 dic 2026 | Plan de ejecución P0: cerrar el loop PAPER real end-to-end (base `e326f0c`, HEAD `768ddc8`). | Pasos 0 y 1 completados el 9 dic 2026 (ver inventario). El resto sigue el orden del plan. |
| [pumppilot-p0-paso0-paso1-inventario.md](pumppilot-p0-paso0-paso1-inventario.md) | 9 dic 2026 | Reconciliación del plan P0 con HEAD `a4a695b` e inventario de StrategyInput por campo; hallazgo estructural: `api.py` no emitía quorum ni costes en `execution_data`. | Su fix nº 1 se implementó en el PR #350 y se fusionó el 9 dic 2026 (`7764cb0`). Su fix nº 2 se implementó en el PR #349 y se fusionó el 9 dic 2026 (`1e2c8c19`); la economía PumpSwap y el desbloqueo del worker localnet siguieron en los PR #360 y #361, fusionados el 9 dic 2026. |
| [pumppilot-p0-fix345-diagnostico.md](pumppilot-p0-fix345-diagnostico.md) | 9 dic 2026 | Diagnóstico de los fixes P0 nº 3 (frescura), nº 4 (OHLCV) y nº 5 (`token_control`) (HEAD `a4a695b`). | El diagnóstico del nº 5 se expuso como PR #351, fusionado vía #363 el 9 dic 2026 (`06d8e76c`). Los fixes nº 3 y nº 4 se implementaron después en los PR #358 y #359, y el gate de rugpull del nº 5 en el PR #357, todos fusionados el 9 dic 2026. |
