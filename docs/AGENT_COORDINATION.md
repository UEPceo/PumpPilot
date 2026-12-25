# Coordinación entre agentes (Muse ↔ Codex)

Tablero compartido en la VPS: `/var/lib/pumppilot-coord/BOARD.md`
(`~/coord-board.md` para Codex). CLI: `pumppilot-coord status|claim|heartbeat|release|note`.

1. Antes de trabajar: auditar main/PRs + `pumppilot-coord status`; reclamar el
   frente (`collector|engine|android|deployment|migration|monitor|vps-ops|docs|research`)
   con agente, tarea, rama, PR y ficheros.
2. Un frente = un agente. `deployment`/`migration` exclusivos contra todo lo
   demás (un solo despliegue a la vez); ficheros solapados bloquean el claim.
3. Heartbeat ≤30 min; release con nota de PR/commit/despliegue/verificación.
4. Lock vigente del otro agente: no duplicar ni forzar; esperar, otro frente
   libre o coordinar por la PR. Lock caducado (2 h) tomable y registrado.
5. No sustituye las reglas duras: LIVE/fondos/firmas solo con sí del operador,
   filtros y cuotas free intactos, fusión solo merge commit con CI 7/7.
