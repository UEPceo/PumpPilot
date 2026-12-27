# PumpPilot — instrucciones para agentes

- Coordinación Muse↔Codex: ver `docs/AGENT_COORDINATION.md`. Reclama tu
  frente con `pumppilot-coord claim` antes de editar/desplegar y libéralo al
  verificar. Un solo despliegue a la vez.
- Audita main/PRs antes de trabajar; basa el trabajo en el HEAD vigente.
- Fusión solo con merge commit y CI 7/7. PR protegidas sin tocar sin orden
  del operador: #698 #690 #501 #499 #496 #490 #414.
- Nunca sin sí explícito del operador: LIVE, firmas, fondos, bajar umbrales
  (organic ≥8, unique ≥20), subir cuotas free, pausar/kill switch.
- Secretos nunca en chat ni repo; no leer `deployment/.env`.
