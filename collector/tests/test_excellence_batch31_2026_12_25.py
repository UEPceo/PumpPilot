from __future__ import annotations

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_worker = (ROOT / 'collector' / 'worker.py').read_text()
COVERAGE_PAIR_CLAIM_SQL = _worker[_worker.index('COVERAGE_PAIR_CLAIM_SQL'):][:9000]
_slot = (ROOT / 'collector' / 'slot_coverage.py').read_text()
RPC_SELECTION_SQL = _slot[_slot.index('def _selection_sql'):][:7000]

class Batch31Tests(unittest.TestCase):
    def test_coverage_claim_bounded_candidate_pool(self):
        # Production 2026-12-25: the pair-driven claim timed out
        # every cycle; the claim must drive from a bounded pool.
        self.assertIn("cand_pool AS MATERIALIZED", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("LIMIT 32", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("LIMIT 8", COVERAGE_PAIR_CLAIM_SQL)
        # Exact provider join on the unique index, not ANY bitmap.
        self.assertIn("CROSS JOIN unnest($2::text[])", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("r.provider_id=prov.provider_id", COVERAGE_PAIR_CLAIM_SQL)
        # Gates unchanged: pending only, attempts/backoff bounded,
        # proven-impossible exclusion retained (batch 30).
        self.assertIn("decode_attempts < 20", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("KNOWN_NONQUOTABLE_EXISTS_SQL", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("KNOWN_IRRECOVERABLE_SQL", COVERAGE_PAIR_CLAIM_SQL)
        # Hot and near-gate demand still rank first.
        self.assertIn("awaiting_engine_input", COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("unique_buyers_5m,0)>=20", COVERAGE_PAIR_CLAIM_SQL)

    def test_slot_coverage_orders_by_demand_proximity(self):
        self.assertIn("COALESCE(c.unique_buyers_5m,0) DESC",
                      RPC_SELECTION_SQL)
        self.assertLess(
            RPC_SELECTION_SQL.index("COALESCE(c.unique_buyers_5m,0) DESC"),
            RPC_SELECTION_SQL.index("c.preselection_score DESC"))

    def test_final_snapshot_reread_fills_controls(self):
        api = (ROOT / "collector" / "api.py").read_text()
        marker = "Batch 31: a snapshot rescued by this re-read"
        self.assertIn(marker, api)
        tail = api[api.index(marker):api.index(marker) + 2000]
        for field in ("mint_authority_active", "freeze_authority_active",
                      "top10_holder_pct", "holder_gap_reason"):
            self.assertIn(field, tail)

    def test_confidence_sizing_never_claims_edge(self):
        sizing = (ROOT / "engine" / "src" / "sizing_policy.rs").read_text()
        self.assertIn("pub fn confidence_sizing", sizing)
        self.assertIn("capital_multiplier: 0.25 + 0.75 * score", sizing)
        self.assertIn("break_even_gross_move_fraction", sizing)
        daemon = (ROOT / "engine" / "src" / "bin"
                  / "paper_runtime_daemon.rs").read_text()
        self.assertIn("confidence_scaled_risk_fraction", daemon)
        self.assertIn("confidence_score", daemon)


if __name__ == "__main__":
    unittest.main()
