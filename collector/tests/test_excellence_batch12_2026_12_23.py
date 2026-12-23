# Batch 12: ticket queue, provider views, demand shadow.
import unittest
from pathlib import Path

from collector import worker
from collector.demand_shadow import shadow_floors
from collector.rpc_rate_limit import _GLOBAL_CLAIM_SQL, _ticket_priority_rank

ROOT = Path(__file__).resolve().parents[1]


class Batch12Tests(unittest.TestCase):
    def test_shadow_floors_never_authorize(self):
        result = shadow_floors(7, 19)
        self.assertFalse(result["shadow_authorizes"])
        self.assertFalse(result["live_gate_pass"])
        self.assertTrue(result["floors"]["o7_u18"])
        self.assertFalse(result["floors"]["o8_u20"])
        self.assertEqual(result["deficit_organic"], 1)
        self.assertEqual(result["deficit_unique"], 1)
        unknown = shadow_floors(None, 25)
        self.assertIsNone(unknown["live_gate_pass"])
        self.assertIsNone(unknown["deficit_organic"])

    def test_ticket_priority_and_aging_sql(self):
        self.assertEqual(_ticket_priority_rank("decode", "hot_activity_decode"), 0)
        self.assertEqual(_ticket_priority_rank("evidence", "quote"), 0)
        self.assertEqual(_ticket_priority_rank("decode", "decode"), 1)
        self.assertEqual(_ticket_priority_rank("background", "fees"), 2)
        self.assertIn("rpc_slot_tickets", _GLOBAL_CLAIM_SQL)
        self.assertIn("FLOOR(EXTRACT(EPOCH", _GLOBAL_CLAIM_SQL)
        self.assertIn("120 seconds", _GLOBAL_CLAIM_SQL)

    def test_deficit_sticky_focus(self):
        # (7,7) one perishable buyer from organic bar holds focus.
        self.assertEqual(
            worker.hot_demand_focus_index([(7, 7), (1, 5)], 1), 0)
        self.assertEqual(
            worker.hot_demand_focus_index([(5, 14), (1, 5)], 1), 0)
        # Gate-met never holds.
        self.assertEqual(
            worker.hot_demand_focus_index([(8, 20), (1, 5)], 1), 1)

    def test_yield_rank(self):
        self.assertEqual(worker.hot_decode_yield_rank(("bought", True)), 0)
        self.assertEqual(worker.hot_decode_yield_rank(None), 1)
        self.assertEqual(worker.hot_decode_yield_rank(("bought", False)), 2)
        self.assertEqual(worker.hot_decode_yield_rank(("sold", True)), 3)

    def test_migration_153_tables_and_shadow_check(self):
        sql = (ROOT / "migrations" / "153_batch12_ticket_views_shadow.sql").read_text()
        for table in ("rpc_slot_tickets", "collector_provider_decode_views",
                      "collector_signature_decode_leases",
                      "collector_event_balance_delta_views",
                      "demand_shadow_snapshots"):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table}", sql)
        self.assertIn("CHECK (shadow_authorizes = FALSE)", sql)
        self.assertIn(
            "PRIMARY KEY (signature, event_index, program_id, provider_id)",
            sql)

    def test_worker_writes_views_lease_and_shadow(self):
        source = (ROOT / "worker.py").read_text()
        self.assertIn("collector_event_balance_delta_views", source)
        self.assertIn("acquire_signature_decode_lease", source)
        self.assertIn("persist_provider_decode_view", source)
        self.assertIn("record_demand_shadow_snapshots", source)
        self.assertIn("hot_decode_yield_rank(known.get", source)


if __name__ == "__main__":
    unittest.main()
