# Batch 13: canonical delta only on A=B equality, revoke on
# dispute, flat shadow floors, measurable empty hot cycles.
import unittest
from pathlib import Path

from collector import worker

ROOT = Path(__file__).resolve().parents[1]


def _view(provider, **over):
    view = {
        "provider_id": provider, "slot": 100, "actor_wallet": "A",
        "mint": "M", "relation": "bought", "token_delta_raw": 500,
        "token_decimals": 6, "quote_mint": "Q",
        "quote_delta_raw": -1000, "quote_decimals": 9,
        "quote_delta_attribution": "x",
        "wallet_lamport_delta_raw": -2000,
        "transaction_fee_lamports": 5000,
        "actor_paid_fee_lamports": 5000, "fee_payer_wallet": "A",
        "direction_consistent": True,
        "quote_direction_consistent": True,
        "balance_status": "complete",
    }
    view.update(over)
    return view


class DeltaAgreementTests(unittest.TestCase):
    def test_single_view_never_agrees(self):
        self.assertFalse(worker.delta_views_agree([_view("a")]))
        self.assertFalse(worker.delta_views_agree([]))
        # Same provider twice is not A=B.
        self.assertFalse(
            worker.delta_views_agree([_view("a"), _view("a")]))

    def test_equal_pair_agrees(self):
        self.assertTrue(
            worker.delta_views_agree([_view("a"), _view("b")]))

    def test_any_field_dispute_breaks_agreement(self):
        for field, value in (
                ("token_delta_raw", 501), ("slot", 101),
                ("fee_payer_wallet", "B"),
                ("balance_status", "quote_delta_missing"),
                ("direction_consistent", False),
                ("quote_delta_raw", None)):
            self.assertFalse(worker.delta_views_agree(
                [_view("a"), _view("b", **{field: value})]), field)

    def test_third_provider_dispute_breaks_agreement(self):
        self.assertFalse(worker.delta_views_agree(
            [_view("a"), _view("b"), _view("c", token_delta_raw=1)]))


class WiringTests(unittest.TestCase):
    def test_canonical_and_flow_gated_and_revoked(self):
        source = (ROOT / "worker.py").read_text()
        self.assertIn("delta_agree = delta_views_agree(views)", source)
        self.assertIn(
            "DELETE FROM collector_event_balance_deltas", source)
        self.assertIn(
            "DELETE FROM collector_capital_flow_events", source)
        self.assertIn(
            'if delta_agree and relation in {"bought", "sold"}:',
            source)
        self.assertIn("delta_view_dispute_revoked", source)
        # View persists before the agreement read.
        self.assertLess(
            source.index("INSERT INTO collector_event_balance_delta_views"),
            source.index("delta_agree = delta_views_agree(views)"))
        # Canonical insert only inside the agree branch.
        self.assertLess(
            source.index("if delta_agree:"),
            source.index("INSERT INTO collector_event_balance_deltas"))

    def test_shadow_flat_floors_and_raw_buys(self):
        source = (ROOT / "worker.py").read_text()
        self.assertIn(')["floors"]', source)
        self.assertIn("buys_m5_raw", source)

    def test_empty_hot_cycle_measurable(self):
        source = (ROOT / "worker.py").read_text()
        for reason in ("no_usable_page", "no_candidates_270s",
                       "all_decoded_or_expired"):
            self.assertIn(reason, source)
        self.assertIn("_record_hot_cycle_empty", source)


if __name__ == "__main__":
    unittest.main()
