import unittest

from collector.local_pump_roundtrip import validate_local_round_trip_pair
from collector.local_validator_paper import LocalValidatorError


def leg(*, side, input_amount, output_amount, slot, pre_digest, post_digest, tx_digest):
    simulation = {
        "origin": "local_validator_simulation",
        "cluster": "localnet",
        "transaction_digest": tx_digest,
        "simulation_slot": slot,
        "input_amount_raw": input_amount,
        "output_amount_raw": output_amount,
        "pre_state_digest": pre_digest,
        "post_state_digest": "e" * 64,
        "signature_verified": True,
        "simulation_succeeded": True,
        "exact_account_delta_verified": True,
        "signed_transaction_not_broadcast_by_simulator": True,
    }
    return {
        "origin": "local_validator_confirmed_execution",
        "cluster": "localnet",
        "journal_status": "reconciled",
        "signed": True,
        "broadcast": True,
        "transaction_signature": "local-signature-" + side,
        "transaction_digest": tx_digest,
        "payer": "ephemeral-localnet-payer",
        "slot": slot + 1,
        "simulation_slot": slot,
        "input_amount_raw": input_amount,
        "output_amount_raw": output_amount,
        "quote_age_ms": 100,
        "pre_state_digest": pre_digest,
        "post_state_digest": post_digest,
        "simulation_evidence": simulation,
    }


class LocalPumpRoundTripEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.mint = "Mint111111111111111111111111111111111111111"
        self.buy = leg(
            side="buy", input_amount=10_000_000, output_amount=2_500_000,
            slot=100, pre_digest="a" * 64, post_digest="b" * 64,
            tx_digest="c" * 64,
        )
        self.sell = leg(
            side="sell", input_amount=2_500_000, output_amount=11_200_000,
            slot=102, pre_digest="b" * 64, post_digest="d" * 64,
            tx_digest="f" * 64,
        )

    def test_accepts_exact_sequential_localnet_round_trip(self):
        result = validate_local_round_trip_pair(buy=self.buy, sell=self.sell, mint=self.mint)
        self.assertTrue(result["validated"])
        self.assertTrue(result["exact_quantity_continuity"])
        self.assertTrue(result["state_continuity"])
        self.assertTrue(result["both_legs_finalized_and_reconciled"])
        self.assertFalse(result["fee_schedule_complete"])
        self.assertFalse(result["execution_ready"])
        self.assertFalse(result["production_execution_authorized"])

    def test_rejects_sell_quantity_not_equal_to_buy_output(self):
        self.sell["input_amount_raw"] -= 1
        self.sell["simulation_evidence"]["input_amount_raw"] -= 1
        with self.assertRaisesRegex(LocalValidatorError, "sell_not_exact_buy_quantity"):
            validate_local_round_trip_pair(buy=self.buy, sell=self.sell, mint=self.mint)

    def test_rejects_discontinuous_finalized_account_state(self):
        self.sell["pre_state_digest"] = "9" * 64
        self.sell["simulation_evidence"]["pre_state_digest"] = "9" * 64
        with self.assertRaisesRegex(LocalValidatorError, "state_discontinuity"):
            validate_local_round_trip_pair(buy=self.buy, sell=self.sell, mint=self.mint)

    def test_rejects_simulation_transaction_hash_mismatch(self):
        self.sell["simulation_evidence"]["transaction_digest"] = "9" * 64
        with self.assertRaisesRegex(LocalValidatorError, "simulation_binding_mismatch"):
            validate_local_round_trip_pair(buy=self.buy, sell=self.sell, mint=self.mint)

    def test_rejects_unreconciled_sell_leg(self):
        self.sell["journal_status"] = "broadcast"
        with self.assertRaisesRegex(LocalValidatorError, "sell_not_finalized_reconciled"):
            validate_local_round_trip_pair(buy=self.buy, sell=self.sell, mint=self.mint)


if __name__ == "__main__":
    unittest.main()
