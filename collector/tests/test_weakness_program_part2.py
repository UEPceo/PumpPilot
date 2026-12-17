import unittest
from decimal import Decimal

from collector.all_in_cost_model import (
    AttemptCostError,
    apply_all_in_attempt_costs,
    ex_ante_failure_cost_lamports,
)
from collector.execution_assessment import assess_execution
from collector.exit_intents import (
    ExitIntentError,
    next_state_after_fill,
    validate_transition,
)


class ExitIntentTests(unittest.TestCase):
    def test_state_machine(self):
        validate_transition("observed", "exit_pending")
        validate_transition("submitted", "filled_partial")
        validate_transition("filled", "reconciled")
        with self.assertRaises(ExitIntentError):
            validate_transition("exit_pending", "filled")
        with self.assertRaises(ExitIntentError):
            validate_transition("reconciled", "submitted")

    def test_fill_states(self):
        self.assertEqual(next_state_after_fill(Decimal("1"), Decimal("0")), "submitted")
        self.assertEqual(
            next_state_after_fill(Decimal("1"), Decimal("0.5")), "filled_partial")
        self.assertEqual(next_state_after_fill(Decimal("1"), Decimal("1")), "filled")


class AssessmentTests(unittest.TestCase):
    def test_unknown_mandatory_blocks_entry(self):
        result = assess_execution({"route_quote": "observed"})
        self.assertEqual(result["state"], "insufficient_evidence")
        self.assertFalse(result["entry_allowed"])
        self.assertIn("network_fees", result["unknown_components"])

    def test_policy_zero_is_executable_not_unknown(self):
        result = assess_execution({
            "route_quote": "observed", "network_fees": "observed",
            "transfer_fee": "observed", "sell_depth": "observed",
            "provider_quorum": "observed", "slot_continuity": "policy_zero",
        })
        self.assertEqual(result["state"], "executable")
        self.assertTrue(result["entry_allowed"])


class FailureCostTests(unittest.TestCase):
    def test_no_silent_zero_without_manifest(self):
        with self.assertRaises(AttemptCostError):
            apply_all_in_attempt_costs({"trade-1": 1000}, [])

    def test_ex_ante_requires_explicit_jito(self):
        with self.assertRaises(AttemptCostError):
            ex_ante_failure_cost_lamports(
                base_fee_lamports=5000, priority_fee_lamports=10000,
                jito_tip_lamports=None, failure_probability=0.1)
        self.assertEqual(
            ex_ante_failure_cost_lamports(
                base_fee_lamports=5000, priority_fee_lamports=10000,
                jito_tip_lamports=0, failure_probability=0.1),
            1500)


if __name__ == "__main__":
    unittest.main()
