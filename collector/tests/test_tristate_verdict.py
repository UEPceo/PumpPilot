import unittest

from collector.tristate_verdict import (
    FAIL,
    PASS,
    UNKNOWN,
    from_optional_bool,
    profitability_verdict,
    verdict,
)


class TristateVerdictTests(unittest.TestCase):
    def test_verdict_requires_a_known_state_and_a_reason(self):
        self.assertEqual(verdict(PASS, "observed"), {"state": "PASS", "reason": "observed"})
        with self.assertRaises(ValueError):
            verdict("pass", "lowercase_is_not_a_state")
        with self.assertRaises(ValueError):
            verdict(UNKNOWN, "")

    def test_missing_observation_is_unknown_never_fail(self):
        item = from_optional_bool(
            None,
            pass_reason="observed_passing",
            fail_reason="observed_failing",
            unknown_reason="piece_not_observable",
        )
        self.assertEqual(item, {"state": UNKNOWN, "reason": "piece_not_observable"})
        self.assertEqual(
            from_optional_bool(True, pass_reason="p", fail_reason="f",
                               unknown_reason="u")["state"], PASS)
        self.assertEqual(
            from_optional_bool(False, pass_reason="p", fail_reason="f",
                               unknown_reason="u")["state"], FAIL)

    def test_profitability_unknown_dominates_simulated_figures(self):
        item = profitability_verdict(
            unknown_reasons=["sample_incomplete"],
            passed=True,
            pass_reason="figures_pass",
            fail_reason="figures_fail",
        )
        self.assertEqual(item["state"], UNKNOWN)
        self.assertEqual(item["reason"], "sample_incomplete")

    def test_profitability_pass_and_fail_only_when_demonstrable(self):
        self.assertEqual(
            profitability_verdict(unknown_reasons=[], passed=True,
                                  pass_reason="p", fail_reason="f"),
            {"state": PASS, "reason": "p"})
        self.assertEqual(
            profitability_verdict(unknown_reasons=[], passed=False,
                                  pass_reason="p", fail_reason="f"),
            {"state": FAIL, "reason": "f"})


if __name__ == "__main__":
    unittest.main()
