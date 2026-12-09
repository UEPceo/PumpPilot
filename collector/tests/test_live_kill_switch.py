import unittest

from collector.live_kill_switch import (
    KillSwitchEngagedError,
    decide_engage,
    decide_release,
    validate_kill_switch_operator,
    validate_kill_switch_reason,
)


class LiveKillSwitchDecisionTests(unittest.TestCase):
    def test_reason_bounds_match_unpause_and_risk_review(self):
        self.assertEqual(validate_kill_switch_reason("halt for review"), "halt for review")
        with self.assertRaisesRegex(ValueError, "kill_switch_reason_required"):
            validate_kill_switch_reason("short")
        with self.assertRaisesRegex(ValueError, "kill_switch_reason_required"):
            validate_kill_switch_reason("x" * 161)
        with self.assertRaisesRegex(ValueError, "kill_switch_reason_required"):
            validate_kill_switch_reason("bad\nreason here")
        with self.assertRaisesRegex(ValueError, "kill_switch_reason_required"):
            validate_kill_switch_reason(42)

    def test_operator_is_required_audit_identity(self):
        self.assertEqual(validate_kill_switch_operator("operator-1"), "operator-1")
        with self.assertRaisesRegex(ValueError, "kill_switch_operator_required"):
            validate_kill_switch_operator("")
        with self.assertRaisesRegex(ValueError, "kill_switch_operator_required"):
            validate_kill_switch_operator("x" * 65)
        with self.assertRaisesRegex(ValueError, "kill_switch_operator_required"):
            validate_kill_switch_operator("bad\noperator")

    def test_engage_never_refuses_and_is_idempotent(self):
        self.assertEqual(
            decide_engage(engaged=False, operator_id="op", reason="halt for review"),
            "engage",
        )
        self.assertEqual(
            decide_engage(engaged=True, operator_id="op", reason="halt for review"),
            "already_engaged",
        )

    def test_release_requires_explicit_confirmation(self):
        with self.assertRaisesRegex(
            ValueError, "kill_switch_release_requires_explicit_confirmation",
        ):
            decide_release(
                engaged=True, operator_id="op", reason="reviewed and cleared",
                confirm=False,
            )
        with self.assertRaisesRegex(
            ValueError, "kill_switch_release_requires_explicit_confirmation",
        ):
            decide_release(
                engaged=True, operator_id="op", reason="reviewed and cleared",
                confirm=None,
            )
        self.assertEqual(
            decide_release(
                engaged=True, operator_id="op", reason="reviewed and cleared",
                confirm=True,
            ),
            "release",
        )

    def test_release_of_an_already_released_switch_is_idempotent(self):
        # Nothing to re-arm, so no second confirmation is needed; the DB
        # layer must still write no second audit event for this call.
        self.assertEqual(
            decide_release(
                engaged=False, operator_id="op", reason="reviewed and cleared",
                confirm=False,
            ),
            "already_released",
        )

    def test_release_still_validates_operator_and_reason(self):
        with self.assertRaisesRegex(ValueError, "kill_switch_reason_required"):
            decide_release(
                engaged=True, operator_id="op", reason="short", confirm=True,
            )
        with self.assertRaisesRegex(ValueError, "kill_switch_operator_required"):
            decide_release(
                engaged=True, operator_id="", reason="reviewed and cleared",
                confirm=True,
            )

    def test_engaged_error_is_distinct_from_unavailable(self):
        self.assertTrue(issubclass(KillSwitchEngagedError, Exception))
        self.assertNotEqual(KillSwitchEngagedError, ValueError)


if __name__ == "__main__":
    unittest.main()
