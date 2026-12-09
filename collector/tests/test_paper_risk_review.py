import unittest

from collector.paper_risk_review import DAILY_LOSS_FRACTION_LIMIT, decide_risk_review


def _kwargs(**overrides):
    values = {
        "account_mode": "research",
        "paused": False,
        "entries_frozen": True,
        "entry_freeze_cause": "risk_limit",
        "live_mode": "disabled",
        "reason": "owner reviewed daily loss, back inside limit",
        "daily_loss_fraction": 0.01,
    }
    values.update(overrides)
    return values


class PaperRiskReviewDecisionTests(unittest.TestCase):
    def test_risk_limit_freeze_can_be_released_when_loss_is_inside_the_limit(self):
        self.assertEqual(decide_risk_review(**_kwargs()), "release")
        self.assertEqual(
            decide_risk_review(**_kwargs(paused=True, daily_loss_fraction=0.0)),
            "release",
        )

    def test_already_clear_account_is_not_audited_again(self):
        self.assertEqual(
            decide_risk_review(**_kwargs(
                paused=False, entries_frozen=False, entry_freeze_cause=None,
                daily_loss_fraction=None,
            )),
            "already_clear",
        )

    def test_stale_and_integrity_freezes_are_not_this_command(self):
        with self.assertRaisesRegex(ValueError, "stale_freeze_clears_without_operator_review"):
            decide_risk_review(**_kwargs(entry_freeze_cause="stale_or_missing_inputs"))
        with self.assertRaisesRegex(ValueError, "integrity_freeze_requires_operator_unpause"):
            decide_risk_review(**_kwargs(entry_freeze_cause="integrity"))

    def test_frozen_account_without_a_risk_cause_is_refused(self):
        with self.assertRaisesRegex(ValueError, "risk_review_cause_not_risk_limit"):
            decide_risk_review(**_kwargs(entry_freeze_cause=None))
        with self.assertRaisesRegex(ValueError, "risk_review_cause_not_risk_limit"):
            decide_risk_review(**_kwargs(entry_freeze_cause="unknown_cause"))

    def test_daily_loss_at_or_above_the_engine_limit_still_blocks_release(self):
        self.assertEqual(DAILY_LOSS_FRACTION_LIMIT, 0.03)
        with self.assertRaisesRegex(ValueError, "daily_loss_limit_still_breached"):
            decide_risk_review(**_kwargs(daily_loss_fraction=0.03))
        with self.assertRaisesRegex(ValueError, "daily_loss_limit_still_breached"):
            decide_risk_review(**_kwargs(daily_loss_fraction=0.5))
        with self.assertRaisesRegex(ValueError, "risk_review_daily_loss_invalid"):
            decide_risk_review(**_kwargs(daily_loss_fraction=-0.01))

    def test_missing_daily_loss_is_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "risk_review_daily_loss_unavailable"):
            decide_risk_review(**_kwargs(daily_loss_fraction=None))

    def test_live_or_armed_account_is_refused(self):
        for mode in ("armed", "observe_only", None):
            with self.assertRaisesRegex(ValueError, "live_control_must_be_disabled"):
                decide_risk_review(**_kwargs(live_mode=mode))

    def test_non_paper_mode_and_empty_reason_are_refused(self):
        with self.assertRaisesRegex(ValueError, "paper_account_mode_required"):
            decide_risk_review(**_kwargs(account_mode="live"))
        with self.assertRaisesRegex(ValueError, "risk_review_reason_required"):
            decide_risk_review(**_kwargs(reason="short"))


if __name__ == "__main__":
    unittest.main()
