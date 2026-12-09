import unittest

from collector.entry_freeze import (
    INTEGRITY, RISK, STALE, directive_freeze_command, next_entry_freeze_state,
)


class EntryFreezeTests(unittest.TestCase):
    def test_stale_directive_does_not_pause(self):
        self.assertEqual(
            directive_freeze_command("freeze_new_entries", "feed_unhealthy"),
            "latch_stale",
        )
        paused, frozen, cause = next_entry_freeze_state(False, False, None, "latch_stale")
        self.assertEqual((paused, frozen, cause), (False, True, STALE))

    def test_healthy_observation_releases_only_a_stale_freeze(self):
        self.assertEqual(
            next_entry_freeze_state(False, True, STALE, "release_stale"),
            (False, False, None),
        )

    def test_risk_and_integrity_latches_are_not_released(self):
        with self.assertRaisesRegex(ValueError, "stale_entry_freeze_not_releasable"):
            next_entry_freeze_state(False, True, RISK, "release_stale")
        with self.assertRaisesRegex(ValueError, "stale_entry_freeze_not_releasable"):
            next_entry_freeze_state(True, True, INTEGRITY, "release_stale")
        with self.assertRaisesRegex(ValueError, "stale_entry_freeze_not_releasable"):
            next_entry_freeze_state(True, True, None, "release_stale")

    def test_stale_command_cannot_downgrade_a_risk_latch(self):
        self.assertEqual(
            next_entry_freeze_state(False, True, RISK, "latch_stale"),
            (False, True, RISK),
        )
        self.assertEqual(
            next_entry_freeze_state(True, True, INTEGRITY, "latch_stale"),
            (True, True, INTEGRITY),
        )

    def test_risk_latch_is_not_relabelled_to_integrity_on_a_paused_account(self):
        # A risk freeze arriving while the account is already paused (stale or
        # integrity cause) keeps the risk_limit cause, so it stays on the
        # audited risk-review path instead of becoming clearable by a plain
        # operator unpause of an integrity pause.
        self.assertEqual(
            next_entry_freeze_state(True, True, STALE, "latch_risk"),
            (True, True, RISK),
        )
        self.assertEqual(
            next_entry_freeze_state(True, True, INTEGRITY, "latch_risk"),
            (True, True, RISK),
        )
        # ... while a paused stale freeze still cannot be released.
        with self.assertRaisesRegex(ValueError, "stale_entry_freeze_not_releasable"):
            next_entry_freeze_state(True, True, STALE, "release_stale")

    def test_pause_and_non_stale_freeze_are_risk_latches(self):
        self.assertEqual(
            directive_freeze_command("pause_strategy", "rolling_net_expectancy_below_threshold"),
            "latch_pause",
        )
        self.assertEqual(
            directive_freeze_command(
                "freeze_new_entries",
                "feed_unhealthy|critical_liquidity_or_price_deterioration",
            ),
            "latch_risk",
        )
        self.assertEqual(
            next_entry_freeze_state(False, False, None, "latch_pause"),
            (True, True, RISK),
        )

    def test_reduce_exposure_is_not_an_account_freeze_command(self):
        self.assertIsNone(directive_freeze_command("reduce_exposure", "market_distribution_detected"))


if __name__ == "__main__":
    unittest.main()
