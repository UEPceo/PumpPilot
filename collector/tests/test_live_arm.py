import unittest
from decimal import Decimal

from collector.live_arm import decide_arm


def _kwargs(**overrides):
    values = {
        "account_mode": "research",
        "paused": False,
        "entries_frozen": False,
        "current_mode": "disabled",
        "current_cluster": None,
        "current_capital_sol": None,
        "current_max_trade_sol": None,
        "current_max_daily_loss_sol": None,
        "current_max_open_positions": None,
        "action": "armed",
        "operator": "operator-name",
        "reason": "two month live calibration, approved 2026-12-09",
        "cluster": "devnet",
        "capital_sol": Decimal("100"),
        "max_trade_sol": Decimal("1"),
        "max_daily_loss_sol": Decimal("5"),
        "max_open_positions": 1,
        "providers_healthy": True,
    }
    values.update(overrides)
    return values


def _armed_kwargs(**overrides):
    values = _kwargs(
        current_mode="armed",
        current_cluster="devnet",
        current_capital_sol=Decimal("100"),
        current_max_trade_sol=Decimal("1"),
        current_max_daily_loss_sol=Decimal("5"),
        current_max_open_positions=1,
    )
    values.update(overrides)
    return values


class LiveArmDecisionTests(unittest.TestCase):
    def test_arm_with_explicit_cluster_and_limits_within_capital(self):
        self.assertEqual(decide_arm(**_kwargs()), "armed")

    def test_observe_only_needs_an_explicit_cluster_but_no_limits(self):
        self.assertEqual(
            decide_arm(
                **_kwargs(
                    action="observe_only",
                    capital_sol=None,
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            ),
            "observe_only",
        )

    def test_disarm_is_a_safety_action_even_with_unhealthy_providers_and_pause(self):
        self.assertEqual(
            decide_arm(
                **_armed_kwargs(
                    action="disabled",
                    providers_healthy=False,
                    paused=True,
                    entries_frozen=True,
                    cluster=None,
                    capital_sol=None,
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            ),
            "disabled",
        )

    def test_identical_rearm_is_a_noop_without_an_audit_event(self):
        self.assertEqual(decide_arm(**_armed_kwargs()), "already_armed")

    def test_rearm_with_different_limits_requires_disarm_first(self):
        with self.assertRaisesRegex(ValueError, "live_arm_rearm_requires_disarm"):
            decide_arm(**_armed_kwargs(max_trade_sol=Decimal("2")))

    def test_armed_account_can_deescalate_to_observe_only(self):
        self.assertEqual(
            decide_arm(
                **_armed_kwargs(
                    action="observe_only",
                    capital_sol=None,
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            ),
            "observe_only",
        )

    def test_observe_only_account_can_escalate_to_armed(self):
        self.assertEqual(
            decide_arm(
                **_kwargs(current_mode="observe_only", current_cluster="devnet")
            ),
            "armed",
        )

    def test_already_disabled_and_already_observe_only_are_noops(self):
        self.assertEqual(
            decide_arm(
                **_kwargs(
                    action="disabled",
                    cluster=None,
                    capital_sol=None,
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            ),
            "already_disabled",
        )
        self.assertEqual(
            decide_arm(
                **_kwargs(
                    action="observe_only",
                    current_mode="observe_only",
                    current_cluster="devnet",
                    capital_sol=None,
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            ),
            "already_observe_only",
        )

    def test_arm_refuses_without_an_explicit_cluster(self):
        with self.assertRaisesRegex(ValueError, "live_arm_cluster_required"):
            decide_arm(**_kwargs(cluster=None))
        with self.assertRaisesRegex(ValueError, "live_arm_cluster_required"):
            decide_arm(**_kwargs(cluster="mainnet"))

    def test_arm_refuses_without_calibration_limits(self):
        for field in ("capital_sol", "max_trade_sol", "max_daily_loss_sol", "max_open_positions"):
            with self.assertRaisesRegex(ValueError, "live_arm_"):
                decide_arm(**_kwargs(**{field: None}))
        with self.assertRaisesRegex(ValueError, "live_arm_capital_required"):
            decide_arm(**_kwargs(capital_sol=Decimal("0")))

    def test_no_single_limit_may_exceed_the_deployed_capital(self):
        with self.assertRaisesRegex(ValueError, "live_arm_trade_limit_exceeds_capital"):
            decide_arm(**_kwargs(max_trade_sol=Decimal("101")))
        with self.assertRaisesRegex(ValueError, "live_arm_daily_loss_limit_exceeds_capital"):
            decide_arm(**_kwargs(max_daily_loss_sol=Decimal("101")))

    def test_trade_and_daily_loss_are_capped_at_ten_percent_of_capital(self):
        # Approved calibration fractions, in SOL terms: capital 100 ->
        # trade and daily loss each at most 10, boundary included.
        self.assertEqual(
            decide_arm(**_kwargs(max_trade_sol=Decimal("10"),
                                 max_daily_loss_sol=Decimal("10"))),
            "armed",
        )
        with self.assertRaisesRegex(
                ValueError, "live_arm_trade_limit_exceeds_calibration_fraction"):
            decide_arm(**_kwargs(max_trade_sol=Decimal("10.01")))
        with self.assertRaisesRegex(
                ValueError, "live_arm_daily_loss_limit_exceeds_calibration_fraction"):
            decide_arm(**_kwargs(max_daily_loss_sol=Decimal("50")))

    def test_position_limit_is_exactly_one(self):
        for positions in (0, 2, 5, 6, True):
            with self.assertRaisesRegex(ValueError, "live_arm_position_limit_required"):
                decide_arm(**_kwargs(max_open_positions=positions))
        self.assertEqual(decide_arm(**_kwargs(max_open_positions=1)), "armed")

    def test_arm_refuses_an_unhealthy_quorum_or_a_paused_account(self):
        with self.assertRaisesRegex(ValueError, "live_arm_provider_quorum_unhealthy"):
            decide_arm(**_kwargs(providers_healthy=False))
        with self.assertRaisesRegex(ValueError, "live_arm_paper_account_not_clear"):
            decide_arm(**_kwargs(paused=True))
        with self.assertRaisesRegex(ValueError, "live_arm_paper_account_not_clear"):
            decide_arm(**_kwargs(entries_frozen=True))

    def test_observe_only_takes_no_capital_or_limits(self):
        with self.assertRaisesRegex(ValueError, "live_arm_observe_only_takes_no_limits"):
            decide_arm(
                **_kwargs(
                    action="observe_only",
                    capital_sol=Decimal("100"),
                    max_trade_sol=None,
                    max_daily_loss_sol=None,
                    max_open_positions=None,
                )
            )

    def test_operator_reason_and_account_mode_are_validated(self):
        with self.assertRaisesRegex(ValueError, "live_arm_operator_required"):
            decide_arm(**_kwargs(operator="ab"))
        with self.assertRaisesRegex(ValueError, "live_arm_operator_required"):
            decide_arm(**_kwargs(operator="bad\noperator"))
        with self.assertRaisesRegex(ValueError, "live_arm_reason_required"):
            decide_arm(**_kwargs(reason="short"))
        with self.assertRaisesRegex(ValueError, "live_arm_reason_required"):
            decide_arm(**_kwargs(reason="bad\nreason here"))
        with self.assertRaisesRegex(ValueError, "paper_account_mode_required"):
            decide_arm(**_kwargs(account_mode="live"))
        with self.assertRaisesRegex(ValueError, "live_arm_action_required"):
            decide_arm(**_kwargs(action="toggle"))


if __name__ == "__main__":
    unittest.main()
