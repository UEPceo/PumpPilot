import unittest
from decimal import Decimal

from collector.live_risk import (
    LiveRiskBlocked,
    calibration_policy,
    close_events,
    decide_live_entry,
    decide_live_rearm,
    validate_bucket,
    validate_operator_reason,
    validate_policy,
)

ZERO = Decimal("0")


def policy_100():
    return calibration_policy(100)


def entry_kwargs(**overrides):
    kwargs = {
        "armed": True,
        "halted": False,
        "days_elapsed": 0,
        "notional_usd": Decimal("10"),
        "bucket": "regime=2/setup=5",
        "open_positions": 0,
        "open_exposure_usd": ZERO,
        "bucket_open_exposure_usd": ZERO,
        "bucket_realized_loss_usd": ZERO,
        "daily_loss_usd": ZERO,
    }
    kwargs.update(overrides)
    return kwargs


class CalibrationPolicyTests(unittest.TestCase):
    def test_default_policy_is_the_approved_numbers_table(self):
        policy = policy_100()
        self.assertEqual(policy["initial_capital_usd"], Decimal("100"))
        self.assertEqual(policy["max_trade_notional_usd"], Decimal("10.00"))
        self.assertEqual(policy["max_open_positions"], 1)
        self.assertEqual(policy["max_aggregate_exposure_usd"], Decimal("10.00"))
        self.assertEqual(policy["max_bucket_open_exposure_usd"], Decimal("10.00"))
        self.assertEqual(policy["max_bucket_realized_loss_usd"], Decimal("20.00"))
        self.assertEqual(policy["daily_loss_limit_usd"], Decimal("10.00"))
        self.assertEqual(policy["total_loss_limit_usd"], Decimal("50.00"))
        self.assertEqual(policy["calibration_window_days"], 60)

    def test_fifty_dollar_capital_scales_every_limit(self):
        policy = calibration_policy(50)
        self.assertEqual(policy["max_trade_notional_usd"], Decimal("5.00"))
        self.assertEqual(policy["daily_loss_limit_usd"], Decimal("5.00"))
        self.assertEqual(policy["total_loss_limit_usd"], Decimal("25.00"))
        self.assertEqual(policy["max_bucket_realized_loss_usd"], Decimal("10.00"))

    def test_capital_outside_fifty_to_one_hundred_is_rejected(self):
        for bad in (49.99, 100.01, 0, -10):
            with self.assertRaisesRegex(ValueError, "live_risk_capital_outside_calibration_range"):
                calibration_policy(bad)

    def test_incoherent_policy_is_rejected(self):
        policy = policy_100()
        policy["daily_loss_limit_usd"] = Decimal("60.00")
        with self.assertRaisesRegex(ValueError, "live_risk_policy_not_approved_fractions"):
            validate_policy(policy)
        policy = policy_100()
        policy["max_trade_notional_usd"] = Decimal("11.00")
        with self.assertRaisesRegex(ValueError, "live_risk_policy_not_approved_fractions"):
            validate_policy(policy)

    def test_every_limit_must_equal_the_approved_fraction(self):
        # A hand-edited persisted row widening (or shrinking) any single
        # limit refuses instead of being honoured.
        for field in (
            "max_trade_notional_usd", "max_aggregate_exposure_usd",
            "max_bucket_open_exposure_usd", "max_bucket_realized_loss_usd",
            "daily_loss_limit_usd", "total_loss_limit_usd",
        ):
            for delta in (Decimal("0.01"), Decimal("-0.01")):
                policy = policy_100()
                policy[field] += delta
                with self.subTest(field=field, delta=str(delta)):
                    with self.assertRaisesRegex(
                            ValueError, "live_risk_policy_not_approved_fractions"):
                        validate_policy(policy)

    def test_capital_positions_and_window_are_fixed_by_the_approval(self):
        for capital in ("49.99", "100.01"):
            policy = policy_100()
            policy["initial_capital_usd"] = Decimal(capital)
            with self.assertRaisesRegex(
                    ValueError, "live_risk_policy_capital_outside_calibration_range"):
                validate_policy(policy)
        for positions in (0, 2, 5, True):
            policy = policy_100()
            policy["max_open_positions"] = positions
            with self.assertRaisesRegex(
                    ValueError, "live_risk_policy_max_open_positions_invalid"):
                validate_policy(policy)
        for window in (59, 61, 90):
            policy = policy_100()
            policy["calibration_window_days"] = window
            with self.assertRaisesRegex(ValueError, "live_risk_policy_window_invalid"):
                validate_policy(policy)
        policy = policy_100()
        del policy["daily_loss_limit_usd"]
        with self.assertRaisesRegex(ValueError, "live_risk_policy_invalid"):
            validate_policy(policy)

    def test_approved_policy_at_any_capital_in_range_validates(self):
        for capital in (50, "62.50", "75.55", 100):
            validate_policy(calibration_policy(capital))


class BucketAndReasonValidationTests(unittest.TestCase):
    def test_learner_bucket_keys_are_valid(self):
        validate_bucket("regime=2/setup=5")
        validate_bucket("action=EnterPaper/score_band=80-100")

    def test_bad_buckets_are_rejected(self):
        for bad in ("", "has space", "has\nnewline", "x" * 129):
            with self.assertRaises(LiveRiskBlocked) as caught:
                validate_bucket(bad)
            self.assertEqual(caught.exception.reason, "live_risk_bucket_invalid")

    def test_operator_reason_rules(self):
        validate_operator_reason("operator", "reviewed losses, resume")
        with self.assertRaisesRegex(ValueError, "live_risk_operator_invalid"):
            validate_operator_reason("", "reviewed losses, resume")
        with self.assertRaisesRegex(ValueError, "live_risk_rearm_reason_required"):
            validate_operator_reason("operator", "short")
        with self.assertRaisesRegex(ValueError, "live_risk_rearm_reason_required"):
            validate_operator_reason("operator", "has\nnewline")


class DecideLiveEntryTests(unittest.TestCase):
    def test_fresh_state_allows_a_full_size_trade(self):
        self.assertEqual(decide_live_entry(policy_100(), **entry_kwargs()), "allow")
        with self.assertRaises(LiveRiskBlocked) as caught:
            decide_live_entry(policy_100(), **entry_kwargs(notional_usd=Decimal("10.01")))
        self.assertEqual(caught.exception.reason, "live_risk_trade_notional_exceeds_cap")

    def test_each_refusal_has_its_own_code(self):
        cases = [
            ({"armed": False}, "live_risk_not_armed"),
            ({"halted": True}, "live_risk_total_loss_halted"),
            ({"days_elapsed": -1}, "live_risk_calibration_day_invalid"),
            ({"days_elapsed": 60}, "live_risk_calibration_window_expired"),
            ({"notional_usd": Decimal("0")}, "live_risk_notional_invalid"),
            ({"notional_usd": Decimal("-5")}, "live_risk_notional_invalid"),
            ({"bucket": "bad bucket"}, "live_risk_bucket_invalid"),
            ({"open_positions": 1}, "live_risk_max_open_positions"),
            ({"open_exposure_usd": Decimal("5"), "notional_usd": Decimal("6")},
             "live_risk_aggregate_exposure"),
            ({"bucket_open_exposure_usd": Decimal("5"), "notional_usd": Decimal("6")},
             "live_risk_bucket_open_exposure"),
            ({"bucket_realized_loss_usd": Decimal("20")}, "live_risk_bucket_realized_loss"),
            ({"daily_loss_usd": Decimal("10")}, "live_risk_daily_loss_limit"),
        ]
        for overrides, code in cases:
            with self.subTest(code=code):
                with self.assertRaises(LiveRiskBlocked) as caught:
                    decide_live_entry(policy_100(), **entry_kwargs(**overrides))
                self.assertEqual(caught.exception.reason, code)

    def test_last_day_of_window_is_allowed(self):
        self.assertEqual(
            decide_live_entry(policy_100(), **entry_kwargs(days_elapsed=59)), "allow")

    def test_losses_just_below_the_limits_still_allow(self):
        self.assertEqual(
            decide_live_entry(policy_100(), **entry_kwargs(
                bucket_realized_loss_usd=Decimal("19.99"),
                daily_loss_usd=Decimal("9.99"),
            )),
            "allow",
        )


class DecideLiveRearmTests(unittest.TestCase):
    def test_not_halted_is_already_clear(self):
        self.assertEqual(
            decide_live_rearm(halted=False, operator="op", reason="reviewed, resume"),
            "already_clear",
        )

    def test_halted_rearms_with_operator_and_reason(self):
        self.assertEqual(
            decide_live_rearm(halted=True, operator="op", reason="reviewed, resume"),
            "rearm",
        )

    def test_bad_reason_fails_closed_even_when_halted(self):
        with self.assertRaisesRegex(ValueError, "live_risk_rearm_reason_required"):
            decide_live_rearm(halted=True, operator="op", reason="short")


class CloseEventsTests(unittest.TestCase):
    def test_winning_close_trips_nothing(self):
        self.assertEqual(close_events(
            policy_100(), realized_net_pnl_usd=Decimal("5"),
            bucket_realized_loss_after_usd=ZERO, daily_loss_after_usd=ZERO,
            loss_vs_baseline_after_usd=ZERO, already_halted=False), [])

    def test_rug_trips_daily_and_bucket_events(self):
        # One $10 rug: daily loss hits $10 and the bucket loss is $10, below
        # the $20 bucket cap, so only the daily event trips.
        self.assertEqual(close_events(
            policy_100(), realized_net_pnl_usd=Decimal("-10"),
            bucket_realized_loss_after_usd=Decimal("10"),
            daily_loss_after_usd=Decimal("10"),
            loss_vs_baseline_after_usd=Decimal("10"), already_halted=False),
            ["daily_loss_limit_hit"])

    def test_fifth_max_loss_trips_all_three(self):
        self.assertEqual(close_events(
            policy_100(), realized_net_pnl_usd=Decimal("-10"),
            bucket_realized_loss_after_usd=Decimal("50"),
            daily_loss_after_usd=Decimal("10"),
            loss_vs_baseline_after_usd=Decimal("50"), already_halted=False),
            ["bucket_loss_limit_hit", "daily_loss_limit_hit", "total_loss_halt"])

    def test_total_halt_does_not_repeat_while_already_halted(self):
        self.assertEqual(close_events(
            policy_100(), realized_net_pnl_usd=Decimal("-1"),
            bucket_realized_loss_after_usd=ZERO, daily_loss_after_usd=Decimal("1"),
            loss_vs_baseline_after_usd=Decimal("51"), already_halted=True),
            [])


if __name__ == "__main__":
    unittest.main()
