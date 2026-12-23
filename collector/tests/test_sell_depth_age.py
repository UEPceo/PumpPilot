"""Per-leg age correctness for the sell-depth ladder (2026-12-23).

Age must be measured from each leg's own observation instant: the
first leg is the oldest quote in the batch, the last leg the
freshest. The previous elapsed-since-batch-start age inverted that.
"""
import unittest

from collector.sell_depth import (
    _cached_ladder,
    _cache,
    _finalize_ladder_ages,
    _quote_view,
    clear_depth_cache,
    executable_sell_depth_ratio,
)


def _sell(out="1000000", impact="0.5"):
    return {"out_amount": out, "price_impact_pct": impact}


class SellDepthLegAgeTests(unittest.TestCase):
    def tearDown(self):
        clear_depth_cache()

    def test_age_is_from_each_leg_observation_not_batch_start(self):
        # Batch: buy at t=100, legs complete at 102.1/104.2/106.3/108.4,
        # batch ends at 108.4. First leg is 6.3 s old, last is fresh.
        legs = [
            (_quote_view(multiple, _sell(), 30_000_000), completed)
            for multiple, completed in (
                (1, 102.1), (2, 104.2), (3, 106.3), (5, 108.4))
        ]
        quotes = _finalize_ladder_ages(legs, 108.4)
        ages = [quote["age_ms"] for quote in quotes]
        self.assertEqual(ages, [6300, 4200, 2100, 0])
        # Oldest first, freshest last: never inverted.
        self.assertEqual(ages, sorted(ages, reverse=True))

    def test_failed_legs_carry_no_age(self):
        legs = [
            ({"multiple": 1, "successful": False}, None),
            (_quote_view(2, _sell(), 30_000_000), 50.0),
        ]
        quotes = _finalize_ladder_ages(legs, 52.0)
        self.assertNotIn("age_ms", quotes[0])
        self.assertEqual(quotes[1]["age_ms"], 2000)

    def test_cached_age_is_now_minus_leg_observation(self):
        # Ladder completed (cached) at now_ms=100_000 with leg ages
        # at batch end of 6300/0 ms; served 10 s later each leg must
        # report exactly its own observation age.
        payload = [
            {**_quote_view(1, _sell(), 30_000_000), "age_ms": 6300},
            {**_quote_view(2, _sell(), 30_000_000), "age_ms": 0},
        ]
        _cache[("mint", 30_000_000)] = (100_000, payload)
        hit, aged = _cached_ladder(("mint", 30_000_000), 110_000)
        self.assertTrue(hit)
        self.assertEqual([q["age_ms"] for q in aged], [16300, 10000])

    def test_stale_first_leg_voids_ratio_even_if_last_leg_fresh(self):
        legs = [
            (_quote_view(1, _sell(), 30_000_000), 0.0),
            (_quote_view(2, _sell(), 30_000_000), 60.0),
        ]
        quotes = _finalize_ladder_ages(legs, 60.0)
        # First leg is 60 s old at batch end, beyond a 55 s evidence
        # bound: the batch cannot present as fresh depth.
        self.assertIsNone(
            executable_sell_depth_ratio(quotes, max_age_ms=55_000))
        self.assertEqual(
            executable_sell_depth_ratio(quotes, max_age_ms=65_000), 2.0)


if __name__ == "__main__":
    unittest.main()
