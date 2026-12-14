import unittest

from collector.jupiter_route_quotes import next_quote_poll_delay


class JupiterQuoteSchedulerTests(unittest.TestCase):
    def test_saturated_batch_uses_existing_minimum_poll_interval(self):
        self.assertEqual(next_quote_poll_delay(10, 10, 60), 15)

    def test_partial_batch_keeps_configured_poll_interval(self):
        self.assertEqual(next_quote_poll_delay(9, 10, 60), 60)

    def test_rate_limit_keeps_configured_cooldown_even_when_batch_is_full(self):
        self.assertEqual(
            next_quote_poll_delay(10, 10, 60, rate_limited=True), 60
        )

    def test_failed_cycle_keeps_configured_poll_interval(self):
        self.assertEqual(
            next_quote_poll_delay(10, 10, 60, cycle_failed=True), 60
        )

    def test_never_increases_configured_poll_interval(self):
        self.assertEqual(next_quote_poll_delay(10, 10, 15), 15)


if __name__ == "__main__":
    unittest.main()
