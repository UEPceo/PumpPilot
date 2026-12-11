import unittest

from collector.worker import pending_retry_batch_limit


class PendingRetryFairShareTests(unittest.TestCase):
    def test_saturated_queue_yields_for_configured_number_of_cycles(self):
        for cycle in (1, 2, 3):
            self.assertEqual(pending_retry_batch_limit(True, cycle, 3, 20), 0)

    def test_saturated_queue_gets_one_retry_after_bounded_yields(self):
        self.assertEqual(pending_retry_batch_limit(True, 4, 3, 20), 1)

    def test_unsaturated_queue_uses_configured_batch(self):
        self.assertEqual(pending_retry_batch_limit(False, 0, 3, 20), 20)

    def test_limits_are_validated(self):
        with self.assertRaises(ValueError):
            pending_retry_batch_limit(True, 1, 0, 20)
        with self.assertRaises(ValueError):
            pending_retry_batch_limit(False, 0, 3, 101)


if __name__ == "__main__":
    unittest.main()
