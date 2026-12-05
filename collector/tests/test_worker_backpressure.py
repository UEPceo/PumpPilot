import asyncio
import unittest

from collector.worker import enqueue_persisted_notification


class DecodeQueueBackpressureTests(unittest.TestCase):
    def test_full_queue_does_not_block_or_raise_and_reports_deferred_row(self):
        queue = asyncio.Queue(maxsize=1)
        self.assertTrue(enqueue_persisted_notification(queue, ("first",), "provider-a"))
        self.assertFalse(enqueue_persisted_notification(queue, ("persisted-second",), "provider-a"))
        self.assertEqual(queue.qsize(), 1)
        self.assertEqual(queue.get_nowait(), ("first",))

    def test_available_capacity_enqueues_after_prior_saturation(self):
        queue = asyncio.Queue(maxsize=1)
        self.assertTrue(enqueue_persisted_notification(queue, ("first",), "provider-b"))
        self.assertFalse(enqueue_persisted_notification(queue, ("deferred",), "provider-b"))
        queue.get_nowait()
        self.assertTrue(enqueue_persisted_notification(queue, ("next",), "provider-b"))
        self.assertEqual(queue.get_nowait(), ("next",))


if __name__ == "__main__":
    unittest.main()
