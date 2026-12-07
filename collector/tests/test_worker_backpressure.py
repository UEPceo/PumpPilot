import asyncio
import unittest

from collector.worker import enqueue_persisted_notification


def notification(raw_id: int):
    return ("provider", raw_id, f"signature-{raw_id}", 1000 + raw_id, None)


class DecodeQueueBackpressureTests(unittest.TestCase):
    def setUp(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()

    def test_full_queue_does_not_block_or_raise_and_reports_deferred_row(self):
        queue = asyncio.Queue(maxsize=1)
        first = notification(1)
        deferred = notification(2)
        self.assertTrue(enqueue_persisted_notification(queue, first, "provider-a"))
        self.assertFalse(enqueue_persisted_notification(queue, deferred, "provider-a"))
        self.assertEqual(queue.qsize(), 1)
        self.assertEqual(queue.get_nowait(), first)

    def test_available_capacity_enqueues_after_prior_saturation(self):
        queue = asyncio.Queue(maxsize=1)
        first = notification(10)
        deferred = notification(11)
        next_item = notification(12)
        self.assertTrue(enqueue_persisted_notification(queue, first, "provider-b"))
        self.assertFalse(enqueue_persisted_notification(queue, deferred, "provider-b"))
        self.assertEqual(queue.get_nowait(), first)
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.discard(10)
        self.assertTrue(enqueue_persisted_notification(queue, next_item, "provider-b"))
        self.assertEqual(queue.get_nowait(), next_item)


if __name__ == "__main__":
    unittest.main()
