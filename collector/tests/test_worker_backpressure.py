import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from collector.worker import (
    FreshnessDecodeQueue,
    decode_queue_metrics_snapshot,
    enqueue_persisted_notification,
)


def notification(raw_id: int):
    return ("provider", raw_id, f"signature-{raw_id}", 1000 + raw_id, None)


class DecodeQueueBackpressureTests(unittest.TestCase):
    def setUp(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()

    def test_full_queue_does_not_block_or_raise_and_reports_deferred_row(self):
        queue = asyncio.Queue(maxsize=1)
        first = notification(1)
        deferred = notification(2)
        self.assertTrue(enqueue_persisted_notification(queue, first, "provider-a"))
        self.assertFalse(enqueue_persisted_notification(queue, deferred, "provider-a"))
        self.assertEqual(queue.qsize(), 1)
        queued = queue.get_nowait()
        self.assertEqual(queued[:5], first)
        self.assertIsNone(queued[5])
        self.assertIsNone(queued[6])
        self.assertIsInstance(queued[7], float)
        self.assertIsInstance(queued[8], dict)
        self.assertGreaterEqual(queued[8]["duration_us"], 0)

    def test_yellowstone_receipt_and_queue_enqueue_clocks_keep_distinct_slots(self):
        queue = asyncio.Queue(maxsize=1)
        received_monotonic = 123.5
        item = ("provider", 99, "signature-99", 1099, None, received_monotonic)
        self.assertTrue(enqueue_persisted_notification(queue, item, "provider-a"))
        queued = queue.get_nowait()
        self.assertEqual(queued[:6], item)
        self.assertIsNone(queued[6])
        self.assertIsInstance(queued[7], float)
        self.assertIsInstance(queued[8], dict)
        self.assertGreaterEqual(queued[8]["duration_us"], 0)

    def test_yellowstone_monotonic_ns_anchor_is_preserved(self):
        queue = asyncio.Queue(maxsize=1)
        item = ("provider", 101, "signature-101", 1101, None, 123.5, 123500000000)
        self.assertTrue(enqueue_persisted_notification(queue, item, "provider-a"))
        queued = queue.get_nowait()
        self.assertEqual(queued[:7], item)
        self.assertIsInstance(queued[7], float)
        self.assertIsInstance(queued[8], dict)

    def test_available_capacity_enqueues_after_prior_saturation(self):
        queue = asyncio.Queue(maxsize=1)
        first = notification(10)
        deferred = notification(11)
        next_item = notification(12)
        self.assertTrue(enqueue_persisted_notification(queue, first, "provider-b"))
        self.assertFalse(enqueue_persisted_notification(queue, deferred, "provider-b"))
        self.assertEqual(queue.get_nowait()[:5], first)
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.discard(10)
        self.assertTrue(enqueue_persisted_notification(queue, next_item, "provider-b"))
        self.assertEqual(queue.get_nowait()[:5], next_item)

    def test_queue_pressure_counters_are_observational_and_resettable(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
        decode_queue_metrics_snapshot(reset=True)
        queue = asyncio.Queue(maxsize=1)
        self.assertTrue(
            enqueue_persisted_notification(queue, notification(21), "provider-c")
        )
        # Trade admission: unknown arrivals on a full queue are
        # saturation-shed instead of deferred (batch 18).
        self.assertFalse(
            enqueue_persisted_notification(
                queue, notification(22), "provider-c", admission="trade")
        )
        snapshot = decode_queue_metrics_snapshot(reset=True)
        self.assertEqual(snapshot, [{
            "provider_id": "provider-c",
            "deferred_queue_full": 1,
            "stale_head_evictions": 0,
            "class_evictions": 0,
            "unknown_shed_saturation": 0,
            "dequeued": 0,
            "stale_at_dequeue": 0,
            "dequeue_age_seconds_total": 0.0,
            "dequeue_age_seconds_max": 0.0,
        }])
        self.assertEqual(decode_queue_metrics_snapshot(), [])


class FreshnessDecodeQueueTests(unittest.IsolatedAsyncioTestCase):
    def _item(self, raw_id, age_seconds):
        provider = SimpleNamespace(provider_id="provider-a")
        received = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
        return (provider, raw_id, f"signature-{raw_id}", 1000 + raw_id, received)

    async def test_freshest_first_with_bounded_oldest_anti_starvation(self):
        queue = FreshnessDecodeQueue(maxsize=10, fresh_per_oldest=2)
        for raw_id, age in [(1, 300), (2, 200), (3, 30), (4, 20), (5, 10), (6, 5)]:
            queue.put_nowait(self._item(raw_id, age))
        order = []
        while not queue.empty():
            item = await queue.get()
            order.append(item[1])
            queue.task_done()
        self.assertEqual(order, [6, 5, 1, 4, 3, 2])

    async def test_full_queue_evicts_oldest_not_freshest(self):
        import collector.worker as worker
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
        decode_queue_metrics_snapshot(reset=True)
        queue = FreshnessDecodeQueue(maxsize=3, fresh_per_oldest=4)
        for raw_id, age in [(1, 300), (2, 20), (3, 10)]:
            self.assertTrue(enqueue_persisted_notification(
                queue, self._item(raw_id, age), "provider-a",
            ))
        # Trade arrival class-evicts the oldest unknown (batch 18:
        # an unknown arrival would be saturation-shed instead).
        self.assertTrue(enqueue_persisted_notification(
            queue, self._item(4, 1), "provider-a", admission="trade",
        ))
        remaining = {item[1] for item in queue._queue}
        self.assertEqual(remaining, {2, 3, 4})
        self.assertNotIn(1, worker._DECODE_QUEUE_ACTIVE_IDS)
        snapshot = decode_queue_metrics_snapshot(reset=True)
        self.assertEqual(snapshot[0]["class_evictions"], 1)

    async def test_invalid_ratio_fails_closed(self):
        with self.assertRaises(ValueError):
            FreshnessDecodeQueue(maxsize=1, fresh_per_oldest=0)


if __name__ == "__main__":
    unittest.main()
