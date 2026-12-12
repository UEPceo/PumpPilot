import unittest

from collector.yellowstone_stream_metrics import YellowstoneStreamWindow


class YellowstoneStreamWindowTests(unittest.TestCase):
    def test_snapshot_reports_byte_rate_and_resets_window(self):
        metrics = YellowstoneStreamWindow(interval_seconds=10, started_at=100.0)
        metrics.record(
            protobuf_bytes=1200, complete=True, program_match_confirmed=True,
            persisted_raw_rows=2, prefiltered_raw_rows=1, queue_accepted_raw_rows=1,
        )
        metrics.record(
            protobuf_bytes=800, complete=False, program_match_confirmed=False,
            persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
        )
        self.assertIsNone(metrics.snapshot_if_due(queue_depth=4, queue_capacity=10, now=109.9))
        result = metrics.snapshot_if_due(queue_depth=4, queue_capacity=10, now=110.0)
        self.assertEqual(result["transactions_received"], 2)
        self.assertEqual(result["transactions_complete"], 1)
        self.assertEqual(result["transactions_incomplete"], 1)
        self.assertEqual(result["matched_transactions"], 1)
        self.assertEqual(result["protobuf_bytes"], 2000)
        self.assertEqual(result["persisted_raw_rows"], 3)
        self.assertEqual(result["prefiltered_raw_rows"], 1)
        self.assertEqual(result["queue_accepted_raw_rows"], 2)
        self.assertEqual(result["queue_depth"], 4)
        self.assertEqual(metrics.snapshot_if_due(queue_depth=0, queue_capacity=10, now=120.0)["transactions_received"], 0)

    def test_rejects_invalid_counts_and_queue_state(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0)
        with self.assertRaisesRegex(ValueError, "count_invalid"):
            metrics.record(
                protobuf_bytes=-1, complete=True, program_match_confirmed=True,
                persisted_raw_rows=0, prefiltered_raw_rows=0, queue_accepted_raw_rows=0,
            )
        with self.assertRaisesRegex(ValueError, "queue_invalid"):
            metrics.snapshot_if_due(queue_depth=2, queue_capacity=1, now=2.0)


if __name__ == "__main__":
    unittest.main()
