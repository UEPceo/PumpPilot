import unittest

from collector.yellowstone_stream_metrics import YellowstoneStreamWindow


class YellowstoneStreamWindowTests(unittest.TestCase):
    def test_snapshot_reports_byte_rate_and_resets_window(self):
        metrics = YellowstoneStreamWindow(interval_seconds=10, started_at=100.0)
        metrics.record(
            protobuf_bytes=1200, complete=True, program_match_confirmed=True,
            persisted_raw_rows=2, prefiltered_raw_rows=1, queue_accepted_raw_rows=1,
            receive_to_queue_ms=12.0, persist_ms=9.0, queue_dispatch_ms=0.1,
        )
        metrics.record(
            protobuf_bytes=800, complete=False, program_match_confirmed=False,
            persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
            receive_to_queue_ms=28.0, persist_ms=20.0, queue_dispatch_ms=0.2,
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
        self.assertEqual(result["receive_to_queue_latency"], {
            "p50_ms": 12.0, "p95_ms": 28.0, "p99_ms": 28.0, "max_ms": 28.0,
        })
        self.assertEqual(result["raw_persist_latency"], {
            "p50_ms": 9.0, "p95_ms": 20.0, "p99_ms": 20.0, "max_ms": 20.0,
        })
        self.assertEqual(result["queue_dispatch_latency"]["max_ms"], 0.2)
        self.assertEqual(result["latency_sample_count"], 2)
        self.assertEqual(result["latency_sample_counts"]["queue_dispatch"], 2)
        metrics.interval_seconds = 1.0
        metrics.record_processed_lead(12.0)
        metrics.record_processed_lead(18.0)
        lead = metrics.snapshot_if_due(queue_depth=4, queue_capacity=10, now=111.0)
        self.assertEqual(lead["processed_signal_match_count"], 2)
        self.assertEqual(lead["processed_to_confirmed_lead_latency"], {
            "p50_ms": 12.0, "p95_ms": 18.0, "p99_ms": 18.0, "max_ms": 18.0,
        })
        metrics.record_pipeline(advisory_lock_ms=7.5)
        metrics.interval_seconds = 1.0
        lock_metrics = metrics.snapshot_if_due(queue_depth=0, queue_capacity=10, now=115.0)
        self.assertEqual(lock_metrics["advisory_lock_wait_latency"]["p95_ms"], 7.5)
        metrics.record_pipeline(
            queue_wait_ms=5.0, decode_semaphore_wait_ms=3.0,
            hydration_ms=22.0, decode_persist_ms=31.0)
        # A later snapshot includes pipeline timings measured by downstream workers.
        pipeline = metrics.snapshot_if_due(queue_depth=1, queue_capacity=10, now=120.0)
        self.assertEqual(pipeline["queue_wait_latency"]["p50_ms"], 5.0)
        self.assertEqual(
            pipeline["decode_semaphore_wait_latency"]["p50_ms"], 3.0)
        self.assertEqual(pipeline["hydration_latency"]["p95_ms"], 22.0)
        self.assertEqual(pipeline["decode_persist_latency"]["max_ms"], 31.0)
        reset = metrics.snapshot_if_due(queue_depth=0, queue_capacity=10, now=130.0)
        self.assertEqual(reset["transactions_received"], 0)
        self.assertEqual(reset["latency_sample_count"], 0)
        self.assertEqual(reset["queue_wait_latency"]["p50_ms"], 0.0)
        self.assertEqual(reset["queue_wait_latency"]["p99_ms"], 0.0)
        self.assertEqual(
            reset["decode_semaphore_wait_latency"]["p99_ms"], 0.0)
        self.assertEqual(reset["slot_offset"]["p99_slots"], 0.0)
        self.assertEqual(reset["processed_signal_match_count"], 0)
        self.assertEqual(reset["processed_to_confirmed_lead_latency"]["p50_ms"], 0.0)

    def test_reports_slot_offset_and_grpc_event_rate(self):
        metrics = YellowstoneStreamWindow(interval_seconds=10, started_at=100.0)
        metrics.record(
            protobuf_bytes=100, complete=True, program_match_confirmed=True,
            persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
            slot_offset=2,
        )
        metrics.record(
            protobuf_bytes=100, complete=True, program_match_confirmed=True,
            persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
            slot_offset=1,
        )
        result = metrics.snapshot_if_due(queue_depth=0, queue_capacity=10, now=110.0)
        self.assertEqual(result["grpc_events_per_second"], 0.2)
        self.assertEqual(result["slot_offset"], {
            "p50_slots": 1.0, "p95_slots": 2.0, "p99_slots": 2.0, "max_slots": 2.0,
        })
        self.assertEqual(result["slot_offset_sample_count"], 2)
        with self.assertRaisesRegex(ValueError, "slot_offset_invalid"):
            metrics.record(
                protobuf_bytes=1, complete=True, program_match_confirmed=True,
                persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
                slot_offset=-1,
            )

    def test_missing_dispatch_sample_is_not_reported_as_zero_latency(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0)
        metrics.record(
            protobuf_bytes=1, complete=True, program_match_confirmed=False,
            persisted_raw_rows=1, prefiltered_raw_rows=1,
            queue_accepted_raw_rows=0, queue_dispatch_ms=None,
        )
        result = metrics.snapshot_if_due(
            queue_depth=0, queue_capacity=1, now=1.0)
        self.assertEqual(result["queue_dispatch_latency"]["p50_ms"], 0.0)
        self.assertEqual(result["latency_sample_counts"]["queue_dispatch"], 0)

    def test_rejects_invalid_counts_and_queue_state(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0)
        with self.assertRaisesRegex(ValueError, "count_invalid"):
            metrics.record(
                protobuf_bytes=-1, complete=True, program_match_confirmed=True,
                persisted_raw_rows=0, prefiltered_raw_rows=0, queue_accepted_raw_rows=0,
            )
        with self.assertRaisesRegex(ValueError, "queue_invalid"):
            metrics.snapshot_if_due(queue_depth=2, queue_capacity=1, now=2.0)

    def test_rejects_invalid_latency_and_bounds_samples(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0, max_latency_samples=2)
        with self.assertRaisesRegex(ValueError, "latency_invalid"):
            metrics.record(
                protobuf_bytes=1, complete=True, program_match_confirmed=True,
                persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
                receive_to_queue_ms=float("nan"),
            )
        self.assertEqual(metrics.transactions_received, 0)
        with self.assertRaisesRegex(ValueError, "pipeline_latency_invalid"):
            metrics.record_pipeline(queue_wait_ms=-1.0)
        with self.assertRaisesRegex(ValueError, "processed_lead_latency_invalid"):
            metrics.record_processed_lead(float("nan"))
        with self.assertRaisesRegex(ValueError, "sample_limit_invalid"):
            YellowstoneStreamWindow(max_latency_samples=0)
        for value in (1.0, 2.0, 3.0):
            metrics.record(
                protobuf_bytes=1, complete=True, program_match_confirmed=True,
                persisted_raw_rows=1, prefiltered_raw_rows=0, queue_accepted_raw_rows=1,
                receive_to_queue_ms=value,
            )
        self.assertEqual(metrics._latency_summary(metrics.receive_to_queue_ms), {
            "p50_ms": 2.0, "p95_ms": 3.0, "p99_ms": 3.0, "max_ms": 3.0,
        })


if __name__ == "__main__":
    unittest.main()

    def test_tracks_slot_progression_and_separates_reconnect_jumps(self):
        metrics = YellowstoneStreamWindow(interval_seconds=10, started_at=100.0)
        metrics.record_stream_connected(now=100.0)
        metrics.record_slot_update(100, 1, now=101.0)
        metrics.record_slot_update(102, 1, now=102.0)
        metrics.record_slot_update(102, 1, now=103.0)
        metrics.record_slot_update(101, 1, now=104.0)
        metrics.record_stream_disconnected(now=110.0)
        metrics.record_stream_connected(now=120.0)
        metrics.record_slot_update(110, 1, now=121.0)

        result = metrics.snapshot_if_due(
            queue_depth=0, queue_capacity=10, now=130.0)
        self.assertEqual(result["slot_updates"], 5)
        self.assertEqual(
            result["slot_update_interarrival_latency"]["p50_ms"], 1000.0)
        self.assertEqual(
            result["slot_update_interarrival_latency"]["p99_ms"], 1000.0)
        self.assertEqual(result["slot_gap_events"], 1)
        self.assertEqual(result["slot_skipped_slots"], 1)
        self.assertEqual(result["slot_regressions"], 1)
        self.assertEqual(result["slot_duplicate_updates"], 1)
        self.assertEqual(result["reconnects"], 1)
        self.assertEqual(result["reconnect_slot_jumps"], 1)
        self.assertEqual(result["reconnect_skipped_slots"], 7)
        self.assertEqual(
            result["reconnect_downtime_latency"]["p50_ms"], 10000.0)
        self.assertEqual(result["slot_update_range"], {
            "first_slot": 100, "last_slot": 110,
        })
        self.assertIn("do not prove missing transaction updates",
                      result["slot_gap_semantics"])

    def test_slot_status_transitions_are_not_counted_as_duplicates(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0)
        metrics.record_stream_connected(now=0.0)
        metrics.record_slot_update(10, 1, now=0.1)
        metrics.record_slot_update(10, 2, now=0.2)
        metrics.record_slot_update(10, 2, now=0.3)
        metrics.record_slot_update(12, 1, now=0.4)
        metrics.record_slot_update(11, 1, now=0.5)
        metrics.record_slot_update(13, 1, now=0.6)
        result = metrics.snapshot_if_due(
            queue_depth=0, queue_capacity=1, now=1.0)
        self.assertEqual(result["slot_duplicate_updates"], 1)
        self.assertEqual(result["slot_regressions"], 1)
        self.assertEqual(result["slot_gap_events"], 1)
        self.assertEqual(result["slot_skipped_slots"], 1)

    def test_slot_status_and_clock_validation(self):
        metrics = YellowstoneStreamWindow(interval_seconds=1, started_at=0.0)
        with self.assertRaisesRegex(ValueError, "slot_status_invalid"):
            metrics.record_slot_update(1, 7, now=0.0)
        with self.assertRaisesRegex(ValueError, "slot_invalid"):
            metrics.record_slot_update(0, 1, now=0.0)
        with self.assertRaisesRegex(ValueError, "stream_clock_invalid"):
            metrics.record_stream_connected(now=float("nan"))
