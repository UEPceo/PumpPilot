"""Origin-decode outcome classification (2027-01-02).

A launch-repair origin whose raw notification row has exhausted
its decode attempts (retry_exhausted, decode_attempts capped at 20
by mark_decode_attempt_started) can never settle: no code path
resets the counter. Before this change such mints rode the
transient series to the generic 8-failure terminal; the 2027-01-02
census found origin rows pending since 2026-12-18. Exhausted rows
now classify terminal at once under their own reason prefix;
non-exhausted rows keep the transient path byte-identical.
"""
import unittest
from pathlib import Path

from collector.worker import launch_repair_origin_decode_outcome

ROOT = Path(__file__).resolve().parents[2]


class OriginDecodeOutcomeTests(unittest.TestCase):
    def test_pending_not_exhausted_stays_transient(self):
        self.assertEqual(
            launch_repair_origin_decode_outcome("pending", False),
            ("origin_decode_transient_pending", False))

    def test_unavailable_not_exhausted_stays_transient(self):
        self.assertEqual(
            launch_repair_origin_decode_outcome(
                "transaction_unavailable", False),
            ("origin_decode_transient_transaction_unavailable", False))

    def test_pending_exhausted_is_terminal_with_own_reason(self):
        self.assertEqual(
            launch_repair_origin_decode_outcome("pending", True),
            ("origin_decode_exhausted_pending", True))

    def test_unavailable_exhausted_is_terminal_with_own_reason(self):
        self.assertEqual(
            launch_repair_origin_decode_outcome(
                "transaction_unavailable", True),
            ("origin_decode_exhausted_transaction_unavailable", True))

    def test_attempt_wires_retry_exhausted_through(self):
        source = (ROOT / "collector" / "worker.py").read_text()
        self.assertIn("r.retry_exhausted", source)
        self.assertIn("launch_repair_origin_decode_outcome(", source)
        self.assertIn("origin_decode_exhausted_", source)


if __name__ == "__main__":
    unittest.main()
