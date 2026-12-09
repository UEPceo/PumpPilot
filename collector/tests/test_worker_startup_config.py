"""Startup config validation: deterministic errors must fail fast at startup.

Before the background-task supervisor (PR #364), the checks covered here
lived at the top of the supervised loops, so a bad value killed the process
at startup. Under the supervisor they became task failures that get logged
and recreated every few seconds forever. ``validate_startup_config`` runs
them before any task starts, so a bad config still fails fast; transient
failures (DB, RPC, HTTP) are not startup-config errors and still go through
the supervisor (covered by test_worker_gather.py).
"""
import os
import unittest
from decimal import Decimal
from unittest.mock import patch

from collector import jupiter_route_quotes
from collector import pumpfun_curve_quotes
from collector import pumpswap_quotes
from collector import worker
from collector.pumpfun_readonly import validate_readonly_config

VALID_ENV = {
    "COLLECTOR_RAW_RETENTION_HOURS": "48",
    "COLLECTOR_RAW_RETENTION_BATCH": "2000",
    "COLLECTOR_PENDING_EXPIRY_HOURS": "48",
    "COLLECTOR_PENDING_EXPIRY_BATCH": "5000",
    "PUMPFUN_API_KEY": "",
    "PUMPFUN_READ_POLL_SECONDS": "60",
}


def _valid_quote_sizes():
    """Patch all three quote sizes to a valid value, independent of ambient env."""
    return (
        patch.object(pumpfun_curve_quotes, "QUOTE_SIZE_SOL", Decimal("0.1")),
        patch.object(pumpswap_quotes, "PUMPSWAP_QUOTE_SIZE_SOL", Decimal("0.1")),
        patch.object(jupiter_route_quotes, "QUOTE_SIZE_SOL", Decimal("0.1")),
    )


def _valid_retry_config():
    return (
        patch.object(worker, "PENDING_RETRY_BATCH_SIZE", 20),
        patch.object(worker, "PENDING_RETRY_INTERVAL_SECONDS", 15.0),
        patch.object(worker, "PENDING_MAX_AGE_SECONDS", 900),
        patch.object(worker, "PENDING_RETRY_QUEUE_LOW_WATERMARK", 0.25),
        patch.object(worker, "PENDING_RETRY_QUEUE_HIGH_WATERMARK", 0.60),
    )


class QuoteSizeValidationTests(unittest.TestCase):
    def test_pump_curve_quote_size_out_of_range(self):
        for bad in (Decimal("0"), Decimal("6"), Decimal("NaN")):
            with self.subTest(bad=bad):
                with patch.object(pumpfun_curve_quotes, "QUOTE_SIZE_SOL", bad):
                    with self.assertRaisesRegex(
                        RuntimeError,
                        "PUMPFUN_CURVE_QUOTE_SIZE_SOL_must_be_between_0.001_and_5",
                    ):
                        pumpfun_curve_quotes.validate_quote_size_config()

    def test_pumpswap_quote_size_out_of_range(self):
        for bad in (Decimal("0"), Decimal("6"), Decimal("Infinity")):
            with self.subTest(bad=bad):
                with patch.object(pumpswap_quotes, "PUMPSWAP_QUOTE_SIZE_SOL", bad):
                    with self.assertRaisesRegex(
                        RuntimeError,
                        "PUMPSWAP_QUOTE_SIZE_SOL_must_be_between_0.001_and_5",
                    ):
                        pumpswap_quotes.validate_quote_size_config()

    def test_jupiter_quote_size_out_of_range(self):
        for bad in (Decimal("0"), Decimal("0.0005"), Decimal("5.0001")):
            with self.subTest(bad=bad):
                with patch.object(jupiter_route_quotes, "QUOTE_SIZE_SOL", bad):
                    with self.assertRaisesRegex(
                        RuntimeError,
                        "JUPITER_QUOTE_SIZE_SOL_must_be_between_0.001_and_5",
                    ):
                        jupiter_route_quotes.validate_quote_size_config()

    def test_valid_quote_sizes_pass(self):
        pumpfun_curve_quotes.validate_quote_size_config()
        pumpswap_quotes.validate_quote_size_config()
        jupiter_route_quotes.validate_quote_size_config()


class ReadonlyConfigValidationTests(unittest.TestCase):
    def test_no_api_key_skips_poll_seconds_validation(self):
        # Without the key the loop parks forever and never reads the value,
        # so a stale bad value must not fail startup.
        with patch.dict(os.environ, {"PUMPFUN_API_KEY": "", "PUMPFUN_READ_POLL_SECONDS": "abc"}):
            validate_readonly_config()

    def test_api_key_with_bad_poll_seconds_raises(self):
        with patch.dict(
            os.environ, {"PUMPFUN_API_KEY": "key", "PUMPFUN_READ_POLL_SECONDS": "abc"}
        ):
            with self.assertRaisesRegex(RuntimeError, "PUMPFUN_READ_POLL_SECONDS_invalid"):
                validate_readonly_config()

    def test_api_key_with_valid_poll_seconds_passes(self):
        with patch.dict(
            os.environ, {"PUMPFUN_API_KEY": "key", "PUMPFUN_READ_POLL_SECONDS": "120"}
        ):
            validate_readonly_config()


class StartupConfigTests(unittest.TestCase):
    def _run_validated(self):
        patches = list(_valid_quote_sizes()) + list(_valid_retry_config())
        for p in patches:
            p.start()
        self.addCleanup(lambda: [p.stop() for p in patches])
        with patch.dict(os.environ, VALID_ENV):
            worker.validate_startup_config()

    def test_valid_config_passes(self):
        self._run_validated()

    def test_bad_jupiter_quote_size_fails_fast(self):
        with patch.object(jupiter_route_quotes, "QUOTE_SIZE_SOL", Decimal("0")):
            with self.assertRaisesRegex(
                RuntimeError, "JUPITER_QUOTE_SIZE_SOL_must_be_between_0.001_and_5"
            ):
                worker.validate_startup_config()

    def test_bad_retention_hours_fails_fast(self):
        env = dict(VALID_ENV, COLLECTOR_RAW_RETENTION_HOURS="1")
        with patch.dict(os.environ, env):
            with self.assertRaisesRegex(RuntimeError, "raw_retention_hours_out_of_range"):
                worker.validate_startup_config()

    def test_bad_pending_expiry_batch_fails_fast(self):
        env = dict(VALID_ENV, COLLECTOR_PENDING_EXPIRY_BATCH="0")
        with patch.dict(os.environ, env):
            with self.assertRaisesRegex(RuntimeError, "pending_expiry_batch_out_of_range"):
                worker.validate_startup_config()

    def test_bad_pending_retry_batch_fails_fast(self):
        with patch.dict(os.environ, VALID_ENV):
            with patch.object(worker, "PENDING_RETRY_BATCH_SIZE", 0):
                with self.assertRaisesRegex(
                    RuntimeError, "collector pending retry batch/interval configuration is invalid"
                ):
                    worker.validate_startup_config()

    def test_bad_pending_retry_watermarks_fails_fast(self):
        with patch.dict(os.environ, VALID_ENV):
            with patch.object(worker, "PENDING_RETRY_QUEUE_LOW_WATERMARK", 0.9):
                with self.assertRaisesRegex(
                    RuntimeError, "collector pending retry queue watermarks are invalid"
                ):
                    worker.validate_startup_config()

    def test_bad_readonly_poll_seconds_fails_fast_when_api_enabled(self):
        env = dict(VALID_ENV, PUMPFUN_API_KEY="key", PUMPFUN_READ_POLL_SECONDS="abc")
        with patch.dict(os.environ, env):
            with self.assertRaisesRegex(RuntimeError, "PUMPFUN_READ_POLL_SECONDS_invalid"):
                worker.validate_startup_config()


if __name__ == "__main__":
    unittest.main()
