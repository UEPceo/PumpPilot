import unittest
from pathlib import Path


COMPOSE = Path(__file__).resolve().parents[2] / "deployment" / "docker-compose.yml"


class CollectorComposeBackpressureTests(unittest.TestCase):
    def test_standalone_collector_compose_and_env_example_use_safe_limits(self):
        root = Path(__file__).resolve().parents[2]
        compose = (root / "docker-compose.collector.yml").read_text(encoding="utf-8")
        env = (root / ".env.collector.example").read_text(encoding="utf-8")
        for setting in (
            "COLLECTOR_MAX_HTTP_CONCURRENCY: ${COLLECTOR_MAX_HTTP_CONCURRENCY:-2}",
            "COLLECTOR_MAX_PENDING_DECODE: ${COLLECTOR_MAX_PENDING_DECODE:-200}",
            "COLLECTOR_PENDING_RETRY_BATCH_SIZE: ${COLLECTOR_PENDING_RETRY_BATCH_SIZE:-2}",
            "COLLECTOR_PENDING_MAX_AGE_SECONDS: ${COLLECTOR_PENDING_MAX_AGE_SECONDS:-900}",
        ):
            with self.subTest(setting=setting):
                self.assertIn(setting, compose)
        self.assertIn("COLLECTOR_MAX_HTTP_CONCURRENCY=2", env)
        self.assertIn("COLLECTOR_MAX_PENDING_DECODE=200", env)
        self.assertIn("COLLECTOR_PENDING_RETRY_BATCH_SIZE=2", env)

    def test_vps_collector_uses_bounded_quota_conscious_defaults(self):
        compose = COMPOSE.read_text(encoding="utf-8")
        start = compose.index("  collector:\n")
        end = compose.index("\n  paper-runtime:\n", start)
        block = compose[start:end]
        expected = (
            "COLLECTOR_MAX_HTTP_CONCURRENCY: ${COLLECTOR_MAX_HTTP_CONCURRENCY:-2}",
            "COLLECTOR_MAX_PENDING_DECODE: ${COLLECTOR_MAX_PENDING_DECODE:-200}",
            "COLLECTOR_PENDING_RETRY_BATCH_SIZE: ${COLLECTOR_PENDING_RETRY_BATCH_SIZE:-20}",
            "COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS: ${COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS:-15}",
            "COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK: ${COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK:-0.60}",
            "COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK: ${COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK:-0.25}",
            "COLLECTOR_PENDING_MAX_AGE_SECONDS: ${COLLECTOR_PENDING_MAX_AGE_SECONDS:-900}",
            # PR #356: pending rows expire (48 h) and the retry batch is 20.
            # The expiry knobs from deployment/.env.example must reach the
            # container, otherwise only the code defaults ever apply.
            "COLLECTOR_PENDING_EXPIRY_HOURS: ${COLLECTOR_PENDING_EXPIRY_HOURS:-48}",
            "COLLECTOR_PENDING_EXPIRY_BATCH: ${COLLECTOR_PENDING_EXPIRY_BATCH:-5000}",
            "COLLECTOR_SHUTDOWN_GRACE_SECONDS: ${COLLECTOR_SHUTDOWN_GRACE_SECONDS:-180}",
            "TOKEN_RISK_BATCH_SIZE: ${TOKEN_RISK_BATCH_SIZE:-1}",
        )
        for setting in expected:
            with self.subTest(setting=setting):
                self.assertIn(setting, block)
        self.assertIn("COLLECTOR_RPC_MIN_INTERVAL_SECONDS: ${COLLECTOR_RPC_MIN_INTERVAL_SECONDS:-1.5}", block)


if __name__ == "__main__":
    unittest.main()
