import unittest
from pathlib import Path


WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "real-data-dual-rpc-observation.yml"


class DualRpcWorkflowTimestampTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")

    def test_provider_verification_binds_aware_datetime(self):
        start = self.workflow.index("- name: Verify provider registration and persisted observations")
        end = self.workflow.find("\n      - name:", start + 1)
        block = self.workflow[start:end if end >= 0 else None]
        self.assertIn('window_start = datetime.fromisoformat(started_at.replace("Z", "+00:00"))', block)
        for marker in (
            'WHERE received_at >= $1::timestamptz", window_start',
            'WHERE observed_at >= $1::timestamptz", window_start',
            'WHERE candle_opened_at >= $1::timestamptz", window_start',
        ):
            self.assertIn(marker, block)
        self.assertNotIn('timestamptz", started_at', block)

    def test_live_collector_overlaps_rust_observer_and_preserves_freshness_window(self):
        names = (
            "Start private loopback collector API",
            "Run real on-chain observation window",
            "Run bounded Rust StrategyInput evidence observer",
            "Wait for bounded collector shutdown",
            "Verify provider registration and persisted observations",
        )
        positions = [self.workflow.index(f"- name: {name}") for name in names]
        self.assertEqual(positions, sorted(positions))
        collector_step = self.workflow[
            positions[1]:positions[2]
        ]
        self.assertIn("nohup bash -c", collector_step)
        self.assertIn("COLLECTOR_RUN_SECONDS=$((minutes * 60))", collector_step)
        self.assertIn("collector-worker.exit", collector_step)
        self.assertIn('GECKO_MIN_REQUEST_INTERVAL_SECONDS: "20"', self.workflow)
        self.assertIn('OHLCV_PAIR_REFRESH_SECONDS: "90"', self.workflow)
        self.assertIn('TOKEN_RISK_REFRESH_SECONDS: "30"', self.workflow)
        self.assertIn('TOKEN_RISK_BATCH_SIZE: "1"', self.workflow)
        self.assertIn('COLLECTOR_PENDING_MAX_AGE_SECONDS: "900"', self.workflow)
        self.assertIn('COLLECTOR_PENDING_RETRY_BATCH_SIZE: "2"', self.workflow)
        self.assertIn('COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS: "15"', self.workflow)
        self.assertIn('COLLECTOR_PENDING_RETRY_QUEUE_HIGH_WATERMARK: "0.60"', self.workflow)
        self.assertIn('COLLECTOR_PENDING_RETRY_QUEUE_LOW_WATERMARK: "0.25"', self.workflow)
        self.assertIn('COLLECTOR_SHUTDOWN_GRACE_SECONDS: "180"', self.workflow)
        self.assertIn('PAPER_RECONCILE_INTERVAL_SECONDS: "30"', self.workflow)

    def test_strategy_observer_verification_binds_aware_datetime(self):
        start = self.workflow.index("- name: Verify StrategyInput observations and PAPER safety boundary")
        end = self.workflow.index("- name: Stop private collector API", start)
        block = self.workflow[start:end]
        self.assertIn('from datetime import datetime', block)
        self.assertIn('window_start = datetime.fromisoformat(', block)
        self.assertIn('account, window_start', block)
        self.assertNotIn('account, os.environ["OBSERVATION_STARTED_AT"]', block)


if __name__ == "__main__":
    unittest.main()
