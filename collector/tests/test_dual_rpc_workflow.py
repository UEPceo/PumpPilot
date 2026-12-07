import unittest
from pathlib import Path


WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "real-data-dual-rpc-observation.yml"


class DualRpcWorkflowTimestampTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")

    def test_provider_verification_binds_aware_datetime(self):
        start = self.workflow.index("- name: Verify provider registration and persisted observations")
        end = self.workflow.index("- name: Create ephemeral internal API credentials", start)
        block = self.workflow[start:end]
        self.assertIn('window_start = datetime.fromisoformat(started_at.replace("Z", "+00:00"))', block)
        for marker in (
            'WHERE received_at >= $1::timestamptz", window_start',
            'WHERE observed_at >= $1::timestamptz", window_start',
            'WHERE candle_opened_at >= $1::timestamptz", window_start',
        ):
            self.assertIn(marker, block)
        self.assertNotIn('timestamptz", started_at', block)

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
