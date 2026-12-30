from __future__ import annotations

import importlib.util
import tempfile
import unittest
from unittest import mock
import hashlib
import hmac
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[2] / "scripts" / "paper-supervisor-monitor-events.py"
SPEC = importlib.util.spec_from_file_location("paper_supervisor_monitor_events", MODULE_PATH)
MONITOR = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MONITOR)


class SupervisorMonitorEventsTests(unittest.TestCase):
    def test_alert_open_escalate_recover_and_reopen_transitions(self):
        now = 1_800_000_000.0
        warning = {
            "severity": "warning",
            "title": "Feed stale",
            "summary": "Provider heartbeat is old.",
            "entity": {"kind": "provider", "id": "rpc-a"},
        }
        events, active = MONITOR.transition_events({}, {"feed_stale:rpc-a": warning}, now)
        self.assertEqual(["monitor.alert.opened"], [item["event_type"] for item in events])
        alert_id = active["feed_stale:rpc-a"]["alert_id"]

        repeated, still_active = MONITOR.transition_events(active, {"feed_stale:rpc-a": warning}, now + 300)
        self.assertEqual([], repeated)
        self.assertEqual(alert_id, still_active["feed_stale:rpc-a"]["alert_id"])

        critical = {**warning, "severity": "critical", "summary": "Provider is still unavailable."}
        escalated, active = MONITOR.transition_events(active, {"feed_stale:rpc-a": critical}, now + 600)
        self.assertEqual(["monitor.alert.escalated"], [item["event_type"] for item in escalated])
        self.assertEqual(alert_id, escalated[0]["alert_id"])

        recovered, active = MONITOR.transition_events(active, {}, now + 900)
        self.assertEqual(["monitor.alert.recovered"], [item["event_type"] for item in recovered])
        self.assertEqual(alert_id, recovered[0]["alert_id"])
        self.assertEqual({}, active)

        reopened, active = MONITOR.transition_events({}, {"feed_stale:rpc-a": warning}, now + 1200)
        self.assertEqual(["monitor.alert.opened"], [item["event_type"] for item in reopened])
        self.assertNotEqual(alert_id, reopened[0]["alert_id"])

    def test_disk_projection_requires_six_hour_observation_window(self):
        now = 1_800_000_000.0
        self.assertIsNone(MONITOR.project_disk_days(
            [{"ts": now - 3600, "used": 50, "total": 100},
             {"ts": now, "used": 60, "total": 100}],
            now,
        ))
        projected = MONITOR.project_disk_days(
            [{"ts": now - 7 * 3600, "used": 50, "total": 100},
             {"ts": now, "used": 60, "total": 100}],
            now,
        )
        self.assertIsNotNone(projected)
        self.assertAlmostEqual(28 / 24, projected, places=2)

    def test_snapshot_conditions_use_existing_healthcheck_threshold_and_dead_state(self):
        conditions = MONITOR.current_conditions(
            disk_days=5.0,
            containers=[{"Service": "api", "State": "dead"}],
            db={
                "ok": True,
                "feeds": [
                    {"provider_id": "rpc-a", "connected": True, "age_seconds": 91},
                    {"provider_id": "rpc-b", "connected": False, "age_seconds": 2},
                    {"provider_id": "rpc-c", "connected": True, "age_seconds": None},
                ],
            },
            diagnostic_exit=0,
            compose_ok=True,
        )
        self.assertEqual("warning", conditions["disk_projection"]["severity"])
        self.assertEqual("critical", conditions["container_dead:api"]["severity"])
        self.assertIn("feed_stale:rpc-a", conditions)
        self.assertIn("feed_stale:rpc-b", conditions)
        self.assertIn("feed_stale:rpc-c", conditions)
        self.assertNotIn("monitor_exception", conditions)

    def test_zero_funnel_requires_sustained_absence_and_escalates(self):
        now = 1_800_000_000.0
        db = {"ok": True, "received_10m": 0, "last_received_age_seconds": None}
        condition, since = MONITOR.zero_funnel_condition(db, None, now)
        self.assertIsNone(condition)
        self.assertEqual(now, since)

        condition, since = MONITOR.zero_funnel_condition(db, since, now + 9 * 60)
        self.assertIsNone(condition)
        condition, since = MONITOR.zero_funnel_condition(db, since, now + 10 * 60)
        self.assertEqual("warning", condition["severity"])

        aged_db = {"ok": True, "received_10m": 0, "last_received_age_seconds": 31 * 60}
        condition, _ = MONITOR.zero_funnel_condition(aged_db, None, now + 11 * 60)
        self.assertEqual("critical", condition["severity"])

        recovered, since = MONITOR.zero_funnel_condition(
            {"ok": True, "received_10m": 2, "last_received_age_seconds": 20},
            since,
            now + 12 * 60,
        )
        self.assertIsNone(recovered)
        self.assertIsNone(since)

    def test_unknown_db_snapshot_is_monitor_exception_not_feed_recovery(self):
        conditions = MONITOR.current_conditions(
            disk_days=None,
            containers=[],
            db={"ok": False, "error": "DatabaseError"},
            diagnostic_exit=0,
            compose_ok=True,
        )
        self.assertIn("monitor_exception", conditions)
        self.assertFalse(any(key.startswith("feed_stale:") for key in conditions))

    def test_signed_publish_matches_api_hmac_canonical_form(self):
        secret = "monitor-secret-" + "x" * 40
        event = MONITOR.make_event(
            "monitor.alert.opened",
            "container_dead:api",
            {
                "severity": "critical",
                "title": "Container Dead",
                "summary": "The API container is dead.",
                "entity": {"kind": "container", "id": "api"},
            },
            "12345678-1234-4234-8234-123456789abc",
            1_800_000_000.0,
        )

        class Response:
            status = 200
            def __enter__(self):
                return self
            def __exit__(self, *_args):
                return False
            def read(self):
                return b'{"status":"persisted"}'

        with mock.patch.object(MONITOR.urllib.request, "urlopen", return_value=Response()) as urlopen:
            MONITOR.sign_and_post(secret, "http://127.0.0.1:8080", event)
        request = urlopen.call_args.args[0]
        headers = {key.lower(): value for key, value in request.header_items()}
        body = request.data
        body_hash = hashlib.sha256(body).hexdigest()
        canonical = (
            f"{headers['x-pumppilot-timestamp']}\\n"
            f"{headers['x-pumppilot-nonce']}\\nPOST\\n"
            f"{MONITOR.API_PATH}\\n{body_hash}"
        )
        expected = hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()
        self.assertEqual(expected, headers["x-pumppilot-signature"])
        self.assertEqual("POST", request.get_method())

    def test_state_file_is_atomic_and_round_trips_pending_events(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "monitor-state.json"
            state = {
                "version": 1,
                "active": {},
                "disk_samples": [{"ts": 1, "used": 2, "total": 3}],
                "zero_funnel_since": None,
                "pending_events": [{"event_type": "monitor.alert.opened"}],
            }
            MONITOR.save_state(path, state)
            self.assertEqual(state, MONITOR.load_state(path))
            self.assertEqual(0o600, path.stat().st_mode & 0o777)


if __name__ == "__main__":
    unittest.main()
