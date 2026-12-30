import unittest
from datetime import datetime, timezone

from collector.device_events import validate_monitor_event


BASE = {
    "schema_version": 1,
    "event_type": "monitor.alert.opened",
    "severity": "critical",
    "occurred_at": "2026-12-30T00:00:00Z",
    "source": "monitor",
    "title": "Collector feed stale",
    "summary": "Provider heartbeat exceeded the freshness limit.",
    "entity": {"kind": "provider", "id": "provider-a"},
    "dedupe_key": "monitor:feed-stale:provider-a:opened:1",
    "requires_ack": True,
    "alert_id": "alert-integration-001",
    "expires_at": "2026-12-30T00:10:00Z",
}


class DeviceEventValidationTests(unittest.TestCase):
    def test_valid_event_is_normalized(self):
        event = validate_monitor_event(BASE)
        self.assertEqual(event["event_type"], "monitor.alert.opened")
        self.assertEqual(event["occurred_at"].tzinfo, timezone.utc)

    def test_rejects_untyped_event_type_and_severity(self):
        with self.assertRaisesRegex(ValueError, "unsupported_event_type"):
            validate_monitor_event({**BASE, "event_type": []})
        with self.assertRaisesRegex(ValueError, "invalid_severity"):
            validate_monitor_event({**BASE, "severity": []})

    def test_rejects_unknown_top_level_fields(self):
        with self.assertRaisesRegex(ValueError, "unsupported_event_fields"):
            validate_monitor_event({**BASE, "debug": "untrusted"})

    def test_rejects_unknown_event_type(self):
        with self.assertRaisesRegex(ValueError, "unsupported_event_type"):
            validate_monitor_event({**BASE, "event_type": "trade.buy"})

    def test_rejects_non_monitor_source(self):
        with self.assertRaisesRegex(ValueError, "invalid_event_source"):
            validate_monitor_event({**BASE, "source": "android"})

    def test_rejects_naive_timestamp(self):
        with self.assertRaisesRegex(ValueError, "occurred_at_must_be_timezone_aware"):
            validate_monitor_event({**BASE, "occurred_at": "2026-12-30T00:00:00"})

    def test_rejects_expiry_before_occurrence(self):
        with self.assertRaisesRegex(ValueError, "invalid_expires_at"):
            validate_monitor_event({**BASE, "expires_at": "2026-12-29T23:59:00Z"})

    def test_rejects_sensitive_fields(self):
        with self.assertRaisesRegex(ValueError, "sensitive_fields_not_allowed"):
            validate_monitor_event({**BASE, "entity": {"kind": "wallet", "id": "x", "api_key": "secret"}})

    def test_rejects_unbounded_text(self):
        with self.assertRaisesRegex(ValueError, "invalid_summary"):
            validate_monitor_event({**BASE, "summary": "x" * 801})

    def test_rejects_unknown_entity_shape(self):
        with self.assertRaisesRegex(ValueError, "invalid_entity"):
            validate_monitor_event({**BASE, "entity": {"kind": "provider", "id": "x", "region": "west"}})
