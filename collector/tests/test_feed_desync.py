"""Feed desync episode instrumentation tests (migration 170).

Pure classification + episode state machine; the DB cycle is covered
by test_feed_desync_integration.py. The classification cases mirror
the 2026-12-28 solana-public subscription lag: both heartbeats
fresh, one stream thousands of slots behind -- the pair gate must
fail, the lagging provider must be named, and the shadow must point
at the leader, because that is the only feed a degraded mode could
have lived on.
"""
import unittest
from datetime import datetime, timedelta, timezone

from collector.feed_desync import (
    classify_feed_sample,
    load_feed_desync_config,
    plan_episode_write,
)

NOW = datetime(2026, 12, 28, 21, 0, 0, tzinfo=timezone.utc)
A = "publicnode"
B = "solana-public"
PAIR = (A, B)


def feed(provider_id, slot, *, heartbeat_age_seconds=2, connected=True,
         integrity_blocked=False):
    return {
        "provider_id": provider_id,
        "enabled": True,
        "connected": connected,
        "integrity_blocked": integrity_blocked,
        "last_heartbeat_at": NOW - timedelta(seconds=heartbeat_age_seconds),
        "last_slot": slot,
    }


class FeedDesyncConfigTests(unittest.TestCase):
    def test_defaults_are_off_with_minute_cycle(self):
        enabled, cycle = load_feed_desync_config({})
        self.assertFalse(enabled)
        self.assertEqual(cycle, 60.0)

    def test_invalid_values_fail_closed(self):
        with self.assertRaises(RuntimeError):
            load_feed_desync_config({"COLLECTOR_FEED_DESYNC_ENABLED": "yes"})
        with self.assertRaises(RuntimeError):
            load_feed_desync_config(
                {"COLLECTOR_FEED_DESYNC_CYCLE_SECONDS": "soon"})
        with self.assertRaises(RuntimeError):
            load_feed_desync_config(
                {"COLLECTOR_FEED_DESYNC_CYCLE_SECONDS": "5"})


class ClassifyFeedSampleTests(unittest.TestCase):
    def test_aligned_fresh_pair_is_healthy(self):
        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, 1_010)], PAIR, now=NOW)
        self.assertTrue(sample.pair_healthy)
        self.assertEqual(sample.cause, "healthy")
        self.assertFalse(sample.shadow_would_be_ready)

    def test_subscription_lag_is_dispersion_with_leader_shadow(self):
        # The 2026-12-28 shape: B's heartbeat is fresh (its socket is
        # alive) but its subscription stream is ~8.5k slots behind.
        sample = classify_feed_sample(
            [feed(A, 487_132_633), feed(B, 487_124_053)], PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertEqual(sample.cause, "slot_dispersion")
        self.assertEqual(sample.dispersion, 8_580)
        self.assertEqual(sample.lagging_provider_id, B)
        self.assertEqual(sample.individually_healthy, PAIR)
        self.assertEqual(sample.shadow_provider_id, A)
        self.assertTrue(sample.shadow_would_be_ready)

    def test_stale_heartbeat_is_feed_unhealthy(self):
        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, 1_005, heartbeat_age_seconds=120)],
            PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertEqual(sample.cause, "feed_unhealthy")
        self.assertEqual(sample.lagging_provider_id, B)
        self.assertEqual(sample.shadow_provider_id, A)
        self.assertTrue(sample.shadow_would_be_ready)

    def test_integrity_blocked_feed_cannot_be_the_shadow(self):
        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, 900, integrity_blocked=True)],
            PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertEqual(sample.shadow_provider_id, A)

    def test_both_feeds_down_has_no_shadow(self):
        sample = classify_feed_sample(
            [feed(A, 1_000, connected=False),
             feed(B, 900, connected=False)], PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertIsNone(sample.shadow_provider_id)
        self.assertFalse(sample.shadow_would_be_ready)

    def test_missing_row_and_missing_slot_are_unprovable(self):
        sample = classify_feed_sample([feed(A, 1_000)], PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertEqual(sample.cause, "feed_unhealthy")
        self.assertEqual(sample.lagging_provider_id, B)

        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, None)], PAIR, now=NOW)
        self.assertFalse(sample.pair_healthy)
        self.assertEqual(sample.cause, "pair_unprovable")
        self.assertEqual(sample.shadow_provider_id, A)


class PlanEpisodeWriteTests(unittest.TestCase):
    def _sample(self, **overrides):
        base = classify_feed_sample(
            [feed(A, 487_132_633), feed(B, 487_124_053)], PAIR, now=NOW)
        return base

    def test_healthy_without_episode_writes_nothing(self):
        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, 1_005)], PAIR, now=NOW)
        action, fields = plan_episode_write(None, sample)
        self.assertEqual(action, "none")
        self.assertEqual(fields, {})

    def test_first_unhealthy_sample_opens_episode(self):
        action, fields = plan_episode_write(None, self._sample())
        self.assertEqual(action, "open")
        self.assertEqual(fields["cause"], "slot_dispersion")
        self.assertEqual(fields["lagging_provider_id"], B)
        self.assertEqual(fields["shadow_provider_id"], A)
        self.assertEqual(fields["samples"], 1)
        self.assertEqual(fields["shadow_ready_samples"], 1)
        self.assertEqual(fields["max_slot_dispersion"], 8_580)

    def test_open_episode_updates_and_tracks_peak(self):
        episode = {
            "id": 7, "samples": 3, "shadow_ready_samples": 3,
            "max_slot_dispersion": 8_580, "last_slot_dispersion": 8_580,
        }
        worse = classify_feed_sample(
            [feed(A, 487_140_000), feed(B, 487_124_053)], PAIR, now=NOW)
        action, fields = plan_episode_write(episode, worse)
        self.assertEqual(action, "update")
        self.assertEqual(fields["samples"], 4)
        self.assertEqual(fields["shadow_ready_samples"], 4)
        self.assertEqual(fields["max_slot_dispersion"], 15_947)
        self.assertEqual(fields["last_slot_dispersion"], 15_947)

    def test_recovery_closes_episode_without_counting_the_sample(self):
        episode = {
            "id": 7, "samples": 9, "shadow_ready_samples": 8,
            "max_slot_dispersion": 8_580, "last_slot_dispersion": 8_580,
        }
        sample = classify_feed_sample(
            [feed(A, 1_000), feed(B, 1_005)], PAIR, now=NOW)
        action, fields = plan_episode_write(episode, sample)
        self.assertEqual(action, "close")
        self.assertEqual(fields["samples"], 9)
        self.assertEqual(fields["ended_at"], NOW)


if __name__ == "__main__":
    unittest.main()
