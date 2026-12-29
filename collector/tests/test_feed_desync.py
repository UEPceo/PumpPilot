"""Feed desync episodes + micro-regime degraded mode (migration 173).

The degraded envelope is the bounded micro proposal of
docs/FEED_DESYNC_DEGRADED_MODE.md as activated by the operator on
2026-12-29: cause slot_dispersion, dispersion <= 64, duration
<= 10 min, unique shadow feed for >= 5 consecutive cycles, no
integrity block on either feed. These tests drive the pure planner
cycle by cycle and the async cycle against a fake connection; the
mode prepares observation readiness only and never authorizes
evidence (shadow_authorizes stays pinned FALSE in the schema).
"""
import asyncio
from datetime import datetime, timedelta, timezone
import unittest

from collector.feed_desync import (
    DEGRADED_EXIT_DISPERSION, DEGRADED_EXIT_DURATION,
    DEGRADED_EXIT_INTEGRITY_SEEN, DEGRADED_EXIT_MODE_DISABLED,
    DEGRADED_EXIT_PAIR_RECOVERED, DEGRADED_EXIT_SHADOW_CHANGED,
    DEGRADED_EXIT_SHADOW_FROZEN, DEGRADED_EXIT_SHADOW_INTEGRITY,
    DEGRADED_EXIT_SHADOW_LOST,
    classify_feed_sample, feed_desync_cycle,
    load_feed_degraded_micro_enabled, plan_episode_write,
    read_degraded_micro_state, _degraded_reconciliation,
)

A = "publicnode"
B = "solana-public"
PAIR = (A, B)
T0 = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)


def feed(pid, slot, at, *, stale=False, blocked=False):
    return {
        "provider_id": pid, "enabled": True, "connected": not stale,
        "integrity_blocked": blocked,
        "last_heartbeat_at": at - timedelta(seconds=120 if stale else 2),
        "last_slot": slot,
    }


def micro_feeds(at, a_slot=1000, b_slot=1050):
    """Both feeds fresh, B ahead by 50 slots: a micro episode."""
    return [feed(A, a_slot, at), feed(B, b_slot, at)]


def sample(feeds, at):
    return classify_feed_sample(feeds, PAIR, now=at)


class PlannerDriver:
    """Feeds planner outputs back in as the next open episode."""

    def __init__(self):
        self.episode = None
        self.next_id = 1

    def step(self, feeds, at, *, enabled=True):
        current = sample(feeds, at)
        action, fields = plan_episode_write(
            self.episode, current, degraded_micro_enabled=enabled)
        fields.pop("_degraded_event", None)
        if action == "open":
            self.episode = {
                "id": self.next_id, "started_at": fields["started_at"],
                "cause": fields["cause"],
                "lagging_provider_id": fields["lagging_provider_id"],
                "shadow_provider_id": fields["shadow_provider_id"],
                "samples": fields["samples"],
                "shadow_ready_samples": fields["shadow_ready_samples"],
                "max_slot_dispersion": fields["max_slot_dispersion"],
                "last_slot_dispersion": fields["last_slot_dispersion"],
                "degraded_active": False, "degraded_provider_id": None,
                "degraded_entered_at": None, "degraded_exited_at": None,
                "degraded_exit_reason": None,
                "degraded_barred": fields["degraded_barred"],
                "degraded_barred_reason": fields["degraded_barred_reason"],
                "degraded_cycles": 0,
                "degraded_shadow_streak": fields["degraded_shadow_streak"],
                "degraded_last_shadow_slot":
                    fields["degraded_last_shadow_slot"],
                "degraded_frozen_cycles": 0,
                "degraded_reconciliation": None,
            }
            self.next_id += 1
        elif action == "update":
            self.episode.update({
                key: fields[key] for key in (
                    "samples", "shadow_ready_samples", "max_slot_dispersion",
                    "last_slot_dispersion", "lagging_provider_id",
                    "shadow_provider_id", "degraded_active",
                    "degraded_provider_id", "degraded_entered_at",
                    "degraded_exited_at", "degraded_exit_reason",
                    "degraded_barred", "degraded_barred_reason",
                    "degraded_cycles", "degraded_shadow_streak",
                    "degraded_last_shadow_slot", "degraded_frozen_cycles")
            })
        elif action == "close":
            closed = dict(self.episode)
            closed.update({
                "degraded_active": fields["degraded_active"],
                "degraded_exited_at": fields["degraded_exited_at"],
                "degraded_exit_reason": fields["degraded_exit_reason"],
                "degraded_reconciliation": fields["degraded_reconciliation"],
            })
            self.episode = None
            return action, closed
        return action, fields


def drive_micro(driver, cycles, start_cycle=0, **feed_kwargs):
    """Run `cycles` micro samples 60 s apart; return last fields."""
    fields = None
    for i in range(cycles):
        at = T0 + timedelta(seconds=60 * (start_cycle + i))
        _action, fields = driver.step(micro_feeds(at, **feed_kwargs), at)
    return fields


class ClassifyTests(unittest.TestCase):
    def test_integrity_blocked_ids_reported(self):
        current = sample(
            [feed(A, 1000, T0), feed(B, 1050, T0, blocked=True)], T0)
        self.assertEqual(current.integrity_blocked_ids, (B,))
        self.assertEqual(current.cause, "slot_dispersion")

    def test_config_loader_fail_closed(self):
        self.assertTrue(load_feed_degraded_micro_enabled(
            {"COLLECTOR_FEED_DEGRADED_MICRO_ENABLED": "true"}))
        self.assertFalse(load_feed_degraded_micro_enabled({}))
        with self.assertRaisesRegex(
                RuntimeError, "feed_degraded_micro_enabled_invalid"):
            load_feed_degraded_micro_enabled(
                {"COLLECTOR_FEED_DEGRADED_MICRO_ENABLED": "yes"})


class EntryTests(unittest.TestCase):
    def test_entry_after_five_consecutive_shadow_cycles(self):
        driver = PlannerDriver()
        drive_micro(driver, 4)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(driver.episode["degraded_shadow_streak"], 4)
        drive_micro(driver, 1, start_cycle=4)
        self.assertTrue(driver.episode["degraded_active"])
        self.assertEqual(driver.episode["degraded_provider_id"], B)
        self.assertEqual(driver.episode["degraded_cycles"], 1)
        drive_micro(driver, 1, start_cycle=5)
        self.assertEqual(driver.episode["degraded_cycles"], 2)

    def test_no_entry_when_dispersion_over_64_bars_episode(self):
        driver = PlannerDriver()
        drive_micro(driver, 7, a_slot=1000, b_slot=1100)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertTrue(driver.episode["degraded_barred"])
        self.assertEqual(
            driver.episode["degraded_barred_reason"],
            DEGRADED_EXIT_DISPERSION)

    def test_no_entry_for_feed_unhealthy_cause(self):
        driver = PlannerDriver()
        for i in range(7):
            at = T0 + timedelta(seconds=60 * i)
            # Dispersion provable and small, but B's heartbeat is
            # stale: the episode cause is feed_unhealthy, not micro.
            driver.step(
                [feed(A, 1000, at), feed(B, 1010, at, stale=True)], at)
        self.assertIsNotNone(driver.episode)
        self.assertEqual(driver.episode["cause"], "feed_unhealthy")
        self.assertFalse(driver.episode["degraded_active"])

    def test_integrity_block_bars_episode_permanently(self):
        driver = PlannerDriver()
        drive_micro(driver, 2)
        at = T0 + timedelta(seconds=120)
        driver.step(
            [feed(A, 1000, at), feed(B, 1050, at, blocked=True)], at)
        self.assertTrue(driver.episode["degraded_barred"])
        self.assertEqual(
            driver.episode["degraded_barred_reason"],
            DEGRADED_EXIT_INTEGRITY_SEEN)
        drive_micro(driver, 5, start_cycle=3)
        self.assertFalse(driver.episode["degraded_active"])

    def test_episode_older_than_ten_minutes_is_barred(self):
        driver = PlannerDriver()
        drive_micro(driver, 2)
        late = T0 + timedelta(seconds=601)
        driver.step(micro_feeds(late), late)
        self.assertTrue(driver.episode["degraded_barred"])
        self.assertEqual(
            driver.episode["degraded_barred_reason"],
            DEGRADED_EXIT_DURATION)
        self.assertFalse(driver.episode["degraded_active"])

    def test_streak_resets_when_shadow_changes(self):
        driver = PlannerDriver()
        drive_micro(driver, 3)  # shadow B
        at = T0 + timedelta(seconds=180)
        driver.step(micro_feeds(at, a_slot=1100, b_slot=1050), at)
        self.assertEqual(driver.episode["degraded_shadow_streak"], 1)
        self.assertFalse(driver.episode["degraded_active"])


class ExitTests(unittest.TestCase):
    def entered_driver(self):
        driver = PlannerDriver()
        drive_micro(driver, 5)
        assert driver.episode["degraded_active"]
        return driver

    def test_exit_on_dispersion_spike_is_permanent(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=300)
        driver.step(micro_feeds(at, a_slot=1000, b_slot=1080), at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"], DEGRADED_EXIT_DISPERSION)
        self.assertTrue(driver.episode["degraded_barred"])
        drive_micro(driver, 5, start_cycle=6)
        self.assertFalse(driver.episode["degraded_active"])

    def test_exit_on_duration_limit(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=601)
        driver.step(micro_feeds(at), at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"], DEGRADED_EXIT_DURATION)

    def test_exit_on_shadow_slot_freeze(self):
        driver = PlannerDriver()
        for i in range(5):  # entry at the 5th cycle, B at 1050
            at = T0 + timedelta(seconds=60 * i)
            driver.step(micro_feeds(at, a_slot=1000, b_slot=1050), at)
        self.assertTrue(driver.episode["degraded_active"])
        # B's slot frozen at 1050 while A creeps up (dispersion
        # 45, 40, 35: still a pair failure, B still the leader).
        for i, a_slot in enumerate((1005, 1010, 1015), start=5):
            at = T0 + timedelta(seconds=60 * i)
            driver.step(micro_feeds(at, a_slot=a_slot, b_slot=1050), at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"],
            DEGRADED_EXIT_SHADOW_FROZEN)

    def test_exit_on_shadow_integrity_block(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=300)
        driver.step(
            [feed(A, 1000, at), feed(B, 1050, at, blocked=True)], at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"],
            DEGRADED_EXIT_SHADOW_INTEGRITY)

    def test_exit_on_shadow_changed(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=300)
        driver.step(micro_feeds(at, a_slot=1100, b_slot=1050), at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"],
            DEGRADED_EXIT_SHADOW_CHANGED)

    def test_exit_on_shadow_lost(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=300)
        driver.step(
            [feed(A, 1000, at, stale=True),
             feed(B, 1050, at, stale=True)], at)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"], DEGRADED_EXIT_SHADOW_LOST)

    def test_mode_disabled_forces_exit(self):
        driver = self.entered_driver()
        at = T0 + timedelta(seconds=300)
        driver.step(micro_feeds(at), at, enabled=False)
        self.assertFalse(driver.episode["degraded_active"])
        self.assertEqual(
            driver.episode["degraded_exit_reason"],
            DEGRADED_EXIT_MODE_DISABLED)


class CloseAndReconciliationTests(unittest.TestCase):
    def test_close_pair_recovered_reconciliation_confirmed(self):
        driver = PlannerDriver()
        drive_micro(driver, 6)  # entered at cycle 5, one more degraded
        at = T0 + timedelta(seconds=360)
        action, closed = driver.step(
            micro_feeds(at, a_slot=1045, b_slot=1050), at)
        self.assertEqual(action, "close")
        self.assertEqual(
            closed["degraded_exit_reason"], DEGRADED_EXIT_PAIR_RECOVERED)
        self.assertEqual(closed["degraded_reconciliation"], "confirmed")

    def test_close_reconciliation_diverged(self):
        driver = PlannerDriver()
        drive_micro(driver, 5)
        at = T0 + timedelta(seconds=300)
        # Pair recovers far ahead of the shadow feed's last recorded
        # position: the recovered pair does not confirm the
        # single-feed view within the pair bound.
        action, closed = driver.step(
            micro_feeds(at, a_slot=1200, b_slot=1195), at)
        self.assertEqual(action, "close")
        self.assertEqual(closed["degraded_reconciliation"], "diverged")

    def test_reconciliation_unprovable_without_slots(self):
        prev = {
            "degraded_entered_at": T0, "degraded_provider_id": B,
            "degraded_last_shadow_slot": None,
            "degraded_reconciliation": None,
        }
        current = sample(micro_feeds(T0), T0)
        self.assertEqual(
            _degraded_reconciliation(prev, current), "unprovable")

    def test_episode_without_degraded_has_no_reconciliation(self):
        driver = PlannerDriver()
        drive_micro(driver, 2)
        at = T0 + timedelta(seconds=120)
        action, closed = driver.step(
            micro_feeds(at, a_slot=1045, b_slot=1050), at)
        self.assertEqual(action, "close")
        self.assertIsNone(closed["degraded_reconciliation"])
        self.assertIsNone(closed["degraded_exit_reason"])


class FakeCycleConnection:
    """Minimal asyncpg-shaped fake driving feed_desync_cycle."""

    def __init__(self):
        self.feeds = []
        self.episode = None
        self.next_id = 41
        self.now = T0

    async def fetch(self, sql, *args):
        return self.feeds

    async def fetchrow(self, sql, *args):
        if "degraded_active IS TRUE" in sql:
            if self.episode and self.episode["degraded_active"]:
                return dict(self.episode)
            return None
        return self.episode

    async def fetchval(self, sql, *args):
        (started_at, cause, lagging, shadow, samples, shadow_ready,
         max_d, last_d, lagging_slot, healthy_slot, barred,
         barred_reason, streak, last_shadow_slot) = args
        self.episode = {
            "id": self.next_id, "started_at": started_at, "cause": cause,
            "lagging_provider_id": lagging, "shadow_provider_id": shadow,
            "samples": samples, "shadow_ready_samples": shadow_ready,
            "max_slot_dispersion": max_d, "last_slot_dispersion": last_d,
            "degraded_active": False, "degraded_provider_id": None,
            "degraded_entered_at": None, "degraded_exited_at": None,
            "degraded_exit_reason": None, "degraded_barred": barred,
            "degraded_barred_reason": barred_reason, "degraded_cycles": 0,
            "degraded_shadow_streak": streak,
            "degraded_last_shadow_slot": last_shadow_slot,
            "degraded_frozen_cycles": 0, "degraded_reconciliation": None,
            "updated_at": self.now,
        }
        self.next_id += 1
        return self.episode["id"]

    async def execute(self, sql, *args):
        if "ended_at = $2" in sql:
            self.episode = None
            return "UPDATE 1"
        (episode_id, samples, shadow_ready, max_d, last_d, lagging,
         shadow, lagging_slot, healthy_slot, d_active, d_provider,
         d_entered, d_exited, d_reason, d_barred, d_barred_reason,
         d_cycles, d_streak, d_last_slot, d_frozen) = args
        self.episode.update({
            "samples": samples, "shadow_ready_samples": shadow_ready,
            "max_slot_dispersion": max_d, "last_slot_dispersion": last_d,
            "lagging_provider_id": lagging, "shadow_provider_id": shadow,
            "degraded_active": d_active, "degraded_provider_id": d_provider,
            "degraded_entered_at": d_entered,
            "degraded_exited_at": d_exited, "degraded_exit_reason": d_reason,
            "degraded_barred": d_barred,
            "degraded_barred_reason": d_barred_reason,
            "degraded_cycles": d_cycles, "degraded_shadow_streak": d_streak,
            "degraded_last_shadow_slot": d_last_slot,
            "degraded_frozen_cycles": d_frozen,
            "updated_at": self.now,
        })
        return "UPDATE 1"


class CycleIntegrationTests(unittest.TestCase):
    def test_cycle_persists_entry_and_state_read(self):
        conn = FakeCycleConnection()
        for i in range(5):
            at = T0 + timedelta(seconds=60 * i)
            conn.now = at
            conn.feeds = micro_feeds(at)
            action = asyncio.run(feed_desync_cycle(
                conn, PAIR, now=at, degraded_micro_enabled=True))
            self.assertIn(action, ("open", "update"))
        self.assertTrue(conn.episode["degraded_active"])
        state = asyncio.run(read_degraded_micro_state(
            conn, now=T0 + timedelta(seconds=240)))
        self.assertTrue(state["active"])
        self.assertEqual(state["provider_id"], B)
        stale = asyncio.run(read_degraded_micro_state(
            conn, now=T0 + timedelta(seconds=240 + 1000)))
        self.assertFalse(stale["active"])


if __name__ == "__main__":
    unittest.main()
