import unittest

from collector.reconcile_provider_quorum import (
    collect_slot_samples,
    continuity_sample_plan,
    regression_watermark,
    require_live_pair,
    validate_reconciliation,
    validate_slot_continuity,
    validate_unresolved_alert_types,
)


class ProviderQuorumReconciliationTests(unittest.TestCase):
    def kwargs(self):
        return {
            "target_provider_id": "solana-public",
            "target_host": "api.mainnet.solana.com",
            "target_slot": 478_900_100,
            "target_last_observed_slot": 478_900_099,
            "peer_provider_id": "chainstack",
            "peer_host": "solana-mainnet.core.chainstack.com",
            "peer_slot": 478_900_102,
            "high_water_slot": 478_900_000,
            "peer_high_water_slot": 478_899_990,
            "peer_last_observed_slot": 478_900_101,
            "peer_integrity_blocked": False,
        }

    def test_accepts_two_distinct_finalized_rpc_slots_above_both_high_waters(self):
        self.assertEqual(validate_reconciliation(**self.kwargs()), 478_900_000)

    def test_rejects_same_provider_id(self):
        args = self.kwargs()
        args["peer_provider_id"] = args["target_provider_id"]
        with self.assertRaisesRegex(ValueError, "providers_must_be_independent"):
            validate_reconciliation(**args)

    def test_rejects_same_rpc_host(self):
        args = self.kwargs()
        args["peer_host"] = args["target_host"]
        with self.assertRaisesRegex(ValueError, "rpc_hosts_must_be_independent"):
            validate_reconciliation(**args)

    def test_rejects_blocked_independent_provider(self):
        args = self.kwargs()
        args["peer_integrity_blocked"] = True
        with self.assertRaisesRegex(ValueError, "independent_provider_integrity_blocked"):
            validate_reconciliation(**args)

    def test_accepts_blocked_peer_when_allowed(self):
        # Deadlock escape: both providers latched on slot regressions. The
        # slot proof still applies; only the witness-latch gate is relaxed.
        args = self.kwargs()
        args["peer_integrity_blocked"] = True
        args["peer_may_be_blocked"] = True
        self.assertEqual(validate_reconciliation(**args), 478_900_000)

    def test_rejects_slot_gap_above_tolerance(self):
        args = self.kwargs()
        args["peer_slot"] = args["target_slot"] + 33
        with self.assertRaisesRegex(ValueError, "independent_finalized_slot_gap_exceeded"):
            validate_reconciliation(**args)

    def test_rejects_target_rpc_below_target_high_water(self):
        args = self.kwargs()
        args["target_slot"] = args["high_water_slot"] - 1
        with self.assertRaisesRegex(ValueError, "independent_finalized_slots_below_provider_high_water"):
            validate_reconciliation(**args)

    def test_rejects_peer_rpc_below_peer_high_water(self):
        args = self.kwargs()
        args["peer_slot"] = args["peer_high_water_slot"] - 1
        with self.assertRaisesRegex(ValueError, "independent_finalized_slots_below_provider_high_water"):
            validate_reconciliation(**args)

    def test_rejects_target_checkpoint_behind_high_water(self):
        args = self.kwargs()
        args["target_last_observed_slot"] = args["high_water_slot"] - 1
        with self.assertRaisesRegex(ValueError, "target_provider_has_not_observed_its_high_water_slot"):
            validate_reconciliation(**args)

    def test_rejects_peer_checkpoint_behind_high_water(self):
        args = self.kwargs()
        args["peer_last_observed_slot"] = args["peer_high_water_slot"] - 1
        with self.assertRaisesRegex(ValueError, "independent_provider_has_not_observed_its_high_water_slot"):
            validate_reconciliation(**args)

    def test_allows_only_slot_regression_alerts(self):
        validate_unresolved_alert_types(["provider_slot_regression"])

    def test_rejects_manual_integrity_hold(self):
        with self.assertRaisesRegex(ValueError, "manual_or_unknown_integrity_hold_requires_separate_review"):
            validate_unresolved_alert_types(["manual_integrity_hold"])

    def test_rejects_mixed_regression_and_manual_hold(self):
        with self.assertRaisesRegex(ValueError, "manual_or_unknown_integrity_hold_requires_separate_review"):
            validate_unresolved_alert_types(["provider_slot_regression", "manual_integrity_hold"])

    def test_rejects_missing_unresolved_alert(self):
        with self.assertRaisesRegex(ValueError, "unresolved_provider_integrity_alert_missing"):
            validate_unresolved_alert_types([])


class SlotContinuityTests(unittest.IsolatedAsyncioTestCase):
    def samples(self, start=479_000_000):
        return [(start + index * 40, start + index * 40 + 2) for index in range(11)]

    def test_plan_covers_the_requested_minutes(self):
        count, interval = continuity_sample_plan(5)
        self.assertEqual((count, interval), (11, 30))
        self.assertEqual((count - 1) * interval, 5 * 60)
        with self.assertRaisesRegex(ValueError, "observation_minutes_out_of_range"):
            continuity_sample_plan(1)

    def test_monotonic_agreeing_window_passes_the_regression_watermark(self):
        samples = self.samples()
        watermark = regression_watermark([477_989_433])
        last = validate_slot_continuity(
            samples, max_slot_gap=32, minimum_samples=11, watermark_slot=watermark,
        )
        self.assertEqual(last, samples[-1])

    def test_one_sample_cannot_clear_a_latch(self):
        with self.assertRaisesRegex(ValueError, "slot_continuity_window_too_short"):
            validate_slot_continuity(
                [(479_000_100, 479_000_100)],
                max_slot_gap=32, minimum_samples=1, watermark_slot=1,
            )

    def test_regression_during_the_window_fails_closed(self):
        samples = self.samples()
        samples[4] = (samples[3][0] - 5, samples[3][1] - 5)
        with self.assertRaisesRegex(ValueError, "target_slot_regressed_during_observation"):
            validate_slot_continuity(
                samples, max_slot_gap=32, minimum_samples=11, watermark_slot=1,
            )

    def test_stuck_provider_is_not_advancing(self):
        stuck = [(479_000_000, 479_000_001)] * 11
        with self.assertRaisesRegex(ValueError, "slot_continuity_did_not_advance"):
            validate_slot_continuity(
                stuck, max_slot_gap=32, minimum_samples=11, watermark_slot=1,
            )

    def test_samples_below_the_alert_watermark_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "slot_continuity_below_regression_watermark"):
            validate_slot_continuity(
                self.samples(100), max_slot_gap=32, minimum_samples=11, watermark_slot=477_989_433,
            )

    def test_provider_disagreement_beyond_the_gap_is_rejected(self):
        samples = self.samples()
        samples[2] = (samples[2][0], samples[2][0] + 33)
        with self.assertRaisesRegex(ValueError, "independent_slot_gap_exceeded"):
            validate_slot_continuity(
                samples, max_slot_gap=32, minimum_samples=11, watermark_slot=1,
            )

    def test_live_pair_rejects_a_blocked_or_disconnected_witness(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        feeds = {
            "solana-public": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
            "chainstack": {
                "enabled": True, "connected": False, "integrity_blocked": False,
                "last_heartbeat_at": now,
            },
        }
        with self.assertRaisesRegex(ValueError, "independent_provider_not_healthy"):
            require_live_pair(feeds, "solana-public", "chainstack", now, 120)

    def test_live_pair_rejects_blocked_witness_by_default(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        feeds = {
            "solana-public": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
            "publicnode": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
        }
        with self.assertRaisesRegex(ValueError, "independent_provider_not_healthy"):
            require_live_pair(feeds, "solana-public", "publicnode", now, 120)

    def test_live_pair_accepts_blocked_witness_when_allowed(self):
        # The Dec 2026 deadlock: both providers blocked, both fresh/connected.
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        feeds = {
            "solana-public": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
            "publicnode": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
        }
        require_live_pair(
            feeds, "solana-public", "publicnode", now, 120, allow_blocked_peer=True,
        )

    def test_live_pair_rejects_disconnected_witness_even_when_allowed(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        feeds = {
            "solana-public": {
                "enabled": True, "connected": True, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
            "publicnode": {
                "enabled": True, "connected": False, "integrity_blocked": True,
                "last_heartbeat_at": now,
            },
        }
        with self.assertRaisesRegex(ValueError, "independent_provider_not_healthy"):
            require_live_pair(
                feeds, "solana-public", "publicnode", now, 120, allow_blocked_peer=True,
            )

    async def test_collector_aborts_when_a_sample_read_fails(self):
        async def fail_sample():
            raise RuntimeError("rpc_http_403_forbidden")

        async def no_sleep(_seconds):
            return None

        with self.assertRaisesRegex(RuntimeError, "rpc_http_403_forbidden"):
            await collect_slot_samples(
                fail_sample, sample_count=5, interval_seconds=30, sleep=no_sleep,
            )


if __name__ == "__main__":
    unittest.main()
