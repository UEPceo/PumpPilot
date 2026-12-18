"""Alchemy witness (PR 3) plus the pre-existing reconcile tests.

The witness is an extra column of proof sampled alongside the A/B pair:
it must advance monotonically, stay within the slot gap of both providers
and sit past the watermark, or the run fails closed. It never replaces
the peer, and without the flag the run never touches C.
"""
import hashlib
import json
import os
import unittest
from unittest.mock import patch

import aiohttp

from collector.alchemy_tiebreak import (
    GET_SLOT_CU,
    reset_tiebreak_state_for_tests,
)
from collector.reconcile_provider_quorum import (
    WitnessRpcUnavailableError,
    build_evidence_reference,
    build_slot_sampler,
    collect_slot_samples,
    continuity_sample_plan,
    regression_watermark,
    require_live_pair,
    resolve_witness_provider,
    validate_reconciliation,
    validate_slot_continuity,
    validate_unresolved_alert_types,
    validate_witness_continuity,
    witness_confirmed_slot,
    witness_evidence_fields,
)
from collector.rpc_rate_limit import reset_provider_rate_limits_for_tests

WITNESS_ENV = {
    "SOLANA_PROVIDER_A_ID": "solana-public",
    "SOLANA_PROVIDER_A_HTTP": "https://api.mainnet-beta.solana.com",
    "SOLANA_PROVIDER_B_ID": "publicnode",
    "SOLANA_PROVIDER_B_HTTP": "https://solana-rpc.publicnode.com",
    "SOLANA_PROVIDER_C_ID": "alchemy",
    "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/test-key",
    "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
}

TARGET_HOST = "api.mainnet-beta.solana.com"
PEER_HOST = "solana-rpc.publicnode.com"



# The production Alchemy gate floors pacing at 5 s; tests patch the
# constant (never env, which cannot lower it) to stay fast.
_ALCHEMY_PACING_PATCH = None


def setUpModule():
    global _ALCHEMY_PACING_PATCH
    _ALCHEMY_PACING_PATCH = patch(
        "collector.rpc_rate_limit.ALCHEMY_MIN_INTERVAL_SECONDS", 0.05)
    _ALCHEMY_PACING_PATCH.start()


def tearDownModule():
    _ALCHEMY_PACING_PATCH.stop()


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status = status
        self._body = body if body is not None else {}
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def json(self, content_type=None):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.posts = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.posts.append((url, json))
        if not self._responses:
            return FakeResponse(body={"result": None})
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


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


class WitnessContinuityTests(unittest.TestCase):
    def windows(self, start=479_000_000, step=40):
        target = [start + index * step for index in range(11)]
        peer = [start + index * step + 2 for index in range(11)]
        witness = [start + index * step + 1 for index in range(11)]
        return target, peer, witness

    def check(self, target, peer, witness, **kwargs):
        kwargs.setdefault("max_slot_gap", 32)
        kwargs.setdefault("minimum_samples", 11)
        kwargs.setdefault("watermark_slot", 1)
        return validate_witness_continuity(
            witness, target_slots=target, peer_slots=peer, **kwargs,
        )

    def test_monotonic_advancing_witness_within_gap_confirms(self):
        target, peer, witness = self.windows()
        first, last = self.check(target, peer, witness)
        self.assertEqual((first, last), (witness[0], witness[-1]))

    def test_witness_regression_fails_closed(self):
        # A small step keeps the regressed sample inside the gap of both
        # providers, so the regression itself is what fails the window.
        target, peer, witness = self.windows(step=10)
        witness[4] = witness[3] - 5
        with self.assertRaisesRegex(ValueError, "witness_slot_regressed_during_observation"):
            self.check(target, peer, witness)

    def test_stuck_witness_did_not_advance(self):
        # Flat windows for all three columns stay inside the gap, so only
        # the did-not-advance branch can fire.
        start = 479_000_000
        target = [start] * 11
        peer = [start + 2] * 11
        witness = [start + 1] * 11
        with self.assertRaisesRegex(ValueError, "witness_slot_continuity_did_not_advance"):
            self.check(target, peer, witness)

    def test_witness_below_watermark_fails_closed(self):
        target, peer, witness = self.windows(start=100)
        with self.assertRaisesRegex(ValueError, "witness_slot_below_regression_watermark"):
            self.check(target, peer, witness, watermark_slot=477_989_433)

    def test_witness_outside_gap_against_target_fails_closed(self):
        target, peer, witness = self.windows()
        witness[2] = target[2] + 33
        with self.assertRaisesRegex(ValueError, "witness_slot_gap_exceeded"):
            self.check(target, peer, witness)

    def test_witness_outside_gap_against_peer_fails_closed(self):
        target, peer, witness = self.windows()
        witness[2] = peer[2] - 33
        with self.assertRaisesRegex(ValueError, "witness_slot_gap_exceeded"):
            self.check(target, peer, witness)

    def test_incomplete_witness_window_fails_closed(self):
        target, peer, witness = self.windows()
        with self.assertRaisesRegex(ValueError, "witness_slot_continuity_window_incomplete"):
            self.check(target[:4], peer[:4], witness[:4])

    def test_non_integer_witness_slot_is_invalid(self):
        target, peer, witness = self.windows()
        witness[2] = "479000080"
        with self.assertRaisesRegex(ValueError, "witness_slot_invalid"):
            self.check(target, peer, witness)

    def test_minimum_samples_below_five_is_too_short(self):
        target, peer, witness = self.windows()
        with self.assertRaisesRegex(ValueError, "witness_slot_continuity_window_too_short"):
            self.check(target, peer, witness, minimum_samples=1)


class WitnessEvidenceTests(unittest.TestCase):
    def test_evidence_fields_carry_first_last_and_max_gap(self):
        target = [479_000_000 + index * 40 for index in range(11)]
        peer = [479_000_000 + index * 40 + 2 for index in range(11)]
        witness = [479_000_000 + index * 40 + 5 for index in range(11)]
        fields = witness_evidence_fields(
            "alchemy", "solana-mainnet.g.alchemy.com", witness,
            target_slots=target, peer_slots=peer,
        )
        self.assertEqual(fields, {
            "witness_provider_id": "alchemy",
            "witness_rpc_host": "solana-mainnet.g.alchemy.com",
            "witness_confirmed_slot_first": witness[0],
            "witness_confirmed_slot_last": witness[-1],
            "witness_max_slot_gap": 5,
        })

    def test_witness_bearing_evidence_reference_stays_within_limit(self):
        evidence = {
            "kind": "confirmed_slot_continuity_integrity_reconciliation",
            "target_provider_id": "solana-public",
            "target_rpc_host": "api.mainnet-beta.solana.com",
            "target_confirmed_slot_first": 479_000_000,
            "target_confirmed_slot_last": 479_000_400,
            "independent_provider_id": "publicnode",
            "independent_rpc_host": "solana-rpc.publicnode.com",
            "independent_confirmed_slot_first": 479_000_002,
            "independent_confirmed_slot_last": 479_000_402,
            "sample_count": 11,
            "observation_minutes": 5,
            "regression_watermark_slot": 478_999_000,
            "verified_slot": 479_000_400,
            "max_slot_gap": 2,
            "commitment": "confirmed",
            "allow_blocked_peer": False,
            "independent_provider_blocked_at_reconciliation": False,
            "verified_at": "2026-12-10T22:00:00+00:00",
            "witness_provider_id": "alchemy",
            "witness_rpc_host": "solana-mainnet.g.alchemy.com",
            "witness_confirmed_slot_first": 479_000_001,
            "witness_confirmed_slot_last": 479_000_401,
            "witness_max_slot_gap": 5,
        }
        evidence_hash, reference = build_evidence_reference(evidence)
        self.assertEqual(
            evidence_hash,
            hashlib.sha256(
                json.dumps(evidence, sort_keys=True, separators=(",", ":"), default=str)
                .encode("utf-8")
            ).hexdigest(),
        )
        self.assertTrue(reference.startswith(f"sha256:{evidence_hash};"))
        self.assertLessEqual(len(reference), 1024)

    def test_oversized_evidence_reference_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "integrity_evidence_reference_too_long"):
            build_evidence_reference({"padding": "x" * 2000})


class ResolveWitnessProviderTests(unittest.TestCase):
    def test_no_flag_is_inert_without_touching_c(self):
        self.assertIsNone(resolve_witness_provider(
            None, target_host=TARGET_HOST, peer_host=PEER_HOST, environ=dict(WITNESS_ENV),
        ))

    def test_flag_resolves_the_configured_tiebreaker(self):
        self.assertEqual(
            resolve_witness_provider(
                "alchemy", target_host=TARGET_HOST, peer_host=PEER_HOST,
                environ=dict(WITNESS_ENV),
            ),
            (
                "alchemy",
                "https://solana-mainnet.g.alchemy.com/v2/test-key",
                "solana-mainnet.g.alchemy.com",
            ),
        )

    def test_flag_naming_another_provider_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "witness_provider_must_be_tiebreaker"):
            resolve_witness_provider(
                "publicnode", target_host=TARGET_HOST, peer_host=PEER_HOST,
                environ=dict(WITNESS_ENV),
            )

    def test_flag_with_c_absent_fails_closed(self):
        env = {k: v for k, v in WITNESS_ENV.items() if not k.startswith("SOLANA_PROVIDER_C_")}
        with self.assertRaisesRegex(ValueError, "witness_provider_not_configured"):
            resolve_witness_provider(
                "alchemy", target_host=TARGET_HOST, peer_host=PEER_HOST, environ=env,
            )

    def test_witness_host_shared_with_the_pair_fails_closed(self):
        env = dict(WITNESS_ENV)
        env["SOLANA_PROVIDER_C_HTTP"] = "https://api.mainnet-beta.solana.com/v2/test-key"
        with self.assertRaisesRegex(ValueError, "witness_rpc_host_must_be_independent"):
            resolve_witness_provider(
                "alchemy", target_host=TARGET_HOST, peer_host=PEER_HOST, environ=env,
            )


class WitnessSlotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()
        self._env_patch = patch.dict(os.environ, WITNESS_ENV, clear=True)
        self._env_patch.start()

    def tearDown(self):
        self._env_patch.stop()
        reset_tiebreak_state_for_tests()
        reset_provider_rate_limits_for_tests()

    def _slot_response(self, slot):
        return FakeResponse(body={"result": slot})

    async def test_witness_read_returns_the_confirmed_slot(self):
        session = FakeSession([self._slot_response(479_000_100)])
        slot = await witness_confirmed_slot(
            session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
        )
        self.assertEqual(slot, 479_000_100)
        self.assertEqual(session.posts[0][1]["method"], "getSlot")
        self.assertEqual(
            session.posts[0][1]["params"], [{"commitment": "confirmed"}],
        )

    async def test_witness_429_fails_closed(self):
        session = FakeSession([
            FakeResponse(status=429, body={}, headers={"Retry-After": "1"}),
        ])
        with self.assertRaisesRegex(
            WitnessRpcUnavailableError, "witness_rpc_unavailable",
        ):
            await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )

    async def test_witness_401_fails_closed(self):
        session = FakeSession([FakeResponse(status=401, body={})])
        with self.assertRaisesRegex(
            WitnessRpcUnavailableError, "witness_rpc_unavailable",
        ):
            await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )

    async def test_witness_rpc_error_fails_closed(self):
        session = FakeSession([FakeResponse(body={"error": {"code": -32600}})])
        with self.assertRaisesRegex(
            WitnessRpcUnavailableError, "witness_rpc_unavailable",
        ):
            await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )

    async def test_witness_null_result_fails_closed(self):
        session = FakeSession([FakeResponse(body={"result": None})])
        with self.assertRaisesRegex(
            WitnessRpcUnavailableError, "witness_rpc_unavailable",
        ):
            await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )

    async def test_witness_transport_failure_fails_closed(self):
        session = FakeSession([aiohttp.ClientError("boom")])
        with self.assertRaisesRegex(
            WitnessRpcUnavailableError, "witness_rpc_unavailable",
        ):
            await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )

    async def test_witness_budget_exhaustion_fails_closed_without_http(self):
        with patch.dict(os.environ, {"SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET": "20"}):
            session = FakeSession([self._slot_response(479_000_100)])
            slot = await witness_confirmed_slot(
                session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
            )
            self.assertEqual(slot, 479_000_100)
            self.assertEqual(len(session.posts), 1)
            with self.assertRaisesRegex(
                WitnessRpcUnavailableError, "witness_monthly_cu_budget_exceeded",
            ):
                await witness_confirmed_slot(
                    session, "https://solana-mainnet.g.alchemy.com/v2/test-key",
                )
            self.assertEqual(len(session.posts), 1)

    async def test_sampler_without_witness_reads_only_the_pair(self):
        session = FakeSession([
            self._slot_response(479_000_100),
            self._slot_response(479_000_102),
        ])
        sample_slot = build_slot_sampler(
            session,
            "https://api.mainnet-beta.solana.com",
            "https://solana-rpc.publicnode.com",
        )
        sample = await sample_slot()
        self.assertEqual(sample, (479_000_100, 479_000_102))
        self.assertEqual(len(session.posts), 2)

    async def test_sampler_with_witness_reads_all_three(self):
        session = FakeSession([
            self._slot_response(479_000_100),
            self._slot_response(479_000_102),
            self._slot_response(479_000_101),
        ])
        sample_slot = build_slot_sampler(
            session,
            "https://api.mainnet-beta.solana.com",
            "https://solana-rpc.publicnode.com",
            "https://solana-mainnet.g.alchemy.com/v2/test-key",
        )
        sample = await sample_slot()
        self.assertEqual(sample, (479_000_100, 479_000_102, 479_000_101))
        self.assertEqual(len(session.posts), 3)
        self.assertEqual(
            session.posts[2][0], "https://solana-mainnet.g.alchemy.com/v2/test-key",
        )

    async def test_collect_slot_samples_accepts_three_tuples(self):
        async def sample_slot():
            return (479_000_100, 479_000_102, 479_000_101)

        async def no_sleep(_seconds):
            return None

        samples = await collect_slot_samples(
            sample_slot, sample_count=5, interval_seconds=30, sleep=no_sleep,
        )
        self.assertEqual(len(samples), 5)
        self.assertTrue(all(len(sample) == 3 for sample in samples))


if __name__ == "__main__":
    unittest.main()
