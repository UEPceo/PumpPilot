import unittest

from collector.reconcile_provider_quorum import (
    validate_reconciliation, validate_three_provider_reconciliation,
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

    def three_provider_inputs(self):
        target = {
            "provider_id": "solana-public", "host": "api.mainnet.solana.com",
            "slot": 478_900_100, "last_observed_slot": 478_900_099,
            "high_water_slot": 478_900_000,
        }
        peers = [
            {"provider_id": "chainstack", "host": "solana-mainnet.core.chainstack.com",
             "slot": 478_900_102, "high_water_slot": 478_899_990,
             "last_observed_slot": 478_900_101, "integrity_blocked": False},
            {"provider_id": "alchemy", "host": "solana-mainnet.g.alchemy.com",
             "slot": 478_900_101, "high_water_slot": 478_900_010,
             "last_observed_slot": 478_900_100, "integrity_blocked": False},
        ]
        return target, peers

    def test_reconciles_target_only_when_both_other_providers_agree(self):
        target, peers = self.three_provider_inputs()
        self.assertEqual(
            validate_three_provider_reconciliation(target=target, peers=peers),
            target["high_water_slot"],
        )

    def test_rejects_reconciliation_when_either_independent_peer_is_blocked(self):
        target, peers = self.three_provider_inputs()
        peers[1]["integrity_blocked"] = True
        with self.assertRaisesRegex(ValueError, "independent_provider_integrity_blocked"):
            validate_three_provider_reconciliation(target=target, peers=peers)

    def test_rejects_reconciliation_when_peer_slots_disagree(self):
        target, peers = self.three_provider_inputs()
        peers[1]["slot"] = peers[0]["slot"] + 33
        with self.assertRaisesRegex(ValueError, "independent_finalized_slot_gap_exceeded"):
            validate_three_provider_reconciliation(target=target, peers=peers)

    def test_rejects_reconciliation_with_only_one_peer(self):
        target, peers = self.three_provider_inputs()
        with self.assertRaisesRegex(ValueError, "two_independent_reconciliation_peers_required"):
            validate_three_provider_reconciliation(target=target, peers=peers[:1])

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


if __name__ == "__main__":
    unittest.main()
