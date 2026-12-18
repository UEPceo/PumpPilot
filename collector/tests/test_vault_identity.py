"""Dual-RPC vault exclusion from holder concentration (2026-12-18).

Proven identity excludes the venue vault from top1/5/10 and the
related bound; anything unproven counts it exactly as before.
Thresholds are not touched by these tests or the implementation.
"""
from __future__ import annotations

import unittest

from collector.strategy_evidence import compute_strategy_evidence, holder_concentration
from collector.token2022_extensions import TOKEN_PROGRAM
from collector.vault_identity import (
    VENUE_CURVE, VENUE_POOL, derive_bonding_curve, derive_pumpswap_pool,
    derive_vault_token_account, proven_vault_exclusion,
)

MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
NOW_MS = 1_700_000_600_000
SUPPLY = 1_000_000


def _samples(authority, vault, vault_amount=510_000):
    # Vault 51%, second holder 18%, then 18 small holders; top20
    # accounted 76.6% like the 2026-12-18 hot mint.
    rest = [{"owner": f"h{i}", "token_account": f"acct{i}",
             "amount_raw": str(4_000)} for i in range(18)]
    sample = (
        [{"owner": authority, "token_account": vault,
          "amount_raw": str(vault_amount)},
         {"owner": "second", "token_account": "acct-second",
          "amount_raw": "180000"}] + rest
    )
    return [sample, [dict(row) for row in sample]]


def _identity(venue, authority, vault=None, **overrides):
    identity = {
        "mint": MINT, "venue": venue, "authority": authority,
        "vault_token_account": vault, "token_program": None,
        "slot": 1000, "provider_a_slot": 1000, "provider_b_slot": 1002,
        "source": "test_quorum", "observed_at_ms": NOW_MS - 5_000,
    }
    identity.update(overrides)
    return identity


def _evidence(account_sets, identity):
    return {
        "now_ms": NOW_MS, "mint": MINT, "creator": "creator-wallet",
        "supply_raw": SUPPLY, "holder_supply_raw": SUPPLY,
        "holder_owner_program": TOKEN_PROGRAM,
        "holder_accounts": account_sets[0],
        "holder_accounts_by_provider": account_sets,
        "vault_identity": identity,
        "funding_links": [], "funding_query_ok": True,
        "graph_edges": [],
    }


class VaultExclusionTests(unittest.TestCase):
    def setUp(self):
        self.pool = derive_pumpswap_pool(MINT)
        self.pool_vault = derive_vault_token_account(
            self.pool, MINT, TOKEN_PROGRAM)
        self.curve = derive_bonding_curve(MINT)
        self.curve_vault = derive_vault_token_account(
            self.curve, MINT, TOKEN_PROGRAM)

    def test_pool_vault_excluded_top_and_related_bound(self):
        samples = _samples(self.pool, self.pool_vault)
        fields = compute_strategy_evidence(_evidence(
            samples, _identity(VENUE_POOL, self.pool, self.pool_vault)))
        # Without vault: top1 = second holder 18%, top5 = 18+4*0.4,
        # top10 = 18+9*0.4. With vault top10 was 51+18+8*0.4=72.2.
        self.assertEqual(fields["top1_holder_pct"], 18.0)
        self.assertEqual(fields["top5_holder_pct"], 19.6)
        self.assertEqual(fields["top10_holder_pct"], 21.6)
        exclusion = fields["holder_vault_exclusion"]
        self.assertEqual(exclusion["status"], "excluded_proven_dual_rpc")
        self.assertEqual(exclusion["venue"], VENUE_POOL)
        self.assertEqual(exclusion["top10_incl_vault_pct"], 72.2)
        self.assertEqual(exclusion["vault_supply_pct"], 51.0)
        # Accounted stays including the proven vault (76.2%), so the
        # related residual bound is the unseen 23.8%, not 74.8%.
        self.assertEqual(fields["holder_top20_accounted_pct"], 76.2)
        self.assertEqual(fields["related_wallet_observed_supply_pct"], 0.0)
        self.assertEqual(fields["related_wallet_residual_bound_pct"], 23.8)
        self.assertIn("excl_proven_dual_rpc_vault",
                      fields["sources"]["top10_holder_pct"])

    def test_curve_vault_excluded_without_stored_vault_account(self):
        samples = _samples(self.curve, self.curve_vault)
        fields = compute_strategy_evidence(_evidence(
            samples, _identity(VENUE_CURVE, self.curve, None)))
        self.assertEqual(fields["top1_holder_pct"], 18.0)
        self.assertEqual(fields["holder_vault_exclusion"]["venue"],
                         VENUE_CURVE)

    def test_unproven_identity_counts_vault_as_before(self):
        samples = _samples(self.pool, self.pool_vault)
        for identity, reason in (
            (None, "vault_identity_missing"),
            (_identity(VENUE_POOL, self.pool, self.pool_vault,
                       observed_at_ms=NOW_MS - 121_000),
             "vault_identity_stale"),
            (_identity(VENUE_POOL, self.curve, self.pool_vault),
             "vault_identity_authority_mismatch"),
            (_identity(VENUE_POOL, self.pool, "not-the-vault"),
             "vault_identity_vault_account_mismatch"),
            (_identity(VENUE_POOL, self.pool, self.pool_vault,
                       provider_b_slot=None),
             "vault_identity_quorum_slots_missing"),
        ):
            fields = compute_strategy_evidence(_evidence(samples, identity))
            self.assertEqual(fields["top1_holder_pct"], 51.0, reason)
            self.assertEqual(fields["top10_holder_pct"], 72.2, reason)
            self.assertEqual(
                fields["holder_vault_exclusion"],
                {"status": "not_proven_counted_as_holder",
                 "reason": reason})

    def test_vault_missing_from_one_sample_not_proven(self):
        samples = _samples(self.pool, self.pool_vault)
        samples[1] = [row for row in samples[1]
                      if row["token_account"] != self.pool_vault]
        provenance, reason = proven_vault_exclusion(
            mint=MINT, owner_program=TOKEN_PROGRAM,
            account_sets=samples,
            identity=_identity(VENUE_POOL, self.pool, self.pool_vault),
            now_ms=NOW_MS, creator="creator-wallet")
        self.assertIsNone(provenance)
        self.assertEqual(reason, "vault_not_in_both_holder_samples")

    def test_vault_owner_mismatch_not_proven(self):
        samples = _samples("someone-else", self.pool_vault)
        provenance, reason = proven_vault_exclusion(
            mint=MINT, owner_program=TOKEN_PROGRAM,
            account_sets=samples,
            identity=_identity(VENUE_POOL, self.pool, self.pool_vault),
            now_ms=NOW_MS, creator="creator-wallet")
        self.assertIsNone(provenance)
        self.assertEqual(reason, "vault_owner_mismatch_in_holder_sample")

    def test_concentration_exclusion_residual_not_inflated(self):
        # Fewer than 20 accounts, incomplete: residual is unseen
        # non-vault supply only, never the vault amount.
        accounts = [
            {"owner": self.pool, "token_account": self.pool_vault,
             "amount_raw": "500000"},
            {"owner": "h1", "token_account": "a1", "amount_raw": "100000"},
        ]
        result = holder_concentration(
            accounts, SUPPLY, exclude_token_account=self.pool_vault)
        self.assertEqual(result["accounted_raw"], 600_000)
        self.assertEqual(result["excluded_vault_amount_raw"], 500_000)
        self.assertEqual(result["owners"], ["h1"])
        # top1 = 10% + 40% unseen residual bound.
        self.assertEqual(result["top1_holder_pct"], 50.0)
        # Excluding an absent account is invalid, not a silent no-op.
        self.assertIsNone(holder_concentration(
            accounts, SUPPLY, exclude_token_account="absent"))


if __name__ == "__main__":
    unittest.main()
