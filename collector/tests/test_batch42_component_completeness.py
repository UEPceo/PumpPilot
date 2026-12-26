"""Batch 42 (2026-12-26): simultaneous component completeness.

Measured in production (1 h of hot envelopes, 360 lines, 7 mints):
holders_dual_disagreement:account_overlap in 248/360 -- every one a
mint whose ENTIRE holder set is a single token account, identical
from both providers, rejected only by the absolute 18-account
overlap floor; and hot-lease mints with a fresh market pair but no
ohlcv_poll_state row at all, because the OHLCV claim only treated
awaiting_engine_input as the hot tier while queue state flapped.
"""
import unittest

from collector.holder_samples import holder_agreement

TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def _sample(slot=100, top10="79.0000", accounts=20, supply="1000000",
            first_index=0):
    return {
        "slot": slot, "top10_account_balance_pct": top10,
        "owner_program": TOKEN_PROGRAM, "supply_raw": supply,
        "accounts": [
            {"token_account": f"acct-{index}", "owner": "owner",
             "amount_raw": "1000"}
            for index in range(first_index, first_index + accounts)
        ],
    }


class HolderSmallCompleteSetTests(unittest.TestCase):
    def test_single_account_identical_samples_agree(self):
        verdict = holder_agreement(
            _sample(accounts=1, top10="100.0000"),
            _sample(slot=101, accounts=1, top10="100.0000"))
        self.assertTrue(verdict["agreement"])
        self.assertEqual(verdict["account_overlap"], 1)

    def test_small_set_full_equality_agrees(self):
        verdict = holder_agreement(
            _sample(accounts=5), _sample(slot=99, accounts=5))
        self.assertTrue(verdict["agreement"])

    def test_small_set_one_account_different_disagrees(self):
        other = _sample(accounts=5)
        other["accounts"][4] = {
            "token_account": "acct-other", "owner": "owner",
            "amount_raw": "1000"}
        verdict = holder_agreement(_sample(accounts=5), other)
        self.assertFalse(verdict["agreement"])
        self.assertIn("account_overlap", verdict["reason"])

    def test_small_set_differing_counts_disagree(self):
        verdict = holder_agreement(
            _sample(accounts=1, top10="100.0000"), _sample(accounts=20))
        self.assertFalse(verdict["agreement"])
        self.assertIn("account_overlap", verdict["reason"])

    def test_full_top20_floor_unchanged(self):
        # 17 of 20 shared at full size still fails the floor: the
        # small-set rule must not leak into top-20 samples.
        verdict = holder_agreement(
            _sample(accounts=20), _sample(accounts=20, first_index=3))
        self.assertFalse(verdict["agreement"])
        self.assertIn("account_overlap", verdict["reason"])
        verdict = holder_agreement(
            _sample(accounts=20), _sample(accounts=20, first_index=2))
        self.assertTrue(verdict["agreement"])


class OhlcvHotLeaseTierTests(unittest.TestCase):
    def test_claim_sql_has_hot_lease_tier1_branch(self):
        from collector.gecko_ohlcv import CLAIM_NEXT_PAIR_SQL
        self.assertIn(
            "q.hot_since_at >= now()-interval '8 minutes' THEN 1",
            CLAIM_NEXT_PAIR_SQL)
        # Real awaiting_engine_input stays sub-tier 0; the hot-lease
        # branch must not displace it (subpriority CASE unchanged).
        normalized = " ".join(CLAIM_NEXT_PAIR_SQL.split())
        self.assertIn(
            "CASE WHEN q.candidate_state='awaiting_engine_input'"
            " THEN 0 ELSE 1 END AS subpriority",
            normalized)


class AgeGatedMissingFieldsTests(unittest.TestCase):
    def test_young_mint_gaps_attributed_to_age(self):
        from collector.api import age_gated_missing_fields
        missing = [
            "launch_behaviour.wash_trade_suspected",
            "token_control.related_wallet_sold_supply_pct_5m",
            "token_control.liquidity_60s_ago_quote",
            "token_control.creator_sold_supply_pct_60s",
            "token_snapshot.top10_holder_pct",
        ]
        gated = age_gated_missing_fields(missing, 30_000)
        self.assertEqual(gated, [
            "launch_behaviour.wash_trade_suspected",
            "token_control.creator_sold_supply_pct_60s",
            "token_control.liquidity_60s_ago_quote",
            "token_control.related_wallet_sold_supply_pct_5m",
        ])

    def test_mature_mint_gaps_are_producer_failures(self):
        from collector.api import age_gated_missing_fields
        missing = [
            "launch_behaviour.wash_trade_suspected",
            "token_control.liquidity_60s_ago_quote",
        ]
        self.assertEqual(age_gated_missing_fields(missing, 400_000), [])
        self.assertEqual(age_gated_missing_fields(missing, None), [])
        # At 120 s the 60 s family has matured; the 5 m family has not.
        self.assertEqual(
            age_gated_missing_fields(missing, 120_000),
            ["launch_behaviour.wash_trade_suspected"])


if __name__ == "__main__":
    unittest.main()
