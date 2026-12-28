from __future__ import annotations

import json
import unittest
from dataclasses import asdict, replace
from types import SimpleNamespace

from solders.pubkey import Pubkey

from collector.pump_account_decoders import TransferFee, Token2022TransferFeeConfig, PumpSwapGlobalFees
from collector.pumpfun_net_quote import PumpFeeRates
from collector.pumpswap_quotes import (
    PumpSwapSnapshot, PumpSwapQuoteError, quote_pumpswap_round_trip,
    derive_pump_pool_authority, derive_pumpswap_pool_address, PUMP_PROGRAM_ID, WSOL_MINT,
    _pumpswap_quote_retry_delay, _protocol_fee_bps_for_quote,
    estimate_priority_fee_from_samples,
)


class PumpSwapNetQuoteTests(unittest.TestCase):
    def _snapshot(self, transfer_fee=None):
        return PumpSwapSnapshot(
            mint="mint", pool_address="pool", slot=100,
            provider_a_slot=100, provider_b_slot=101,
            pool=SimpleNamespace(index=0, virtual_quote_reserves=0, protocol_fees=0, creator_fees=0, is_mayhem_mode=False, is_cashback_coin=False),
            base_vault=SimpleNamespace(amount_raw=1_000_000),
            quote_vault=SimpleNamespace(amount_raw=10_000_000),
            base_mint_owner="Tokenz", base_mint_supply_raw=1_000_000_000,
            base_mint_decimals=6, base_transfer_fee=transfer_fee,
            fee_rates=PumpFeeRates(100, 50, 30),
            fee_config_digest="a"*64, global_config_digest="b"*64,
            pool_digest="c"*64, base_vault_digest="d"*64,
            quote_vault_digest="e"*64, mint_digest="f"*64, fee_epoch=20,
            source_slots={"pool": {"provider_a": 100, "provider_b": 101}},
        )

    def test_buyback_basis_points_are_a_protocol_fee_slice_not_an_extra_rate(self):
        config = PumpSwapGlobalFees(
            lp_fee_basis_points=20, protocol_fee_basis_points=95,
            coin_creator_fee_basis_points=30, disable_flags=0,
            buyback_basis_points=5000,
        )
        self.assertEqual(_protocol_fee_bps_for_quote(config), 95)

    def test_disabled_pumpswap_trade_flags_still_block_quote_readiness(self):
        config = PumpSwapGlobalFees(20, 95, 30, 1 << 3, 5000)
        with self.assertRaisesRegex(PumpSwapQuoteError, "trading_disabled"):
            _protocol_fee_bps_for_quote(config)

    def test_market_snapshot_quote_scheduler_backoff_is_bounded(self):
        self.assertEqual(_pumpswap_quote_retry_delay("ok", 0), 180)
        self.assertEqual(_pumpswap_quote_retry_delay("rpc_http_429", 1), 30)
        self.assertEqual(_pumpswap_quote_retry_delay("rpc_http_429", 2), 60)
        self.assertEqual(_pumpswap_quote_retry_delay("pool_decode_failed", 1), 120)
        self.assertEqual(_pumpswap_quote_retry_delay("pool_decode_failed", 4), 960 if 960 < 900 else 900)

    def test_hot_pumpswap_refresh_and_backoff_inside_envelope_bound(self):
        # Hot component bound is 120 s: refresh <=60 s and failures
        # never reach the generic 120-900 s schedule. Batch 43: the
        # transient slot-timing class (state conflicts, slot gaps,
        # limiter deadline expiries) retries flat at 15 s -- measured
        # droughts of 300-550 s on an active hot pool showed the
        # 15/30/60 exponent spaces attempts past the bound; other
        # hot failures keep the bounded exponent.
        self.assertLessEqual(_pumpswap_quote_retry_delay("ok", 0, hot=True), 60)
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict", 1, hot=True), 15)
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict", 2, hot=True), 15)
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict", 9, hot=True), 15)
        self.assertEqual(
            _pumpswap_quote_retry_delay("some_other_error", 3, hot=True), 60)

    def test_migration_pool_pda_uses_pump_pool_authority_seed(self):
        mint = str(Pubkey.new_unique())
        expected_authority = Pubkey.find_program_address(
            [b"pool-authority", bytes(Pubkey.from_string(mint))],
            Pubkey.from_string(PUMP_PROGRAM_ID),
        )[0]
        self.assertEqual(derive_pump_pool_authority(mint), str(expected_authority))
        expected_pool = Pubkey.find_program_address(
            [b"pool", bytes((0, 0)), bytes(expected_authority),
             bytes(Pubkey.from_string(mint)), bytes(Pubkey.from_string(WSOL_MINT))],
            Pubkey.from_string("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"),
        )[0]
        self.assertEqual(
            derive_pumpswap_pool_address(
                index=0, creator=str(expected_authority), base_mint=mint,
            ),
            str(expected_pool),
        )

    def test_signed_virtual_reserves_and_lp_fee_are_reflected_in_effective_quote(self):
        snapshot = self._snapshot()
        snapshot = replace(
            snapshot,
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=-3000,
                protocol_fees=2000, creator_fees=1000,
                is_mayhem_mode=False, is_cashback_coin=False,
            ),
        )
        quote = quote_pumpswap_round_trip(snapshot, 1_000_000)
        effective_quote = snapshot.quote_vault.amount_raw - 3000
        protocol = (1_000_000 * 100 + 9999) // 10_000
        creator = (1_000_000 * 50 + 9999) // 10_000
        lp = (1_000_000 * 30 + 9999) // 10_000
        pool_quote_in = 1_000_000 - protocol - creator
        expected_base_out = (
            snapshot.base_vault.amount_raw * pool_quote_in
        ) // (effective_quote + pool_quote_in)
        self.assertEqual(quote.buy_base_gross_raw, expected_base_out)
        self.assertEqual(quote.buy_lp_fee_raw, lp)
        self.assertNotEqual(pool_quote_in, 1_000_000 - protocol - creator - lp)

    def test_boosted_pool_quotes_on_effective_reserves(self):
        # Boost sigma = virtual + fee buckets = 3000; pricing reserves
        # are vault + virtual, real (spendable) reserves vault - buckets.
        snapshot = replace(
            self._snapshot(),
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=1000,
                protocol_fees=1000, creator_fees=1000,
                is_mayhem_mode=False, is_cashback_coin=False,
            ),
        )
        quote = quote_pumpswap_round_trip(snapshot, 1_000_000)
        self.assertEqual(quote.boost_sigma_raw, 3000)
        self.assertEqual(
            quote.effective_quote_reserves_raw,
            snapshot.quote_vault.amount_raw + 1000)
        self.assertEqual(
            quote.real_quote_reserves_raw,
            snapshot.quote_vault.amount_raw - 2000)
        self.assertEqual(
            quote.effective_quote_reserves_raw,
            quote.real_quote_reserves_raw + quote.boost_sigma_raw)
        self.assertGreater(quote.sell_quote_net_raw, 0)
        self.assertFalse(quote.execution_ready)

    def test_negative_boost_sigma_and_bucket_overflow_fail_closed(self):
        snapshot = replace(
            self._snapshot(),
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=-5000,
                protocol_fees=1000, creator_fees=1000,
                is_mayhem_mode=False, is_cashback_coin=False,
            ),
        )
        with self.assertRaisesRegex(
                PumpSwapQuoteError, "boost_sigma_negative_unproven"):
            quote_pumpswap_round_trip(snapshot, 1_000_000)
        snapshot = replace(
            self._snapshot(),
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=20_000_000,
                protocol_fees=6_000_000, creator_fees=6_000_000,
                is_mayhem_mode=False, is_cashback_coin=False,
            ),
        )
        with self.assertRaisesRegex(
                PumpSwapQuoteError, "fee_buckets_exceed_quote_vault"):
            quote_pumpswap_round_trip(snapshot, 1_000_000)

    def test_quote_without_observed_network_fees_withholds_all_in_pnl(self):
        quote = quote_pumpswap_round_trip(
            self._snapshot(), 1_000_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=None, sell_jito_tip_raw=None,
        )
        self.assertIsNone(quote.buy_network_fee_raw)
        self.assertIsNone(quote.sell_network_fee_raw)
        self.assertFalse(quote.costs_complete)
        self.assertIsNone(quote.all_in_net_pnl_raw)

    def test_round_trip_applies_venue_fees_and_both_transfer_fees(self):
        transfer = Token2022TransferFeeConfig(
            TransferFee(0, 10_000_000, 100),
            TransferFee(15, 10_000_000, 200),
        )
        quote = quote_pumpswap_round_trip(
            self._snapshot(transfer), 1_000_000,
        )
        self.assertGreater(quote.buy_base_gross_raw, quote.base_received_raw)
        self.assertGreater(quote.base_received_raw, quote.base_delivered_to_pool_raw)
        self.assertGreater(quote.buy_protocol_fee_raw, 0)
        self.assertGreater(quote.sell_creator_fee_raw, 0)
        self.assertFalse(quote.costs_complete)
        self.assertIsNone(quote.all_in_net_pnl_raw)

    def test_priority_and_network_costs_are_separate_and_rent_is_cash_not_pnl(self):
        quote = quote_pumpswap_round_trip(
            self._snapshot(), 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=2_000_000, sell_rent_raw=0,
        )
        self.assertTrue(quote.costs_complete)
        self.assertEqual(quote.all_in_net_pnl_raw,
                         quote.trading_net_pnl_raw - 14_000)
        self.assertEqual(quote.rent_deposit_raw, 2_000_000)
        self.assertEqual(quote.cash_required_extra_raw, 2_014_000)
        self.assertTrue(quote.cash_requirements_complete)
        self.assertEqual(
            quote.all_in_cash_pnl_raw,
            quote.trading_net_pnl_raw - 14_000 - 2_000_000,
        )

    def test_measured_dual_rpc_rent_replaces_blanket_reserve_for_token2022(self):
        evidence = {
            "status": "verified_dual_rpc",
            "rent_reserve_lamports": 2_100_000,
            "account_data_len": 182,
            "token_program": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
            "account_extensions": [2, 7],
            "ata_existence": "unknown_assume_missing",
            "reserve_semantics": "maximum_required_if_ata_missing",
            "actual_deposit_lamports": None,
            "recoverable_rent_lamports": None,
            "provider_values_match": True,
            "provider_a_host": "rpc-a.example",
            "provider_b_host": "rpc-b.example",
            "rent_method": "getMinimumBalanceForRentExemption",
            "commitment": "confirmed",
            "cache_state": "refreshed",
        }
        snapshot = replace(
            self._snapshot(),
            base_mint_owner="TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
        quote = quote_pumpswap_round_trip(
            snapshot, 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=2_039_280, sell_rent_raw=0,
            ata_rent_evidence=evidence,
        )
        # Exact measured reserve, not the 4,000,000 blanket figure.
        self.assertEqual(quote.buy_rent_deposit_raw, 2_100_000)
        self.assertEqual(quote.rent_deposit_raw, 2_100_000)
        self.assertTrue(quote.rent_exact)
        self.assertEqual(
            quote.rent_basis, "dual_rpc_measured_exact_account_size")
        self.assertEqual(quote.rent_reserve_provenance, evidence)
        # Rent stays reserved cash, never PnL.
        self.assertEqual(quote.all_in_net_pnl_raw,
                         quote.trading_net_pnl_raw - 14_000)
        self.assertEqual(quote.cash_required_extra_raw, 14_000 + 2_100_000)

    def test_token2022_without_measured_evidence_keeps_blanket_reserve(self):
        snapshot = replace(
            self._snapshot(),
            base_mint_owner="TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
        quote = quote_pumpswap_round_trip(
            snapshot, 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=2_039_280, sell_rent_raw=0,
        )
        self.assertEqual(quote.buy_rent_deposit_raw, 4_000_000)
        self.assertFalse(quote.rent_exact)
        self.assertIsNone(quote.rent_reserve_provenance)

    def test_priority_fee_uses_common_dual_rpc_slots_and_conservative_p90(self):
        a = [{"slot": i, "prioritizationFee": fee}
             for i, fee in enumerate([0, 100, 200, 300, 400, 500, 600, 700, 800, 900], 100)]
        b = [{"slot": i, "prioritizationFee": fee}
             for i, fee in enumerate([0, 150, 250, 350, 450, 550, 650, 750, 850, 950], 100)]
        price, lamports, count, latest = estimate_priority_fee_from_samples(
            a, b, compute_unit_limit=200_000, min_common_samples=8,
            reference_slot=109,
        )
        self.assertEqual(price, 950)
        self.assertEqual(lamports, 190)
        self.assertEqual(count, 10)
        self.assertEqual(latest, 109)

    def test_priority_fee_requires_independent_common_sample_quorum(self):
        a = [{"slot": i, "prioritizationFee": 0} for i in range(1, 9)]
        b = [{"slot": i + 20, "prioritizationFee": 0} for i in range(1, 9)]
        with self.assertRaisesRegex(PumpSwapQuoteError, "common_samples_insufficient"):
            estimate_priority_fee_from_samples(a, b)

    def test_priority_fee_rejects_stale_common_slot_samples(self):
        rows = [{"slot": i, "prioritizationFee": 0} for i in range(1, 9)]
        with self.assertRaisesRegex(PumpSwapQuoteError, "priority_fee_samples_stale"):
            estimate_priority_fee_from_samples(
                rows, rows, reference_slot=100, max_sample_age_slots=20,
            )

    def test_priority_fee_accepts_recent_samples_against_reference_slot(self):
        rows = [{"slot": i, "prioritizationFee": 0} for i in range(80, 88)]
        self.assertEqual(
            estimate_priority_fee_from_samples(rows, rows, reference_slot=100),
            (0, 0, 8, 87),
        )

    def test_priority_fee_accepts_observed_zero_only_with_complete_quorum(self):
        rows = [{"slot": i, "prioritizationFee": 0} for i in range(1, 9)]
        self.assertEqual(estimate_priority_fee_from_samples(rows, rows), (0, 0, 8, 8))

    def test_priority_fee_rejects_malformed_or_duplicate_provider_samples(self):
        valid = [{"slot": i, "prioritizationFee": 0} for i in range(1, 9)]
        duplicate = valid + [{"slot": 8, "prioritizationFee": 100}]
        with self.assertRaisesRegex(PumpSwapQuoteError, "sample_invalid"):
            estimate_priority_fee_from_samples(duplicate, valid)
        malformed = [{"slot": i, "prioritizationFee": True} for i in range(1, 9)]
        with self.assertRaisesRegex(PumpSwapQuoteError, "sample_invalid"):
            estimate_priority_fee_from_samples(malformed, valid)

    def test_pumpswap_quote_is_cost_complete_but_never_execution_ready(self):
        quote = quote_pumpswap_round_trip(
            self._snapshot(), 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=1_000, sell_priority_fee_raw=1_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
        )
        self.assertTrue(quote.costs_complete)
        self.assertFalse(quote.cash_requirements_complete)
        self.assertIsNone(quote.all_in_cash_pnl_raw)
        self.assertFalse(quote.execution_ready)
        self.assertEqual(quote.jito_tip_policy, "not_routed_in_paper")
        self.assertEqual(quote.priority_fee_compute_unit_limit, 1_400_000)
        self.assertIsNone(quote.priority_fee_error)


    def test_execution_costs_do_not_claim_cash_complete_without_ata_rent(self):
        quote = quote_pumpswap_round_trip(
            self._snapshot(), 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=1_000, sell_priority_fee_raw=1_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=None, sell_rent_raw=0,
        )
        self.assertTrue(quote.costs_complete)
        self.assertFalse(quote.cash_requirements_complete)
        self.assertIsNone(quote.cash_required_extra_raw)
        self.assertIsNone(quote.all_in_cash_pnl_raw)

    def test_round_trip_payload_carries_every_field_the_paper_daemon_parses(self):
        """Contract with engine/src/bin/paper_runtime_daemon.rs
        (parse_pumpswap_round_trip_quote): the daemon sizes entries on this
        payload, so a renamed or dropped field must fail here, not in the
        entry path where it silently becomes no-entry."""
        quote = quote_pumpswap_round_trip(
            self._snapshot(), 1_000_000,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
        )
        # persist_pumpswap_quote stores json.dumps(asdict(quote), ...).
        payload = json.loads(json.dumps(asdict(quote), default=str))
        required_ints = (
            "quote_input_raw", "buy_base_gross_raw", "buy_transfer_fee_raw",
            "base_received_raw", "sell_transfer_fee_raw",
            "base_delivered_to_pool_raw", "sell_quote_gross_raw",
            "buy_protocol_fee_raw", "buy_lp_fee_raw", "buy_creator_fee_raw",
            "sell_protocol_fee_raw", "sell_lp_fee_raw", "sell_creator_fee_raw",
            "sell_quote_net_raw", "trading_net_pnl_raw",
            "trading_net_return_bps", "buy_network_fee_raw",
            "sell_network_fee_raw",
        )
        for key in required_ints:
            self.assertIsInstance(payload[key], int, key)
        self.assertIsInstance(payload["costs_complete"], bool)
        # The daemon cross-checks the collector's own arithmetic.
        self.assertEqual(
            payload["sell_quote_net_raw"] - payload["quote_input_raw"],
            payload["trading_net_pnl_raw"],
        )
        self.assertEqual(
            payload["sell_quote_gross_raw"] - payload["sell_quote_net_raw"],
            payload["sell_protocol_fee_raw"] + payload["sell_lp_fee_raw"]
            + payload["sell_creator_fee_raw"],
        )

    def test_rejects_zero_reserves_and_invalid_costs(self):
        snapshot = self._snapshot()
        object.__setattr__(snapshot.base_vault, "amount_raw", 0)
        with self.assertRaisesRegex(PumpSwapQuoteError, "reserves_zero"):
            quote_pumpswap_round_trip(snapshot, 1_000)
        with self.assertRaisesRegex(PumpSwapQuoteError, "execution_cost_invalid"):
            quote_pumpswap_round_trip(
                self._snapshot(), 1_000,
                buy_network_fee_raw=-1, sell_network_fee_raw=0,
                buy_priority_fee_raw=0, sell_priority_fee_raw=0,
                buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            )


if __name__ == "__main__":
    unittest.main()
