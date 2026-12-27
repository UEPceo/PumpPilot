from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from solders.pubkey import Pubkey

from collector.local_p0_roundtrip import _auto_pump_manifest, _auto_pumpswap_manifest, _require_recent_paper_entry, _require_fresh_localnet_intent
from collector.local_pump_roundtrip import (
    PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE,
    PUMP_USER_VOLUME_ACCOUNT_SIZE,
    PUMPSWAP_POOL_ACCOUNT_SIZE,
    PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE,
    fetch_strategy_input_envelope,
    _stateful_roundtrip_provenance,
)
from collector.local_validator_paper import LocalValidatorError
from collector.localnet_pump_fixture import _load_manifest
from collector.pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_FEE_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    WSOL_MINT,
)


def ata(owner: Pubkey, mint: Pubkey, token_program: Pubkey = TOKEN_PROGRAM_ID) -> str:
    return str(Pubkey.find_program_address(
        [bytes(owner), bytes(token_program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0])


class _FakeConnection:
    def __init__(self, rows):
        self.rows = rows
        self.last_query = None
        self.last_args = None

    async def fetch(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.rows

    async def fetchrow(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.rows[0] if self.rows else None


class _FakeAcquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *_args):
        return False


class _FakePool:
    def __init__(self, rows):
        self.connection = _FakeConnection(rows)

    def acquire(self):
        return _FakeAcquire(self.connection)



class _SequencedConnection:
    def __init__(self, rows):
        self.rows = list(rows)
        self.last_query = None
        self.queries = []
    async def fetchrow(self, query, *args):
        self.last_query = query
        self.queries.append(query)
        return self.rows.pop(0) if self.rows else None


class _SequencedPool:
    def __init__(self, rows):
        self.connection = _SequencedConnection(rows)
    def acquire(self):
        return _FakeAcquire(self.connection)


class LocalP0FixtureTests(unittest.TestCase):
    def _manifest(self, venue: str, accounts: dict[str, str]) -> Path:
        temporary = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
        with temporary:
            json.dump({
                "venue": venue,
                "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
                "accounts": accounts,
            }, temporary)
        self.addCleanup(Path(temporary.name).unlink, missing_ok=True)
        return Path(temporary.name)

    def _stateful_leg(self, *, leg: str) -> dict:
        return {
            "origin": "local_validator_confirmed_execution",
            "cluster": "localnet",
            "genesis_hash": "genesis-hash-local-validator",
            "state_account_count": 8,
            "state_account_addresses_sha256": "9" * 64,
            "payer": str(Pubkey.new_unique()),
            "pre_state_digest": ("a" if leg == "buy" else "b") * 64,
            "post_state_digest": ("b" if leg == "buy" else "c") * 64,
            "output_amount_raw": 100 if leg == "buy" else 90,
            "input_amount_raw": 50 if leg == "buy" else 100,
            "slot": 100 if leg == "buy" else 101,
            "simulation_slot": 99 if leg == "buy" else 100,
            "transaction_signature": f"{leg}-signature",
            "transaction_digest": ("d" if leg == "buy" else "e") * 64,
            "network_fees_lamports": 5_000,
        }

    def test_localnet_stateful_provenance_binds_one_ordered_buy_sell_trace(self):
        buy = self._stateful_leg(leg="buy")
        sell = self._stateful_leg(leg="sell")
        sell["payer"] = buy["payer"]
        result = _stateful_roundtrip_provenance(
            round_trip_id="localnet-roundtrip-0001", venue="pump",
            mint=str(Pubkey.new_unique()), quote_mint=str(WSOL_MINT),
            token_account=str(Pubkey.new_unique()), quote_account=buy["payer"],
            buy=buy, sell=sell,
        )
        self.assertTrue(result["stateful_execution"])
        self.assertEqual(result["stateful_execution_mode"], "sequential_fork")
        self.assertEqual(result["stateful_cluster"], "localnet")
        self.assertEqual(result["buy_state_transition_index"], 0)
        self.assertEqual(result["sell_state_transition_index"], 1)
        self.assertEqual(result["state_transition_count"], 2)
        self.assertTrue(result["state_continuity_verified"])
        self.assertEqual(len(result["stateful_context_sha256"]), 64)
        self.assertEqual(len(result["stateful_trace_sha256"]), 64)

    def test_localnet_stateful_provenance_rejects_state_discontinuity(self):
        buy = self._stateful_leg(leg="buy")
        sell = self._stateful_leg(leg="sell")
        sell["payer"] = buy["payer"]
        sell["pre_state_digest"] = "f" * 64
        with self.assertRaisesRegex(LocalValidatorError, "state_discontinuity"):
            _stateful_roundtrip_provenance(
                round_trip_id="localnet-roundtrip-0001", venue="pump",
                mint=str(Pubkey.new_unique()), quote_mint=str(WSOL_MINT),
                token_account=str(Pubkey.new_unique()), quote_account=buy["payer"],
                buy=buy, sell=sell,
            )

    def test_localnet_stateful_provenance_rejects_genesis_and_quantity_mismatch(self):
        buy = self._stateful_leg(leg="buy")
        sell = self._stateful_leg(leg="sell")
        sell["payer"] = buy["payer"]
        sell["genesis_hash"] = "different-local-validator-genesis"
        with self.assertRaisesRegex(LocalValidatorError, "genesis_mismatch"):
            _stateful_roundtrip_provenance(
                round_trip_id="localnet-roundtrip-0001", venue="pump",
                mint=str(Pubkey.new_unique()), quote_mint=str(WSOL_MINT),
                token_account=str(Pubkey.new_unique()), quote_account=buy["payer"],
                buy=buy, sell=sell,
            )

        sell = self._stateful_leg(leg="sell")
        sell["payer"] = buy["payer"]
        sell["state_account_addresses_sha256"] = "8" * 64
        with self.assertRaisesRegex(LocalValidatorError, "account_manifest_mismatch"):
            _stateful_roundtrip_provenance(
                round_trip_id="localnet-roundtrip-0001", venue="pump",
                mint=str(Pubkey.new_unique()), quote_mint=str(WSOL_MINT),
                token_account=str(Pubkey.new_unique()), quote_account=buy["payer"],
                buy=buy, sell=sell,
            )

        sell = self._stateful_leg(leg="sell")
        sell["payer"] = buy["payer"]
        sell["input_amount_raw"] = 99
        with self.assertRaisesRegex(LocalValidatorError, "sell_quantity_mismatch"):
            _stateful_roundtrip_provenance(
                round_trip_id="localnet-roundtrip-0001", venue="pump",
                mint=str(Pubkey.new_unique()), quote_mint=str(WSOL_MINT),
                token_account=str(Pubkey.new_unique()), quote_account=buy["payer"],
                buy=buy, sell=sell,
            )

    def test_pumpswap_manifest_derives_pool_vaults_fee_config_and_buyback_ata(self):
        pool, mint = Pubkey.new_unique(), Pubkey.new_unique()
        venue, accounts, clone_accounts = _load_manifest(self._manifest("pumpswap", {
            "pool": str(pool),
            "base_mint": str(mint),
            "quote_mint": str(WSOL_MINT),
        }))
        wallet = BUYBACK_FEE_RECIPIENT_WALLETS[0]
        self.assertEqual(venue, "pumpswap")
        self.assertEqual(accounts["pool_base_token_account"], ata(pool, mint))
        self.assertEqual(accounts["pool_quote_token_account"], ata(pool, WSOL_MINT))
        self.assertEqual(accounts["buyback_fee_recipient"], ata(wallet, WSOL_MINT))
        self.assertEqual(accounts["program"], str(PUMPSWAP_PROGRAM_ID))
        self.assertIn(accounts["global_config"], clone_accounts)
        self.assertIn(accounts["fee_config"], clone_accounts)
        self.assertNotIn(accounts["buyback_fee_recipient"], clone_accounts)

    def test_pump_v3_manifest_derives_curve_and_keeps_unused_sol_quote_ata_uncloned(self):
        mint = Pubkey.new_unique()
        venue, accounts, clone_accounts = _load_manifest(self._manifest("pump", {
            "base_mint": str(mint),
            "quote_mint": str(WSOL_MINT),
        }))
        self.assertEqual(venue, "pump")
        self.assertEqual(accounts["program"], str(PUMP_PROGRAM_ID))
        self.assertEqual(accounts["buyback_fee_recipient"], str(BUYBACK_FEE_RECIPIENT_WALLETS[0]))
        self.assertEqual(accounts["system_program"], str(SYSTEM_PROGRAM_ID))
        self.assertNotIn(accounts["associated_quote_bonding_curve"], clone_accounts)
        self.assertIn(accounts["associated_base_bonding_curve"], clone_accounts)
        self.assertIn(accounts["buyback_fee_recipient"], clone_accounts)

    def test_pinned_official_idl_account_sizes_match_rent_reconciliation(self):
        layouts_path = Path(__file__).parents[1] / "idl" / "p0_account_layouts.json"
        layouts = json.loads(layouts_path.read_text(encoding="utf-8"))
        self.assertEqual(PUMP_USER_VOLUME_ACCOUNT_SIZE, layouts["pump"]["UserVolumeAccumulator"]["size"])
        self.assertEqual(PUMP_BONDING_CURVE_V3_ACCOUNT_SIZE, layouts["pump"]["BondingCurve"]["size"])
        self.assertEqual(PUMPSWAP_USER_VOLUME_ACCOUNT_SIZE, layouts["pumpswap"]["UserVolumeAccumulator"]["size"])
        self.assertEqual(PUMPSWAP_POOL_ACCOUNT_SIZE, layouts["pumpswap"]["Pool"]["size"])

    def test_auto_manifest_selects_only_onchain_verified_pumpswap_legacy_token_pool(self):
        pool, mint = str(Pubkey.new_unique()), str(Pubkey.new_unique())
        row = {
            "token_mint": mint, "pair_address": pool,
            "quote_token_address": str(WSOL_MINT),
            "liquidity_quote": "2.5", "liquidity_usd": "500",
            "observed_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc),
        }
        def rpc(_url, _method, params):
            address = params[0]
            if address == pool:
                owner = str(PUMPSWAP_PROGRAM_ID)
                return {"context": {"slot": 100}, "value": {"owner": owner, "data": ["AQID", "base64"]}}
            owner = str(TOKEN_PROGRAM_ID)
            # Batch 51: the auto manifest now parses the mint's real
            # bytes against the localnet token policy, so the stub must
            # return a valid 82-byte classic mint (decimals 6, init).
            import base64 as _b64
            mint_bytes = bytearray(82)
            mint_bytes[44] = 6
            mint_bytes[45] = 1
            return {"context": {"slot": 100}, "value": {
                "owner": owner,
                "data": [_b64.b64encode(bytes(mint_bytes)).decode("ascii"), "base64"],
            }}
        with patch.dict("os.environ", {"PUMP_LOCALNET_SOURCE_RPC": "https://rpc.example"}), \
             patch("collector.local_p0_roundtrip._rpc", side_effect=rpc):
            fake_pool = _FakePool([row])
            manifest_path, selected = asyncio.run(_auto_pumpswap_manifest(fake_pool, mint))
        try:
            venue, accounts, clone_accounts = _load_manifest(manifest_path)
            self.assertEqual(venue, "pumpswap")
            self.assertEqual(accounts["pool"], pool)
            self.assertEqual(accounts["base_mint"], mint)
            self.assertEqual(selected["pool_owner_verified"], True)
            self.assertEqual(selected["legacy_spl_token_verified"], True)
            self.assertIn("AND ($2::text IS NULL OR token_mint=$2)", fake_pool.connection.last_query)
            self.assertEqual(fake_pool.connection.last_args[1], mint)
            self.assertIn(accounts["pool_base_token_account"], clone_accounts)
        finally:
            manifest_path.unlink(missing_ok=True)

    def _pump_manifest_rpc_fixture(self, mint, curve_data, *, curve_owner=None, mint_owner=None,
                                    mint_bytes=None, complete_override=None, disagree=False,
                                    event_owner=None, event_bytes=None, quote_ata="present"):
        import base64
        from collector.tests.test_token2022_localnet_policy import classic_mint, token2022_mint
        curve = str(Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMP_PROGRAM_ID,
        )[0])
        global_pda = str(Pubkey.find_program_address([b"global"], PUMP_PROGRAM_ID)[0])
        fee_config = str(Pubkey.find_program_address(
            [b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID,
        )[0])
        event = str(Pubkey.find_program_address([b"__event_authority"], PUMP_PROGRAM_ID)[0])
        curve_base_classic = ata(Pubkey.from_string(curve), Pubkey.from_string(mint), TOKEN_PROGRAM_ID)
        curve_base_2022 = ata(Pubkey.from_string(curve), Pubkey.from_string(mint), TOKEN_2022_PROGRAM_ID)
        curve_quote = ata(Pubkey.from_string(curve), WSOL_MINT, TOKEN_PROGRAM_ID)
        owner = mint_owner or str(TOKEN_PROGRAM_ID)
        if mint_bytes is None:
            # Batch 54: the manifest now runs the localnet mint policy on
            # the quorum-agreed bytes, so stubs must carry a valid mint
            # layout for the declared owner program.
            mint_bytes = classic_mint() if owner == str(TOKEN_PROGRAM_ID) else token2022_mint([])
        curve_bytes = bytearray(curve_data)
        if complete_override is not None:
            curve_bytes[48] = complete_override
        encoded_curve = base64.b64encode(curve_bytes).decode("ascii")
        generic = base64.b64encode(b"AQID").decode("ascii")
        # Only the base vault ATA matching the mint's program is verified;
        # the other derivation is not consulted and may not exist.
        selected_base = curve_base_classic if owner == str(TOKEN_PROGRAM_ID) else curve_base_2022
        data_by_address = {
            mint: base64.b64encode(mint_bytes).decode("ascii"),
            curve: encoded_curve,
            str(WSOL_MINT): generic,
            global_pda: generic,
            fee_config: generic,
            event: generic if event_bytes is None else base64.b64encode(event_bytes).decode("ascii"),
            curve_base_classic: generic if selected_base == curve_base_classic else None,
            curve_base_2022: generic if selected_base == curve_base_2022 else None,
            curve_quote: None if quote_ata == "absent" else generic,
        }
        owners = {
            mint: owner,
            curve: curve_owner or str(PUMP_PROGRAM_ID),
            str(WSOL_MINT): str(TOKEN_PROGRAM_ID),
            global_pda: str(PUMP_PROGRAM_ID),
            fee_config: str(PUMP_FEE_PROGRAM_ID),
            event: event_owner or str(PUMP_PROGRAM_ID),
            curve_base_classic: str(TOKEN_PROGRAM_ID),
            curve_base_2022: str(TOKEN_2022_PROGRAM_ID),
            curve_quote: str(TOKEN_PROGRAM_ID),
        }

        def rpc(url, _method, params, _bearer=None):
            address = params[0]
            encoded = data_by_address[address]
            # Batch 56: model the real minContextSlot contract — a
            # successful pinned response carries a context slot at or
            # beyond the requested minimum (a node that has not
            # reached it answers with an RPC error instead).
            config = params[1] if len(params) > 1 and isinstance(params[1], dict) else {}
            min_context = config.get("minContextSlot")

            def context_slot(natural):
                return max(natural, min_context) if isinstance(min_context, int) else natural

            if encoded is None:
                return {"context": {"slot": context_slot(500)}, "value": None}
            if quote_ata == "absent_b" and "rpc-b" in url and address == curve_quote:
                return {"context": {"slot": context_slot(501)}, "value": None}
            if disagree and "rpc-b" in url and address == fee_config:
                encoded = base64.b64encode(b"DIFFERENT").decode("ascii")
            slot = context_slot(500 if "rpc-a" in url else 501)
            return {
                "context": {"slot": slot},
                "value": {"owner": owners[address], "data": [encoded, "base64"]},
            }
        env = {
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc-b.example",
            "PUMP_LOCALNET_SOURCE_RPC": "https://rpc-a.example",
        }
        return env, rpc, curve

    def test_auto_pump_manifest_verifies_exact_curve_pda_owners_and_dual_rpc_state(self):
        import base64
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        env, rpc, curve = self._pump_manifest_rpc_fixture(mint, curve_data)
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            manifest_path, selected = asyncio.run(_auto_pump_manifest(mint, curve, 499))
        try:
            venue, accounts, clone_accounts = _load_manifest(manifest_path)
            self.assertEqual(venue, "pump")
            self.assertEqual(accounts["bonding_curve"], curve)
            self.assertEqual(accounts["base_mint"], mint)
            self.assertTrue(selected["curve_owner_verified"])
            self.assertTrue(selected["curve_layout_verified"])
            self.assertTrue(selected["global_pda_verified"])
            self.assertTrue(selected["fee_config_pda_verified"])
            self.assertTrue(selected["curve_vault_atas_verified"])
            self.assertTrue(selected["dual_rpc_account_state_agreement"])
            self.assertIn(curve, clone_accounts)
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_pumpswap_global_config_constant_matches_derivation(self):
        # launch_fixture referenced PUMPSWAP_GLOBAL_CONFIG without
        # defining it: every pump-venue fixture launch raised NameError
        # (the pumpswap venue never took that branch).
        from collector import localnet_pump_fixture
        self.assertEqual(
            localnet_pump_fixture.PUMPSWAP_GLOBAL_CONFIG,
            "ADyA8hdefvWN2dbGGWFotbzWxrAvLW83WG6QCVXvJKqw")

    def test_pump_fee_program_matches_measured_mainnet(self):
        # Measured on mainnet 2026-12-27: a live Pump swap instruction
        # carries fee_config 8Wf5TiA... at the pinned account position,
        # owned by pfeeUxB6...ojVZ (the same id pump_account_decoders
        # already used). A transposed variant (…ojZV) derived a PDA
        # that does not exist and blocked every curve manifest.
        self.assertEqual(
            str(PUMP_FEE_PROGRAM_ID), "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ")
        fee_config = Pubkey.find_program_address(
            [b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID,
        )[0]
        self.assertEqual(str(fee_config), "8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt")

    def test_auto_pump_manifest_accepts_system_owned_empty_event_authority(self):
        # Mainnet reality (both providers, 2026-12-27): the event
        # authority PDA is System-owned with empty data.
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, event_owner=str(SYSTEM_PROGRAM_ID), event_bytes=b"")
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            manifest_path, selected = asyncio.run(_auto_pump_manifest(mint))
        try:
            self.assertTrue(selected["event_authority_verified"])
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_auto_pump_manifest_accepts_absent_curve_quote_ata(self):
        # The curve's WSOL ATA is only created at graduation; both
        # providers agreeing it does not exist is the normal state.
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, quote_ata="absent")
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            manifest_path, selected = asyncio.run(_auto_pump_manifest(mint))
        try:
            self.assertFalse(selected["curve_quote_ata_present"])
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_auto_pump_manifest_rejects_quote_ata_existence_disagreement(self):
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, quote_ata="absent_b")
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            with self.assertRaisesRegex(RuntimeError, "account_quorum_mismatch"):
                asyncio.run(_auto_pump_manifest(mint))

    def test_auto_pump_manifest_rejects_wrong_owner_unknown_program_graduation_and_rpc_disagreement(self):
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        cases = (
            ({"curve_owner": str(PUMPSWAP_PROGRAM_ID)}, "bonding_curve_owner_mismatch"),
            # Batch 54: a Token-2022 mint owner is no longer rejected as
            # such; an owner outside both token programs still is.
            ({"mint_owner": str(PUMPSWAP_PROGRAM_ID)}, "mint_token_program_unsupported"),
            ({"complete_override": 1}, "already_graduated"),
            ({"disagree": True}, "account_quorum_mismatch"),
        )
        with patch.dict("os.environ", {
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc-b.example",
            "PUMP_LOCALNET_SOURCE_RPC": "https://rpc-a.example",
        }):
            for kwargs, error in cases:
                _env, rpc, _curve = self._pump_manifest_rpc_fixture(mint, curve_data, **kwargs)
                with patch("collector.local_p0_roundtrip._rpc", side_effect=rpc):
                    with self.assertRaisesRegex(RuntimeError, error):
                        asyncio.run(_auto_pump_manifest(mint))

    def test_auto_pump_manifest_accepts_token2022_benign_mint_and_binds_2022_vault(self):
        # Batch 54: a Token-2022 curve mint with the measured benign
        # production profile (inert metadata extensions + zero-fee
        # TransferFeeConfig) passes the batch-51 policy on its real
        # bytes; the manifest binds the Token-2022 program and the
        # fixture derives the curve vault with that program.
        from collector.tests.test_token2022_localnet_policy import (
            fee_config_payload, token2022_mint,
        )
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        mint_bytes = token2022_mint([
            (1, fee_config_payload()),
            (18, bytes(32) + bytes(32)),
            (19, bytes(32)),
        ])
        env, rpc, curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, mint_owner=str(TOKEN_2022_PROGRAM_ID),
            mint_bytes=mint_bytes)
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            manifest_path, selected = asyncio.run(_auto_pump_manifest(mint, curve, 499))
        try:
            venue, accounts, clone_accounts = _load_manifest(manifest_path)
            self.assertEqual(venue, "pump")
            self.assertEqual(accounts["base_token_program"], str(TOKEN_2022_PROGRAM_ID))
            self.assertEqual(
                accounts["associated_base_bonding_curve"],
                ata(Pubkey.from_string(curve), Pubkey.from_string(mint), TOKEN_2022_PROGRAM_ID))
            self.assertIn(accounts["associated_base_bonding_curve"], clone_accounts)
            self.assertFalse(selected["legacy_spl_token_verified"])
            self.assertEqual(selected["base_token_program"], str(TOKEN_2022_PROGRAM_ID))
            self.assertEqual(selected["mint_localnet_policy"], "token2022_transfer_fee")
            self.assertTrue(selected["curve_vault_atas_verified"])
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_auto_pump_manifest_accepts_token2022_charging_transfer_fee(self):
        # The batch-54 synthetic lab validated a charging (1%) fee mint
        # end to end on the curve route against the real token program,
        # with the withheld fee measured and reconciled on both legs;
        # the manifest therefore admits the profile and lets the
        # backend's exact reconciliation judge the execution.
        from collector.tests.test_token2022_localnet_policy import (
            fee_config_payload, token2022_mint,
        )
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        mint_bytes = token2022_mint([
            (1, fee_config_payload(older_bps=100, older_max=10**12,
                                   newer_bps=100, newer_max=10**12)),
        ])
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, mint_owner=str(TOKEN_2022_PROGRAM_ID),
            mint_bytes=mint_bytes)
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            manifest_path, selected = asyncio.run(_auto_pump_manifest(mint))
        try:
            self.assertEqual(selected["mint_localnet_policy"], "token2022_transfer_fee")
            self.assertEqual(selected["base_token_program"], str(TOKEN_2022_PROGRAM_ID))
        finally:
            manifest_path.unlink(missing_ok=True)

    def test_auto_pump_manifest_rejects_token2022_unsupported_extension(self):
        from collector.tests.test_token2022_localnet_policy import token2022_mint
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        mint_bytes = token2022_mint([
            (14, bytes(32) + bytes([9]) * 32),  # active transfer hook
        ])
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, mint_owner=str(TOKEN_2022_PROGRAM_ID),
            mint_bytes=mint_bytes)
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc,
        ):
            with self.assertRaisesRegex(
                RuntimeError, "mint_policy_unsupported:token2022_transfer_hook_present"):
                asyncio.run(_auto_pump_manifest(mint))

    def test_auto_pump_manifest_rejects_token2022_vault_owner_mismatch(self):
        # The vault at the Token-2022 derivation must be owned by the
        # Token-2022 program; a classic-owned account there is not the
        # curve's vault for this mint.
        from collector.tests.test_token2022_localnet_policy import token2022_mint
        mint = str(Pubkey.new_unique())
        curve_data = bytearray(206)
        curve_data[:8] = bytes.fromhex("17b7f83760d8ac60")
        curve_data[48] = 0
        env, rpc, _curve = self._pump_manifest_rpc_fixture(
            mint, curve_data, mint_owner=str(TOKEN_2022_PROGRAM_ID),
            mint_bytes=token2022_mint([]))
        base_rpc = rpc

        def rpc_bad_vault(url, method, params, _bearer=None):
            result = base_rpc(url, method, params, _bearer)
            address = params[0]
            curve = str(Pubkey.find_program_address(
                [b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMP_PROGRAM_ID)[0])
            vault_2022 = ata(Pubkey.from_string(curve), Pubkey.from_string(mint),
                             TOKEN_2022_PROGRAM_ID)
            if address == vault_2022 and result.get("value"):
                result = {**result, "value": {**result["value"], "owner": str(TOKEN_PROGRAM_ID)}}
            return result
        with patch.dict("os.environ", env), patch(
            "collector.local_p0_roundtrip._rpc", side_effect=rpc_bad_vault,
        ):
            with self.assertRaisesRegex(RuntimeError, "vault_owner_mismatch"):
                asyncio.run(_auto_pump_manifest(mint))

    def test_auto_pump_manifest_rejects_same_provider_host_and_single_rpc_configuration(self):
        mint = str(Pubkey.new_unique())
        with patch.dict("os.environ", {
            "SOLANA_PROVIDER_A_HTTP": "https://same.example/a",
            "SOLANA_PROVIDER_B_HTTP": "https://same.example/b",
            "PUMP_LOCALNET_SOURCE_RPC": "https://same.example/a",
        }):
            with self.assertRaisesRegex(RuntimeError, "not_independent"):
                asyncio.run(_auto_pump_manifest(mint))
        with patch.dict("os.environ", {
            "PUMP_LOCALNET_SOURCE_RPC": "https://rpc-a.example",
        }, clear=True):
            with self.assertRaisesRegex(RuntimeError, "requires_two_https_rpc"):
                asyncio.run(_auto_pump_manifest(mint))

    def test_auto_manifest_rejects_token2022_and_stale_or_missing_candidates(self):
        pool, mint = str(Pubkey.new_unique()), str(Pubkey.new_unique())
        row = {
            "token_mint": mint, "pair_address": pool,
            "quote_token_address": str(WSOL_MINT),
            "liquidity_quote": "2.5", "liquidity_usd": "500",
            "observed_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc),
        }
        def rpc(_url, _method, params):
            owner = str(PUMPSWAP_PROGRAM_ID) if params[0] == pool else str(TOKEN_2022_PROGRAM_ID)
            return {"value": {"owner": owner, "data": ["AQID", "base64"]}}
        with patch.dict("os.environ", {"PUMP_LOCALNET_SOURCE_RPC": "https://rpc.example"}), \
             patch("collector.local_p0_roundtrip._rpc", side_effect=rpc):
            with self.assertRaisesRegex(RuntimeError, "no_fresh_pumpswap_pool_passed"):
                asyncio.run(_auto_pumpswap_manifest(_FakePool([row])))
            with self.assertRaisesRegex(RuntimeError, "no_fresh_sol_quoted_pumpswap_pool"):
                asyncio.run(_auto_pumpswap_manifest(_FakePool([])))

    def test_localnet_trade_requires_recent_persisted_adaptive_entry(self):
        from datetime import datetime, timezone
        account_id = __import__("uuid").uuid4()
        decision_id = __import__("uuid").uuid4()
        decision = {"decision_id": decision_id, "action": "EnterPaperResearch", "score": 78,
                    "reasons": ["validated"], "created_at": datetime.now(timezone.utc), "age_ms": 0,
                    "paused": False, "entries_frozen": False}
        accepted = asyncio.run(_require_recent_paper_entry(
            _FakePool([decision]), account_id, "A" * 32, decision_id,
        ))
        self.assertEqual(accepted["action"], "EnterPaperResearch")
        with self.assertRaisesRegex(RuntimeError, "fresh_persisted_paper_entry_decision"):
            asyncio.run(_require_recent_paper_entry(_FakePool([]), account_id, "A" * 32))

    def test_newer_watch_or_reject_revokes_older_entry_for_localnet(self):
        from datetime import datetime, timezone, timedelta
        account_id = __import__("uuid").uuid4()
        now = datetime.now(timezone.utc)
        older_entry = {
            "action": "EnterPaper", "score": 82,
            "reasons": ["previously_valid"], "created_at": now - timedelta(seconds=5),
        }
        newer_watch = {
            "action": "Watch", "score": 40,
            "reasons": ["evidence_degraded"], "created_at": now,
        }
        with self.assertRaisesRegex(RuntimeError, "fresh_persisted_paper_entry_decision"):
            asyncio.run(_require_recent_paper_entry(
                _FakePool([newer_watch, older_entry]), account_id, "A" * 32,
            ))

    def test_localnet_entry_is_blocked_when_paper_account_is_paused_or_frozen(self):
        from datetime import datetime, timezone
        from uuid import uuid4
        account_id = uuid4()
        decision = {
            "decision_id": uuid4(), "action": "EnterPaper",
            "score": 90, "reasons": ["entry"], "created_at": datetime.now(timezone.utc),
            "age_ms": 0, "paused": True, "entries_frozen": False,
        }
        with self.assertRaisesRegex(RuntimeError, "account_paused_or_frozen"):
            asyncio.run(_require_recent_paper_entry(
                _FakePool([decision]), account_id, "A" * 32, decision["decision_id"],
            ))

    def test_localnet_rejects_a_superseded_decision_id(self):
        from datetime import datetime, timezone
        from uuid import uuid4
        account_id = uuid4()
        requested_decision = uuid4()
        newest_decision = {
            "decision_id": uuid4(), "action": "EnterPaper",
            "score": 90, "reasons": ["newer"], "created_at": datetime.now(timezone.utc), "age_ms": 0,
            "paused": False, "entries_frozen": False,
        }
        with self.assertRaisesRegex(RuntimeError, "decision_superseded"):
            asyncio.run(_require_recent_paper_entry(
                _FakePool([newest_decision]), account_id, "A" * 32, requested_decision,
            ))


    def _fresh_intent_rows(self):
        import hashlib
        import time
        from uuid import uuid4
        account_id = uuid4()
        intent_id = uuid4()
        mint = "M" * 32
        pool = "P" * 32
        observation_id = "obs-" + "a" * 32
        now_ms = int(time.time() * 1000)
        envelope = json.dumps({
            "schema_version": 1,
            "mint": mint,
            "generated_at_ms": now_ms,
            "parts": {},
            "provenance": [],
        }, separators=(",", ":"))
        digest = hashlib.sha256(envelope.encode()).hexdigest()
        route_fingerprint = hashlib.sha256(
            f"{mint}|pumpswap|{pool}|123|{now_ms}|100000000|200000000|200000000|80000000".encode()
        ).hexdigest()
        evidence = {
            "pumpfun_pumpswap_quote": {
                "source": "pumpfun_pumpswap_dual_rpc",
                "pool_address": pool,
                "slot": 123,
                "quote_input_raw": "100000000",
                "quote": {
                    "quote_input_raw": 100000000,
                    "costs_complete": True,
                    "buy_base_gross_raw": 200000000,
                    "buy_transfer_fee_raw": 0,
                    "base_received_raw": 200000000,
                    "sell_transfer_fee_raw": 0,
                    "base_delivered_to_pool_raw": 200000000,
                    "sell_quote_net_raw": 80000000,
                },
                "fee_provenance": {
                    "base_mint_owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                    "provider_a_slot": 123,
                    "provider_b_slot": 123,
                },
                "observed_at_ms": now_ms,
            }
        }
        row = {
            "intent_id": intent_id, "account_id": account_id, "observation_id": observation_id,
            "mint": mint, "status": "claimed", "paused": False, "entries_frozen": False,
            "action": "EnterPaper", "observed_at_ms": now_ms, "age_ms": 0,
            "route_observed_at_ms": now_ms, "route_venue": "pumpswap",
            "pool_address": pool, "bonding_curve_address": None,
            "route_slot": 123, "quote_input_raw": 100000000,
            "buy_token_amount_raw": 200000000, "minimum_buy_token_raw": 200000000,
            "minimum_sell_quote_raw": 80000000,
            "route_fingerprint_sha256": route_fingerprint,
            "strategy_input_digest": digest, "strategy_input_envelope": envelope,
            "evidence": evidence,
        }
        latest = {"observation_id": observation_id, "action": "EnterPaper"}
        return row, latest

    def _fresh_pump_curve_intent_rows(self):
        import hashlib
        import time
        from uuid import uuid4
        account_id, intent_id = uuid4(), uuid4()
        mint = str(Pubkey.new_unique())
        curve = str(Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMP_PROGRAM_ID,
        )[0])
        observation_id = "pump-obs-" + "b" * 32
        now_ms = int(time.time() * 1000)
        envelope = json.dumps({
            "schema_version": 1, "mint": mint, "generated_at_ms": now_ms,
            "parts": {}, "provenance": [],
        }, separators=(",", ":"))
        digest = hashlib.sha256(envelope.encode()).hexdigest()
        route_fingerprint = hashlib.sha256(
            f"{mint}|pump|{curve}|123|{now_ms}|100000000|200000000|199000000|80000000".encode()
        ).hexdigest()
        evidence = {
            "pumpfun_curve_quote": {
                "source": "pumpfun_bonding_curve_onchain_rpc",
                "curve_address": curve, "slot": 123,
                "quote_size_lamports": 100000000,
                "provider_quorum": True, "fee_schedule_complete": True,
                "execution_ready": False, "observed_at_ms": now_ms,
                "net_quote": {
                    "venue": "pump_bonding_curve",
                    "quote_input_lamports": 100000000,
                    "buy_tokens_gross_raw": 200000000,
                    "tokens_received_raw": 199000000,
                    "tokens_delivered_to_curve_raw": 198000000,
                    "sell_quote_net_lamports": 80000000,
                    "execution_ready": False,
                    "chain_costs": {"complete": False},
                },
            }
        }
        row = {
            "intent_id": intent_id, "account_id": account_id, "observation_id": observation_id,
            "mint": mint, "status": "claimed", "paused": False, "entries_frozen": False,
            "action": "EnterPaperResearch", "observed_at_ms": now_ms, "age_ms": 0,
            "route_observed_at_ms": now_ms, "route_venue": "pump",
            "pool_address": None, "bonding_curve_address": curve,
            "route_slot": 123, "quote_input_raw": 100000000,
            "buy_token_amount_raw": 200000000, "minimum_buy_token_raw": 199000000,
            "minimum_sell_quote_raw": 80000000,
            "route_fingerprint_sha256": route_fingerprint,
            "strategy_input_digest": digest, "strategy_input_envelope": envelope,
            "evidence": evidence,
        }
        latest = {"observation_id": observation_id, "action": "EnterPaperResearch"}
        return row, latest

    def test_pump_curve_intent_requires_exact_pda_and_net_round_trip(self):
        row, latest = self._fresh_pump_curve_intent_rows()
        result = asyncio.run(_require_fresh_localnet_intent(
            _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
            row["mint"], "pump", row["bonding_curve_address"],
            row["route_fingerprint_sha256"],
        ))
        self.assertEqual(result["route_venue"], "pump")
        self.assertIsNone(result["pool_address"])

    def test_pump_curve_intent_rejects_gross_buy_amount_substitution(self):
        row, latest = self._fresh_pump_curve_intent_rows()
        row["evidence"]["pumpfun_curve_quote"]["net_quote"]["buy_tokens_gross_raw"] += 1
        with self.assertRaisesRegex(RuntimeError, "localnet_intent_pump_curve_buy_amount_mismatch"):
            asyncio.run(_require_fresh_localnet_intent(
                _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
                row["mint"], "pump", row["bonding_curve_address"],
                row["route_fingerprint_sha256"],
            ))

    def test_pumpswap_manifest_accepts_token2022_base_and_derives_2022_vaults(self):
        # Batch 51: Token-2022 base mint is admissible; base vaults and
        # the user-side derivations bind to the Token-2022 program while
        # the WSOL quote side stays classic.
        pool, mint = Pubkey.new_unique(), Pubkey.new_unique()
        venue, accounts, clone_accounts = _load_manifest(self._manifest("pumpswap", {
            "pool": str(pool),
            "base_mint": str(mint),
            "quote_mint": str(WSOL_MINT),
            "base_token_program": str(TOKEN_2022_PROGRAM_ID),
            "quote_token_program": str(TOKEN_PROGRAM_ID),
        }))
        self.assertEqual(venue, "pumpswap")
        self.assertEqual(accounts["base_token_program"], str(TOKEN_2022_PROGRAM_ID))
        self.assertEqual(
            accounts["pool_base_token_account"], ata(pool, mint, TOKEN_2022_PROGRAM_ID))
        self.assertEqual(
            accounts["pool_quote_token_account"], ata(pool, WSOL_MINT, TOKEN_PROGRAM_ID))
        self.assertIn(accounts["pool_base_token_account"], clone_accounts)

    def test_pumpswap_manifest_rejects_token2022_quote_program(self):
        pool, mint = Pubkey.new_unique(), Pubkey.new_unique()
        with self.assertRaisesRegex(ValueError, "wsol_quote_unsupported"):
            _load_manifest(self._manifest("pumpswap", {
                "pool": str(pool),
                "base_mint": str(mint),
                "quote_mint": str(WSOL_MINT),
                "base_token_program": str(TOKEN_2022_PROGRAM_ID),
                "quote_token_program": str(TOKEN_2022_PROGRAM_ID),
            }))

    def test_localnet_intent_accepts_token2022_with_consistent_transfer_fees(self):
        # Batch 51: a Token-2022 intent whose quote fee arithmetic is
        # internally consistent passes the runner's revalidation.
        import hashlib
        row, latest = self._fresh_intent_rows()
        quote = row["evidence"]["pumpfun_pumpswap_quote"]["quote"]
        quote["buy_transfer_fee_raw"] = 2_000_000
        quote["base_received_raw"] = 198_000_000
        quote["sell_transfer_fee_raw"] = 1_980_000
        quote["base_delivered_to_pool_raw"] = 196_020_000
        row["evidence"]["pumpfun_pumpswap_quote"]["fee_provenance"]["base_mint_owner"] = (
            "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
        row["minimum_buy_token_raw"] = 198_000_000
        row["route_fingerprint_sha256"] = hashlib.sha256(
            f"{row['mint']}|pumpswap|{row['pool_address']}|123|"
            f"{row['route_observed_at_ms']}|100000000|200000000|198000000|80000000".encode()
        ).hexdigest()
        result = asyncio.run(_require_fresh_localnet_intent(
            _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
            row["mint"], "pumpswap", row["pool_address"],
            row["route_fingerprint_sha256"],
        ))
        self.assertEqual(result["intent_id"], row["intent_id"])

    def test_localnet_intent_rejects_token2022_with_broken_fee_arithmetic(self):
        # The fee is nonzero but base_received was not reduced by it:
        # the quote's identity gross - buy fee = received is broken.
        row, latest = self._fresh_intent_rows()
        quote = row["evidence"]["pumpfun_pumpswap_quote"]["quote"]
        quote["buy_transfer_fee_raw"] = 2_000_000
        quote["base_delivered_to_pool_raw"] = 200_000_000
        row["evidence"]["pumpfun_pumpswap_quote"]["fee_provenance"]["base_mint_owner"] = (
            "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
        with self.assertRaisesRegex(RuntimeError, "localnet_intent_observation_route_mismatch"):
            asyncio.run(_require_fresh_localnet_intent(
                _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
                row["mint"], "pumpswap", row["pool_address"],
                row["route_fingerprint_sha256"],
            ))

    def test_localnet_intent_requires_exact_fresh_route_and_digest(self):
        row, latest = self._fresh_intent_rows()
        pool = _SequencedPool([row, latest])
        result = asyncio.run(_require_fresh_localnet_intent(
            pool, row["intent_id"], row["account_id"], row["mint"],
            "pumpswap", row["pool_address"], row["route_fingerprint_sha256"],
        ))
        self.assertEqual(result["intent_id"], row["intent_id"])
        self.assertIn("paper_localnet_candidate_intents", pool.connection.queries[0])

    def test_localnet_intent_rejects_route_pool_substitution(self):
        row, latest = self._fresh_intent_rows()
        with self.assertRaisesRegex(RuntimeError, "route_identity_mismatch"):
            asyncio.run(_require_fresh_localnet_intent(
                _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
                row["mint"], "pumpswap", "Q" * 32, row["route_fingerprint_sha256"],
            ))

    def test_localnet_intent_rejects_tampered_strategy_input(self):
        row, latest = self._fresh_intent_rows()
        row["strategy_input_envelope"] += " "
        with self.assertRaisesRegex(RuntimeError, "strategy_input_digest_mismatch"):
            asyncio.run(_require_fresh_localnet_intent(
                _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
                row["mint"], "pumpswap", row["pool_address"], row["route_fingerprint_sha256"],
            ))

    def test_localnet_intent_rejects_superseded_strategy_observation(self):
        row, _latest = self._fresh_intent_rows()
        latest = {"observation_id": "newer-observation", "action": "Watch"}
        with self.assertRaisesRegex(RuntimeError, "strategy_observation_superseded"):
            asyncio.run(_require_fresh_localnet_intent(
                _SequencedPool([row, latest]), row["intent_id"], row["account_id"],
                row["mint"], "pumpswap", row["pool_address"], row["route_fingerprint_sha256"],
            ))

    def test_strategy_input_fetch_fails_closed_without_internal_hmac_secret(self):
        with self.assertRaisesRegex(LocalValidatorError, "internal_paper_secret_missing"):
            asyncio.run(fetch_strategy_input_envelope(
                str(Pubkey.new_unique()), "00000000-0000-0000-0000-000000000001",
                api_base_url="http://127.0.0.1:1", internal_secret="x",
            ))


if __name__ == "__main__":
    unittest.main()
