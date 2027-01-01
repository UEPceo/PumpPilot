"""Authenticated real-cost producer tests (design P-B, curve venue).

The full pipeline runs end to end on a synthetic-but-real-shaped
mainnet snapshot: dual-RPC source accounts -> exact unsigned builders
-> stateful fork session (BUY then SELL on the cloned state) ->
authenticated assembly -> the consolidated contract. The internal
verdict must be mainnet-ready under the producer's own trust anchor
and fail closed under any other; the dry shell must still never
authorize. Session amounts are checked against the chain-measured
fee basis (issue #823 landed vector): buy components are charged on
the net entering the curve, solved from the max-cost limit.
"""
import asyncio
import base64
import hashlib
import json
import unittest
from unittest import mock
from datetime import datetime, timezone

from solders.keypair import Keypair
from solders.pubkey import Pubkey

from collector.mainnet_execution_evidence import assess_mainnet_execution_evidence
from collector.pumpfun_curve_quotes import (
    BONDING_CURVE_DISCRIMINATOR, CurveState,
)
from collector import real_cost_producer as producer_module
from collector.execution_readiness import MAINNET_GENESIS_HASH
from collector.real_cost_producer import (
    AccountState, AtaInput, BlockhashObservation, FeeScheduleInput,
    PriorityFeeInput, ProviderDescriptor, RealCostProducerError,
    ReferenceForkSimulator, SessionRequest, SourceSnapshot, TipPolicyInput,
    build_venue_transactions, curve_account_map, derive_curve_fee_schedule,
    hmac_secret_from_env, observe_source_snapshot,
    open_manifest_envelope, produce_curve_evidence, seal_manifest_envelope,
    simulator_keypair_from_env, _curve_amounts, _curve_buy_net_and_fees,
    _fee_component,
)
from collector.stateful_evidence_dry import (
    dry_stateful_evidence_assessment, producer_stateful_evidence_assessment,
)

NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
OWNER_KEYPAIR = Keypair.from_seed(bytes(range(32)))
SIMULATOR_KEYPAIR = Keypair.from_seed(bytes(reversed(range(32))))
OWNER = str(OWNER_KEYPAIR.pubkey())
MINT_KEYPAIR = Keypair.from_seed(b"\x2a" * 32)
MINT = str(MINT_KEYPAIR.pubkey())
GENESIS = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SYSTEM_PROGRAM = "11111111111111111111111111111111"
COMPUTE_BUDGET = "ComputeBudget111111111111111111111111111111"
ATA_PROGRAM = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
TIP_ACCOUNT = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"
PROVIDERS = ("publicnode", "solana-public")
QUOTE_IN = 30_000_000
FUNDING = 60_000_000
RATES = (95, 30, 20, 0)  # protocol, creator, lp, block0 bps


def curve_data(*, vt=1_073_000_000_000_000, vq=30_000_000_000,
               rt=793_100_000_000_000, rq=0, supply=1_000_000_000_000_000,
               creator=None):
    creator = creator or OWNER
    raw = bytearray(81)
    raw[0:8] = BONDING_CURVE_DISCRIMINATOR
    for offset, value in ((8, vt), (16, vq), (24, rt), (32, rq), (40, supply)):
        raw[offset:offset + 8] = int(value).to_bytes(8, "little")
    raw[48] = 0
    raw[49:81] = bytes(Pubkey.from_string(creator))
    return bytes(raw)


def token_account_data(mint, owner, amount, *, token2022=False, withheld=0):
    raw = bytearray(165)
    raw[0:32] = bytes(Pubkey.from_string(mint))
    raw[32:64] = bytes(Pubkey.from_string(owner))
    raw[64:72] = int(amount).to_bytes(8, "little")
    raw[108] = 1
    if token2022:
        raw += bytes((2,))  # account-type tag
        raw += (2).to_bytes(2, "little") + (8).to_bytes(2, "little")
        raw += int(withheld).to_bytes(8, "little")
    return bytes(raw)


def account(address, owner, lamports, data=b""):
    return AccountState(address=address, owner=owner, lamports=lamports, data=data)


def build_snapshot(accounts_map, *, token2022=False, ata_exists=False,
                   user_base_amount=0, mint_data=None):
    curve = accounts_map["bonding_curve"]
    wsol = accounts_map["quote_mint"]
    base_program = TOKEN_2022_PROGRAM if token2022 else TOKEN_PROGRAM
    entries = {}
    for address in set(accounts_map.values()) | {OWNER, MINT}:
        entries[address] = account(address, "BPFLoaderUpgradeab1e11111111111111111111111",
                                   1_461_600, b"\x00" * 32)
    entries[OWNER] = account(OWNER, SYSTEM_PROGRAM, 0)
    entries[MINT] = account(
        MINT, base_program, 1_462_000,
        mint_data if mint_data is not None
        else (bytes(82) if not token2022 else bytes(250)))
    entries[curve] = account(
        curve, "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
        5_000_000_000, curve_data())
    entries[accounts_map["associated_base_bonding_curve"]] = account(
        accounts_map["associated_base_bonding_curve"], base_program, 2_039_280,
        token_account_data(MINT, curve, 793_100_000_000_000, token2022=token2022))
    entries[accounts_map["associated_quote_bonding_curve"]] = account(
        accounts_map["associated_quote_bonding_curve"], TOKEN_PROGRAM, 2_039_280,
        token_account_data(wsol, curve, 0))
    entries[accounts_map["associated_quote_user"]] = account(
        accounts_map["associated_quote_user"], TOKEN_PROGRAM, 2_039_280,
        token_account_data(wsol, OWNER, 0))
    if ata_exists:
        entries[accounts_map["associated_base_user"]] = account(
            accounts_map["associated_base_user"], base_program, 2_039_280,
            token_account_data(MINT, OWNER, user_base_amount, token2022=token2022))
    else:
        entries[accounts_map["associated_base_user"]] = account(
            accounts_map["associated_base_user"], SYSTEM_PROGRAM, 0)
    entries[COMPUTE_BUDGET] = account(COMPUTE_BUDGET, "NativeLoader1111111111111111111111111111111", 1)
    entries[ATA_PROGRAM] = account(ATA_PROGRAM, "BPFLoaderUpgradeab1e11111111111111111111111", 1_461_600, b"\x00" * 32)
    entries[TIP_ACCOUNT] = account(TIP_ACCOUNT, SYSTEM_PROGRAM, 1_000_000)
    return SourceSnapshot(
        accounts=entries, provider_ids=PROVIDERS, provider_slots=(500, 501))


def fee_schedule(*, token2022=False):
    return FeeScheduleInput(
        token_program="token_2022" if token2022 else "spl_token",
        protocol_fee_bps=RATES[0], creator_fee_bps=RATES[1],
        lp_fee_bps=RATES[2], block0_fee_bps=RATES[3],
        source_slot=500, observed_slot=501, max_slot_age=2,
        provider_ids=PROVIDERS, provider_slots=(500, 501), observed_at=NOW,
        token_fee_epoch=3 if token2022 else None,
        transfer_fee_basis_points=100 if token2022 else 0,
        transfer_fee_max_raw=1_000_000 if token2022 else 0)


def blockhash():
    return BlockhashObservation(
        blockhash="11111111111111111111111111111111",
        provider_ids=PROVIDERS, provider_block_heights=(1000, 1001),
        last_valid_block_height=1150, minimum_remaining_blocks=5,
        observed_at=NOW)


def produce(*, token2022=False, ata_exists=False, tip=False, mint_data=None):
    accounts_map = curve_account_map(MINT, OWNER)
    if token2022:
        accounts_map = dict(accounts_map, base_token_program=TOKEN_2022_PROGRAM)
        # The pinned builder derives ATAs from the map's token program;
        # rebuild user/curve ATAs under Token-2022.
        from collector.pump_instruction_builder import (
            ASSOCIATED_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID)
        def ata(owner_, mint_):
            return str(Pubkey.find_program_address(
                [bytes(Pubkey.from_string(owner_)), bytes(TOKEN_2022_PROGRAM_ID),
                 bytes(Pubkey.from_string(mint_))], ASSOCIATED_TOKEN_PROGRAM_ID)[0])
        accounts_map["associated_base_user"] = ata(OWNER, MINT)
        accounts_map["associated_base_bonding_curve"] = ata(
            accounts_map["bonding_curve"], MINT)
    snapshot = build_snapshot(
        accounts_map, token2022=token2022, ata_exists=ata_exists,
        mint_data=mint_data)
    schedule = fee_schedule(token2022=token2022)
    transfer_config = None
    if token2022:
        from collector.pump_account_decoders import TransferFee
        transfer_config = TransferFee(3, 1_000_000, 100)
    from collector.pumpfun_curve_quotes import decode_curve_raw
    curve_account = snapshot.account(accounts_map["bonding_curve"])
    state = decode_curve_raw(
        MINT, accounts_map["bonding_curve"], 500,
        curve_account.owner, curve_account.data)
    amounts = _curve_amounts(state, schedule, QUOTE_IN, transfer_config)
    if token2022 and not ata_exists and mint_data is not None:
        from collector.real_cost_producer import (
            rent_exempt_lamports, token2022_ata_account_len)
        create_rent = rent_exempt_lamports(token2022_ata_account_len(
            mint_data, mint_owner=TOKEN_2022_PROGRAM))
    else:
        create_rent = 2_039_280
    ata = AtaInput(
        state="existing" if ata_exists else "create",
        rent_lamports=0 if ata_exists else create_rent, observed_at=NOW)
    priority = PriorityFeeInput(
        compute_unit_limit=200_000, micro_lamports_per_cu=10_000)
    tip_buy = TipPolicyInput(
        mode="bundle", tip_lamports=100_000, tip_account=TIP_ACCOUNT) if tip \
        else TipPolicyInput(mode="none")
    transactions = build_venue_transactions(
        builder_venue="pump", accounts=accounts_map, owner=OWNER,
        buy_amount_raw=amounts["gross_tokens"], buy_limit_raw=QUOTE_IN,
        sell_amount_raw=amounts["received"], sell_limit_raw=amounts["net_sell"],
        recent_blockhash=blockhash().blockhash, ata_create=not ata_exists,
        priority_buy=priority, priority_sell=priority,
        tip_buy=tip_buy, tip_sell=TipPolicyInput(mode="none"))
    backend = ReferenceForkSimulator(SIMULATOR_KEYPAIR)
    session_id = "rcp-test-session-0000000001"
    request = SessionRequest(
        session_id=session_id, venue_id=transactions.venue_id,
        builder_venue="pump", mint=MINT, owner=OWNER,
        token_program=schedule.token_program, snapshot=snapshot,
        transactions=transactions, fee_schedule=schedule, ata=ata,
        ata_address=accounts_map["associated_base_user"],
        priority_buy=priority, priority_sell=priority,
        tip_buy=tip_buy, tip_sell=TipPolicyInput(mode="none"),
        owner_funding_lamports=FUNDING)
    legs = backend.run_session(request)
    from collector.real_cost_producer import assemble_evidence
    produced = assemble_evidence(
        mint=MINT, owner=OWNER, blockhash=blockhash(), snapshot=snapshot,
        fee_schedule=schedule, ata=ata,
        ata_address=accounts_map["associated_base_user"],
        tip_buy=tip_buy, tip_sell=TipPolicyInput(mode="none"),
        priority_buy=priority, priority_sell=priority,
        transactions=transactions, session_id=session_id, legs=legs,
        backend=backend, observed_at=NOW)
    return produced, amounts, legs


class CurveProducerPipelineTests(unittest.TestCase):
    def test_pipeline_is_internally_ready_under_producer_anchor(self):
        produced, _amounts, _legs = produce()
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready)
        self.assertEqual(verdict.reasons, ())
        self.assertTrue(verdict.fee_schedule_complete)
        self.assertGreater(verdict.buy_all_in_fees_lamports, 0)
        self.assertGreater(verdict.sell_all_in_fees_lamports, 0)

    def test_session_amounts_follow_chain_fee_basis(self):
        """Buy fees are charged on the net entering the curve (issue
        #823, FEEMOTH landed vector), NOT carved out of the limit as
        quote_curve_net_round_trip still models them. This test used to
        pin the producer to the quote producer's math; that pin was
        the defect. The sell side keeps the shared deduction basis
        (components on the gross quote out)."""
        _produced, amounts, legs = produce()
        buy, sell = legs
        net = amounts["pool_quote_in"]
        rates = RATES

        def total(n):
            return n + sum(
                (n * bps + 9_999) // 10_000 if n and bps else 0
                for bps in rates)

        # The net is the maximal one whose total debit fits the limit.
        self.assertLessEqual(total(net), QUOTE_IN)
        self.assertGreater(total(net + 1), QUOTE_IN)
        self.assertEqual(amounts["buy_total_cost"], total(net))
        self.assertEqual(buy.fee_base_lamports, net)
        self.assertEqual(buy.protocol_fee_lamports, amounts["buy_protocol"])
        self.assertEqual(buy.creator_fee_lamports, amounts["buy_creator"])
        self.assertEqual(buy.lp_fee_lamports, amounts["buy_lp"])
        # Owner debit is the landed total cost, not the limit itself.
        self.assertEqual(
            buy.pre_quote_lamports - buy.post_quote_lamports,
            amounts["buy_total_cost"] + buy.network_fee_lamports
            + buy.priority_fee_lamports + buy.rent_lamports
            + buy.jito_tip_lamports)
        # CPMM runs on the net, exactly as the program settles it.
        vt, vq = 1_073_000_000_000_000, 30_000_000_000
        post_vq = vq + net
        post_vt = (vt * vq + post_vq - 1) // post_vq
        self.assertEqual(amounts["gross_tokens"], vt - post_vt)
        # Sell side: components are still computed on the gross out.
        gross_sell = amounts["gross_sell"]
        self.assertEqual(
            sell.protocol_fee_lamports,
            (gross_sell * RATES[0] + 9_999) // 10_000)
        self.assertEqual(sell.fee_base_lamports, gross_sell)
        self.assertEqual(buy.rent_lamports, 2_039_280)
        self.assertEqual(buy.post_token_raw - buy.pre_token_raw, amounts["received"])

    def test_curve_buy_split_matches_feemoth_chain_vector(self):
        """Regression vector from a landed buy (issue #823): FEEMOTH,
        finalized slot 488229977, limit 500,000,000 at 95+30 bps. The
        curve received 493,827,159 lamports of native SOL; the ceil
        components on that net are 4,691,359 and 1,481,482 and the
        total debit equals the limit exactly. The previous model,
        charging the components on the limit, produced a net of
        493,750,000 — 77,159 lamports less than what landed."""
        net, components = _curve_buy_net_and_fees(500_000_000, (95, 30, 0, 0))
        self.assertEqual(net, 493_827_159)
        self.assertEqual(components, (4_691_359, 1_481_482, 0, 0))
        self.assertEqual(net + sum(components), 500_000_000)
        # End to end through the amounts path with the same schedule.
        schedule = FeeScheduleInput(
            token_program="spl_token",
            protocol_fee_bps=95, creator_fee_bps=30,
            lp_fee_bps=0, block0_fee_bps=0,
            source_slot=500, observed_slot=501, max_slot_age=2,
            provider_ids=PROVIDERS, provider_slots=(500, 501),
            observed_at=NOW)
        state = CurveState(
            mint=MINT, address="curve", slot=100,
            virtual_token_reserves=1_073_000_000_000_000,
            virtual_quote_reserves=30_000_000_000,
            real_token_reserves=793_100_000_000_000,
            real_quote_reserves=0, token_total_supply=1_000_000_000_000_000,
            complete=False, creator=OWNER, quote_mint=None)
        amounts = _curve_amounts(state, schedule, 500_000_000, None)
        self.assertEqual(amounts["pool_quote_in"], 493_827_159)
        self.assertEqual(amounts["buy_protocol"], 4_691_359)
        self.assertEqual(amounts["buy_creator"], 1_481_482)
        self.assertEqual(amounts["buy_total_cost"], 500_000_000)

    def test_curve_vectors_match_talon_exact_amount_pair(self):
        """Second landed pair (issue #823, Talon test mint
        2KKekghomQm7J6i8GxawKJVdySrftxdsKvV4QnCjqxV6, Token-2022,
        native-SOL curve), both legs over 43,294,697,150 base units.

        Exact-amount buy (slot 487585541, tx 3Fq6FhYB...): fixed
        amount with max_sol_cost 1,250,171; the curve received
        1,210,525 and the total swap debit was 1,225,657, leaving
        24,514 of the limit unused. The helper reads the vector
        both ways: on the limit it returns the maximal purchasable
        net, on the landed debit it returns the landed net with its
        exact components. Limit and debit are different figures.

        Sell (slot 487587302, tx 5AXwAv3f...): the curve account
        fell by exactly the gross out 1,214,356 with NO System
        transfer in the transaction (the program debits its own
        account), and the deduction model on the gross reproduces
        the landed split: 11,537 at 95 bps and 3,644 at 30 bps,
        net 1,199,175 before the network fee."""
        net, components = _curve_buy_net_and_fees(1_250_171, (95, 30, 0, 0))
        self.assertEqual(net, 1_234_736)
        self.assertEqual(components, (11_730, 3_705, 0, 0))
        net, components = _curve_buy_net_and_fees(1_225_657, (95, 30, 0, 0))
        self.assertEqual(net, 1_210_525)
        self.assertEqual(components, (11_500, 3_632, 0, 0))
        self.assertEqual(net + sum(components), 1_225_657)
        gross_sell = 1_214_356
        sell_fees = (
            _fee_component(gross_sell, 95), _fee_component(gross_sell, 30))
        self.assertEqual(sell_fees, (11_537, 3_644))
        self.assertEqual(gross_sell - sum(sell_fees), 1_199_175)

    def test_dry_shell_reports_producer_but_never_authorizes(self):
        produced, _a, _l = produce()
        result = producer_stateful_evidence_assessment(produced, now=NOW)
        self.assertEqual(result["producer_authenticity"], "authenticated_producer")
        self.assertTrue(result["validator_execution_ready"])
        self.assertFalse(result["execution_ready"])
        self.assertFalse(result["mainnet_execution_ready"] is False
                         and result["execution_ready"])
        self.assertEqual(result["required_producer_inputs"], [])
        self.assertFalse(result["network_broadcast"])
        self.assertFalse(result["signature_created"])

    def test_dry_shell_rejects_plain_dicts(self):
        produced, _a, _l = produce()
        result = producer_stateful_evidence_assessment(
            produced.evidence_payload(), now=NOW)
        self.assertEqual(
            result["producer_authenticity"], "missing_authenticated_producer")
        self.assertFalse(result["validator_execution_ready"])
        legacy = dry_stateful_evidence_assessment(produced.evidence_payload(), now=NOW)
        self.assertFalse(legacy["execution_ready"])

    def test_wrong_trust_anchor_fails_closed(self):
        produced, _a, _l = produce()
        other = str(Keypair.from_seed(b"\x07" * 32).pubkey())
        verdict = assess_mainnet_execution_evidence(
            produced.evidence_payload(), now=NOW,
            trusted_simulator_pubkey=other)
        self.assertFalse(verdict.mainnet_execution_ready)
        self.assertIn(
            "stateful_simulator_attestation_signer_untrusted", verdict.reasons)

    def test_tampered_evidence_fails_closed(self):
        produced, _a, _l = produce()
        payload = produced.evidence_payload()
        payload["buy"]["simulation"]["post_quote_lamports"] -= 1
        verdict = assess_mainnet_execution_evidence(
            payload, now=NOW,
            trusted_simulator_pubkey=produced.simulator_pubkey)
        self.assertFalse(verdict.mainnet_execution_ready)

    def test_bundle_tip_leg_is_bound(self):
        produced, _a, legs = produce(tip=True)
        self.assertEqual(legs[0].jito_tip_lamports, 100_000)
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready)
        payload = produced.evidence_payload()
        self.assertEqual(
            payload["buy"]["jito_tip_policy"]["mode"], "bundle")
        self.assertIn("jito_bundle_bytes_base64", payload["manifest"]["legs"]["buy"])

    def test_token2022_existing_ata_pipeline(self):
        produced, amounts, legs = produce(token2022=True, ata_exists=True)
        self.assertGreater(amounts["buy_transfer"], 0)
        self.assertGreater(amounts["sell_transfer"], 0)
        self.assertEqual(legs[0].token_transfer_fee_raw, amounts["buy_transfer"])
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready, verdict.reasons)

    def test_token2022_ata_create_fails_closed(self):
        # The default fixture mint is 250 zero bytes -- not a
        # valid Token-2022 mint layout at all, so the shared mint
        # policy rejects it and creation stays fail-closed
        # (issue #823 keeps the verdict for unsupported mints).
        with self.assertRaises(RealCostProducerError):
            produce(token2022=True, ata_exists=False)

    def test_token2022_ata_create_supported_mint(self):
        # Issue #823: the measured pump profile -- inert metadata
        # extensions plus a TransferFeeConfig -- now creates the
        # ATA with its exact Token-2022 layout (182 bytes:
        # ImmutableOwner + TransferFeeAmount) and exact rent.
        from collector.tests.test_token2022_localnet_policy import (
            fee_config_payload, token2022_mint)
        mint_data = token2022_mint([
            (18, bytes(64)),                     # MetadataPointer
            (19, bytes(32)),                     # TokenMetadata
            (1, fee_config_payload(
                older_bps=100, older_max=1_000_000, older_epoch=3,
                newer_bps=100, newer_max=1_000_000, newer_epoch=3)),
        ])
        produced, amounts, legs = produce(
            token2022=True, ata_exists=False, mint_data=mint_data)
        self.assertEqual(legs[0].rent_lamports, 2_157_600)
        created = [a for a in legs[0].post_accounts
                   if a.owner == TOKEN_2022_PROGRAM
                   and len(a.data) == 182
                   and a.data[32:64] == bytes(Pubkey.from_string(OWNER))]
        self.assertEqual(len(created), 1)
        data = created[0].data
        self.assertEqual(data[165], 2)  # account-type tag
        self.assertEqual(
            int.from_bytes(data[64:72], "little"), amounts["received"])
        # TLVs in initialization order: ImmutableOwner (7, len 0),
        # then TransferFeeAmount (2, len 8, withheld starts at 0).
        self.assertEqual(int.from_bytes(data[166:168], "little"), 7)
        self.assertEqual(int.from_bytes(data[168:170], "little"), 0)
        self.assertEqual(int.from_bytes(data[170:172], "little"), 2)
        self.assertEqual(int.from_bytes(data[172:174], "little"), 8)
        self.assertEqual(int.from_bytes(data[174:182], "little"), 0)
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready, verdict.reasons)

    def test_token2022_ata_create_unsupported_mint_fails_closed(self):
        from collector.tests.test_token2022_localnet_policy import (
            token2022_mint)
        mint_data = token2022_mint([(9, b"")])  # NonTransferable
        with self.assertRaises(RealCostProducerError):
            produce(token2022=True, ata_exists=False,
                    mint_data=mint_data)


class Token2022AtaLayoutTests(unittest.TestCase):
    def test_curve_map_binds_the_mints_real_program(self):
        from collector.real_cost_producer import curve_account_map
        classic = curve_account_map(MINT, OWNER)
        self.assertEqual(classic["base_token_program"], TOKEN_PROGRAM)
        t22 = curve_account_map(
            MINT, OWNER, base_token_program=TOKEN_2022_PROGRAM)
        self.assertEqual(t22["base_token_program"], TOKEN_2022_PROGRAM)
        self.assertNotEqual(
            t22["associated_base_user"], classic["associated_base_user"])
        self.assertEqual(
            t22["associated_quote_user"], classic["associated_quote_user"])

    def test_rent_formula_reproduces_the_classic_constant(self):
        from collector.real_cost_producer import rent_exempt_lamports
        self.assertEqual(rent_exempt_lamports(165), 2_039_280)

    def test_lengths_and_withheld_patchability(self):
        from collector.real_cost_producer import (
            _patch_token_account, build_token2022_ata_data,
            token2022_ata_account_len)
        from collector.tests.test_token2022_localnet_policy import (
            fee_config_payload, token2022_mint)
        metadata_only = token2022_mint([(18, bytes(64)), (19, bytes(32))])
        self.assertEqual(
            token2022_ata_account_len(
                metadata_only, mint_owner=TOKEN_2022_PROGRAM), 170)
        with_fee = token2022_mint([(1, fee_config_payload())])
        self.assertEqual(
            token2022_ata_account_len(
                with_fee, mint_owner=TOKEN_2022_PROGRAM), 182)
        data = build_token2022_ata_data(
            with_fee, mint_owner=TOKEN_2022_PROGRAM,
            mint=MINT, owner=OWNER, amount=1_000)
        # The sell leg's withheld patcher must find the
        # TransferFeeAmount TLV inside the created layout.
        patched = _patch_token_account(data, amount=900, withheld_delta=7)
        self.assertEqual(int.from_bytes(patched[174:182], "little"), 7)
        self.assertEqual(int.from_bytes(patched[64:72], "little"), 900)


class EnvelopeAndSecretsTests(unittest.TestCase):
    def test_envelope_round_trip_and_tamper(self):
        secret = b"x" * 40
        payload = {"a": 1, "b": {"c": [1, 2, 3]}}
        envelope = seal_manifest_envelope(payload, secret)
        self.assertEqual(open_manifest_envelope(envelope, secret), payload)
        envelope["payload"]["a"] = 2
        with self.assertRaises(RealCostProducerError):
            open_manifest_envelope(envelope, secret)
        envelope = seal_manifest_envelope(payload, secret)
        with self.assertRaises(RealCostProducerError):
            open_manifest_envelope(envelope, b"y" * 40)

    def test_produced_evidence_seal_envelope_round_trip(self):
        # Regression: ProducedEvidence.seal_envelope used to pass the raw
        # in-process payload (datetime objects at every observed_at) to
        # the canonical envelope encoder, which rejects non-JSON-native
        # values, so sealing a real produced package always failed with
        # producer_payload_not_canonicalisable. The envelope must cover
        # the normalised evidence_payload() form.
        produced, _amounts, _legs = produce()
        secret = b"x" * 40
        envelope = produced.seal_envelope(secret)
        self.assertEqual(
            open_manifest_envelope(envelope, secret),
            produced.evidence_payload())

    def test_secret_loading_fails_closed(self):
        with self.assertRaises(RealCostProducerError):
            hmac_secret_from_env({})
        with self.assertRaises(RealCostProducerError):
            hmac_secret_from_env(
                {"PUMPPILOT_COST_PRODUCER_HMAC_SECRET": "short"})
        self.assertEqual(
            len(hmac_secret_from_env(
                {"PUMPPILOT_COST_PRODUCER_HMAC_SECRET": "z" * 32})), 32)
        with self.assertRaises(RealCostProducerError):
            simulator_keypair_from_env({})
        with self.assertRaises(RealCostProducerError):
            simulator_keypair_from_env(
                {"PUMPPILOT_STATEFUL_SIMULATOR_SECRET_KEY_B58": "not-base58!"})

    def test_tip_policy_rejects_noncanonical_account(self):
        with self.assertRaises(RealCostProducerError):
            TipPolicyInput(mode="bundle", tip_lamports=1000,
                           tip_account=OWNER)
        with self.assertRaises(RealCostProducerError):
            TipPolicyInput(mode="none", tip_lamports=5)


def global_fees_data():
    raw = bytearray(1104)
    raw[0:8] = bytes((167, 232, 232, 177, 200, 108, 114, 127))
    raw[105:113] = (95).to_bytes(8, "little")   # fee_basis_points
    raw[145] = 0                                # enable_migrate
    raw[154:162] = (30).to_bytes(8, "little")   # creator_fee_basis_points
    raw[1096:1104] = (0).to_bytes(8, "little")  # block0_tax_bps
    return bytes(raw)


def fee_config_data(lp=0):
    """Byte shape of the LIVE curve FeeConfig account
    (8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt, decoded
    2027-01-01 at a finalized slot): flat fees, ONE fee tier at
    threshold 0, ONE stable tier at threshold 0 and the exotic
    flat fees, every group (lp, 95, 30) in on-chain file order
    (lp, protocol, creator). The curve venue declares NO lp fee:
    every landed curve vector closes at 125 bps (design doc
    §5.4). The 20 bps lp of the PumpSwap FeeConfig
    (5PHirr8joyTMp9JMm6nW7hNDVyEYdkzDqazxPD7RaTjx) belongs to
    the AMM venue and must not leak into this fixture; the lp
    parameter exists only for the pass-through derivation test.
    """
    raw = bytearray(177)
    raw[0:8] = bytes((143, 52, 146, 187, 219, 123, 76, 155))
    raw[8] = 0                                  # bump; admin stays zeroed
    for i, v in enumerate((lp, 95, 30)):        # flat fees at 41
        raw[41 + i * 8:49 + i * 8] = v.to_bytes(8, "little")
    raw[65:69] = (1).to_bytes(4, "little")      # one fee tier
    raw[69:85] = (0).to_bytes(16, "little")     # tier threshold (u128)
    for i, v in enumerate((lp, 95, 30)):        # tier fees at 85
        raw[85 + i * 8:93 + i * 8] = v.to_bytes(8, "little")
    raw[109:113] = (1).to_bytes(4, "little")    # one stable tier
    raw[113:129] = (0).to_bytes(16, "little")   # stable threshold (u128)
    for i, v in enumerate((lp, 95, 30)):        # stable tier fees at 129
        raw[129 + i * 8:137 + i * 8] = v.to_bytes(8, "little")
    for i, v in enumerate((lp, 95, 30)):        # exotic flat fees at 153
        raw[153 + i * 8:161 + i * 8] = v.to_bytes(8, "little")
    return bytes(raw)


def derive_snapshot(accounts_map, fee_config=None):
    snapshot = build_snapshot(accounts_map)
    entries = dict(snapshot.accounts)
    entries[accounts_map["global"]] = account(
        accounts_map["global"],
        "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
        1_000_000, global_fees_data())
    entries[accounts_map["fee_config"]] = account(
        accounts_map["fee_config"],
        "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ",
        1_000_000, fee_config if fee_config is not None else fee_config_data())
    return SourceSnapshot(
        accounts=entries, provider_ids=PROVIDERS, provider_slots=(500, 501))


def token2022_mint_data():
    raw = bytearray(166 + 4 + 108)
    raw[36:44] = (1_000_000_000_000_000).to_bytes(8, "little")
    raw[165] = 1
    raw[166:168] = (1).to_bytes(2, "little")    # TLV type: TransferFeeConfig
    raw[168:170] = (108).to_bytes(2, "little")  # TLV length
    base = 170 + 72                             # older fee inside the payload
    raw[base:base + 8] = (0).to_bytes(8, "little")
    raw[base + 8:base + 16] = (1_000_000).to_bytes(8, "little")
    raw[base + 16:base + 18] = (50).to_bytes(2, "little")
    base = 170 + 90                             # newer fee
    raw[base:base + 8] = (500).to_bytes(8, "little")
    raw[base + 8:base + 16] = (2_000_000).to_bytes(8, "little")
    raw[base + 16:base + 18] = (100).to_bytes(2, "little")
    return bytes(raw)


class CurveFeeScheduleDerivationTests(unittest.TestCase):
    """Regression: the CLI's derive step must yield the schedule's token
    program NAME (``spl_token``/``token_2022``), never the program id.
    The inverted lookup shipped in P-B made every real derivation fail
    closed with ``producer_fee_schedule_token_program_unknown``; only
    the live VPS validation exposed it, because no test called derive.
    """

    def test_derive_spl_token_schedule(self):
        accounts_map = curve_account_map(MINT, OWNER)
        mint_data = bytearray(82)
        mint_data[36:44] = (1_000_000_000_000_000).to_bytes(8, "little")
        schedule = derive_curve_fee_schedule(
            derive_snapshot(accounts_map), accounts_map,
            mint_data=bytes(mint_data), mint_owner=TOKEN_PROGRAM,
            epoch=700, slot=500, trader=OWNER, observed_at=NOW)
        self.assertEqual(schedule.token_program, "spl_token")
        self.assertEqual(schedule.protocol_fee_bps, 95)
        self.assertEqual(schedule.creator_fee_bps, 30)
        # The live curve FeeConfig declares lp=0 (design doc §5.4):
        # the curve program charges no lp fee on either leg. The
        # 20 bps lp this assertion used to expect came from a
        # fixture modelled on the PumpSwap FeeConfig, a different
        # account where the lp fee is real.
        self.assertEqual(schedule.lp_fee_bps, 0)

    def test_derive_passes_through_declared_lp_fee(self):
        # The derivation is evidence-driven pass-through, NOT a
        # hardcoded zero: if the curve FeeConfig ever declares an
        # lp fee, the derived schedule must carry it (and the
        # landed accounting must then be re-verified before that
        # component is trusted — design doc §5.4). This synthetic
        # lp-bearing config is not a chain claim; the live account
        # declares lp=0 (the fee_config_data default).
        accounts_map = curve_account_map(MINT, OWNER)
        mint_data = bytearray(82)
        mint_data[36:44] = (1_000_000_000_000_000).to_bytes(8, "little")
        schedule = derive_curve_fee_schedule(
            derive_snapshot(accounts_map, fee_config=fee_config_data(lp=20)),
            accounts_map,
            mint_data=bytes(mint_data), mint_owner=TOKEN_PROGRAM,
            epoch=700, slot=500, trader=OWNER, observed_at=NOW)
        self.assertEqual(schedule.protocol_fee_bps, 95)
        self.assertEqual(schedule.creator_fee_bps, 30)
        self.assertEqual(schedule.lp_fee_bps, 20)

    def test_derive_token2022_schedule(self):
        accounts_map = curve_account_map(MINT, OWNER)
        schedule = derive_curve_fee_schedule(
            derive_snapshot(accounts_map), accounts_map,
            mint_data=token2022_mint_data(), mint_owner=TOKEN_2022_PROGRAM,
            epoch=700, slot=500, trader=OWNER, observed_at=NOW)
        self.assertEqual(schedule.token_program, "token_2022")
        self.assertEqual(schedule.token_fee_epoch, 700)
        self.assertEqual(schedule.transfer_fee_basis_points, 100)
        self.assertEqual(schedule.transfer_fee_max_raw, 2_000_000)

    def test_derive_token2022_zero_tax_schedule(self):
        # A Token-2022 mint without a TransferFeeConfig extension is a
        # valid zero-tax mint (the common pump.fun shape: metadata
        # extensions only). The derive must not die on the decoder's
        # extension_missing error; the snapshot bytes prove the zero.
        accounts_map = curve_account_map(MINT, OWNER)
        mint_data = bytearray(166 + 4)
        mint_data[36:44] = (1_000_000_000_000_000).to_bytes(8, "little")
        mint_data[165] = 1  # mint account type; TLV area holds only
        # the (0, 0) sentinel at 166: no extension is present.
        schedule = derive_curve_fee_schedule(
            derive_snapshot(accounts_map), accounts_map,
            mint_data=bytes(mint_data), mint_owner=TOKEN_2022_PROGRAM,
            epoch=700, slot=500, trader=OWNER, observed_at=NOW)
        self.assertEqual(schedule.token_program, "token_2022")
        self.assertEqual(schedule.token_fee_epoch, 700)
        self.assertEqual(schedule.transfer_fee_basis_points, 0)
        self.assertEqual(schedule.transfer_fee_max_raw, 0)


class SnapshotBatchingTests(unittest.TestCase):
    """Regression: publicnode's free gateway rejects getMultipleAccounts
    batches above 10 accounts (403), so snapshot observation must chunk
    to RPC_ACCOUNTS_BATCH_LIMIT while keeping exact dual agreement.
    The live VPS validation hit the 403 on the full curve account set.
    """

    ADDRESSES = [str(Keypair.from_seed(bytes([i]) * 32).pubkey())
                 for i in range(25)]

    def _providers(self):
        return (
            ProviderDescriptor(provider_id="publicnode",
                               url="https://provider-a.example"),
            ProviderDescriptor(provider_id="solana-public",
                               url="https://provider-b.example"))

    def _fake_rpc(self, chunk_sizes, *, disagree=False):
        slots = {"publicnode": [500, 499, 501], "solana-public": [500]}

        async def fake(session, provider, method, params):
            if method == "getGenesisHash":
                return MAINNET_GENESIS_HASH
            assert method == "getMultipleAccounts"
            chunk_sizes.append(len(params[0]))
            slot_list = slots[provider.provider_id]
            slot = slot_list.pop(0) if len(slot_list) > 1 else slot_list[0]
            values = []
            for address in params[0]:
                lamports = 1000
                if disagree and provider.provider_id == "solana-public" \
                        and address == self.ADDRESSES[7]:
                    lamports = 2000
                values.append({
                    "owner": TOKEN_PROGRAM, "lamports": lamports,
                    "data": [base64.b64encode(b"\x01\x02").decode(), "base64"],
                })
            return {"context": {"slot": slot}, "value": values}

        return fake

    def test_snapshot_chunks_to_batch_limit(self):
        chunk_sizes = []
        with mock.patch.object(
                producer_module, "_rpc", self._fake_rpc(chunk_sizes)):
            snapshot = asyncio.run(observe_source_snapshot(
                self._providers(), list(self.ADDRESSES), attempts=1))
        self.assertEqual(len(snapshot.accounts), 25)
        self.assertTrue(all(size <= 10 for size in chunk_sizes))
        self.assertEqual(chunk_sizes, [10, 10, 5, 10, 10, 5])
        # Provider slot is the minimum chunk slot it vouched for.
        self.assertEqual(snapshot.provider_slots, (499, 500))

    def test_snapshot_disagreement_still_fails_closed(self):
        chunk_sizes = []
        with mock.patch.object(
                producer_module, "_rpc",
                self._fake_rpc(chunk_sizes, disagree=True)):
            with self.assertRaises(RealCostProducerError):
                asyncio.run(observe_source_snapshot(
                    self._providers(), list(self.ADDRESSES), attempts=1))


if __name__ == "__main__":
    unittest.main()
