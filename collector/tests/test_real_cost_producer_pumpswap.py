"""Authenticated real-cost producer tests (design P-C, PumpSwap venue).

Same end-to-end discipline as the curve suite: a synthetic-but-real-
shaped pool snapshot (PDA-bound pool account, vault token accounts,
fee buckets inside the quote vault, signed virtual offset) runs
through builders -> stateful fork session -> authenticated assembly ->
the consolidated contract. Session amounts are cross-checked against
``quote_pumpswap_round_trip`` for the identical state and rates.
"""
import unittest
from datetime import datetime, timezone

from solders.keypair import Keypair
from solders.pubkey import Pubkey

from collector.mainnet_execution_evidence import assess_mainnet_execution_evidence
from collector.pump_account_decoders import (
    PUMPSWAP_POOL_DISC, PumpSwapPoolState, PumpSwapVaultState,
    decode_pumpswap_pool,
)
from collector.pumpfun_net_quote import PumpFeeRates
from collector.pumpswap_quotes import PumpSwapSnapshot, quote_pumpswap_round_trip
from collector.real_cost_producer import (
    AccountState, AtaInput, BlockhashObservation, FeeScheduleInput,
    PriorityFeeInput, RealCostProducerError, ReferenceForkSimulator,
    SessionRequest, SourceSnapshot, TipPolicyInput, assemble_evidence,
    build_venue_transactions, derive_pumpswap_fee_schedule,
    pumpswap_account_map, _pumpswap_amounts,
)
from collector.stateful_evidence_dry import producer_stateful_evidence_assessment

NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
OWNER_KEYPAIR = Keypair.from_seed(bytes(range(32)))
SIMULATOR_KEYPAIR = Keypair.from_seed(bytes(reversed(range(32))))
OWNER = str(OWNER_KEYPAIR.pubkey())
CREATOR = str(Keypair.from_seed(b"\x11" * 32).pubkey())
MINT = str(Keypair.from_seed(b"\x2a" * 32).pubkey())
WSOL = "So11111111111111111111111111111111111111112"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SYSTEM_PROGRAM = "11111111111111111111111111111111"
COMPUTE_BUDGET = "ComputeBudget111111111111111111111111111111"
ATA_PROGRAM = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
PUMPSWAP_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PROVIDERS = ("publicnode", "solana-public")
QUOTE_IN = 30_000_000
FUNDING = 60_000_000
BASE_RESERVE = 200_000_000_000_000
QUOTE_VAULT_AMOUNT = 85_000_000_000
PROTOCOL_FEES = 4_000_000
CREATOR_FEES = 2_000_000
VIRTUAL_QUOTE = 9_994_000_000  # boost sigma = 10 SOL over the buckets
RATES = PumpFeeRates(protocol_fee_bps=25, creator_fee_bps=30, lp_fee_bps=20)


def ata(owner, mint, program=TOKEN_PROGRAM):
    return str(Pubkey.find_program_address(
        [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(program)),
         bytes(Pubkey.from_string(mint))],
        Pubkey.from_string(ATA_PROGRAM))[0])


def pool_address_and_bump():
    derived, bump = Pubkey.find_program_address(
        [b"pool", (0).to_bytes(2, "little"), bytes(Pubkey.from_string(CREATOR)),
         bytes(Pubkey.from_string(MINT)), bytes(Pubkey.from_string(WSOL))],
        Pubkey.from_string(PUMPSWAP_PROGRAM))
    return str(derived), bump


def pool_data(pool, bump, *, mayhem=False):
    raw = bytearray(287)
    raw[0:8] = PUMPSWAP_POOL_DISC
    raw[8] = bump
    raw[9:11] = (0).to_bytes(2, "little")
    raw[11:43] = bytes(Pubkey.from_string(CREATOR))
    raw[43:75] = bytes(Pubkey.from_string(MINT))
    raw[75:107] = bytes(Pubkey.from_string(WSOL))
    raw[107:139] = bytes(Pubkey.from_string(ata(pool, MINT)))
    raw[139:171] = bytes(Pubkey.from_string(ata(pool, MINT)))
    raw[171:203] = bytes(Pubkey.from_string(ata(pool, WSOL)))
    raw[203:211] = (123_456_789).to_bytes(8, "little")
    raw[211:243] = bytes(Pubkey.from_string(CREATOR))
    raw[243] = 1 if mayhem else 0
    raw[244] = 0
    raw[245:261] = VIRTUAL_QUOTE.to_bytes(16, "little", signed=True)
    raw[261:269] = RATES.creator_fee_bps.to_bytes(8, "little")
    raw[269] = 1
    raw[270] = 0
    raw[271:279] = PROTOCOL_FEES.to_bytes(8, "little")
    raw[279:287] = CREATOR_FEES.to_bytes(8, "little")
    return bytes(raw)


def token_account_data(mint, owner, amount):
    raw = bytearray(165)
    raw[0:32] = bytes(Pubkey.from_string(mint))
    raw[32:64] = bytes(Pubkey.from_string(owner))
    raw[64:72] = int(amount).to_bytes(8, "little")
    raw[108] = 1
    return bytes(raw)


def account(address, owner, lamports, data=b""):
    return AccountState(address=address, owner=owner, lamports=lamports, data=data)


def build_snapshot(accounts_map, pool, bump, *, ata_exists=True, mayhem=False):
    entries = {}
    for address in set(accounts_map.values()) | {OWNER, MINT}:
        entries[address] = account(
            address, "BPFLoaderUpgradeab1e11111111111111111111111",
            1_461_600, b"\x00" * 32)
    entries[OWNER] = account(OWNER, SYSTEM_PROGRAM, 0)
    entries[MINT] = account(MINT, TOKEN_PROGRAM, 1_462_000, bytes(82))
    entries[pool] = account(pool, PUMPSWAP_PROGRAM, 5_000_000_000,
                            pool_data(pool, bump, mayhem=mayhem))
    entries[accounts_map["pool_base_token_account"]] = account(
        accounts_map["pool_base_token_account"], TOKEN_PROGRAM, 2_039_280,
        token_account_data(MINT, pool, BASE_RESERVE))
    entries[accounts_map["pool_quote_token_account"]] = account(
        accounts_map["pool_quote_token_account"], TOKEN_PROGRAM, 2_039_280,
        token_account_data(WSOL, pool, QUOTE_VAULT_AMOUNT))
    entries[accounts_map["user_quote_token_account"]] = account(
        accounts_map["user_quote_token_account"], TOKEN_PROGRAM, 2_039_280,
        token_account_data(WSOL, OWNER, 0))
    user_ata = accounts_map["user_base_token_account"]
    if ata_exists:
        entries[user_ata] = account(
            user_ata, TOKEN_PROGRAM, 2_039_280,
            token_account_data(MINT, OWNER, 0))
    else:
        entries[user_ata] = account(user_ata, SYSTEM_PROGRAM, 0)
    entries[COMPUTE_BUDGET] = account(
        COMPUTE_BUDGET, "NativeLoader1111111111111111111111111111111", 1)
    entries[ATA_PROGRAM] = account(
        ATA_PROGRAM, "BPFLoaderUpgradeab1e11111111111111111111111",
        1_461_600, b"\x00" * 32)
    return SourceSnapshot(
        accounts=entries, provider_ids=PROVIDERS, provider_slots=(500, 501))


def fee_schedule():
    return FeeScheduleInput(
        token_program="spl_token",
        protocol_fee_bps=RATES.protocol_fee_bps,
        creator_fee_bps=RATES.creator_fee_bps, lp_fee_bps=RATES.lp_fee_bps,
        block0_fee_bps=0, source_slot=500, observed_slot=501, max_slot_age=2,
        provider_ids=PROVIDERS, provider_slots=(500, 501), observed_at=NOW)


def blockhash():
    return BlockhashObservation(
        blockhash="11111111111111111111111111111111",
        provider_ids=PROVIDERS, provider_block_heights=(1000, 1001),
        last_valid_block_height=1150, minimum_remaining_blocks=5,
        observed_at=NOW)


def produce(*, ata_exists=True, mayhem=False):
    pool, bump = pool_address_and_bump()
    pool_account_data = pool_data(pool, bump, mayhem=mayhem)
    pool_state = decode_pumpswap_pool(
        pool_account_data, actual_owner=PUMPSWAP_PROGRAM, address=pool,
        expected_base_mint=MINT)
    accounts_map = pumpswap_account_map(
        pool, pool_state, OWNER, base_token_program=TOKEN_PROGRAM,
        quote_token_program=TOKEN_PROGRAM)
    snapshot = build_snapshot(
        accounts_map, pool, bump, ata_exists=ata_exists, mayhem=mayhem)
    schedule = fee_schedule()
    amounts = _pumpswap_amounts(
        pool_state, BASE_RESERVE, QUOTE_VAULT_AMOUNT, schedule, QUOTE_IN, None)
    ata = AtaInput(
        state="existing" if ata_exists else "create",
        rent_lamports=0 if ata_exists else 2_039_280, observed_at=NOW)
    priority = PriorityFeeInput(
        compute_unit_limit=200_000, micro_lamports_per_cu=10_000)
    transactions = build_venue_transactions(
        builder_venue="pumpswap", accounts=accounts_map, owner=OWNER,
        buy_amount_raw=amounts["gross_tokens"], buy_limit_raw=QUOTE_IN,
        sell_amount_raw=amounts["received"], sell_limit_raw=amounts["net_sell"],
        recent_blockhash=blockhash().blockhash, ata_create=not ata_exists,
        priority_buy=priority, priority_sell=priority,
        tip_buy=TipPolicyInput(mode="none"), tip_sell=TipPolicyInput(mode="none"))
    backend = ReferenceForkSimulator(SIMULATOR_KEYPAIR)
    session_id = "rcp-test-pumpswap-00000001"
    request = SessionRequest(
        session_id=session_id, venue_id=transactions.venue_id,
        builder_venue="pumpswap", mint=MINT, owner=OWNER,
        token_program="spl_token", snapshot=snapshot,
        transactions=transactions, fee_schedule=schedule, ata=ata,
        ata_address=accounts_map["user_base_token_account"],
        priority_buy=priority, priority_sell=priority,
        tip_buy=TipPolicyInput(mode="none"), tip_sell=TipPolicyInput(mode="none"),
        owner_funding_lamports=FUNDING)
    legs = backend.run_session(request)
    produced = assemble_evidence(
        mint=MINT, owner=OWNER, blockhash=blockhash(), snapshot=snapshot,
        fee_schedule=schedule, ata=ata,
        ata_address=accounts_map["user_base_token_account"],
        tip_buy=TipPolicyInput(mode="none"), tip_sell=TipPolicyInput(mode="none"),
        priority_buy=priority, priority_sell=priority,
        transactions=transactions, session_id=session_id, legs=legs,
        backend=backend, observed_at=NOW)
    return produced, amounts, legs, pool_state


class PumpSwapProducerPipelineTests(unittest.TestCase):
    def test_pipeline_is_internally_ready(self):
        produced, _amounts, _legs, _pool = produce()
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready, verdict.reasons)
        self.assertEqual(verdict.reasons, ())

    def test_session_amounts_match_production_quote_math(self):
        _produced, amounts, legs, pool_state = produce()
        snapshot = PumpSwapSnapshot(
            mint=MINT, pool_address=pool_state.address, slot=500,
            provider_a_slot=500, provider_b_slot=501, pool=pool_state,
            base_vault=PumpSwapVaultState(
                MINT, pool_state.address, BASE_RESERVE, TOKEN_PROGRAM),
            quote_vault=PumpSwapVaultState(
                WSOL, pool_state.address, QUOTE_VAULT_AMOUNT, TOKEN_PROGRAM),
            base_mint_owner=TOKEN_PROGRAM,
            base_mint_supply_raw=1_000_000_000_000_000, base_mint_decimals=6,
            base_transfer_fee=None, fee_rates=RATES,
            fee_config_digest="d" * 8, global_config_digest="d" * 8,
            pool_digest="d" * 8, base_vault_digest="d" * 8,
            quote_vault_digest="d" * 8, mint_digest="d" * 8,
            fee_epoch=0, source_slots={})
        quote = quote_pumpswap_round_trip(snapshot, QUOTE_IN)
        self.assertEqual(quote.buy_base_gross_raw, amounts["gross_tokens"])
        self.assertEqual(quote.base_received_raw, amounts["received"])
        self.assertEqual(quote.base_delivered_to_pool_raw, amounts["pool_token_in"])
        self.assertEqual(quote.sell_quote_gross_raw, amounts["gross_sell"])
        self.assertEqual(quote.sell_quote_net_raw, amounts["net_sell"])
        self.assertEqual(quote.buy_protocol_fee_raw, amounts["buy_protocol"])
        self.assertEqual(quote.buy_creator_fee_raw, amounts["buy_creator"])
        self.assertEqual(quote.sell_lp_fee_raw, amounts["sell_lp"])
        buy, sell = legs
        self.assertEqual(buy.protocol_fee_lamports, quote.buy_protocol_fee_raw)
        self.assertEqual(sell.creator_fee_lamports, quote.sell_creator_fee_raw)

    def test_ata_create_variant_is_ready(self):
        produced, _a, legs, _p = produce(ata_exists=False)
        self.assertEqual(legs[0].rent_lamports, 2_039_280)
        verdict = produced.assess(now=NOW)
        self.assertTrue(verdict.mainnet_execution_ready, verdict.reasons)

    def test_dry_shell_never_authorizes(self):
        produced, _a, _l, _p = produce()
        result = producer_stateful_evidence_assessment(produced, now=NOW)
        self.assertEqual(result["producer_authenticity"], "authenticated_producer")
        self.assertTrue(result["validator_execution_ready"])
        self.assertFalse(result["execution_ready"])

    def test_wrong_anchor_fails_closed(self):
        produced, _a, _l, _p = produce()
        other = str(Keypair.from_seed(b"\x07" * 32).pubkey())
        verdict = assess_mainnet_execution_evidence(
            produced.evidence_payload(), now=NOW, trusted_simulator_pubkey=other)
        self.assertFalse(verdict.mainnet_execution_ready)

    def test_mayhem_pool_fails_closed(self):
        with self.assertRaises(RealCostProducerError):
            produce(mayhem=True)


def global_config_data():
    raw = bytearray(907)
    raw[0:8] = bytes((149, 8, 156, 202, 160, 252, 176, 217))
    raw[40:48] = (20).to_bytes(8, "little")     # lp_fee_basis_points
    raw[48:56] = (25).to_bytes(8, "little")     # protocol_fee_basis_points
    raw[56] = 0                                 # disable_flags
    raw[313:321] = (30).to_bytes(8, "little")   # coin_creator_fee_basis_points
    raw[899:907] = (0).to_bytes(8, "little")    # buyback_basis_points
    return bytes(raw)


def fee_config_data():
    raw = bytearray(137)
    raw[0:8] = bytes((143, 52, 146, 187, 219, 123, 76, 155))
    raw[8] = 0                                  # bump; admin stays zeroed
    # On-chain fee order is (lp, protocol, creator).
    for i, v in enumerate((20, 95, 30)):        # flat fees at 41
        raw[41 + i * 8:49 + i * 8] = v.to_bytes(8, "little")
    raw[65:69] = (1).to_bytes(4, "little")      # one fee tier
    raw[69:85] = (0).to_bytes(16, "little")     # tier threshold (u128)
    for i, v in enumerate((20, 95, 30)):        # tier fees at 85
        raw[85 + i * 8:93 + i * 8] = v.to_bytes(8, "little")
    raw[109:113] = (0).to_bytes(4, "little")    # zero stable tiers
    return bytes(raw)


class PumpSwapFeeScheduleDerivationTests(unittest.TestCase):
    """Regression: a Token-2022 base mint without a TransferFeeConfig
    extension is a valid zero-tax mint; the derive must produce a
    zero-transfer-fee schedule instead of dying on the decoder's
    extension_missing error (the live VPS validation hit exactly
    this on a real pool)."""

    def test_derive_token2022_zero_tax_schedule(self):
        token2022 = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
        pool, bump = pool_address_and_bump()
        pool_state = decode_pumpswap_pool(
            pool_data(pool, bump), actual_owner=PUMPSWAP_PROGRAM,
            address=pool, expected_base_mint=MINT)
        accounts_map = pumpswap_account_map(
            pool, pool_state, OWNER, base_token_program=token2022,
            quote_token_program=TOKEN_PROGRAM)
        snapshot = build_snapshot(accounts_map, pool, bump)
        entries = dict(snapshot.accounts)
        entries[accounts_map["global_config"]] = account(
            accounts_map["global_config"], PUMPSWAP_PROGRAM,
            1_000_000, global_config_data())
        entries[accounts_map["fee_config"]] = account(
            accounts_map["fee_config"],
            "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ",
            1_000_000, fee_config_data())
        mint_data = bytearray(166 + 4)
        mint_data[36:44] = (1_000_000_000_000_000).to_bytes(8, "little")
        mint_data[165] = 1  # mint account type; TLV area holds only
        # the (0, 0) sentinel at 166: no extension is present.
        entries[MINT] = account(MINT, token2022, 1_462_000, bytes(mint_data))
        entries[accounts_map["pool_base_token_account"]] = account(
            accounts_map["pool_base_token_account"], token2022, 2_039_280,
            token_account_data(MINT, pool, BASE_RESERVE))
        snapshot = SourceSnapshot(
            accounts=entries, provider_ids=PROVIDERS,
            provider_slots=(500, 501))
        schedule = derive_pumpswap_fee_schedule(
            snapshot, accounts_map, mint_data=bytes(mint_data),
            mint_owner=token2022, epoch=700, observed_at=NOW)
        self.assertEqual(schedule.token_program, "token_2022")
        self.assertEqual(schedule.token_fee_epoch, 700)
        self.assertEqual(schedule.transfer_fee_basis_points, 0)
        self.assertEqual(schedule.transfer_fee_max_raw, 0)
        self.assertEqual(schedule.protocol_fee_bps, 95)


if __name__ == "__main__":
    unittest.main()
