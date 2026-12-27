import unittest
from collector.local_validator_paper import LocalValidatorError, validate_simulated_token_deltas, validate_simulated_lamport_quote_deltas, _account_state_digest, _normalize_route_state_accounts

def account(mint, owner, amount, decimals=9):
    return {"owner":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        "data":{"parsed":{"info":{"mint":mint,"owner":owner,
        "tokenAmount":{"amount":str(amount),"decimals":decimals}}}}}

class LocalValidatorPaperTests(unittest.TestCase):
    def setUp(self):
        self.mint="Mint111111111111111111111111111111111111111"
        self.quote="Quote1111111111111111111111111111111111111"
        self.owner="Owner1111111111111111111111111111111111111"

    def test_pump_v3_sol_buy_sell_uses_exact_payer_lamport_delta_and_rent(self):
        before_buy = {"context": {"slot": 100}, "value": [
            account(self.mint, self.owner, 0),
            {"owner": "11111111111111111111111111111111", "lamports": 1_000_000_000},
        ]}
        simulated_buy = {"context": {"slot": 101}, "value": [
            account(self.mint, self.owner, 5_000_000),
            {"owner": "11111111111111111111111111111111", "lamports": 897_995_000},
        ]}
        buy = validate_simulated_lamport_quote_deltas(
            before=before_buy, simulated=simulated_buy, mint=self.mint, owner=self.owner,
            leg="buy", expected_input_raw=100_000_000, minimum_output_raw=5_000_000,
            network_fee_lamports=5_000, rent_in_execution_lamports=2_000_000,
        )
        self.assertEqual(buy["input_amount_raw"], 100_000_000)
        self.assertEqual(buy["output_amount_raw"], 5_000_000)
        before_sell = {"context": {"slot": 101}, "value": [
            account(self.mint, self.owner, 5_000_000),
            {"owner": "11111111111111111111111111111111", "lamports": 897_995_000},
        ]}
        simulated_sell = {"context": {"slot": 102}, "value": [
            account(self.mint, self.owner, 0),
            {"owner": "11111111111111111111111111111111", "lamports": 1_007_990_000},
        ]}
        sell = validate_simulated_lamport_quote_deltas(
            before=before_sell, simulated=simulated_sell, mint=self.mint, owner=self.owner,
            leg="sell", expected_input_raw=5_000_000, minimum_output_raw=100_000_000,
            network_fee_lamports=5_000,
        )
        self.assertEqual(sell["input_amount_raw"], 5_000_000)
        self.assertEqual(sell["output_amount_raw"], 110_000_000)

    def test_pump_v3_sol_buy_rejects_lamport_spend_over_budget(self):
        before = {"context": {"slot": 100}, "value": [
            account(self.mint, self.owner, 0),
            {"owner": "11111111111111111111111111111111", "lamports": 1_000_000_000},
        ]}
        simulated = {"context": {"slot": 101}, "value": [
            account(self.mint, self.owner, 5_000_000),
            {"owner": "11111111111111111111111111111111", "lamports": 897_994_999},
        ]}
        with self.assertRaisesRegex(LocalValidatorError, "input_debit_exceeds_budget"):
            validate_simulated_lamport_quote_deltas(
                before=before, simulated=simulated, mint=self.mint, owner=self.owner,
                leg="buy", expected_input_raw=100_000_000, minimum_output_raw=5_000_000,
                network_fee_lamports=5_000, rent_in_execution_lamports=2_000_000,
            )

    def test_route_state_accounts_are_canonical_unique_and_sorted(self):
        from solders.pubkey import Pubkey
        token = str(Pubkey.new_unique())
        quote = str(Pubkey.new_unique())
        a, b = str(Pubkey.new_unique()), str(Pubkey.new_unique())
        self.assertEqual(
            _normalize_route_state_accounts([b, a], token_account=token, quote_account=quote),
            sorted([a, b]),
        )
        with self.assertRaisesRegex(LocalValidatorError, "duplicate_or_reserved"):
            _normalize_route_state_accounts([a, a], token_account=token, quote_account=quote)
        with self.assertRaisesRegex(LocalValidatorError, "duplicate_or_reserved"):
            _normalize_route_state_accounts([token], token_account=token, quote_account=quote)
        with self.assertRaisesRegex(LocalValidatorError, "pubkey_invalid"):
            _normalize_route_state_accounts(["not-a-pubkey"], token_account=token, quote_account=quote)

    def test_account_state_digest_is_stable_and_binds_addresses_and_balances(self):
        accounts = [account(self.mint, self.owner, 10), account(self.quote, self.owner, 20)]
        addresses = ["token-ata", "quote-ata"]
        digest = _account_state_digest(accounts, addresses)
        self.assertEqual(len(digest), 64)
        self.assertEqual(digest, _account_state_digest(accounts, addresses))
        changed = [account(self.mint, self.owner, 11), accounts[1]]
        self.assertNotEqual(digest, _account_state_digest(changed, addresses))
        self.assertNotEqual(digest, _account_state_digest(accounts, list(reversed(addresses))))
        with self.assertRaisesRegex(LocalValidatorError, "state_digest_accounts_invalid"):
            _account_state_digest([], addresses)

    def run_delta(self, leg, pre_token, pre_quote, post_token, post_quote, amount, minimum):
        return validate_simulated_token_deltas(
            before={"context":{"slot":100},"value":[account(self.mint,self.owner,pre_token),account(self.quote,self.owner,pre_quote)]},
            simulated={"context":{"slot":101},"value":[account(self.mint,self.owner,post_token),account(self.quote,self.owner,post_quote)]},
            mint=self.mint,quote_mint=self.quote,owner=self.owner,leg=leg,
            expected_input_raw=amount,minimum_output_raw=minimum)

    def test_buy_measures_net_token_credit_within_quote_budget_cap(self):
        result=self.run_delta("buy",100,1000,150,925,100,40)
        self.assertEqual(result["input_amount_raw"],75)
        self.assertEqual(result["output_amount_raw"],50)

    def test_buy_rejects_quote_debit_above_budget_cap(self):
        with self.assertRaisesRegex(LocalValidatorError,"input_debit_exceeds_budget"):
            self.run_delta("buy",100,1000,150,899,100,40)

    def test_sell_requires_exact_owned_token_debit(self):
        result=self.run_delta("sell",150,900,100,1020,50,100)
        self.assertEqual(result["input_amount_raw"],50)
        self.assertEqual(result["output_amount_raw"],120)

    def test_sell_requires_exact_owned_token_debit(self):
        with self.assertRaisesRegex(LocalValidatorError,"input_debit_not_exact"):
            self.run_delta("sell",150,900,101,1020,50,100)

    def test_rejects_output_below_minimum(self):
        with self.assertRaisesRegex(LocalValidatorError,"output_below_minimum"):
            self.run_delta("buy",100,1000,120,900,100,30)

    def test_rejects_stale_slot(self):
        before={"context":{"slot":100},"value":[account(self.mint,self.owner,100),account(self.quote,self.owner,1000)]}
        simulated={"context":{"slot":99},"value":[account(self.mint,self.owner,150),account(self.quote,self.owner,900)]}
        with self.assertRaisesRegex(LocalValidatorError,"slot_stale"):
            validate_simulated_token_deltas(before=before,simulated=simulated,mint=self.mint,
                quote_mint=self.quote,owner=self.owner,leg="buy",expected_input_raw=100,minimum_output_raw=40)

    def test_rejects_wrong_token_owner(self):
        before={"context":{"slot":100},"value":[account(self.mint,self.owner,100),account(self.quote,self.owner,1000)]}
        simulated={"context":{"slot":101},"value":[account(self.mint,"OtherOwner",150),account(self.quote,self.owner,900)]}
        with self.assertRaisesRegex(LocalValidatorError,"identity_mismatch"):
            validate_simulated_token_deltas(before=before,simulated=simulated,mint=self.mint,
                quote_mint=self.quote,owner=self.owner,leg="buy",expected_input_raw=100,minimum_output_raw=40)

    def test_unsigned_transaction_guard_rejects_signed_payloads_and_binds_accounts(self):
        import base64
        from solders.hash import Hash
        from solders.instruction import Instruction
        from solders.keypair import Keypair
        from solders.message import MessageV0
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction
        from collector.local_validator_paper import _transaction_programs

        wallet = Keypair()
        program = Pubkey.new_unique()
        message = MessageV0.try_compile(wallet.pubkey(), [Instruction(program, b"", [])], [], Hash.default())
        unsigned = VersionedTransaction.populate(message, [Signature.default()])
        encoded = base64.b64encode(bytes(unsigned)).decode("ascii")
        raw, programs, keys = _transaction_programs(encoded, str(wallet.pubkey()))
        self.assertEqual(programs, (str(program),))
        self.assertIn(str(wallet.pubkey()), keys)
        self.assertTrue(raw)

        signed = VersionedTransaction(message, [wallet])
        signed_encoded = base64.b64encode(bytes(signed)).decode("ascii")
        with self.assertRaisesRegex(LocalValidatorError, "signed_transaction_not_allowed"):
            _transaction_programs(signed_encoded, str(wallet.pubkey()))

    def test_backend_rejects_non_loopback_rpc(self):
        from collector.local_validator_paper import LocalValidatorSimulationBackend
        with self.assertRaisesRegex(LocalValidatorError, "loopback_url_required"):
            LocalValidatorSimulationBackend("https://api.mainnet-beta.solana.com")

    def test_associated_token_account_is_bound_to_owner_mint_and_program(self):
        from solders.pubkey import Pubkey
        from collector.local_validator_paper import ASSOCIATED_TOKEN_PROGRAM_ID, TOKEN_PROGRAM_IDS, _assert_associated_token_account, LocalValidatorError
        owner = Pubkey.new_unique()
        mint = Pubkey.new_unique()
        token_program = sorted(TOKEN_PROGRAM_IDS)[0]
        expected, _ = Pubkey.find_program_address([bytes(owner), bytes(Pubkey.from_string(token_program)), bytes(mint)], Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID))
        _assert_associated_token_account(str(expected), mint=str(mint), owner=str(owner), token_program=token_program)
        with self.assertRaisesRegex(LocalValidatorError, 'not_canonical_ata'):
            _assert_associated_token_account(str(Pubkey.new_unique()), mint=str(mint), owner=str(owner), token_program=token_program)
        with self.assertRaisesRegex(LocalValidatorError, 'program_unverified'):
            _assert_associated_token_account(str(expected), mint=str(mint), owner=str(owner), token_program='BadProgram')

    def test_journal_enabled_executor_requires_stable_idempotency_key(self):
        import asyncio
        import base64
        from solders.hash import Hash
        from solders.instruction import AccountMeta, Instruction
        from solders.message import MessageV0
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction
        from collector.local_validator_paper import LocalValidatorExecutionBackend

        backend = LocalValidatorExecutionBackend("http://127.0.0.1:8899", journal_pool=object())
        program = Pubkey.new_unique()
        token_account = Pubkey.new_unique()
        quote_account = Pubkey.new_unique()
        message = MessageV0.try_compile(
            backend.payer.pubkey(),
            [Instruction(program, b"swap", [
                AccountMeta(token_account, False, True),
                AccountMeta(quote_account, False, True),
            ])],
            [], Hash.default(),
        )
        unsigned = VersionedTransaction.populate(message, [Signature.default()])
        encoded = base64.b64encode(bytes(unsigned)).decode("ascii")
        with self.assertRaisesRegex(LocalValidatorError, "journal_idempotency_key_required"):
            asyncio.run(backend.execute(
                encoded_transaction=encoded, expected_program_ids={str(program)},
                mint=str(Pubkey.new_unique()), quote_mint=str(Pubkey.new_unique()),
                token_account=str(token_account), quote_account=str(quote_account),
                leg="buy", expected_input_raw=100, minimum_output_raw=90,
            ))

    def test_stateful_execution_is_disabled_without_journal_pool(self):
        import asyncio
        from collector.local_validator_paper import LocalValidatorExecutionBackend

        backend = LocalValidatorExecutionBackend("http://127.0.0.1:8899")
        with self.assertRaisesRegex(LocalValidatorError, "journal_required"):
            asyncio.run(backend.execute(
                encoded_transaction="", expected_program_ids={"Program1111111111111111111111111111111111"},
                mint="Mint111111111111111111111111111111111111111",
                quote_mint="Quote1111111111111111111111111111111111111",
                token_account="TokenAccount111111111111111111111111111111",
                quote_account="QuoteAccount11111111111111111111111111111",
                leg="buy", expected_input_raw=100, minimum_output_raw=90,
            ))


def account2022(mint, owner, amount, withheld=0, decimals=6, extra_extensions=()):
    extensions = [{"extension": "immutableOwner", "state": {}},
                  {"extension": "transferFeeAmount",
                   "state": {"withheldAmount": str(withheld)}}]
    extensions.extend(extra_extensions)
    return {"owner": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
        "data": {"parsed": {"info": {"mint": mint, "owner": owner,
        "tokenAmount": {"amount": str(amount), "decimals": decimals},
        "extensions": extensions}}}}


class LocalValidatorToken2022DeltaTests(unittest.TestCase):
    """Token-2022 delta accounting.

    Batch 54 correction, measured live against the real token program:
    the parsed ``amount`` EXCLUDES the withheld fee (they are disjoint;
    a gross transfer D credits amount D - fee(D) and withheld fee(D)).
    The batch-51 fixtures modelled amount as including withheld, which
    double-subtracted the fee; the states below use the real shape.
    """

    def setUp(self):
        self.mint = "Mint2022Token2022Token2022Token2022Token22"
        self.quote = "Quote1111111111111111111111111111111111111"
        self.owner = "Owner1111111111111111111111111111111111111"

    def classic_quote(self, amount):
        return account(self.quote, self.owner, amount)

    def test_buy_measures_net_credit_and_withheld_fee(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 0, 0), self.classic_quote(1_000_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 990_000, 10_000),
            self.classic_quote(900_000)]}
        result = validate_simulated_token_deltas(
            before=before, simulated=simulated, mint=self.mint,
            quote_mint=self.quote, owner=self.owner, leg="buy",
            expected_input_raw=100_000, minimum_output_raw=990_000)
        self.assertEqual(result["input_amount_raw"], 100_000)
        self.assertEqual(result["output_amount_raw"], 990_000)
        self.assertEqual(result["transfer_fee_raw"], 10_000)

    def test_buy_output_below_minimum_uses_net_not_gross(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 0, 0), self.classic_quote(1_000_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 990_000, 10_000),
            self.classic_quote(900_000)]}
        with self.assertRaisesRegex(LocalValidatorError, "output_below_minimum"):
            validate_simulated_token_deltas(
                before=before, simulated=simulated, mint=self.mint,
                quote_mint=self.quote, owner=self.owner, leg="buy",
                expected_input_raw=100_000, minimum_output_raw=990_001)

    def test_sell_requires_exact_net_debit(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 990_000, 10_000),
            self.classic_quote(900_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 0, 10_000),
            self.classic_quote(985_000)]}
        result = validate_simulated_token_deltas(
            before=before, simulated=simulated, mint=self.mint,
            quote_mint=self.quote, owner=self.owner, leg="sell",
            expected_input_raw=990_000, minimum_output_raw=80_000)
        self.assertEqual(result["input_amount_raw"], 990_000)
        self.assertEqual(result["output_amount_raw"], 85_000)
        # The sell fee is withheld in the pool vault, not in this account.
        self.assertEqual(result["transfer_fee_raw"], 0)

    def test_sell_partial_net_debit_rejected(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 990_000, 10_000),
            self.classic_quote(900_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 10_000, 10_000),
            self.classic_quote(985_000)]}
        with self.assertRaisesRegex(LocalValidatorError, "input_debit_not_exact"):
            validate_simulated_token_deltas(
                before=before, simulated=simulated, mint=self.mint,
                quote_mint=self.quote, owner=self.owner, leg="sell",
                expected_input_raw=990_000, minimum_output_raw=80_000)

    def test_withheld_decrease_rejected(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 990_000, 10_000),
            self.classic_quote(900_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 0, 5_000),
            self.classic_quote(985_000)]}
        with self.assertRaisesRegex(LocalValidatorError, "withheld_decreased"):
            validate_simulated_token_deltas(
                before=before, simulated=simulated, mint=self.mint,
                quote_mint=self.quote, owner=self.owner, leg="sell",
                expected_input_raw=990_000, minimum_output_raw=80_000)

    def test_unlisted_account_extension_rejected(self):
        bad = account2022(self.mint, self.owner, 0, 0, extra_extensions=[
            {"extension": "nonTransferableAccount", "state": {}}])
        before = {"context": {"slot": 100}, "value": [bad, self.classic_quote(1_000_000)]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 100, 0), self.classic_quote(999_900)]}
        with self.assertRaisesRegex(LocalValidatorError, "account_extension_not_allowlisted"):
            validate_simulated_token_deltas(
                before=before, simulated=simulated, mint=self.mint,
                quote_mint=self.quote, owner=self.owner, leg="buy",
                expected_input_raw=100, minimum_output_raw=50)

    def test_lamport_quote_buy_measures_net_credit_and_fee(self):
        before = {"context": {"slot": 100}, "value": [
            account2022(self.mint, self.owner, 0, 0),
            {"owner": "11111111111111111111111111111111", "lamports": 1_000_000_000}]}
        simulated = {"context": {"slot": 101}, "value": [
            account2022(self.mint, self.owner, 4_950_000, 50_000),
            {"owner": "11111111111111111111111111111111", "lamports": 899_995_000}]}
        result = validate_simulated_lamport_quote_deltas(
            before=before, simulated=simulated, mint=self.mint, owner=self.owner,
            leg="buy", expected_input_raw=100_000_000, minimum_output_raw=4_950_000,
            network_fee_lamports=5_000)
        self.assertEqual(result["output_amount_raw"], 4_950_000)
        self.assertEqual(result["transfer_fee_raw"], 50_000)


class LocalValidatorAltTransactionTests(unittest.TestCase):
    def test_v0_transaction_expands_only_supplied_lookup_table_indexes(self):
        import base64
        from solders.address_lookup_table_account import AddressLookupTableAccount
        from solders.hash import Hash
        from solders.instruction import AccountMeta, Instruction
        from solders.keypair import Keypair
        from solders.message import MessageV0
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction
        from collector.local_validator_paper import _transaction_programs, LocalValidatorError

        payer = Keypair()
        program = Pubkey.new_unique()
        loaded = Pubkey.new_unique()
        table_key = Pubkey.new_unique()
        table = AddressLookupTableAccount(key=table_key, addresses=[loaded])
        message = MessageV0.try_compile(
            payer.pubkey(),
            [Instruction(program, b"jupiter-swap", [AccountMeta(loaded, False, True)])],
            [table],
            Hash.default(),
        )
        unsigned = VersionedTransaction.populate(message, [Signature.default()])
        encoded = base64.b64encode(bytes(unsigned)).decode("ascii")

        with self.assertRaisesRegex(LocalValidatorError, "resolution_incomplete"):
            _transaction_programs(encoded, str(payer.pubkey()))

        raw, programs, keys = _transaction_programs(
            encoded, str(payer.pubkey()),
            resolved_lookup_tables={str(table_key): [str(loaded)]},
        )
        self.assertTrue(raw)
        self.assertEqual(programs, (str(program),))
        self.assertIn(str(loaded), keys)

    def test_v0_transaction_rejects_unverified_or_incomplete_lookup_addresses(self):
        import base64
        from solders.address_lookup_table_account import AddressLookupTableAccount
        from solders.hash import Hash
        from solders.instruction import AccountMeta, Instruction
        from solders.keypair import Keypair
        from solders.message import MessageV0
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction
        from collector.local_validator_paper import _transaction_programs, LocalValidatorError

        payer = Keypair()
        table_key, loaded, program = Pubkey.new_unique(), Pubkey.new_unique(), Pubkey.new_unique()
        table = AddressLookupTableAccount(key=table_key, addresses=[loaded])
        message = MessageV0.try_compile(
            payer.pubkey(),
            [Instruction(program, b"jupiter-swap", [AccountMeta(loaded, False, True)])],
            [table],
            Hash.default(),
        )
        encoded = base64.b64encode(bytes(
            VersionedTransaction.populate(message, [Signature.default()])
        )).decode("ascii")
        with self.assertRaisesRegex(LocalValidatorError, "addresses_invalid"):
            _transaction_programs(encoded, str(payer.pubkey()),
                resolved_lookup_tables={str(table_key): []})
        with self.assertRaisesRegex(LocalValidatorError, "address_invalid"):
            _transaction_programs(encoded, str(payer.pubkey()),
                resolved_lookup_tables={str(table_key): ["not-a-solana-address"]})
