import test from "node:test";
import assert from "node:assert/strict";
import {
  assertDevnetGenesis,
  assertIndependentHttpsRpcUrls,
  assertPoolOwner,
  assertPoolPair,
  assertSwapBounds,
  assertTokenAmountBounds,
  assertUnsignedSimulationResult,
  assertSimulationSlotAgreement,
  extractOrcaSwapAccountAddresses,
} from "../src/plan-swap.mjs";

const DEVNET_GENESIS = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
const ORCA_PROGRAM = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";

test("accepts canonical Solana Devnet genesis only", () => {
  assert.doesNotThrow(() => assertDevnetGenesis(DEVNET_GENESIS));
  assert.throws(() => assertDevnetGenesis("mainnet-genesis"), /devnet_genesis_hash_mismatch/);
});

test("accepts the official Orca Whirlpool program owner only", () => {
  assert.doesNotThrow(() => assertPoolOwner(ORCA_PROGRAM));
  assert.throws(() => assertPoolOwner("11111111111111111111111111111111"), /orca_pool_program_owner_mismatch/);
});

test("enforces a 0.005 SOL maximum exact-input amount", () => {
  assert.doesNotThrow(() => assertSwapBounds("1000000", 50));
  assert.throws(() => assertSwapBounds("0", 50), /devnet_swap_input_out_of_bounds/);
  assert.throws(() => assertSwapBounds("5000001", 50), /devnet_swap_input_out_of_bounds/);
  assert.throws(() => assertSwapBounds("1000000", 101), /devnet_swap_slippage_out_of_bounds/);
});

test("requires two HTTPS RPC hosts", () => {
  assert.doesNotThrow(() => assertIndependentHttpsRpcUrls("https://rpc-a.example", "https://rpc-b.example"));
  assert.throws(() => assertIndependentHttpsRpcUrls("http://rpc-a.example", "https://rpc-b.example"), /devnet_rpc_https_required/);
  assert.throws(() => assertIndependentHttpsRpcUrls("https://same.example/a", "https://same.example/b"), /two_independent_devnet_rpcs_required/);
});

test("rejects uninitialized, mismatched and empty Orca pools", () => {
  const base = {
    initialized: true,
    address: "pool-address",
    tokenMintA: "So11111111111111111111111111111111111111112",
    tokenMintB: "BRjpCHtyQLNCo8gqRUr8jtdAj5AjPYQaoqbvcZiHok1k",
    tokenVaultA: "vault-a",
    tokenVaultB: "vault-b",
    liquidity: 10n,
    sqrtPrice: 20n,
    whirlpoolsConfig: "FcrweFY1G9HJAHG5inkGB6pKg1HZ6x9UC2WioAfWrGkR",
    tickSpacing: 64,
  };
  assert.doesNotThrow(() => assertPoolPair(base, "pool-address",
    base.tokenMintA, base.tokenMintB));
  assert.throws(() => assertPoolPair({ ...base, initialized: false }, "pool-address",
    base.tokenMintA, base.tokenMintB), /orca_pool_not_initialized/);
  assert.throws(() => assertPoolPair({ ...base, tokenMintB: "wrong-mint" }, "pool-address",
    base.tokenMintA, base.tokenMintB), /orca_pool_mint_pair_mismatch/);
  assert.throws(() => assertPoolPair({ ...base, liquidity: 0n }, "pool-address",
    base.tokenMintA, base.tokenMintB), /orca_pool_has_no_active_liquidity/);
  assert.throws(() => assertPoolPair(base, "different-pool",
    base.tokenMintA, base.tokenMintB), /orca_pool_address_mismatch/);
});

test("accepts only successful unsigned simulations with slot and compute evidence", () => {
  assert.deepEqual(
    assertUnsignedSimulationResult({ context: { slot: 100 }, value: { err: null, unitsConsumed: 50000 } }),
    { slot: 100, unitsConsumed: 50000 },
  );
  assert.throws(() => assertUnsignedSimulationResult({
    context: { slot: 100 }, value: { err: { InstructionError: [0, "Custom"] }, unitsConsumed: 50000 },
  }), /devnet_unsigned_simulation_failed/);
  assert.throws(() => assertUnsignedSimulationResult({
    context: { slot: 0 }, value: { err: null, unitsConsumed: 50000 },
  }), /devnet_unsigned_simulation_slot_missing/);
  assert.throws(() => assertUnsignedSimulationResult({
    context: { slot: 100 }, value: { err: null, unitsConsumed: 0 },
  }), /devnet_unsigned_simulation_units_missing/);
});

test("rejects dual-RPC simulation slot disagreement above 32 slots", () => {
  assert.doesNotThrow(() => assertSimulationSlotAgreement({ slot: 100 }, { slot: 132 }));
  assert.throws(() => assertSimulationSlotAgreement({ slot: 100 }, { slot: 133 }),
    /devnet_simulation_slot_spread_too_large/);
});

test("accepts exact raw token quantities for reverse sell and rejects invalid values", () => {
  assert.doesNotThrow(() => assertTokenAmountBounds("123456789012345", 50));
  assert.throws(() => assertTokenAmountBounds("0", 50), /devnet_exit_token_amount_out_of_bounds/);
  assert.throws(() => assertTokenAmountBounds("18446744073709551616", 50),
    /devnet_exit_token_amount_out_of_bounds/);
  assert.throws(() => assertTokenAmountBounds("100", 101), /devnet_swap_slippage_out_of_bounds/);
});

test("normalizes Orca SDK account metas represented as addresses or account-meta objects", () => {
  const addresses = Array.from({ length: 15 }, (_, index) =>
    `AccountAddress_${String(index).padStart(28, "0")}`
  );
  const instruction = {
    programAddress: ORCA_PROGRAM,
    accounts: addresses.map((address, index) =>
      index % 2 === 0 ? address : { address, role: 1 }
    ),
  };
  assert.deepEqual(extractOrcaSwapAccountAddresses(instruction), addresses);
  assert.throws(() => extractOrcaSwapAccountAddresses({
    programAddress: ORCA_PROGRAM,
    accounts: addresses.slice(0, 14),
  }), /orca_swap_account_bindings_incomplete/);
  assert.throws(() => extractOrcaSwapAccountAddresses({
    programAddress: "11111111111111111111111111111111",
    accounts: addresses,
  }), /orca_swap_instruction_accounts_missing/);
});
