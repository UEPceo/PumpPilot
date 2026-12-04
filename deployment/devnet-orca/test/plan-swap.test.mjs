import test from "node:test";
import assert from "node:assert/strict";
import {
  assertDevnetGenesis,
  assertIndependentHttpsRpcUrls,
  assertPoolOwner,
  assertSwapBounds,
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
