import {
  address,
  appendTransactionMessageInstructions,
  compileTransaction,
  createNoopSigner,
  createSolanaRpc,
  createTransactionMessage,
  devnet,
  getBase64EncodedWireTransaction,
  setTransactionMessageFeePayer,
  setTransactionMessageLifetimeUsingBlockhash,
} from "@solana/kit";
import { swapInstructions, WhirlpoolDeployment } from "@orca-so/whirlpools";
import { createHash } from "node:crypto";

const DEVNET_GENESIS = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
const ORCA_PROGRAM = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";
const MAX_INPUT_LAMPORTS = 5_000_000n; // 0.005 SOL hard ceiling for this first Devnet harness.
const MAX_SLIPPAGE_BPS = 100;
const MAX_TX_BYTES = 1232;
const WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112";

export function assertDevnetGenesis(genesis) {
  if (genesis !== DEVNET_GENESIS) throw new Error("devnet_genesis_hash_mismatch");
}

export function assertPoolOwner(owner) {
  if (owner !== ORCA_PROGRAM) throw new Error("orca_pool_program_owner_mismatch");
}

export function assertIndependentHttpsRpcUrls(rpcA, rpcB) {
  let a;
  let b;
  try { a = new URL(rpcA); b = new URL(rpcB); } catch { throw new Error("devnet_rpc_url_invalid"); }
  if (a.protocol !== "https:" || b.protocol !== "https:") throw new Error("devnet_rpc_https_required");
  if (a.hostname === b.hostname) throw new Error("two_independent_devnet_rpcs_required");
}

export function assertSwapBounds(inputAmount, slippageBps) {
  const amount = BigInt(inputAmount);
  if (amount <= 0n || amount > MAX_INPUT_LAMPORTS) throw new Error("devnet_swap_input_out_of_bounds");
  if (!Number.isInteger(slippageBps) || slippageBps < 1 || slippageBps > MAX_SLIPPAGE_BPS) {
    throw new Error("devnet_swap_slippage_out_of_bounds");
  }
}

async function rpcCall(url, method, params = []) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) throw new Error(`devnet_rpc_http_${response.status}`);
  const payload = await response.json();
  if (payload.error || !("result" in payload)) throw new Error(`devnet_rpc_${method}_failed`);
  return payload.result;
}

function accountDigest(account) {
  if (!account || typeof account.owner !== "string" || !Array.isArray(account.data)) {
    throw new Error("orca_pool_account_missing_or_malformed");
  }
  assertPoolOwner(account.owner);
  if (account.executable === true || typeof account.data[0] !== "string") {
    throw new Error("orca_pool_account_not_data_account");
  }
  return createHash("sha256").update(account.data[0], "base64").digest("hex");
}

function safeJson(value) {
  return JSON.parse(JSON.stringify(value, (_key, item) =>
    typeof item === "bigint" ? item.toString() : item
  ));
}

/**
 * Builds an unsigned exact-input Orca transaction only.
 * It does not sign, simulate, broadcast, or create a PAPER fill.
 */
export async function planDevnetSwap({
  rpcA,
  rpcB,
  wallet,
  pool,
  inputMint,
  inputAmount,
  slippageBps = 50,
}) {
  if (!wallet || !pool || !inputMint) throw new Error("wallet_pool_and_input_mint_required");
  assertIndependentHttpsRpcUrls(rpcA, rpcB);
  if (inputMint !== WRAPPED_SOL_MINT) throw new Error("devnet_buy_input_must_be_wrapped_sol");
  assertSwapBounds(inputAmount, slippageBps);

  const [genesisA, genesisB] = await Promise.all([
    rpcCall(rpcA, "getGenesisHash"),
    rpcCall(rpcB, "getGenesisHash"),
  ]);
  assertDevnetGenesis(genesisA);
  assertDevnetGenesis(genesisB);

  const poolAddress = address(pool);
  const configAddress = WhirlpoolDeployment.devnet.configAddress;
  const [poolA, poolB, configA, configB] = await Promise.all([
    rpcCall(rpcA, "getAccountInfo", [pool, { encoding: "base64", commitment: "confirmed" }]),
    rpcCall(rpcB, "getAccountInfo", [pool, { encoding: "base64", commitment: "confirmed" }]),
    rpcCall(rpcA, "getAccountInfo", [configAddress, { encoding: "base64", commitment: "confirmed" }]),
    rpcCall(rpcB, "getAccountInfo", [configAddress, { encoding: "base64", commitment: "confirmed" }]),
  ]);
  const poolHashA = accountDigest(poolA.value);
  const poolHashB = accountDigest(poolB.value);
  if (poolHashA !== poolHashB) throw new Error("devnet_pool_rpc_disagreement");
  assertPoolOwner(configA.value?.owner);
  assertPoolOwner(configB.value?.owner);
  if (accountDigest(configA.value) !== accountDigest(configB.value)) {
    throw new Error("devnet_orca_config_rpc_disagreement");
  }

  const rpc = createSolanaRpc(devnet(rpcA));
  const payer = createNoopSigner(address(wallet));
  const { instructions, quote } = await swapInstructions(
    rpc,
    { inputAmount: BigInt(inputAmount), mint: address(inputMint) },
    poolAddress,
    {
      slippageToleranceBps: slippageBps,
      signer: payer,
      whirlpoolDeployment: WhirlpoolDeployment.devnet,
    },
  );

  const estimatedOut = quote?.tokenEstOut;
  if (estimatedOut === undefined || BigInt(estimatedOut) <= 0n) {
    throw new Error("orca_quote_output_missing_or_zero");
  }
  if (!Array.isArray(instructions) || instructions.length === 0) {
    throw new Error("orca_swap_instructions_missing");
  }

  const lifetime = await rpc.getLatestBlockhash({ commitment: "confirmed" }).send();
  const txMessage = appendTransactionMessageInstructions(
    instructions,
    setTransactionMessageLifetimeUsingBlockhash(
      lifetime.value,
      setTransactionMessageFeePayer(address(wallet), createTransactionMessage({ version: 0 })),
    ),
  );
  const transaction = compileTransaction(txMessage);
  const unsignedTransaction = getBase64EncodedWireTransaction(transaction);
  const decodedSize = Buffer.from(unsignedTransaction, "base64").length;
  if (decodedSize === 0 || decodedSize > MAX_TX_BYTES) {
    throw new Error("devnet_unsigned_transaction_size_invalid");
  }

  return {
    status: "unsigned_plan_only",
    cluster: "devnet",
    deployment: {
      program_id: WhirlpoolDeployment.devnet.programId,
      config_address: configAddress,
    },
    wallet,
    pool,
    input_mint: inputMint,
    input_amount_raw: BigInt(inputAmount).toString(),
    estimated_output_raw: BigInt(estimatedOut).toString(),
    slippage_bps: slippageBps,
    pool_account_sha256: poolHashA,
    pool_slot_a: poolA.context?.slot ?? null,
    pool_slot_b: poolB.context?.slot ?? null,
    latest_blockhash: lifetime.value.blockhash,
    last_valid_block_height: lifetime.value.lastValidBlockHeight.toString(),
    instruction_count: instructions.length,
    unsigned_transaction_base64: unsignedTransaction,
    unsigned_transaction_bytes: decodedSize,
    quote: safeJson(quote),
    signed: false,
    simulated: false,
    broadcast: false,
    execution_ready: false,
    paper_fill_created: false,
  };
}

function parseArgs(argv) {
  const values = {};
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i];
    const value = argv[i + 1];
    if (!key?.startsWith("--") || value === undefined) throw new Error("invalid_cli_arguments");
    values[key.slice(2)] = value;
  }
  const required = ["rpc-a", "rpc-b", "wallet", "pool", "input-mint", "input-amount"];
  for (const key of required) if (!values[key]) throw new Error(`missing_${key.replaceAll("-", "_")}`);
  return values;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  try {
    const args = parseArgs(process.argv.slice(2));
    const result = await planDevnetSwap({
      rpcA: args["rpc-a"],
      rpcB: args["rpc-b"],
      wallet: args.wallet,
      pool: args.pool,
      inputMint: args["input-mint"],
      inputAmount: args["input-amount"],
      slippageBps: Number(args["slippage-bps"] ?? 50),
    });
    process.stdout.write(JSON.stringify(result) + "\n");
  } catch (error) {
    const message = String(error?.message ?? "devnet_orca_planner_failed");
    const safe = /^[a-z0-9_]+$/.test(message) ? message : "devnet_orca_planner_failed";
    process.stderr.write(JSON.stringify({ status: "failed", error: safe }) + "\n");
    process.exitCode = 1;
  }
}
