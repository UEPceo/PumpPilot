import { createHash, createHmac, randomUUID } from "node:crypto";
import { planDevnetSwap, planDevnetExitSwap } from "./plan-swap.mjs";

const BUY_MAX_LAMPORTS = 5_000_000n;
const WSOL_MINT = "So11111111111111111111111111111111111111112";

function parseArgs(argv) {
  const values = {};
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i];
    const value = argv[i + 1];
    if (!key?.startsWith("--") || value === undefined) throw new Error("invalid_cli_arguments");
    values[key.slice(2)] = value;
  }
  return values;
}

function requiredEnv(name) {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`missing_environment_${name.toLowerCase()}`);
  return value;
}

function sha256Base64(value) {
  return createHash("sha256").update(Buffer.from(value, "base64")).digest("hex");
}

function makeRequest(plan, tradeSide) {
  return {
    execution_id: randomUUID(),
    idempotency_key: `devnet-orca-${tradeSide}-${randomUUID()}`,
    cluster: "devnet",
    wallet: plan.wallet,
    pool: plan.pool,
    input_mint: plan.input_mint,
    output_mint: plan.output_mint,
    input_amount_raw: plan.input_amount_raw,
    minimum_output_raw: plan.minimum_output_raw,
    request_evidence: {
      planner: "orca-whirlpools-devnet",
      trade_side: tradeSide,
      unsigned_transaction_sha256: sha256Base64(plan.unsigned_transaction_base64),
      slippage_bps: plan.slippage_bps,
      simulation_a: plan.simulation_a,
      simulation_b: plan.simulation_b,
    },
  };
}

async function postInternalSwap(apiBase, secret, plan, tradeSide) {
  const path = "/internal/v1/devnet/orca/swap";
  const request = makeRequest(plan, tradeSide);
  const payload = {
    request,
    unsigned_plan: plan,
    confirm_devnet_execution: true,
  };
  const body = Buffer.from(JSON.stringify(payload), "utf8");
  const timestamp = Math.floor(Date.now() / 1000).toString();
  const nonce = randomUUID();
  const bodyHash = createHash("sha256").update(body).digest("hex");
  const canonical = `${timestamp}\n${nonce}\nPOST\n${path}\n${bodyHash}`;
  const signature = createHmac("sha256", secret).update(canonical).digest("hex");
  const response = await fetch(new URL(path, apiBase), {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "X-PumpPilot-Timestamp": timestamp,
      "X-PumpPilot-Nonce": nonce,
      "X-PumpPilot-Signature": signature,
    },
    body,
    signal: AbortSignal.timeout(240_000),
  });
  const result = await response.json().catch(() => ({}));
  if (!response.ok) {
    const code = typeof result.error === "string" ? result.error :
      typeof result.message === "string" ? result.message : `http_${response.status}`;
    throw new Error(`devnet_orca_${tradeSide}_api_${code}`);
  }
  return result;
}

function assertReconciled(result, side) {
  if (result?.status !== "reconciled" || result?.broadcasted !== true ||
      result?.paper_fill_created !== false || result?.live_enabled !== false) {
    throw new Error(`devnet_orca_${side}_not_reconciled`);
  }
  const output = BigInt(result.actual_output_amount_raw ?? 0);
  if (output <= 0n) throw new Error(`devnet_orca_${side}_actual_output_missing`);
  return output;
}

const args = parseArgs(process.argv.slice(2));
if (args.confirm !== "DEVNET_ONLY") {
  throw new Error("explicit_confirmation_required_use_--confirm_DEVNET_ONLY");
}
const wallet = requiredEnv("PUMPPILOT_DEVNET_WALLET");
const rpcA = requiredEnv("PUMPPILOT_DEVNET_RPC_URL_A");
const rpcB = requiredEnv("PUMPPILOT_DEVNET_RPC_URL_B");
const apiBase = requiredEnv("PUMPPILOT_DEVNET_API_URL");
const secret = requiredEnv("PUMPPILOT_INTERNAL_PAPER_SECRET");
if (Buffer.byteLength(secret, "utf8") < 32) throw new Error("internal_hmac_secret_too_short");
const outputMint = args["output-mint"];
const pool = args.pool;
const inputAmount = BigInt(args["input-lamports"] ?? "1000000");
const slippageBps = Number(args["slippage-bps"] ?? "50");
if (!outputMint || !pool) throw new Error("pool_and_output_mint_required");
if (inputAmount <= 0n || inputAmount > BUY_MAX_LAMPORTS) throw new Error("roundtrip_buy_amount_out_of_bounds");
if (outputMint === WSOL_MINT) throw new Error("roundtrip_output_mint_must_not_be_wsol");

const shared = { rpcA, rpcB, wallet, pool, slippageBps };
process.stdout.write(JSON.stringify({
  status: "planning_buy",
  cluster: "devnet",
  input_amount_lamports: inputAmount.toString(),
  broadcast_requires_server_gate_and_explicit_confirmation: true,
}) + "\n");

const buyPlan = await planDevnetSwap({
  ...shared,
  inputMint: WSOL_MINT,
  outputMint,
  inputAmount: inputAmount.toString(),
});
const buyResult = await postInternalSwap(apiBase, secret, buyPlan, "buy");
const exactTokenAmount = assertReconciled(buyResult, "buy");

process.stdout.write(JSON.stringify({
  status: "buy_reconciled",
  execution_id: buyResult.execution_id,
  signature: buyResult.signature,
  actual_token_amount_raw: exactTokenAmount.toString(),
  network_fee_lamports: buyResult.network_fee_lamports,
}) + "\n");

const sellPlan = await planDevnetExitSwap({
  ...shared,
  tokenMint: outputMint,
  exactTokenAmount: exactTokenAmount.toString(),
});
const sellResult = await postInternalSwap(apiBase, secret, sellPlan, "sell");
const actualSolOut = assertReconciled(sellResult, "sell");

process.stdout.write(JSON.stringify({
  status: "roundtrip_reconciled",
  buy_execution_id: buyResult.execution_id,
  buy_signature: buyResult.signature,
  sell_execution_id: sellResult.execution_id,
  sell_signature: sellResult.signature,
  exact_token_amount_sold_raw: exactTokenAmount.toString(),
  actual_sol_out_lamports: actualSolOut.toString(),
  buy_fee_lamports: buyResult.network_fee_lamports,
  sell_fee_lamports: sellResult.network_fee_lamports,
  paper_fill_created: false,
  live_enabled: false,
}) + "\n");
