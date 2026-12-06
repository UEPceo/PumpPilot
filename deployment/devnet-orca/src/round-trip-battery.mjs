import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { assertIndependentHttpsRpcUrls } from "./plan-swap.mjs";

const DEVNET_GENESIS = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
const WSOL_MINT = "So11111111111111111111111111111111111111112";
const DEV_USDC_MINT = "BRjpCHtyQLNCo8gqRUr8jtdAj5AjPYQaoqbvcZiHok1k";
const ROUNDTRIPS = 3;
const INPUT_LAMPORTS = 1_000_000n;
const TOTAL_INPUT_LAMPORTS = BigInt(ROUNDTRIPS) * INPUT_LAMPORTS;
const REQUIRED_RESERVE_LAMPORTS = 3_000_000n;

function requiredEnv(name) {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`missing_environment_${name.toLowerCase()}`);
  return value;
}

async function rpc(url, method, params = [], provider = "unknown") {
  let lastStatus = 0;
  const headers = { "content-type": "application/json" };
  if (new URL(url).hostname === "solana-devnet.gateway.tatum.io") {
    const apiKey = process.env.TATUM_API_KEY?.trim();
    if (!apiKey) throw new Error("tatum_devnet_rpc_api_key_missing");
    headers["x-api-key"] = apiKey;
  }
  for (let attempt = 0; attempt < 5; attempt++) {
    let response;
    try {
      response = await fetch(url, {
        method: "POST",
        headers,
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
        signal: AbortSignal.timeout(15_000),
      });
    } catch (error) {
      const causeCode = typeof error?.cause?.code === "string" &&
        /^[A-Z0-9_]+$/.test(error.cause.code) ? error.cause.code.toLowerCase() : "";
      const errorName = typeof error?.name === "string" ? error.name.toLowerCase() : "error";
      throw new Error(`devnet_preflight_${provider}_${method}_transport_${causeCode || errorName}`);
    }
    if (response.ok) {
      let payload;
      try { payload = await response.json(); } catch {
        throw new Error(`devnet_preflight_${provider}_${method}_invalid_json`);
      }
      if (payload.error || !("result" in payload)) {
        const rpcCode = Number.isSafeInteger(payload.error?.code)
          ? `_rpc_code_${payload.error.code}`
          : "";
        throw new Error(`devnet_preflight_${provider}_${method}_failed${rpcCode}`);
      }
      return payload.result;
    }
    lastStatus = response.status;
    if (![429, 500, 502, 503, 504].includes(response.status) || attempt === 4) break;
    const retryAfter = Number(response.headers.get("retry-after"));
    const delayMs = Number.isFinite(retryAfter) && retryAfter > 0
      ? Math.min(20_000, retryAfter * 1000)
      : Math.min(16_000, 1_000 * (2 ** attempt));
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  }
  throw new Error(`devnet_preflight_${provider}_rpc_http_${lastStatus}_retries_exhausted`);
}

async function walletSnapshot(rpcA, rpcB, wallet) {
  const [a, b] = await Promise.all([
    // Tatum Free blocks getBalance; getAccountInfo exposes the same lamports and finalized slot.
    rpc(rpcA, "getAccountInfo", [wallet, { encoding: "base64" }], "provider_a"),
    rpc(rpcB, "getBalance", [wallet], "provider_b"),
  ]);
  const slotA = a?.context?.slot;
  const slotB = b?.context?.slot;
  const balanceA = a?.value?.lamports;
  const balanceB = b?.value;
  if (!Number.isSafeInteger(slotA) || !Number.isSafeInteger(slotB) ||
      Math.abs(slotA - slotB) > 32 ||
      !Number.isSafeInteger(balanceA) || !Number.isSafeInteger(balanceB) ||
      balanceA !== balanceB) {
    throw new Error("devnet_wallet_balance_dual_rpc_quorum_failed");
  }
  return { balance: BigInt(balanceA), slotA, slotB };
}

function runOneRoundTrip({ wallet, rpcA, rpcB, apiBase, secret, outputMint, index }) {
  return new Promise((resolve, reject) => {
    const script = fileURLToPath(new URL("./round-trip.mjs", import.meta.url));
    const args = [
      script, "--confirm", "DEVNET_ONLY",
      "--output-mint", outputMint,
      "--input-lamports", INPUT_LAMPORTS.toString(),
      "--slippage-bps", "50",
    ];
    const child = spawn(process.execPath, args, {
      cwd: fileURLToPath(new URL("..", import.meta.url)),
      env: {
        ...process.env,
        PUMPPILOT_DEVNET_WALLET: wallet,
        PUMPPILOT_DEVNET_RPC_URL_A: rpcA,
        PUMPPILOT_DEVNET_RPC_URL_B: rpcB,
        PUMPPILOT_DEVNET_API_URL: apiBase,
        PUMPPILOT_INTERNAL_PAPER_SECRET: secret,
      },
      stdio: ["ignore", "pipe", "inherit"],
    });
    let buffer = "";
    let finalResult = null;
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      buffer += chunk;
      const lines = buffer.split("\n");
      buffer = lines.pop() ?? "";
      for (const line of lines) {
        if (!line.trim()) continue;
        process.stdout.write(`[roundtrip ${index}/${ROUNDTRIPS}] ${line}\n`);
        try {
          const value = JSON.parse(line);
          if (value.status === "roundtrip_reconciled") finalResult = value;
          if (value.status === "buy_reconciled") {
            process.stdout.write(`[roundtrip ${index}/${ROUNDTRIPS}] buy finalized; exact output amount will be used for SELL.\n`);
          }
        } catch {
          // Preserve non-JSON diagnostic lines without treating them as evidence.
        }
      }
    });
    child.on("error", () => reject(new Error("devnet_roundtrip_process_start_failed")));
    child.on("close", (code) => {
      if (buffer.trim()) process.stdout.write(`[roundtrip ${index}/${ROUNDTRIPS}] ${buffer}\n`);
      if (code !== 0) return reject(new Error(`devnet_roundtrip_${index}_failed_stop_no_retry`));
      if (!finalResult || finalResult.paper_fill_created !== false ||
          finalResult.live_enabled !== false) {
        return reject(new Error(`devnet_roundtrip_${index}_result_contract_invalid`));
      }
      resolve(finalResult);
    });
  });
}

async function main() {
  const wallet = requiredEnv("PUMPPILOT_DEVNET_WALLET");
  const rpcA = requiredEnv("PUMPPILOT_DEVNET_RPC_URL_A");
  const rpcB = requiredEnv("PUMPPILOT_DEVNET_RPC_URL_B");
  const apiBase = requiredEnv("PUMPPILOT_DEVNET_API_URL");
  const secret = requiredEnv("PUMPPILOT_INTERNAL_PAPER_SECRET");
  assertIndependentHttpsRpcUrls(rpcA, rpcB);
  if (Buffer.byteLength(secret, "utf8") < 32) throw new Error("internal_hmac_secret_too_short");
  const api = new URL(apiBase);
  if (api.protocol !== "http:" || !["127.0.0.1", "localhost", "[::1]"].includes(api.hostname)) {
    throw new Error("devnet_battery_requires_private_loopback_api");
  }

  const [genesisA, genesisB] = await Promise.all([
    rpc(rpcA, "getGenesisHash", [], "provider_a"),
    rpc(rpcB, "getGenesisHash", [], "provider_b"),
  ]);
  if (genesisA !== DEVNET_GENESIS || genesisB !== DEVNET_GENESIS) {
    throw new Error("devnet_battery_genesis_hash_mismatch");
  }
  const before = await walletSnapshot(rpcA, rpcB, wallet);
  const required = TOTAL_INPUT_LAMPORTS + REQUIRED_RESERVE_LAMPORTS;
  if (before.balance < required) {
    throw new Error("devnet_wallet_balance_below_battery_budget_no_transactions_sent");
  }

  process.stdout.write(JSON.stringify({
    status: "devnet_battery_preflight_passed",
    cluster: "devnet",
    wallet,
    output_mint: DEV_USDC_MINT,
    derived_orca_pool: true,
    roundtrips: ROUNDTRIPS,
    transactions_expected: ROUNDTRIPS * 2,
    input_per_buy_lamports: INPUT_LAMPORTS.toString(),
    total_buy_budget_lamports: TOTAL_INPUT_LAMPORTS.toString(),
    reserve_lamports: REQUIRED_RESERVE_LAMPORTS.toString(),
    wallet_balance_lamports: before.balance.toString(),
    rpc_slot_a: before.slotA,
    rpc_slot_b: before.slotB,
    faucet_airdrop_requested: false,
    mainnet_access: false,
  }) + "\n");

  const results = [];
  for (let index = 1; index <= ROUNDTRIPS; index++) {
    const result = await runOneRoundTrip({
      wallet, rpcA, rpcB, apiBase, secret, outputMint: DEV_USDC_MINT, index,
    });
    results.push(result);
    const current = await walletSnapshot(rpcA, rpcB, wallet);
    process.stdout.write(JSON.stringify({
      status: "devnet_roundtrip_checkpoint",
      completed_roundtrips: index,
      wallet_balance_lamports: current.balance.toString(),
      realized_net_delta_lamports: result.realized_net_delta_lamports,
      buy_signature: result.buy_signature,
      sell_signature: result.sell_signature,
    }) + "\n");
  }

  const after = await walletSnapshot(rpcA, rpcB, wallet);
  const realizedNet = results.reduce(
    (sum, result) => sum + BigInt(result.realized_net_delta_lamports), 0n,
  );
  process.stdout.write(JSON.stringify({
    status: "devnet_battery_reconciled",
    cluster: "devnet",
    wallet,
    roundtrips_completed: results.length,
    swaps_finalized_and_dual_rpc_reconciled: results.length * 2,
    wallet_balance_before_lamports: before.balance.toString(),
    wallet_balance_after_lamports: after.balance.toString(),
    wallet_balance_delta_lamports: (after.balance - before.balance).toString(),
    summed_realized_trade_net_delta_lamports: realizedNet.toString(),
    signatures: results.flatMap((result) => [result.buy_signature, result.sell_signature]),
    paper_fills_created: false,
    mainnet_live_enabled: false,
    faucet_airdrop_requested: false,
  }) + "\n");
}

main().catch((error) => {
  const message = error instanceof Error ? error.message : "unknown_error";
  const code = /^[a-z0-9_]+$/.test(message)
    ? message
    : message.toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "").slice(0, 120) || "unknown_error";
  process.stderr.write(JSON.stringify({ status: "failed", error: code }) + "\n");
  process.exitCode = 1;
});
