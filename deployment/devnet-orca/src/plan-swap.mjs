import {
  address,
  appendTransactionMessageInstructions,
  compileTransaction,
  createNoopSigner,
  createSolanaRpc,
  createTransactionMessage,
  devnet,
  getAddressEncoder,
  getBase64EncodedWireTransaction,
  setTransactionMessageFeePayer,
  setTransactionMessageLifetimeUsingBlockhash,
} from "@solana/kit";
import {
  fetchConcentratedLiquidityPool,
  setNativeMintWrappingStrategy,
  swapInstructions,
  WhirlpoolDeployment,
} from "@orca-so/whirlpools";
import { createHash } from "node:crypto";

const DEVNET_GENESIS = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG";
const ORCA_PROGRAM = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";
const TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const MAX_INPUT_LAMPORTS = 5_000_000n;
const MAX_SLIPPAGE_BPS = 100;
const MAX_TX_BYTES = 1232;
const WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112";

const ADDRESS_ENCODER = getAddressEncoder();

// @solana/kit and the planner share this process-wide transport. Pace every
// request to the two configured Devnet hosts, including SDK-internal reads,
// and retry only transient provider throttling/server responses.
const DEVNET_RPC_HOSTS = new Set(
  ["PUMPPILOT_DEVNET_RPC_URL_A", "PUMPPILOT_DEVNET_RPC_URL_B"]
    .map((name) => process.env[name]?.trim())
    .filter(Boolean)
    .map((value) => {
      try { return new URL(value).host; } catch { return ""; }
    })
    .filter(Boolean),
);
if (DEVNET_RPC_HOSTS.size === 2 && !globalThis.__pumppilotDevnetRpcTransportInstalled) {
  const nativeFetch = globalThis.fetch.bind(globalThis);
  const hostQueues = new Map();
  const lastStartedAt = new Map();
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  globalThis.fetch = async (input, init) => {
    let host;
    try {
      const rawUrl = typeof input === "string" || input instanceof URL ? input : input.url;
      host = new URL(rawUrl).host;
    } catch {
      return nativeFetch(input, init);
    }
    if (!DEVNET_RPC_HOSTS.has(host)) return nativeFetch(input, init);

    for (let attempt = 0; attempt < 5; attempt++) {
      const previous = hostQueues.get(host) ?? Promise.resolve();
      let release;
      const gate = new Promise((resolve) => { release = resolve; });
      const tail = previous.then(() => gate);
      hostQueues.set(host, tail);
      await previous;
      const elapsed = Date.now() - (lastStartedAt.get(host) ?? 0);
      if (elapsed < 250) await sleep(250 - elapsed);
      lastStartedAt.set(host, Date.now());

      let response;
      try {
        const requestInput = typeof Request !== "undefined" && input instanceof Request
          ? input.clone() : input;
        let requestInit = init;
        if (host === "solana-devnet.gateway.tatum.io") {
          const apiKey = process.env.TATUM_API_KEY?.trim();
          if (!apiKey) throw new Error("tatum_devnet_rpc_api_key_missing");
          const headers = new Headers(init?.headers ??
            (typeof Request !== "undefined" && input instanceof Request ? input.headers : undefined));
          headers.set("x-api-key", apiKey);
          requestInit = { ...init, headers };
        }
        response = await nativeFetch(requestInput, requestInit);
      } finally {
        release();
        if (hostQueues.get(host) === tail) hostQueues.delete(host);
      }

      if (![429, 500, 502, 503, 504].includes(response.status) || attempt === 4) {
        return response;
      }
      const retryAfter = Number(response.headers.get("retry-after"));
      const delayMs = Number.isFinite(retryAfter) && retryAfter > 0
        ? Math.min(20_000, retryAfter * 1000)
        : Math.min(16_000, 1_000 * (2 ** attempt));
      await sleep(delayMs);
    }
    throw new Error("devnet_rpc_transport_retry_exhausted");
  };
  globalThis.__pumppilotDevnetRpcTransportInstalled = true;
}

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

export function assertTokenAmountBounds(inputAmount, slippageBps) {
  const amount = BigInt(inputAmount);
  if (amount <= 0n || amount > 18_446_744_073_709_551_615n) {
    throw new Error("devnet_exit_token_amount_out_of_bounds");
  }
  if (!Number.isInteger(slippageBps) || slippageBps < 1 || slippageBps > MAX_SLIPPAGE_BPS) {
    throw new Error("devnet_swap_slippage_out_of_bounds");
  }
}

export function assertPoolPair(poolInfo, requestedPool, inputMint, outputMint) {
  if (!poolInfo || poolInfo.initialized !== true) throw new Error("orca_pool_not_initialized");
  if (poolInfo.address !== requestedPool) throw new Error("orca_pool_address_mismatch");
  const actual = [poolInfo.tokenMintA, poolInfo.tokenMintB].sort();
  const expected = [inputMint, outputMint].sort();
  if (actual[0] !== expected[0] || actual[1] !== expected[1]) {
    throw new Error("orca_pool_mint_pair_mismatch");
  }
  if (BigInt(poolInfo.liquidity ?? 0) <= 0n || BigInt(poolInfo.sqrtPrice ?? 0) <= 0n) {
    throw new Error("orca_pool_has_no_active_liquidity");
  }
  if (poolInfo.whirlpoolsConfig !== WhirlpoolDeployment.devnet.configAddress) {
    throw new Error("orca_pool_config_mismatch");
  }
  if (!poolInfo.tokenVaultA || !poolInfo.tokenVaultB) {
    throw new Error("orca_pool_vaults_missing");
  }
  return {
    tokenMintA: poolInfo.tokenMintA,
    tokenMintB: poolInfo.tokenMintB,
    tokenVaultA: poolInfo.tokenVaultA,
    tokenVaultB: poolInfo.tokenVaultB,
    liquidity: BigInt(poolInfo.liquidity),
    sqrtPrice: BigInt(poolInfo.sqrtPrice),
    tickSpacing: poolInfo.tickSpacing,
  };
}

async function rpcCall(url, method, params = []) {
  let lastStatus = 0;
  for (let attempt = 0; attempt < 4; attempt++) {
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      signal: AbortSignal.timeout(10_000),
    });
    if (response.ok) {
      const payload = await response.json();
      if (payload.error || !("result" in payload)) throw new Error(`devnet_rpc_${method}_failed`);
      return payload.result;
    }
    lastStatus = response.status;
    if (![429, 500, 502, 503, 504].includes(response.status) || attempt === 3) break;
    const retryAfter = Number(response.headers.get("retry-after"));
    const delayMs = Number.isFinite(retryAfter) && retryAfter > 0
      ? Math.min(15_000, retryAfter * 1000)
      : Math.min(8_000, 1_000 * (2 ** attempt));
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  }
  throw new Error(`devnet_rpc_http_${lastStatus}_retries_exhausted`);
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

function rawAccountDigest(account) {
  if (!account || typeof account.owner !== "string" || !Array.isArray(account.data) ||
      typeof account.data[0] !== "string" || account.executable === true) {
    throw new Error("devnet_account_missing_or_malformed");
  }
  return createHash("sha256").update(account.owner).update(":").update(account.data[0], "base64").digest("hex");
}

async function fetchAgreedAccountPair(rpcA, rpcB, accountAddress, errorCode) {
  let lastEvidence = "no_response";
  for (let attempt = 0; attempt < 4; attempt++) {
    const [a, b] = await Promise.all([
      rpcCall(rpcA, "getAccountInfo", [accountAddress, { encoding: "base64", commitment: "finalized" }]),
      rpcCall(rpcB, "getAccountInfo", [accountAddress, { encoding: "base64", commitment: "finalized" }]),
    ]);
    const slotA = a?.context?.slot;
    const slotB = b?.context?.slot;
    const slotsValid = Number.isSafeInteger(slotA) && Number.isSafeInteger(slotB);
    const delta = slotsValid ? Math.abs(slotA - slotB) : "invalid";
    const hashesEqual = Boolean(a?.value && b?.value &&
      rawAccountDigest(a.value) === rawAccountDigest(b.value));
    lastEvidence = `slots_${slotA}_${slotB}_delta_${delta}_hash_equal_${hashesEqual}`;
    // Finalized account bytes must match exactly; tolerate up to eight slots of provider lag.
    if (a?.value && b?.value && slotsValid && delta <= 8 && hashesEqual) {
      return { a, b };
    }
    if (attempt < 3) await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error(`${errorCode}_${lastEvidence}`);
}

function rawAccountBytes(account, expectedOwner, code) {
  if (!account || account.owner !== expectedOwner || !Array.isArray(account.data) ||
      typeof account.data[0] !== "string" || account.executable === true) {
    throw new Error(code);
  }
  return Buffer.from(account.data[0], "base64");
}

function verifyClassicMint(account, expectedMint) {
  const bytes = rawAccountBytes(account, TOKEN_PROGRAM, "orca_mint_not_classic_spl");
  if (bytes.length < 82 || bytes[45] !== 1 || bytes[44] > 9) {
    throw new Error("orca_mint_uninitialized_or_invalid");
  }
  return { mint: expectedMint, decimals: bytes[44] };
}

function verifyVault(account, expectedMint, expectedAuthority) {
  const bytes = rawAccountBytes(account, TOKEN_PROGRAM, "orca_vault_not_classic_spl");
  if (bytes.length < 165) throw new Error("orca_vault_data_truncated");
  const mintBytes = Buffer.from(ADDRESS_ENCODER.encode(address(expectedMint)));
  const authorityBytes = Buffer.from(ADDRESS_ENCODER.encode(address(expectedAuthority)));
  if (!bytes.subarray(0, 32).equals(mintBytes)) throw new Error("orca_vault_mint_mismatch");
  if (!bytes.subarray(32, 64).equals(authorityBytes)) throw new Error("orca_vault_authority_mismatch");
  const amount = bytes.readBigUInt64LE(64);
  if (bytes[108] !== 1 || amount <= 0n) throw new Error("orca_vault_uninitialized_or_empty");
  return amount;
}

function safeJson(value) {
  return JSON.parse(JSON.stringify(value, (_key, item) =>
    typeof item === "bigint" ? item.toString() : item
  ));
}

export function assertUnsignedSimulationResult(result) {
  const value = result?.value;
  const slot = result?.context?.slot;
  if (!value || value.err !== null) throw new Error("devnet_unsigned_simulation_failed");
  if (!Number.isSafeInteger(slot) || slot < 1) throw new Error("devnet_unsigned_simulation_slot_missing");
  if (!Number.isSafeInteger(value.unitsConsumed) || value.unitsConsumed < 1) {
    throw new Error("devnet_unsigned_simulation_units_missing");
  }
  return { slot, unitsConsumed: value.unitsConsumed };
}

export function assertSimulationSlotAgreement(a, b) {
  if (Math.abs(a.slot - b.slot) > 32) throw new Error("devnet_simulation_slot_spread_too_large");
}

export function extractOrcaSwapAccountAddresses(instruction) {
  if (!instruction || instruction.programAddress !== ORCA_PROGRAM ||
      !Array.isArray(instruction.accounts)) {
    throw new Error("orca_swap_instruction_accounts_missing");
  }
  // Kit account metas may be represented as bare Address strings or as
  // { address, role } objects depending on the generated SDK instruction.
  const accounts = instruction.accounts.map((meta) =>
    typeof meta === "string" ? meta : meta?.address
  );
  if (accounts.length !== 15 ||
      accounts.some((account) => typeof account !== "string" || account.length < 32)) {
    throw new Error("orca_swap_account_bindings_incomplete");
  }
  return accounts;
}

/**
 * Builds an unsigned exact-input WSOL buy or exact-raw-token sell plan.
 * Pool pair, mint program, vault mint/authority, liquidity and two-RPC state are checked.
 * It performs unsigned, signature-verification-disabled simulation on two RPCs only.
 * It does not sign, broadcast, or create a PAPER fill.
 */
async function planDevnetExactInputSwap({
  rpcA,
  rpcB,
  wallet,
  pool,
  inputMint,
  outputMint,
  inputAmount,
  tickSpacing = 64,
  slippageBps = 50,
}, tradeSide = "buy") {
  if (!wallet || !inputMint || !outputMint) {
    throw new Error("wallet_and_both_mints_required");
  }
  assertIndependentHttpsRpcUrls(rpcA, rpcB);
  if (tradeSide === "buy") {
    if (inputMint !== WRAPPED_SOL_MINT) throw new Error("devnet_buy_input_must_be_wrapped_sol");
    if (outputMint === WRAPPED_SOL_MINT || outputMint === inputMint) {
      throw new Error("devnet_buy_output_mint_invalid");
    }
    assertSwapBounds(inputAmount, slippageBps);
  } else if (tradeSide === "sell") {
    if (outputMint !== WRAPPED_SOL_MINT || inputMint === WRAPPED_SOL_MINT) {
      throw new Error("devnet_exit_mints_invalid");
    }
    assertTokenAmountBounds(inputAmount, slippageBps);
  } else {
    throw new Error("devnet_trade_side_invalid");
  }
  if (!Number.isInteger(tickSpacing) || tickSpacing < 1 || tickSpacing > 65535) {
    throw new Error("orca_tick_spacing_invalid");
  }

  const [genesisA, genesisB] = await Promise.all([
    rpcCall(rpcA, "getGenesisHash"),
    rpcCall(rpcB, "getGenesisHash"),
  ]);
  assertDevnetGenesis(genesisA);
  assertDevnetGenesis(genesisB);

  const rpcClientA = createSolanaRpc(devnet(rpcA));
  const rpcClientB = createSolanaRpc(devnet(rpcB));
  const [poolInfoA, poolInfoB] = await Promise.all([
    fetchConcentratedLiquidityPool(
      rpcClientA, address(inputMint), address(outputMint), tickSpacing, WhirlpoolDeployment.devnet,
    ),
    fetchConcentratedLiquidityPool(
      rpcClientB, address(inputMint), address(outputMint), tickSpacing, WhirlpoolDeployment.devnet,
    ),
  ]);
  const derivedPoolAddress = address(poolInfoA.address);
  const poolAddress = pool ? address(pool) : derivedPoolAddress;
  if (poolAddress !== derivedPoolAddress) throw new Error("orca_pool_address_mismatch");
  const configAddress = WhirlpoolDeployment.devnet.configAddress;
  const [poolPair, configPair] = await Promise.all([
    fetchAgreedAccountPair(rpcA, rpcB, poolAddress, "devnet_pool_rpc_disagreement"),
    fetchAgreedAccountPair(rpcA, rpcB, configAddress, "devnet_orca_config_rpc_disagreement"),
  ]);
  const poolA = poolPair.a;
  const poolB = poolPair.b;
  const configA = configPair.a;
  const configB = configPair.b;
  const poolHashA = accountDigest(poolA.value);
  const poolHashB = accountDigest(poolB.value);
  if (poolHashA !== poolHashB) throw new Error("devnet_pool_account_hash_disagreement");
  assertPoolOwner(configA.value?.owner);
  assertPoolOwner(configB.value?.owner);
  accountDigest(configA.value);
  accountDigest(configB.value);

  const stateA = assertPoolPair(poolInfoA, poolAddress, inputMint, outputMint);
  const stateB = assertPoolPair(poolInfoB, poolAddress, inputMint, outputMint);
  if (JSON.stringify(safeJson(stateA)) !== JSON.stringify(safeJson(stateB))) {
    throw new Error("devnet_decoded_pool_state_disagreement");
  }
  const [mintInputPair, mintOutputPair, vaultAPair, vaultBPair] = await Promise.all([
    fetchAgreedAccountPair(rpcA, rpcB, inputMint, "devnet_input_mint_rpc_disagreement"),
    fetchAgreedAccountPair(rpcA, rpcB, outputMint, "devnet_output_mint_rpc_disagreement"),
    fetchAgreedAccountPair(rpcA, rpcB, stateA.tokenVaultA, "devnet_vault_a_rpc_disagreement"),
    fetchAgreedAccountPair(rpcA, rpcB, stateA.tokenVaultB, "devnet_vault_b_rpc_disagreement"),
  ]);
  const mintInput = verifyClassicMint(mintInputPair.a.value, inputMint);
  const mintOutput = verifyClassicMint(mintOutputPair.a.value, outputMint);
  verifyClassicMint(mintInputPair.b.value, inputMint);
  verifyClassicMint(mintOutputPair.b.value, outputMint);
  const vaultAmountA = verifyVault(vaultAPair.a.value, stateA.tokenMintA, poolAddress);
  const vaultAmountB = verifyVault(vaultBPair.a.value, stateA.tokenMintB, poolAddress);
  verifyVault(vaultAPair.b.value, stateB.tokenMintA, poolAddress);
  verifyVault(vaultBPair.b.value, stateB.tokenMintB, poolAddress);
  if (stateA.tokenMintA !== inputMint && stateA.tokenMintB !== inputMint) {
    throw new Error("orca_input_mint_not_in_pool");
  }
  if (stateA.tokenMintA !== outputMint && stateA.tokenMintB !== outputMint) {
    throw new Error("orca_output_mint_not_in_pool");
  }
  setNativeMintWrappingStrategy("ata");
  const payer = createNoopSigner(address(wallet));
  const { instructions, quote, additionalSigners = [] } = await swapInstructions(
    rpcClientA,
    { inputAmount: BigInt(inputAmount), mint: address(inputMint) },
    poolAddress,
    {
      slippageToleranceBps: slippageBps,
      signer: payer,
      whirlpoolDeployment: WhirlpoolDeployment.devnet,
    },
  );

  if (additionalSigners.length !== 0) {
    throw new Error("orca_swap_requires_unsupported_additional_signer");
  }
  const estimatedOut = quote?.tokenEstOut;
  const minimumOut = quote?.tokenMinOut;
  if (estimatedOut === undefined || BigInt(estimatedOut) <= 0n ||
      minimumOut === undefined || BigInt(minimumOut) <= 0n) {
    throw new Error("orca_quote_output_or_minimum_missing");
  }
  if (BigInt(quote.tokenIn ?? inputAmount) !== BigInt(inputAmount)) {
    throw new Error("orca_quote_input_amount_mismatch");
  }
  if (!Array.isArray(instructions) || instructions.length === 0) {
    throw new Error("orca_swap_instructions_missing");
  }

  const lifetime = await rpcClientA.getLatestBlockhash({ commitment: "confirmed" }).send();
  const txMessage = appendTransactionMessageInstructions(
    instructions,
    setTransactionMessageLifetimeUsingBlockhash(
      lifetime.value,
      setTransactionMessageFeePayer(address(wallet), createTransactionMessage({ version: 0 })),
    ),
  );
  const orcaSwapInstruction = instructions.find(
    (instruction) => instruction.programAddress === ORCA_PROGRAM,
  );
  const orcaSwapAccounts = extractOrcaSwapAccountAddresses(orcaSwapInstruction);
  const transaction = compileTransaction(txMessage);
  const unsignedTransaction = getBase64EncodedWireTransaction(transaction);
  const decodedSize = Buffer.from(unsignedTransaction, "base64").length;
  if (decodedSize === 0 || decodedSize > MAX_TX_BYTES) {
    throw new Error("devnet_unsigned_transaction_size_invalid");
  }

  const [blockhashValid, simulationA, simulationB] = await Promise.all([
    rpcCall(rpcB, "isBlockhashValid", [lifetime.value.blockhash, { commitment: "confirmed" }]),
    rpcCall(rpcA, "simulateTransaction", [unsignedTransaction, {
      encoding: "base64", commitment: "confirmed", sigVerify: false, replaceRecentBlockhash: false,
    }]),
    rpcCall(rpcB, "simulateTransaction", [unsignedTransaction, {
      encoding: "base64", commitment: "confirmed", sigVerify: false, replaceRecentBlockhash: false,
    }]),
  ]);
  if (blockhashValid?.value !== true) throw new Error("devnet_blockhash_not_valid_on_second_rpc");
  const simA = assertUnsignedSimulationResult(simulationA);
  const simB = assertUnsignedSimulationResult(simulationB);
  assertSimulationSlotAgreement(simA, simB);

  return {
    status: "unsigned_dual_rpc_simulated_plan",
    trade_side: tradeSide,
    cluster: "devnet",
    deployment: {
      program_id: WhirlpoolDeployment.devnet.programId,
      config_address: configAddress,
    },
    wallet,
    pool,
    input_mint: inputMint,
    output_mint: outputMint,
    token_mint_a: stateA.tokenMintA,
    token_mint_b: stateA.tokenMintB,
    token_vault_a: stateA.tokenVaultA,
    token_vault_b: stateA.tokenVaultB,
    tick_array_accounts: orcaSwapAccounts.slice(11, 14),
    oracle_account: orcaSwapAccounts[14],
    pool_liquidity_raw: stateA.liquidity.toString(),
    pool_sqrt_price_x64: stateA.sqrtPrice.toString(),
    input_amount_raw: BigInt(inputAmount).toString(),
    estimated_output_raw: BigInt(estimatedOut).toString(),
    minimum_output_raw: BigInt(minimumOut).toString(),
    input_decimals: mintInput.decimals,
    output_decimals: mintOutput.decimals,
    tick_spacing: tickSpacing,
    vault_amount_a_raw: vaultAmountA.toString(),
    vault_amount_b_raw: vaultAmountB.toString(),
    slippage_bps: slippageBps,
    pool_account_sha256: poolHashA,
    pool_slot_a: poolA.context?.slot ?? null,
    pool_slot_b: poolB.context?.slot ?? null,
    latest_blockhash: lifetime.value.blockhash,
    last_valid_block_height: lifetime.value.lastValidBlockHeight.toString(),
    instruction_count: instructions.length,
    unsigned_transaction_base64: unsignedTransaction,
    unsigned_transaction_bytes: decodedSize,
    simulation_a: simA,
    simulation_b: simB,
    simulation_signature_verification: false,
    quote: safeJson(quote),
    signed: false,
    simulated: true,
    broadcast: false,
    execution_ready: false,
    paper_fill_created: false,
  };
}

export function planDevnetSwap(args) {
  return planDevnetExactInputSwap(args, "buy");
}

/**
 * Builds the reverse exact-input sell plan using the precise raw token quantity
 * returned by the finalized buy. No floating-point conversion is accepted.
 */
export function planDevnetExitSwap({
  tokenMint,
  exactTokenAmount,
  ...rest
}) {
  if (!tokenMint || exactTokenAmount === undefined || exactTokenAmount === null) {
    throw new Error("devnet_exit_exact_raw_amount_required");
  }
  return planDevnetExactInputSwap({
    ...rest,
    inputMint: tokenMint,
    outputMint: WRAPPED_SOL_MINT,
    inputAmount: exactTokenAmount,
  }, "sell");
}

function parseArgs(argv) {
  const values = {};
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i];
    const value = argv[i + 1];
    if (!key?.startsWith("--") || value === undefined) throw new Error("invalid_cli_arguments");
    values[key.slice(2)] = value;
  }
  const required = ["rpc-a", "rpc-b", "wallet", "pool", "input-mint", "output-mint", "input-amount"];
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
      outputMint: args["output-mint"],
      inputAmount: args["input-amount"],
      tickSpacing: Number(args["tick-spacing"] ?? 64),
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
