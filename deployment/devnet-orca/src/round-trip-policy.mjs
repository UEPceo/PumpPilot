export const MAX_ROUNDTRIP_BUY_LAMPORTS = 5_000_000n;

export function validateRoundTripBuyAmount(value) {
  let amount;
  try { amount = BigInt(value); } catch { throw new Error("roundtrip_buy_amount_invalid"); }
  if (amount <= 0n || amount > MAX_ROUNDTRIP_BUY_LAMPORTS) {
    throw new Error("roundtrip_buy_amount_out_of_bounds");
  }
  return amount;
}

export function exactSellAmountFromBuy(result) {
  if (result?.status !== "reconciled" || result?.broadcasted !== true ||
      result?.paper_fill_created !== false || result?.live_enabled !== false) {
    throw new Error("devnet_orca_buy_not_reconciled");
  }
  let output;
  try { output = BigInt(result.actual_output_amount_raw); } catch {
    throw new Error("devnet_orca_buy_actual_output_invalid");
  }
  if (output <= 0n) throw new Error("devnet_orca_buy_actual_output_missing");
  return output.toString();
}

export function assertSellReconciled(result) {
  if (result?.status !== "reconciled" || result?.broadcasted !== true ||
      result?.paper_fill_created !== false || result?.live_enabled !== false) {
    throw new Error("devnet_orca_sell_not_reconciled");
  }
  let output;
  try { output = BigInt(result.actual_output_amount_raw); } catch {
    throw new Error("devnet_orca_sell_actual_output_invalid");
  }
  if (output <= 0n) throw new Error("devnet_orca_sell_actual_output_missing");
  return output;
}

export function assertHttpsApiUrl(value) {
  let parsed;
  try { parsed = new URL(value); } catch { throw new Error("devnet_api_url_invalid"); }
  if (parsed.protocol !== "https:" || !parsed.hostname || parsed.username || parsed.password) {
    throw new Error("devnet_api_https_url_required");
  }
  return parsed;
}
