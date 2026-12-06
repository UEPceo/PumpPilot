import test from "node:test";
import assert from "node:assert/strict";
import {
  validateRoundTripBuyAmount,
  exactSellAmountFromBuy,
  assertSellReconciled,
  assertHttpsApiUrl,
} from "../src/round-trip-policy.mjs";

test("round-trip buy size is positive and capped at 0.005 SOL", () => {
  assert.equal(validateRoundTripBuyAmount("1000000"), 1000000n);
  assert.equal(validateRoundTripBuyAmount("5000000"), 5000000n);
  assert.throws(() => validateRoundTripBuyAmount("0"), /roundtrip_buy_amount_out_of_bounds/);
  assert.throws(() => validateRoundTripBuyAmount("5000001"), /roundtrip_buy_amount_out_of_bounds/);
  assert.throws(() => validateRoundTripBuyAmount("1.5"), /roundtrip_buy_amount_invalid/);
});

test("reverse sell uses only the exact finalized buy token delta", () => {
  const result = {
    status: "reconciled", broadcasted: true, paper_fill_created: false,
    live_enabled: false, actual_output_amount_raw: "123456789",
  };
  assert.equal(exactSellAmountFromBuy(result), "123456789");
  assert.throws(() => exactSellAmountFromBuy({ ...result, status: "unknown" }),
    /devnet_orca_buy_not_reconciled/);
  assert.throws(() => exactSellAmountFromBuy({ ...result, actual_output_amount_raw: "0" }),
    /devnet_orca_buy_actual_output_missing/);
  assert.throws(() => exactSellAmountFromBuy({ ...result, actual_output_amount_raw: "1.25" }),
    /devnet_orca_buy_actual_output_invalid/);
});

test("round-trip is complete only after reconciled sell with no PAPER or LIVE side effects", () => {
  const result = {
    status: "reconciled", broadcasted: true, paper_fill_created: false,
    live_enabled: false, actual_output_amount_raw: "990000",
  };
  assert.equal(assertSellReconciled(result), 990000n);
  assert.throws(() => assertSellReconciled({ ...result, paper_fill_created: true }),
    /devnet_orca_sell_not_reconciled/);
});

test("round-trip HMAC secret is sent only to HTTPS or local loopback API origins", () => {
  assert.equal(assertHttpsApiUrl("https://pumpilot.example").protocol, "https:");
  assert.equal(assertHttpsApiUrl("http://127.0.0.1:8080").hostname, "127.0.0.1");
  assert.equal(assertHttpsApiUrl("http://localhost:8080").hostname, "localhost");
  assert.throws(() => assertHttpsApiUrl("http://pumpilot.example"), /devnet_api_https_or_loopback_http_required/);
  assert.throws(() => assertHttpsApiUrl("https://user:pass@pumpilot.example"),
    /devnet_api_https_or_loopback_http_required/);
  assert.throws(() => assertHttpsApiUrl("not a url"), /devnet_api_url_invalid/);
});
