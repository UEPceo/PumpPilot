import unittest
from collector import worker

PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_AMM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
TOKEN = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
COMPUTE = "ComputeBudget111111111111111111111111111111"


def invoke(program, name, depth=1, inner=()):
    logs = [f"Program {program} invoke [{depth}]",
            f"Program log: Instruction: {name}"]
    for inner_program, inner_name in inner:
        logs += invoke(inner_program, inner_name, depth + 1)
    logs.append(f"Program {program} success")
    return logs


def notif(logs, err=None):
    return {"params": {"result": {"value": {"err": err, "logs": logs}}}}


def trade_notif(name="BuyExactQuoteIn", program=PUMP_AMM):
    # Realistic production trade: ancillary instructions from other
    # programs (token transfers, account init) ride along with the
    # watched buy/sell. The pre-2026-12-19-evening sampler required
    # every instruction name to be buy/sell, so it never fired.
    logs = invoke(COMPUTE, "SetComputeUnitLimit")
    logs += invoke(program, name, inner=[
        (TOKEN, "TransferChecked"),
        (TOKEN, "InitializeAccount3"),
    ])
    logs += invoke(TOKEN, "TransferChecked")
    return notif(logs)


class AdmissionTests(unittest.TestCase):
    def test_create_never_sampled(self):
        for i in range(50):
            self.assertFalse(worker.generic_trade_sample_shed(
                notif(invoke(PUMP, "Create")), f"sig{i}", (PUMP,)))
            self.assertFalse(worker.generic_trade_sample_shed(
                notif(invoke(PUMP_AMM, "CreatePool")), f"sig{i}", (PUMP_AMM,)))

    def test_unknown_never_sampled(self):
        self.assertFalse(worker.generic_trade_sample_shed(
            notif(invoke(PUMP, "Migrate")), "sig1", (PUMP,)))
        self.assertFalse(worker.generic_trade_sample_shed(
            {"params": {}}, "sig1", (PUMP,)))
        self.assertFalse(worker.generic_trade_sample_shed(
            trade_notif(), "sig1", ()))

    def test_buy_sell_with_ancillary_mostly_sampled_deterministic(self):
        shed = [worker.generic_trade_sample_shed(
            trade_notif(), f"sig{i}", (PUMP_AMM,)) for i in range(400)]
        self.assertGreater(sum(shed), 350)
        self.assertEqual(shed[3], worker.generic_trade_sample_shed(
            trade_notif("Sell", PUMP), "sig3", (PUMP,)))

    def test_v3_trade_variants_sampled(self):
        for name in ("BuyV3", "SellV3", "BuyExactQuoteInV3"):
            shed = [worker.generic_trade_sample_shed(
                trade_notif(name, PUMP), f"sig{i}", (PUMP,))
                for i in range(400)]
            self.assertGreater(sum(shed), 350, name)

    def test_mixed_create_buy_kept(self):
        logs = invoke(PUMP, "Create") + invoke(PUMP, "Buy")
        self.assertFalse(worker.generic_trade_sample_shed(
            notif(logs), "sig1", (PUMP,)))

    def test_watched_unknown_alongside_trade_kept(self):
        logs = invoke(PUMP_AMM, "Buy") + invoke(PUMP_AMM, "Migrate")
        for i in range(50):
            self.assertFalse(worker.generic_trade_sample_shed(
                notif(logs), f"sig{i}", (PUMP_AMM,)))

    def test_multi_program_requires_all_trade_only(self):
        logs = invoke(PUMP_AMM, "Buy") + invoke(PUMP, "Create")
        for i in range(50):
            self.assertFalse(worker.generic_trade_sample_shed(
                notif(logs), f"sig{i}", (PUMP_AMM, PUMP)))
        # The trade-only program row alone may still sample.
        shed = [worker.generic_trade_sample_shed(
            notif(logs), f"sig{i}", (PUMP_AMM,)) for i in range(400)]
        self.assertGreater(sum(shed), 350)

    def test_truncated_or_malformed_kept(self):
        logs = invoke(PUMP_AMM, "Buy") + ["Log truncated"]
        self.assertFalse(worker.generic_trade_sample_shed(
            notif(logs), "sig1", (PUMP_AMM,)))
        bare = notif(["Program log: Instruction: Buy"])
        self.assertFalse(worker.generic_trade_sample_shed(
            bare, "sig1", (PUMP_AMM,)))
        unclosed = notif([f"Program {PUMP_AMM} invoke [1]",
                          "Program log: Instruction: Buy"])
        self.assertFalse(worker.generic_trade_sample_shed(
            unclosed, "sig1", (PUMP_AMM,)))

    def test_nameless_self_cpi_under_trade_sampled(self):
        # Production PumpSwap sell shape: outer Sell frame, fee-program
        # CPI, token transfers, and a nameless self-CPI invoke [2]
        # (event emission) with no Instruction line.
        logs = [
            f"Program {PUMP_AMM} invoke [1]",
            "Program log: Instruction: Sell",
            f"Program {TOKEN} invoke [2]",
            "Program log: Instruction: TransferChecked",
            f"Program {TOKEN} success",
            f"Program {PUMP_AMM} invoke [2]",
            f"Program {PUMP_AMM} success",
            f"Program {PUMP_AMM} success",
        ]
        shed = [worker.generic_trade_sample_shed(
            notif(logs), f"sig{i}", (PUMP_AMM,)) for i in range(400)]
        self.assertGreater(sum(shed), 350)

    def test_nameless_top_level_watched_kept(self):
        logs = [f"Program {PUMP_AMM} invoke [1]",
                f"Program {PUMP_AMM} success"]
        for i in range(50):
            self.assertFalse(worker.generic_trade_sample_shed(
                notif(logs), f"sig{i}", (PUMP_AMM,)))

    def test_prefilter_still_rejects_nameless_frames(self):
        # Terminal prefilter semantics unchanged: a nameless watched
        # frame is never conclusively unsupported.
        registry = {"k": {"program_id": PUMP_AMM, "name": "sell"}}
        logs = [
            f"Program {PUMP_AMM} invoke [1]",
            "Program log: Instruction: Sell",
            f"Program {PUMP_AMM} invoke [2]",
            f"Program {PUMP_AMM} success",
            f"Program {PUMP_AMM} success",
        ]
        self.assertIsNone(worker.classify_notification_before_hydration(
            notif(logs), PUMP_AMM, registry))

    def test_no_watched_invocation_kept(self):
        logs = invoke(TOKEN, "TransferChecked")
        self.assertFalse(worker.generic_trade_sample_shed(
            notif(logs), "sig1", (PUMP_AMM,)))


if __name__ == "__main__":
    unittest.main()
