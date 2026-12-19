import unittest
from collector import worker

def notif(names, err=None):
    logs=[]
    for n in names:
        logs.append(f"Program log: Instruction: {n}")
    return {"params":{"result":{"value":{"err":err,"logs":logs}}}}

class AdmissionTests(unittest.TestCase):
    def test_create_never_sampled(self):
        for i in range(50):
            self.assertFalse(worker.generic_trade_sample_shed(notif(["Create"]), f"sig{i}"))
    def test_unknown_never_sampled(self):
        self.assertFalse(worker.generic_trade_sample_shed(notif(["Migrate"]), "sig1"))
        self.assertFalse(worker.generic_trade_sample_shed({"params":{}}, "sig1"))
    def test_buy_sell_mostly_sampled_deterministic(self):
        shed=[worker.generic_trade_sample_shed(notif(["BuyExactQuoteIn"]), f"sig{i}") for i in range(400)]
        self.assertGreater(sum(shed), 350)
        self.assertEqual(shed[3], worker.generic_trade_sample_shed(notif(["Sell"]), "sig3"))
    def test_mixed_create_buy_kept(self):
        self.assertFalse(worker.generic_trade_sample_shed(notif(["Create","Buy"]), "sig1"))

if __name__=="__main__":
    unittest.main()
