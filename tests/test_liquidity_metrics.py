from __future__ import annotations

import unittest

from auditor.liquidity_metrics import (
    book_imbalance, microprice, order_flow_imbalance, persistence_metrics,
    size_change_proxies, spread_dynamics, trade_metrics,
)
from auditor.mbo_contract import CURRENT_MBO_CAPABILITY


class LiquidityMetricTests(unittest.TestCase):
    def setUp(self):
        self.before = {
            "bids": [{"price": "100", "volume": "10"}],
            "asks": [{"price": "101", "volume": "8"}],
        }
        self.after_bids = [{"price": "100", "volume": "13"}]
        self.after_asks = [{"price": "101", "volume": "5"}]

    def test_spread_dynamics_and_common_level_change_proxies(self):
        spread = spread_dynamics(self.before, self.after_bids, self.after_asks)
        self.assertEqual(spread, {"current": "1", "previous": "1", "delta": "0"})
        proxies = size_change_proxies(self.before, self.after_bids, self.after_asks)
        self.assertEqual(proxies["bid"]["replenishment_proxy"], "3")
        self.assertEqual(proxies["bid"]["withdrawal_proxy"], "0")
        self.assertEqual(proxies["ask"]["withdrawal_proxy"], "3")
        self.assertEqual(proxies["ask"]["replenishment_proxy"], "0")

    def test_book_imbalance_ofi_and_microprice(self):
        imbalance = book_imbalance(self.after_bids, self.after_asks)
        self.assertAlmostEqual(imbalance["value"], 8 / 18)
        self.assertEqual(str(order_flow_imbalance(self.before, self.after_bids, self.after_asks)), "6")
        self.assertAlmostEqual(float(microprice(self.after_bids, self.after_asks)), 100.7222222222)

    def test_trade_metrics_preserve_duplicate_observations_and_profile(self):
        trades = [
            {"price": "100", "volume": "2", "direction": "buy"},
            {"price": "100", "volume": "2", "direction": "buy"},
            {"price": "101", "volume": "1", "direction": None},
            {"price": "101", "volume": "3", "direction": "sell"},
        ]
        result = trade_metrics(trades, delta_window=3)
        self.assertEqual(result["buy_volume"], "4")
        self.assertEqual(result["sell_volume"], "3")
        self.assertEqual(result["volume_delta"], "-1")
        self.assertEqual(result["cumulative_volume_delta"], "1")
        self.assertEqual(result["unclassified_trade_rows"], 1)
        self.assertEqual({x["price"]: x["volume"] for x in result["volume_by_price"]},
                         {"100": "4", "101": "4"})

    def test_persistence_uses_consecutive_observed_snapshots(self):
        rows = [
            {"collector_session": "s", "received_utc_ns": 1_000_000,
             "bids": [{"price": "100", "volume": "10"}], "asks": []},
            {"collector_session": "s", "received_utc_ns": 4_000_000,
             "bids": [{"price": "100", "volume": "10"}], "asks": []},
        ]
        result = persistence_metrics(rows)
        self.assertEqual(result["longest_consecutive_snapshot_streak"], 2)
        self.assertEqual(result["longest_observed_span_ms"], 3)

    def test_mbo_contract_is_explicitly_unavailable(self):
        self.assertFalse(CURRENT_MBO_CAPABILITY.available)
        self.assertIn("order ID", CURRENT_MBO_CAPABILITY.reason)


if __name__ == "__main__":
    unittest.main()
