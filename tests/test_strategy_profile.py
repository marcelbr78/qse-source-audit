from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from auditor.strategy_profile import load_strategy_profile, save_strategy_profile


class StrategyProfileTests(unittest.TestCase):
    def test_per_symbol_profile_round_trips_with_defaults_and_private_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "paper" / "strategy_profiles.json"
            saved = save_strategy_profile(path, "WINZ26", {
                "max_realized_volatility": 0.0002,
                "max_spread_relative": 0.0004,
                "flow_threshold": 0.3,
            })
            loaded = load_strategy_profile(path, "WINZ26")
            other = load_strategy_profile(path, "INDZ26")
            self.assertEqual(loaded, saved)
            self.assertEqual(loaded["max_realized_volatility"], 0.0002)
            self.assertEqual(loaded["max_spread_relative"], 0.0004)
            self.assertEqual(loaded["flow_threshold"], 0.3)
            self.assertEqual(other["flow_threshold"], 0.25)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_profile_rejects_unknown_or_invalid_parameters(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profiles.json"
            with self.assertRaisesRegex(ValueError, "unknown_strategy_profile_field"):
                save_strategy_profile(path, "WINZ26", {"orders_enabled": True})
            with self.assertRaisesRegex(ValueError, "invalid_strategy_experimental_threshold"):
                save_strategy_profile(path, "WINZ26", {"flow_threshold": 2})
            with self.assertRaisesRegex(ValueError, "invalid_strategy_profile_value"):
                save_strategy_profile(path, "WINZ26", {"flow_threshold": []})


if __name__ == "__main__":
    unittest.main()
