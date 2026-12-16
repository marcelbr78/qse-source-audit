from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from auditor.backtesting import BacktestConfig, BacktestEngine, persist_run
from auditor.quant_intelligence import QuantitativeIntelligenceEngine
from auditor.quant_microstructure import MicrostructureConfig, MicrostructureFeatureEngine
from auditor.risk_paper import PaperTradingEngine, RiskConfig, RiskManager
from auditor.strategy_engine import StrategyConfig, StrategyEngine, build_strategy_response
from engine_interfaces import normalize_market_event


class IntegratedSyntheticPaperPipelineTests(unittest.TestCase):
    """Controlled synthetic integration only; no market or profitability evidence."""

    base_ns = 1_800_000_000_000_000_000

    def fixture_events(self):
        rows = [{"symbol": "WINZ26", "event_type": "collector_status",
                 "collector_session": "synthetic-integrated-qse023", "collector_seq": 0,
                 "bridge_received_utc_ns": self.base_ns, "bridge_connected": True}]
        seq = 1
        # Six deterministic triangular price cycles create both explicit flow
        # directions and observed book states. This fixture is synthetic by design.
        for i in range(650):
            phase = i % 200
            price = 130_000 + (phase if phase < 100 else 200 - phase) * 5
            buy = phase < 100
            stamp = self.base_ns + (i * 2 + 1) * 1_000_000
            rows.append({"symbol": "WINZ26", "event_type": "tick",
                "collector_session": "synthetic-integrated-qse023", "collector_seq": seq,
                "bridge_received_utc_ns": stamp, "last": price, "bid": price - 5,
                "ask": price, "volume_real": 1,
                "flags": ["last", "volume", "buy" if buy else "sell"],
                "synthetic_fixture": True, "synthetic_index": i})
            seq += 1
            rows.append({"symbol": "WINZ26", "event_type": "book_snapshot",
                "collector_session": "synthetic-integrated-qse023", "collector_seq": seq,
                "bridge_received_utc_ns": stamp + 1_000_000, "bid": price - 5,
                "ask": price,
                "levels": [{"type": 2, "price": price - 5, "volume": 30 if buy else 10},
                           {"type": 1, "price": price, "volume": 10 if buy else 30}],
                "reported_levels": 2, "captured_levels": 2, "truncated": False,
                "synthetic_fixture": True, "synthetic_index": i})
            seq += 1
        return [normalize_market_event(row, event_type=row["event_type"],
            event_id=f"synthetic-qse023-{row['collector_seq']}", origin="replay",
            replay_virtual_ns=row["bridge_received_utc_ns"] - self.base_ns,
            replay_prefix_complete=True) for row in rows]

    def test_replay_features_intelligence_strategy_risk_paper_and_persistence(self):
        events = self.fixture_events()
        micro = MicrostructureFeatureEngine(MicrostructureConfig(
            "WINZ26", "REPLAY", tick_size=5, session_start_complete=True))
        intelligence = QuantitativeIntelligenceEngine()
        strategy = StrategyEngine(StrategyConfig(max_realized_volatility=10.0))
        quality = {"status": "collecting", "snapshot_stale": False,
            "market_feed_completeness": "validated",
            "synthetic_fixture": True,
            "collector": {"terminal_connected": True, "heartbeat_fresh": True,
                "bridge_send_errors": 0, "discarded_events": 0}}
        risk = RiskManager(RiskConfig(max_contracts=1, initial_capital_brl=600,
            margin_per_contract_brl=155, require_independent_feed_validation=True,
            cooldown_ns=0, max_spread_relative=0.01, max_loss_per_trade_points=12,
            max_daily_loss_points=100, max_daily_drawdown_points=100))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "paper" / "WINZ26.json"
            paper = PaperTradingEngine(symbol="WINZ26", state_path=state_path,
                risk=risk, quantity=1, tick_size=5, stop_ticks=2, target_ticks=3,
                max_slippage_ticks=0, latency_ms=0, exchange_fee_per_contract_side=0.26,
                point_value=0.20, cost_model_configured=True)

            def signal_fn(event):
                vector = micro.on_event(event)
                # This override is confined to the generated fixture, whose
                # complete event sequence is known. It conveys no market feed claim.
                vector["quality"]["market_feed_completeness"] = "validated"
                intel = intelligence.observe(vector, event=event.payload,
                    now_ns=event.receive_utc_ns, input_complete=True, source_truncated=False)
                response = build_strategy_response(vector, intel,
                    now_ns=event.replay_virtual_ns, engine=strategy)
                state = response.get("status")
                actionable = next((item for item in response.get("signals", [])
                    if item.get("state") == state and state in {"BUY", "SELL"}), None)
                paper.process(event, actionable, quality, now_ns=event.receive_utc_ns,
                    persist=False)
                return actionable or {"state": "INVALID", "reason": "no_actionable_synthetic_signal"}

            # BacktestEngine consumes collector status as connectivity metadata
            # before invoking its strategy callback for market events.
            seed = events[0]
            micro.on_event(seed)

            config = BacktestConfig(symbol="WINZ26", strategy_id="integrated_synthetic_features",
                scenario="conservative", tick_size=5, quantity=1, position_limit=1,
                max_events=len(events), latency_ms=0, max_slippage_ticks=0,
                exchange_fee_per_contract_side=0.26, point_value=0.20,
                initial_capital=600, margin_per_contract_brl=155, stop_ticks=2,
                target_ticks=3, daily_loss_limit_points=100)
            backtest = BacktestEngine(config).run(iter(events), signal_fn,
                dataset_hash="synthetic-qse023-fixed-fixture", dataset_complete=False)
            paper.save()
            paper_state = paper.snapshot()
            stored = persist_run(backtest, Path(tmp) / "backtests")

            self.assertEqual(backtest["event_count_processed"], len(events))
            self.assertEqual(backtest["future_events_used"], 0)
            self.assertFalse(backtest["dataset_complete"])
            self.assertFalse(backtest["orders_enabled"])
            self.assertGreater(sum(backtest["signal_state_counts"].values()), 0)
            self.assertTrue(Path(stored["path"]).is_file())
            self.assertEqual(paper_state["events_seen"], len(events) - 1)
            self.assertEqual(paper_state["events_deduplicated"], 0)
            self.assertFalse(paper_state["orders_enabled"])
            self.assertGreater(len(paper_state["trades"]), 0)
            exits = {trade["exit_reason"] for trade in paper_state["trades"]}
            self.assertIn("stop_observed", exits)
            self.assertIn("target_observed", exits)

            recovered = PaperTradingEngine(symbol="WINZ26", state_path=state_path,
                risk=risk).snapshot()
            self.assertEqual(recovered["trades"], paper_state["trades"])
            self.assertEqual(recovered["last_event_key"], paper_state["last_event_key"])
            duplicate = recovered
            final_event = events[-1]
            replayed = PaperTradingEngine(symbol="WINZ26", state_path=state_path,
                risk=risk).process(final_event, None, quality,
                    now_ns=final_event.receive_utc_ns, persist=False)
            self.assertEqual(replayed["events_deduplicated"], duplicate["events_deduplicated"] + 1)


if __name__ == "__main__":
    unittest.main()
