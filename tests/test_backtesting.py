from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest

from auditor.backtesting import BacktestConfig, BacktestEngine, ExecutionSimulator, calculate_metrics, persist_run
from engine_interfaces import normalize_market_event


def event(seq, kind, *, price=100, bid=99, ask=101, levels=None, flags=None, volume=1, connected=None,
          source_time_msc=None):
    payload = {"symbol": "WINZ26", "event_type": kind, "collector_session": "s1",
        "collector_seq": seq, "bridge_received_utc_ns": 1_800_000_000_000_000_000 + seq*1_000_000,
        "last": price, "bid": bid, "ask": ask, "flags": flags or [], "volume_real": volume,
        "levels": levels or []}
    if source_time_msc is not None:
        payload["source_time_msc"] = source_time_msc
    if connected is not None:
        payload["bridge_connected"] = connected
    return normalize_market_event(payload, event_type=kind, event_id=f"e{seq}", origin="replay")


def book(seq, bid=99, ask=101, bid_size=5, ask_size=5):
    return event(seq, "book_snapshot", bid=bid, ask=ask, levels=[
        {"type": 2, "price": bid, "volume": bid_size},
        {"type": 1, "price": ask, "volume": ask_size}])


class BacktestTests(unittest.TestCase):
    def config(self, **kwargs):
        return BacktestConfig(symbol="WINZ26", tick_size=1, **kwargs)

    def test_chart_trace_records_causal_signal_transitions_on_raw_source_clock(self):
        events = [event(1, "tick", source_time_msc=1_797_000_000_001),
                  event(2, "tick", source_time_msc=1_797_000_000_002),
                  event(3, "tick", source_time_msc=1_797_000_000_003),
                  event(4, "tick", source_time_msc=1_797_000_000_004)]
        states = {"e1": "BUY", "e2": "BUY", "e3": "HOLD", "e4": "SELL"}
        result = BacktestEngine(self.config()).run(events, lambda current: {
            "state": states[current.event_id], "strategy_id": "trace-test",
            "reference_price_observed": 100.0, "heuristic_score": 60.0,
            "horizon_seconds": 1, "signal_id": current.event_id})
        self.assertEqual([row["state"] for row in result["signal_trace"]], ["BUY", "SELL"])
        self.assertEqual([row["source_time_msc_raw"] for row in result["signal_trace"]],
                         [1_797_000_000_001, 1_797_000_000_004])
        self.assertFalse(result["signal_trace_truncated"])
        self.assertEqual(result["future_events_used"], 0)

    def test_market_entry_waits_for_later_book_and_trade_touch_is_not_execution(self):
        simulator = ExecutionSimulator(self.config(scenario="intermediate"))
        touched = event(2, "tick", price=99, flags=["last", "volume", "sell"], volume=100)
        self.assertEqual(simulator.fill(touched, 1, 1, "limit", limit_price=99)["filled"], 0)
        events = [event(1, "tick"), book(2, bid=99, ask=100),
            event(3, "tick", price=102, flags=["last", "volume", "buy"], volume=1),
            book(4, bid=101, ask=102)]
        calls = 0
        def signal(_):
            nonlocal calls
            calls += 1
            return {"state": "BUY", "strategy_id": "test", "signal_id": "s"} if calls == 1 else None
        result = BacktestEngine(self.config(scenario="optimistic", target_ticks=1)).run(events, signal)
        self.assertEqual(result["event_count_processed"], 4)
        self.assertEqual(result["future_events_used"], 0)
        self.assertFalse(result["orders_enabled"])
        self.assertEqual(result["trades"][0]["exit_reason"], "target_triggered_trade_through")
        self.assertNotEqual(result["trades"][0]["entry_price"], 101)

    def test_executable_book_liquidation_marks_drive_long_mae_and_mfe(self):
        events = [
            event(1, "tick"),
            book(2, bid=100, ask=101),
            book(3, bid=99, ask=100),
            event(4, "tick", price=100, bid=99, ask=100, flags=["last", "volume", "sell"]),
            book(5, bid=103, ask=104),
        ]
        result = BacktestEngine(self.config(scenario="optimistic", max_slippage_ticks=0,
            stop_ticks=1)).run(events,
            lambda current: {"state":"BUY", "strategy_id":"exit-mark-test"}
            if current.event_id == "e1" else None)
        trade = result["trades"][0]
        self.assertEqual(trade["exit_reason"], "stop_triggered_trade_through")
        self.assertEqual(trade["entry_price"], 101)
        self.assertEqual(trade["exit_price"], 103)
        self.assertAlmostEqual(trade["mfe_points"], 2.0)
        self.assertAlmostEqual(trade["mae_points"], 2.0)
        # Entry-book liquidation mark plus adverse snapshot and actual exit fill.
        self.assertEqual(trade["excursion_mark_count"], 3)
        self.assertEqual(trade["excursion_basis"],
            "sampled_scenario_market_liquidation_via_observed_mbp_depth_and_slippage")

    def test_executable_book_liquidation_marks_drive_short_mae_and_mfe(self):
        events = [event(1, "tick"), book(2, bid=100, ask=101),
            book(3, bid=101, ask=102),
            event(4, "tick", price=101, bid=101, ask=102, flags=["last", "volume", "buy"]),
            book(5, bid=97, ask=98)]
        result = BacktestEngine(self.config(scenario="optimistic", max_slippage_ticks=0,
            stop_ticks=1)).run(events,
            lambda current: {"state":"SELL", "strategy_id":"short-exit-mark-test"}
            if current.event_id == "e1" else None)
        trade = result["trades"][0]
        self.assertEqual(trade["entry_price"], 100)
        self.assertEqual(trade["exit_price"], 98)
        self.assertAlmostEqual(trade["mfe_points"], 2.0)
        self.assertAlmostEqual(trade["mae_points"], 2.0)

    def test_excursion_marks_skip_books_without_full_executable_depth(self):
        events = [event(1, "tick"), book(2, bid=100, ask=101, bid_size=2, ask_size=2),
            book(3, bid=99, ask=100, bid_size=1, ask_size=1),
            event(4, "tick", price=98, bid=97, ask=99, flags=["last", "volume", "sell"]),
            book(5, bid=97, ask=98, bid_size=2, ask_size=2)]
        result = BacktestEngine(self.config(scenario="optimistic", max_slippage_ticks=0,
            quantity=2, position_limit=2, stop_ticks=1)).run(events,
            lambda current: {"state":"BUY", "strategy_id":"depth-mark-test"}
            if current.event_id == "e1" else None)
        trade = result["trades"][0]
        self.assertEqual(trade["excursion_unavailable_book_count"], 1)
        # The entry snapshot and actual exit are executable; the middle snapshot
        # is deliberately skipped because it cannot liquidate both contracts.
        self.assertEqual(trade["excursion_mark_count"], 2)
        self.assertEqual(trade["mae_points"], 4)
        self.assertEqual(trade["mfe_points"], 0)

    def test_execution_scenarios_are_explicit_and_market_requires_book(self):
        evt = book(2, bid=99, ask=101, ask_size=5)
        prices = {scenario: ExecutionSimulator(self.config(scenario=scenario, max_slippage_ticks=2)).fill(
            evt, 1, 1, "market")["price"] for scenario in ("conservative", "intermediate", "optimistic")}
        self.assertEqual(prices, {"conservative": 103.0, "intermediate": 102.0, "optimistic": 101.0})
        no_depth = event(3, "tick", bid=99, ask=101)
        self.assertEqual(ExecutionSimulator(self.config()).fill(no_depth, 1, 1, "market")["filled"], 0)

    def test_excursion_liquidation_mark_includes_side_correct_scenario_slippage(self):
        simulator=ExecutionSimulator(self.config(scenario="conservative",max_slippage_ticks=2))
        observed=book(2,bid=99,ask=101)
        self.assertEqual(simulator.liquidation_mark(observed,position_side=1,quantity=1),97)
        self.assertEqual(simulator.liquidation_mark(observed,position_side=-1,quantity=1),103)

    def test_backtest_accepts_dataset_above_old_one_million_event_ceiling(self):
        config=self.config(max_events=2_000_000)
        self.assertEqual(config.max_events,2_000_000)
        with self.assertRaisesRegex(ValueError,"event_limit_out_of_range"):
            self.config(max_events=8_000_001)

    def test_backtest_reports_simulation_progress(self):
        config=self.config(max_events=12_000)
        events=[event(i,"tick") for i in range(1,12_001)]
        progress=[]
        BacktestEngine(config).run(events,lambda current:None,progress=progress.append,
                                  events_total=len(events))
        self.assertTrue(progress)
        self.assertEqual(progress[-1]["events_done"],12_000)
        self.assertEqual(progress[-1]["events_total"],12_000)

    def test_configured_margin_blocks_entry_when_capital_is_insufficient(self):
        config=self.config(initial_capital=100, point_value=.2, margin_per_contract_brl=155,
            max_slippage_ticks=0)
        result=BacktestEngine(config).run([event(1,"tick"),book(2)],
            lambda current:{"state":"BUY","strategy_id":"margin-test"} if current.event_id=="e1" else None)
        self.assertEqual(result["rejections"],{"insufficient_configured_margin":1})
        self.assertFalse(result["pending_order_at_end"])
        self.assertFalse(result["open_position_at_end"])
        self.assertTrue(result["execution_limits"]["margin_gate"]["checked_on_entry"])
        self.assertEqual(result["execution_limits"]["margin_gate"]["intratrade_margin_call_or_forced_liquidation"],"not_simulated")

    def test_realized_loss_reduces_capital_available_for_later_margin_gate(self):
        config=self.config(initial_capital=155,point_value=.2,margin_per_contract_brl=155,
            max_slippage_ticks=0,stop_ticks=1,daily_loss_limit_points=100)
        events=[event(1,"tick"),book(2,bid=99,ask=101),
            event(3,"tick",price=99,flags=["last","volume","sell"]),
            book(4,bid=98,ask=99),event(5,"tick")]
        def emit(current):
            return {"state":"BUY","strategy_id":"margin-after-loss"} if current.event_id in {"e1","e5"} else None
        result=BacktestEngine(config).run(events,emit)
        self.assertEqual(len(result["trades"]),1)
        self.assertLess(result["trades"][0]["net_currency"],0)
        self.assertEqual(result["rejections"].get("insufficient_configured_margin"),1)

    def test_disconnect_and_book_error_block_new_signals(self):
        events = [event(1, "tick"), event(2, "collector_status", connected=False), book(3),
                  event(4, "collector_status", connected=True), book(5)]
        def signal(e):
            return {"state": "BUY", "signal_id": e.event_id} if e.event_id in {"e1", "e3", "e5"} else None
        result = BacktestEngine(self.config()).run(events, signal)
        self.assertEqual(result["rejections"]["feed_disconnect"], 1)
        self.assertTrue(result["pending_order_at_end"] or result["open_position_at_end"])

    def test_partial_entry_and_exit_fills_are_observed_across_later_books(self):
        events = [event(1, "tick"), book(2, bid=99, ask=100, ask_size=1),
            book(3, bid=99, ask=100, ask_size=1),
            event(4, "tick", price=103, flags=["last", "volume", "buy"], volume=2),
            book(5, bid=102, ask=103, bid_size=1), book(6, bid=102, ask=103, bid_size=1)]
        calls = 0
        def signal(_):
            nonlocal calls
            calls += 1
            return {"state": "BUY", "strategy_id": "partial-test"} if calls == 1 else None
        result = BacktestEngine(self.config(scenario="optimistic", quantity=2, position_limit=2,
            max_slippage_ticks=0, target_ticks=1)).run(events, signal)
        self.assertFalse(result["open_position_at_end"])
        self.assertEqual(sum(trade["quantity"] for trade in result["trades"]), 2)
        self.assertEqual(len(result["trades"]), 2)

    def test_partial_exit_book_is_not_reused_as_a_fresh_excursion_mark(self):
        events = [event(1, "tick"), book(2, bid=99, ask=100, bid_size=3, ask_size=3),
            event(3, "tick", price=102, flags=["last", "volume", "buy"]),
            event(4, "book_snapshot", levels=[
                {"type":2,"price":102,"volume":1},{"type":2,"price":98,"volume":1},
            {"type":1,"price":103,"volume":3}]),
            book(5, bid=99, ask=100, bid_size=3, ask_size=3)]
        result = BacktestEngine(self.config(scenario="optimistic", quantity=3,
            position_limit=3, max_slippage_ticks=0, target_ticks=1)).run(events,
            lambda current: {"state":"BUY","strategy_id":"partial-exit-mark-test"}
            if current.event_id=="e1" else None)
        self.assertEqual([t["quantity"] for t in result["trades"]],[2,1])
        # The consumed exit snapshot contains a worse second level, but is not
        # reused as a fresh mark for the remaining contract.
        self.assertEqual(result["trades"][-1]["mae_points"],1)

    def test_replay_execution_latency_and_duration_use_virtual_clock(self):
        base = 1_800_000_000_000_000_000
        events = [
            replace(event(1, "tick"), receive_utc_ns=base, replay_virtual_ns=0),
            replace(book(2, bid=99, ask=101), receive_utc_ns=base + 10_000_000_000,
                     replay_virtual_ns=10_000_000),
            replace(event(3, "tick", price=102, flags=["last", "volume", "buy"]),
                     receive_utc_ns=base + 20_000_000_000, replay_virtual_ns=20_000_000),
            replace(book(4, bid=102, ask=103), receive_utc_ns=base + 30_000_000_000,
                     replay_virtual_ns=30_000_000),
        ]
        result = BacktestEngine(self.config(scenario="optimistic", target_ticks=1,
            max_wait_ms=100, max_slippage_ticks=0)).run(events,
            lambda current: {"state": "BUY", "strategy_id": "clock-test"} if current.event_id == "e1" else None)
        self.assertEqual(result["timeline_clock_basis"], "replay_virtual_elapsed_ns")
        self.assertEqual(len(result["trades"]), 1)
        trade = result["trades"][0]
        self.assertEqual(trade["duration_ms"], 20.0)
        self.assertEqual(trade["entry_receive_utc_ns"], base + 10_000_000_000)
        self.assertEqual(trade["exit_receive_utc_ns"], base + 30_000_000_000)
        self.assertEqual(trade["entry_replay_virtual_ns"], 10_000_000)
        self.assertEqual(trade["exit_replay_virtual_ns"], 30_000_000)

    def test_metrics_and_persistence_are_reproducible_private(self):
        metrics = calculate_metrics([{"net_points": 2, "gross_points": 3, "cost_points": 1,
            "duration_ms": 10, "mae_points": 1, "mfe_points": 3},
            {"net_points": -1, "gross_points": -1, "cost_points": 0,
            "duration_ms": 20, "mae_points": 2, "mfe_points": 0}])
        self.assertEqual(metrics["trade_count"], 2)
        self.assertEqual(metrics["expectancy_net_points_per_trade"], 0.5)
        self.assertEqual(metrics["profit_factor"], 3.0)
        self.assertEqual(metrics["net_profit_factor_after_costs"], 2.0)
        result = {"engine_version": "1", "config": {"seed": 3}, "trades": [], "metrics": metrics}
        with tempfile.TemporaryDirectory() as directory:
            first = persist_run(result, Path(directory))
            second = persist_run(result, Path(directory))
            self.assertEqual(first["run_id"], second["run_id"])
            saved = json.loads(Path(first["path"]).read_text())
            self.assertEqual(saved["result_hash"], first["result_hash"])

    def test_brl_metrics_use_contract_point_value_without_claiming_fees(self):
        metrics=calculate_metrics([{"net_points":10,"gross_points":10,"cost_points":0,
            "gross_currency":2.0,"net_currency":2.0,"cost_currency":0.0,
            "duration_ms":1,"mae_points":0,"mfe_points":10}],
            point_value=0.2,initial_capital=600)
        self.assertEqual(metrics["net_profit_brl"],2.0)
        self.assertEqual(metrics["expectancy_net_brl_per_trade"],2.0)
        self.assertEqual(metrics["ending_equity_brl"],602.0)
        self.assertAlmostEqual(metrics["return_on_initial_capital"],2/600)
        self.assertEqual(metrics["currency_metrics_status"],"available_from_configured_point_value")

    def test_b3_specifications_have_consistent_tick_arithmetic(self):
        from auditor.instrument_specs import instrument_spec
        for symbol, tick_value in (("WINZ26",1.0),("INDZ26",5.0),("WDOF27",5.0),("DOLF27",25.0)):
            spec=instrument_spec(symbol)
            self.assertAlmostEqual(spec.tick_size*spec.point_value_brl,spec.tick_value_brl)
            self.assertEqual(spec.tick_value_brl,tick_value)

    def test_numeric_config_hash_is_canonical_and_position_limit_is_enforced(self):
        integer_config = BacktestConfig(symbol="WINZ26", tick_size=1)
        float_config = BacktestConfig(symbol="WINZ26", tick_size=1.0)
        def no_signal(_): return None
        first = BacktestEngine(integer_config).run([], no_signal)
        second = BacktestEngine(float_config).run([], no_signal)
        self.assertEqual(first["config_hash"], second["config_hash"])
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(persist_run(first, Path(directory))["result_hash"],
                             persist_run(second, Path(directory))["result_hash"])
        with self.assertRaisesRegex(ValueError, "invalid_position_size"):
            self.config(quantity=2, position_limit=1)

    def test_invalid_cost_and_risk_parameters_rejected(self):
        with self.assertRaisesRegex(ValueError, "point_value_required"):
            self.config(commission_per_contract_side=1)
        with self.assertRaisesRegex(ValueError, "invalid_risk_parameter"):
            self.config(stop_ticks=0)


if __name__ == "__main__":
    unittest.main()
