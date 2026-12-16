from __future__ import annotations
import unittest
from auditor.strategy_engine import StrategyConfig, StrategyEngine, build_strategy_response


def vector(**overrides):
    vals={
      "midprice":100.0,"spread_relative":0.0001,"book_depth_bid":50.0,"book_depth_ask":45.0,
      "realized_volatility_1000ms":0.0002,
      "book_imbalance_l1":0.65,"signed_trade_imbalance_1000ms":0.8,
      "price_return_1000ms":0.001,"price_return_5000ms":0.002,
      "volatility_scaled_return_5000ms":0.8,"microprice_deviation_ticks":0.5,
      "absorption_proxy":0.0,"volume_intensity_1000ms":3.0,
      "short_term_reversal_1000ms":0.0,
    }
    vals.update(overrides)
    return {"mode":"REPLAY","symbol":"WINZ26","event_id":"event-1","collector_sequence":40,
      "receive_utc_ns":10_000_000_000,"source_time_msc_raw":None,
      "quality":{"status":"observed","market_feed_completeness":"validated"},
      "diagnostics":{"input_is_complete":True,"connected_state":True,"observed_gaps_over_threshold":0,
        "invalid_sequence_order_count":0,"receive_clock_regressions":0,"session_event_count":50},
      "features":{name:{"value":val,"valid":True} for name,val in vals.items()}}


class StrategyEngineTests(unittest.TestCase):
    def test_replay_staleness_uses_virtual_clock_not_historical_receive_wall_time(self):
        v=vector()
        v["receive_utc_ns"]=1_800_000_000_000_000_000
        v["replay_virtual_ns"]=5_000_000_000
        result=StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(
            v,now_ns=5_100_000_000)
        self.assertNotIn("market_vector_stale_or_future",result["quality_blockers"])

    def test_degraded_input_fails_closed_for_every_hypothesis(self):
        v=vector();v["quality"]["status"]="degraded";v["diagnostics"]["input_is_complete"]=False
        result=StrategyEngine().evaluate(v,now_ns=10_100_000_000)
        self.assertEqual(result["status"],"INVALID")
        self.assertTrue(result["signals"])
        self.assertTrue(all(s["state"]=="INVALID" for s in result["signals"]))
        self.assertIn("input_prefix_incomplete",result["quality_blockers"])
        self.assertFalse(result["orders_enabled"])

    def test_experimental_rule_emits_heuristic_not_probability(self):
        result=StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(vector(),now_ns=10_100_000_000)
        signal=next(s for s in result["signals"] if s["strategy_id"]=="buy_flow_continuation")
        self.assertEqual(signal["state"],"BUY")
        self.assertEqual(signal["heuristic_score"],100)
        self.assertIsNone(signal["calibrated_probability"])
        self.assertTrue(signal["experimental"])
        self.assertEqual(result["future_events_used"],0)
        self.assertFalse(result["orders_enabled"])

    def test_absorption_reversal_requires_later_causal_confirmation(self):
        engine = StrategyEngine(StrategyConfig(max_realized_volatility=1.0))
        initial = vector(signed_trade_imbalance_1000ms=-0.8, price_return_1000ms=-0.001,
                         absorption_proxy=0.2, short_term_reversal_1000ms=0.0)
        result = engine.evaluate(initial, now_ns=10_000_000_000)
        signal = next(s for s in result["signals"] if s["strategy_id"] == "buy_absorption_reversal")
        self.assertEqual(signal["state"], "HOLD")
        self.assertEqual(result["temporal_confirmation"]["status"], "initial_observed")
        confirmed = vector(signed_trade_imbalance_1000ms=0.1, price_return_1000ms=0.001,
                           absorption_proxy=0.1, short_term_reversal_1000ms=0.0002)
        confirmed["receive_utc_ns"] = 10_100_000_000
        result = engine.evaluate(confirmed, now_ns=10_100_000_000)
        signal = next(s for s in result["signals"] if s["strategy_id"] == "buy_absorption_reversal")
        self.assertEqual(signal["state"], "BUY")
        self.assertEqual(result["temporal_confirmation"]["status"], "confirmed")

    def test_absorption_temporal_edge_cases_and_symmetry(self):
        cfg = StrategyConfig(max_realized_volatility=1.0, confirmation_window_ns=100)
        # Simultaneous adverse flow and reversal has no posterior sequence.
        simultaneous = StrategyEngine(cfg)
        v = vector(signed_trade_imbalance_1000ms=-0.8, price_return_1000ms=0.001,
                   absorption_proxy=0.2, short_term_reversal_1000ms=0.2)
        self.assertEqual(simultaneous.evaluate(v, now_ns=10_000_000_000)["temporal_confirmation"]["status"], "awaiting_initial")
        # Confirmation before the initial event cannot create a signal.
        before = StrategyEngine(cfg)
        pre = vector(signed_trade_imbalance_1000ms=0.1, price_return_1000ms=0.001,
                     absorption_proxy=0.1, short_term_reversal_1000ms=0.2)
        pre_result = before.evaluate(pre, now_ns=10_000_000_000)
        self.assertEqual(next(s for s in pre_result["signals"] if s["strategy_id"] == "buy_absorption_reversal")["state"], "HOLD")
        # Initial event expires without a valid confirmation.
        initial = vector(signed_trade_imbalance_1000ms=-0.8, price_return_1000ms=-0.001,
                         absorption_proxy=0.2, short_term_reversal_1000ms=0.0)
        before.evaluate(initial, now_ns=10_000_000_000)
        expired = vector(signed_trade_imbalance_1000ms=0.1, price_return_1000ms=0.0,
                         absorption_proxy=0.1, short_term_reversal_1000ms=0.0)
        expired["receive_utc_ns"] = 10_000_000_200
        self.assertEqual(before.evaluate(expired, now_ns=10_000_000_200)["temporal_confirmation"]["status"], "expired")
        # A gap clears the pending state.
        gap = StrategyEngine(cfg); gap.evaluate(initial, now_ns=10_000_000_000)
        broken = vector(signed_trade_imbalance_1000ms=0.1, price_return_1000ms=0.001,
                        absorption_proxy=0.1, short_term_reversal_1000ms=0.2)
        broken["receive_utc_ns"] = 10_000_000_050
        broken["diagnostics"]["observed_gaps_over_threshold"] = 1
        self.assertEqual(gap.evaluate(broken, now_ns=10_000_000_050)["temporal_confirmation"]["status"], "gap_invalidated")
        # Symmetric sell sequence.
        sell = StrategyEngine(StrategyConfig(max_realized_volatility=1.0))
        sell_initial = vector(signed_trade_imbalance_1000ms=0.8, price_return_1000ms=0.001,
                              absorption_proxy=0.2, short_term_reversal_1000ms=0.0)
        sell.evaluate(sell_initial, now_ns=10_000_000_000)
        sell_confirm = vector(signed_trade_imbalance_1000ms=-0.1, price_return_1000ms=-0.001,
                              absorption_proxy=0.1, short_term_reversal_1000ms=0.0002)
        sell_confirm["receive_utc_ns"] = 10_100_000_000
        out = sell.evaluate(sell_confirm, now_ns=10_100_000_000)
        self.assertEqual(next(s for s in out["signals"] if s["strategy_id"] == "sell_absorption_reversal")["state"], "SELL")

    def test_absorption_threshold_and_missing_data_are_explicit(self):
        engine = StrategyEngine(StrategyConfig(absorption_threshold=0.3, max_realized_volatility=1.0))
        low = vector(signed_trade_imbalance_1000ms=-0.8, price_return_1000ms=-0.001,
                     absorption_proxy=0.2, short_term_reversal_1000ms=0.0)
        result = engine.evaluate(low, now_ns=10_000_000_000)
        self.assertEqual(result["temporal_confirmation"]["status"], "awaiting_initial")
        missing = vector(signed_trade_imbalance_1000ms=-0.8, price_return_1000ms=-0.001,
                         absorption_proxy=None, short_term_reversal_1000ms=0.0)
        missing["features"]["absorption_proxy"]["valid"] = False
        self.assertEqual(StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(
            missing, now_ns=10_000_000_000)["temporal_confirmation"]["status"], "awaiting_initial")

    def test_return_threshold_is_dimensionless_and_only_changes_return_rules(self):
        vector_with_return = vector(volatility_scaled_return_5000ms=0.8,
                                   signed_trade_imbalance_1000ms=0.8,
                                   volume_intensity_1000ms=3.0)
        low = StrategyEngine(StrategyConfig(return_threshold=0.5,
                                            max_realized_volatility=1.0)).evaluate(
            vector_with_return, now_ns=10_100_000_000)
        high = StrategyEngine(StrategyConfig(return_threshold=0.9,
                                             max_realized_volatility=1.0)).evaluate(
            vector_with_return, now_ns=10_100_000_000)
        low_signal = next(s for s in low["signals"] if s["strategy_id"] == "flow_confirmed_breakout")
        high_signal = next(s for s in high["signals"] if s["strategy_id"] == "flow_confirmed_breakout")
        self.assertEqual(low_signal["state"], "BUY")
        self.assertEqual(high_signal["state"], "HOLD")

    def test_research_only_exposes_candidates_without_relaxing_operational_gate(self):
        v = vector(signed_trade_imbalance_1000ms=-0.8,
                   price_return_1000ms=0.001,
                   absorption_proxy=0.2,
                   short_term_reversal_1000ms=0.0002)
        v["quality"]["market_feed_completeness"] = "not_validated"
        result = StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(
            v, now_ns=10_100_000_000, research_only=True)
        self.assertEqual(result["status"], "RESEARCH_ONLY")
        self.assertFalse(result["operational_eligible"])
        self.assertIn("market_feed_completeness_unvalidated", result["quality_blockers"])
        candidate = next(s for s in result["signals"] if s["strategy_id"] == "buy_absorption_reversal")
        self.assertTrue(candidate["research_only"])
        self.assertFalse(candidate["operational_eligible"])

    def test_adaptive_institutional_proxy_requires_data_and_never_claims_identity(self):
        intelligence={"institutional_flow":{
          "institutional_activity_score":{"value":90.0,"valid":True,"probability":False},
          "large_trade":{"empirical_percentile_vs_past":0.995,"status":"adaptive_sample_ready","identity_inferred":False}}}
        result=StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(vector(),intelligence,now_ns=10_100_000_000)
        signal=next(s for s in result["signals"] if s["strategy_id"]=="institutional_flow_continuation")
        self.assertEqual(signal["state"],"BUY");self.assertIsNone(signal["calibrated_probability"])
        self.assertIn("does not identify",signal["reason"])

    def test_ambiguity_between_independent_rules_resolves_to_hold(self):
        v=vector(book_imbalance_l1=0.7,short_term_reversal_1000ms=0.2,price_return_1000ms=-0.001)
        result=StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(v,now_ns=10_100_000_000)
        sides={s["state"] for s in result["signals"] if s["state"] in {"BUY","SELL"}}
        self.assertEqual(sides,{"BUY","SELL"})
        self.assertEqual(result["status"],"HOLD")

    def test_warmup_stale_and_spread_gates_invalidate(self):
        v=vector();v["diagnostics"]["session_event_count"]=2
        result=StrategyEngine(StrategyConfig(max_spread_relative=0.00001,max_realized_volatility=1.0)).evaluate(v,now_ns=20_000_000_000)
        self.assertIn("warmup_incomplete",result["quality_blockers"])
        self.assertIn("market_vector_stale_or_future",result["quality_blockers"])
        self.assertIn("spread_outside_experimental_limit",result["quality_blockers"])

    def test_catalog_prepares_all_requested_hypotheses_without_claiming_availability(self):
        result=StrategyEngine().catalog()
        names={x["strategy_id"] for x in result["strategies"]}
        self.assertEqual(len(names),17)
        self.assertIn("win_ind_confirmation",names);self.assertIn("index_fx_relation",names)
        self.assertFalse(result["orders_enabled"])
        self.assertIn("EXIT",result["states"])

    def test_cached_catalog_is_detached_from_caller_mutation(self):
        engine=StrategyEngine()
        exposed=engine.catalog()
        exposed["strategies"].clear()
        exposed["orders_enabled"]=True
        self.assertEqual(len(engine.catalog()["strategies"]),17)
        result=engine.evaluate(vector(),now_ns=10_100_000_000)
        self.assertFalse(result["orders_enabled"])

    def test_live_and_replay_prefix_are_deterministic_and_identity_isolated(self):
        a=StrategyEngine().evaluate(vector(),now_ns=10_100_000_000)
        b=StrategyEngine().evaluate(vector(),now_ns=10_100_000_000)
        self.assertEqual(a,b)
        v=vector();v["mode"]="LIVE"
        live=build_strategy_response(v,now_ns=10_100_000_000)
        self.assertEqual(live["mode"],"LIVE")
        self.assertNotEqual(a["signals"][0]["signal_id"],live["signals"][0]["signal_id"])

    def test_volatility_filter_must_be_configured_and_strategy_disable_is_enforced(self):
        v=vector()
        missing=StrategyEngine().evaluate(v,now_ns=10_100_000_000)
        self.assertIn("volatility_limit_not_configured",missing["quality_blockers"])
        engine=StrategyEngine(StrategyConfig(max_realized_volatility=1.0,disabled_strategy_ids=("buy_flow_continuation",)))
        result=engine.evaluate(v,now_ns=10_100_000_000)
        signal=next(s for s in result["signals"] if s["strategy_id"]=="buy_flow_continuation")
        self.assertEqual(signal["state"],"INVALID");self.assertEqual(signal["reason"],"strategy_disabled")


if __name__=="__main__":unittest.main()
