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
