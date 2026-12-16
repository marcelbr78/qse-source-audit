from __future__ import annotations

import copy
import unittest

from auditor.quant_microstructure import (
    CausalNormalizer, MicrostructureConfig, MicrostructureFeatureEngine,
)
from auditor.liquidity_metrics import book_imbalance, microprice, order_flow_imbalance
from auditor.instrument_specs import instrument_spec
from engine_interfaces import normalize_market_event


class QuantMicrostructureTests(unittest.TestCase):
    def setUp(self):
        self.base = 1_800_000_000_000_000_000

    def raw(self, seq, ms, kind="tick", **payload):
        return {"symbol": "WINZ26", "event_type": kind, "collector_session": "session-a",
                "collector_seq": seq, "collector_received_ns": ms * 1_000_000,
                "bridge_received_utc_ns": self.base + ms * 1_000_000,
                "source_time_msc": 1_700_000_000_000 + ms, **payload}

    def snapshot(self, seq, ms, bid=100.0, bid_size=10.0, ask=105.0, ask_size=5.0):
        return self.raw(seq, ms, "book_snapshot", levels=[
            {"type": 2, "price": bid, "volume": bid_size},
            {"type": 1, "price": ask, "volume": ask_size},
        ], reported_levels=2, captured_levels=2, truncated=False)

    def trade(self, seq, ms, price, volume, direction="buy"):
        return self.raw(seq, ms, "tick", last=price, volume_real=volume,
                        flags=["last", "volume", direction], aggressor_direction=direction,
                        aggressor_source="MqlTick.flags", bid=price-2.5, ask=price+2.5)

    def vectors(self, rows, mode="LIVE", config=None):
        cfg = config or MicrostructureConfig("WINZ26", mode, tick_size=5,
            time_windows_ms=(100, 1_000), event_windows=(2,), volume_windows=(5,), warmup_observations=2)
        engine = MicrostructureFeatureEngine(cfg)
        return engine, [engine.on_event(normalize_market_event(row, origin=mode.lower())) for row in rows]

    def test_book_features_have_known_values_and_mbp_provenance(self):
        _, vectors = self.vectors([self.snapshot(1, 0)])
        f = vectors[-1]["features"]
        self.assertAlmostEqual(f["book_imbalance_l1"]["value"], 1/3)
        self.assertEqual(f["spread_absolute"]["value"], 5.0)
        self.assertAlmostEqual(f["microprice"]["value"], (105*10+100*5)/15)
        self.assertAlmostEqual(f["microprice_deviation_ticks"]["value"], 1/6)
        self.assertFalse(f["mlofi_mbp_proxy"]["valid"])
        self.assertFalse(f["source_clock_features"]["valid"])

    def test_absorption_proxy_uses_compatible_price_tick_units_for_win_and_wdo(self):
        # The numerator is dimensionless imbalance; the denominator uses an
        # observed price displacement expressed in contract ticks.
        win_spec = instrument_spec("WINZ26")
        wdo_spec = instrument_spec("WDOF27")
        self.assertEqual((win_spec.tick_size, wdo_spec.tick_size), (5.0, 0.5))
        win = MicrostructureFeatureEngine(MicrostructureConfig("WINZ26", "LIVE", tick_size=win_spec.tick_size))
        wdo = MicrostructureFeatureEngine(MicrostructureConfig("WDOF27", "LIVE", tick_size=wdo_spec.tick_size))
        win_value = win._absorption_proxy({"1000ms": {"valid": True,
            "features": {"signed_trade_imbalance_1000ms": 0.5},
            "start_mid": 100000.0, "end_mid": 100010.0}})
        wdo_value = wdo._absorption_proxy({"1000ms": {"valid": True,
            "features": {"signed_trade_imbalance_1000ms": 0.5},
            "start_mid": 5.0, "end_mid": 5.5}})
        self.assertAlmostEqual(win_value, 0.5 / 3.0)  # 10 / 5 = 2 ticks
        self.assertAlmostEqual(wdo_value, 0.5 / 2.0)  # 0.5 / 0.5 = 1 tick

    def test_snapshot_ofi_and_mlofi_use_consecutive_mbp_only(self):
        rows = [self.snapshot(1, 0), self.snapshot(2, 50, bid_size=12, ask_size=4)]
        _, vectors = self.vectors(rows)
        f = vectors[-1]["features"]
        self.assertEqual(f["ofi_bbo_snapshot"]["value"], 3.0)
        self.assertEqual(f["mlofi_mbp_proxy"]["value"]["sum"], [3.0])
        self.assertEqual(f["liquidity_replenishment_proxy"]["value"], 2.0)
        self.assertEqual(f["liquidity_withdrawal_proxy"]["value"], 1.0)
        self.assertEqual(f["liquidity_withdrawal_proxy"]["validity"], "proxy_only")

    def test_shared_mbp_calculations_match_canonical_metrics(self):
        first = self.snapshot(1, 0, bid=100, bid_size=10, ask=105, ask_size=5)
        second = self.snapshot(2, 50, bid=101, bid_size=12, ask=105, ask_size=4)
        _, vectors = self.vectors([first, second])
        old_bids = [{"price": "100.0", "volume": "10.0"}]
        old_asks = [{"price": "105.0", "volume": "5.0"}]
        new_bids = [{"price": "101.0", "volume": "12.0"}]
        new_asks = [{"price": "105.0", "volume": "4.0"}]
        features = vectors[-1]["features"]
        self.assertAlmostEqual(features["book_imbalance_l1"]["value"],
                               book_imbalance(new_bids, new_asks, 1)["value"])
        self.assertAlmostEqual(features["microprice"]["value"], float(microprice(new_bids, new_asks)))
        self.assertAlmostEqual(features["ofi_bbo_snapshot"]["value"],
                               float(order_flow_imbalance({"bids": old_bids, "asks": old_asks}, new_bids, new_asks)))

    def test_replay_features_use_virtual_clock_and_preserve_receive_timestamp(self):
        row = self.snapshot(1, 10_000)
        event = normalize_market_event(row, origin="replay", replay_virtual_ns=0,
                                       replay_prefix_complete=True)
        engine = MicrostructureFeatureEngine(MicrostructureConfig("WINZ26", "REPLAY", tick_size=5))
        vector = engine.on_event(event)
        self.assertEqual(vector["receive_utc_ns"], event.receive_utc_ns)
        self.assertEqual(vector["as_of_receive_utc_ns"], event.receive_utc_ns)
        self.assertEqual(vector["replay_virtual_ns"], 0)
        self.assertEqual(vector["feature_clock_ns"], 0)
        self.assertEqual(vector["feature_clock_basis"], "replay_virtual_elapsed_ns")
        self.assertTrue(vector["diagnostics"]["input_is_complete"])
        self.assertIn("feed completeness remains separate",vector["diagnostics"]["input_completeness_reason"])

    def test_queue_imbalance_spread_dynamics_and_volatility_scaling_are_exposed(self):
        rows=[self.snapshot(1,0),self.snapshot(2,50,ask=110),
              self.trade(3,100,105,1),self.trade(4,200,110,1)]
        _,vectors=self.vectors(rows)
        self.assertAlmostEqual(vectors[0]["features"]["queue_imbalance_l1"]["value"],1/3)
        self.assertEqual(vectors[1]["features"]["spread_change_snapshot"]["value"],5)
        self.assertIn("volatility_scaled_return_100ms",vectors[-1]["features"])
        self.assertEqual(vectors[-1]["features"]["volatility_scaled_return_100ms"]["unit"],"ratio")

    def test_missing_price_return_does_not_crash_volatility_scaling(self):
        rows = [self.trade(1, 0, 100, 1), self.trade(2, 50, 101, 1),
                self.raw(3, 100, "tick", bid=None, ask=None)]
        _, vectors = self.vectors(rows)
        feature = vectors[-1]["features"]["volatility_scaled_return_100ms"]
        self.assertIsNone(feature["value"])
        self.assertFalse(feature["valid"])
        self.assertEqual(MicrostructureFeatureEngine._ratio(2.0, 4.0), 0.5)

    def test_explicit_trade_delta_vwap_profile_and_identical_signature(self):
        trade1=self.trade(1,0,100,2,"buy")
        trade2=self.trade(2,10,100,2,"buy")
        trade3=self.trade(3,20,101,1,"sell")
        engine,vectors=self.vectors([trade1,trade2,trade3])
        f=vectors[-1]["features"]
        self.assertEqual(engine.session_trade_count,3)
        self.assertEqual(f["volume_delta_session"]["value"],3.0)
        self.assertEqual(f["cumulative_volume_delta_session"]["value"],3.0)
        self.assertEqual(f["session_vwap"]["value"],(200+200+101)/5)
        profile=f["volume_profile_session"]["value"]["levels"]
        self.assertEqual({x["price"]:x["volume"] for x in profile},{"101":1.0,"100":4.0})
        self.assertEqual(f["aggressor_run_length"]["value"],1)

    def test_time_window_is_invalid_before_full_observed_coverage(self):
        cfg=MicrostructureConfig("WINZ26","LIVE",tick_size=5,time_windows_ms=(100,),
            event_windows=(2,),volume_windows=(5,),warmup_observations=2)
        _,vectors=self.vectors([self.trade(1,0,100,2),self.trade(2,50,101,2)],config=cfg)
        self.assertFalse(vectors[-1]["windows"]["time"]["100ms"]["valid"])
        self.assertEqual(vectors[-1]["features"]["trade_intensity_100ms"]["reason"],"warmup_or_incomplete_window")
        _,vectors=self.vectors([self.trade(1,0,100,2),self.trade(2,100,101,2)],config=cfg)
        self.assertTrue(vectors[-1]["windows"]["time"]["100ms"]["valid"])
        self.assertEqual(vectors[-1]["features"]["trade_intensity_100ms"]["value"],20.0)

    def test_window_feature_metadata_and_acceleration_are_present(self):
        rows=[self.trade(i, i*100, 100+i, 1, "buy" if i%2 else "sell") for i in range(1,15)]
        _,vectors=self.vectors(rows)
        f=vectors[-1]["features"]
        self.assertEqual(f["trade_intensity_100ms"]["unit"],"trades/s")
        self.assertEqual(f["price_velocity_100ms"]["unit"],"price/s")
        self.assertIn("price_acceleration_100ms",f)
        self.assertIn("short_term_reversal_100ms",f)
        self.assertIn("volume_delta_events_2",f)
        self.assertIn("volume_delta_volume_5",f)
        self.assertIn("formula",f["price_acceleration_100ms"])

    def test_same_prefix_is_deterministic_between_live_and_replay(self):
        rows=[self.snapshot(1,0),self.trade(2,50,100,2),self.snapshot(3,100,bid_size=11),self.trade(4,150,101,3,"sell")]
        live_engine,live_vectors=self.vectors(rows,"LIVE")
        replay_engine,replay_vectors=self.vectors(rows,"REPLAY")
        self.assertEqual(live_vectors[-1]["features"],replay_vectors[-1]["features"])
        self.assertEqual(live_vectors[-1]["windows"],replay_vectors[-1]["windows"])
        self.assertEqual(live_vectors[-1]["quality"]["future_events_used"],0)
        self.assertEqual(replay_vectors[-1]["quality"]["future_events_used"],0)
        self.assertEqual(replay_vectors[-1]["quality"]["cursor_prefix_only"],True)
        self.assertNotEqual(live_engine.config_hash,replay_engine.config_hash)

    def test_past_feature_vector_is_unchanged_by_future_suffix(self):
        rows=[self.trade(1,0,100,2),self.trade(2,100,101,3,"sell"),
              self.trade(3,200,105,90,"buy"),self.trade(4,300,95,120,"sell")]
        _,full=self.vectors(rows)
        _,prefix=self.vectors(rows[:2])
        self.assertEqual(full[1]["features"],prefix[-1]["features"])
        self.assertEqual(full[1]["windows"],prefix[-1]["windows"])
        self.assertEqual(full[1]["quality"]["future_events_used"],0)

    def test_collector_session_change_resets_state_and_sequence_namespace(self):
        first=self.trade(1,0,100,5,"sell")
        next_session=self.trade(1,100,105,2,"buy")
        next_session["collector_session"]="session-b"
        _,vectors=self.vectors([first,next_session])
        last=vectors[-1]
        self.assertEqual(last["collector_session"],"session-b")
        self.assertEqual(last["diagnostics"]["session_event_count"],1)
        self.assertEqual(last["features"]["cumulative_volume_delta_session"]["value"],2)

    def test_identical_payloads_with_distinct_sequences_are_not_deduplicated(self):
        row=self.trade(1,0,100,2)
        same=copy.deepcopy(row); same["collector_seq"]=2; same["collector_received_ns"]=2_000_000
        same["bridge_received_utc_ns"]+=1_000_000
        engine,vectors=self.vectors([row,same])
        self.assertEqual(engine.session_trade_count,2)
        self.assertEqual(vectors[-1]["diagnostics"]["duplicate_identity_count"],0)

    def test_repeated_ingestion_identity_is_flagged_and_not_applied_twice(self):
        row=self.trade(1,0,100,2)
        engine,vectors=self.vectors([row,row])
        self.assertEqual(engine.session_trade_count,1)
        self.assertTrue(vectors[-1]["diagnostics"]["last_input_was_duplicate_identity"])
        self.assertEqual(vectors[-1]["diagnostics"]["duplicate_identity_count"],1)

    def test_disconnect_and_large_gap_invalidate_temporal_and_session_features(self):
        rows=[self.trade(1,0,100,2),self.raw(2,50,"collector_status",bridge_connected=False),
              self.raw(3,100,"collector_status",bridge_connected=True),self.trade(4,150,101,2)]
        _,vectors=self.vectors(rows)
        f=vectors[-1]["features"]
        self.assertFalse(f["cumulative_volume_delta_session"]["valid"])
        self.assertEqual(vectors[-1]["diagnostics"]["disconnect_events"],1)
        self.assertEqual(vectors[-1]["quality"]["status"],"observed")
        self.assertFalse(vectors[-1]["features"]["cumulative_volume_delta_session"]["valid"])

    def test_clean_window_recovers_after_gap_while_session_quality_stays_incomplete(self):
        rows=[self.trade(1,0,100,2),
              self.raw(2,3000,"collector_status",bridge_connected=False),
              self.raw(3,3050,"collector_status",bridge_connected=True),
              self.trade(4,3150,101,2), self.trade(5,3250,102,2)]
        _,vectors=self.vectors(rows)
        recovered=vectors[-1]
        self.assertEqual(recovered["quality"]["status"],"observed")
        self.assertFalse(recovered["features"]["cumulative_volume_delta_session"]["valid"])
        self.assertGreaterEqual(recovered["diagnostics"]["disconnect_events"],1)

    def test_source_clock_not_used_and_missing_receive_time_invalidates_windows(self):
        row=self.trade(1,0,100,2); row.pop("bridge_received_utc_ns")
        _,vectors=self.vectors([row])
        f=vectors[-1]["features"]
        self.assertEqual(vectors[-1]["source_time_msc_raw"],row["source_time_msc"])
        self.assertFalse(f["source_clock_features"]["valid"])
        self.assertFalse(vectors[-1]["windows"]["time"]["100ms"]["valid"])

    def test_engine_rejects_symbol_and_mode_contamination(self):
        engine=MicrostructureFeatureEngine(MicrostructureConfig("WINZ26","LIVE"))
        with self.assertRaisesRegex(ValueError,"symbol_mismatch"):
            engine.on_event(normalize_market_event({**self.trade(1,0,100,1),"symbol":"WDOZ26"},origin="live"))
        with self.assertRaisesRegex(ValueError,"mode_origin_mismatch"):
            engine.on_event(normalize_market_event(self.trade(1,0,100,1),origin="replay"))

    def test_causal_normalizer_uses_only_prior_values(self):
        normalizer=CausalNormalizer(capacity=10,warmup=2,alpha=.5)
        first=normalizer.observe(10)
        second=normalizer.observe(12)
        third=normalizer.observe(100)
        self.assertFalse(first["valid"])
        self.assertFalse(second["valid"])
        self.assertTrue(third["valid"])
        self.assertAlmostEqual(third["zscore"],89.0)
        self.assertAlmostEqual(third["causal_percentile"],1.0)
        self.assertAlmostEqual(third["ewma_prior"],11.0)

    def test_causal_percentile_uses_right_insertion_for_equal_prior_values(self):
        normalizer=CausalNormalizer(capacity=10,warmup=4)
        for value in (1.0,2.0,2.0,4.0): normalizer.observe(value)
        equal=normalizer.observe(2.0)
        self.assertAlmostEqual(equal["causal_percentile"],0.75)

    def test_normalizer_refreshes_its_reference_from_prior_prefix_only(self):
        normalizer=CausalNormalizer(capacity=10,warmup=2,alpha=.5,refresh_every=3)
        for value in (1,2,3,4,5):
            result=normalizer.observe(value)
        current=normalizer.observe(100)
        self.assertEqual(current["rolling_mean_prior"],3.0)
        self.assertEqual(current["reference_n"],5)
        self.assertEqual(current["reference_age_events"],0)
        next_value=normalizer.observe(101)
        self.assertEqual(next_value["reference_age_events"],1)

    def test_collector_sequence_regression_degrades_quality(self):
        rows=[self.trade(2,100,100,1),self.trade(1,150,101,1)]
        _,vectors=self.vectors(rows)
        self.assertGreater(vectors[-1]["diagnostics"]["invalid_sequence_order_count"],0)
        self.assertEqual(vectors[-1]["quality"]["status"],"degraded")

    def test_incremental_event_and_volume_windows_match_bounded_reference(self):
        config=MicrostructureConfig("WINZ26","LIVE",tick_size=5,time_windows_ms=(100,1000),
            event_windows=(2,5),volume_windows=(5,10),warmup_observations=2)
        engine=MicrostructureFeatureEngine(config)
        rows=[self.trade(i,i*100,100+(i%3)*5,(i%4)+1,"buy" if i%2 else "sell")
              for i in range(1,31)]
        for row in rows:
            vector=engine.on_event(normalize_market_event(row,origin="live"))
            observations=list(engine.observation_rows)
            for count in config.event_windows:
                selected=observations[-count:]
                actual=vector["windows"]["events"][str(count)]
                self.assertEqual(actual["observed_events"],len(selected))
                self.assertEqual(actual["valid"],len(selected)==count)
                if len(selected)==count:
                    buy=sum(x["buy"] for x in selected); sell=sum(x["sell"] for x in selected)
                    self.assertAlmostEqual(actual["features"]["volume_delta"],buy-sell)
                    self.assertAlmostEqual(actual["features"]["trade_intensity_per_event"],
                                           sum(x["trade"] for x in selected)/count)
            trade_rows=list(engine.trade_rows)
            for target in config.volume_windows:
                selected=[]; volume=0.0
                for trade in reversed(trade_rows):
                    selected.append(trade); volume+=trade["volume"]
                    if volume>=target: break
                actual=vector["windows"]["volume"][format(target,"g")]
                self.assertAlmostEqual(actual["observed_volume"],volume)
                self.assertEqual(actual["observed_trades"],len(selected))
                self.assertEqual(actual["valid"],volume>=target)
                if volume>=target:
                    self.assertAlmostEqual(actual["features"]["volume_delta"],
                                           sum(x["signed"] for x in selected))

    def test_causal_normalizer_instances_are_reused_between_events(self):
        engine=MicrostructureFeatureEngine(MicrostructureConfig("WINZ26","LIVE",tick_size=5))
        first=engine.on_event(normalize_market_event(self.trade(1,100,100,2),origin="live"))
        identities={name:id(value) for name,value in engine.normalizers.items()}
        for seq in range(2,6):
            engine.on_event(normalize_market_event(self.trade(seq,seq*100,100+seq*5,seq),origin="live"))
        self.assertEqual(identities,{name:id(value) for name,value in engine.normalizers.items()})
        self.assertEqual(first["quality"]["future_events_used"],0)


if __name__ == "__main__":
    unittest.main()
