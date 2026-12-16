from __future__ import annotations

import unittest

from auditor.quant_intelligence import (
    CausalStatisticsEngine, InstitutionalFlowEngine, LogisticRegressionBaseline,
    PlattCalibrator, QuantitativeIntelligenceEngine, ablation_importance, feature_selection_stability,
    mutual_information_discrete, permutation_importance, probability_metrics,
    parameter_sensitivity, purged_walk_forward_splits,
)


class QuantIntelligenceTests(unittest.TestCase):
    def vector(self, seq, *, mode="LIVE", symbol="WINZ26", session="s1", stamp=None,
               quality="observed", gap=0, flow=0.2, ret=0.001, vol=0.01):
        stamp = stamp if stamp is not None else 1_800_000_000_000_000_000 + seq*1_000_000_000
        vals = {
            "signed_trade_imbalance_1000ms": flow, "book_imbalance_l1": 0.1,
            "ofi_bbo_snapshot": 1.0, "absorption_proxy": 0.2,
            "liquidity_persistence_levels": 5.0, "liquidity_replenishment_proxy": 2.0,
            "liquidity_withdrawal_proxy": 1.0, "realized_volatility_1000ms": vol,
            "price_return_5000ms": ret, "short_term_reversal_1000ms": 0.0,
            "volume_intensity_1000ms": 3.0,
        }
        return {"symbol": symbol, "collector_session": session, "mode": mode,
            "collector_sequence": seq, "receive_utc_ns": stamp, "as_of_receive_utc_ns": stamp,
            "timeline_basis": "local_receive_UTC; not exchange/source time",
            "quality": {"status": quality}, "diagnostics": {"connected_state": True,
                "observed_gaps_over_threshold": gap, "missing_receive_timestamp_count": 0,
                "receive_clock_regressions": 0, "invalid_sequence_order_count": 0},
            "features": {name: {"value": value, "valid": True} for name, value in vals.items()}}

    def trade(self, volume=1, direction="buy"):
        return {"event_type":"tick", "flags":["last", "volume", direction],
                "aggressor_direction":direction, "volume_real":volume, "last":100}

    def test_probabilities_remain_unavailable_and_scores_are_not_signals(self):
        engine = QuantitativeIntelligenceEngine(warmup=3)
        result = engine.observe(self.vector(1), self.trade(), input_complete=True)
        self.assertFalse(result["signals"])
        self.assertFalse(result["orders"])
        self.assertEqual(result["probabilities"]["status"], "unavailable")
        self.assertIsNone(result["heuristic_scores"]["model_confidence"]["value"])

    def test_adaptive_trade_outlier_uses_past_only_baseline_and_no_identity_claim(self):
        flow = InstitutionalFlowEngine(history_size=100, warmup=3)
        for seq, size in enumerate((2, 2, 2, 3, 2, 100), 1):
            v = self.vector(seq)
            v["receive_utc_ns"] += 3600*1_000_000_000
            result = flow.observe(v, self.trade(size))
        large = result["institutional_flow"]["large_trade"]
        self.assertTrue(large["outlier_at_or_above_empirical_p99"])
        self.assertFalse(large["identity_inferred"])
        self.assertEqual(result["institutional_flow"]["adaptive_conditioning"]["basis"],
                         "local receive time only; not exchange session time")

    def test_quality_gap_invalidates_scores(self):
        result = QuantitativeIntelligenceEngine(warmup=3).observe(
            self.vector(1, gap=1), self.trade(), input_complete=True)
        self.assertEqual(result["data_quality"]["status"], "degraded")
        self.assertFalse(result["heuristic_scores"]["buy_pressure"]["valid"])
        self.assertIsNone(result["heuristic_scores"]["buy_pressure"]["value"])
        self.assertEqual(result["regime"]["label"], "insufficient_data")

    def test_stale_disconnected_and_missing_time_invalidate_dependent_scores(self):
        engine=QuantitativeIntelligenceEngine(warmup=3)
        stale=self.vector(1)
        stale_result=engine.observe(stale,self.trade(),now_ns=stale["receive_utc_ns"]+10_000_000_000,input_complete=True)
        self.assertIn("input_stale",stale_result["data_quality"]["invalid_reasons"])
        self.assertFalse(stale_result["heuristic_scores"]["trend"]["valid"])
        disconnected=self.vector(2)
        disconnected["diagnostics"]["connected_state"]=False
        down=QuantitativeIntelligenceEngine(warmup=3).observe(disconnected,self.trade(),input_complete=True)
        self.assertIn("feed_disconnected",down["data_quality"]["invalid_reasons"])
        no_clock=self.vector(3)
        no_clock["diagnostics"]["missing_receive_timestamp_count"]=1
        missing=QuantitativeIntelligenceEngine(warmup=3).observe(no_clock,self.trade(),input_complete=True)
        self.assertIn("receive_timestamp_missing",missing["data_quality"]["invalid_reasons"])
        future=self.vector(4)
        future_result=QuantitativeIntelligenceEngine(warmup=3).observe(future,self.trade(),now_ns=future["receive_utc_ns"]-2_000_000_000,input_complete=True)
        self.assertIn("receive_timestamp_in_future",future_result["data_quality"]["invalid_reasons"])

    def test_live_replay_and_session_context_are_isolated(self):
        flow = InstitutionalFlowEngine(history_size=100, warmup=3)
        for seq in range(1, 8):
            flow.observe(self.vector(seq, mode="LIVE"), self.trade(2))
        replay = flow.observe(self.vector(1, mode="REPLAY"), self.trade(200))
        self.assertIsNone(replay["institutional_flow"]["large_trade"]["empirical_percentile_vs_past"])

    def test_duplicate_or_regressing_sequence_is_rejected_without_update(self):
        engine = QuantitativeIntelligenceEngine(warmup=3)
        engine.observe(self.vector(2), self.trade(), input_complete=True)
        rejected = engine.observe(self.vector(2), self.trade(500), input_complete=True)
        self.assertEqual(rejected["data_quality"]["invalid_reasons"], ["collector_sequence_not_increasing"])
        self.assertEqual(rejected["future_events_used"], 0)

    def test_causal_statistics_and_prefix_determinism(self):
        rows = [self.vector(i, flow=i/10, ret=i/10000, vol=i/100000) for i in range(1, 8)]
        a = CausalStatisticsEngine(history_size=50, warmup=3)
        prefix_result = None
        for row in rows[:5]: prefix_result = a.observe(row)
        b = CausalStatisticsEngine(history_size=50, warmup=3)
        for row in rows[:5]: got = b.observe(row)
        self.assertEqual(prefix_result, got)
        self.assertFalse(got["uses_future"])

    def test_purged_walk_forward_removes_overlapping_labels_and_keeps_order(self):
        rows=[{"feature_time_ns":i*10,"label_start_ns":i*10,"label_end_ns":i*10+8} for i in range(30)]
        folds=purged_walk_forward_splits(rows,n_splits=3,embargo_ns=2)
        self.assertEqual(len(folds),3)
        for fold in folds:
            test_start=min(rows[i]["label_start_ns"] for i in fold["test_indices"])
            self.assertTrue(all(rows[i]["label_end_ns"]+2 < test_start for i in fold["train_indices"]))
        with self.assertRaisesRegex(ValueError,"chronological"):
            purged_walk_forward_splits(list(reversed(rows)),n_splits=3)

    def test_probability_metrics_and_calibration_are_split_gated(self):
        metrics=probability_metrics([0.1,0.9,0.2,0.8],[0,1,0,1])
        self.assertAlmostEqual(metrics["brier_score"],0.025)
        self.assertEqual(metrics["precision"],1)
        calibrator=PlattCalibrator()
        with self.assertRaisesRegex(ValueError,"validation"):
            calibrator.fit([0.2,0.8,0.3,0.7],[0,1,0,1],metadata={"partition":"test","time_ordered":True})
        fitted=calibrator.fit([0.2,0.8,0.3,0.7],[0,1,0,1],metadata={"partition":"validation","time_ordered":True})
        self.assertFalse(fitted["oos_validated"])
        self.assertTrue(calibrator.transform(0.8)["valid"])

    def test_logistic_baseline_refuses_incomplete_data_and_only_marks_synthetic_engineering(self):
        rows=[{"x":float(i)} for i in range(8)]; labels=[0,0,0,0,1,1,1,1]
        model=LogisticRegressionBaseline(epochs=100)
        meta={"partition":"train","time_ordered":True,"label_overlap_checked":True,"source_quality":"degraded"}
        with self.assertRaisesRegex(ValueError,"incomplete"):
            model.fit(rows,labels,metadata=meta)
        result=model.fit(rows,labels,metadata={**meta,"synthetic":True})
        self.assertEqual(result["status"],"synthetic_engineering_only")
        self.assertFalse(model.predict_probability({"x":7})["oos_validated"])

    def test_feature_selection_only_accepts_training_partition_and_stability_is_descriptive(self):
        self.assertGreater(mutual_information_discrete([0,0,1,1],[0,0,1,1],partition="train"),0)
        with self.assertRaisesRegex(ValueError,"training_partition"):
            mutual_information_discrete([0,1],[0,1],partition="test")
        rows=[{"x":0.0},{"x":1.0},{"x":0.0},{"x":1.0}]
        predictor=lambda row: row["x"]
        metric=lambda probs, labels: sum((p-y)**2 for p,y in zip(probs,labels))/len(labels)
        importance=permutation_importance(rows,[0,1,0,1],"x",predictor,metric,seed=1,partition="train",higher_is_better=False)
        self.assertGreater(importance["importance"],0)
        with self.assertRaisesRegex(ValueError,"training_partition"):
            permutation_importance(rows,[0,1,0,1],"x",predictor,metric,partition="test")
        ablated=ablation_importance(rows,[0,1,0,1],"x",predictor,metric,partition="train",higher_is_better=False)
        self.assertGreater(ablated["importance"],0)
        stability=feature_selection_stability({"s1":{"x":0.2},"s2":{"x":0.3}},partition="train")
        self.assertTrue(stability["valid"])
        self.assertEqual(stability["features"]["x"]["status"],"descriptive_only")
        sensitivity=parameter_sensitivity({"window":1},{"window":[1,2]},lambda p:float(p["window"]),partition="train")
        self.assertFalse(sensitivity["winner_selected"])
        with self.assertRaisesRegex(ValueError,"training_partition"):
            parameter_sensitivity({"window":1},{"window":[2]},lambda p:float(p["window"]),partition="test")

    def test_broker_flow_contract_leaves_missing_identifiers_unavailable(self):
        from auditor.quant_intelligence import ParticipantFlowRecord
        record=ParticipantFlowRecord(source="unspecified",symbol="WINZ26")
        status=record.availability()
        self.assertEqual(status["buyer_broker_id"],"unavailable")
        self.assertEqual(status["order_id"],"unavailable")


if __name__ == "__main__":
    unittest.main()
