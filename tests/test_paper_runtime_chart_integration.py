from __future__ import annotations

import csv
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from auditor import paper_runtime
from auditor.strategy_profile import save_strategy_profile


class _Micro:
    def __init__(self): self.seen = 0
    def on_event(self, event):
        self.seen += 1
        return {"symbol": event.symbol, "mode": "LIVE", "event_id": event.event_id,
            "collector_sequence": event.collector_sequence, "receive_utc_ns": event.receive_utc_ns,
            "source_time_msc_raw": event.source_time_msc,
            "quality": {"status": "observed", "market_feed_completeness": "unvalidated"},
            "features": {"book_imbalance_l1": {"valid": True, "value": 0.2}}}


class _Intelligence:
    def observe(self, *args, **kwargs): return {"status": "observed"}


class _Strategy:
    def evaluate(self, vector, intelligence, *, now_ns=None):
        return {"status": "BUY", "quality_blockers": [], "signals": [{
            "state": "BUY", "strategy_id": "buy_flow_continuation", "signal_id": "c"*24,
            "reference_price_observed": 130000, "reason": "test_signal",
            "heuristic_score": 100, "horizon_seconds": 2}]}


class _Paper:
    def __init__(self): self.process_calls = 0
    def process(self, *args, **kwargs): self.process_calls += 1
    def save(self): pass


class PaperRuntimeChartIntegrationTests(unittest.TestCase):
    def test_site_profile_is_loaded_and_refreshed_by_existing_paper_engine(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); profile=root/"strategy_profiles.json"
            save_strategy_profile(profile,"WINZ26",{"flow_threshold":0.31,"max_spread_relative":0.0003})
            with patch.object(paper_runtime,"STATE",root/"state"), patch.object(paper_runtime,"STRATEGY_PROFILES",profile):
                runtime=paper_runtime.PaperRuntime()
                micro,intelligence,strategy,paper=runtime._engine("WINZ26")
                self.assertEqual(strategy.config.flow_threshold,0.31)
                self.assertEqual(strategy.config.max_spread_relative,0.0003)
                save_strategy_profile(profile,"WINZ26",{"flow_threshold":0.41,"max_spread_relative":0.0003})
                runtime._refresh_strategy_profiles()
                updated=runtime.engines["WINZ26"]
                self.assertEqual(updated[2].config.flow_threshold,0.41)
                self.assertIs(updated[0],micro)
                self.assertIs(updated[1],intelligence)
                self.assertIs(updated[3],paper)

    def test_unvalidated_feed_displays_block_and_never_passes_buy_to_paper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, state, common = root/"data", root/"state", root/"common"
            day = datetime.now(timezone.utc).date().isoformat()
            row = {"symbol": "WINZ26", "event_type": "tick", "collector_seq": 7,
                "source_time_msc": 1_800_000_000_000,
                "bridge_received_utc_ns": 1_800_000_000_000_000_000, "last": 130000}
            path = data/f"event_type=tick/asset=WINZ26/date={day}/events.jsonl"
            now = datetime.now(timezone.utc).isoformat()
            quality = {"status":"collecting", "generated_at_utc":now,
                "market_feed_completeness":"unvalidated",
                "collector":{"terminal_connected":True,"heartbeat_fresh":True,
                    "bridge_send_errors":0,"discarded_events":0}}
            qpath = root/"quality.json"
            qpath.write_text(json.dumps(quality))
            with patch.object(paper_runtime,"DATA",data), patch.object(paper_runtime,"STATE",state), \
                 patch.object(paper_runtime,"QUALITY",qpath):
                runtime = paper_runtime.PaperRuntime()
                runtime.tail.startup_baseline = False
                runtime.chart_common_files = common
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps(row)+"\n")
                micro, intel, strategy, paper = _Micro(), _Intelligence(), _Strategy(), _Paper()
                runtime._engine = lambda symbol: (micro,intel,strategy,paper)
                runtime.step()
            chart = common/"QSEChartLive_WINZ26.csv"
            self.assertTrue(chart.is_file())
            with chart.open(newline="", encoding="ascii") as stream:
                fields = next(csv.reader(stream, delimiter=";"))
            self.assertEqual(fields[0], "#QSE_CHART_LIVE_V2")
            self.assertEqual(fields[4], "INVALID")
            self.assertIn("feed_quality_or_independent_completeness_unvalidated", fields[7])
            self.assertEqual(fields[12], "0")
            self.assertEqual(paper.process_calls, 0)
            self.assertEqual(micro.seen, 1)


if __name__ == "__main__":
    unittest.main()
