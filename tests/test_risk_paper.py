from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from datetime import datetime, timezone, timedelta

from auditor.risk_paper import PaperTradingEngine, RiskConfig, RiskManager
from engine_interfaces import normalize_market_event
from auditor import paper_runtime
from auditor.market_replay_engine import MarketReplayEngine
from auditor.strategy_engine import StrategyConfig, StrategyEngine


BASE_NS = 1_800_000_000_000_000_000


def event(seq: int, kind: str, *, bid: float = 100, ask: float = 101, receive_ns: int | None = None):
    levels = ([{"type": 2, "price": bid, "volume": 20}, {"type": 1, "price": ask, "volume": 20}]
              if kind == "book_snapshot" else [])
    return normalize_market_event({"symbol": "WINZ26", "event_type": kind,
        "collector_session": "synthetic-paper", "collector_seq": seq,
        "bridge_received_utc_ns": receive_ns if receive_ns is not None else BASE_NS+seq*1_000_000,
        "bid": bid, "ask": ask, "levels": levels}, event_type=kind,
        event_id=f"synthetic-{seq}", origin="live")


def valid_quality():
    return {"status": "collecting", "snapshot_stale": False,
        "market_feed_completeness": "validated",
        "collector": {"terminal_connected": True, "heartbeat_fresh": True,
            "bridge_send_errors": 0, "discarded_events": 0}}


def signal():
    return {"state": "BUY", "strategy_id": "synthetic_flow", "signal_id": "s-1",
        "validated": False, "orders_enabled": False, "calibrated_probability": None}


class RiskPaperTests(unittest.TestCase):
    def manager(self, **changes):
        values = dict(max_contracts=1, max_loss_per_trade_points=20,
            max_daily_loss_points=50, max_daily_drawdown_points=50,
            max_consecutive_losses=3, max_trades_per_day=20,
            max_spread_relative=0.02, stale_after_ns=2_000_000_000,
            cooldown_ns=0, require_independent_feed_validation=True)
        values.update(changes)
        return RiskManager(RiskConfig(**values))

    def test_paper_partition_date_matches_bridge_utc_across_brt_midnight(self):
        from auditor.paper_runtime import utc_partition_date
        local_before_brt_midnight = datetime(2026, 12, 11, 23, 59, tzinfo=timezone(timedelta(hours=-3)))
        self.assertEqual(local_before_brt_midnight.date().isoformat(), "2026-12-11")
        self.assertEqual(utc_partition_date(local_before_brt_midnight), "2026-12-12")
        with self.assertRaisesRegex(ValueError, "timezone_aware"):
            utc_partition_date(datetime(2026, 12, 12, 0, 30))

    def test_risk_rejects_unvalidated_feed_and_kill_switch(self):
        event_now = event(1, "tick")
        manager = self.manager()
        rejected = manager.check_entry(signal=signal(), event=event_now,
            quality={**valid_quality(), "market_feed_completeness": "unvalidated"},
            now_ns=event_now.receive_utc_ns, estimated_loss_points=2)
        self.assertIn("market_feed_completeness_unvalidated", rejected)
        killed = self.manager(kill_switch=True).check_entry(signal=signal(), event=event_now,
            quality=valid_quality(), now_ns=event_now.receive_utc_ns, estimated_loss_points=2)
        self.assertIn("kill_switch_active", killed)

    def test_risk_rejects_excess_trade_risk_and_stale_data(self):
        evt = event(1, "tick")
        reasons = self.manager(max_loss_per_trade_points=4).check_entry(signal=signal(), event=evt,
            quality=valid_quality(), now_ns=evt.receive_utc_ns, estimated_loss_points=5)
        self.assertIn("per_trade_loss_limit", reasons)
        reasons = self.manager().check_entry(signal=signal(), event=evt,
            quality=valid_quality(), now_ns=evt.receive_utc_ns+3_000_000_000, estimated_loss_points=2)
        self.assertIn("market_event_missing_future_or_stale", reasons)

    def test_configured_margin_blocks_paper_entry_below_required_capital(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager=self.manager(initial_capital_brl=100,margin_per_contract_brl=155)
            engine=PaperTradingEngine(symbol="WINZ26",state_path=Path(tmp)/"state.json",risk=manager)
            result=engine.process(event(1,"tick"),signal(),valid_quality(),now_ns=BASE_NS+1_000_000)
            self.assertEqual(result["open_position_count"],0)
            self.assertIn("insufficient_configured_margin",result["rejection_reasons"])

    def test_paper_is_observation_only_when_quality_is_unvalidated(self):
        with tempfile.TemporaryDirectory() as tmp:
            engine = PaperTradingEngine(symbol="WINZ26", state_path=Path(tmp)/"state.json", risk=self.manager())
            result = engine.process(event(1,"tick"), signal(),
                {**valid_quality(), "market_feed_completeness":"unvalidated"}, now_ns=BASE_NS+1_000_000)
            self.assertEqual(result["open_position_count"], 0)
            self.assertFalse(result["orders_enabled"])
            self.assertIn("market_feed_completeness_unvalidated", result["rejection_reasons"])

    def test_paper_open_and_close_use_later_books_and_recover_atomically(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"state.json"
            manager=self.manager()
            engine=PaperTradingEngine(symbol="WINZ26",state_path=path,risk=manager,
                max_slippage_ticks=0,stop_ticks=2,target_ticks=3,latency_ms=0)
            engine.process(event(1,"tick"),signal(),valid_quality(),now_ns=BASE_NS+1_000_000)
            entered=engine.process(event(2,"book_snapshot",bid=100,ask=101),None,
                valid_quality(),now_ns=BASE_NS+2_000_000)
            self.assertEqual(entered["open_position_count"],1)
            # A later observed bid crosses the target; execution waits for another book.
            engine.process(event(3,"book_snapshot",bid=107,ask=108),None,
                valid_quality(),now_ns=BASE_NS+3_000_000)
            closed=engine.process(event(4,"book_snapshot",bid=108,ask=109),None,
                valid_quality(),now_ns=BASE_NS+4_000_000)
            self.assertEqual(closed["open_position_count"],0)
            self.assertEqual(len(closed["trades"]),1)
            self.assertFalse(closed["orders_enabled"])
            self.assertEqual(closed["trades"][0]["exit_reason"],"target_observed")
            recovered=PaperTradingEngine(symbol="WINZ26",state_path=path,risk=manager).snapshot()
            self.assertEqual(recovered["trades"],closed["trades"])
            self.assertEqual(recovered["last_event_key"],closed["last_event_key"])
            self.assertEqual(path.stat().st_mode & 0o777,0o600)
            self.assertEqual(json.loads(path.read_text())["mode"],"PAPER")

    def test_paper_replay_executes_only_on_later_observed_books_and_recovers(self):
        """Market Replay events traverse Paper risk, fills, exits and recovery."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "data"
            private = root / "private"
            base_ns = 1_800_000_000_000_000_000
            day = time.strftime("%Y-%m-%d", time.gmtime(base_ns / 1e9))
            session = "synthetic-replay-paper"
            def row(seq, kind, ms, bid, ask):
                return {"symbol":"WINZ26", "event_type":kind,
                    "collector_session":session, "collector_seq":seq,
                    "bridge_received_utc_ns":base_ns+ms*1_000_000,
                    "bid":bid, "ask":ask,
                    "last":(bid+ask)/2, "flags":["last", "volume", "buy"],
                    "volume_real":1,
                    "levels":[{"type":2,"price":bid,"volume":20},
                              {"type":1,"price":ask,"volume":20}] if kind == "book_snapshot" else []}
            tick_path = data / f"event_type=tick/asset=WINZ26/date={day}/events.jsonl"
            book_path = data / f"event_type=book_snapshot/asset=WINZ26/date={day}/events.jsonl"
            tick_path.parent.mkdir(parents=True)
            book_path.parent.mkdir(parents=True)
            tick_path.write_text(json.dumps(row(1,"tick",1,100,101))+"\n")
            book_path.write_text("".join(json.dumps(item)+"\n" for item in (
                row(2,"book_snapshot",2,100,101), row(3,"book_snapshot",3,107,108),
                row(4,"book_snapshot",4,108,109))))
            replay = MarketReplayEngine(data, private)
            info = replay.prepare("WINZ26", base_ns, base_ns+10_000_000)
            self.assertEqual(info["event_count"], 4)
            events = list(replay.iter_events_through(info["run_id"], 3, max_events=4))
            self.assertTrue(all(item.origin == "replay" for item in events))
            self.assertTrue(all(item.replay_prefix_complete for item in events))
            path = root / "replay-paper.json"
            engine = PaperTradingEngine(symbol="WINZ26", state_path=path,
                risk=self.manager(), max_slippage_ticks=0, stop_ticks=2,
                target_ticks=3, latency_ms=0)
            # A reproducible synthetic FeatureVector makes the existing strategy
            # engine emit the signal; this does not claim the captured feed is valid.
            values = {"midprice":100.5, "spread_relative":0.0001,
                "book_depth_bid":50.0, "book_depth_ask":45.0,
                "realized_volatility_1000ms":0.0002, "book_imbalance_l1":0.65,
                "signed_trade_imbalance_1000ms":0.8, "price_return_1000ms":0.001,
                "price_return_5000ms":0.002, "volatility_scaled_return_5000ms":0.8,
                "microprice_deviation_ticks":0.5, "absorption_proxy":0.0,
                "volume_intensity_1000ms":3.0, "short_term_reversal_1000ms":0.0}
            vector = {"mode":"REPLAY", "symbol":"WINZ26", "event_id":events[0].event_id,
                "collector_sequence":events[0].collector_sequence,
                "receive_utc_ns":events[0].receive_utc_ns,
                "replay_virtual_ns":events[0].replay_virtual_ns,
                "quality":{"status":"observed","market_feed_completeness":"validated"},
                "diagnostics":{"input_is_complete":True,"connected_state":True,
                    "observed_gaps_over_threshold":0,"invalid_sequence_order_count":0,
                    "receive_clock_regressions":0,"session_event_count":50},
                "features":{key:{"value":value,"valid":True} for key,value in values.items()}}
            response = StrategyEngine(StrategyConfig(max_realized_volatility=1.0)).evaluate(
                vector, now_ns=events[0].replay_virtual_ns)
            generated_signal = next(item for item in response["signals"]
                if item["strategy_id"] == "buy_flow_continuation")
            self.assertEqual(generated_signal["state"], "BUY")
            self.assertIsNone(generated_signal["calibrated_probability"])
            engine.process(events[0], generated_signal, valid_quality(), now_ns=events[0].receive_utc_ns)
            opened = engine.process(events[1], None, valid_quality(), now_ns=events[1].receive_utc_ns)
            self.assertEqual(opened["open_position_count"], 1)
            engine.process(events[2], None, valid_quality(), now_ns=events[2].receive_utc_ns)
            closed = engine.process(events[3], None, valid_quality(), now_ns=events[3].receive_utc_ns)
            self.assertEqual(closed["open_position_count"], 0)
            self.assertEqual(len(closed["trades"]), 1)
            self.assertFalse(closed["orders_enabled"])
            recovered = PaperTradingEngine(symbol="WINZ26", state_path=path,
                risk=self.manager()).snapshot()
            self.assertEqual(recovered["trades"], closed["trades"])

    def test_paper_replay_without_virtual_clock_is_rejected(self):
        replay_event = replace(event(1, "tick"), origin="replay")
        reasons = self.manager().check_entry(signal=signal(), event=replay_event,
            quality=valid_quality(), now_ns=replay_event.receive_utc_ns,
            estimated_loss_points=2)
        self.assertIn("paper_requires_live_or_virtual_replay_event", reasons)

    def test_paper_respects_configured_latency_before_later_book_fill(self):
        with tempfile.TemporaryDirectory() as tmp:
            engine=PaperTradingEngine(symbol="WINZ26",state_path=Path(tmp)/"state.json",
                risk=self.manager(),max_slippage_ticks=0,latency_ms=100)
            engine.process(event(1,"tick",receive_ns=BASE_NS),signal(),valid_quality(),now_ns=BASE_NS)
            early=engine.process(event(2,"book_snapshot",receive_ns=BASE_NS+50_000_000),None,
                valid_quality(),now_ns=BASE_NS+50_000_000)
            self.assertEqual(early["open_position_count"],0)
            late=engine.process(event(3,"book_snapshot",receive_ns=BASE_NS+101_000_000),None,
                valid_quality(),now_ns=BASE_NS+101_000_000)
            self.assertEqual(late["open_position_count"],1)

    def test_paper_accumulates_partial_entry_and_exit_fills(self):
        def sized_book(seq, bid, ask, bid_size, ask_size):
            return normalize_market_event({"symbol":"WINZ26","event_type":"book_snapshot",
                "collector_session":"synthetic-paper","collector_seq":seq,
                "bridge_received_utc_ns":BASE_NS+seq*1_000_000,"bid":bid,"ask":ask,
                "levels":[{"type":2,"price":bid,"volume":bid_size},
                          {"type":1,"price":ask,"volume":ask_size}]},
                event_type="book_snapshot",event_id=f"sized-{seq}",origin="live")
        with tempfile.TemporaryDirectory() as tmp:
            engine=PaperTradingEngine(symbol="WINZ26",state_path=Path(tmp)/"state.json",
                risk=self.manager(max_contracts=2),quantity=2,tick_size=5,stop_ticks=2,target_ticks=1,
                max_slippage_ticks=0,latency_ms=0)
            engine.process(event(1,"tick"),signal(),valid_quality(),now_ns=BASE_NS+1_000_000)
            first=engine.process(sized_book(2,100,101,1,1),None,valid_quality(),now_ns=BASE_NS+2_000_000)
            self.assertEqual(first["open_position_count"],1)
            self.assertEqual(first["positions"][0]["quantity"],1)
            self.assertEqual(first["pending"]["filled_quantity"],1)
            entered=engine.process(sized_book(3,100,101,1,1),None,valid_quality(),now_ns=BASE_NS+3_000_000)
            self.assertEqual(entered["positions"][0]["quantity"],2)
            engine.process(sized_book(4,106,107,1,1),None,valid_quality(),now_ns=BASE_NS+4_000_000)
            partial=engine.process(sized_book(5,106,107,1,1),None,valid_quality(),now_ns=BASE_NS+5_000_000)
            self.assertEqual(partial["positions"][0]["quantity"],1)
            self.assertEqual(partial["status"],"PAPER_EXIT_PARTIAL")
            closed=engine.process(sized_book(6,106,107,1,1),None,valid_quality(),now_ns=BASE_NS+6_000_000)
            self.assertEqual(closed["open_position_count"],0)
            self.assertEqual([trade["quantity"] for trade in closed["trades"]],[1,1])
            self.assertAlmostEqual(sum(trade["net_points"] for trade in closed["trades"]),10.0)
            self.assertTrue(all(trade["cost_model_configured"] is False for trade in closed["trades"]))

    def test_duplicate_and_regressing_events_are_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            engine=PaperTradingEngine(symbol="WINZ26",state_path=Path(tmp)/"state.json",risk=self.manager())
            e1=event(1,"tick")
            engine.process(e1,None,valid_quality())
            duplicate=engine.process(e1,None,valid_quality())
            self.assertEqual(duplicate["events_deduplicated"],1)
            result=engine.process(event(0,"tick",receive_ns=BASE_NS),None,valid_quality())
            self.assertEqual(result["status"],"BLOCKED_EVENT_ORDER")
            self.assertFalse(result["orders_enabled"])

    def test_live_runtime_starts_at_eof_and_only_processes_new_complete_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); data=root/"data"; state=root/"private"/"paper_trading"
            path=data/"event_type=tick"/"asset=WINZ26"/f"date={__import__('datetime').datetime.now().date().isoformat()}"/"events.jsonl"
            path.parent.mkdir(parents=True)
            old={"symbol":"WINZ26","event_type":"tick","collector_session":"s",
                "collector_seq":1,"bridge_received_utc_ns":BASE_NS+1}
            path.write_text(json.dumps(old)+"\n",encoding="utf-8")
            quality_path=root/"quality.json"
            quality_path.write_text(json.dumps({"generated_at_utc":"2026-12-11T21:00:00+00:00",
                "status":"degraded","collector":{"terminal_connected":False}}),encoding="utf-8")
            with patch.object(paper_runtime,"DATA",data),patch.object(paper_runtime,"STATE",state),patch.object(paper_runtime,"QUALITY",quality_path):
                runtime=paper_runtime.PaperRuntime()
                runtime.step()  # First observation records EOF; historical rows are not replayed as new.
                self.assertEqual(runtime.counts["events_read"],0)
                with path.open("a",encoding="utf-8") as stream:
                    stream.write(json.dumps({**old,"collector_seq":2,"bridge_received_utc_ns":BASE_NS+2})+"\n")
                    stream.write('{"partial":')
                runtime.step()
                self.assertEqual(runtime.counts["events_read"],1)
                self.assertEqual(runtime.counts["blocked_quality_events"],1)
                self.assertEqual(runtime.counts["runtime_status"],"observing")
                self.assertFalse((state/"WINZ26.json").exists())
                self.assertTrue(path.read_text().endswith('{"partial":'))

    def test_runtime_uses_continuous_local_prefix_only_after_quality_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);data=root/"data";state=root/"private"/"paper_trading"
            day=datetime.now().date().isoformat()
            path=data/"event_type=tick"/"asset=WINZ26"/f"date={day}"/"events.jsonl"
            path.parent.mkdir(parents=True);path.touch()
            quality_path=root/"quality.json"
            quality_path.write_text(json.dumps({"generated_at_utc":datetime.now(timezone.utc).isoformat(),
                "status":"collecting","market_feed_completeness":"validated","collector":{
                    "terminal_connected":True,"heartbeat_fresh":True,"bridge_send_errors":0,
                    "discarded_events":0}}),encoding="utf-8")
            micro,intelligence,strategy,paper=Mock(),Mock(),Mock(),Mock()
            micro.on_event.return_value={"event_id":"synthetic-live"}
            intelligence.observe.return_value={"quality_blockers":[]}
            with patch.object(paper_runtime,"DATA",data),patch.object(paper_runtime,"STATE",state),\
                 patch.object(paper_runtime,"QUALITY",quality_path),\
                 patch.object(paper_runtime,"build_strategy_response",return_value={"signals":[],"quality_blockers":[]}):
                runtime=paper_runtime.PaperRuntime()
                patcher=patch.object(runtime,"_engine",return_value=(micro,intelligence,strategy,paper))
                patcher.start();self.addCleanup(patcher.stop)
                runtime.engines["WINZ26"]=(micro,intelligence,strategy,paper)
                row={"symbol":"WINZ26","event_type":"tick","collector_session":"session",
                    "collector_seq":1,"bridge_received_utc_ns":time.time_ns(),"bid":100,"ask":101,
                    "last":100.5,"volume":1,"flags":["last","volume"]}
                path.write_text(json.dumps(row)+"\n",encoding="utf-8")
                runtime.step()
            self.assertTrue(runtime.counts["quality_eligible"])
            intelligence.observe.assert_called_once()
            self.assertTrue(intelligence.observe.call_args.kwargs["input_complete"])
            self.assertFalse(intelligence.observe.call_args.kwargs["source_truncated"])
            paper.process.assert_called_once()
            self.assertEqual(runtime.counts["events_processed"],1)


if __name__ == "__main__":
    unittest.main()
